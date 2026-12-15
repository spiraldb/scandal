//! Bind one predicate to physical inputs and record its exact read scope.
//! The binding travels with the read, even if a peer claims it later.

use super::*;
use crate::plan::LeafNode;
use crate::scan::compute::DecodeInputCollector;

#[derive(Default)]
struct Requests {
    reads: Vec<IoRequest>,
    lists: bool,
}

impl DecodeInputCollector for Requests {
    fn leaf(&mut self, leaf: &dyn LeafNode, rows: &RowSet, _: &PlanPath) {
        leaf.collect_fetches(rows, &mut self.reads);
    }
    fn unresolved_list(&mut self) {
        self.lists = true;
    }
}

#[derive(Debug)]
pub(in crate::scan::worker) struct BoundFields {
    pub(super) eval_rows: RowSet,
    pub(super) is_partial: bool,
    pub(super) is_struct_root: bool,
    pub(super) root_validity_plan: Option<Arc<Plan>>,
    pub(super) filter_fields: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)>,
    pub(super) col_needs_full: Vec<bool>,
    pub(super) use_full_span: bool,
    pub(super) filter_req_bytes: u64,
    pub(super) lists: bool,
}

pub(super) enum DictionaryValues {
    Cached(CachedDictFilter),
    Reads(Vec<IoRequest>),
}

pub(super) enum Exact {
    WithProjection,
    AsyncLeaf(Arc<dyn AsyncLeafNode>, BoundExpression),
    Dictionary(DictionaryInput, DictionaryValues),
    Codes {
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        share_id: ShareId,
        cached: CachedDictFilter,
        scope: RowSet,
        reads: Vec<IoRequest>,
    },
    Fields(BoundFields, Vec<IoRequest>),
}

pub(in crate::scan::worker) struct Prepared {
    pub(super) execution: MorselExecution,
    pub(super) order: Vec<usize>,
    pub(super) step: usize,
    pub(super) active_rows: RowSet,
    pub(super) buffers: ReadBuffers,
    pub(super) exact: Exact,
}

impl Exact {
    pub(super) fn bind(
        snapshot: &ComputeSnapshot,
        execution: &MorselExecution,
        c_idx: usize,
        active_rows: &RowSet,
        eval_rows: RowSet,
    ) -> VortexResult<Self> {
        let program = &snapshot.bindings.program;
        let conjunct = &program.conjuncts[c_idx];
        let generation = snapshot.generation(c_idx).unwrap_or_default();
        let is_struct_root = matches!(execution.morsel.plan.as_ref(), Plan::Struct { .. });
        let (filter_fields, root_validity_plan) =
            match Evaluation::bind(&execution.morsel.plan, conjunct)? {
                Evaluation::WithProjection => return Ok(Self::WithProjection),
                Evaluation::AsyncLeaf(node, expr) => return Ok(Self::AsyncLeaf(node, expr)),
                Evaluation::Fields { fields, validity } => (fields, validity),
            };
        let is_partial = eval_rows.len() < active_rows.len();
        if !is_partial
            && let [(field, _, _)] = filter_fields.as_slice()
            && let Some(dict) = snapshot.dictionary_input(execution, c_idx, *field, active_rows)?
        {
            let key = (
                dict.share_id,
                DictValuesKey::from_values_plan(&dict.values_plan),
                c_idx,
            );
            if let Some(cached) = snapshot.bindings.dictionaries.get(&key, generation) {
                return Ok(Self::Dictionary(dict, DictionaryValues::Cached(cached)));
            }
            let mut requests = Vec::new();
            let rows = dict.values_plan.dictionary_value_rows()?;
            execution.collect_reads(program, &dict.values_plan, &rows, &mut requests)?;
            return Ok(Self::Dictionary(dict, DictionaryValues::Reads(requests)));
        }
        let decode_cols = FieldDemand::payload(program, &execution.morsel);
        // Bind physical reads for the exact evaluation.
        let morsel_rows = execution
            .morsel
            .plan
            .require_exact_physical_rows("morsel filters")?;
        let use_full_span = !is_partial
            && should_use_full_span(
                execution,
                program,
                conjunct,
                is_struct_root,
                root_validity_plan.as_ref(),
                &filter_fields,
                active_rows,
                morsel_rows,
            );
        let full_rows = use_full_span.then(|| RowSet::from_range(0..morsel_rows));
        let mut col_needs_full: Vec<bool> = Vec::with_capacity(filter_fields.len());
        let mut reqs = Requests::default();
        for (id, child, child_masks) in &filter_fields {
            if let Some(full_rs) = &full_rows {
                col_needs_full.push(true);
                let slot = program.slot_for_field_id(*id);
                if execution
                    .decode_cache
                    .col_cache
                    .get_full(slot, morsel_rows)
                    .is_none()
                {
                    let field_plan_path = PlanPath::root_field(id.0);
                    execution.decode_cache.collect_inputs(
                        Some(program),
                        child,
                        full_rs,
                        child_masks,
                        &field_plan_path,
                        None,
                        &mut reqs,
                    )?;
                }
                continue;
            }
            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
            let root_dtype = execution.morsel.plan.dtype();
            let in_decode = decode_cols.contains_in_dtype(*id, root_dtype);
            // A later predicate on this field may have a different
            // unresolved subset. Its demand cannot justify reading rows
            // already proven for both. Only the payload needs all survivors.
            let read_full = !is_partial || (is_full_child && in_decode);
            col_needs_full.push(read_full);
            let target_rows = if read_full { active_rows } else { &eval_rows };
            let slot = program.slot_for_field_id(*id);
            if !execution.decode_cache.col_cache.has(slot, target_rows)
                && (!is_partial || !execution.decode_cache.col_cache.has(slot, active_rows))
            {
                let field_plan_path = PlanPath::root_field(id.0);
                execution.decode_cache.collect_inputs(
                    Some(program),
                    child,
                    target_rows,
                    child_masks,
                    &field_plan_path,
                    None,
                    &mut reqs,
                )?;
            }
        }
        if let Some(vp) = &root_validity_plan {
            let val_plan_path = PlanPath::root_validity();
            execution.decode_cache.collect_inputs(
                Some(program),
                vp,
                &eval_rows,
                &[FieldMask::All],
                &val_plan_path,
                None,
                &mut reqs,
            )?;
        }

        let filter_req_bytes: u64 = reqs
            .reads
            .iter()
            .map(|r| u64::try_from(r.target.read.len()).unwrap_or(u64::MAX))
            .fold(0_u64, u64::saturating_add);

        Ok(Self::Fields(
            BoundFields {
                eval_rows,
                is_partial,
                is_struct_root,
                root_validity_plan,
                filter_fields,
                col_needs_full,
                use_full_span,
                filter_req_bytes,
                lists: reqs.lists,
            },
            reqs.reads,
        ))
    }
}

impl ScanWorker {
    pub(in crate::scan::worker) fn queue_bound_filter(
        &mut self,
        execution: MorselExecution,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        buffers: ReadBuffers,
        binding: BoundFields,
    ) -> VortexResult<()> {
        let BoundFields {
            eval_rows,
            is_partial,
            is_struct_root,
            root_validity_plan,
            filter_fields,
            col_needs_full,
            use_full_span,
            filter_req_bytes,
            lists,
        } = binding;
        let c_idx = order[step];
        let operation = if lists {
            MorselOperation::ResolveFilterLists {
                order,
                step,
                active_rows,
                eval_rows,
                is_partial,
                root_validity_plan,
                filter_fields,
                col_needs_full,
            }
        } else {
            let kv_store_meta = self.build_filter_bitmap_store_meta(
                &execution,
                c_idx,
                &eval_rows,
                is_partial,
                filter_req_bytes,
            );
            MorselOperation::FilterStep {
                order,
                step,
                active_rows,
                eval_rows,
                is_partial,
                is_struct_root,
                root_validity_plan,
                filter_fields,
                col_needs_full,
                use_full_span,
                kv_store_meta,
            }
        };
        self.queue_decode(execution, buffers, operation);
        Ok(())
    }
}
