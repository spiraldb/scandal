//! One physical binding for a predicate, shared by issued work and the
//! ready-input loop. The latter can decline the work but cannot replan it.
use super::DictionaryInput;
use crate::compile::ScanProgram;
use crate::plan::{
    AsyncLeafNode, Field, FieldId, FieldMask, FieldMaskOps, FieldPath, IoRequest, LeafNode, Plan,
    RowSet, ShareId,
};
use crate::scan::compute::{
    CachedDictFilter, ComputeSnapshot, DecodeInputCollector, DictValuesKey, MorselExecution,
    PlanPath, ReadGoal, peel_dict_plan, should_use_full_span,
};
use crate::scan::planner::fields::FieldDemand;
use std::sync::Arc;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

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
pub(in crate::scan) struct BoundFields {
    pub(in crate::scan) eval_rows: RowSet,
    pub(in crate::scan) is_partial: bool,
    pub(in crate::scan) is_struct_root: bool,
    pub(in crate::scan) root_validity_plan: Option<Arc<Plan>>,
    pub(in crate::scan) filter_fields: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)>,
    pub(in crate::scan) col_needs_full: Vec<bool>,
    pub(in crate::scan) use_full_span: bool,
    pub(in crate::scan) filter_req_bytes: u64,
    pub(in crate::scan) lists: bool,
}

pub(in crate::scan) enum DictionaryValues {
    Cached(CachedDictFilter),
    Reads(Vec<IoRequest>),
}

pub(in crate::scan) enum Exact {
    WithProjection,
    AsyncLeaf(Arc<dyn AsyncLeafNode>, BoundExpression, RowSet),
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

impl Exact {
    pub(in crate::scan) fn bind(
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
        let plan = &execution.morsel.plan;
        let (filter_fields, root_validity_plan) = match plan.as_ref() {
            Plan::Struct { fields, .. } => {
                let validity = fields.validity()?;
                let masks = conjunct.filter_cols.to_field_masks(fields.dtype());
                let schema = fields.dtype().as_struct_fields_opt();
                let inputs: Vec<_> = fields
                    .field_plans(&masks)?
                    .into_iter()
                    .map(|(index, plan)| {
                        let children = match schema.and_then(|s| s.field_name(index)) {
                            Some(name) => FieldMaskOps::step(&masks, &Field::Name(name.clone())),
                            None => vec![FieldMask::All],
                        };
                        (FieldId(index), plan, children)
                    })
                    .collect();
                if validity
                    .as_deref()
                    .is_some_and(|v| ReadGoal::Collect.needs_stage(v, &[FieldMask::All]))
                    || inputs
                        .iter()
                        .any(|(_, plan, masks)| ReadGoal::Collect.needs_stage(plan, masks))
                {
                    if validity.is_none()
                        && let [(_, plan, _)] = inputs.as_slice()
                        && let Plan::AsyncLeaf(node) = plan.as_ref()
                        && let Some((_, expr)) = &conjunct.single_col_expr
                    {
                        return Ok(Self::AsyncLeaf(Arc::clone(node), expr.clone(), eval_rows));
                    }
                    return Ok(Self::WithProjection);
                }
                (inputs, validity)
            }
            Plan::AsyncLeaf(node) => {
                return Ok(Self::AsyncLeaf(
                    Arc::clone(node),
                    conjunct.eval.clone(),
                    eval_rows,
                ));
            }
            _ if matches!(plan.as_ref(), Plan::Leaf(_))
                || (peel_dict_plan(plan).is_some()
                    && !ReadGoal::Collect.needs_stage(plan, &[FieldMask::All])) =>
            {
                let fields = if conjunct.filter_cols.is_empty() {
                    Vec::new()
                } else {
                    vec![(FieldId(0), Arc::clone(plan), vec![FieldMask::All])]
                };
                (fields, None)
            }
            _ => return Ok(Self::WithProjection),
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

impl MorselExecution {
    /// Codes are meaningful only under their enclosing validity masks.
    /// Lookahead, issued work and in-turn evaluation use the same scope.
    pub(in crate::scan) fn collect_dictionary_codes(
        &self,
        program: &ScanProgram,
        codes: &Plan,
        ancestors: &[Arc<Plan>],
        scope: &RowSet,
        reads: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        self.collect_reads(program, codes, scope, reads)?;
        for validity in ancestors {
            self.collect_reads(program, validity, scope, reads)?;
        }
        Ok(())
    }
}
