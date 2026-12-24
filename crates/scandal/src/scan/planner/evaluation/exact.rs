//! One physical binding for a predicate, shared by issued work and the
//! ready-input loop. The latter can decline the work but cannot replan it.
use super::DictionaryInput;
use crate::compile::ScanProgram;
use crate::io::ReadDependencies;
use crate::plan::{
    AsyncLeafNode, Field, FieldMask, FieldMaskExt, FieldOrdinal, IoRequest, Plan, ReadBuffers,
    RowSet,
};
use crate::scan::compute::{
    CachedDictFilter, ComputeSnapshot, DecodeInputCollector, DictValuesKey, InputReads,
    MorselExecution, PlanPath, ReadCandidate, ReadGoal, peel_dict_plan, should_use_full_span,
};
use crate::scan::planner::fields::FieldDemand;
use std::sync::Arc;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

/// Which rows a field must supply within a selected evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::scan) enum ReadExtent {
    Evaluated,
    Live,
}

#[derive(Debug)]
pub(in crate::scan) struct BoundFilterField {
    pub(in crate::scan) id: FieldOrdinal,
    pub(in crate::scan) plan: Arc<Plan>,
    pub(in crate::scan) masks: Vec<FieldMask>,
    pub(in crate::scan) read_extent: ReadExtent,
}

/// Evaluating the entire physical span is legal only for infallible
/// predicates without root validity or partial proofs.
#[derive(Debug)]
pub(in crate::scan) enum EvaluationScope {
    Partial,
    Live,
    FullSpan(u64),
}

#[derive(Debug)]
pub(in crate::scan) enum FilterRoot {
    Packed,
    Struct(Option<Arc<Plan>>),
}

impl FilterRoot {
    pub(in crate::scan) fn validity(&self) -> Option<&Plan> {
        match self {
            Self::Packed => None,
            Self::Struct(plan) => plan.as_deref(),
        }
    }
}

#[derive(Debug)]
pub(in crate::scan) struct BoundFilterInputs {
    pub(in crate::scan) eval_rows: RowSet,
    pub(in crate::scan) scope: EvaluationScope,
    pub(in crate::scan) root: FilterRoot,
    pub(in crate::scan) fields: Vec<BoundFilterField>,
    pub(in crate::scan) filter_req_bytes: u64,
    pub(in crate::scan) candidates: Vec<ReadCandidate>,
    pub(in crate::scan) lists: bool,
    pub(in crate::scan) revisit: bool,
}

impl BoundFilterInputs {
    pub(in crate::scan) fn is_partial(&self) -> bool {
        matches!(self.scope, EvaluationScope::Partial)
    }
}

pub(in crate::scan) enum DictionaryValues {
    Cached(CachedDictFilter),
    Reads {
        requests: Vec<IoRequest>,
        revisit: bool,
    },
}

pub(in crate::scan) enum ExactFilterPlan {
    WithProjection,
    AsyncLeaf(Arc<dyn AsyncLeafNode>, BoundExpression, RowSet),
    Dictionary(DictionaryInput, DictionaryValues),
    Codes {
        dictionary: DictionaryInput,
        cached: CachedDictFilter,
        scope: RowSet,
        reads: Vec<IoRequest>,
        revisit: bool,
    },
    Fields(BoundFilterInputs, Vec<IoRequest>),
    /// Exact slices are already present in the accompanying compute buffers.
    MissingFields(BoundFilterInputs, ReadDependencies),
}

impl ExactFilterPlan {
    pub(in crate::scan) fn bind(
        snapshot: &ComputeSnapshot,
        execution: &MorselExecution,
        buffers: &ReadBuffers,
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
                            Some(name) => masks.step(&Field::Name(name.clone())),
                            None => vec![FieldMask::All],
                        };
                        (FieldOrdinal(index), plan, children)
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
                    vec![(FieldOrdinal(0), Arc::clone(plan), vec![FieldMask::All])]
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
            let mut scan_reads = InputReads::new(buffers, &mut requests);
            execution.collect_reads(program, &dict.values_plan, &rows, &mut scan_reads)?;
            let revisit = scan_reads.revisit;
            return Ok(Self::Dictionary(
                dict,
                DictionaryValues::Reads { requests, revisit },
            ));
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
        let mut fields = Vec::with_capacity(filter_fields.len());
        let mut reads = Vec::new();
        let mut candidates = Vec::new();
        let mut reqs = InputReads::new(buffers, &mut reads);
        reqs.candidates = Some(&mut candidates);
        for (id, plan, masks) in filter_fields {
            let payload = masks.iter().any(FieldMask::matches_all)
                && decode_cols.contains_field(id, execution.morsel.plan.dtype());
            // Only payload demand can justify reading already-proven rows.
            let read_extent = if is_partial && !payload {
                ReadExtent::Evaluated
            } else {
                ReadExtent::Live
            };
            fields.push(BoundFilterField {
                id,
                plan,
                masks,
                read_extent,
            });
        }
        for BoundFilterField {
            id,
            plan: child,
            masks: child_masks,
            read_extent,
        } in &fields
        {
            if let Some(full_rs) = &full_rows {
                let slot = program.slot_for_field_ordinal(*id);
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
            let target_rows = match read_extent {
                ReadExtent::Evaluated => &eval_rows,
                ReadExtent::Live => active_rows,
            };
            let slot = program.slot_for_field_ordinal(*id);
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

        let lists = reqs.lists;
        let revisit = reqs.revisit;
        let filter_req_bytes: u64 = reads
            .iter()
            .map(|r| u64::try_from(r.target.read.len()).unwrap_or(u64::MAX))
            .fold(0_u64, u64::saturating_add);

        Ok(Self::Fields(
            BoundFilterInputs {
                eval_rows,
                scope: if use_full_span {
                    EvaluationScope::FullSpan(morsel_rows)
                } else if is_partial {
                    EvaluationScope::Partial
                } else {
                    EvaluationScope::Live
                },
                root: if is_struct_root {
                    FilterRoot::Struct(root_validity_plan)
                } else {
                    FilterRoot::Packed
                },
                fields,
                filter_req_bytes,
                candidates,
                lists,
                revisit,
            },
            reads,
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
        reads: &mut impl DecodeInputCollector,
    ) -> VortexResult<()> {
        self.collect_reads(program, codes, scope, reads)?;
        for validity in ancestors {
            self.collect_reads(program, validity, scope, reads)?;
        }
        Ok(())
    }
}
