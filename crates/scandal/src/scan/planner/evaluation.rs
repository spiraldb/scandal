//! Select the next useful input for an outstanding predicate.
//! The worker owns I/O, cache lookups and continuations. A declined async leaf
//! hook leaves the predicate outstanding for the decoded batch.

use smallvec::SmallVec;
use std::sync::Arc;

use vortex_error::VortexResult;

use crate::compile::{
    DictPushdownCompiler, DictPushdownEligibility, IneligibleReason, ScanProgram,
};
use crate::plan::{
    ColumnSelection, Field, FieldMask, FieldOrdinal, FieldPath, LeafNode, Plan, RowSet, ShareId,
};
use crate::scan::compute::{
    ComputeSnapshot, MorselExecution, ReadGoal, peel_dict_plan, resolve_path_in_plan,
};
use crate::split::WindowedPlan;

use super::{Planner, Selection};
mod exact;
pub(in crate::scan) use exact::{
    BoundFilterField, BoundFilterInputs, DictionaryValues, EvaluationScope, ExactFilterPlan,
    FilterRoot, ReadExtent,
};

/// Orders attempts only. The morsel owns the current selection and its proofs.
/// A fresh cursor may revisit any still outstanding predicate.
#[derive(Debug)]
pub(in crate::scan) struct FilterCursor {
    order: Vec<usize>,
    position: usize,
}

impl FilterCursor {
    pub(in crate::scan) fn new(order: Vec<usize>) -> Self {
        Self { order, position: 0 }
    }

    pub(in crate::scan) fn current(&self) -> usize {
        self.remaining()[0]
    }

    pub(in crate::scan) fn remaining(&self) -> &[usize] {
        &self.order[self.position..]
    }

    pub(in crate::scan) fn position(&self) -> usize {
        self.position
    }

    pub(in crate::scan) fn advance(&mut self) {
        self.position += 1;
    }
}

/// A probe is an opportunity to narrow the next exact input. Completing or
/// declining it never discharges a predicate without a proof.
pub(in crate::scan) enum PredicateStep {
    Satisfied,
    Acquire(SmallVec<[usize; 4]>),
    Evaluate(RowSet),
}

impl Planner {
    pub(in crate::scan) fn predicate_step(
        &self,
        execution: &mut MorselExecution,
        remaining: &[usize],
    ) -> PredicateStep {
        let live = &execution.morsel.live_rows;
        let idx = remaining[0];
        Selection::new(live, &mut execution.satisfaction_by_slot).promote(idx);
        let residuals = self.residuals(&execution.satisfaction_by_slot);
        if residuals.covers(idx) {
            return PredicateStep::Satisfied;
        }

        // A slot fixes the path. Only a new generation can introduce a new
        // opportunity. A proven prefix cannot serialize independent siblings.
        let generation = |i: usize| {
            self.proofs
                .get(i)
                .and_then(Option::as_ref)
                .map(|p| p.dyn_gen)
        };
        if !matches!(execution.morsel.plan.as_ref(), Plan::Leaf(_))
            && execution.offered_evidence.get(&idx) != Some(&generation(idx))
        {
            let slots = if matches!(execution.morsel.plan.as_ref(), Plan::Struct { .. }) {
                remaining
            } else {
                &remaining[..1]
            };
            let mut batch = SmallVec::new();
            for &slot in slots {
                Selection::new(live, &mut execution.satisfaction_by_slot).promote(slot);
                let snapshot = generation(slot);
                if !self.residuals(&execution.satisfaction_by_slot).covers(slot)
                    && execution.offered_evidence.insert(slot, snapshot) != Some(snapshot)
                {
                    batch.push(slot);
                }
            }
            return PredicateStep::Acquire(batch);
        }
        PredicateStep::Evaluate(residuals.outstanding(idx, live).into_owned())
    }
}

#[derive(Debug)]
pub(in crate::scan) struct DictionaryInput {
    pub(in crate::scan) target_path: FieldPath,
    pub(in crate::scan) top_col: FieldOrdinal,
    pub(in crate::scan) ancestor_validities: Vec<Arc<Plan>>,
    pub(in crate::scan) codes_plan: Arc<Plan>,
    pub(in crate::scan) values_plan: Arc<Plan>,
    pub(in crate::scan) share_id: ShareId,
    pub(in crate::scan) shared_values: bool,
}

fn dict_shared_values(plan: &Plan) -> bool {
    match plan {
        Plan::Dict { shared_values, .. } => *shared_values,
        Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => dict_shared_values(data),
        _ => true,
    }
}

impl ComputeSnapshot {
    /// Schedule separate values and codes reads only for an undecoded input.
    /// A retained dictionary evaluates later predicates over its shared
    /// values while keeping the survivor codes in their current coordinates.
    /// Code and ancestor nullability govern which expressions can run on values.
    pub(in crate::scan) fn dictionary_input(
        &self,
        execution: &MorselExecution,
        idx: usize,
        field: FieldOrdinal,
        live: &RowSet,
    ) -> VortexResult<Option<DictionaryInput>> {
        let program = &self.bindings.program;
        let conjunct = &program.conjuncts[idx];
        let Some((path, _)) = &conjunct.single_path_expr else {
            return Ok(None);
        };
        let cache = &execution.decode_cache.col_cache;
        if cache.has(program.slot_for_field_ordinal(field), live)
            || program
                .slot_for_path(path)
                .is_some_and(|s| cache.has(s, live))
        {
            return Ok(None);
        }
        let Some(resolved) = resolve_path_in_plan(&execution.morsel.plan, path)? else {
            return Ok(None);
        };
        let Some((codes, values, share_id)) = peel_dict_plan(&resolved.leaf_plan) else {
            return Ok(None);
        };
        // Collecting offsets is legal before their values arrive, but
        // dictionary work decodes directly without a list continuation.
        if ReadGoal::Decode.needs_stage(&resolved.leaf_plan, &[FieldMask::All])
            || resolved
                .ancestor_validities
                .iter()
                .any(|plan| ReadGoal::Decode.needs_stage(plan, &[FieldMask::All]))
        {
            return Ok(None);
        }
        let nullable = WindowedPlan::dtype(codes).is_nullable() || resolved.any_ancestor_nullable;
        let eligibility = match conjunct.dict_pushdown_path() {
            DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict) if !nullable => {
                DictPushdownCompiler::check_path_with_nullability(&conjunct.eval, false)
            }
            DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict)
                if program.dyn_updates().get(idx).is_some_and(Option::is_some) =>
            {
                DictPushdownCompiler::check_path_with_nullability(
                    &ScanProgram::snapshot_dynamic_expr(&conjunct.eval),
                    nullable,
                )
            }
            other => other.clone(),
        };
        if let DictPushdownEligibility::Eligible(target_path) = eligibility
            && &target_path == path
            && resolved.top_field_ordinal == field
        {
            Ok(Some(DictionaryInput {
                target_path,
                top_col: field,
                ancestor_validities: resolved.ancestor_validities,
                codes_plan: Arc::clone(codes),
                values_plan: Arc::clone(values),
                share_id,
                shared_values: dict_shared_values(&resolved.leaf_plan),
            }))
        } else {
            Ok(None)
        }
    }
}

impl MorselExecution {
    /// Advisory only. A resident plan describes a field, not its buffers.
    /// Avoid opening a child or inspecting parent validity on the issuer.
    pub(in crate::scan) fn resident_leaves(
        &self,
        columns: &ColumnSelection,
        mut accept: impl FnMut(&dyn LeafNode) -> bool,
    ) -> bool {
        let Plan::Struct { fields, row_count } = self.morsel.plan.as_ref() else {
            return false;
        };
        if fields.dtype().is_nullable() || columns.is_empty() {
            return false;
        }
        let mut check = |id| {
            matches!(fields.resident_field_plan(id).as_deref(),
                Some(Plan::Leaf(leaf)) if leaf.row_count() == *row_count && accept(leaf.as_ref()))
        };
        if let Some(ids) = columns.indices() {
            return ids.iter().copied().all(check);
        }
        let Some(schema) = fields.dtype().as_struct_fields_opt() else {
            return false;
        };
        if let Some(masks) = columns.field_masks() {
            return masks.iter().all(|mask| {
                let (FieldMask::Exact(path) | FieldMask::Prefix(path)) = mask else {
                    return false;
                };
                let [Field::Name(name)] = path.parts() else {
                    return false;
                };
                schema
                    .find(name)
                    .is_some_and(|idx| check(FieldOrdinal(idx)))
            });
        }
        (0..schema.nfields()).all(|idx| check(FieldOrdinal(idx)))
    }
}
