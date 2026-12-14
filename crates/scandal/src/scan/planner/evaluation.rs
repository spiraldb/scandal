//! Select an exact evaluation strategy for an outstanding predicate.
//! The worker owns I/O, cache lookups and continuations. A declined async leaf
//! hook leaves the predicate outstanding for the decoded batch.

use std::sync::Arc;

use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

use super::fields::FieldDemand;
use crate::compile::{
    CompiledConjunct, DictPushdownCompiler, DictPushdownEligibility, IneligibleReason, ScanProgram,
};
use crate::plan::{
    AsyncLeafNode, Field, FieldId, FieldMask, FieldMaskOps, FieldPath, Plan, RowSet, ShareId,
};
use crate::scan::compute::{
    ComputeSnapshot, LiveInputs, MorselExecution, ReadGoal, peel_dict_plan, resolve_path_in_plan,
};
use crate::split::WindowedPlan;

pub(in crate::scan) enum Evaluation {
    AsyncLeaf(Arc<dyn AsyncLeafNode>, BoundExpression),
    Fields {
        fields: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)>,
        validity: Option<Arc<Plan>>,
    },
    WithProjection,
}

pub(in crate::scan) struct DictionaryInput {
    pub(in crate::scan) target_path: FieldPath,
    pub(in crate::scan) top_col: FieldId,
    pub(in crate::scan) ancestor_validities: Vec<Arc<Plan>>,
    pub(in crate::scan) codes_plan: Arc<Plan>,
    pub(in crate::scan) values_plan: Arc<Plan>,
    pub(in crate::scan) share_id: ShareId,
}

impl Evaluation {
    pub(in crate::scan) fn bind(
        plan: &Arc<Plan>,
        conjunct: &CompiledConjunct,
    ) -> VortexResult<Self> {
        match plan.as_ref() {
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
                        return Ok(Self::AsyncLeaf(Arc::clone(node), expr.clone()));
                    }
                    return Ok(Self::WithProjection);
                }
                Ok(Self::Fields {
                    fields: inputs,
                    validity,
                })
            }
            Plan::AsyncLeaf(node) => Ok(Self::AsyncLeaf(Arc::clone(node), conjunct.eval.clone())),
            _ if matches!(plan.as_ref(), Plan::Leaf(_))
                || (peel_dict_plan(plan).is_some()
                    && !ReadGoal::Collect.needs_stage(plan, &[FieldMask::All])) =>
            {
                let fields = if conjunct.filter_cols.is_empty() {
                    Vec::new()
                } else {
                    vec![(FieldId(0), Arc::clone(plan), vec![FieldMask::All])]
                };
                Ok(Self::Fields {
                    fields,
                    validity: None,
                })
            }
            _ => Ok(Self::WithProjection),
        }
    }
}

impl ComputeSnapshot {
    /// Use dictionary values only when the exact input isn't already decoded.
    /// Code and ancestor nullability govern which expressions can run on values.
    pub(in crate::scan) fn dictionary_input(
        &self,
        execution: &MorselExecution,
        idx: usize,
        field: FieldId,
        live: &RowSet,
        partial: bool,
    ) -> VortexResult<Option<DictionaryInput>> {
        let program = &self.bindings.program;
        let conjunct = &program.conjuncts[idx];
        let Some((path, _)) = &conjunct.single_path_expr else {
            return Ok(None);
        };
        // Scoped codes cannot serve another consumer of the complete
        // field. Preserve the shared decode path and dynamic snapshots.
        if partial
            && (program.dyn_updates().get(idx).is_some_and(Option::is_some)
                || LiveInputs::new(
                    program,
                    &FieldDemand::payload(program, &execution.morsel),
                    self.residuals(&execution.satisfaction_by_slot),
                    Some(idx),
                    &execution.morsel.plan,
                )
                .field(field))
        {
            return Ok(None);
        }
        let cache = &execution.decode_cache.col_cache;
        if cache.has(program.slot_for_field_id(field), live)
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
            && resolved.top_field_id == field
        {
            Ok(Some(DictionaryInput {
                target_path,
                top_col: field,
                ancestor_validities: resolved.ancestor_validities,
                codes_plan: Arc::clone(codes),
                values_plan: Arc::clone(values),
                share_id,
            }))
        } else {
            Ok(None)
        }
    }
}
