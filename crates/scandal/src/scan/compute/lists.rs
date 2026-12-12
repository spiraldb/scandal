use vortex_array::ExecutionCtx;
use vortex_array::dtype::Nullability;
use vortex_array::validity::Validity;
use vortex_error::VortexResult;

use crate::compile::Blueprint;
use crate::io::IoRequest;
use crate::plan::{
    Field, FieldId, FieldMask, FieldMaskOps, ListMapping, ListSelection, Plan, ReadBuffers, RowSet,
};

mod resolve;
pub(crate) use resolve::ResolvedList;

use super::{
    LeaseRuntime, LeaseState, PlanPath, PlanStep, decode_plan_at_plan_path, dtype_contains_list,
    step_list_element_masks,
};

#[expect(clippy::too_many_arguments)]
pub(crate) fn resolve_ready_lists(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    masks: &[FieldMask],
    is_root: bool,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let plan_path = if is_root {
        PlanPath::root()
    } else {
        PlanPath::sub_root()
    };
    resolve_ready_lists_at_plan_path(
        state, runtime, plan, rows, masks, &plan_path, is_root, bufs, exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn resolve_ready_lists_at_plan_path(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    masks: &[FieldMask],
    plan_path: &PlanPath,
    is_root: bool,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    if masks.is_empty() || rows.is_empty() || !dtype_contains_list(plan.dtype()) {
        return Ok(false);
    }
    match plan {
        Plan::Leaf(_) | Plan::Nested(_) | Plan::Lazy(_) | Plan::Empty { .. } => Ok(false),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            resolve_ready_lists_at_plan_path(
                state, runtime, data, rows, masks, plan_path, is_root, bufs, exec_ctx,
            )
        }
        Plan::Struct { fields, .. } => {
            let sf_opt = fields.dtype().as_struct_fields_opt();
            let mut resolved_any = false;
            for (idx, child) in fields.fields(masks)? {
                let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                    Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                    None => vec![FieldMask::All],
                };
                let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                if is_root && is_full_child {
                    let slot = runtime.bindings.blueprint.slot_for_field_id(FieldId(idx));
                    if state.col_cache.has(slot, rows) {
                        continue;
                    }
                }
                let next_plan_path = plan_path.push(PlanStep::Field(idx));
                if resolve_ready_lists_at_plan_path(
                    state,
                    runtime,
                    &child,
                    rows,
                    &child_masks,
                    &next_plan_path,
                    false,
                    bufs,
                    exec_ctx,
                )? {
                    resolved_any = true;
                }
            }
            Ok(resolved_any)
        }
        Plan::RowSequence(seq) => {
            let mut resolved_any = false;
            for part in seq.selected(rows) {
                let part = part?;
                let child = part.materialize(None)?;
                resolved_any |= resolve_ready_lists_at_plan_path(
                    state,
                    runtime,
                    &child,
                    &part.rows,
                    masks,
                    &plan_path.push(PlanStep::Child(part.index)),
                    is_root,
                    bufs,
                    exec_ctx,
                )?;
            }
            Ok(resolved_any)
        }
        Plan::Dict { codes, values, .. } => {
            let codes_path = plan_path.push(PlanStep::DictCodes);
            let mut resolved_any = resolve_ready_lists_at_plan_path(
                state,
                runtime,
                codes,
                rows,
                &[FieldMask::All],
                &codes_path,
                false,
                bufs,
                exec_ctx,
            )?;
            let val_rows = values.dictionary_value_rows()?;
            let values_path = plan_path.push(PlanStep::DictValues);
            if resolve_ready_lists_at_plan_path(
                state,
                runtime,
                values,
                &val_rows,
                masks,
                &values_path,
                false,
                bufs,
                exec_ctx,
            )? {
                resolved_any = true;
            }
            Ok(resolved_any)
        }
        Plan::List {
            row_count,
            dtype,
            mapping,
            elements,
            validity,
        } => {
            if let Some(existing) = state.get_resolved_list(plan_path, rows) {
                if existing.elem_rows.is_empty() {
                    return Ok(false);
                }
                let elem_rows = existing.elem_rows.clone();
                let elem_masks = step_list_element_masks(masks);
                let elem_path = plan_path.push(PlanStep::ListElements);
                return resolve_ready_lists_at_plan_path(
                    state,
                    runtime,
                    elements,
                    &elem_rows,
                    &elem_masks,
                    &elem_path,
                    false,
                    bufs,
                    exec_ctx,
                );
            }

            let selected = mapping.select(rows, *row_count)?;
            let inputs = ListMetadata::new(mapping, &selected, validity.as_deref());
            if !inputs.ready(state, &runtime.bindings.blueprint, plan_path, bufs)? {
                return Ok(false);
            }
            let mut decode = |&(step, plan, rows): &Column<'_>| {
                decode_plan_at_plan_path(
                    state,
                    runtime,
                    plan,
                    rows,
                    bufs,
                    &[FieldMask::All],
                    &plan_path.push(step),
                    None,
                    false,
                    exec_ctx,
                )
            };
            let indices = inputs.indices.try_map(&mut decode)?;
            let validity = match inputs.validity.as_ref() {
                Some(column) => Validity::Array(decode(column)?),
                None if dtype.nullability() == Nullability::Nullable => Validity::AllValid,
                None => Validity::NonNullable,
            };
            let resolved = ResolvedList::new(
                &selected,
                indices,
                validity,
                elements.require_row_count("List element coordinates")?,
                exec_ctx,
            )?;
            state.insert_resolved_list(plan_path.clone(), rows.clone(), resolved);
            Ok(true)
        }
    }
}

type Column<'a> = (PlanStep, &'a Plan, &'a RowSet);

/// Give discovery, readiness and decode the same metadata columns, positions
/// and cache identities, even when children are synthesized on demand.
pub(super) struct ListMetadata<'a> {
    indices: ListMapping<Column<'a>>,
    validity: Option<Column<'a>>,
}

impl<'a> ListMetadata<'a> {
    pub(super) fn new(
        mapping: &'a ListMapping,
        selected: &'a ListSelection,
        validity: Option<&'a Plan>,
    ) -> Self {
        let offsets = (
            PlanStep::ListOffsets,
            mapping.offsets().as_ref(),
            &selected.offsets,
        );
        let indices = match mapping.sizes() {
            Some(sizes) => ListMapping::Views {
                offsets,
                sizes: (PlanStep::ListSizes, sizes.as_ref(), &selected.parents),
            },
            None => ListMapping::Offsets(offsets),
        };
        Self {
            indices,
            validity: validity.map(|v| (PlanStep::ListValidity, v, &selected.parents)),
        }
    }

    pub(super) fn collect(
        &self,
        state: &LeaseState,
        blueprint: &Blueprint,
        path: &PlanPath,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        for &(step, plan, rows) in self.indices.columns().chain(self.validity.iter()) {
            state.collect_reads_at_plan_path(
                blueprint,
                plan,
                rows,
                &[FieldMask::All],
                &path.push(step),
                None,
                out,
            )?;
        }
        Ok(())
    }

    pub(super) fn collect_nested(
        &self,
        state: &LeaseState,
        blueprint: &Blueprint,
        path: &PlanPath,
        out: &mut Vec<super::PendingNestedNode>,
    ) -> VortexResult<()> {
        for &(step, plan, rows) in self.indices.columns().chain(self.validity.iter()) {
            if super::ReadGoal::Collect.needs_stage(plan, &[FieldMask::All]) {
                state.collect_uncached_nested_at_plan_path(
                    blueprint,
                    plan,
                    rows,
                    &[FieldMask::All],
                    &path.push(step),
                    false,
                    out,
                )?;
            }
        }
        Ok(())
    }

    pub(super) fn ready(
        &self,
        state: &LeaseState,
        blueprint: &Blueprint,
        path: &PlanPath,
        bufs: &ReadBuffers,
    ) -> VortexResult<bool> {
        if self.indices.offsets().2.is_empty() {
            return Ok(false);
        }
        let mut nested = Vec::new();
        self.collect_nested(state, blueprint, path, &mut nested)?;
        if !nested.is_empty() {
            return Ok(false);
        }
        let mut requests = Vec::new();
        self.collect(state, blueprint, path, &mut requests)?;
        Ok(requests.iter().all(|r| bufs.get_request(r).is_some()))
    }
}
