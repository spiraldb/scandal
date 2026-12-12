use std::ops::Range;

use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::NumericOperator;
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};

use crate::plan::{Field, FieldId, FieldMask, FieldMaskOps, Plan, ReadBuffers, RowSet};

use super::{
    LeaseRuntime, LeaseState, PlanPath, PlanStep, ResolvedListOffsets, decode_plan_at_plan_path,
    dtype_contains_list, slice_and_shift_rows, step_list_element_masks,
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
                let next_plan_path =
                    plan_path.push(PlanStep::Field(u32::try_from(idx).unwrap_or(u32::MAX)));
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
        Plan::Sequence(seq) => {
            let Some(bounds) = rows.bounds() else {
                return Ok(false);
            };
            let mut resolved_any = false;
            let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
            for i in start_idx..seq.len() {
                let cr = seq.child_row_range(i);
                if cr.start >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                if !shifted.is_empty() {
                    let child = seq.materialize(i, None)?;
                    let child_plan_path =
                        plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                    if resolve_ready_lists_at_plan_path(
                        state,
                        runtime,
                        &child,
                        &shifted,
                        masks,
                        &child_plan_path,
                        is_root,
                        bufs,
                        exec_ctx,
                    )? {
                        resolved_any = true;
                    }
                }
            }
            Ok(resolved_any)
        }
        Plan::Concat { children, .. } => {
            if children.len() == 1 {
                let child_plan_path = plan_path.push(PlanStep::Child(0));
                return resolve_ready_lists_at_plan_path(
                    state,
                    runtime,
                    &children[0],
                    rows,
                    masks,
                    &child_plan_path,
                    is_root,
                    bufs,
                    exec_ctx,
                );
            }
            let Some(bounds) = rows.bounds() else {
                return Ok(false);
            };
            let mut offset = 0_u64;
            let mut resolved_any = false;
            for (i, child) in children.iter().enumerate() {
                let child_len = child.row_count();
                let end = offset.saturating_add(child_len);
                if end <= bounds.start {
                    offset = end;
                    continue;
                }
                if offset >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                if !shifted.is_empty() {
                    let child_plan_path =
                        plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                    if resolve_ready_lists_at_plan_path(
                        state,
                        runtime,
                        child,
                        &shifted,
                        masks,
                        &child_plan_path,
                        is_root,
                        bufs,
                        exec_ctx,
                    )? {
                        resolved_any = true;
                    }
                }
                offset = end;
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
            let val_rows = RowSet::from_range(0..values.row_count());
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
            offsets,
            elements,
            validity,
        } => {
            let Some(bounds) = rows.bounds() else {
                return Ok(false);
            };
            let lo = bounds.start.min(*row_count);
            let hi = bounds.end.min(*row_count);
            if lo >= hi {
                return Ok(false);
            }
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

            let offsets_rows = RowSet::from_range(lo..(hi + 1));
            let mut offset_reqs = Vec::new();
            let offsets_path = plan_path.push(PlanStep::ListOffsets);
            state.collect_reads_at_plan_path(
                &runtime.bindings.blueprint,
                offsets,
                &offsets_rows,
                &[FieldMask::All],
                &offsets_path,
                None,
                &mut offset_reqs,
            )?;
            if let Some(val_plan) = validity {
                let val_rows = RowSet::from_range(lo..hi);
                let val_path = plan_path.push(PlanStep::ListValidity);
                state.collect_reads_at_plan_path(
                    &runtime.bindings.blueprint,
                    val_plan,
                    &val_rows,
                    &[FieldMask::All],
                    &val_path,
                    None,
                    &mut offset_reqs,
                )?;
            }
            if offset_reqs.iter().any(|r| bufs.get_request(r).is_none()) {
                return Ok(false);
            }
            let offsets_raw = decode_plan_at_plan_path(
                state,
                runtime,
                offsets,
                &offsets_rows,
                bufs,
                &[FieldMask::All],
                &offsets_path,
                None,
                false,
                exec_ctx,
            )?;
            let raw_validity = match (validity, dtype.nullability()) {
                (Some(val_plan), _) => {
                    let val_rows = RowSet::from_range(lo..hi);
                    let val_path = plan_path.push(PlanStep::ListValidity);
                    Validity::Array(decode_plan_at_plan_path(
                        state,
                        runtime,
                        val_plan,
                        &val_rows,
                        bufs,
                        &[FieldMask::All],
                        &val_path,
                        None,
                        false,
                        exec_ctx,
                    )?)
                }
                (None, Nullability::Nullable) => Validity::AllValid,
                (None, Nullability::NonNullable) => Validity::NonNullable,
            };

            let dense_span = hi.saturating_sub(lo);
            let resolved = if offsets_raw.is_empty() {
                ResolvedListOffsets {
                    elem_rows: RowSet::empty(),
                    offsets: offsets_raw,
                    validity: raw_validity,
                }
            } else if rows.len() < dense_span {
                let offsets_u64 = offsets_raw
                    .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                    .execute::<PrimitiveArray>(exec_ctx)?;
                let offsets_slice = offsets_u64.as_slice::<u64>();
                let mut elem_runs: Vec<Range<u64>> = Vec::new();
                let mut new_offsets: Vec<u64> =
                    Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0).saturating_add(1));
                let mut cur_off = 0u64;
                new_offsets.push(0);

                for run in rows.to_runs_vec() {
                    let r_lo = run.start.max(lo);
                    let r_hi = run.end.min(hi);
                    if r_lo >= r_hi {
                        continue;
                    }
                    let rel_lo = usize::try_from(r_lo - lo).unwrap_or(0);
                    let rel_hi = usize::try_from(r_hi - lo).unwrap_or(0);
                    let e_start = offsets_slice[rel_lo];
                    let e_end = offsets_slice[rel_hi];
                    if e_start < e_end {
                        if let Some(last) = elem_runs.last_mut()
                            && last.end == e_start
                        {
                            last.end = e_end;
                        } else {
                            elem_runs.push(e_start..e_end);
                        }
                    }
                    for idx in rel_lo..rel_hi {
                        let len = offsets_slice[idx + 1].saturating_sub(offsets_slice[idx]);
                        cur_off = cur_off.saturating_add(len);
                        new_offsets.push(cur_off);
                    }
                }

                let filtered_validity = match raw_validity {
                    Validity::Array(v_arr) => {
                        if let Some(sub_mask) = rows.slice_to_mask(lo..hi)
                            && !sub_mask.all_true()
                        {
                            Validity::Array(v_arr.filter(sub_mask)?)
                        } else {
                            Validity::Array(v_arr)
                        }
                    }
                    other => other,
                };
                let offsets_arr = PrimitiveArray::from_iter(new_offsets)
                    .into_array()
                    .cast(offsets_raw.dtype().clone())?;
                ResolvedListOffsets {
                    elem_rows: if elem_runs.is_empty() {
                        RowSet::empty()
                    } else {
                        RowSet::from_ranges(elem_runs)
                    },
                    offsets: offsets_arr,
                    validity: filtered_validity,
                }
            } else {
                let elem_start = offsets_raw
                    .execute_scalar(0, exec_ctx)?
                    .as_primitive()
                    .as_::<u64>()
                    .ok_or_else(|| vortex_err!("list start offset does not fit in u64"))?;
                let elem_end = offsets_raw
                    .execute_scalar(offsets_raw.len() - 1, exec_ctx)?
                    .as_primitive()
                    .as_::<u64>()
                    .ok_or_else(|| vortex_err!("list end offset does not fit in u64"))?;
                let rebased_offsets = if elem_start == 0 {
                    offsets_raw
                } else {
                    let sub = ConstantArray::new(elem_start, offsets_raw.len())
                        .into_array()
                        .cast(offsets_raw.dtype().clone())?;
                    offsets_raw.numeric(sub, NumericOperator::Sub)?
                };
                ResolvedListOffsets {
                    elem_rows: if elem_start < elem_end {
                        RowSet::from_range(elem_start..elem_end)
                    } else {
                        RowSet::empty()
                    },
                    offsets: rebased_offsets,
                    validity: raw_validity,
                }
            };

            state.insert_resolved_list(plan_path.clone(), rows.clone(), resolved);
            Ok(true)
        }
    }
}
