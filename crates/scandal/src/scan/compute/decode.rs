use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray, ListArray, StructArray};
use vortex_array::dtype::{FieldName, FieldNames, FieldPath};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::morsel::CanonicalSlots;
use crate::plan::{ColMask, EvalCx, FieldMask, FieldMaskOps, Plan, ReadBuffers, RowSet};

use super::fields::ProjectedFields;
use super::{
    LeaseRuntime, LeaseState, PlanPath, PlanStep, masks_for_plan, slice_and_shift_rows,
    step_list_element_masks,
};

pub(crate) fn decode_column_plan(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    decode_plan_with_masks(
        state,
        runtime,
        plan,
        rows,
        bufs,
        &[FieldMask::All],
        false,
        false,
        exec_ctx,
    )
}

pub(super) fn decode_plan_with_cols(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    bufs: &ReadBuffers,
    project_cols: &ColMask,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let masks = masks_for_plan(plan, project_cols);
    let root_path = FieldPath::root();
    let plan_path = PlanPath::root();
    decode_plan_at_plan_path(
        state,
        runtime,
        plan,
        rows,
        bufs,
        &masks,
        &plan_path,
        Some(&root_path),
        true,
        exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn decode_plan_with_masks(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    bufs: &ReadBuffers,
    masks: &[FieldMask],
    is_root: bool,
    canonicalize_dict_values: bool,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let root_path = FieldPath::root();
    let plan_path = if is_root {
        PlanPath::root()
    } else {
        PlanPath::sub_root()
    };
    decode_plan_at_plan_path(
        state,
        runtime,
        plan,
        rows,
        bufs,
        masks,
        &plan_path,
        is_root.then_some(&root_path),
        canonicalize_dict_values,
        exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn decode_plan_at_plan_path(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    bufs: &ReadBuffers,
    masks: &[FieldMask],
    plan_path: &PlanPath,
    cur_path: Option<&FieldPath>,
    allow_canonicalize: bool,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let is_root = cur_path.is_some_and(FieldPath::is_root);
    match plan {
        Plan::Empty { dtype } => Ok(vortex_array::Canonical::empty(dtype).into_array()),
        Plan::Leaf(leaf) => {
            let mut cx = EvalCx::new(&runtime.bindings.canonical_slots, &mut state.col_cache);
            leaf.decode(rows, bufs, &mut cx)
        }
        Plan::Struct { fields, row_count } => {
            let projected = ProjectedFields::resolve(
                fields.as_ref(),
                *row_count,
                masks,
                cur_path,
                &runtime.bindings.blueprint,
            )?;
            let mut assembled: Vec<(usize, FieldName, ArrayRef)> = Vec::new();
            for group in &projected.groups {
                let start = assembled.len();
                for field in &group.fields {
                    let Some(slot) = field.slot else { break };
                    let Some(cached) = state.col_cache.get_or_materialize(slot, rows)? else {
                        break;
                    };
                    assembled.push((field.index, field.name.clone(), cached));
                }
                if assembled.len() - start == group.fields.len() {
                    continue;
                }
                assembled.truncate(start);
                let array = decode_plan_at_plan_path(
                    state,
                    runtime,
                    &group.plan,
                    rows,
                    bufs,
                    &[FieldMask::All],
                    &plan_path.push(group.step),
                    None,
                    allow_canonicalize,
                    exec_ctx,
                )?;
                let packed = array.execute::<StructArray>(exec_ctx)?;
                // Check the actual order as well as the declared mapping before any cache writes.
                if packed.dtype() != group.plan.dtype()
                    || u64::try_from(packed.len())? != rows.len()
                {
                    vortex_bail!(
                        "Decoded FieldGroup does not match its declared schema or row count"
                    );
                }
                for (field, col) in group.fields.iter().zip(packed.iter_unmasked_fields()) {
                    if is_root && let Some(slot) = field.slot {
                        state.col_cache.insert(slot, rows.clone(), col.clone());
                    }
                    assembled.push((field.index, field.name.clone(), col.clone()));
                }
            }
            let count = assembled.len() + projected.singles.len();
            let mut names = Vec::with_capacity(count);
            let mut cols = Vec::with_capacity(count);
            for (index, child) in &projected.singles {
                let field = projected.field(*index)?;
                let col = if let Some(slot) = field.slot
                    && let Some(cached) = state.col_cache.get_or_materialize(slot, rows)?
                {
                    cached
                } else {
                    let arr = decode_plan_at_plan_path(
                        state,
                        runtime,
                        child,
                        rows,
                        bufs,
                        &field.masks,
                        &plan_path.push(field.step()),
                        field.path.as_ref(),
                        allow_canonicalize,
                        exec_ctx,
                    )?;
                    if is_root && let Some(slot) = field.slot {
                        state.col_cache.insert(slot, rows.clone(), arr.clone());
                    }
                    arr
                };
                if projected.groups.is_empty() {
                    names.push(field.name.clone());
                    cols.push(col);
                } else {
                    assembled.push((*index, field.name.clone(), col));
                }
            }
            assembled.sort_unstable_by_key(|(index, _, _)| *index);
            for (_, name, col) in assembled {
                names.push(name);
                cols.push(col);
            }
            let len = cols
                .first()
                .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
            let validity = if let Some(val_plan) = fields.validity()? {
                let val_plan_path = plan_path.push(PlanStep::StructValidity);
                let val_arr = decode_plan_at_plan_path(
                    state,
                    runtime,
                    &val_plan,
                    rows,
                    bufs,
                    &[FieldMask::All],
                    &val_plan_path,
                    None,
                    false,
                    exec_ctx,
                )?;
                let bool_arr = val_arr.execute::<BoolArray>(exec_ctx)?;
                Validity::from(bool_arr.to_bit_buffer())
            } else if fields.dtype().is_nullable() {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            let field_names: FieldNames = names.into_iter().collect();
            Ok(StructArray::try_new(field_names, cols, len, validity)?.into_array())
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => decode_plan_at_plan_path(
            state,
            runtime,
            data,
            rows,
            bufs,
            masks,
            plan_path,
            cur_path,
            allow_canonicalize,
            exec_ctx,
        ),
        Plan::Sequence(seq) => {
            let Some(bounds) = rows.bounds() else {
                let out_dtype = FieldMaskOps::project_dtype(seq.dtype(), masks);
                return Canonical::try_empty(&out_dtype).map(IntoArray::into_array);
            };
            let mut chunks = Vec::new();
            let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
            for i in start_idx..seq.len() {
                let cr = seq.child_row_range(i);
                if cr.start >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                if !shifted.is_empty() {
                    if is_root {
                        state.col_cache.clear();
                    }
                    let child = seq.materialize(i, None)?;
                    let child_plan_path =
                        plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                    chunks.push(decode_plan_at_plan_path(
                        state,
                        runtime,
                        &child,
                        &shifted,
                        bufs,
                        masks,
                        &child_plan_path,
                        cur_path,
                        allow_canonicalize,
                        exec_ctx,
                    )?);
                    if is_root {
                        state.col_cache.clear();
                    }
                }
            }
            if chunks.len() == 1 {
                return Ok(chunks.remove(0));
            }
            let out_dtype = match chunks.first() {
                Some(first) => first.dtype().clone(),
                None => FieldMaskOps::project_dtype(seq.dtype(), masks),
            };
            Ok(ChunkedArray::try_new(chunks, out_dtype)?.into_array())
        }
        Plan::Concat(children) => {
            let dtype = children.dtype();
            if children.len() == 1 {
                let child_plan_path = plan_path.push(PlanStep::Child(0));
                return decode_plan_at_plan_path(
                    state,
                    runtime,
                    &children[0],
                    rows,
                    bufs,
                    masks,
                    &child_plan_path,
                    cur_path,
                    allow_canonicalize,
                    exec_ctx,
                );
            }
            let Some(bounds) = rows.bounds() else {
                let out_dtype = FieldMaskOps::project_dtype(dtype, masks);
                return Canonical::try_empty(&out_dtype).map(IntoArray::into_array);
            };
            let mut chunks = Vec::new();
            let mut offset = 0_u64;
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
                    if is_root {
                        state.col_cache.clear();
                    }
                    let child_plan_path =
                        plan_path.push(PlanStep::Child(u32::try_from(i).unwrap_or(u32::MAX)));
                    chunks.push(decode_plan_at_plan_path(
                        state,
                        runtime,
                        child,
                        &shifted,
                        bufs,
                        masks,
                        &child_plan_path,
                        cur_path,
                        allow_canonicalize,
                        exec_ctx,
                    )?);
                    if is_root {
                        state.col_cache.clear();
                    }
                }
                offset = end;
            }
            if chunks.len() == 1 {
                return Ok(chunks.remove(0));
            }
            let out_dtype = match chunks.first() {
                Some(first) => first.dtype().clone(),
                None => FieldMaskOps::project_dtype(dtype, masks),
            };
            Ok(ChunkedArray::try_new(chunks, out_dtype)?.into_array())
        }
        Plan::Dict {
            codes,
            values,
            all_values_referenced,
            share_id,
            ..
        } => {
            let codes_path = plan_path.push(PlanStep::DictCodes);
            let codes_arr = decode_plan_at_plan_path(
                state,
                runtime,
                codes,
                rows,
                bufs,
                &[FieldMask::All],
                &codes_path,
                None,
                false,
                exec_ctx,
            )?;
            let values_path = plan_path.push(PlanStep::DictValues);
            let mut values_arr = if masks.iter().any(FieldMask::matches_all) {
                runtime
                    .bindings
                    .canonical_slots
                    .get_or_decode_values(*share_id, values, || {
                        let val_rows = RowSet::from_range(0..values.row_count());
                        decode_plan_at_plan_path(
                            state,
                            runtime,
                            values,
                            &val_rows,
                            bufs,
                            masks,
                            &values_path,
                            None,
                            false,
                            exec_ctx,
                        )
                    })?
            } else {
                let val_rows = RowSet::from_range(0..values.row_count());
                decode_plan_at_plan_path(
                    state,
                    runtime,
                    values,
                    &val_rows,
                    bufs,
                    masks,
                    &values_path,
                    None,
                    false,
                    exec_ctx,
                )?
            };
            let canon_this_dict = allow_canonicalize
                && cur_path
                    .is_none_or(|p| runtime.bindings.blueprint.should_canonicalize_dict_path(p));
            if canon_this_dict
                && masks.iter().any(FieldMask::matches_all)
                && !values_arr.is_canonical()
                && !CanonicalSlots::should_sparse_take(codes_arr.len(), values_arr.len())
            {
                values_arr = runtime.bindings.canonical_slots.get_or_insert_with(
                    *share_id,
                    &values_arr,
                    |v| {
                        v.clone()
                            .execute::<Canonical>(exec_ctx)
                            .map(IntoArray::into_array)
                    },
                )?;
            }
            let mut dict_arr = DictArray::try_new(codes_arr, values_arr)?;
            if *all_values_referenced && dict_arr.len() as u64 == codes.row_count() {
                // SAFETY: `Plan::Dict` guarantees all values are referenced on an unfiltered full read.
                dict_arr = unsafe { dict_arr.set_all_values_referenced(true) };
            }
            Ok(dict_arr.into_array())
        }
        Plan::List {
            row_count,
            dtype,
            elements,
            ..
        } => {
            let Some(bounds) = rows.bounds() else {
                let pruned = FieldMaskOps::project_dtype(dtype, masks);
                return Canonical::try_empty(&pruned).map(IntoArray::into_array);
            };
            let lo = bounds.start.min(*row_count);
            let hi = bounds.end.min(*row_count);
            if lo >= hi {
                let pruned = FieldMaskOps::project_dtype(dtype, masks);
                return Canonical::try_empty(&pruned).map(IntoArray::into_array);
            }
            let resolved = state
                .get_resolved_list(plan_path, rows)
                .cloned()
                .ok_or_else(|| {
                    vortex_err!("Internal error: unresolved Plan::List in ComputeWork::execute")
                })?;
            let elem_masks = step_list_element_masks(masks);
            let elements_arr = if resolved.elem_rows.is_empty() {
                let elem_dtype = dtype
                    .as_list_element_opt()
                    .map(|d| FieldMaskOps::project_dtype(d.as_ref(), &elem_masks))
                    .ok_or_else(|| vortex_err!("expected List DType"))?;
                Canonical::try_empty(&elem_dtype)?.into_array()
            } else {
                let elem_path = plan_path.push(PlanStep::ListElements);
                decode_plan_at_plan_path(
                    state,
                    runtime,
                    elements,
                    &resolved.elem_rows,
                    bufs,
                    &elem_masks,
                    &elem_path,
                    None,
                    allow_canonicalize,
                    exec_ctx,
                )?
            };
            Ok(
                ListArray::try_new(elements_arr, resolved.offsets, resolved.validity, exec_ctx)?
                    .into_array(),
            )
        }
        Plan::Nested(_) => {
            if let Some((_, arr)) = state
                .nested_cache
                .iter()
                .find(|((p, r, m), _)| p == plan_path && r == rows && m.as_slice() == masks)
            {
                return Ok(arr.clone());
            }
            vortex_bail!("Internal error: NestedNode cache miss in ComputeWork::execute")
        }
        Plan::Lazy(_) => {
            vortex_bail!("Internal error: unexpanded Plan::Lazy in ComputeWork::execute")
        }
    }
}
