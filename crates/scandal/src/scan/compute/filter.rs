use std::sync::Arc;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::{Dict, DictArraySlotsExt};
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::arrays::{BoolArray, ConstantArray, DictArray, ExtensionArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, FieldPath};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_mask::Mask;

use crate::compile::{CompiledConjunct, DictPushdownEligibility, ScanProgram, apply_bound_rebound};
use crate::morsel::CanonicalSlots;
use crate::plan::{
    ColMask, ConjunctSatisfaction, FieldId, FieldMask, FieldMaskOps, Plan, ReadBuffers, RowSet,
    ShareId,
};
use crate::scan::planner::Selection;
use crate::scan::planner::fields::FieldDemand;

use super::{
    CachedDictFilter, ComputeSnapshot, MorselExecution, col_mask_contains_path, decode_column_plan,
    narrow_active_rows, subset_positional_mask,
};

pub(crate) fn plan_is_rowgroup_granular(plan: &Plan) -> bool {
    match plan {
        Plan::Leaf(l) => l.prefers_full_span_eval(),
        Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } => plan_is_rowgroup_granular(data),
        Plan::Dict { codes, .. } => plan_is_rowgroup_granular(codes),
        _ => false,
    }
}

fn expr_has_like(expr: &vortex_array::expr::BoundExpression) -> bool {
    if expr
        .as_scalar()
        .is_some_and(|sf| matches!(sf.id().as_ref(), "vortex.like" | "vortex.ilike"))
    {
        return true;
    }
    expr.children().iter().any(expr_has_like)
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn should_use_full_span(
    execution: &MorselExecution,
    program: &ScanProgram,
    conjunct: &CompiledConjunct,
    is_struct_root: bool,
    root_validity_plan: Option<&Arc<Plan>>,
    filter_fields: &[(FieldId, Arc<Plan>, Vec<FieldMask>)],
    active_rows: &RowSet,
    morsel_rows: u64,
) -> bool {
    if !(is_struct_root
        && root_validity_plan.is_none()
        && conjunct.is_infallible
        && active_rows.len() < morsel_rows
        && morsel_rows > 0)
    {
        return false;
    }
    let mut has_full_cached = false;
    let all_cols_ok = filter_fields.iter().all(|(id, child, _)| {
        let slot = program.slot_for_field_id(*id);
        if execution
            .decode_cache
            .col_cache
            .get_full(slot, morsel_rows)
            .is_some()
        {
            has_full_cached = true;
            true
        } else {
            !execution.decode_cache.col_cache.has(slot, active_rows)
                && plan_is_rowgroup_granular(child)
        }
    });
    if !all_cols_ok {
        return false;
    }
    if expr_has_like(&conjunct.eval) {
        return active_rows.len().saturating_mul(8) >= morsel_rows;
    }
    let scale = if has_full_cached { 128 } else { 64 };
    active_rows.len().saturating_mul(scale) >= morsel_rows
}

pub(crate) fn compute_live_slots(
    program: &ScanProgram,
    decode_cols: &ColMask,
    remaining_order: &[usize],
    satisfaction_by_slot: &[ConjunctSatisfaction],
    root_dtype: &DType,
) -> Vec<bool> {
    let num_root = root_dtype
        .as_struct_fields_opt()
        .map_or(0, |sf| sf.nfields());
    let max_slot = program.slots.len() + num_root + 16;
    let mut live = vec![false; max_slot];

    let mark_mask = |mask: &ColMask, live: &mut Vec<bool>| {
        for (slot_idx, path) in program.slots.iter().enumerate() {
            if col_mask_contains_path(mask, path, root_dtype) {
                if slot_idx >= live.len() {
                    live.resize(slot_idx + 1, false);
                }
                live[slot_idx] = true;
            }
        }
        let fmasks = mask.to_field_masks(root_dtype);
        for fid in FieldMaskOps::resolve_struct_indices(root_dtype, &fmasks) {
            let slot = program.slot_for_field_id(FieldId(fid)).0;
            if slot >= live.len() {
                live.resize(slot + 1, false);
            }
            live[slot] = true;
        }
    };

    mark_mask(decode_cols, &mut live);
    for &next_c in remaining_order {
        if satisfaction_by_slot.get(next_c).is_none_or(|s| !s.is_all()) {
            mark_mask(&program.conjuncts[next_c].filter_cols, &mut live);
        }
    }
    live
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn cache_remaining_filter_cols(
    execution: &mut MorselExecution,
    _runtime: &ComputeSnapshot,
    program: &ScanProgram,
    decode_cols: &ColMask,
    order: &[usize],
    step: usize,
    prev_rows: &RowSet,
    target_rows: &RowSet,
    full_decoded_cols: Vec<(FieldId, ArrayRef)>,
    filter_mask: Option<&Mask>,
) {
    for (id, full_arr) in full_decoded_cols {
        let slot = program.slot_for_field_id(id);
        if execution.decode_cache.col_cache.has(slot, target_rows) {
            continue;
        }
        let in_decode = decode_cols.contains_in_dtype(id, execution.morsel.plan.dtype());
        let still_needed = in_decode
            || order[step + 1..].iter().any(|&next_c| {
                execution
                    .satisfaction_by_slot
                    .get(next_c)
                    .is_none_or(|s| !s.is_all())
                    && program.conjuncts[next_c].filter_cols.contains(id)
            });
        if !still_needed {
            continue;
        }
        match filter_mask {
            Some(mask) => {
                let arr_len = full_arr.len() as u64;
                if prev_rows.len() == arr_len && prev_rows.bounds() == Some(0..arr_len) {
                    execution
                        .decode_cache
                        .col_cache
                        .insert_full(slot, arr_len, full_arr);
                } else {
                    execution.decode_cache.col_cache.insert_narrowed(
                        slot,
                        prev_rows.clone(),
                        full_arr,
                        smallvec::smallvec![mask.clone()],
                        target_rows.clone(),
                    );
                }
            }
            None => {
                execution
                    .decode_cache
                    .col_cache
                    .insert(slot, target_rows.clone(), full_arr);
            }
        }
    }
}

pub(crate) fn eval_conjunct_mask(
    conjunct: &CompiledConjunct,
    cols: &[(FieldId, ArrayRef)],
    len: usize,
    root_dtype: &DType,
    root_validity: Option<Validity>,
    is_struct_root: bool,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    if len == 0 {
        return Ok(Mask::new_false(0));
    }
    let has_non_trivial_root_validity = matches!(
        &root_validity,
        Some(Validity::Array(_) | Validity::AllInvalid)
    );
    if cols.is_empty() && !(is_struct_root && has_non_trivial_root_validity) {
        let dummy = ConstantArray::new(Scalar::null(DType::Null), len).into_array();
        return dummy
            .apply_bound(&conjunct.eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }
    if !is_struct_root {
        return apply_bound_rebound(cols[0].1.clone(), &conjunct.eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }
    if !has_non_trivial_root_validity
        && let Some((col_id, col_expr)) = &conjunct.single_col_expr
        && let Some((_, col_arr)) = cols.iter().find(|(id, _)| id == col_id)
    {
        if matches!(conjunct.dict_pushdown, DictPushdownEligibility::Eligible(_)) {
            let dict_info = if let Some(d) = col_arr.as_opt::<Dict>() {
                Some((d.codes().clone(), d.values().clone(), None))
            } else if let Some(ext) = col_arr.as_opt::<Extension>()
                && let Some(d) = ext.storage_array().as_opt::<Dict>()
            {
                Some((
                    d.codes().clone(),
                    d.values().clone(),
                    Some(ext.ext_dtype().clone()),
                ))
            } else {
                None
            };
            if let Some((codes, values, ext_dtype)) = dict_info {
                let eval_values = match ext_dtype {
                    Some(edt) => ExtensionArray::try_new(
                        edt.with_nullability(values.dtype().nullability()),
                        values,
                    )?
                    .into_array(),
                    None => values,
                };
                let val_mask = apply_bound_rebound(eval_values, col_expr)?
                    .execute::<BoolArray>(exec_ctx)?
                    .to_mask_fill_null_false(exec_ctx)?;
                if val_mask.all_false() {
                    return Ok(Mask::new_false(len));
                }
                if val_mask.all_true()
                    && (!codes.dtype().is_nullable() || codes.all_valid(exec_ctx)?)
                {
                    return Ok(Mask::new_true(len));
                }
                return crate::kernel::eval_codes_mask(&codes, &val_mask, exec_ctx);
            }
        }
        return apply_bound_rebound(col_arr.clone(), col_expr)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }
    if !has_non_trivial_root_validity
        && let Some(sub) = &conjunct.sub_struct_expr
        && sub
            .col_ids
            .iter()
            .all(|cid| cols.iter().any(|(id, _)| id == cid))
    {
        let mut arrays = Vec::with_capacity(sub.col_ids.len());
        for cid in sub.col_ids.iter() {
            if let Some((_, arr)) = cols.iter().find(|(id, _)| id == cid) {
                arrays.push(arr.clone());
            }
        }
        let struct_validity = root_validity.unwrap_or_else(|| {
            if root_dtype.is_nullable() {
                Validity::AllValid
            } else {
                Validity::NonNullable
            }
        });
        let scope = StructArray::try_new(sub.field_names.clone(), arrays, len, struct_validity)?
            .into_array();
        let evaluated = if scope.dtype() == &sub.sub_dtype {
            scope.apply_bound(&sub.eval)?
        } else {
            apply_bound_rebound(scope, &sub.eval)?
        };
        return evaluated
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }

    let sf_opt = root_dtype.as_struct_fields_opt();
    let mut names = Vec::with_capacity(cols.len());
    let mut arrays = Vec::with_capacity(cols.len());
    for (id, arr) in cols {
        let fname = sf_opt
            .and_then(|sf| sf.field_name(id.0).cloned())
            .unwrap_or_else(|| format!("c_{}", id.0).into());
        names.push(fname);
        arrays.push(arr.clone());
    }
    let struct_validity = root_validity.unwrap_or_else(|| {
        if root_dtype.is_nullable() {
            Validity::AllValid
        } else {
            Validity::NonNullable
        }
    });
    let scope =
        StructArray::try_new(FieldNames::from(names), arrays, len, struct_validity)?.into_array();
    apply_bound_rebound(scope, &conjunct.eval)?
        .execute::<BoolArray>(exec_ctx)?
        .to_mask_fill_null_false(exec_ctx)
}

pub(crate) fn eval_dict_values_mask(
    conjunct: &CompiledConjunct,
    target_path: &FieldPath,
    values_arr: &ArrayRef,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    if values_arr.is_empty() {
        return Ok(Mask::new_false(0));
    }
    if let Some((fp, leaf_expr)) = &conjunct.single_path_expr
        && fp == target_path
    {
        return apply_bound_rebound(values_arr.clone(), leaf_expr)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }
    apply_bound_rebound(values_arr.clone(), &conjunct.eval)?
        .execute::<BoolArray>(exec_ctx)?
        .to_mask_fill_null_false(exec_ctx)
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn apply_dict_codes_filter(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    program: &ScanProgram,
    c_idx: usize,
    order: &[usize],
    step: usize,
    active_rows: &mut RowSet,
    target_path: &FieldPath,
    top_col: FieldId,
    ancestor_validities: &[Arc<Plan>],
    codes_plan: &Plan,
    share_id: ShareId,
    cached: CachedDictFilter,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let codes_arr = decode_column_plan(
        execution,
        snapshot,
        codes_plan,
        active_rows,
        buffers,
        exec_ctx,
    )?;
    let len = codes_arr.len();
    let val_mask = if let Some(gens) = &snapshot.conjunct_dyn_gens
        && let Some(Some(cur_gen)) = gens.get(c_idx)
        && *cur_gen != cached.dyn_gen
    {
        eval_dict_values_mask(
            &program.conjuncts[c_idx],
            target_path,
            &cached.values_arr,
            exec_ctx,
        )?
    } else {
        cached.val_mask
    };
    let mut mask = crate::kernel::eval_codes_mask(&codes_arr, &val_mask, exec_ctx)?;
    for val_plan in ancestor_validities {
        let anc_arr = decode_column_plan(
            execution,
            snapshot,
            val_plan,
            active_rows,
            buffers,
            exec_ctx,
        )?;
        let anc_mask = anc_arr
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        mask = Mask::from_buffer(&mask.to_bit_buffer() & &anc_mask.to_bit_buffer());
    }
    let surv = mask.true_count();
    snapshot.observe_exact(execution, c_idx, len as u64, surv as u64);
    let cost_ns = (codes_arr.nbytes() as u64 / 64).max(250);
    let sel_ppm = (surv * 1_000_000)
        .checked_div(len)
        .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
    snapshot.record_conjunct_ewma(c_idx, cost_ns, sel_ppm);
    if surv == 0 {
        return Ok(false);
    }
    let decode_cols = FieldDemand::payload(program, &execution.morsel);
    let root_dtype = execution.morsel.plan.dtype();
    let in_decode = col_mask_contains_path(&decode_cols, target_path, root_dtype);
    let still_needed = in_decode
        || order[step + 1..].iter().any(|&next_c| {
            execution
                .satisfaction_by_slot
                .get(next_c)
                .is_none_or(|s| !s.is_all())
                && col_mask_contains_path(
                    &program.conjuncts[next_c].filter_cols,
                    target_path,
                    root_dtype,
                )
        });
    let canon_col = program.should_canonicalize_dict_path(target_path);
    let target_slot_opt = if target_path.parts().len() <= 1 {
        Some(program.slot_for_field_id(top_col))
    } else {
        program.slot_for_path(target_path)
    };
    if surv < len {
        let prev_rows = active_rows.clone();
        *active_rows = narrow_active_rows(&prev_rows, &mask, surv);
        if !execution.decode_cache.col_cache.is_empty() {
            let live_slots = compute_live_slots(
                program,
                &decode_cols,
                &order[step + 1..],
                &execution.satisfaction_by_slot,
                root_dtype,
            );
            execution.decode_cache.col_cache.narrow_rows_live(
                &prev_rows,
                active_rows,
                &mask,
                |slot| live_slots.get(slot.0).copied().unwrap_or(false),
            );
        }
        if still_needed && let Some(target_slot) = target_slot_opt {
            let mut values_arr = cached.values_arr;
            if in_decode
                && canon_col
                && !values_arr.is_canonical()
                && !CanonicalSlots::should_sparse_take(surv, values_arr.len())
            {
                values_arr = snapshot.bindings.dictionaries.values.get_or_insert_with(
                    share_id,
                    &values_arr,
                    |v| {
                        v.clone()
                            .execute::<Canonical>(exec_ctx)
                            .map(IntoArray::into_array)
                    },
                )?;
            }
            let full_dict = DictArray::try_new(codes_arr, values_arr)?.into_array();
            let dict_len = full_dict.len() as u64;
            if prev_rows.len() == dict_len && prev_rows.bounds() == Some(0..dict_len) {
                execution
                    .decode_cache
                    .col_cache
                    .insert_full(target_slot, dict_len, full_dict);
            } else {
                execution.decode_cache.col_cache.insert_narrowed(
                    target_slot,
                    prev_rows,
                    full_dict,
                    smallvec::smallvec![mask],
                    active_rows.clone(),
                );
            }
        }
    } else if still_needed && let Some(target_slot) = target_slot_opt {
        let mut values_arr = cached.values_arr;
        if in_decode
            && canon_col
            && !values_arr.is_canonical()
            && !CanonicalSlots::should_sparse_take(codes_arr.len(), values_arr.len())
        {
            values_arr = snapshot.bindings.dictionaries.values.get_or_insert_with(
                share_id,
                &values_arr,
                |v| {
                    v.clone()
                        .execute::<Canonical>(exec_ctx)
                        .map(IntoArray::into_array)
                },
            )?;
        }
        let full_dict = DictArray::try_new(codes_arr, values_arr)?.into_array();
        execution
            .decode_cache
            .col_cache
            .insert(target_slot, active_rows.clone(), full_dict);
    }
    Ok(true)
}

pub(crate) fn apply_residual_filters_to_decoded(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    decoded: &mut ArrayRef,
    live_rows: &mut RowSet,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let mut cur_rows = live_rows.clone();
    for (c_idx, conj) in snapshot.bindings.program.conjuncts.iter().enumerate() {
        let scope = snapshot
            .residuals(&execution.satisfaction_by_slot)
            .outstanding(c_idx, &cur_rows);
        if scope.is_empty() {
            Selection::new(&cur_rows, &mut execution.satisfaction_by_slot).promote(c_idx);
            continue;
        }
        let len = decoded.len();
        let partial = scope.len() < cur_rows.len();
        let input = if partial {
            decoded
                .clone()
                .filter(subset_positional_mask(&cur_rows, &scope))?
        } else {
            decoded.clone()
        };
        let eval_mask = apply_bound_rebound(input, &conj.eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        if snapshot.bindings.evidence_observer.is_some() {
            snapshot.observe_exact(execution, c_idx, scope.len(), eval_mask.true_count() as u64);
        }
        let final_mask = if partial {
            let matches = narrow_active_rows(&scope, &eval_mask, eval_mask.true_count());
            let survivors = Selection::survivors(&cur_rows, &scope, &matches);
            subset_positional_mask(&cur_rows, &survivors)
        } else {
            eval_mask
        };
        let surv = final_mask.true_count();
        let cost_ns = (decoded.nbytes() / 64).max(250);
        let sel_ppm = (surv * 1_000_000)
            .checked_div(len)
            .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
        snapshot.record_conjunct_ewma(c_idx, cost_ns, sel_ppm);
        if surv == 0 {
            return Ok(false);
        }
        if surv < len {
            *decoded = decoded.filter(final_mask.clone())?;
            cur_rows = narrow_active_rows(&cur_rows, &final_mask, surv);
        }
        snapshot.resolve(execution, c_idx, &cur_rows);
    }

    *live_rows = cur_rows;
    Ok(!decoded.is_empty())
}
