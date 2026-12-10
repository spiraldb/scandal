use std::sync::Arc;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::{Dict, DictArraySlotsExt};
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::arrays::{BoolArray, ConstantArray, DictArray, ExtensionArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_buffer::BitBufferMut;
use vortex_functions::like::{Like, LikeAny, LikeAnyOptions};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_mask::Mask;

use crate::compile::{Blueprint, CompiledConjunct, DictPushdownEligibility, apply_bound_rebound};
use crate::morsel::CanonicalSlots;
use crate::plan::{
    ColMask, ConjunctSatisfaction, FieldId, FieldMask, FieldMaskOps, Plan, ReadBuffers, RowSet,
    ShareId,
};

use super::{
    CachedDictFilter, LeaseRuntime, LeaseState, col_mask_contains_path, decode_column_plan,
    narrow_active_rows, subset_positional_mask,
};

pub(crate) fn plan_is_rowgroup_granular(plan: &Plan) -> bool {
    match plan {
        Plan::Leaf(l) => l.prefers_full_span_eval(),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => plan_is_rowgroup_granular(data),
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
    state: &LeaseState,
    bp: &Blueprint,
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
        let slot = bp.slot_for_field_id(*id);
        if state.col_cache.get_full(slot, morsel_rows).is_some() {
            has_full_cached = true;
            true
        } else {
            !state.col_cache.has(slot, active_rows) && plan_is_rowgroup_granular(child)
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
    bp: &Blueprint,
    decode_cols: &ColMask,
    remaining_order: &[usize],
    satisfaction: &[ConjunctSatisfaction],
    root_dtype: Option<&DType>,
) -> Vec<bool> {
    let num_root = root_dtype
        .and_then(DType::as_struct_fields_opt)
        .map_or(0, |sf| sf.nfields());
    let max_slot = bp.slots.len() + num_root + 16;
    let mut live = vec![false; max_slot];

    let mark_mask = |mask: &ColMask, live: &mut Vec<bool>| {
        for (slot_idx, path) in bp.slots.iter().enumerate() {
            if col_mask_contains_path(mask, path, root_dtype) {
                if slot_idx >= live.len() {
                    live.resize(slot_idx + 1, false);
                }
                live[slot_idx] = true;
            }
        }
        if let Some(dt) = root_dtype {
            let fmasks = mask.to_field_masks(dt);
            for fid in FieldMaskOps::resolve_struct_indices(dt, &fmasks) {
                let slot = bp.slot_for_field_id(FieldId(fid)).0;
                if slot >= live.len() {
                    live.resize(slot + 1, false);
                }
                live[slot] = true;
            }
        } else if let Some(indices) = mask.indices() {
            for &fid in indices {
                let slot = bp.slot_for_field_id(fid).0;
                if slot >= live.len() {
                    live.resize(slot + 1, false);
                }
                live[slot] = true;
            }
        }
    };

    mark_mask(decode_cols, &mut live);
    for &next_c in remaining_order {
        if satisfaction.get(next_c).is_none_or(|s| !s.is_all()) {
            mark_mask(&bp.conjuncts[next_c].filter_cols, &mut live);
        }
    }
    live
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn cache_remaining_filter_cols(
    state: &mut LeaseState,
    _runtime: &LeaseRuntime,
    bp: &Blueprint,
    decode_cols: &ColMask,
    root_dtype: Option<&DType>,
    order: &[usize],
    step: usize,
    prev_rows: &RowSet,
    target_rows: &RowSet,
    full_decoded_cols: Vec<(FieldId, ArrayRef)>,
    filter_mask: Option<&Mask>,
) {
    for (id, full_arr) in full_decoded_cols {
        let slot = bp.slot_for_field_id(id);
        if state.col_cache.has(slot, target_rows) {
            continue;
        }
        let in_decode = match root_dtype {
            Some(dt) => decode_cols.contains_in_dtype(id, dt),
            None => decode_cols.contains(id),
        };
        let still_needed = in_decode
            || order[step + 1..].iter().any(|&next_c| {
                state.satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                    && bp.conjuncts[next_c].filter_cols.contains(id)
            });
        if !still_needed {
            continue;
        }
        match filter_mask {
            Some(mask) => {
                let arr_len = full_arr.len() as u64;
                if prev_rows.len() == arr_len && prev_rows.bounds() == Some(0..arr_len) {
                    state.col_cache.insert_full(slot, arr_len, full_arr);
                } else {
                    state.col_cache.insert_narrowed(
                        slot,
                        prev_rows.clone(),
                        full_arr,
                        smallvec::smallvec![mask.clone()],
                        target_rows.clone(),
                    );
                }
            }
            None => {
                state.col_cache.insert(slot, target_rows.clone(), full_arr);
            }
        }
    }
}

pub(crate) fn eval_conjunct_mask(
    conjunct: &CompiledConjunct,
    cols: &[(FieldId, ArrayRef)],
    len: usize,
    root_dtype: Option<&DType>,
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
    if !has_non_trivial_root_validity {
        let mut or_root = &conjunct.eval;
        while or_root.is::<vortex_array::scalar_fn::builtin::cast::Cast>()
            && or_root.children().len() == 1
        {
            or_root = or_root.child(0);
        }
        if or_root.as_opt::<Boolean>() == Some(&BooleanOperator::Or)
            && let Some(mask) =
                try_eval_grouped_or_mask(or_root, cols, len, root_dtype, exec_ctx)?
        {
            return Ok(mask);
        }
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
            if root_dtype.is_some_and(DType::is_nullable) {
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

    let sf_opt = root_dtype.and_then(DType::as_struct_fields_opt);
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
        if root_dtype.is_some_and(DType::is_nullable) {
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
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    bp: &Blueprint,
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
    bufs: &ReadBuffers,
    root_dtype: Option<&DType>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let codes_arr = decode_column_plan(state, runtime, codes_plan, active_rows, bufs, exec_ctx)?;
    let len = codes_arr.len();
    let val_mask = if let Some(gens) = &runtime.conjunct_dyn_gens
        && let Some(Some(cur_gen)) = gens.get(c_idx)
        && *cur_gen != cached.dyn_gen
    {
        eval_dict_values_mask(
            &bp.conjuncts[c_idx],
            target_path,
            &cached.values_arr,
            exec_ctx,
        )?
    } else {
        cached.val_mask
    };
    let mut mask = crate::kernel::eval_codes_mask(&codes_arr, &val_mask, exec_ctx)?;
    for val_plan in ancestor_validities {
        let anc_arr = decode_column_plan(state, runtime, val_plan, active_rows, bufs, exec_ctx)?;
        let anc_mask = anc_arr
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        mask = Mask::from_buffer(&mask.to_bit_buffer() & &anc_mask.to_bit_buffer());
    }
    let surv = mask.true_count();
    let cost_ns = (codes_arr.nbytes() as u64 / 64).max(250);
    let sel_ppm = (surv * 1_000_000)
        .checked_div(len)
        .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
    runtime.record_conjunct_ewma(c_idx, cost_ns, sel_ppm);
    if surv == 0 {
        return Ok(false);
    }
    let decode_cols = bp.masks.decode_cols(bp.is_aggregate());
    let in_decode = col_mask_contains_path(decode_cols, target_path, root_dtype);
    let still_needed = in_decode
        || order[step + 1..].iter().any(|&next_c| {
            state.satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                && col_mask_contains_path(
                    &bp.conjuncts[next_c].filter_cols,
                    target_path,
                    root_dtype,
                )
        });
    let canon_col = bp.should_canonicalize_dict_path(target_path);
    let target_slot_opt = if target_path.parts().len() <= 1 {
        Some(bp.slot_for_field_id(top_col))
    } else {
        bp.slot_for_path(target_path)
    };
    if surv < len {
        let prev_rows = active_rows.clone();
        *active_rows = narrow_active_rows(&prev_rows, &mask, surv);
        if !state.col_cache.is_empty() {
            let live_slots = compute_live_slots(
                bp,
                decode_cols,
                &order[step + 1..],
                &state.satisfaction,
                root_dtype,
            );
            state
                .col_cache
                .narrow_rows_live(&prev_rows, active_rows, &mask, |slot| {
                    live_slots.get(slot.0).copied().unwrap_or(false)
                });
        }
        if still_needed && let Some(target_slot) = target_slot_opt {
            let mut values_arr = cached.values_arr;
            if in_decode
                && canon_col
                && !values_arr.is_canonical()
                && !CanonicalSlots::should_sparse_take(surv, values_arr.len())
            {
                values_arr =
                    runtime
                        .canonical_slots
                        .get_or_insert_with(share_id, &values_arr, |v| {
                            v.clone()
                                .execute::<Canonical>(exec_ctx)
                                .map(IntoArray::into_array)
                        })?;
            }
            let full_dict = DictArray::try_new(codes_arr, values_arr)?.into_array();
            let dict_len = full_dict.len() as u64;
            if prev_rows.len() == dict_len && prev_rows.bounds() == Some(0..dict_len) {
                state
                    .col_cache
                    .insert_full(target_slot, dict_len, full_dict);
            } else {
                state.col_cache.insert_narrowed(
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
            values_arr =
                runtime
                    .canonical_slots
                    .get_or_insert_with(share_id, &values_arr, |v| {
                        v.clone()
                            .execute::<Canonical>(exec_ctx)
                            .map(IntoArray::into_array)
                    })?;
        }
        let full_dict = DictArray::try_new(codes_arr, values_arr)?.into_array();
        state
            .col_cache
            .insert(target_slot, active_rows.clone(), full_dict);
    }
    Ok(true)
}

pub(crate) fn apply_residual_filters_to_decoded(
    state: &LeaseState,
    runtime: &LeaseRuntime,
    decoded: &mut ArrayRef,
    live_rows: &mut RowSet,
    _root_dtype: Option<&DType>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let mut cur_rows = live_rows.clone();
    for (c_idx, conj) in runtime.blueprint.conjuncts.iter().enumerate() {
        if state
            .satisfaction
            .get(c_idx)
            .is_some_and(ConjunctSatisfaction::is_all)
        {
            continue;
        }
        let len = decoded.len();
        if len == 0 {
            return Ok(false);
        }
        let eval_mask = apply_bound_rebound(decoded.clone(), &conj.eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        let final_mask = match state.satisfaction.get(c_idx) {
            Some(ConjunctSatisfaction::Partial(sat_rs)) => {
                let sat_inter = cur_rows.intersect(sat_rs);
                if sat_inter.is_empty() {
                    eval_mask
                } else {
                    let sat_pos = subset_positional_mask(&cur_rows, &sat_inter);
                    Mask::from_buffer(&eval_mask.to_bit_buffer() | &sat_pos.to_bit_buffer())
                }
            }
            _ => eval_mask,
        };
        let surv = final_mask.true_count();
        let cost_ns = (decoded.nbytes() / 64).max(250);
        let sel_ppm = (surv * 1_000_000)
            .checked_div(len)
            .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
        runtime.record_conjunct_ewma(c_idx, cost_ns, sel_ppm);
        if surv == 0 {
            return Ok(false);
        }
        if surv < len {
            *decoded = decoded.filter(final_mask.clone())?;
            cur_rows = narrow_active_rows(&cur_rows, &final_mask, surv);
        }
    }

    *live_rows = cur_rows;
    Ok(!decoded.is_empty())
}

fn flatten_or_leaves<'a>(expr: &'a BoundExpression, out: &mut Vec<&'a BoundExpression>) {
    if expr.as_opt::<Boolean>() == Some(&BooleanOperator::Or) && expr.children().len() == 2 {
        flatten_or_leaves(expr.child(0), out);
        flatten_or_leaves(expr.child(1), out);
    } else {
        out.push(expr);
    }
}

/// Extracts `(col_name, pattern, case_insensitive)` if `expr` is a positive constant-pattern
/// `Like(GetItem(col_name, root()), Literal(utf8), negated=false)`.
fn extract_positive_like_leaf(expr: &BoundExpression) -> Option<(String, String, bool)> {
    let opts = expr.as_opt::<Like>()?;
    if opts.negated || expr.children().len() != 2 {
        return None;
    }
    let lhs = expr.child(0);
    let col_name = lhs.as_opt::<GetItem>()?;
    if lhs.children().len() != 1 || !lhs.child(0).is_root() {
        return None;
    }
    let pat_scalar = expr.child(1).as_opt::<Literal>()?;
    let pat_str = pat_scalar.as_utf8_opt()?.value()?.as_str().to_owned();
    Some((col_name.as_ref().to_owned(), pat_str, opts.case_insensitive))
}

/// Grouped short-circuit evaluation of `Boolean(Or)` trees over `Like(col, lit)` predicates.
///
/// Groups positive `Like`/`ILIKE` leaves by column (`input` before `output`), evaluates each column
/// group in ONE fused `LikeAny` pass (unpacking OnPair codes once), and short-circuits subsequent
/// columns to ONLY the rows that did not match earlier columns (0 CPU on `output` when `input`
/// matched every row!).
fn try_eval_grouped_or_mask(
    expr: &BoundExpression,
    cols: &[(FieldId, ArrayRef)],
    len: usize,
    root_dtype: Option<&DType>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<Mask>> {
    let sf = match root_dtype.and_then(DType::as_struct_fields_opt) {
        Some(sf) => sf,
        None => return Ok(None),
    };
    let mut leaves = Vec::new();
    flatten_or_leaves(expr, &mut leaves);
    if leaves.len() < 2 {
        return Ok(None);
    }

    // Only engage when every leaf is a positive constant-pattern `Like` on a top-level column.
    // Preserves order of first appearance of `(FieldId, case_insensitive)`.
    let mut groups: Vec<(FieldId, bool, Vec<String>)> = Vec::new();
    for leaf in &leaves {
        let Some((col_name, pat, ci)) = extract_positive_like_leaf(leaf) else {
            return Ok(None);
        };
        let Some(f_idx) = sf.find(col_name.as_str()) else {
            return Ok(None);
        };
        let fid = FieldId(f_idx);
        if let Some((_, _, pats)) = groups.iter_mut().find(|(id, g_ci, _)| *id == fid && *g_ci == ci)
        {
            if !pats.contains(&pat) {
                pats.push(pat);
            }
        } else {
            groups.push((fid, ci, vec![pat]));
        }
    }
    if groups.is_empty() {
        return Ok(None);
    }

    let mut acc = BitBufferMut::new_unset(len);
    let mut matched_count = 0usize;

    for (fid, ci, pats) in groups {
        if matched_count == len {
            break;
        }
        let Some((_, col_arr)) = cols.iter().find(|(id, _)| *id == fid) else {
            return Ok(None);
        };

        let eval_slice = |arr: ArrayRef, exec_ctx: &mut ExecutionCtx| -> VortexResult<Mask> {
            let bool_arr = if pats.len() == 1 {
                let pat_arr = ConstantArray::new(
                    Scalar::utf8(pats[0].as_str(), vortex_array::dtype::Nullability::NonNullable),
                    arr.len(),
                )
                .into_array();
                Like::try_new(
                    arr,
                    pat_arr,
                    vortex_functions::like::LikeOptions {
                        negated: false,
                        case_insensitive: ci,
                    },
                )?
                .into_array()
                .execute::<BoolArray>(exec_ctx)?
            } else {
                LikeAny::try_new(
                    arr,
                    LikeAnyOptions {
                        patterns: pats.clone(),
                        case_insensitive: ci,
                    },
                )?
                .into_array()
                .execute::<BoolArray>(exec_ctx)?
            };
            bool_arr.to_mask_fill_null_false(exec_ctx)
        };

        if matched_count == 0 {
            let m = eval_slice(col_arr.clone(), exec_ctx)?;
            match m {
                Mask::AllTrue(_) => {
                    return Ok(Some(Mask::new_true(len)));
                }
                Mask::AllFalse(_) => {}
                Mask::Values(vals) => {
                    for idx in vals.indices() {
                        acc.set(*idx);
                    }
                    matched_count = vals.true_count();
                }
            }
        } else if matched_count.saturating_mul(4) < len.saturating_mul(3) {
            // Fewer than 25% of rows are already matched: avoid copying >75% of the column (e.g.
            // OnPair codes) through `filter(rem_mask)` and evaluate in-place, OR-ing into `acc`.
            let m = eval_slice(col_arr.clone(), exec_ctx)?;
            match m {
                Mask::AllTrue(_) => {
                    return Ok(Some(Mask::new_true(len)));
                }
                Mask::AllFalse(_) => {}
                Mask::Values(vals) => {
                    for &idx in vals.indices() {
                        if !acc.value(idx) {
                            acc.set(idx);
                            matched_count += 1;
                        }
                    }
                }
            }
        } else {
            // Short-circuit: evaluate this column ONLY on rows not yet matched by earlier columns!
            let mut rem_indices = Vec::with_capacity(len - matched_count);
            for i in 0..len {
                if !acc.value(i) {
                    rem_indices.push(i);
                }
            }
            let rem_mask = Mask::from_indices(len, rem_indices.clone());
            let sub_arr = col_arr.filter(rem_mask)?;
            let sub_res = eval_slice(sub_arr, exec_ctx)?;
            match sub_res {
                Mask::AllTrue(_) => {
                    return Ok(Some(Mask::new_true(len)));
                }
                Mask::AllFalse(_) => {}
                Mask::Values(vals) => {
                    for &sub_idx in vals.indices() {
                        acc.set(rem_indices[sub_idx]);
                    }
                    matched_count += vals.true_count();
                }
            }
        }
    }

    if matched_count == 0 {
        Ok(Some(Mask::new_false(len)))
    } else if matched_count == len {
        Ok(Some(Mask::new_true(len)))
    } else {
        Ok(Some(Mask::from_buffer(acc.freeze())))
    }
}
