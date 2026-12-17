use std::sync::Arc;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::{Dict, DictArraySlotsExt};
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::arrays::{
    BoolArray, ConstantArray, DictArray, ExtensionArray, StructArray, VarBinView,
};
use vortex_array::dtype::{DType, FieldNames, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_functions::like::Like;
use vortex_mask::Mask;

use crate::compile::{CompiledConjunct, DictPushdownEligibility, ScanProgram, apply_bound_rebound};
use crate::morsel::CanonicalSlots;
use crate::plan::{ColumnSelection, FieldMask, FieldOrdinal, Plan, ReadBuffers, RowSet};
use crate::scan::planner::Selection;
use crate::scan::planner::evaluation::DictionaryInput;
use crate::scan::planner::fields::FieldDemand;

use super::{
    CachedDictFilter, ComputeSnapshot, LiveInputs, MorselExecution, decode_column_plan,
    selection_contains_path, subset_positional_mask,
};

#[cfg(test)]
thread_local! {
    pub(in crate::scan) static RETAINED_DICT_EVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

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
    filter_fields: &[(FieldOrdinal, Arc<Plan>, Vec<FieldMask>)],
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
        let slot = program.slot_for_field_ordinal(*id);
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

#[expect(clippy::too_many_arguments)]
pub(crate) fn cache_remaining_filter_cols(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    program: &ScanProgram,
    decode_cols: &ColumnSelection,
    c_idx: usize,
    prev_rows: &RowSet,
    target_rows: &RowSet,
    full_decoded_cols: Vec<(FieldOrdinal, ArrayRef)>,
    filter_mask: Option<&Mask>,
) {
    for (id, full_arr) in full_decoded_cols {
        let slot = program.slot_for_field_ordinal(id);
        if execution.decode_cache.col_cache.has(slot, target_rows) {
            continue;
        }
        let live = LiveInputs::new(
            program,
            decode_cols,
            snapshot.residuals(&execution.satisfaction_by_slot),
            Some(c_idx),
            &execution.morsel.plan,
        );
        if !live.field(id) {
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

fn try_eval_varbinview_fast(
    col_arr: &ArrayRef,
    col_expr: &BoundExpression,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<Mask>> {
    let Some(vbv) = col_arr.as_opt::<VarBinView>() else {
        return Ok(None);
    };
    if col_expr.children().len() != 2 {
        return Ok(None);
    }
    if let Some(opts) = col_expr.as_opt::<Compare>()
        && opts.operator() == CompareOperator::Eq
    {
        let lit_scalar = if col_expr.child(0).is_root() {
            col_expr.child(1).as_opt::<Literal>()
        } else if col_expr.child(1).is_root() {
            col_expr.child(0).as_opt::<Literal>()
        } else {
            None
        };
        if let Some(scalar) = lit_scalar
            && let Some(utf8) = scalar.as_utf8_opt().and_then(|u| u.value())
        {
            return crate::kernel::varbinview_eq_mask(vbv, utf8.as_bytes(), exec_ctx).map(Some);
        }
        return Ok(None);
    }
    if let Some(opts) = col_expr.as_opt::<Like>()
        && !opts.negated
        && !opts.case_insensitive
        && col_expr.child(0).is_root()
        && let Some(scalar) = col_expr.child(1).as_opt::<Literal>()
        && let Some(pat) = scalar.as_utf8_opt().and_then(|u| u.value())
        && !pat.contains('_')
        && !pat.contains('\\')
    {
        let pat_str = pat.as_str();
        if let Some(prefix) = pat_str.strip_suffix('%')
            && !prefix.contains('%')
        {
            return crate::kernel::varbinview_prefix_mask(vbv, prefix.as_bytes(), exec_ctx)
                .map(Some);
        }
        if let Some(inner) = pat_str.strip_prefix('%').and_then(|s| s.strip_suffix('%'))
            && !inner.contains('%')
        {
            return crate::kernel::varbinview_contains_mask(vbv, inner.as_bytes(), exec_ctx)
                .map(Some);
        }
    }
    Ok(None)
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn eval_branch_mask(
    eval: &vortex_array::expr::BoundExpression,
    sub_struct_expr: Option<&crate::compile::stats_expr::CompiledSubStructExpr>,
    cols: &[(FieldOrdinal, ArrayRef)],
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
            .apply_bound(eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }
    if !is_struct_root {
        return apply_bound_rebound(cols[0].1.clone(), eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }
    if !has_non_trivial_root_validity
        && let Some(sub) = sub_struct_expr
        && sub.col_ids.len() == cols.len()
    {
        let mut fields = Vec::with_capacity(sub.col_ids.len());
        let mut ok = true;
        for &fid in sub.col_ids.iter() {
            if let Some((_, arr)) = cols.iter().find(|(id, _)| *id == fid) {
                fields.push(arr.clone());
            } else {
                ok = false;
                break;
            }
        }
        if ok {
            let sub_struct =
                StructArray::try_new(sub.field_names.clone(), fields, len, Validity::NonNullable)?;
            return sub_struct
                .into_array()
                .apply_bound(&sub.eval)?
                .execute::<BoolArray>(exec_ctx)?
                .to_mask_fill_null_false(exec_ctx);
        }
    }
    let DType::Struct(fields_dtype, _) = root_dtype else {
        return apply_bound_rebound(cols[0].1.clone(), eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    };
    let mut names = Vec::with_capacity(cols.len());
    let mut arrays = Vec::with_capacity(cols.len());
    for (id, arr) in cols {
        if let Some(name) = fields_dtype.field_name(id.0) {
            names.push(name.clone());
            arrays.push(arr.clone());
        }
    }
    let validity = root_validity.unwrap_or(Validity::NonNullable);
    let sub_struct = StructArray::try_new(names.into(), arrays, len, validity)?.into_array();
    apply_bound_rebound(sub_struct, eval)?
        .execute::<BoolArray>(exec_ctx)?
        .to_mask_fill_null_false(exec_ctx)
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn eval_conjunct_mask(
    conjunct: &CompiledConjunct,
    static_values: Option<&CanonicalSlots>,
    cols: &[(FieldOrdinal, ArrayRef)],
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
                // Narrowing changes codes but preserves dictionary values.
                // Pin the actual values, since another plan for this field
                // can have a different code ordering or reuse a ShareId.
                // Preserve nulls for projections sharing the expression.
                let evaluated = if let Some(slots) = static_values {
                    slots.eval_or_insert_with(&eval_values, col_expr, |values| {
                        #[cfg(test)]
                        RETAINED_DICT_EVALS.set(RETAINED_DICT_EVALS.get() + 1);
                        apply_bound_rebound(values.clone(), col_expr)?
                            .execute::<BoolArray>(exec_ctx)
                            .map(IntoArray::into_array)
                    })?
                } else {
                    apply_bound_rebound(eval_values, col_expr)?
                };
                let val_mask = evaluated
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
        if let Some(mask) = try_eval_varbinview_fast(col_arr, col_expr, exec_ctx)? {
            return Ok(mask);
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
pub(in crate::scan) fn apply_dict_codes_filter(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    c_idx: usize,
    active_rows: &mut RowSet,
    dictionary: &DictionaryInput,
    cached: CachedDictFilter,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let program = &snapshot.bindings.program;
    let DictionaryInput {
        target_path,
        top_col,
        ancestor_validities,
        codes_plan,
        share_id,
        ..
    } = dictionary;
    let (top_col, share_id) = (*top_col, *share_id);
    let scope = snapshot
        .residuals(&execution.satisfaction_by_slot)
        .outstanding(c_idx, active_rows);
    let incoming = scope.len() == execution.incoming_rows;
    let ((codes_arr, mask), elapsed) = snapshot.bindings.measure(c_idx, incoming, || {
        let codes_arr =
            decode_column_plan(execution, snapshot, codes_plan, &scope, buffers, exec_ctx)?;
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
            let anc_arr =
                decode_column_plan(execution, snapshot, val_plan, &scope, buffers, exec_ctx)?;
            let anc_mask = anc_arr
                .execute::<BoolArray>(exec_ctx)?
                .to_mask_fill_null_false(exec_ctx)?;
            mask = Mask::from_buffer(&mask.to_bit_buffer() & &anc_mask.to_bit_buffer());
        }
        Ok((codes_arr, mask))
    })?;
    let len = codes_arr.len();
    let surv = mask.true_count();
    snapshot.record_filter(c_idx, elapsed, len as u64, surv as u64);
    snapshot.observe_exact(execution, c_idx, len as u64, surv as u64);
    if scope.len() < active_rows.len() {
        // Never cache a scoped code array under the complete live selection.
        if surv < len {
            let matches = scope.intersect_by_rank(&mask);
            let payload = FieldDemand::payload(program, &execution.morsel);
            let live = LiveInputs::new(
                program,
                &payload,
                snapshot.residuals(&execution.satisfaction_by_slot),
                Some(c_idx),
                &execution.morsel.plan,
            );
            *active_rows = live.apply_scoped_matches(
                &mut execution.decode_cache.col_cache,
                active_rows,
                &scope,
                &matches,
            );
        }
        return Ok(!active_rows.is_empty());
    }
    if surv == 0 {
        return Ok(false);
    }
    let decode_cols = FieldDemand::payload(program, &execution.morsel);
    let root_dtype = execution.morsel.plan.dtype();
    let in_decode = selection_contains_path(&decode_cols, target_path, root_dtype);
    let live = LiveInputs::new(
        program,
        &decode_cols,
        snapshot.residuals(&execution.satisfaction_by_slot),
        Some(c_idx),
        &execution.morsel.plan,
    );
    let still_needed = in_decode || live.filter_path(top_col, target_path);
    let canon_col = program.should_canonicalize_dict_path(target_path);
    let target_slot_opt = if target_path.parts().len() <= 1 {
        Some(program.slot_for_field_ordinal(top_col))
    } else {
        program.slot_for_path(target_path)
    };
    if surv < len {
        let prev_rows = active_rows.clone();
        *active_rows = prev_rows.intersect_by_rank(&mask);
        if !execution.decode_cache.col_cache.is_empty() {
            execution.decode_cache.col_cache.narrow_rows_live(
                &prev_rows,
                active_rows,
                &mask,
                |slot| live.slot(slot),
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
        let incoming = scope.len() == execution.incoming_rows;
        let (eval_mask, elapsed) = snapshot.bindings.measure(c_idx, incoming, || {
            let input = if partial {
                decoded
                    .clone()
                    .filter(subset_positional_mask(&cur_rows, &scope))?
            } else {
                decoded.clone()
            };
            apply_bound_rebound(input, &conj.eval)?
                .execute::<BoolArray>(exec_ctx)?
                .to_mask_fill_null_false(exec_ctx)
        })?;
        let passed = eval_mask.true_count();
        snapshot.record_filter(c_idx, elapsed, scope.len(), passed as u64);
        snapshot.observe_exact(execution, c_idx, scope.len(), passed as u64);
        let final_mask = if partial {
            let matches = scope.intersect_by_rank(&eval_mask);
            let survivors = Selection::survivors(&cur_rows, &scope, &matches);
            subset_positional_mask(&cur_rows, &survivors)
        } else {
            eval_mask
        };
        let surv = final_mask.true_count();
        if surv == 0 {
            return Ok(false);
        }
        if surv < len {
            *decoded = decoded.filter(final_mask.clone())?;
            cur_rows = cur_rows.intersect_by_rank(&final_mask);
        }
        snapshot.resolve(execution, c_idx, &cur_rows);
    }

    *live_rows = cur_rows;
    Ok(!decoded.is_empty())
}
