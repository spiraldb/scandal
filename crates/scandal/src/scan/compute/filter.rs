use std::sync::Arc;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::{Dict, DictArraySlotsExt};
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::arrays::{BoolArray, ConstantArray, DictArray, ExtensionArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_mask::Mask;

use crate::compile::{
    CompiledConjunct, DictPushdownEligibility, IneligibleReason, ScanProgram, apply_bound_rebound,
};
use crate::morsel::Shared;
use crate::plan::{
    ColumnSelection, DynamicExprUpdates, FieldMask, FieldOrdinal, Plan, ReadBuffers, RowSet,
};
use crate::scan::planner::Selection;
use crate::scan::planner::evaluation::DictionaryInput;
use crate::scan::planner::fields::FieldDemand;

use super::{
    CachedDictFilter, ComputeSnapshot, DictValuesKey, LiveInputs, MorselExecution,
    decode_column_plan, selection_contains_path, subset_positional_mask,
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

fn expr_has_like(expr: &BoundExpression) -> bool {
    if expr
        .as_scalar()
        .is_some_and(|sf| matches!(sf.id().as_ref(), "vortex.like" | "vortex.ilike"))
    {
        return true;
    }
    expr.children().iter().any(expr_has_like)
}

/// Dtype-independent check for ordered comparisons (`<`, `<=`, `>`, `>=`, `between`) that
/// benefit from canonical `Utf8`/`Binary` dictionary values.
pub(super) fn expr_needs_canonical_utf8_or_binary(expr: &BoundExpression) -> bool {
    if expr.as_opt::<Compare>().is_some_and(|c| {
        matches!(
            c.operator(),
            CompareOperator::Lt | CompareOperator::Lte | CompareOperator::Gt | CompareOperator::Gte
        )
    }) || expr
        .as_scalar()
        .is_some_and(|sf| sf.id().as_ref() == "vortex.between")
    {
        return true;
    }
    expr.children()
        .iter()
        .any(expr_needs_canonical_utf8_or_binary)
}

/// Returns `true` when `expr` contains an ordered comparison (`<`, `<=`, `>`, `>=`, or
/// `between`) over a variable-width `Utf8`/`Binary` array. Compressed dictionary encodings
/// (e.g. FSST) typically cannot evaluate ordered comparisons in compressed space, so without
/// memoizing canonical `values`, every chunk and dynamic cutoff update decompresses the
/// entire dictionary again. `Eq`/`NotEq` and `Like`/`ILike` stay untouched in compressed space.
pub(crate) fn expr_needs_canonical_dict_values(expr: &BoundExpression, dtype: &DType) -> bool {
    matches!(dtype, DType::Utf8(_) | DType::Binary(_)) && expr_needs_canonical_utf8_or_binary(expr)
}

#[inline]
fn values_for_static_expr(values: &ArrayRef, expr: &BoundExpression) -> ArrayRef {
    if expr_needs_canonical_dict_values(expr, values.dtype()) {
        // Keep `Shared` wrapper so ordered comparisons trigger and memoize canonicalization once.
        values.clone()
    } else {
        // Unwrap `Shared` so compressed kernels (e.g. FSST `LIKE`/`Eq`/`NotEq`) run without
        // triggering lazy canonicalization.
        Shared::unwrap_current(values)
    }
}

#[inline]
fn values_for_expr(values: &ArrayRef, expr: &BoundExpression) -> ArrayRef {
    let needs_canon = expr_needs_canonical_dict_values(expr, values.dtype())
        || (matches!(values.dtype(), DType::Utf8(_) | DType::Binary(_))
            && DynamicExprUpdates::new(expr).is_some()
            && expr_needs_canonical_utf8_or_binary(&ScanProgram::snapshot_dynamic_expr(expr)));
    if needs_canon {
        values.clone()
    } else {
        Shared::unwrap_current(values)
    }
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

#[expect(clippy::too_many_arguments)]
pub(crate) fn eval_conjunct_mask(
    conjunct: &CompiledConjunct,
    snapshot: &ComputeSnapshot,
    c_idx: usize,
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
            let codes_nullable = codes.dtype().is_nullable();
            let dyn_snap = snapshot.dynamic_conjunct_snapshot(c_idx);
            // Constant-simplified dynamic snapshots settle the predicate directly without
            // falling back to live un-snapshotted expressions or touching `eval_map`.
            if let Some((_, dsnap)) = &dyn_snap {
                if dsnap.is_const_false {
                    return Ok(Mask::new_false(len));
                }
                if dsnap.is_const_true {
                    return Ok(Mask::new_true(len));
                }
            }
            let pushdown_plan = match &dyn_snap {
                Some((cache_gen, dsnap)) => {
                    let eligible = match conjunct.dict_pushdown_for_nullability(codes_nullable) {
                        DictPushdownEligibility::Eligible(_) => true,
                        DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict) => {
                            if codes_nullable {
                                dsnap.dict_pushdown_nullable
                            } else {
                                dsnap.dict_pushdown_non_nullable
                            }
                        }
                        _ => false,
                    };
                    // Require the snapshotted single-column rewrite; never cache a live
                    // un-snapshotted expression under a dynamic generation key.
                    eligible
                        .then_some(dsnap.single_col_expr.as_ref())
                        .flatten()
                        .map(|eval_expr| {
                            let needs_canon =
                                matches!(values.dtype(), DType::Utf8(_) | DType::Binary(_))
                                    && (dsnap.needs_canonical_utf8
                                        || expr_needs_canonical_utf8_or_binary(col_expr));
                            let storage = if needs_canon {
                                values.clone()
                            } else {
                                Shared::unwrap_current(&values)
                            };
                            (storage, eval_expr, *cache_gen, true)
                        })
                }
                None => matches!(
                    conjunct.dict_pushdown_for_nullability(codes_nullable),
                    DictPushdownEligibility::Eligible(_)
                )
                .then(|| {
                    (
                        values_for_static_expr(&values, col_expr),
                        col_expr,
                        None,
                        false,
                    )
                }),
            };
            if let Some((storage_values, eval_expr, cache_gen, is_dynamic)) = pushdown_plan {
                let evaluated = if is_dynamic && cache_gen.is_none() {
                    // Concurrent dynamic update prevented a stable generation key: evaluate
                    // directly without caching so we never poison `CanonicalSlots::eval_map`.
                    let eval_values = match ext_dtype.as_ref() {
                        Some(edt) => ExtensionArray::try_new(
                            edt.with_nullability(storage_values.dtype().nullability()),
                            storage_values.clone(),
                        )?
                        .into_array(),
                        None => storage_values.clone(),
                    };
                    apply_bound_rebound(eval_values, eval_expr)?
                        .execute::<BoolArray>(exec_ctx)
                        .map(IntoArray::into_array)?
                } else {
                    let ext_key_dtype = ext_dtype.as_ref().map(|edt| {
                        DType::Extension(edt.with_nullability(storage_values.dtype().nullability()))
                    });
                    // Narrowing changes codes but preserves dictionary values.
                    // Key on storage `values.addr()` (+ ext_dtype, expr, dyn_gen) and build any
                    // `ExtensionArray` wrapper strictly inside the miss closure so Date/Timestamp/UUID
                    // dicts and dynamic conjuncts reuse cached evaluations across morsels.
                    snapshot
                        .bindings
                        .dictionaries
                        .values
                        .eval_ext_with_gen_or_insert_with(
                            &storage_values,
                            ext_key_dtype.as_ref(),
                            col_expr,
                            cache_gen,
                            |raw_storage| {
                                #[cfg(test)]
                                RETAINED_DICT_EVALS.set(RETAINED_DICT_EVALS.get() + 1);
                                let eval_values = match ext_dtype.as_ref() {
                                    Some(edt) => ExtensionArray::try_new(
                                        edt.with_nullability(raw_storage.dtype().nullability()),
                                        raw_storage.clone(),
                                    )?
                                    .into_array(),
                                    None => raw_storage.clone(),
                                };
                                apply_bound_rebound(eval_values, eval_expr)?
                                    .execute::<BoolArray>(exec_ctx)
                                    .map(IntoArray::into_array)
                            },
                        )?
                };
                let val_mask = evaluated
                    .execute::<BoolArray>(exec_ctx)?
                    .to_mask_fill_null_false(exec_ctx)?;
                if val_mask.all_false() {
                    return Ok(Mask::new_false(len));
                }
                if val_mask.all_true() && (!codes_nullable || codes.all_valid(exec_ctx)?) {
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
    let eval_expr = if let Some((fp, leaf_expr)) = &conjunct.single_path_expr
        && fp == target_path
    {
        leaf_expr
    } else {
        &conjunct.eval
    };
    let target = values_for_expr(values_arr, eval_expr);
    apply_bound_rebound(target, eval_expr)?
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
            let conj = &program.conjuncts[c_idx];
            let values_arr = cached.values_arr.clone();
            let new_mask = eval_dict_values_mask(conj, target_path, &values_arr, exec_ctx)?;
            if dictionary.shared_values && *cur_gen > cached.dyn_gen {
                snapshot.bindings.dictionaries.insert(
                    (
                        share_id,
                        DictValuesKey::from_values_plan(&dictionary.values_plan),
                        c_idx,
                    ),
                    CachedDictFilter {
                        values_arr,
                        val_mask: new_mask.clone(),
                        dyn_gen: *cur_gen,
                    },
                );
            }
            new_mask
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
            mask = &mask & &anc_mask;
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
    let more_filters_need_path = live.filter_path(top_col, target_path);
    let still_needed = in_decode || more_filters_need_path;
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
            let full_dict = DictArray::try_new(codes_arr, cached.values_arr)?.into_array();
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
        let full_dict = DictArray::try_new(codes_arr, cached.values_arr)?.into_array();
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

#[cfg(test)]
mod tests {
    use vortex_array::arrays::ConstantArray;
    use vortex_array::dtype::{DType, Nullability, PType, StructFields};
    use vortex_array::scalar::Scalar;
    use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};

    use super::{expr_needs_canonical_dict_values, values_for_expr};
    use crate::compile::EvidenceEvaluator;
    use crate::morsel::{Shared, SharedArrayExt};
    use crate::plan::{col, eq, like, lit, lt, not_eq};

    #[test]
    fn expr_needs_canonical_dict_values_only_for_ordered_utf8_binary() {
        let utf8 = DType::Utf8(Nullability::NonNullable);
        let bin = DType::Binary(Nullability::NonNullable);
        let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let struct_dt = DType::Struct(
            StructFields::new(["s"].into(), vec![utf8.clone()]),
            Nullability::NonNullable,
        );

        let lt_str = lt(col("s"), lit("m")).bind(&struct_dt).unwrap();
        let eq_str = eq(col("s"), lit("m")).bind(&struct_dt).unwrap();
        let ne_str = not_eq(col("s"), lit("")).bind(&struct_dt).unwrap();
        let like_str = like(col("s"), lit("%foo%")).bind(&struct_dt).unwrap();

        assert!(expr_needs_canonical_dict_values(&lt_str, &utf8));
        assert!(expr_needs_canonical_dict_values(&lt_str, &bin));
        assert!(!expr_needs_canonical_dict_values(&lt_str, &i64_dt));
        assert!(!expr_needs_canonical_dict_values(&eq_str, &utf8));
        assert!(!expr_needs_canonical_dict_values(&ne_str, &utf8));
        assert!(!expr_needs_canonical_dict_values(&like_str, &utf8));
    }

    #[test]
    fn shared_values_canonicalize_lazily_once_for_ordered_preds_and_stay_raw_otherwise() {
        let utf8 = DType::Utf8(Nullability::NonNullable);
        let struct_dt = DType::Struct(
            StructFields::new(["s"].into(), vec![utf8.clone()]),
            Nullability::NonNullable,
        );
        let lt_a = lt(col("s"), lit("m")).bind(&struct_dt).unwrap();
        let ne = not_eq(col("s"), lit("")).bind(&struct_dt).unwrap();

        let raw: ArrayRef = ConstantArray::new(Scalar::from("hello"), 8).into_array();
        assert!(!raw.is_canonical());
        let shared = Shared::wrap(raw.clone());
        assert!(shared.is::<Shared>());

        // Non-ordered predicate unwraps to the raw uncanonical source without materializing `Shared`.
        let untouched = values_for_expr(&shared, &ne);
        assert_eq!(untouched.addr(), raw.addr());
        assert!(
            shared
                .as_opt::<Shared>()
                .unwrap()
                .cached_canonical()
                .is_none()
        );

        // Ordered predicate keeps the `Shared` wrapper so execution memoizes canonicalization once.
        let ordered = values_for_expr(&shared, &lt_a);
        assert_eq!(ordered.addr(), shared.addr());

        let session = EvidenceEvaluator::default_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let first = ordered
            .clone()
            .execute::<Canonical>(&mut ctx)
            .unwrap()
            .into_array();
        let shared_view = shared.as_opt::<Shared>().unwrap();
        let cached = shared_view
            .cached_canonical()
            .expect("Shared should cache canonical result after execute");
        assert!(first.is_canonical());
        assert_eq!(first.addr(), cached.addr());
        assert_eq!(Shared::unwrap_current(&shared).addr(), cached.addr());

        // Second execute returns the exact same cached canonical allocation.
        let second = shared
            .clone()
            .execute::<Canonical>(&mut ctx)
            .unwrap()
            .into_array();
        assert_eq!(first.addr(), second.addr());
    }
}
