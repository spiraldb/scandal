use std::mem;
use std::sync::Arc;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::Mask;

use crate::compile::Blueprint;
use crate::plan::{ConjunctSatisfaction, FieldId, FieldMask, RowSet};
use crate::scan::group_by::group_by_field_names;
use crate::scan::unnest::{eval_unnest_elem_filter, execute_unnest_decode, resolve_unnest_offsets};

use super::{
    CachedDictFilter, ComputeKind, ComputeOutcome, ComputeResult, ComputeWork, ComputeWorkInner,
    DecodedOutput, DictValuesKey, LeaseState, PlanPath, apply_dict_codes_filter,
    cache_remaining_filter_cols, compute_live_slots, decode_column_plan,
    decode_plan_at_plan_path, eval_conjunct_mask, eval_dict_values_mask, execute_decode_lease,
    narrow_active_rows, plan_dtype, resolve_ready_lists, resolve_ready_lists_at_plan_path,
    subset_positional_mask,
};

impl ComputeWork {
    /// Executes this pure-CPU work unit (zero I/O, zero blocking) and returns a [`ComputeResult`]
    /// to pass back to [`crate::scan::Worker::complete`].
    pub fn execute(self) -> VortexResult<ComputeResult> {
        let mut ctx = ExecutionCtx::new(self.inner.runtime.session.clone());
        self.execute_with(&mut ctx)
    }

    /// Executes this pure-CPU work unit reusing an existing [`ExecutionCtx`].
    pub fn execute_with(self, exec_ctx: &mut ExecutionCtx) -> VortexResult<ComputeResult> {
        let ComputeWorkInner {
            runtime,
            mut state,
            bufs,
            kind,
        } = *self.inner;

        let outcome = match kind {
            ComputeKind::FilterStep {
                order,
                step,
                mut active_rows,
                eval_rows,
                is_partial,
                is_struct_root,
                root_dtype,
                root_validity_plan,
                filter_fields,
                col_needs_full,
                kv_store_meta,
            } => {
                let bp = Arc::clone(&runtime.blueprint);
                let c_idx = order[step];
                let conjunct = &bp.conjuncts[c_idx];
                if !is_partial
                    && runtime
                        .conjunct_dyn_gens
                        .as_ref()
                        .and_then(|g| g.get(c_idx))
                        .and_then(Option::as_ref)
                        .is_some()
                {
                    let live_eval = Blueprint::snapshot_dynamic_expr(&conjunct.eval);
                    if live_eval
                        .as_opt::<Literal>()
                        .and_then(|s| s.as_bool_opt())
                        .is_some_and(|b| b.value() != Some(true))
                    {
                        runtime.record_conjunct_ewma(c_idx, 100, 0);
                        let row_range = state.lease.row_range.clone();
                        let span_guard = state.span_guard.take();
                        drop(bufs);
                        drop(state);
                        return Ok(ComputeResult {
                            outcome: Box::new(ComputeOutcome::Pruned {
                                row_range,
                                span_guard,
                                kv_empty_filter: None,
                                result_cache: None,
                            }),
                        });
                    }
                }
                let decode_cols = bp.masks.decode_cols(bp.is_aggregate());

                let eval_pos_mask = if is_partial {
                    Some(subset_positional_mask(&active_rows, &eval_rows))
                } else {
                    None
                };

                let mut eval_cols: Vec<(FieldId, ArrayRef)> =
                    Vec::with_capacity(filter_fields.len());
                let mut full_decoded_cols: Vec<(FieldId, ArrayRef)> = Vec::new();

                for ((id, child, child_masks), read_full) in
                    filter_fields.into_iter().zip(col_needs_full)
                {
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    let slot = bp.slot_for_field_id(id);
                    let field_plan_path = PlanPath::root_field(id.0);
                    if let Some(cached_full) = state.col_cache.get(slot, &active_rows) {
                        let full_arr = cached_full.clone();
                        let sub_arr = match &eval_pos_mask {
                            Some(pm) => full_arr.filter(pm.clone())?,
                            None => full_arr.clone(),
                        };
                        full_decoded_cols.push((id, full_arr));
                        eval_cols.push((id, sub_arr));
                    } else if read_full {
                        let full_arr = decode_plan_at_plan_path(
                            &mut state,
                            &runtime,
                            &child,
                            &active_rows,
                            &bufs,
                            &child_masks,
                            &field_plan_path,
                            None,
                            false,
                            exec_ctx,
                        )?;
                        let sub_arr = match &eval_pos_mask {
                            Some(pm) => full_arr.filter(pm.clone())?,
                            None => full_arr.clone(),
                        };
                        if is_full_child {
                            full_decoded_cols.push((id, full_arr));
                        }
                        eval_cols.push((id, sub_arr));
                    } else {
                        let sub_arr =
                            if let Some(cached_sub) = state.col_cache.get(slot, &eval_rows) {
                                cached_sub.clone()
                            } else {
                                decode_plan_at_plan_path(
                                    &mut state,
                                    &runtime,
                                    &child,
                                    &eval_rows,
                                    &bufs,
                                    &child_masks,
                                    &field_plan_path,
                                    None,
                                    false,
                                    exec_ctx,
                                )?
                            };
                        eval_cols.push((id, sub_arr));
                    }
                }

                let root_validity = match root_validity_plan {
                    Some(vp) => {
                        let val_arr = decode_plan_at_plan_path(
                            &mut state,
                            &runtime,
                            &vp,
                            &eval_rows,
                            &bufs,
                            &[FieldMask::All],
                            &PlanPath::root_validity(),
                            None,
                            false,
                            exec_ctx,
                        )?;
                        let bool_arr = val_arr.execute::<BoolArray>(exec_ctx)?;
                        Some(Validity::from(bool_arr.to_bit_buffer()))
                    }
                    None => None,
                };

                let eval_len = usize::try_from(eval_rows.len()).unwrap_or(0);
                let eval_mask = eval_conjunct_mask(
                    conjunct,
                    &eval_cols,
                    eval_len,
                    root_dtype.as_ref(),
                    root_validity,
                    is_struct_root,
                    exec_ctx,
                )?;
                let surv_eval_count = eval_mask.true_count();
                let num_filter_cols = u64::try_from(eval_cols.len().max(1)).unwrap_or(1);
                let sel_ppm = (surv_eval_count * 1_000_000)
                    .checked_div(eval_len)
                    .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
                runtime.record_conjunct_ewma(c_idx, num_filter_cols.saturating_mul(1_000), sel_ppm);

                let survived = if !is_partial {
                    if surv_eval_count == 0 {
                        false
                    } else {
                        if surv_eval_count < eval_len {
                            let prev_rows = active_rows;
                            active_rows =
                                narrow_active_rows(&prev_rows, &eval_mask, surv_eval_count);
                            let mut live_cols = decode_cols.clone();
                            for &next_c in &order[step + 1..] {
                                if state.satisfaction.get(next_c).is_none_or(|s| !s.is_all()) {
                                    live_cols = live_cols.union(&bp.conjuncts[next_c].filter_cols);
                                }
                            }
                            let live_slots =
                                compute_live_slots(&bp, &live_cols, root_dtype.as_ref());
                            state.col_cache.narrow_rows_live(
                                &prev_rows,
                                &active_rows,
                                &eval_mask,
                                |slot| live_slots.get(slot.0).copied().unwrap_or(false),
                            );
                            cache_remaining_filter_cols(
                                &mut state,
                                &runtime,
                                &bp,
                                decode_cols,
                                root_dtype.as_ref(),
                                &order,
                                step,
                                &active_rows,
                                full_decoded_cols,
                                Some(&eval_mask),
                            );
                        } else {
                            cache_remaining_filter_cols(
                                &mut state,
                                &runtime,
                                &bp,
                                decode_cols,
                                root_dtype.as_ref(),
                                &order,
                                step,
                                &active_rows,
                                full_decoded_cols,
                                None,
                            );
                        }
                        true
                    }
                } else if surv_eval_count < eval_len {
                    let surv_eval_rows = if surv_eval_count == 0 {
                        RowSet::empty()
                    } else {
                        narrow_active_rows(&eval_rows, &eval_mask, surv_eval_count)
                    };
                    let failed_rows = eval_rows.difference(&surv_eval_rows);
                    let new_active = active_rows.difference(&failed_rows);
                    if new_active.is_empty() {
                        false
                    } else {
                        let keep_mask = subset_positional_mask(&active_rows, &new_active);
                        let mut live_cols = decode_cols.clone();
                        for &next_c in &order[step + 1..] {
                            if state.satisfaction.get(next_c).is_none_or(|s| !s.is_all()) {
                                live_cols = live_cols.union(&bp.conjuncts[next_c].filter_cols);
                            }
                        }
                        let live_slots =
                            compute_live_slots(&bp, &live_cols, root_dtype.as_ref());
                        state.col_cache.narrow_rows_live(
                            &active_rows,
                            &new_active,
                            &keep_mask,
                            |slot| live_slots.get(slot.0).copied().unwrap_or(false),
                        );
                        if !full_decoded_cols.is_empty() {
                            cache_remaining_filter_cols(
                                &mut state,
                                &runtime,
                                &bp,
                                decode_cols,
                                root_dtype.as_ref(),
                                &order,
                                step,
                                &new_active,
                                full_decoded_cols,
                                Some(&keep_mask),
                            );
                        }
                        active_rows = new_active;
                        true
                    }
                } else {
                    cache_remaining_filter_cols(
                        &mut state,
                        &runtime,
                        &bp,
                        decode_cols,
                        root_dtype.as_ref(),
                        &order,
                        step,
                        &active_rows,
                        full_decoded_cols,
                        None,
                    );
                    true
                };

                if survived {
                    if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                    if let Some(gens) = &runtime.conjunct_dyn_gens
                        && let Some(Some(dg)) = gens.get(c_idx)
                    {
                        state.note_satisfied_dyn_gen(c_idx, *dg);
                    }
                    let kv_filter_bitmap = kv_store_meta.map(|meta| (meta, active_rows.clone()));
                    ComputeOutcome::FilterStep {
                        state,
                        order,
                        next_step: step + 1,
                        active_rows,
                        bufs,
                        kv_filter_bitmap,
                    }
                } else {
                    let row_range = state.lease.row_range.clone();
                    let span_guard = state.span_guard.take();
                    let result_cache = state.pending_result_cache.take();
                    drop(bufs);
                    drop(state);
                    ComputeOutcome::Pruned {
                        row_range,
                        span_guard,
                        kv_empty_filter: kv_store_meta,
                        result_cache,
                    }
                }
            }
            ComputeKind::DictValues {
                order,
                step,
                active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                values_plan,
                share_id,
                gen_before,
            } => {
                let bp = Arc::clone(&runtime.blueprint);
                let c_idx = order[step];
                let values_key = DictValuesKey::from_values_plan(&values_plan);
                let cached_hit = runtime
                    .dict_filter_cache
                    .get(&(share_id, values_key, c_idx), gen_before);
                let cached = if let Some(hit) = cached_hit {
                    hit
                } else {
                    let conjunct = &bp.conjuncts[c_idx];
                    let val_rows = RowSet::from_range(0..values_plan.row_count());
                    let values_arr = decode_column_plan(
                        &mut state,
                        &runtime,
                        &values_plan,
                        &val_rows,
                        &bufs,
                        exec_ctx,
                    )?;
                    let val_len = values_arr.len();
                    let val_mask = if val_len == 0 {
                        Mask::new_false(0)
                    } else {
                        eval_dict_values_mask(conjunct, &target_path, &values_arr, exec_ctx)?
                    };
                    let val_bools = BoolArray::new(val_mask.to_bit_buffer(), Validity::NonNullable)
                        .into_array();
                    CachedDictFilter {
                        values_arr,
                        val_mask,
                        val_bools,
                        dyn_gen: gen_before,
                    }
                };
                ComputeOutcome::DictValues {
                    state,
                    order,
                    step,
                    active_rows,
                    target_path,
                    top_col,
                    ancestor_validities,
                    codes_plan,
                    values_plan,
                    share_id,
                    gen_before,
                    cached,
                    bufs,
                }
            }
            ComputeKind::DictCodes {
                order,
                step,
                mut active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                share_id,
                cached,
                kv_store_meta,
            } => {
                let bp = Arc::clone(&runtime.blueprint);
                let c_idx = order[step];
                let root_dtype = plan_dtype(&state.lease.plan).cloned();
                let survived = apply_dict_codes_filter(
                    &mut state,
                    &runtime,
                    &bp,
                    c_idx,
                    &order,
                    step,
                    &mut active_rows,
                    &target_path,
                    top_col,
                    &ancestor_validities,
                    &codes_plan,
                    share_id,
                    cached,
                    &bufs,
                    root_dtype.as_ref(),
                    exec_ctx,
                )?;
                if survived {
                    if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                    if let Some(gens) = &runtime.conjunct_dyn_gens
                        && let Some(Some(dg)) = gens.get(c_idx)
                    {
                        state.note_satisfied_dyn_gen(c_idx, *dg);
                    }
                    let kv_filter_bitmap = kv_store_meta.map(|meta| (meta, active_rows.clone()));
                    ComputeOutcome::FilterStep {
                        state,
                        order,
                        next_step: step + 1,
                        active_rows,
                        bufs,
                        kv_filter_bitmap,
                    }
                } else {
                    let row_range = state.lease.row_range.clone();
                    let span_guard = state.span_guard.take();
                    let result_cache = state.pending_result_cache.take();
                    drop(bufs);
                    drop(state);
                    ComputeOutcome::Pruned {
                        row_range,
                        span_guard,
                        kv_empty_filter: kv_store_meta,
                        result_cache,
                    }
                }
            }
            ComputeKind::ResolveFilterLists {
                order,
                step,
                active_rows,
                eval_rows,
                is_partial,
                root_validity_plan,
                filter_fields,
                col_needs_full,
            } => {
                let bp = Arc::clone(&runtime.blueprint);
                for ((id, child, child_masks), read_full) in
                    filter_fields.iter().zip(col_needs_full)
                {
                    let target_rows = if read_full { &active_rows } else { &eval_rows };
                    let slot = bp.slot_for_field_id(*id);
                    if state.col_cache.get(slot, target_rows).is_none()
                        && (!is_partial || state.col_cache.get(slot, &active_rows).is_none())
                    {
                        let _ = resolve_ready_lists_at_plan_path(
                            &mut state,
                            &runtime,
                            child,
                            target_rows,
                            child_masks,
                            &PlanPath::root_field(id.0),
                            false,
                            &bufs,
                            exec_ctx,
                        )?;
                    }
                }
                if let Some(vp) = &root_validity_plan {
                    let _ = resolve_ready_lists_at_plan_path(
                        &mut state,
                        &runtime,
                        vp,
                        &eval_rows,
                        &[FieldMask::All],
                        &PlanPath::root_validity(),
                        false,
                        &bufs,
                        exec_ctx,
                    )?;
                }
                ComputeOutcome::FilterStep {
                    state,
                    order,
                    next_step: step,
                    active_rows,
                    bufs,
                    kv_filter_bitmap: None,
                }
            }
            ComputeKind::ResolveProjectLists { masks } => {
                let plan = Arc::clone(&state.lease.plan);
                let rows = state.lease.live_rows.clone();
                let _ = resolve_ready_lists(
                    &mut state, &runtime, &plan, &rows, &masks, true, &bufs, exec_ctx,
                )?;
                ComputeOutcome::ProjectListsResolved { state, bufs }
            }
            ComputeKind::DecodeDistinctDictValues {
                values_plan,
                key_dtype,
            } => {
                let val_rows = RowSet::from_range(0..values_plan.row_count());
                let mut values_arr = decode_column_plan(
                    &mut state,
                    &runtime,
                    &values_plan,
                    &val_rows,
                    &bufs,
                    exec_ctx,
                )?;
                if values_arr.dtype() != &key_dtype {
                    values_arr = values_arr.cast(key_dtype)?;
                }
                let n = values_arr.len();
                let decoded = if n == 0 {
                    DecodedOutput::Empty
                } else {
                    let st = StructArray::try_new(
                        group_by_field_names(1, 0),
                        vec![values_arr],
                        n,
                        Validity::NonNullable,
                    )?
                    .into_array();
                    DecodedOutput::Project(st)
                };
                let row_range = state.lease.row_range.clone();
                let span_guard = state.span_guard.take();
                let result_cache = state.pending_result_cache.take();
                drop(bufs);
                drop(state);
                ComputeOutcome::Decoded {
                    row_range,
                    span_guard,
                    output: decoded,
                    result_cache,
                }
            }
            ComputeKind::DecodeLease => {
                let decoded = execute_decode_lease(&mut state, &runtime, &bufs, exec_ctx)?;
                let row_range = state.lease.row_range.clone();
                let span_guard = state.span_guard.take();
                let result_cache = state.pending_result_cache.take();
                // Drop `bufs` and per-lease caches immediately so `SegmentBudget` permits return
                // right when CPU decode completes!
                drop(bufs);
                drop(state);
                ComputeOutcome::Decoded {
                    row_range,
                    span_guard,
                    output: decoded,
                    result_cache,
                }
            }
            ComputeKind::UnnestResolveOffsets { target } => {
                let Some(spec) = runtime.blueprint.unnest_spec().cloned() else {
                    vortex_bail!("Internal error: UnnestResolveOffsets on non-Unnest Blueprint");
                };
                let offsets_plan =
                    resolve_unnest_offsets(&mut state, &runtime, &target, &spec, &bufs, exec_ctx)?;
                if offsets_plan.raw_elem_rows.is_empty() && !offsets_plan.has_any_synth_null {
                    let row_range = state.lease.row_range.clone();
                    let span_guard = state.span_guard.take();
                    let result_cache = state.pending_result_cache.take();
                    drop(bufs);
                    drop(state);
                    ComputeOutcome::Decoded {
                        row_range,
                        span_guard,
                        output: DecodedOutput::Empty,
                        result_cache,
                    }
                } else {
                    ComputeOutcome::UnnestOffsetsResolved {
                        state,
                        target,
                        offsets_plan,
                        bufs,
                    }
                }
            }
            ComputeKind::ResolveUnnestElemFilterLists {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            } => {
                if let Some(cu) = runtime.blueprint.compiled_unnest() {
                    let _ = resolve_ready_lists(
                        &mut state,
                        &runtime,
                        &target.elements,
                        &elem_rows,
                        &cu.masks.elem_filter_masks,
                        false,
                        &bufs,
                        exec_ctx,
                    )?;
                }
                ComputeOutcome::UnnestElemFilterListsResolved {
                    state,
                    target,
                    offsets_plan,
                    elem_rows,
                    rem_offsets,
                    bufs,
                }
            }
            ComputeKind::UnnestEvalElemFilter {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            } => {
                let Some(cu) = runtime.blueprint.compiled_unnest().cloned() else {
                    vortex_bail!("Internal error: UnnestEvalElemFilter on non-Unnest Blueprint");
                };
                let final_opt = eval_unnest_elem_filter(
                    &mut state,
                    &runtime,
                    &target,
                    &offsets_plan,
                    elem_rows,
                    &cu,
                    &bufs,
                    exec_ctx,
                )?;
                if let Some(mut final_plan) = final_opt {
                    final_plan.remaining_offsets = rem_offsets;
                    ComputeOutcome::UnnestElemFiltered {
                        state,
                        target,
                        final_plan,
                        bufs,
                    }
                } else if let Some(next_offsets) = rem_offsets {
                    state.nested_cache.clear();
                    drop(bufs);
                    ComputeOutcome::UnnestPageContinue {
                        state,
                        target,
                        next_offsets: *next_offsets,
                    }
                } else {
                    let output = flush_terminal_unnest_output(&mut state, DecodedOutput::Empty)?;
                    let row_range = state.lease.row_range.clone();
                    let span_guard = state.span_guard.take();
                    let result_cache = state.pending_result_cache.take();
                    drop(bufs);
                    drop(state);
                    ComputeOutcome::Decoded {
                        row_range,
                        span_guard,
                        output,
                        result_cache,
                    }
                }
            }
            ComputeKind::ResolveUnnestProjectLists { target, final_plan } => {
                if let Some(cu) = runtime.blueprint.compiled_unnest() {
                    let root_plan = Arc::clone(&state.lease.plan);
                    if !cu.masks.parent_masks.is_empty()
                        && !final_plan.surviving_parent_rows.is_empty()
                    {
                        let _ = resolve_ready_lists(
                            &mut state,
                            &runtime,
                            &root_plan,
                            &final_plan.surviving_parent_rows,
                            &cu.masks.parent_masks,
                            true,
                            &bufs,
                            exec_ctx,
                        )?;
                    }
                    if !cu.masks.elem_remaining_project_masks.is_empty()
                        && !final_plan.final_elem_rows.is_empty()
                    {
                        let _ = resolve_ready_lists(
                            &mut state,
                            &runtime,
                            &target.elements,
                            &final_plan.final_elem_rows,
                            &cu.masks.elem_remaining_project_masks,
                            false,
                            &bufs,
                            exec_ctx,
                        )?;
                    }
                }
                ComputeOutcome::UnnestElemFiltered {
                    state,
                    target,
                    final_plan,
                    bufs,
                }
            }
            ComputeKind::UnnestDecode {
                target,
                mut final_plan,
            } => {
                let rem_offsets = final_plan.remaining_offsets.take();
                let decoded = execute_unnest_decode(
                    &mut state, &runtime, &target, final_plan, &bufs, exec_ctx,
                )?;
                if let Some(next_offsets) = rem_offsets {
                    state.pending_result_cache = None;
                    let next_uncompleted_parent = next_offsets
                        .parent_ordinals
                        .get(next_offsets.next_entry_idx)
                        .copied();
                    state.nested_cache.clear();
                    drop(bufs);
                    ComputeOutcome::UnnestPageDecoded {
                        state,
                        target,
                        next_offsets: *next_offsets,
                        next_uncompleted_parent,
                        output: decoded,
                    }
                } else {
                    let output = flush_terminal_unnest_output(&mut state, decoded)?;
                    let row_range = state.lease.row_range.clone();
                    let span_guard = state.span_guard.take();
                    let result_cache = state.pending_result_cache.take();
                    drop(bufs);
                    drop(state);
                    ComputeOutcome::Decoded {
                        row_range,
                        span_guard,
                        output,
                        result_cache,
                    }
                }
            }
        };

        Ok(ComputeResult {
            outcome: Box::new(outcome),
        })
    }
}

fn flush_terminal_unnest_output(
    state: &mut LeaseState,
    tail: DecodedOutput,
) -> VortexResult<DecodedOutput> {
    if state.pending_unnest_subpages.is_empty() {
        return Ok(tail);
    }
    let mut chunks = mem::take(&mut state.pending_unnest_subpages);
    if let DecodedOutput::Project(arr) = tail
        && !arr.is_empty()
    {
        chunks.push(arr);
    }
    if chunks.is_empty() {
        return Ok(DecodedOutput::Empty);
    }
    if chunks.len() == 1 {
        return Ok(DecodedOutput::Project(chunks.remove(0)));
    }
    let dtype = chunks[0].dtype().clone();
    Ok(DecodedOutput::Project(
        ChunkedArray::try_new(chunks, dtype)?.into_array(),
    ))
}
