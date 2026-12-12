use std::mem;
use std::sync::Arc;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::Field;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::Mask;

use crate::compile::Blueprint;
use crate::plan::{
    ConjunctSatisfaction, FieldId, FieldMask, FieldMaskOps, Plan, ReadBuffers, RowSet,
};
use crate::scan::group_by::group_by_field_names;
use crate::scan::planner::fields::FieldDemand;
use crate::scan::unnest::{eval_unnest_elem_filter, execute_unnest_decode, resolve_unnest_offsets};

use super::{
    CachedDictFilter, ComputeKind, ComputeOutcome, ComputeResult, ComputeTask, ComputeWork,
    ComputeWorkInner, DecodedOutput, DictValuesKey, LeaseRuntime, LeaseState, PlanPath, ReadGoal,
    apply_dict_codes_filter, cache_remaining_filter_cols, compute_live_slots, decode_column_plan,
    decode_plan_at_plan_path, eval_conjunct_mask, eval_dict_values_mask, execute_decode_lease,
    masks_for_plan, narrow_active_rows, resolve_ready_lists, resolve_ready_lists_at_plan_path,
    should_use_full_span, subset_positional_mask,
};

impl ComputeWork {
    /// Executes this pure-CPU work unit (zero I/O, zero blocking) and returns a [`ComputeResult`]
    /// to pass back to [`crate::scan::Worker::complete`].
    pub fn execute(self) -> VortexResult<ComputeResult> {
        let session = match &self.inner {
            ComputeTask::Lease(work) => &work.runtime.bindings.session,
            ComputeTask::Partial(work) => &work.bindings.session,
        };
        let mut ctx = ExecutionCtx::new(session.clone());
        self.execute_with(&mut ctx)
    }

    /// Executes this pure-CPU work unit reusing an existing [`ExecutionCtx`].
    pub fn execute_with(self, exec_ctx: &mut ExecutionCtx) -> VortexResult<ComputeResult> {
        let ComputeWorkInner {
            runtime,
            mut state,
            mut bufs,
            kind,
        } = match self.inner {
            ComputeTask::Lease(work) => *work,
            ComputeTask::Partial(work) => return work.execute(self.row_start, exec_ctx),
        };

        let grant = state
            .lease
            .lease_evidence
            .grant
            .as_ref()
            .map(|g| Arc::clone(g.permit()));
        let outcome = match kind {
            ComputeKind::FilterStep {
                order,
                step,
                mut active_rows,
                eval_rows,
                is_partial,
                is_struct_root,
                root_validity_plan,
                filter_fields,
                col_needs_full,
                use_full_span,
                kv_store_meta,
            } => {
                let bp = Arc::clone(&runtime.bindings.blueprint);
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
                        let row_range = state.lease.row_range();
                        let span_guard = state.span_guard.take();
                        drop(bufs);
                        drop(state);
                        return Ok(ComputeResult {
                            grant,
                            outcome: Box::new(ComputeOutcome::Pruned {
                                row_range,
                                span_guard,
                                kv_empty_filter: None,
                                result_cache: None,
                            }),
                        });
                    }
                }
                let decode_cols = &FieldDemand::payload(&bp, &state.lease);
                let mut survived = execute_single_filter_step(
                    &mut state,
                    &runtime,
                    &bp,
                    decode_cols,
                    &order,
                    step,
                    &mut active_rows,
                    &eval_rows,
                    is_partial,
                    is_struct_root,
                    root_validity_plan.as_deref(),
                    filter_fields,
                    col_needs_full,
                    use_full_span,
                    &bufs,
                    exec_ctx,
                )?;

                let mut cur_step = step;
                if survived {
                    if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::satisfied_for(
                            runtime
                                .conjunct_dyn_gens
                                .as_ref()
                                .and_then(|g| g.get(c_idx).copied().flatten()),
                        );
                    }

                    // Synchronous multi-conjunct loop: evaluate subsequent steps whose buffers
                    // are already present in `bufs` (e.g. from Wave-1 coalescing) without
                    // bouncing back through `advance_filter_step`.
                    if kv_store_meta.is_none() {
                        survived = run_sync_filter_loop(
                            &mut state,
                            &runtime,
                            &bp,
                            &order,
                            &mut cur_step,
                            &mut active_rows,
                            &mut bufs,
                            exec_ctx,
                        )?;
                    }
                    if survived {
                        if cur_step + 1 >= order.len()
                            && kv_store_meta.is_none()
                            && !bp.is_aggregate()
                            && !bp.is_unnest()
                            && let Some(outcome) = try_chain_decode_lease(
                                &mut state,
                                &runtime,
                                &bp,
                                &active_rows,
                                &mut bufs,
                                exec_ctx,
                            )?
                        {
                            drop(bufs);
                            drop(state);
                            return Ok(ComputeResult {
                                grant,
                                outcome: Box::new(outcome),
                            });
                        }
                        let kv_filter_bitmap =
                            kv_store_meta.map(|meta| (meta, active_rows.clone()));
                        ComputeOutcome::FilterStep {
                            state,
                            order,
                            next_step: cur_step + 1,
                            active_rows,
                            bufs,
                            kv_filter_bitmap,
                        }
                    } else {
                        let row_range = state.lease.row_range();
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
                } else {
                    let row_range = state.lease.row_range();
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
                let bp = Arc::clone(&runtime.bindings.blueprint);
                let c_idx = order[step];
                let values_key = DictValuesKey::from_values_plan(&values_plan);
                let cached_hit = runtime
                    .bindings
                    .dict_filter_cache
                    .get(&(share_id, values_key.clone(), c_idx), gen_before);
                let cached = if let Some(hit) = cached_hit {
                    hit
                } else {
                    let conjunct = &bp.conjuncts[c_idx];
                    let val_rows = values_plan.dictionary_value_rows()?;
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
                    let cached = CachedDictFilter {
                        values_arr,
                        val_mask,
                        dyn_gen: gen_before,
                    };
                    runtime.bindings.dict_filter_cache.insert(
                        (share_id, values_key, c_idx),
                        gen_before,
                        cached.clone(),
                    );
                    cached
                };
                if matches!(cached.val_mask, Mask::Values(_))
                    && state.wave1_fused_filters
                    && state.kv_probed_conjuncts.is_empty()
                    && state.pending_result_cache.is_none()
                {
                    let mut active_rows = active_rows.clone();
                    let mut codes_reqs = Vec::new();
                    let mut codes_ok = state
                        .collect_reads(&bp, &codes_plan, &active_rows, &mut codes_reqs)
                        .is_ok();
                    if codes_ok {
                        for val_plan in &ancestor_validities {
                            if state
                                .collect_reads(&bp, val_plan, &active_rows, &mut codes_reqs)
                                .is_err()
                            {
                                codes_ok = false;
                                break;
                            }
                        }
                    }
                    if codes_ok && codes_reqs.iter().all(|r| bufs.satisfies_request(r)) {
                        for r in &codes_reqs {
                            let _ = bufs.ensure_subrange_entry(r);
                        }
                        let mut survived = apply_dict_codes_filter(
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
                            exec_ctx,
                        )?;
                        if survived {
                            if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                                *slot = ConjunctSatisfaction::satisfied_for(
                                    runtime
                                        .conjunct_dyn_gens
                                        .as_ref()
                                        .and_then(|g| g.get(c_idx).copied().flatten()),
                                );
                            }
                            let mut cur_step = step;
                            survived = run_sync_filter_loop(
                                &mut state,
                                &runtime,
                                &bp,
                                &order,
                                &mut cur_step,
                                &mut active_rows,
                                &mut bufs,
                                exec_ctx,
                            )?;
                            if survived {
                                if cur_step + 1 >= order.len()
                                    && !bp.is_aggregate()
                                    && !bp.is_unnest()
                                    && let Some(outcome) = try_chain_decode_lease(
                                        &mut state,
                                        &runtime,
                                        &bp,
                                        &active_rows,
                                        &mut bufs,
                                        exec_ctx,
                                    )?
                                {
                                    drop(bufs);
                                    drop(state);
                                    return Ok(ComputeResult {
                                        grant,
                                        outcome: Box::new(outcome),
                                    });
                                }
                                return Ok(ComputeResult {
                                    grant,
                                    outcome: Box::new(ComputeOutcome::FilterStep {
                                        state,
                                        order,
                                        next_step: cur_step + 1,
                                        active_rows,
                                        bufs,
                                        kv_filter_bitmap: None,
                                    }),
                                });
                            }
                        }
                        let row_range = state.lease.row_range();
                        let span_guard = state.span_guard.take();
                        let result_cache = state.pending_result_cache.take();
                        drop(bufs);
                        drop(state);
                        return Ok(ComputeResult {
                            grant,
                            outcome: Box::new(ComputeOutcome::Pruned {
                                row_range,
                                span_guard,
                                kv_empty_filter: None,
                                result_cache,
                            }),
                        });
                    }
                }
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
                let bp = Arc::clone(&runtime.bindings.blueprint);
                let c_idx = order[step];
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
                    exec_ctx,
                )?;
                if survived {
                    if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::satisfied_for(
                            runtime
                                .conjunct_dyn_gens
                                .as_ref()
                                .and_then(|g| g.get(c_idx).copied().flatten()),
                        );
                    }
                    let mut cur_step = step;
                    let mut loop_survived = true;
                    if kv_store_meta.is_none() {
                        loop_survived = run_sync_filter_loop(
                            &mut state,
                            &runtime,
                            &bp,
                            &order,
                            &mut cur_step,
                            &mut active_rows,
                            &mut bufs,
                            exec_ctx,
                        )?;
                    }
                    if loop_survived {
                        if cur_step + 1 >= order.len()
                            && kv_store_meta.is_none()
                            && !bp.is_aggregate()
                            && !bp.is_unnest()
                            && let Some(outcome) = try_chain_decode_lease(
                                &mut state,
                                &runtime,
                                &bp,
                                &active_rows,
                                &mut bufs,
                                exec_ctx,
                            )?
                        {
                            drop(bufs);
                            drop(state);
                            return Ok(ComputeResult {
                                grant,
                                outcome: Box::new(outcome),
                            });
                        }
                        let kv_filter_bitmap =
                            kv_store_meta.map(|meta| (meta, active_rows.clone()));
                        ComputeOutcome::FilterStep {
                            state,
                            order,
                            next_step: cur_step + 1,
                            active_rows,
                            bufs,
                            kv_filter_bitmap,
                        }
                    } else {
                        let row_range = state.lease.row_range();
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
                } else {
                    let row_range = state.lease.row_range();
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
                let bp = Arc::clone(&runtime.bindings.blueprint);
                for ((id, child, child_masks), read_full) in
                    filter_fields.iter().zip(col_needs_full)
                {
                    let target_rows = if read_full { &active_rows } else { &eval_rows };
                    let slot = bp.slot_for_field_id(*id);
                    if !state.selection.col_cache.has(slot, target_rows)
                        && (!is_partial || !state.selection.col_cache.has(slot, &active_rows))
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
                let val_rows = values_plan.dictionary_value_rows()?;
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
                let row_range = state.lease.row_range();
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
                let row_range = state.lease.row_range();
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
                let Some(spec) = runtime.bindings.blueprint.unnest_spec().cloned() else {
                    vortex_bail!("Internal error: UnnestResolveOffsets on non-Unnest Blueprint");
                };
                let offsets_plan =
                    resolve_unnest_offsets(&mut state, &runtime, &target, &spec, &bufs, exec_ctx)?;
                if offsets_plan.raw_elem_rows.is_empty() && !offsets_plan.has_any_synth_null {
                    let row_range = state.lease.row_range();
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
                if let Some(cu) = runtime.bindings.blueprint.compiled_unnest() {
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
                let Some(cu) = runtime.bindings.blueprint.compiled_unnest().cloned() else {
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
                    state.finish_unnest_page();
                    drop(bufs);
                    ComputeOutcome::UnnestPageContinue {
                        state,
                        target,
                        next_offsets: *next_offsets,
                    }
                } else {
                    let output = flush_terminal_unnest_output(
                        &mut state,
                        DecodedOutput::Empty,
                        runtime.bindings.reverse_row_count.is_some(),
                    )?;
                    let row_range = state.lease.row_range();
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
                if let Some(cu) = runtime.bindings.blueprint.compiled_unnest() {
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
                    let next_uncompleted_parent = next_offsets.next_parent_offset(
                        runtime.bindings.reverse_row_count.is_some(),
                        state.lease.row_range().end - state.lease.row_range().start,
                    );
                    state.finish_unnest_page();
                    drop(bufs);
                    ComputeOutcome::UnnestPageDecoded {
                        state,
                        target,
                        next_offsets: *next_offsets,
                        next_uncompleted_parent,
                        output: decoded,
                    }
                } else {
                    let output = flush_terminal_unnest_output(
                        &mut state,
                        decoded,
                        runtime.bindings.reverse_row_count.is_some(),
                    )?;
                    let row_range = state.lease.row_range();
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
            grant,
            outcome: Box::new(outcome),
        })
    }
}

fn flush_terminal_unnest_output(
    state: &mut LeaseState,
    tail: DecodedOutput,
    reverse: bool,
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
    Ok(DecodedOutput::Project(LeaseState::combine_unnest_pages(
        chunks, reverse,
    )?))
}

impl LeaseState {
    /// Pages arrive in delivery order, each decoded in physical order. Restore
    /// physical page order before the normal ordered emitter reverses rows.
    pub(crate) fn combine_unnest_pages(
        mut chunks: Vec<ArrayRef>,
        reverse: bool,
    ) -> VortexResult<ArrayRef> {
        if chunks.len() == 1 {
            return Ok(chunks.remove(0));
        }
        if reverse {
            chunks.reverse();
        }
        let dtype = chunks[0].dtype().clone();
        Ok(ChunkedArray::try_new(chunks, dtype)?.into_array())
    }
}

#[expect(clippy::too_many_arguments)]
fn execute_single_filter_step(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    bp: &Blueprint,
    decode_cols: &crate::plan::ColMask,
    order: &[usize],
    step: usize,
    active_rows: &mut RowSet,
    eval_rows: &RowSet,
    is_partial: bool,
    is_struct_root: bool,
    root_validity_plan: Option<&Plan>,
    filter_fields: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)>,
    col_needs_full: Vec<bool>,
    use_full_span: bool,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let c_idx = order[step];
    let conjunct = &bp.conjuncts[c_idx];

    if use_full_span {
        let morsel_rows = state.lease.plan.row_count();
        let morsel_len = usize::try_from(morsel_rows).unwrap_or(0);
        let full_rows = RowSet::from_range(0..morsel_rows);
        let mut eval_cols: Vec<(FieldId, ArrayRef)> = Vec::with_capacity(filter_fields.len());

        for (id, child, child_masks) in filter_fields {
            let slot = bp.slot_for_field_id(id);
            if let Some(full_arr) = state.selection.col_cache.get_full(slot, morsel_rows) {
                eval_cols.push((id, full_arr));
                continue;
            }
            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
            let full_arr = decode_plan_at_plan_path(
                state,
                runtime,
                &child,
                &full_rows,
                bufs,
                &child_masks,
                &PlanPath::root_field(id.0),
                None,
                false,
                exec_ctx,
            )?;
            if is_full_child {
                let root_dtype = state.lease.plan.dtype();
                let in_decode = decode_cols.contains_in_dtype(id, root_dtype);
                let in_later = order[step + 1..].iter().any(|&next_c| {
                    let referenced = bp.conjuncts[next_c]
                        .filter_cols
                        .contains_in_dtype(id, root_dtype);
                    referenced && state.satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                });
                if in_decode || in_later {
                    state
                        .selection
                        .col_cache
                        .insert_full(slot, morsel_rows, full_arr.clone());
                }
            }
            eval_cols.push((id, full_arr));
        }

        let full_eval_mask = eval_conjunct_mask(
            conjunct,
            &eval_cols,
            morsel_len,
            state.lease.plan.dtype(),
            None,
            is_struct_root,
            exec_ctx,
        )?;
        let decoded_bytes: u64 = eval_cols.iter().map(|(_, a)| a.nbytes()).sum();
        let cost_ns = (decoded_bytes / 64).max(250);
        if matches!(full_eval_mask, Mask::AllTrue(_)) {
            runtime.record_conjunct_ewma(c_idx, cost_ns, 1_000_000);
            return Ok(true);
        }
        if matches!(full_eval_mask, Mask::AllFalse(_))
            && !matches!(
                state.satisfaction.get(c_idx),
                Some(ConjunctSatisfaction::Partial(_))
            )
        {
            runtime.record_conjunct_ewma(c_idx, cost_ns, 0);
            return Ok(false);
        }
        let active_mask = active_rows
            .slice_to_mask(0..morsel_rows)
            .unwrap_or_else(|| Mask::new_false(morsel_len));
        let combined =
            if let Some(ConjunctSatisfaction::Partial(sat_rs)) = state.satisfaction.get(c_idx) {
                let sat_mask = sat_rs
                    .slice_to_mask(0..morsel_rows)
                    .unwrap_or_else(|| Mask::new_false(morsel_len));
                (&full_eval_mask.to_bit_buffer() | &sat_mask.to_bit_buffer())
                    & &active_mask.to_bit_buffer()
            } else {
                &full_eval_mask.to_bit_buffer() & &active_mask.to_bit_buffer()
            };
        let surv = combined.true_count();
        let active_len = usize::try_from(active_rows.len()).unwrap_or(1).max(1);
        let sel_ppm = (surv * 1_000_000)
            .checked_div(active_len)
            .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
        runtime.record_conjunct_ewma(c_idx, cost_ns, sel_ppm);

        if surv == 0 {
            return Ok(false);
        }
        if surv < active_len {
            let prev_rows = active_rows.clone();
            *active_rows = RowSet::from_mask(0, Mask::from_buffer(combined));
            if !state.selection.col_cache.is_empty() {
                let live_slots = compute_live_slots(
                    bp,
                    decode_cols,
                    &order[step + 1..],
                    &state.satisfaction,
                    state.lease.plan.dtype(),
                );
                if state
                    .selection
                    .col_cache
                    .has_live_narrowed(|slot| live_slots.get(slot.0).copied().unwrap_or(false))
                {
                    let rel_mask = subset_positional_mask(&prev_rows, active_rows);
                    state.selection.col_cache.narrow_rows_live(
                        &prev_rows,
                        active_rows,
                        &rel_mask,
                        |slot| live_slots.get(slot.0).copied().unwrap_or(false),
                    );
                } else {
                    state
                        .selection
                        .col_cache
                        .retain_live(|slot| live_slots.get(slot.0).copied().unwrap_or(false));
                }
            }
        }
        return Ok(true);
    }

    let eval_pos_mask = if is_partial {
        Some(subset_positional_mask(active_rows, eval_rows))
    } else {
        None
    };

    let mut eval_cols: Vec<(FieldId, ArrayRef)> = Vec::with_capacity(filter_fields.len());
    let mut full_decoded_cols: Vec<(FieldId, ArrayRef)> = Vec::new();

    for ((id, child, child_masks), read_full) in filter_fields.into_iter().zip(col_needs_full) {
        let is_full_child = child_masks.iter().any(FieldMask::matches_all);
        let slot = bp.slot_for_field_id(id);
        let field_plan_path = PlanPath::root_field(id.0);
        if let Some(full_arr) = state
            .selection
            .col_cache
            .get_or_materialize(slot, active_rows)?
        {
            let sub_arr = match &eval_pos_mask {
                Some(pm) => full_arr.filter(pm.clone())?,
                None => full_arr.clone(),
            };
            full_decoded_cols.push((id, full_arr));
            eval_cols.push((id, sub_arr));
        } else if read_full {
            let full_arr = decode_plan_at_plan_path(
                state,
                runtime,
                &child,
                active_rows,
                bufs,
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
            let sub_arr = if let Some(cached_sub) = state
                .selection
                .col_cache
                .get_or_materialize(slot, eval_rows)?
            {
                cached_sub
            } else {
                decode_plan_at_plan_path(
                    state,
                    runtime,
                    &child,
                    eval_rows,
                    bufs,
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
                state,
                runtime,
                vp,
                eval_rows,
                bufs,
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
        state.lease.plan.dtype(),
        root_validity,
        is_struct_root,
        exec_ctx,
    )?;
    let surv_eval_count = eval_mask.true_count();
    let decoded_bytes: u64 = eval_cols.iter().map(|(_, a)| a.nbytes()).sum();
    let cost_ns = (decoded_bytes / 64).max(250);
    let sel_ppm = (surv_eval_count * 1_000_000)
        .checked_div(eval_len)
        .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
    runtime.record_conjunct_ewma(c_idx, cost_ns, sel_ppm);

    if !is_partial {
        if surv_eval_count == 0 {
            return Ok(false);
        }
        if surv_eval_count < eval_len {
            let prev_rows = active_rows.clone();
            *active_rows = narrow_active_rows(&prev_rows, &eval_mask, surv_eval_count);
            if !state.selection.col_cache.is_empty() {
                let live_slots = compute_live_slots(
                    bp,
                    decode_cols,
                    &order[step + 1..],
                    &state.satisfaction,
                    state.lease.plan.dtype(),
                );
                state.selection.col_cache.narrow_rows_live(
                    &prev_rows,
                    active_rows,
                    &eval_mask,
                    |slot| live_slots.get(slot.0).copied().unwrap_or(false),
                );
            }
            cache_remaining_filter_cols(
                state,
                runtime,
                bp,
                decode_cols,
                order,
                step,
                &prev_rows,
                active_rows,
                full_decoded_cols,
                Some(&eval_mask),
            );
        } else {
            cache_remaining_filter_cols(
                state,
                runtime,
                bp,
                decode_cols,
                order,
                step,
                active_rows,
                active_rows,
                full_decoded_cols,
                None,
            );
        }
        Ok(true)
    } else if surv_eval_count < eval_len {
        let surv_eval_rows = if surv_eval_count == 0 {
            RowSet::empty()
        } else {
            narrow_active_rows(eval_rows, &eval_mask, surv_eval_count)
        };
        let failed_rows = eval_rows.difference(&surv_eval_rows);
        let new_active = active_rows.difference(&failed_rows);
        if new_active.is_empty() {
            return Ok(false);
        }
        let keep_mask = subset_positional_mask(active_rows, &new_active);
        if !state.selection.col_cache.is_empty() {
            let live_slots = compute_live_slots(
                bp,
                decode_cols,
                &order[step + 1..],
                &state.satisfaction,
                state.lease.plan.dtype(),
            );
            state.selection.col_cache.narrow_rows_live(
                active_rows,
                &new_active,
                &keep_mask,
                |slot| live_slots.get(slot.0).copied().unwrap_or(false),
            );
        }
        if !full_decoded_cols.is_empty() {
            cache_remaining_filter_cols(
                state,
                runtime,
                bp,
                decode_cols,
                order,
                step,
                active_rows,
                &new_active,
                full_decoded_cols,
                Some(&keep_mask),
            );
        }
        *active_rows = new_active;
        Ok(true)
    } else {
        cache_remaining_filter_cols(
            state,
            runtime,
            bp,
            decode_cols,
            order,
            step,
            active_rows,
            active_rows,
            full_decoded_cols,
            None,
        );
        Ok(true)
    }
}

fn peel_indexed(plan: &Arc<Plan>) -> Arc<Plan> {
    let mut cur = plan;
    while let Plan::Indexed { data, .. } = cur.as_ref() {
        cur = data;
    }
    Arc::clone(cur)
}

#[expect(clippy::too_many_arguments)]
fn run_sync_filter_loop(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    bp: &Blueprint,
    order: &[usize],
    cur_step: &mut usize,
    active_rows: &mut RowSet,
    bufs: &mut ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let plan_arc = Arc::clone(&state.lease.plan);
    let Plan::Struct { fields, .. } = plan_arc.as_ref() else {
        return Ok(true);
    };
    if *cur_step + 1 >= order.len()
        || (!state.wave1_fused_filters && state.selection.col_cache.is_empty())
        || !state.kv_probed_conjuncts.is_empty()
        || state.pending_result_cache.is_some()
    {
        return Ok(true);
    }
    // Only the worker schedules root validity for each conjunct's rows and
    // includes it among the ancestors when applying cached dictionary masks.
    if fields.validity()?.is_some() {
        return Ok(true);
    }
    let decode_cols = &FieldDemand::payload(bp, &state.lease);
    let morsel_rows = plan_arc.row_count();

    while *cur_step + 1 < order.len() {
        let next_step = *cur_step + 1;
        let next_c = order[next_step];
        if state
            .satisfaction
            .get(next_c)
            .is_some_and(ConjunctSatisfaction::is_all)
        {
            *cur_step = next_step;
            continue;
        }
        if runtime
            .conjunct_dyn_gens
            .as_ref()
            .and_then(|g| g.get(next_c))
            .and_then(Option::as_ref)
            .is_some()
        {
            break;
        }
        let next_conjunct = &bp.conjuncts[next_c];
        let f_masks = next_conjunct.filter_cols.to_field_masks(fields.dtype());
        let sf_opt = fields.dtype().as_struct_fields_opt();
        let Ok(resolved_raw) = fields.fields(&f_masks) else {
            break;
        };
        let next_filter_fields: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)> = resolved_raw
            .into_iter()
            .map(|(idx, p)| {
                let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                    Some(name) => FieldMaskOps::step(&f_masks, &Field::Name(name.clone())),
                    None => vec![FieldMask::All],
                };
                (FieldId(idx), peel_indexed(&p), child_masks)
            })
            .collect();
        if !next_filter_fields.iter().all(|(_, p, _)| match p.as_ref() {
            Plan::Leaf(_) => true,
            Plan::Dict { codes, values, .. } => {
                matches!(codes.as_ref(), Plan::Leaf(_)) && matches!(values.as_ref(), Plan::Leaf(_))
            }
            _ => false,
        }) {
            break;
        }
        if next_filter_fields.len() == 1
            && let Plan::Dict {
                values,
                codes,
                share_id,
                ..
            } = next_filter_fields[0].1.as_ref()
            && matches!(
                next_conjunct.dict_pushdown,
                crate::compile::DictPushdownEligibility::Eligible(_)
            )
            && let Some((target_path, _)) = &next_conjunct.single_path_expr
            && let Some(cached) = runtime.bindings.dict_filter_cache.get(
                &(*share_id, DictValuesKey::from_values_plan(values), next_c),
                0,
            )
            && matches!(cached.val_mask, Mask::Values(_))
        {
            let mut codes_reqs = Vec::new();
            if state
                .collect_reads(bp, codes, active_rows, &mut codes_reqs)
                .is_ok()
                && codes_reqs.iter().all(|r| bufs.satisfies_request(r))
            {
                for r in &codes_reqs {
                    let _ = bufs.ensure_subrange_entry(r);
                }
                let survived = apply_dict_codes_filter(
                    state,
                    runtime,
                    bp,
                    next_c,
                    order,
                    next_step,
                    active_rows,
                    target_path,
                    next_filter_fields[0].0,
                    &[],
                    codes,
                    *share_id,
                    cached,
                    bufs,
                    exec_ctx,
                )?;
                *cur_step = next_step;
                if !survived {
                    return Ok(false);
                }
                if let Some(slot) = state.satisfaction.get_mut(next_c) {
                    *slot = ConjunctSatisfaction::satisfied_for(
                        runtime
                            .conjunct_dyn_gens
                            .as_ref()
                            .and_then(|g| g.get(next_c).copied().flatten()),
                    );
                }
                continue;
            }
        }
        let next_eval_rows = state
            .satisfaction
            .get(next_c)
            .map_or_else(|| active_rows.clone(), |s| s.unsatisfied_rows(active_rows));
        if next_eval_rows.is_empty() {
            if let Some(slot) = state.satisfaction.get_mut(next_c) {
                *slot = ConjunctSatisfaction::satisfied_for(
                    runtime
                        .conjunct_dyn_gens
                        .as_ref()
                        .and_then(|g| g.get(next_c).copied().flatten()),
                );
            }
            *cur_step = next_step;
            continue;
        }
        let next_is_partial = next_eval_rows.len() < active_rows.len();
        let next_use_full_span = should_use_full_span(
            state,
            bp,
            next_conjunct,
            true,
            None,
            &next_filter_fields,
            active_rows,
            morsel_rows,
        );
        let full_rows = next_use_full_span.then(|| RowSet::from_range(0..morsel_rows));
        let mut next_col_needs_full = Vec::with_capacity(next_filter_fields.len());
        let mut reqs = Vec::new();
        let mut collect_ok = true;
        for (id, child, child_masks) in &next_filter_fields {
            let slot = bp.slot_for_field_id(*id);
            if let Some(full_rs) = &full_rows {
                next_col_needs_full.push(true);
                if state
                    .selection
                    .col_cache
                    .get_full(slot, morsel_rows)
                    .is_none()
                    && state
                        .collect_reads_at_plan_path(
                            bp,
                            child,
                            full_rs,
                            child_masks,
                            &PlanPath::root_field(id.0),
                            None,
                            &mut reqs,
                        )
                        .is_err()
                {
                    collect_ok = false;
                    break;
                }
                continue;
            }
            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
            let in_decode = decode_cols.contains_in_dtype(*id, fields.dtype());
            let read_full = !next_is_partial || (is_full_child && in_decode);
            next_col_needs_full.push(read_full);
            let target_rows: &RowSet = if read_full {
                &*active_rows
            } else {
                &next_eval_rows
            };
            if !state.selection.col_cache.has(slot, target_rows)
                && (!next_is_partial || !state.selection.col_cache.has(slot, active_rows))
                && state
                    .collect_reads_at_plan_path(
                        bp,
                        child,
                        target_rows,
                        child_masks,
                        &PlanPath::root_field(id.0),
                        None,
                        &mut reqs,
                    )
                    .is_err()
            {
                collect_ok = false;
                break;
            }
        }
        if !collect_ok || reqs.iter().any(|r| !bufs.satisfies_request(r)) {
            break;
        }
        for r in &reqs {
            let _ = bufs.ensure_subrange_entry(r);
        }
        let survived = execute_single_filter_step(
            state,
            runtime,
            bp,
            decode_cols,
            order,
            next_step,
            active_rows,
            &next_eval_rows,
            next_is_partial,
            true,
            None,
            next_filter_fields,
            next_col_needs_full,
            next_use_full_span,
            bufs,
            exec_ctx,
        )?;
        *cur_step = next_step;
        if !survived {
            return Ok(false);
        }
        if let Some(slot) = state.satisfaction.get_mut(next_c) {
            *slot = ConjunctSatisfaction::satisfied_for(
                runtime
                    .conjunct_dyn_gens
                    .as_ref()
                    .and_then(|g| g.get(next_c).copied().flatten()),
            );
        }
    }
    Ok(true)
}

fn try_chain_decode_lease(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    bp: &Blueprint,
    active_rows: &RowSet,
    bufs: &mut ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ComputeOutcome>> {
    if bp.is_aggregate()
        || bp.is_group_by()
        || bp.is_unnest()
        || !state.satisfaction.iter().all(ConjunctSatisfaction::is_all)
    {
        return Ok(None);
    }
    let decode_cols = bp.masks.decode_cols(bp.is_aggregate());
    if !state.wave1_fused_payload {
        let all_cached = decode_cols.indices().is_some_and(|ids| {
            ids.iter().all(|&id| {
                state
                    .selection
                    .col_cache
                    .has(bp.slot_for_field_id(id), active_rows)
            })
        });
        if !all_cached {
            return Ok(None);
        }
    }
    if ReadGoal::Decode.needs_stage(
        &state.lease.plan,
        &masks_for_plan(&state.lease.plan, decode_cols),
    ) {
        return Ok(None);
    }
    let mut decode_reqs = Vec::new();
    let decode_ready = state
        .collect_reads_masked(
            bp,
            &state.lease.plan,
            active_rows,
            decode_cols,
            &mut decode_reqs,
        )
        .is_ok()
        && decode_reqs.iter().all(|r| bufs.satisfies_request(r));
    if !decode_ready {
        return Ok(None);
    }
    for r in &decode_reqs {
        let _ = bufs.ensure_subrange_entry(r);
    }
    state.lease.live_rows = active_rows.clone();
    let decoded = execute_decode_lease(state, runtime, bufs, exec_ctx)?;
    let row_range = state.lease.row_range();
    let span_guard = state.span_guard.take();
    let result_cache = state.pending_result_cache.take();
    Ok(Some(ComputeOutcome::Decoded {
        row_range,
        span_guard,
        output: decoded,
        result_cache,
    }))
}
