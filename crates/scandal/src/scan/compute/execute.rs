use std::sync::Arc;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::Field;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::Mask;

use crate::compile::ScanProgram;
use crate::plan::{
    ConjunctSatisfaction, FieldId, FieldMask, FieldMaskOps, Plan, ReadBuffers, RowSet,
};
use crate::scan::group_by::group_by_field_names;
use crate::scan::planner::fields::FieldDemand;
use crate::scan::unnest::{eval_unnest_elem_filter, execute_unnest_decode, resolve_unnest_offsets};

use super::apply_residual_filters_to_decoded;
use super::decode::decode_plan_with_cols;
use super::{
    CachedDictFilter, ComputeOutcome, ComputeOutput, ComputeSnapshot, ComputeTask, DecodedOutput,
    DictValuesKey, MorselExecution, MorselOperation, MorselTask, PlanPath, ReadGoal, ReadyCompute,
    apply_dict_codes_filter, cache_remaining_filter_cols, compute_live_slots, decode_column_plan,
    decode_morsel, decode_plan_at_plan_path, eval_conjunct_mask, eval_dict_values_mask,
    masks_for_plan, narrow_active_rows, resolve_ready_lists, resolve_ready_lists_at_plan_path,
    should_use_full_span, subset_positional_mask,
};

impl ReadyCompute {
    /// Produce the local [`ComputeOutput`]. The issuer wraps it in
    /// a [`super::ComputeResult`] for [`crate::operator::scan::ScanWorker::complete`].
    pub(super) fn execute(self) -> VortexResult<ComputeOutput> {
        let session = match &self.task {
            ComputeTask::Morsel(work) => &work.snapshot.bindings.session,
            ComputeTask::AggregatePartial(work) => &work.bindings.session,
        };
        let mut ctx = ExecutionCtx::new(session.clone());
        self.execute_with(&mut ctx)
    }

    /// Executes this pure-CPU work unit reusing an existing [`ExecutionCtx`].
    pub(in crate::scan) fn execute_with(
        self,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutput> {
        let MorselTask {
            snapshot,
            mut execution,
            mut buffers,
            operation,
        } = match self.task {
            ComputeTask::Morsel(work) => *work,
            ComputeTask::AggregatePartial(work) => {
                return work.execute(self.delivery_row_start, exec_ctx);
            }
        };

        let expansion_permit = execution
            .morsel
            .subtree_context
            .resources
            .expansion_permit
            .clone();
        let outcome = match operation {
            MorselOperation::FilterStep {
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
                let program = Arc::clone(&snapshot.bindings.program);
                let c_idx = order[step];
                let conjunct = &program.conjuncts[c_idx];
                if !is_partial
                    && snapshot
                        .conjunct_dyn_gens
                        .as_ref()
                        .and_then(|g| g.get(c_idx))
                        .and_then(Option::as_ref)
                        .is_some()
                {
                    let live_eval = ScanProgram::snapshot_dynamic_expr(&conjunct.eval);
                    if live_eval
                        .as_opt::<Literal>()
                        .and_then(|s| s.as_bool_opt())
                        .is_some_and(|b| b.value() != Some(true))
                    {
                        snapshot.record_conjunct_ewma(c_idx, 100, 0);
                        let delivery_row_range = execution.morsel.delivery_row_range();
                        drop(buffers);
                        drop(execution);
                        return Ok(ComputeOutput {
                            expansion_permit,
                            outcome: Box::new(ComputeOutcome::Pruned {
                                delivery_row_range,
                                kv_empty_filter: None,
                                result_cache: None,
                            }),
                        });
                    }
                }
                let decode_cols = &FieldDemand::payload(&program, &execution.morsel);
                let mut survived = execute_single_filter_step(
                    &mut execution,
                    &snapshot,
                    &program,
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
                    &buffers,
                    exec_ctx,
                )?;

                let mut cur_step = step;
                if survived {
                    if let Some(slot) = execution.satisfaction_by_slot.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::satisfied_for(
                            snapshot
                                .conjunct_dyn_gens
                                .as_ref()
                                .and_then(|g| g.get(c_idx).copied().flatten()),
                        );
                    }

                    // Synchronous multi-conjunct loop: evaluate subsequent steps whose buffers
                    // are already present in `buffers` (e.g. from Wave-1 coalescing) without
                    // bouncing back through `advance_filter_step`.
                    if kv_store_meta.is_none() {
                        survived = run_sync_filter_loop(
                            &mut execution,
                            &snapshot,
                            &program,
                            &order,
                            &mut cur_step,
                            &mut active_rows,
                            &mut buffers,
                            exec_ctx,
                        )?;
                    }
                    if survived {
                        if cur_step + 1 >= order.len()
                            && kv_store_meta.is_none()
                            && !program.is_aggregate()
                            && !program.is_unnest()
                            && let Some(outcome) = try_chain_morsel_decode(
                                &mut execution,
                                &snapshot,
                                &program,
                                &active_rows,
                                &mut buffers,
                                exec_ctx,
                            )?
                        {
                            drop(buffers);
                            drop(execution);
                            return Ok(ComputeOutput {
                                expansion_permit,
                                outcome: Box::new(outcome),
                            });
                        }
                        let kv_filter_bitmap =
                            kv_store_meta.map(|meta| (meta, active_rows.clone()));
                        ComputeOutcome::FilterStep {
                            execution,
                            order,
                            next_step: cur_step + 1,
                            active_rows,
                            buffers,
                            kv_filter_bitmap,
                        }
                    } else {
                        let delivery_row_range = execution.morsel.delivery_row_range();
                        let result_cache = execution.pending_result_cache.take();
                        drop(buffers);
                        drop(execution);
                        ComputeOutcome::Pruned {
                            delivery_row_range,
                            kv_empty_filter: kv_store_meta,
                            result_cache,
                        }
                    }
                } else {
                    let delivery_row_range = execution.morsel.delivery_row_range();
                    let result_cache = execution.pending_result_cache.take();
                    drop(buffers);
                    drop(execution);
                    ComputeOutcome::Pruned {
                        delivery_row_range,
                        kv_empty_filter: kv_store_meta,
                        result_cache,
                    }
                }
            }
            MorselOperation::DictValues {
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
                let program = Arc::clone(&snapshot.bindings.program);
                let c_idx = order[step];
                let values_key = DictValuesKey::from_values_plan(&values_plan);
                let cached_hit = snapshot
                    .bindings
                    .dictionaries
                    .get(&(share_id, values_key.clone(), c_idx), gen_before);
                let cached = if let Some(hit) = cached_hit {
                    hit
                } else {
                    let conjunct = &program.conjuncts[c_idx];
                    let val_rows = values_plan.dictionary_value_rows()?;
                    let values_arr = decode_column_plan(
                        &mut execution,
                        &snapshot,
                        &values_plan,
                        &val_rows,
                        &buffers,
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
                    snapshot
                        .bindings
                        .dictionaries
                        .insert((share_id, values_key, c_idx), cached.clone());
                    cached
                };
                if matches!(cached.val_mask, Mask::Values(_))
                    && execution.wave1_fused_filters
                    && execution.kv_probed_conjuncts.is_empty()
                    && execution.pending_result_cache.is_none()
                {
                    let mut active_rows = active_rows.clone();
                    let mut codes_reqs = Vec::new();
                    let mut codes_ok = execution
                        .collect_reads(&program, &codes_plan, &active_rows, &mut codes_reqs)
                        .is_ok();
                    if codes_ok {
                        for val_plan in &ancestor_validities {
                            if execution
                                .collect_reads(&program, val_plan, &active_rows, &mut codes_reqs)
                                .is_err()
                            {
                                codes_ok = false;
                                break;
                            }
                        }
                    }
                    if codes_ok && codes_reqs.iter().all(|r| buffers.satisfies_request(r)) {
                        for r in &codes_reqs {
                            let _ = buffers.ensure_subrange_entry(r);
                        }
                        let mut survived = apply_dict_codes_filter(
                            &mut execution,
                            &snapshot,
                            &program,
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
                            &buffers,
                            exec_ctx,
                        )?;
                        if survived {
                            if let Some(slot) = execution.satisfaction_by_slot.get_mut(c_idx) {
                                *slot = ConjunctSatisfaction::satisfied_for(
                                    snapshot
                                        .conjunct_dyn_gens
                                        .as_ref()
                                        .and_then(|g| g.get(c_idx).copied().flatten()),
                                );
                            }
                            let mut cur_step = step;
                            survived = run_sync_filter_loop(
                                &mut execution,
                                &snapshot,
                                &program,
                                &order,
                                &mut cur_step,
                                &mut active_rows,
                                &mut buffers,
                                exec_ctx,
                            )?;
                            if survived {
                                if cur_step + 1 >= order.len()
                                    && !program.is_aggregate()
                                    && !program.is_unnest()
                                    && let Some(outcome) = try_chain_morsel_decode(
                                        &mut execution,
                                        &snapshot,
                                        &program,
                                        &active_rows,
                                        &mut buffers,
                                        exec_ctx,
                                    )?
                                {
                                    drop(buffers);
                                    drop(execution);
                                    return Ok(ComputeOutput {
                                        expansion_permit,
                                        outcome: Box::new(outcome),
                                    });
                                }
                                return Ok(ComputeOutput {
                                    expansion_permit,
                                    outcome: Box::new(ComputeOutcome::FilterStep {
                                        execution,
                                        order,
                                        next_step: cur_step + 1,
                                        active_rows,
                                        buffers,
                                        kv_filter_bitmap: None,
                                    }),
                                });
                            }
                        }
                        let delivery_row_range = execution.morsel.delivery_row_range();
                        let result_cache = execution.pending_result_cache.take();
                        drop(buffers);
                        drop(execution);
                        return Ok(ComputeOutput {
                            expansion_permit,
                            outcome: Box::new(ComputeOutcome::Pruned {
                                delivery_row_range,
                                kv_empty_filter: None,
                                result_cache,
                            }),
                        });
                    }
                }
                ComputeOutcome::DictValues {
                    execution,
                    order,
                    step,
                    active_rows,
                    target_path,
                    top_col,
                    ancestor_validities,
                    codes_plan,
                    share_id,
                    cached,
                    buffers,
                }
            }
            MorselOperation::DictCodes {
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
                let program = Arc::clone(&snapshot.bindings.program);
                let c_idx = order[step];
                let survived = apply_dict_codes_filter(
                    &mut execution,
                    &snapshot,
                    &program,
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
                    &buffers,
                    exec_ctx,
                )?;
                if survived {
                    if let Some(slot) = execution.satisfaction_by_slot.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::satisfied_for(
                            snapshot
                                .conjunct_dyn_gens
                                .as_ref()
                                .and_then(|g| g.get(c_idx).copied().flatten()),
                        );
                    }
                    let mut cur_step = step;
                    let mut loop_survived = true;
                    if kv_store_meta.is_none() {
                        loop_survived = run_sync_filter_loop(
                            &mut execution,
                            &snapshot,
                            &program,
                            &order,
                            &mut cur_step,
                            &mut active_rows,
                            &mut buffers,
                            exec_ctx,
                        )?;
                    }
                    if loop_survived {
                        if cur_step + 1 >= order.len()
                            && kv_store_meta.is_none()
                            && !program.is_aggregate()
                            && !program.is_unnest()
                            && let Some(outcome) = try_chain_morsel_decode(
                                &mut execution,
                                &snapshot,
                                &program,
                                &active_rows,
                                &mut buffers,
                                exec_ctx,
                            )?
                        {
                            drop(buffers);
                            drop(execution);
                            return Ok(ComputeOutput {
                                expansion_permit,
                                outcome: Box::new(outcome),
                            });
                        }
                        let kv_filter_bitmap =
                            kv_store_meta.map(|meta| (meta, active_rows.clone()));
                        ComputeOutcome::FilterStep {
                            execution,
                            order,
                            next_step: cur_step + 1,
                            active_rows,
                            buffers,
                            kv_filter_bitmap,
                        }
                    } else {
                        let delivery_row_range = execution.morsel.delivery_row_range();
                        let result_cache = execution.pending_result_cache.take();
                        drop(buffers);
                        drop(execution);
                        ComputeOutcome::Pruned {
                            delivery_row_range,
                            kv_empty_filter: kv_store_meta,
                            result_cache,
                        }
                    }
                } else {
                    let delivery_row_range = execution.morsel.delivery_row_range();
                    let result_cache = execution.pending_result_cache.take();
                    drop(buffers);
                    drop(execution);
                    ComputeOutcome::Pruned {
                        delivery_row_range,
                        kv_empty_filter: kv_store_meta,
                        result_cache,
                    }
                }
            }
            MorselOperation::ResolveFilterLists {
                order,
                step,
                active_rows,
                eval_rows,
                is_partial,
                root_validity_plan,
                filter_fields,
                col_needs_full,
            } => {
                let program = Arc::clone(&snapshot.bindings.program);
                for ((id, child, child_masks), read_full) in
                    filter_fields.iter().zip(col_needs_full)
                {
                    let target_rows = if read_full { &active_rows } else { &eval_rows };
                    let slot = program.slot_for_field_id(*id);
                    if !execution.decode_cache.col_cache.has(slot, target_rows)
                        && (!is_partial
                            || !execution.decode_cache.col_cache.has(slot, &active_rows))
                    {
                        let _ = resolve_ready_lists_at_plan_path(
                            &mut execution,
                            &snapshot,
                            child,
                            target_rows,
                            child_masks,
                            &PlanPath::root_field(id.0),
                            false,
                            &buffers,
                            exec_ctx,
                        )?;
                    }
                }
                if let Some(vp) = &root_validity_plan {
                    let _ = resolve_ready_lists_at_plan_path(
                        &mut execution,
                        &snapshot,
                        vp,
                        &eval_rows,
                        &[FieldMask::All],
                        &PlanPath::root_validity(),
                        false,
                        &buffers,
                        exec_ctx,
                    )?;
                }
                ComputeOutcome::FilterStep {
                    execution,
                    order,
                    next_step: step,
                    active_rows,
                    buffers,
                    kv_filter_bitmap: None,
                }
            }
            MorselOperation::FilterParents { columns, target } => {
                let mut rows = execution.morsel.live_rows.clone();
                let mut parents = decode_plan_with_cols(
                    &mut execution,
                    &snapshot,
                    &rows,
                    &buffers,
                    &columns,
                    exec_ctx,
                )?;
                if apply_residual_filters_to_decoded(
                    &mut execution,
                    &snapshot,
                    &mut parents,
                    &mut rows,
                    exec_ctx,
                )? {
                    execution.morsel.live_rows = rows;
                    execution.finish_unnest_page();
                    ComputeOutcome::ParentsFiltered {
                        execution,
                        target,
                        buffers,
                    }
                } else {
                    ComputeOutcome::Pruned {
                        delivery_row_range: execution.morsel.delivery_row_range(),
                        kv_empty_filter: None,
                        result_cache: execution.pending_result_cache.take(),
                    }
                }
            }
            MorselOperation::ResolveProjectLists { masks, input } => {
                let plan = Arc::clone(&execution.morsel.plan);
                let rows = execution.morsel.live_rows.clone();
                let _ = resolve_ready_lists(
                    &mut execution,
                    &snapshot,
                    &plan,
                    &rows,
                    &masks,
                    true,
                    &buffers,
                    exec_ctx,
                )?;
                ComputeOutcome::ProjectListsResolved {
                    execution,
                    buffers,
                    input,
                }
            }
            MorselOperation::DecodeDistinctDictValues {
                values_plan,
                key_dtype,
            } => {
                let val_rows = values_plan.dictionary_value_rows()?;
                let mut values_arr = decode_column_plan(
                    &mut execution,
                    &snapshot,
                    &values_plan,
                    &val_rows,
                    &buffers,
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
                let delivery_row_range = execution.morsel.delivery_row_range();
                let result_cache = execution.pending_result_cache.take();
                drop(buffers);
                drop(execution);
                ComputeOutcome::Decoded {
                    delivery_row_range,
                    output: decoded,
                    result_cache,
                }
            }
            MorselOperation::Decode => {
                let decoded = decode_morsel(&mut execution, &snapshot, &buffers, exec_ctx)?;
                let delivery_row_range = execution.morsel.delivery_row_range();
                let result_cache = execution.pending_result_cache.take();
                // Drop `buffers` and per-morsel caches immediately so `SegmentBudget` permits return
                // right when CPU decode completes!
                drop(buffers);
                drop(execution);
                ComputeOutcome::Decoded {
                    delivery_row_range,
                    output: decoded,
                    result_cache,
                }
            }
            MorselOperation::UnnestResolveOffsets { target } => {
                let Some(spec) = snapshot.bindings.program.unnest_spec().cloned() else {
                    vortex_bail!("Internal error: UnnestResolveOffsets on non-Unnest ScanProgram");
                };
                let offsets_plan = resolve_unnest_offsets(
                    &mut execution,
                    &snapshot,
                    &target,
                    &spec,
                    &buffers,
                    exec_ctx,
                )?;
                if offsets_plan.raw_elem_rows.is_empty() && !offsets_plan.has_any_synth_null {
                    let delivery_row_range = execution.morsel.delivery_row_range();
                    let result_cache = execution.pending_result_cache.take();
                    drop(buffers);
                    drop(execution);
                    ComputeOutcome::Decoded {
                        delivery_row_range,
                        output: DecodedOutput::Empty,
                        result_cache,
                    }
                } else {
                    ComputeOutcome::UnnestOffsetsResolved {
                        execution,
                        target,
                        offsets_plan,
                        buffers,
                    }
                }
            }
            MorselOperation::ResolveUnnestElemFilterLists {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            } => {
                if let Some(cu) = snapshot.bindings.program.compiled_unnest() {
                    let _ = resolve_ready_lists(
                        &mut execution,
                        &snapshot,
                        &target.elements,
                        &elem_rows,
                        &cu.masks.elem_filter_masks,
                        false,
                        &buffers,
                        exec_ctx,
                    )?;
                }
                ComputeOutcome::UnnestElemFilterListsResolved {
                    execution,
                    target,
                    offsets_plan,
                    elem_rows,
                    rem_offsets,
                    buffers,
                }
            }
            MorselOperation::UnnestEvalElemFilter {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            } => {
                let Some(cu) = snapshot.bindings.program.compiled_unnest().cloned() else {
                    vortex_bail!("Internal error: UnnestEvalElemFilter on non-Unnest ScanProgram");
                };
                let final_opt = eval_unnest_elem_filter(
                    &mut execution,
                    &snapshot,
                    &target,
                    &offsets_plan,
                    elem_rows,
                    &cu,
                    &buffers,
                    exec_ctx,
                )?;
                if let Some(mut final_plan) = final_opt {
                    final_plan.remaining_offsets = rem_offsets;
                    ComputeOutcome::UnnestElemFiltered {
                        execution,
                        target,
                        final_plan,
                        buffers,
                    }
                } else if let Some(next_offsets) = rem_offsets {
                    execution.pending_result_cache = None;
                    execution.finish_unnest_page();
                    drop(buffers);
                    ComputeOutcome::UnnestPage {
                        output: None,
                        execution,
                        target,
                        next_offsets: *next_offsets,
                    }
                } else {
                    let output = DecodedOutput::Empty;
                    let delivery_row_range = execution.morsel.delivery_row_range();
                    let result_cache = execution.pending_result_cache.take();
                    drop(buffers);
                    drop(execution);
                    ComputeOutcome::Decoded {
                        delivery_row_range,
                        output,
                        result_cache,
                    }
                }
            }
            MorselOperation::ResolveUnnestProjectLists { target, final_plan } => {
                if let Some(cu) = snapshot.bindings.program.compiled_unnest() {
                    let root_plan = Arc::clone(&execution.morsel.plan);
                    if !cu.masks.parent_masks.is_empty()
                        && !final_plan.surviving_parent_rows.is_empty()
                    {
                        let _ = resolve_ready_lists(
                            &mut execution,
                            &snapshot,
                            &root_plan,
                            &final_plan.surviving_parent_rows,
                            &cu.masks.parent_masks,
                            true,
                            &buffers,
                            exec_ctx,
                        )?;
                    }
                    if !cu.masks.elem_remaining_project_masks.is_empty()
                        && !final_plan.final_elem_rows.is_empty()
                    {
                        let _ = resolve_ready_lists(
                            &mut execution,
                            &snapshot,
                            &target.elements,
                            &final_plan.final_elem_rows,
                            &cu.masks.elem_remaining_project_masks,
                            false,
                            &buffers,
                            exec_ctx,
                        )?;
                    }
                }
                ComputeOutcome::UnnestElemFiltered {
                    execution,
                    target,
                    final_plan,
                    buffers,
                }
            }
            MorselOperation::UnnestDecode {
                target,
                mut final_plan,
            } => {
                let rem_offsets = final_plan.remaining_offsets.take();
                let decoded = execute_unnest_decode(
                    &mut execution,
                    &snapshot,
                    &target,
                    final_plan,
                    &buffers,
                    exec_ctx,
                )?;
                if let Some(next_offsets) = rem_offsets {
                    execution.pending_result_cache = None;
                    execution.finish_unnest_page();
                    drop(buffers);
                    ComputeOutcome::UnnestPage {
                        execution,
                        target,
                        next_offsets: *next_offsets,
                        output: decoded,
                    }
                } else {
                    let output = decoded.map_or(DecodedOutput::Empty, DecodedOutput::Project);
                    let delivery_row_range = execution.morsel.delivery_row_range();
                    let result_cache = execution.pending_result_cache.take();
                    drop(buffers);
                    drop(execution);
                    ComputeOutcome::Decoded {
                        delivery_row_range,
                        output,
                        result_cache,
                    }
                }
            }
        };

        Ok(ComputeOutput {
            expansion_permit,
            outcome: Box::new(outcome),
        })
    }
}

#[expect(clippy::too_many_arguments)]
fn execute_single_filter_step(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    program: &ScanProgram,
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
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let c_idx = order[step];
    let conjunct = &program.conjuncts[c_idx];

    if use_full_span {
        let morsel_rows = execution.morsel.plan.estimated_physical_rows();
        let morsel_len = usize::try_from(morsel_rows).unwrap_or(0);
        let full_rows = RowSet::from_range(0..morsel_rows);
        let mut eval_cols: Vec<(FieldId, ArrayRef)> = Vec::with_capacity(filter_fields.len());

        for (id, child, child_masks) in filter_fields {
            let slot = program.slot_for_field_id(id);
            if let Some(full_arr) = execution.decode_cache.col_cache.get_full(slot, morsel_rows) {
                eval_cols.push((id, full_arr));
                continue;
            }
            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
            let full_arr = decode_plan_at_plan_path(
                execution,
                snapshot,
                &child,
                &full_rows,
                buffers,
                &child_masks,
                &PlanPath::root_field(id.0),
                None,
                false,
                exec_ctx,
            )?;
            if is_full_child {
                let root_dtype = execution.morsel.plan.dtype();
                let in_decode = decode_cols.contains_in_dtype(id, root_dtype);
                let in_later = order[step + 1..].iter().any(|&next_c| {
                    let referenced = program.conjuncts[next_c]
                        .filter_cols
                        .contains_in_dtype(id, root_dtype);
                    referenced
                        && execution
                            .satisfaction_by_slot
                            .get(next_c)
                            .is_none_or(|s| !s.is_all())
                });
                if in_decode || in_later {
                    execution.decode_cache.col_cache.insert_full(
                        slot,
                        morsel_rows,
                        full_arr.clone(),
                    );
                }
            }
            eval_cols.push((id, full_arr));
        }

        let full_eval_mask = eval_conjunct_mask(
            conjunct,
            &eval_cols,
            morsel_len,
            execution.morsel.plan.dtype(),
            None,
            is_struct_root,
            exec_ctx,
        )?;
        let decoded_bytes: u64 = eval_cols.iter().map(|(_, a)| a.nbytes()).sum();
        let cost_ns = (decoded_bytes / 64).max(250);
        if matches!(full_eval_mask, Mask::AllTrue(_)) {
            snapshot.record_conjunct_ewma(c_idx, cost_ns, 1_000_000);
            return Ok(true);
        }
        if matches!(full_eval_mask, Mask::AllFalse(_))
            && !matches!(
                execution.satisfaction_by_slot.get(c_idx),
                Some(ConjunctSatisfaction::Partial(_))
            )
        {
            snapshot.record_conjunct_ewma(c_idx, cost_ns, 0);
            return Ok(false);
        }
        let active_mask = active_rows
            .slice_to_mask(0..morsel_rows)
            .unwrap_or_else(|| Mask::new_false(morsel_len));
        let combined = if let Some(ConjunctSatisfaction::Partial(sat_rs)) =
            execution.satisfaction_by_slot.get(c_idx)
        {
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
        snapshot.record_conjunct_ewma(c_idx, cost_ns, sel_ppm);

        if surv == 0 {
            return Ok(false);
        }
        if surv < active_len {
            let prev_rows = active_rows.clone();
            *active_rows = RowSet::from_mask(0, Mask::from_buffer(combined));
            if !execution.decode_cache.col_cache.is_empty() {
                let live_slots = compute_live_slots(
                    program,
                    decode_cols,
                    &order[step + 1..],
                    &execution.satisfaction_by_slot,
                    execution.morsel.plan.dtype(),
                );
                if execution
                    .decode_cache
                    .col_cache
                    .has_live_narrowed(|slot| live_slots.get(slot.0).copied().unwrap_or(false))
                {
                    let rel_mask = subset_positional_mask(&prev_rows, active_rows);
                    execution.decode_cache.col_cache.narrow_rows_live(
                        &prev_rows,
                        active_rows,
                        &rel_mask,
                        |slot| live_slots.get(slot.0).copied().unwrap_or(false),
                    );
                } else {
                    execution
                        .decode_cache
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
        let slot = program.slot_for_field_id(id);
        let field_plan_path = PlanPath::root_field(id.0);
        if let Some(full_arr) = execution
            .decode_cache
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
                execution,
                snapshot,
                &child,
                active_rows,
                buffers,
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
            let sub_arr = if let Some(cached_sub) = execution
                .decode_cache
                .col_cache
                .get_or_materialize(slot, eval_rows)?
            {
                cached_sub
            } else {
                decode_plan_at_plan_path(
                    execution,
                    snapshot,
                    &child,
                    eval_rows,
                    buffers,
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
                execution,
                snapshot,
                vp,
                eval_rows,
                buffers,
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
        execution.morsel.plan.dtype(),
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
    snapshot.record_conjunct_ewma(c_idx, cost_ns, sel_ppm);

    if !is_partial {
        if surv_eval_count == 0 {
            return Ok(false);
        }
        if surv_eval_count < eval_len {
            let prev_rows = active_rows.clone();
            *active_rows = narrow_active_rows(&prev_rows, &eval_mask, surv_eval_count);
            if !execution.decode_cache.col_cache.is_empty() {
                let live_slots = compute_live_slots(
                    program,
                    decode_cols,
                    &order[step + 1..],
                    &execution.satisfaction_by_slot,
                    execution.morsel.plan.dtype(),
                );
                execution.decode_cache.col_cache.narrow_rows_live(
                    &prev_rows,
                    active_rows,
                    &eval_mask,
                    |slot| live_slots.get(slot.0).copied().unwrap_or(false),
                );
            }
            cache_remaining_filter_cols(
                execution,
                snapshot,
                program,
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
                execution,
                snapshot,
                program,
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
        if !execution.decode_cache.col_cache.is_empty() {
            let live_slots = compute_live_slots(
                program,
                decode_cols,
                &order[step + 1..],
                &execution.satisfaction_by_slot,
                execution.morsel.plan.dtype(),
            );
            execution.decode_cache.col_cache.narrow_rows_live(
                active_rows,
                &new_active,
                &keep_mask,
                |slot| live_slots.get(slot.0).copied().unwrap_or(false),
            );
        }
        if !full_decoded_cols.is_empty() {
            cache_remaining_filter_cols(
                execution,
                snapshot,
                program,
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
            execution,
            snapshot,
            program,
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

fn strip_evidence(plan: &Arc<Plan>) -> Arc<Plan> {
    let mut cur = plan;
    while let Plan::Zoned { data, .. }
    | Plan::Indexed { data, .. }
    | Plan::WithFileMetadata { data, .. } = cur.as_ref()
    {
        cur = data;
    }
    Arc::clone(cur)
}

#[expect(clippy::too_many_arguments)]
fn run_sync_filter_loop(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    program: &ScanProgram,
    order: &[usize],
    cur_step: &mut usize,
    active_rows: &mut RowSet,
    buffers: &mut ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let plan_arc = Arc::clone(&execution.morsel.plan);
    let Plan::Struct { fields, .. } = plan_arc.as_ref() else {
        return Ok(true);
    };
    if *cur_step + 1 >= order.len()
        || (!execution.wave1_fused_filters && execution.decode_cache.col_cache.is_empty())
        || !execution.kv_probed_conjuncts.is_empty()
        || execution.pending_result_cache.is_some()
    {
        return Ok(true);
    }
    // Only the worker schedules root validity for each conjunct's rows and
    // includes it among the ancestors when applying cached dictionary masks.
    if fields.validity()?.is_some() {
        return Ok(true);
    }
    let decode_cols = &FieldDemand::payload(program, &execution.morsel);
    let morsel_rows = plan_arc.estimated_physical_rows();

    while *cur_step + 1 < order.len() {
        let next_step = *cur_step + 1;
        let next_c = order[next_step];
        if execution
            .satisfaction_by_slot
            .get(next_c)
            .is_some_and(ConjunctSatisfaction::is_all)
        {
            *cur_step = next_step;
            continue;
        }
        if snapshot
            .conjunct_dyn_gens
            .as_ref()
            .and_then(|g| g.get(next_c))
            .and_then(Option::as_ref)
            .is_some()
        {
            break;
        }
        let next_conjunct = &program.conjuncts[next_c];
        let f_masks = next_conjunct.filter_cols.to_field_masks(fields.dtype());
        let sf_opt = fields.dtype().as_struct_fields_opt();
        let Ok(resolved_raw) = fields.field_plans(&f_masks) else {
            break;
        };
        let next_filter_fields: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)> = resolved_raw
            .into_iter()
            .map(|(idx, p)| {
                let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                    Some(name) => FieldMaskOps::step(&f_masks, &Field::Name(name.clone())),
                    None => vec![FieldMask::All],
                };
                (FieldId(idx), strip_evidence(&p), child_masks)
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
            && let Some(cached) = snapshot.bindings.dictionaries.get(
                &(*share_id, DictValuesKey::from_values_plan(values), next_c),
                0,
            )
            && matches!(cached.val_mask, Mask::Values(_))
        {
            let mut codes_reqs = Vec::new();
            if execution
                .collect_reads(program, codes, active_rows, &mut codes_reqs)
                .is_ok()
                && codes_reqs.iter().all(|r| buffers.satisfies_request(r))
            {
                for r in &codes_reqs {
                    let _ = buffers.ensure_subrange_entry(r);
                }
                let survived = apply_dict_codes_filter(
                    execution,
                    snapshot,
                    program,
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
                    buffers,
                    exec_ctx,
                )?;
                *cur_step = next_step;
                if !survived {
                    return Ok(false);
                }
                if let Some(slot) = execution.satisfaction_by_slot.get_mut(next_c) {
                    *slot = ConjunctSatisfaction::satisfied_for(
                        snapshot
                            .conjunct_dyn_gens
                            .as_ref()
                            .and_then(|g| g.get(next_c).copied().flatten()),
                    );
                }
                continue;
            }
        }
        let next_eval_rows = execution
            .satisfaction_by_slot
            .get(next_c)
            .map_or_else(|| active_rows.clone(), |s| s.unsatisfied_rows(active_rows));
        if next_eval_rows.is_empty() {
            if let Some(slot) = execution.satisfaction_by_slot.get_mut(next_c) {
                *slot = ConjunctSatisfaction::satisfied_for(
                    snapshot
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
            execution,
            program,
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
            let slot = program.slot_for_field_id(*id);
            if let Some(full_rs) = &full_rows {
                next_col_needs_full.push(true);
                if execution
                    .decode_cache
                    .col_cache
                    .get_full(slot, morsel_rows)
                    .is_none()
                    && execution
                        .collect_reads_at_plan_path(
                            program,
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
            if !execution.decode_cache.col_cache.has(slot, target_rows)
                && (!next_is_partial || !execution.decode_cache.col_cache.has(slot, active_rows))
                && execution
                    .collect_reads_at_plan_path(
                        program,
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
        if !collect_ok || reqs.iter().any(|r| !buffers.satisfies_request(r)) {
            break;
        }
        for r in &reqs {
            let _ = buffers.ensure_subrange_entry(r);
        }
        let survived = execute_single_filter_step(
            execution,
            snapshot,
            program,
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
            buffers,
            exec_ctx,
        )?;
        *cur_step = next_step;
        if !survived {
            return Ok(false);
        }
        if let Some(slot) = execution.satisfaction_by_slot.get_mut(next_c) {
            *slot = ConjunctSatisfaction::satisfied_for(
                snapshot
                    .conjunct_dyn_gens
                    .as_ref()
                    .and_then(|g| g.get(next_c).copied().flatten()),
            );
        }
    }
    Ok(true)
}

fn try_chain_morsel_decode(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    program: &ScanProgram,
    active_rows: &RowSet,
    buffers: &mut ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ComputeOutcome>> {
    if program.is_aggregate()
        || program.is_group_by()
        || program.is_unnest()
        || !execution
            .satisfaction_by_slot
            .iter()
            .all(ConjunctSatisfaction::is_all)
    {
        return Ok(None);
    }
    let decode_cols = program.masks.decode_cols(program.is_aggregate());
    if !execution.wave1_fused_payload {
        let all_cached = decode_cols.indices().is_some_and(|ids| {
            ids.iter().all(|&id| {
                execution
                    .decode_cache
                    .col_cache
                    .has(program.slot_for_field_id(id), active_rows)
            })
        });
        if !all_cached {
            return Ok(None);
        }
    }
    if ReadGoal::Decode.needs_stage(
        &execution.morsel.plan,
        &masks_for_plan(&execution.morsel.plan, decode_cols),
    ) {
        return Ok(None);
    }
    let mut decode_reqs = Vec::new();
    let decode_ready = execution
        .collect_reads_masked(
            program,
            &execution.morsel.plan,
            active_rows,
            decode_cols,
            &mut decode_reqs,
        )
        .is_ok()
        && decode_reqs.iter().all(|r| buffers.satisfies_request(r));
    if !decode_ready {
        return Ok(None);
    }
    for r in &decode_reqs {
        let _ = buffers.ensure_subrange_entry(r);
    }
    execution.morsel.live_rows = active_rows.clone();
    let decoded = decode_morsel(execution, snapshot, buffers, exec_ctx)?;
    let delivery_row_range = execution.morsel.delivery_row_range();
    let result_cache = execution.pending_result_cache.take();
    Ok(Some(ComputeOutcome::Decoded {
        delivery_row_range,
        output: decoded,
        result_cache,
    }))
}
