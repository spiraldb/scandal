use super::super::apply_residual_filters_to_decoded;
use super::super::decode::decode_plan_with_cols;
use super::super::{ComputeOutcome, DecodedOutput, decode_column_plan, resolve_ready_lists};
use super::MorselTurn;
use crate::plan::{Plan, RowSet};
use crate::scan::group_by::group_by_field_names;
use crate::scan::unnest::{UnnestFinalPlan, UnnestListTarget, UnnestOffsetsPlan};
use crate::scan::unnest::{eval_unnest_elem_filter, execute_unnest_decode, resolve_unnest_offsets};
use std::sync::Arc;
use vortex_array::ExecutionCtx;
use vortex_array::IntoArray;
use vortex_array::arrays::StructArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_error::{VortexResult, vortex_bail};
impl MorselTurn {
    pub(super) fn filter_parents(
        self,
        columns: crate::plan::ColumnSelection,
        target: Box<UnnestListTarget>,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;
        Ok({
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
        })
    }
    pub(super) fn decode_distinct_dict_values(
        self,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;
        Ok({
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
                snapshot.bindings.project_output(st, &execution)?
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
        })
    }
    pub(super) fn unnest_resolve_offsets(
        self,
        target: UnnestListTarget,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;
        Ok({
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
        })
    }
    pub(super) fn resolve_unnest_elem_filter_lists(
        self,
        target: UnnestListTarget,
        offsets_plan: UnnestOffsetsPlan,
        elem_rows: RowSet,
        rem_offsets: Option<Box<UnnestOffsetsPlan>>,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;
        Ok({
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
        })
    }
    pub(super) fn unnest_eval_elem_filter(
        self,
        target: UnnestListTarget,
        offsets_plan: UnnestOffsetsPlan,
        elem_rows: RowSet,
        rem_offsets: Option<Box<UnnestOffsetsPlan>>,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;
        Ok({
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
        })
    }
    pub(super) fn resolve_unnest_project_lists(
        self,
        target: UnnestListTarget,
        final_plan: UnnestFinalPlan,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;
        Ok({
            if let Some(cu) = snapshot.bindings.program.compiled_unnest() {
                let root_plan = Arc::clone(&execution.morsel.plan);
                if !cu.masks.parent_masks.is_empty() && !final_plan.surviving_parent_rows.is_empty()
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
        })
    }
    pub(super) fn unnest_decode(
        self,
        target: UnnestListTarget,
        mut final_plan: UnnestFinalPlan,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;
        Ok({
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
                    output: decoded
                        .map(|array| snapshot.bindings.prepare_delivery(array))
                        .transpose()?,
                }
            } else {
                let output = decoded.map_or(Ok(DecodedOutput::Empty), |array| {
                    snapshot.bindings.project_output(array, &execution)
                })?;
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
        })
    }
}
