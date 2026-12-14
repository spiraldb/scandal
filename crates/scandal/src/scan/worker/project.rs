//! Select a projection strategy and collect the reads needed to decode it.

use super::*;
use crate::scan::compute::LiveInputs;
use crate::scan::planner::fields::{FieldDemand, Projection};

impl ScanWorker {
    pub(super) fn start_project_phase(
        &mut self,
        mut execution: MorselExecution,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        // A later exact answer can discharge an earlier predicate whose
        // nested hook declined. Recheck before asking for any fallback inputs.
        for idx in 0..execution.satisfaction_by_slot.len() {
            Selection::new(
                &execution.morsel.live_rows,
                &mut execution.satisfaction_by_slot,
            )
            .promote(idx);
        }
        // A final all-true step or a sibling proof may have retired a
        // consumer without shrinking rows. Release before payload I/O.
        if !execution.decode_cache.col_cache.is_empty() {
            let program = self.planner.request.program();
            let payload = FieldDemand::payload(program, &execution.morsel);
            let live = LiveInputs::new(
                program,
                &payload,
                self.planner.residuals(&execution.satisfaction_by_slot),
                None,
                &execution.morsel.plan,
            );
            execution
                .decode_cache
                .col_cache
                .retain_live(|slot| live.slot(slot));
        }
        if let Some((target, parents)) = FieldDemand::physical_list(
            self.planner.request.program(),
            &execution.morsel.plan,
            self.planner.residuals(&execution.satisfaction_by_slot),
        )? {
            if let Some(columns) = parents {
                self.ensure_satisfaction_len(&mut execution.satisfaction_by_slot);
                return self.project_columns(
                    execution,
                    ProjectInput::Parents {
                        columns,
                        target: Box::new(target),
                    },
                    buffers,
                    true,
                );
            }
            return self.start_unnest_offsets_phase(execution, target, buffers);
        }
        let demand = FieldDemand::choose(
            self.planner.request.program(),
            execution.morsel.plan.dtype(),
            self.planner.residuals(&execution.satisfaction_by_slot),
        );
        if !execution
            .morsel
            .subtree_context
            .residual_aggregate_rows
            .uses_common_selection()
            || (matches!(
                demand.projection,
                Projection::MetadataAggregates | Projection::MetadataGroups
            ) && matches!(execution.morsel.plan.as_ref(), Plan::Struct { .. }))
        {
            return self.start_field_aggregates(execution, buffers.clone(), demand);
        }
        self.project_remaining(execution, buffers, demand)
    }

    pub(super) fn project_remaining(
        &mut self,
        mut execution: MorselExecution,
        buffers: &ReadBuffers,
        demand: FieldDemand,
    ) -> VortexResult<()> {
        let FieldDemand {
            columns: mut needed_cols,
            projection,
        } = demand;
        if let Some(inputs) = &mut execution.aggregate_inputs {
            if projection == Projection::Decode {
                // Read and decode the same shared batch across I/O resumes.
                inputs.columns = self.planner.request.program().masks.with_filters(
                    &inputs.columns,
                    execution.morsel.plan.dtype(),
                    self.planner
                        .residuals(&execution.satisfaction_by_slot)
                        .remaining(),
                );
            }
            needed_cols = inputs.columns.clone();
        }
        if projection == Projection::RowsOnly
            || (projection == Projection::MetadataAggregates && needed_cols.is_empty())
        {
            self.queue_decode(execution, buffers.clone(), MorselOperation::Decode);
            return Ok(());
        }
        match projection {
            Projection::Decode | Projection::RowsOnly | Projection::MetadataAggregates => {}
            Projection::MetadataGroups => {
                if let Some((values_plan, key_dtype)) = FieldDemand::distinct_values(
                    self.planner.request.program(),
                    &execution.morsel.plan,
                    execution.morsel.live_rows.len(),
                )? {
                    return self.start_distinct_dict_values_phase(
                        execution,
                        values_plan,
                        key_dtype,
                        buffers,
                    );
                }
            }
        }

        self.project_columns(execution, ProjectInput::Output(needed_cols), buffers, true)
    }

    pub(super) fn project_columns(
        &mut self,
        execution: MorselExecution,
        input: ProjectInput,
        buffers: &ReadBuffers,
        check_missing_reads: bool,
    ) -> VortexResult<()> {
        let needed_cols = input.columns();
        let masks = masks_for_plan(&execution.morsel.plan, needed_cols);
        if execution.has_ready_unresolved_lists(
            self.planner.request.program(),
            &execution.morsel.plan,
            &execution.morsel.live_rows,
            &masks,
            true,
            buffers,
        )? {
            let estimated_bytes = buffers.total_bytes();
            let work = ReadyCompute::new(
                self.compute_snapshot(),
                execution,
                buffers.clone(),
                MorselOperation::ResolveProjectLists { masks, input },
            );
            self.push_ready_compute(work, estimated_bytes);
            return Ok(());
        }

        if check_missing_reads {
            let mut reqs = Vec::new();
            let program = self.planner.request.program();
            if let Some(inputs) = &execution.aggregate_inputs
                && !self
                    .planner
                    .residuals(&execution.satisfaction_by_slot)
                    .any_remaining()
            {
                for projection in &inputs.projections {
                    if projection.columns.is_empty() {
                        continue;
                    }
                    execution.collect_reads_masked(
                        program,
                        &execution.morsel.plan,
                        &projection.rows,
                        &projection.columns,
                        &mut reqs,
                    )?;
                }
            } else {
                execution.collect_reads_masked(
                    program,
                    &execution.morsel.plan,
                    &execution.morsel.live_rows,
                    needed_cols,
                    &mut reqs,
                )?;
            }
            if !reqs.is_empty() {
                let (carried, mut missing) = buffers.prepare_reads(reqs);
                if missing.is_empty() {
                    return self.project_columns(execution, input, &carried, false);
                }
                self.maybe_append_speculative_list_reads(
                    &execution,
                    needed_cols,
                    &carried,
                    &mut missing,
                );
                return self.submit_io(
                    execution,
                    MorselResumePoint::Project(input),
                    missing,
                    carried,
                );
            }
        }

        let mut uncached_async_leaves = Vec::new();
        execution.collect_uncached_async_leaves(
            self.planner.request.program(),
            &execution.morsel.plan,
            &execution.morsel.live_rows,
            &masks,
            true,
            &mut uncached_async_leaves,
        )?;
        if !uncached_async_leaves.is_empty() {
            return self.submit_async_leaves(
                execution,
                buffers,
                uncached_async_leaves,
                MorselResumePoint::Project(input),
            );
        }
        match input {
            ProjectInput::Output(_) => {
                self.queue_decode(execution, buffers.clone(), MorselOperation::Decode)
            }
            ProjectInput::Parents { columns, target } => {
                let work = ReadyCompute::new(
                    self.compute_snapshot(),
                    execution,
                    buffers.clone(),
                    MorselOperation::FilterParents { columns, target },
                );
                self.push_ready_compute(work, buffers.total_bytes());
            }
        }
        Ok(())
    }

    fn start_distinct_dict_values_phase(
        &mut self,
        execution: MorselExecution,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let val_rows = values_plan.dictionary_value_rows()?;
        let mut reqs = Vec::new();
        execution.collect_reads(
            self.planner.request.program(),
            &values_plan,
            &val_rows,
            &mut reqs,
        )?;
        let (carried, missing) = buffers.prepare_reads(reqs);
        if !missing.is_empty() {
            return self.submit_io(
                execution,
                MorselResumePoint::DistinctDictValues {
                    values_plan,
                    key_dtype,
                },
                missing,
                carried,
            );
        }
        self.finish_distinct_dict_values_io(execution, values_plan, key_dtype, &carried)
    }

    pub(super) fn finish_distinct_dict_values_io(
        &mut self,
        execution: MorselExecution,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let val_rows = values_plan.dictionary_value_rows()?;
        let mut uncached_async_leaves = Vec::new();
        execution.collect_uncached_async_leaves(
            self.planner.request.program(),
            &values_plan,
            &val_rows,
            &[FieldMask::All],
            false,
            &mut uncached_async_leaves,
        )?;
        if !uncached_async_leaves.is_empty() {
            return self.submit_async_leaves(
                execution,
                buffers,
                uncached_async_leaves,
                MorselResumePoint::DistinctDictValues {
                    values_plan,
                    key_dtype,
                },
            );
        }
        self.queue_decode(
            execution,
            buffers.clone(),
            MorselOperation::DecodeDistinctDictValues {
                values_plan,
                key_dtype,
            },
        );
        Ok(())
    }
}
