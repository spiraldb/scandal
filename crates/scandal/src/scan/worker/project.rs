//! Select a projection strategy and collect the reads needed to decode it.

use super::*;
use crate::kernel::LateMaterializationMode;
use crate::plan::Emit;
use crate::scan::compute::{LiveInputs, ProjectDependencies};
use crate::scan::planner::fields::{FieldDemand, ProjectInput, Projection};
use vortex_mask::Mask;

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
        if let Some(limit) = self.registration.output.initial_limit()
            && execution.morsel.live_rows.len() > limit
            && matches!(self.planner.request.program().emit(), Emit::Project(_))
            && !self.planner.has_any_dynamic_conjunct()
            && !self.has_unsatisfied_conjuncts(&execution.satisfaction_by_slot)
            && execution.pending_result_cache.is_none()
        {
            // No morsel can contribute more than the entire LIMIT. Only
            // delivery claims rows, and still retires the full physical span.
            let reverse = self.registration.output.is_reverse_rows();
            let rows = &mut execution.morsel.live_rows;
            let prefix = rows.delivery_prefix(limit, reverse);
            let cache = &mut execution.decode_cache.col_cache;
            if cache.has_live_narrowed(|_| true) {
                let len = usize::try_from(rows.len())?;
                let count = usize::try_from(limit)?;
                let start = if reverse { len - count } else { 0 };
                let mask = Mask::from_slices(len, vec![(start, start + count)]);
                cache.narrow_rows(rows, &prefix, &mask);
            }
            *rows = prefix;
            self.registration.telemetry.mark_cancelled_early();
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
                    buffers.clone(),
                );
            }
            return self.start_unnest_offsets_phase(execution, target, buffers);
        }
        let demand = FieldDemand::choose(
            self.planner.request.program(),
            execution.morsel.plan.dtype(),
            self.planner.residuals(&execution.satisfaction_by_slot),
        );
        let has_residual_rows = !execution
            .morsel
            .subtree_context
            .residual_aggregate_rows
            .uses_common_selection();
        let may_use_meta = matches!(
            demand.projection,
            Projection::MetadataAggregates | Projection::MetadataGroups
        ) && matches!(
            execution.morsel.plan.as_ref(),
            Plan::Struct { fields, .. }
                if self.planner.request.program().may_use_field_aggregates(
                    fields.as_ref(),
                    demand.projection == Projection::MetadataGroups,
                )
        );
        if has_residual_rows || may_use_meta {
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
            execution.projection_guard = None;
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

        self.project_columns(
            execution,
            ProjectInput::Output(needed_cols),
            buffers.clone(),
        )
    }

    fn project_columns(
        &mut self,
        execution: MorselExecution,
        input: ProjectInput,
        mut buffers: ReadBuffers,
    ) -> VortexResult<()> {
        let declared = super::filter::has_only_fixed_input_leaves_for_selection(
            execution.morsel.plan.as_ref(),
            input.columns(),
        );
        if declared {
            let dependencies =
                execution.leaf_dependencies(&self.compute_snapshot(), input, &mut buffers)?;
            return self.register_projection(execution, dependencies, buffers);
        }
        let speculate_lists = !self.planner.request.program().is_unnest()
            && self.registration.options.late_mat_gate.mode != LateMaterializationMode::AlwaysLate
            && self.registration.scheduler.prefetch_headroom_bytes() > 0;
        self.queue_decode(
            execution,
            buffers,
            MorselOperation::Project {
                input,
                speculate_lists,
            },
        );
        Ok(())
    }

    pub(super) fn register_projection(
        &mut self,
        mut execution: MorselExecution,
        dependencies: ProjectDependencies,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        let ProjectDependencies {
            resume,
            mut reads,
            candidates,
        } = dependencies;
        if reads.is_empty() {
            return self.resume_project(execution, resume, buffers);
        }
        execution.projection_guard = None;
        self.maybe_append_speculative_list_reads(candidates, &buffers, &mut reads);
        self.submit_io(
            execution,
            MorselContinuation::Project(resume),
            reads,
            buffers,
        )
    }

    pub(super) fn resume_project(
        &mut self,
        mut execution: MorselExecution,
        mut resume: ProjectResume,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        // Discovery knows which readers can accept independent row sets.
        // Publish after the exact predicates and before the first payload,
        // while the discovery guard still keeps idle peers registered.
        if let Some(_guard) = execution.projection_guard.take()
            && !resume.async_leaves.is_empty()
            && !resume.revisit
            && matches!(resume.input, ProjectInput::Output(_))
            && !self.has_unsatisfied_conjuncts(&execution.satisfaction_by_slot)
            && execution.pending_result_cache.is_none()
            && buffers.is_empty()
            && execution.decode_cache.is_empty()
            && resume
                .async_leaves
                .iter()
                .all(|((path, _, _), _)| path.is_top_level())
            && let Some(run) = PartitionRun::projection_spans(
                &execution.morsel,
                self.registration.options.expected_workers,
            )?
        {
            self.adopt_partition_run(Arc::new(
                run.with_satisfaction(execution.satisfaction_by_slot),
            ));
            return Ok(());
        }
        if !resume.async_leaves.is_empty() {
            return self.submit_async_leaves(
                execution,
                &buffers,
                std::mem::take(&mut resume.async_leaves),
                MorselContinuation::Project(resume),
            );
        }
        if resume.revisit {
            self.project_columns(execution, resume.input, buffers)?;
        } else {
            // Secondary fallback: when row-level concurrency is exhausted,
            // fan out independent column decodes (including Zoned and Dict
            // columns) so idle peers can dynamically steal columns.
            let workers = self.registration.options.expected_workers;
            if workers > 1
                && !buffers.is_empty()
                && matches!(self.planner.request.program().emit(), Emit::Project(_))
                && !self.planner.has_any_dynamic_conjunct()
                && !self.has_unsatisfied_conjuncts(&execution.satisfaction_by_slot)
                && self.local_runs.is_empty()
                && self.registration.frontier.is_exhausted()
                && let ProjectInput::Output(columns) = &resume.input
            {
                let bytes = buffers.total_bytes();
                let tasks = ReadyCompute::column_tasks(
                    self.compute_snapshot(),
                    execution,
                    buffers,
                    columns,
                    workers,
                )?;
                let share = bytes.div_ceil(tasks.len());
                for task in tasks {
                    self.push_ready_compute(task, share);
                }
                return Ok(());
            }
            let operation = match resume.input {
                ProjectInput::Output(_) => MorselOperation::Decode,
                ProjectInput::Parents { columns, target } => {
                    MorselOperation::FilterParents { columns, target }
                }
            };
            self.queue_decode(execution, buffers, operation);
        }
        Ok(())
    }

    pub(super) fn start_distinct_dict_values_phase(
        &mut self,
        execution: MorselExecution,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let val_rows = values_plan.dictionary_value_rows()?;
        let mut reqs = Vec::new();
        let mut scan_reads = crate::scan::compute::ScanReads::new(buffers, &mut reqs);
        execution.collect_reads(
            self.planner.request.program(),
            &values_plan,
            &val_rows,
            &mut scan_reads,
        )?;
        let revisit = scan_reads.revisit;
        let before = buffers.len();
        let (carried, missing) = buffers.prepare_reads(reqs);
        if !missing.is_empty() {
            return self.submit_io(
                execution,
                MorselContinuation::DistinctDictValues {
                    values_plan,
                    key_dtype,
                    revisit,
                },
                missing,
                carried,
            );
        }
        if revisit {
            if carried.len() > before {
                return self.start_distinct_dict_values_phase(
                    execution,
                    values_plan,
                    key_dtype,
                    &carried,
                );
            }
            vortex_error::vortex_bail!(
                "Distinct dictionary values leaf requested a revisit without missing inputs"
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
                MorselContinuation::DistinctDictValues {
                    values_plan,
                    key_dtype,
                    revisit: false,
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
