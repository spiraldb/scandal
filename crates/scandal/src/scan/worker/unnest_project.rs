//! Filter elements and project the surviving parent and element rows.

use vortex_error::vortex_bail;

use super::*;

impl ScanWorker {
    pub(super) fn finish_unnest_elem_filter_io(
        &mut self,
        execution: MorselExecution,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        elem_rows: RowSet,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.program().compiled_unnest_arc() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest ScanProgram");
        };
        let mut reqs = Vec::new();
        let mut scan_reads = crate::scan::compute::ScanReads::new(buffers, &mut reqs);
        execution.collect_reads_with_masks(
            self.planner.request.program(),
            &target.elements,
            &elem_rows,
            &cu.masks.elem_filter_masks,
            false,
            &mut scan_reads,
        )?;
        let revisit = scan_reads.revisit;
        let lists = scan_reads.lists;
        let before = buffers.len();
        let (carried, missing) = buffers.prepare_reads(reqs);
        if !missing.is_empty() {
            return self.submit_io(
                execution,
                MorselContinuation::UnnestElemFilter {
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                },
                missing,
                carried,
            );
        }
        if revisit && !lists {
            if carried.len() > before {
                return self.finish_unnest_elem_filter_io(
                    execution,
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                    &carried,
                );
            }
            vortex_bail!("Unnest element filter leaf requested a revisit without missing inputs");
        }

        if ReadGoal::Collect.needs_stage(&target.elements, &cu.masks.elem_filter_masks) {
            let mut uncached = Vec::new();
            execution.collect_uncached_async_leaves(
                self.planner.request.program(),
                &target.elements,
                &elem_rows,
                &cu.masks.elem_filter_masks,
                false,
                &mut uncached,
            )?;
            if !uncached.is_empty() {
                return self.submit_async_leaves(
                    execution,
                    &carried,
                    uncached,
                    MorselContinuation::UnnestElemFilter {
                        target,
                        offsets_plan,
                        rem_offsets,
                        elem_rows,
                    },
                );
            }
        }
        let operation = if execution.has_ready_unresolved_lists(
            self.planner.request.program(),
            &target.elements,
            &elem_rows,
            &cu.masks.elem_filter_masks,
            false,
            &carried,
        )? {
            MorselOperation::ResolveUnnestElemFilterLists {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            }
        } else {
            MorselOperation::UnnestEvalElemFilter {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            }
        };
        let estimated_bytes = carried.total_bytes();
        let work = ReadyCompute::new(self.compute_snapshot(), execution, carried, operation);
        self.push_ready_compute(work, estimated_bytes);
        Ok(())
    }

    pub(super) fn start_unnest_project_phase(
        &mut self,
        execution: MorselExecution,
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        self.finish_unnest_project_io(execution, target, final_plan, buffers, true)
    }

    pub(super) fn finish_unnest_project_io(
        &mut self,
        execution: MorselExecution,
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
        buffers: &ReadBuffers,
        check_missing_reads: bool,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.program().compiled_unnest_arc() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest ScanProgram");
        };

        let parent_has_lists = !cu.masks.parent_masks.is_empty()
            && !final_plan.surviving_parent_rows.is_empty()
            && execution.has_ready_unresolved_lists(
                self.planner.request.program(),
                &execution.morsel.plan,
                &final_plan.surviving_parent_rows,
                &cu.masks.parent_masks,
                true,
                buffers,
            )?;
        let elem_has_lists = !cu.masks.elem_remaining_project_masks.is_empty()
            && !final_plan.final_elem_rows.is_empty()
            && execution.has_ready_unresolved_lists(
                self.planner.request.program(),
                &target.elements,
                &final_plan.final_elem_rows,
                &cu.masks.elem_remaining_project_masks,
                false,
                buffers,
            )?;
        if parent_has_lists || elem_has_lists {
            let estimated_bytes = buffers.total_bytes();
            let work = ReadyCompute::new(
                self.compute_snapshot(),
                execution,
                buffers.clone(),
                MorselOperation::ResolveUnnestProjectLists { target, final_plan },
            );
            self.push_ready_compute(work, estimated_bytes);
            return Ok(());
        }

        if check_missing_reads {
            let mut reqs = Vec::new();
            let mut scan_reads = crate::scan::compute::ScanReads::new(buffers, &mut reqs);
            super::unnest::collect_unnest_project_reads(
                &execution,
                self.planner.request.program(),
                &execution.morsel.plan,
                &target,
                &final_plan,
                &cu,
                &mut scan_reads,
            )?;
            let revisit = scan_reads.revisit;
            let lists = scan_reads.lists;
            if !reqs.is_empty() || revisit {
                let before = buffers.len();
                let (carried, missing) = buffers.prepare_reads(reqs);
                if !missing.is_empty() {
                    return self.submit_io(
                        execution,
                        MorselContinuation::UnnestProject {
                            target,
                            final_plan,
                            revisit,
                        },
                        missing,
                        carried,
                    );
                }
                if revisit && !lists {
                    if carried.len() > before {
                        return self.finish_unnest_project_io(
                            execution, target, final_plan, &carried, true,
                        );
                    }
                    vortex_bail!(
                        "Unnest projection leaf requested a revisit without missing inputs"
                    );
                }
                return self
                    .finish_unnest_project_io(execution, target, final_plan, &carried, false);
            }
        }

        let mut uncached_async_leaves = Vec::new();
        if !cu.masks.parent_masks.is_empty() && !final_plan.surviving_parent_rows.is_empty() {
            execution.collect_uncached_async_leaves(
                self.planner.request.program(),
                &execution.morsel.plan,
                &final_plan.surviving_parent_rows,
                &cu.masks.parent_masks,
                true,
                &mut uncached_async_leaves,
            )?;
        }
        if !cu.masks.elem_remaining_project_masks.is_empty()
            && !final_plan.final_elem_rows.is_empty()
        {
            execution.collect_uncached_async_leaves(
                self.planner.request.program(),
                &target.elements,
                &final_plan.final_elem_rows,
                &cu.masks.elem_remaining_project_masks,
                false,
                &mut uncached_async_leaves,
            )?;
        }
        if !uncached_async_leaves.is_empty() {
            return self.submit_async_leaves(
                execution,
                buffers,
                uncached_async_leaves,
                MorselContinuation::UnnestProject {
                    target,
                    final_plan,
                    revisit: false,
                },
            );
        }
        self.queue_decode(
            execution,
            buffers.clone(),
            MorselOperation::UnnestDecode { target, final_plan },
        );
        Ok(())
    }
}
