//! Filter elements and project the surviving parent and element rows.

use vortex_error::vortex_bail;

use super::*;

impl Worker {
    pub(super) fn finish_unnest_elem_filter_io(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        elem_rows: RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.blueprint().compiled_unnest().cloned() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest Blueprint");
        };
        let mut reqs = Vec::new();
        state.collect_reads_with_masks(
            self.planner.request.blueprint(),
            &target.elements,
            &elem_rows,
            &cu.masks.elem_filter_masks,
            false,
            &mut reqs,
        )?;
        let (carried, missing) = bufs.prepare_reads(reqs);
        if !missing.is_empty() {
            return self.submit_io(
                state,
                LeasePhase::UnnestElemFilter {
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                },
                missing,
                carried,
            );
        }

        if ReadGoal::Collect.needs_stage(&target.elements, &cu.masks.elem_filter_masks) {
            let mut uncached = Vec::new();
            state.collect_uncached_nested_nodes(
                self.planner.request.blueprint(),
                &target.elements,
                &elem_rows,
                &cu.masks.elem_filter_masks,
                false,
                &mut uncached,
            )?;
            if !uncached.is_empty() {
                return self.submit_nested(
                    state,
                    &carried,
                    uncached,
                    LeasePhase::UnnestElemFilter {
                        target,
                        offsets_plan,
                        rem_offsets,
                        elem_rows,
                    },
                );
            }
        }
        let kind = if state.has_ready_unresolved_lists(
            self.planner.request.blueprint(),
            &target.elements,
            &elem_rows,
            &cu.masks.elem_filter_masks,
            false,
            &carried,
        )? {
            ComputeKind::ResolveUnnestElemFilterLists {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            }
        } else {
            ComputeKind::UnnestEvalElemFilter {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            }
        };
        let est_bytes = carried.total_bytes();
        let work = ReadyCompute::new(true, self.lease_runtime(), state, carried, kind);
        self.push_ready_compute(work, est_bytes);
        Ok(())
    }

    pub(super) fn start_unnest_project_phase(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        self.finish_unnest_project_io(state, target, final_plan, bufs, true)
    }

    pub(super) fn finish_unnest_project_io(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
        bufs: &ReadBuffers,
        check_missing_reads: bool,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.blueprint().compiled_unnest().cloned() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest Blueprint");
        };

        let parent_has_lists = !cu.masks.parent_masks.is_empty()
            && !final_plan.surviving_parent_rows.is_empty()
            && state.has_ready_unresolved_lists(
                self.planner.request.blueprint(),
                &state.lease.plan,
                &final_plan.surviving_parent_rows,
                &cu.masks.parent_masks,
                true,
                bufs,
            )?;
        let elem_has_lists = !cu.masks.elem_remaining_project_masks.is_empty()
            && !final_plan.final_elem_rows.is_empty()
            && state.has_ready_unresolved_lists(
                self.planner.request.blueprint(),
                &target.elements,
                &final_plan.final_elem_rows,
                &cu.masks.elem_remaining_project_masks,
                false,
                bufs,
            )?;
        if parent_has_lists || elem_has_lists {
            let est_bytes = bufs.total_bytes();
            let work = ReadyCompute::new(
                true,
                self.lease_runtime(),
                state,
                bufs.clone(),
                ComputeKind::ResolveUnnestProjectLists { target, final_plan },
            );
            self.push_ready_compute(work, est_bytes);
            return Ok(());
        }

        if check_missing_reads {
            let mut reqs = Vec::new();
            super::unnest::collect_unnest_project_reads(
                &state,
                self.planner.request.blueprint(),
                &state.lease.plan,
                &target,
                &final_plan,
                &cu,
                &mut reqs,
            )?;
            if !reqs.is_empty() {
                let (carried, missing) = bufs.prepare_reads(reqs);
                if !missing.is_empty() {
                    return self.submit_io(
                        state,
                        LeasePhase::UnnestProject { target, final_plan },
                        missing,
                        carried,
                    );
                }
                return self.finish_unnest_project_io(state, target, final_plan, &carried, false);
            }
        }

        let mut uncached_nested = Vec::new();
        if !cu.masks.parent_masks.is_empty() && !final_plan.surviving_parent_rows.is_empty() {
            state.collect_uncached_nested_nodes(
                self.planner.request.blueprint(),
                &state.lease.plan,
                &final_plan.surviving_parent_rows,
                &cu.masks.parent_masks,
                true,
                &mut uncached_nested,
            )?;
        }
        if !cu.masks.elem_remaining_project_masks.is_empty()
            && !final_plan.final_elem_rows.is_empty()
        {
            state.collect_uncached_nested_nodes(
                self.planner.request.blueprint(),
                &target.elements,
                &final_plan.final_elem_rows,
                &cu.masks.elem_remaining_project_masks,
                false,
                &mut uncached_nested,
            )?;
        }
        if !uncached_nested.is_empty() {
            return self.submit_nested(
                state,
                bufs,
                uncached_nested,
                LeasePhase::UnnestProject { target, final_plan },
            );
        }
        self.queue_decode(
            state,
            bufs.clone(),
            ComputeKind::UnnestDecode { target, final_plan },
        );
        Ok(())
    }
}
