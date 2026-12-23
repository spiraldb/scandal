//! Replay invalidated work at the point where its inputs become available.

use vortex_error::VortexResult;

use super::{Recheck, ScanWorker};
use crate::plan::{ConjunctSatisfaction, ReadBuffers};
use crate::scan::EvidenceEvent;
use crate::scan::compute::{ComputeTask, MorselExecution, ReadyCompute};
use crate::scan::planner::evaluation::FilterCursor;

impl ScanWorker {
    pub(super) fn refresh_all_dynamic_proofs(&mut self) {
        self.planner.refresh(
            self.registration.request.session(),
            &mut self.exec_ctx,
            |idx, generation| {
                self.registration
                    .bindings
                    .ewma
                    .advance_dyn_gen(idx, generation);
            },
        );
    }

    pub(super) fn resolve_dynamic_snapshots_on_morsel(
        &mut self,
        execution: &mut MorselExecution,
    ) -> bool {
        if !self.planner.has_any_dynamic_conjunct() {
            return true;
        }
        self.refresh_all_dynamic_proofs();
        let keep = self
            .planner
            .apply_dynamic_literals(&mut execution.satisfaction_by_slot);
        if !keep {
            self.registration
                .output
                .mark_pruned(execution.morsel.delivery_row_range());
        }
        keep
    }

    pub(super) fn revalidate_satisfaction(&self, sat: &mut [ConjunctSatisfaction]) -> bool {
        self.planner.revalidate(sat, |conjunct, generation| {
            if let Some(observer) = &self.registration.bindings.evidence_observer {
                observer.emit(EvidenceEvent::ProofExpired {
                    conjunct,
                    generation,
                });
            }
        })
    }

    pub(super) fn try_revalidate_ready_compute<const INLINE: bool>(
        &mut self,
        work: ReadyCompute,
    ) -> VortexResult<Option<ReadyCompute>> {
        // A partial continuation owns a committed selection. A newer
        // predicate cannot change only the tail of that selection.
        let morsel_task = match work.task {
            ComputeTask::Summary(task)
                if self
                    .planner
                    .has_expired_proof(&task.subtree.satisfaction_by_slot) =>
            {
                self.registration.publish(task.subtree, None);
                return Ok(None);
            }
            ComputeTask::Metadata(task)
                if self.planner.has_expired_proof(task.scope.satisfaction()) =>
            {
                self.discard_metadata(task.scope)?;
                return Ok(None);
            }
            ComputeTask::Morsel(morsel_task)
                if self
                    .planner
                    .has_expired_proof(&morsel_task.execution.satisfaction_by_slot) =>
            {
                morsel_task
            }
            _ => return Ok(Some(self.bind_reduction::<INLINE>(work))),
        };
        let crate::scan::compute::MorselTask {
            mut execution,
            buffers,
            ..
        } = *morsel_task;
        self.revalidate_satisfaction(&mut execution.satisfaction_by_slot);
        self.rerun_invalidated_dynamic_filter(execution, &buffers)?;
        Ok(None)
    }

    pub(super) fn rerun_invalidated_dynamic_filter(
        &mut self,
        mut execution: MorselExecution,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        if self.planner.request.program().unnest_spec().is_some() {
            execution.finish_unnest_page();
        }
        if let Some(resume) = execution.unnest_resume {
            execution.morsel.live_rows = resume.remaining(
                &execution.morsel.live_rows,
                self.registration.output.is_reverse_rows(),
            );
        }
        if let Some(missing) = self.missing_proofs(&execution.morsel.subtree_context) {
            return self.schedule_recheck(missing, Recheck::Filter(execution, buffers.clone()));
        }
        self.resume_invalidated_filter(execution, buffers)
    }

    pub(super) fn resume_invalidated_filter(
        &mut self,
        mut execution: MorselExecution,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let physical_row_range = execution.morsel.physical_row_range();
        if !self.prune_live_rows_with_retained_evidence(
            &physical_row_range,
            &mut execution.morsel.live_rows,
            &mut execution.morsel.subtree_context,
        )? {
            self.prune_morsel(execution);
            return Ok(());
        }
        let order = self
            .registration
            .bindings
            .ewma
            .order_for(&self.planner.request.program().masks.filter_cols);
        self.advance_filter_step(execution, FilterCursor::new(order.to_vec()), buffers)
    }
}
