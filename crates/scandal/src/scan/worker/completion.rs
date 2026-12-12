//! Resume a suspended scout, lease or field evidence wave.

use super::*;

impl Worker {
    pub(super) fn poll_pending_evidence_slot(
        &mut self,
        pending: PendingEvidence,
        est_bytes: usize,
    ) -> VortexResult<bool> {
        let waker = Waker::from(Arc::clone(&self.wake_bridge));
        let mut cx = Context::from_waker(&waker);

        let mut progressed = false;
        let pending = match pending {
            PendingEvidence::Fields {
                mut state,
                order,
                step,
                mut active_rows,
                carried_bufs,
                mut tasks,
            } => {
                let mut idx = 0;
                while idx < tasks.len() {
                    match tasks[idx].task.poll(&mut cx) {
                        Poll::Pending => idx += 1,
                        Poll::Ready(result) => {
                            progressed = true;
                            let done = tasks.swap_remove(idx);
                            if !self.apply_column_evidence(
                                done.c_idx,
                                &done.bounds,
                                result?,
                                &mut active_rows,
                                &mut state.satisfaction,
                            ) {
                                return Ok(true);
                            }
                        }
                    }
                }
                if tasks.is_empty() {
                    self.advance_filter_step(state, order, step, active_rows, &carried_bufs)?;
                    return Ok(true);
                }
                PendingEvidence::Fields {
                    state,
                    order,
                    step,
                    active_rows,
                    carried_bufs,
                    tasks,
                }
            }
            PendingEvidence::Scout {
                lease,
                index,
                satisfaction,
                mut task,
            } => {
                if let Poll::Ready(result) = task.poll(&mut cx) {
                    let finished = result.and_then(|resolved| {
                        self.finish_scout_indexed(lease, index, satisfaction, Some(resolved))
                    });
                    self.shared.frontier.finish_scout();
                    finished?;
                    return Ok(true);
                }
                PendingEvidence::Scout {
                    lease,
                    index,
                    satisfaction,
                    task,
                }
            }
            PendingEvidence::Lease {
                state,
                index,
                mut task,
            } => {
                if let Poll::Ready(result) = task.poll(&mut cx) {
                    if let Some(state) = self.apply_lease_evidence(state, index, Some(result?))? {
                        self.start_lease(state)?;
                    }
                    return Ok(true);
                }
                PendingEvidence::Lease { state, index, task }
            }
        };
        self.slots
            .push(PipelineSlot::PendingEvidence { pending, est_bytes });
        Ok(progressed)
    }

    pub(super) fn record_evidence(&mut self, decision: &RegionDecision, aggregate: bool) {
        let pruned = decision.static_pruned + decision.dynamic_pruned;
        if pruned != 0 {
            self.stats.zones_pruned_static += decision.static_pruned;
            self.stats.zones_pruned_dynamic += decision.dynamic_pruned;
            if aggregate {
                self.stats.zones_folded_zero_io += pruned;
            }
            self.flush_telemetry();
        }
    }

    pub(super) fn apply_column_evidence(
        &mut self,
        c_idx: usize,
        bounds: &ZoneBounds,
        progress: EvidenceProgress,
        active_rows: &mut RowSet,
        satisfaction: &mut SatisfactionVec,
    ) -> bool {
        if progress.unchanged() {
            return !active_rows.is_empty();
        }
        let decision = progress.finish(bounds, active_rows, satisfaction);
        self.record_evidence(&decision, false);
        *active_rows = decision.rows;
        if active_rows.is_empty() && decision.dynamic_pruned != 0 {
            let generation = self.conjunct_dyn_gen(c_idx);
            self.bindings.ewma.record(c_idx, 0, 100, 0);
            self.bindings
                .ewma
                .record_dynamic_selectivity(c_idx, generation, 0);
        }
        !active_rows.is_empty()
    }
}
