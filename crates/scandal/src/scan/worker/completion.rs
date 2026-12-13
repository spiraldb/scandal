//! Resume a suspended region index or field evidence wave.

use super::*;

impl ScanWorker {
    pub(super) fn poll_pending_evidence_slot(
        &mut self,
        pending: PendingEvidence,
        est_bytes: usize,
    ) -> VortexResult<bool> {
        let waker = Waker::from(Arc::clone(&self.wake_queue));
        let mut cx = Context::from_waker(&waker);

        let mut progressed = false;
        let pending = match pending {
            PendingEvidence::Fields {
                mut execution,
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
                                &mut execution.satisfaction_by_slot,
                            ) {
                                self.prune_morsel(execution);
                                return Ok(true);
                            }
                        }
                    }
                }
                if tasks.is_empty() {
                    self.advance_filter_step(execution, order, step, active_rows, &carried_bufs)?;
                    return Ok(true);
                }
                PendingEvidence::Fields {
                    execution,
                    order,
                    step,
                    active_rows,
                    carried_bufs,
                    tasks,
                }
            }
            PendingEvidence::Index {
                mut subtree,
                index,
                discovery_guard,
                mut task,
            } => {
                if let Poll::Ready(result) = task.poll(&mut cx) {
                    if self.resolve_index(&mut subtree, &index, Some(result?))? {
                        self.shared.frontier.publish(subtree, None);
                    }
                    return Ok(true);
                }
                PendingEvidence::Index {
                    subtree,
                    index,
                    discovery_guard,
                    task,
                }
            }
        };
        self.slots
            .push(WorkerTask::PendingEvidence { pending, est_bytes });
        Ok(progressed)
    }

    pub(super) fn record_evidence(&mut self, decision: &PruningResult, aggregate: bool) {
        let pruned = decision.static_zones_pruned + decision.dynamic_zones_pruned;
        if pruned != 0 {
            self.stats.zones_pruned_static += decision.static_zones_pruned;
            self.stats.zones_pruned_dynamic += decision.dynamic_zones_pruned;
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
        progress: PruningEvidence,
        active_rows: &mut RowSet,
        satisfaction_by_slot: &mut SatisfactionBySlot,
    ) -> bool {
        if progress.unchanged() {
            return !active_rows.is_empty();
        }
        let decision = progress.finish(bounds, active_rows, satisfaction_by_slot);
        self.record_evidence(&decision, false);
        *active_rows = decision.candidate_rows;
        if active_rows.is_empty() && decision.dynamic_zones_pruned != 0 {
            let generation = self.conjunct_dyn_gen(c_idx);
            self.shared.bindings.ewma.record(c_idx, 0, 100, 0);
            self.shared
                .bindings
                .ewma
                .record_dynamic_selectivity(c_idx, generation, 0);
        }
        !active_rows.is_empty()
    }
}
