//! Resume a suspended scout, lease, field or prefilter wave.

use super::*;
use vortex_error::vortex_bail;

impl Worker {
    pub(super) fn poll_pending_evidence_slot(
        &mut self,
        mut pending: PendingEvidence,
        est_bytes: usize,
    ) -> VortexResult<bool> {
        let waker = Waker::from(Arc::clone(&self.wake_bridge));
        let mut cx = Context::from_waker(&waker);

        match &mut pending {
            PendingEvidence::PreFilterWave {
                state,
                active_rows,
                tasks,
                ..
            } => {
                let mut idx = 0;
                let mut any_done = false;
                while idx < tasks.len() {
                    match tasks[idx].task.poll(&mut cx) {
                        Poll::Pending => idx += 1,
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Ready(Ok(resolved)) => {
                            any_done = true;
                            let done = tasks.swap_remove(idx);
                            if !self.apply_column_evidence(
                                done.c_idx,
                                &done.bounds,
                                resolved,
                                active_rows,
                                &mut state.satisfaction,
                            ) {
                                return Ok(true);
                            }
                        }
                    }
                }
                if tasks.is_empty() {
                    let PendingEvidence::PreFilterWave {
                        state,
                        order,
                        is_lookahead,
                        active_rows,
                        ..
                    } = pending
                    else {
                        vortex_error::vortex_bail!("PendingEvidence variant mismatch");
                    };
                    self.advance_filter_step(
                        state,
                        order,
                        0,
                        active_rows,
                        &ReadBuffers::empty(),
                        is_lookahead,
                    )?;
                    return Ok(true);
                }
                self.slots
                    .push(PipelineSlot::PendingEvidence { pending, est_bytes });
                Ok(any_done)
            }
            PendingEvidence::Scout { task, .. }
            | PendingEvidence::Lease { task, .. }
            | PendingEvidence::Column { task, .. } => match task.poll(&mut cx) {
                Poll::Pending => {
                    self.slots
                        .push(PipelineSlot::PendingEvidence { pending, est_bytes });
                    Ok(false)
                }
                Poll::Ready(Err(e)) => {
                    if matches!(pending, PendingEvidence::Scout { .. }) {
                        self.frontier.finish_scout();
                    }
                    Err(e)
                }
                Poll::Ready(Ok(resolved)) => match pending {
                    PendingEvidence::Scout {
                        row_range,
                        data,
                        evidence,
                        satisfaction,
                        retained_evidence,
                        bounds,
                        ..
                    } => {
                        let res = self.finish_scout_indexed(
                            row_range,
                            data,
                            evidence,
                            satisfaction,
                            retained_evidence,
                            &bounds,
                            resolved,
                        );
                        self.frontier.finish_scout();
                        res?;
                        Ok(true)
                    }
                    PendingEvidence::Lease {
                        mut state,
                        bounds,
                        is_lookahead,
                        ..
                    } => {
                        if self.apply_lease_evidence(&mut state, &bounds, resolved) {
                            self.start_lease(state, is_lookahead)?;
                        }
                        Ok(true)
                    }
                    PendingEvidence::Column {
                        mut state,
                        order,
                        is_lookahead,
                        step,
                        mut active_rows,
                        carried_bufs,
                        bounds,
                        ..
                    } => {
                        let c_idx = order[step];
                        if !self.apply_column_evidence(
                            c_idx,
                            &bounds,
                            resolved,
                            &mut active_rows,
                            &mut state.satisfaction,
                        ) {
                            return Ok(true);
                        }
                        self.advance_filter_step(
                            state,
                            order,
                            step,
                            active_rows,
                            &carried_bufs,
                            is_lookahead,
                        )?;
                        Ok(true)
                    }
                    PendingEvidence::PreFilterWave { .. } => {
                        vortex_bail!("PendingEvidence variant mismatch")
                    }
                },
            },
        }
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

    pub(super) fn apply_lease_evidence(
        &mut self,
        state: &mut LeaseState,
        bounds: &ZoneBounds,
        progress: EvidenceProgress,
    ) -> bool {
        let decision = progress.finish(bounds, &state.lease.live_rows, &mut state.satisfaction);
        self.record_evidence(&decision, false);
        state.lease.live_rows = decision.rows;
        if state.lease.live_rows.is_empty() {
            if state.span_guard.is_none() {
                self.output.mark_pruned(state.lease.row_range.clone());
            }
            return false;
        }
        true
    }
}
