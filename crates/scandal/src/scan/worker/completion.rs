//! Resume a suspended subtree or field evidence wave.

use super::*;

impl ScanWorker {
    pub(super) fn poll_pending_evidence_slot(
        &mut self,
        pending: PendingEvidence,
        estimated_bytes: usize,
    ) -> VortexResult<bool> {
        let waker = Waker::from(Arc::clone(&self.wake_queue));
        let mut cx = Context::from_waker(&waker);

        let mut progressed = false;
        let pending = match pending {
            PendingEvidence::Resident(mut task) => {
                if let Poll::Ready(result) = task.poll(&mut cx) {
                    self.resume_resident(result?)?;
                    return Ok(true);
                }
                PendingEvidence::Resident(task)
            }
            PendingEvidence::Retained(mut task) => {
                if let Poll::Ready(result) = task.poll(&mut cx) {
                    self.resume_recheck(result?)?;
                    return Ok(true);
                }
                PendingEvidence::Retained(task)
            }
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
                                done.generation,
                                done.bounds.as_ref(),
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
            PendingEvidence::Subtree {
                subtree,
                subtree_evidence,
                discovery_guard,
                mut task,
            } => {
                if let Poll::Ready(result) = task.poll(&mut cx) {
                    self.finish_subtree_evidence(
                        subtree,
                        discovery_guard,
                        &subtree_evidence,
                        result?,
                    )?;
                    return Ok(true);
                }
                PendingEvidence::Subtree {
                    subtree,
                    subtree_evidence,
                    discovery_guard,
                    task,
                }
            }
        };
        self.slots.push(WorkerTask::PendingEvidence {
            pending,
            estimated_bytes,
        });
        Ok(progressed)
    }

    pub(super) fn record_evidence(&mut self, decision: &PruningResult, aggregate: bool) {
        let pruned = decision.static_zones_pruned + decision.dynamic_zones_pruned;
        if pruned != 0 {
            self.stats.static_zones_pruned += decision.static_zones_pruned;
            self.stats.dynamic_zones_pruned += decision.dynamic_zones_pruned;
            if aggregate {
                self.stats.aggregate_zones_pruned += pruned;
            }
            self.flush_telemetry();
        }
    }

    /// Only the observer needs a copy of the prior facts. Count a positive
    /// answer once, restricted to rows still live after this application.
    pub(super) fn commit_evidence(
        &self,
        conjunct: Option<usize>,
        progress: PruningEvidence,
        bounds: Option<&ZoneBounds>,
        active: &RowSet,
        satisfaction: &mut [ConjunctSatisfaction],
    ) -> PruningResult {
        let Some(observer) = &self.registration.bindings.evidence_observer else {
            return progress.finish(bounds, active, satisfaction);
        };
        let prior = satisfaction.to_vec();
        let result = progress.finish(bounds, active, satisfaction);
        let live = &result.candidate_rows;
        let count = |proof: &ConjunctSatisfaction| match proof {
            ConjunctSatisfaction::None => 0,
            ConjunctSatisfaction::Partial(rows) => live.intersect(rows).len(),
            ConjunctSatisfaction::All | ConjunctSatisfaction::AllAtGen(_) => live.len(),
        };
        let newly_proven = prior
            .iter()
            .zip(satisfaction.iter())
            .map(|(old, new)| count(new).saturating_sub(count(old)))
            .sum();
        observer.start(|id| crate::scan::EvidenceEvent::ScopeApplied {
            id,
            conjunct,
            live_before: active.len(),
            live_after: live.len(),
            newly_proven,
        });
        result
    }

    pub(super) fn apply_column_evidence(
        &mut self,
        c_idx: usize,
        generation: Option<u64>,
        bounds: Option<&ZoneBounds>,
        progress: PruningEvidence,
        active_rows: &mut RowSet,
        satisfaction_by_slot: &mut SatisfactionBySlot,
    ) -> bool {
        if progress.unchanged() {
            return !active_rows.is_empty();
        }
        let decision = self.commit_evidence(
            Some(c_idx),
            progress,
            bounds,
            active_rows,
            satisfaction_by_slot,
        );
        self.record_evidence(
            &decision,
            self.planner.request.program().is_scalar_aggregate(),
        );
        *active_rows = decision.candidate_rows;
        // An index can reject every row without any zone partition.
        // Credit the bound generation only if it is still current.
        if active_rows.is_empty()
            && let Some(generation) = generation
            && generation == self.conjunct_dyn_gen(c_idx)
        {
            self.registration.bindings.ewma.record(c_idx, 0, 100, 0);
            self.registration
                .bindings
                .ewma
                .record_dynamic_selectivity(c_idx, generation, 0);
        }
        !active_rows.is_empty()
    }
}
