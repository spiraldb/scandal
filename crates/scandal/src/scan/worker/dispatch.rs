//! Project runnable work into scheduler inputs, then claim one selected head.
//! The frontier rechecks ownership at claim time because a peer may win a race.

use std::sync::Arc;
use vortex_error::VortexResult;

use super::{LazyStep, PendingNodeTask, ScanWorker, WorkerTask};
use crate::kernel::LateMaterializationMode;
use crate::scan::scheduling::turn::{
    Admission, AdmissionStop, MIN_PENDING_BYTES, Pipeline, Purpose, Resources, Turn, WorkSource,
};

// Cap synchronous expansion between host submissions. A virtual sequence
// can otherwise keep advancing through empty children without any I/O.
pub(super) const PLANNING_QUANTUM: usize = 128;

impl ScanWorker {
    pub(super) fn pipeline(&self) -> Pipeline {
        let mut pipeline = Pipeline {
            work: self.registration.deque.summary(),
            ..Pipeline::default()
        };
        let work = &mut pipeline.work;
        for slot in &self.slots {
            if slot.is_pending() {
                pipeline.opening += usize::from(slot.is_scout_lazy());
                pipeline.metadata += usize::from(matches!(
                    slot,
                    WorkerTask::PendingNodeTask {
                        pending: PendingNodeTask::Lazy {
                            step: LazyStep::Metadata | LazyStep::Prefetch,
                            ..
                        },
                        ..
                    }
                ));
                work.pending_count += 1;
                work.pending_bytes = work
                    .pending_bytes
                    .saturating_add(slot.est_bytes().max(MIN_PENDING_BYTES));
            } else {
                work.ready_count += 1;
                work.ready_bytes = work.ready_bytes.saturating_add(slot.est_bytes());
                if slot.is_ready_unlock() {
                    work.has_ready_unlock = true;
                } else {
                    work.has_ready_emit = true;
                }
            }
        }
        pipeline
    }

    pub(super) fn resources(&self) -> Resources {
        let headroom = self.registration.scheduler.prefetch_headroom_bytes();
        Resources {
            headroom,
            share: headroom
                / self
                    .registration
                    .peers()
                    .max(self.registration.scheduler.active_sessions()),
            file_slots: self.max_concurrent_lazy_scouts,
        }
    }

    pub(super) fn advance_subtrees(&mut self, fuel: &mut usize) -> VortexResult<bool> {
        let mut pipeline = self.pipeline();
        let mut turn = self.scheduling.begin(pipeline);
        let demand = self.planner.traversal_constraints(
            self.registration.frontier.uses_prefix(),
            self.registration.output.has_row_limit(),
            self.priority_order.as_ref(),
        );
        let mut progressed = false;
        loop {
            if *fuel == 0 || self.registration.cancelled() {
                self.scheduling.stopped = Some(AdmissionStop::PublishReads);
                break;
            }
            while self
                .local_runs
                .last()
                .is_some_and(|r| r.cursor.remaining() == 0)
            {
                self.local_runs.pop();
            }
            let admission = if pipeline.idle() {
                Admission::demand(demand)
            } else {
                let resources = self.resources();
                let decision = self
                    .scheduling
                    .choose(&turn, pipeline, demand, resources, || {
                        let conjuncts = &self.planner.request.program().conjuncts;
                        self.stats.late_mat_morsels > 0
                            && self.stats.fused_single_rtt_morsels == 0
                            && self.late_mat_gate.mode == LateMaterializationMode::Adaptive
                            && !conjuncts.is_empty()
                            && (0..conjuncts.len()).all(|idx| {
                                self.registration
                                    .bindings
                                    .ewma
                                    .selectivity_ppm(idx, 0)
                                    .is_none()
                            })
                    });
                match decision {
                    Ok(admission) => admission,
                    Err(reason)
                        if demand.prefix
                            && pipeline.work.ready_count == 0
                            && matches!(reason, AdmissionStop::Window | AdmissionStop::Memory) =>
                    {
                        Admission::pioneer(demand, reason)
                    }
                    Err(reason) => {
                        self.scheduling.stopped = Some(reason);
                        break;
                    }
                }
            };
            let mut stop = admission.fallback();
            let Some(source) = self.claim_next(admission, &turn, &mut stop)? else {
                if stop == AdmissionStop::RetryHead {
                    *fuel -= 1;
                    pipeline = self.pipeline();
                    continue;
                }
                self.scheduling.stopped = Some(stop);
                break;
            };
            let after = self.pipeline();
            // Every successful claim spends one transition, even if it
            // leaves outstanding work for the host to drive.
            *fuel -= 1;
            self.scheduling.offered(&mut turn, source, pipeline, after);
            progressed = true;
            pipeline = after;
            if !self.ready_batches.is_empty() || self.registration.output.is_done() {
                break;
            }
        }
        Ok(progressed)
    }

    fn claim_next(
        &mut self,
        admission: Admission,
        turn: &Turn,
        stop: &mut AdmissionStop,
    ) -> VortexResult<Option<WorkSource>> {
        for &source in admission.sources() {
            if source == WorkSource::Discovery && !self.registration.frontier.has_discovery() {
                continue;
            }
            let purpose = match admission.purpose(source) {
                // A closed optional window can still admit the earliest
                // required row. Check its position under the claim lock.
                Err(_) if source == WorkSource::OrderedPrefix => Purpose::Demand,
                Ok(purpose) => purpose,
                Err(reason) => {
                    *stop = reason;
                    continue;
                }
            };
            let ahead = purpose.lookahead();
            let claimed = match source {
                WorkSource::OrderedPrefix => {
                    *stop = AdmissionStop::OrderedHead;
                    self.admit_prefix(admission, turn, purpose, stop)?
                }
                WorkSource::ReadySubtree => {
                    let ready = self.registration.frontier.pop_front_if(|start, step| {
                        if let Err(reason) = admission.admits(step) {
                            *stop = reason;
                            return false;
                        }
                        !(ahead && self.is_past_limit_cutoff(start))
                    });
                    if let Some((subtree, discovery_guard)) = ready {
                        self.advance_subtree(subtree, discovery_guard, ahead)?;
                        true
                    } else {
                        false
                    }
                }
                WorkSource::Partition => {
                    let Some(run) = self.local_runs.last() else {
                        continue;
                    };
                    let (ordinal, end) = run.cursor.snapshot();
                    if ordinal == end {
                        *stop = AdmissionStop::RetryHead;
                        return Ok(None);
                    }
                    if let Err(reason) = self.admit_step(
                        admission,
                        turn,
                        purpose,
                        run.next_step(ordinal),
                        Some(run.ordinal_count),
                        self.registration.peers(),
                    ) {
                        *stop = reason;
                        continue;
                    }
                    if ahead
                        && run
                            .delivery_range_hint(ordinal)
                            .is_none_or(|range| self.is_past_limit_cutoff(range.start))
                    {
                        continue;
                    }
                    // A lost claim invalidates the candidate. Recompute the
                    // new head before considering work from another run.
                    let run = Arc::clone(run);
                    if !self.claim_from_run(&run, ordinal, purpose)? {
                        *stop = AdmissionStop::RetryHead;
                        return Ok(None);
                    }
                    true
                }
                WorkSource::Discovery => {
                    if purpose == Purpose::Overlap
                        && self
                            .local_runs
                            .last()
                            .is_some_and(|run| admission.prefer_local(run.cursor.remaining()))
                    {
                        continue;
                    }
                    self.discover_child(purpose, admission.allow_file, stop)?
                }
                WorkSource::SharedRun => {
                    let claim = if self.planner.ordered_reduction {
                        self.registration
                            .frontier
                            .resume_ordered_reduction()
                            .map(|run| (run, false))
                    } else {
                        self.registration.frontier.steal_run()
                    };
                    let Some((run, stolen)) = claim else {
                        continue;
                    };
                    self.stats.steals += u64::from(stolen);
                    self.local_runs.push(run);
                    true
                }
            };
            if claimed {
                return Ok(Some(source));
            }
        }
        Ok(None)
    }
}
