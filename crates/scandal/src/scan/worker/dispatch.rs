//! Project runnable work into scheduler inputs, then claim one selected head.
//! The frontier rechecks ownership at claim time because a peer may win a race.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use vortex_error::VortexResult;

use super::{LazyStep, PendingNode, PipelineSlot, Worker};
use crate::kernel::LateMaterializationMode;
use crate::scan::scheduling::turn::{
    Admission, AdmissionStop, MIN_PENDING_BYTES, Pipeline, Purpose, Resources, Turn, WorkSource,
};

// Cap synchronous expansion between host submissions. A virtual sequence
// can otherwise keep advancing through empty children without any I/O.
pub(super) const PLANNING_QUANTUM: usize = 128;

impl Worker {
    pub(super) fn pipeline(&self) -> Pipeline {
        let mut pipeline = Pipeline {
            work: self.deque.summary(),
            ..Pipeline::default()
        };
        let work = &mut pipeline.work;
        for slot in &self.slots {
            if slot.is_pending() {
                pipeline.opening += usize::from(slot.is_scout_lazy());
                pipeline.metadata += usize::from(matches!(
                    slot,
                    PipelineSlot::PendingNode {
                        pending: PendingNode::ScoutLazy {
                            step: LazyStep::Metadata | LazyStep::Prefetch(_),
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

    fn peers(&self) -> usize {
        self.shared
            .active_workers
            .load(Ordering::Relaxed)
            .max(self.expected_workers)
            .max(1)
    }

    pub(super) fn resources(&self) -> Resources {
        let headroom = self.shared.scheduler.prefetch_headroom_bytes();
        Resources {
            headroom,
            share: headroom / self.peers().max(self.shared.scheduler.active_sessions()),
            file_slots: self.max_concurrent_lazy_scouts,
        }
    }

    pub(super) fn advance_regions(&mut self, fuel: &mut usize) -> VortexResult<bool> {
        let mut pipeline = self.pipeline();
        let mut turn = self.scheduling.begin(pipeline);
        let demand = self.planner.region_demand(
            self.uses_ordered_prefix(),
            self.shared.output.has_row_limit(),
            self.priority_order.as_ref(),
        );
        let mut progressed = false;
        loop {
            if *fuel == 0 || self.shared.cancelled.load(Ordering::Acquire) {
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
                        let conjuncts = &self.planner.request.blueprint().conjuncts;
                        self.stats.late_mat_morsels > 0
                            && self.stats.fused_single_rtt_morsels == 0
                            && self.late_mat_gate.mode == LateMaterializationMode::Adaptive
                            && !conjuncts.is_empty()
                            && (0..conjuncts.len())
                                .all(|idx| self.bindings.ewma.selectivity_ppm(idx, 0).is_none())
                    });
                match decision {
                    Ok(admission) => admission,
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
            if after.work.pending_count <= pipeline.work.pending_count {
                *fuel -= 1;
            }
            self.scheduling.offered(&mut turn, source, pipeline, after);
            progressed = true;
            pipeline = after;
            if !self.ready_batches.is_empty() || self.shared.output.is_done() {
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
            if source == WorkSource::Discovery && !self.shared.frontier.has_discovery() {
                continue;
            }
            let purpose = match admission.purpose(source) {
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
                    self.admit_prefix(purpose)?
                }
                WorkSource::ReadyRegion => {
                    let ready = self.shared.frontier.pop_front_if(|start, step| {
                        if let Err(reason) = admission.admits(step) {
                            *stop = reason;
                            return false;
                        }
                        if ahead && self.is_past_limit_cutoff(start) {
                            return false;
                        }
                        if self
                            .shared
                            .output
                            .order_buffer()
                            .is_some_and(|buffer| !buffer.can_admit(start))
                        {
                            *stop = AdmissionStop::OrderedHead;
                            return false;
                        }
                        true
                    });
                    if let Some((work, proofs, context)) = ready {
                        self.start_ready(work, proofs, context, ahead)?;
                        true
                    } else {
                        false
                    }
                }
                WorkSource::Partition => {
                    let Some(run) = self.local_runs.last() else {
                        continue;
                    };
                    let (index, end) = run.cursor.snapshot();
                    if index == end {
                        *stop = AdmissionStop::RetryHead;
                        return Ok(None);
                    }
                    if ahead && let Err(reason) = admission.admits(run.next_step(index)) {
                        *stop = reason;
                        continue;
                    }
                    if purpose == Purpose::Overlap
                        && !self.shared.frontier.has_discovery()
                        && turn.local_share_used(
                            run.visit_count,
                            self.peers(),
                            self.scheduling.rtt_ns > 0
                                && self.scheduling.rtt_ns
                                    < self.late_mat_gate.min_rtt_ns_for_fusion,
                        )
                    {
                        *stop = AdmissionStop::FairShare;
                        continue;
                    }
                    if let Some(range) = run.row_range(index) {
                        if ahead && self.is_past_limit_cutoff(range.start) {
                            continue;
                        }
                        if self
                            .shared
                            .output
                            .order_buffer()
                            .is_some_and(|buffer| !buffer.can_admit(range.start))
                        {
                            *stop = AdmissionStop::OrderedHead;
                            return Ok(None);
                        }
                    } else if ahead {
                        continue;
                    }
                    // A lost claim invalidates the candidate. Recompute the
                    // new head before considering work from another run.
                    let run = Arc::clone(run);
                    if !self.claim_from_run(&run, index, purpose)? {
                        *stop = AdmissionStop::RetryHead;
                        return Ok(None);
                    }
                    true
                }
                WorkSource::Discovery => {
                    if *stop == AdmissionStop::OrderedHead {
                        continue;
                    }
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
                    if *stop == AdmissionStop::OrderedHead {
                        continue;
                    }
                    let claim = if self.planner.ordered_reduction {
                        self.shared
                            .frontier
                            .resume_fold_run()
                            .map(|run| (run, false))
                    } else {
                        self.shared.frontier.steal_run()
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
