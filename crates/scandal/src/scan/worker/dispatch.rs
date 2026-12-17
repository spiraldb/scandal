//! Project runnable work into scheduler inputs, then claim one selected head.
//! The frontier rechecks ownership at claim time because a peer may win a race.

use std::sync::Arc;
use vortex_error::VortexResult;

use super::{ExpansionStep, PendingNodeTask, ScanWorker, WorkerTask};
use crate::kernel::LateMaterializationMode;
use crate::scan::scheduling::turn::{
    MIN_PENDING_BYTES, PipelineOccupancy, SchedulingDecision, SchedulingPurpose,
    SchedulingStopReason, SchedulingTurn, WorkSource, WorkerCapacity,
};
use crate::sync::ByteWeighted;

// Cap synchronous expansion between host submissions. A virtual sequence
// can otherwise keep advancing through empty children without any I/O.
pub(super) const PLANNING_QUANTUM: usize = 128;

enum ClaimOutcome {
    Claimed(WorkSource),
    RetryHead,
    Stop(SchedulingStopReason),
}

impl ScanWorker {
    pub(super) fn pipeline_occupancy(&self) -> PipelineOccupancy {
        let mut pipeline = PipelineOccupancy {
            tasks: self.registration.deque.summary(),
            ..PipelineOccupancy::default()
        };
        let tasks = &mut pipeline.tasks;
        // Only pending morsel reads represent compressed input. Ready tasks
        // carry the same weight whether local or offered to peers.
        let payload = tasks.pending_bytes;
        for slot in &self.slots {
            if slot.is_pending() {
                pipeline.pending_expansions += usize::from(slot.counts_as_pending_expansion());
                pipeline.pending_metadata_loads += usize::from(matches!(
                    slot,
                    WorkerTask::PendingNodeTask {
                        pending: PendingNodeTask::Lazy {
                            step: ExpansionStep::RequiredMetadata
                                | ExpansionStep::SpeculativeMetadata,
                            ..
                        },
                        ..
                    }
                ));
                tasks.pending_count += 1;
                tasks.pending_bytes = tasks
                    .pending_bytes
                    .saturating_add(slot.estimated_bytes().max(MIN_PENDING_BYTES));
            } else {
                tasks.ready_count += 1;
                tasks.ready_bytes = tasks.ready_bytes.saturating_add(slot.estimated_bytes());
                if slot.is_ready_unlock() {
                    tasks.has_ready_unlock = true;
                } else {
                    tasks.has_ready_emit = true;
                }
            }
        }
        pipeline.decoded_overhead = self
            .ready_batches
            .iter()
            .fold(self.scheduling.decoded_overhead(payload), |bytes, batch| {
                bytes.saturating_add(batch.byte_weight())
            });
        pipeline
    }

    pub(super) fn worker_capacity(&self) -> WorkerCapacity {
        let headroom_bytes = self.registration.scheduler.prefetch_headroom_bytes();
        WorkerCapacity {
            headroom_bytes,
            fair_share_bytes: headroom_bytes
                / self
                    .registration
                    .peers()
                    .max(self.registration.scheduler.active_sessions()),
            expansion_slots: self
                .registration
                .options
                .target_pending_expansions_per_worker,
            // Shared ordered output reduces the optional cap once. It does
            // not belong to every worker's independent storage fair share.
            max_decoded_lookahead_bytes: self.registration.options.max_decoded_lookahead_bytes.map(
                |limit| {
                    limit.saturating_sub(
                        self.registration
                            .output
                            .order_buffer()
                            .map_or(0, |ob| ob.buffered_bytes()),
                    )
                },
            ),
        }
    }

    pub(super) fn advance_subtrees(&mut self, fuel: &mut usize) -> VortexResult<bool> {
        let mut pipeline = self.pipeline_occupancy();
        let mut turn = self.scheduling.begin(pipeline);
        let demand = self.planner.traversal_constraints(
            self.registration.frontier.uses_prefix(),
            self.registration.output.has_row_limit(),
            self.stats.batches_emitted == 0,
            self.subtree_ranking.as_ref(),
        );
        let mut progressed = false;
        loop {
            if *fuel == 0 || self.registration.cancelled() {
                self.scheduling.stop_reason = Some(SchedulingStopReason::PublishReads);
                break;
            }
            while self
                .local_runs
                .last()
                .is_some_and(|r| r.cursor.remaining() == 0)
            {
                self.local_runs.pop();
            }
            let choice = self.scheduling.choose(
                &turn,
                pipeline,
                demand,
                || self.worker_capacity(),
                || {
                    let conjuncts = &self.planner.request.program().conjuncts;
                    self.stats.morsels_with_deferred_reads > 0
                        && self.stats.morsels_offered_fused_reads == 0
                        && self.registration.options.late_mat_gate.mode
                            == LateMaterializationMode::Adaptive
                        && !conjuncts.is_empty()
                        && (0..conjuncts.len()).all(|idx| {
                            self.registration
                                .bindings
                                .ewma
                                .selectivity_ppm(idx)
                                .is_none()
                        })
                },
            );
            let decision = match choice {
                Ok(decision) => decision,
                Err(reason) => {
                    self.scheduling.stop_reason = Some(reason);
                    break;
                }
            };
            let source = match self.claim_next(decision, &turn)? {
                ClaimOutcome::Claimed(source) => source,
                ClaimOutcome::RetryHead => {
                    *fuel -= 1;
                    pipeline = self.pipeline_occupancy();
                    continue;
                }
                ClaimOutcome::Stop(reason) => {
                    self.scheduling.stop_reason = Some(reason);
                    break;
                }
            };
            let after = self.pipeline_occupancy();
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
        decision: SchedulingDecision,
        turn: &SchedulingTurn,
    ) -> VortexResult<ClaimOutcome> {
        let mut stop = decision.fallback();
        for &source in decision.sources() {
            if source == WorkSource::Discovery && !self.registration.frontier.has_discovery() {
                continue;
            }
            let purpose = match decision.purpose(source) {
                // A closed optional window can still admit the earliest
                // required row. Check its position under the claim lock.
                Err(_) if source == WorkSource::OrderedPrefix => SchedulingPurpose::Demand,
                Ok(purpose) => purpose,
                Err(reason) => {
                    stop = reason;
                    continue;
                }
            };
            let ahead = purpose.lookahead();
            let claimed = match source {
                WorkSource::OrderedPrefix => {
                    stop = SchedulingStopReason::OrderedHead;
                    self.admit_prefix(decision, turn, purpose, &mut stop)?
                }
                WorkSource::ReadySubtree => {
                    let ready = self.registration.frontier.pop_front_if(|start, step| {
                        if let Err(reason) = decision.admits_ready(step, self.slots.is_empty()) {
                            stop = reason;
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
                        return Ok(ClaimOutcome::RetryHead);
                    }
                    if let Err(reason) = self.admit_step(
                        decision,
                        turn,
                        purpose,
                        // Exclude local continuations such as evidence waits.
                        // Only pending deque entries are known payload reads.
                        if decision.overlap_chunks && self.slots.is_empty() {
                            run.local_step(ordinal)
                        } else {
                            run.next_step(ordinal)
                        },
                        Some(run.ordinal_count),
                        self.registration.peers(),
                    ) {
                        stop = reason;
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
                        return Ok(ClaimOutcome::RetryHead);
                    }
                    true
                }
                WorkSource::Discovery => {
                    if purpose == SchedulingPurpose::Overlap
                        && self
                            .local_runs
                            .last()
                            .is_some_and(|run| decision.prefer_local(run.cursor.remaining()))
                    {
                        continue;
                    }
                    self.discover_child(purpose, decision.expansion, &mut stop)?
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
                return Ok(ClaimOutcome::Claimed(source));
            }
        }
        Ok(ClaimOutcome::Stop(stop))
    }
}
