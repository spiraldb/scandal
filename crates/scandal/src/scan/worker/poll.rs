//! Poll dependencies, admit work and check every wake source before parking.

use vortex_error::VortexResult;

use super::{ReadyStep, ScanWorker, WorkerWaitReason, dispatch};
use crate::scan::SchedulingStopReason;
use crate::scan::compute::ScanWorkerProgress;
use crate::scan::steal::StealableTask;
use crate::sync::{OrderedStep, Waiter};

impl ScanWorker {
    pub(super) fn poll_inner<const INLINE: bool>(&mut self) -> VortexResult<ReadyStep> {
        let mut fuel = dispatch::PLANNING_QUANTUM;
        self.accumulators.check_valid()?;

        loop {
            // A format can self-wake until the host drives a read. Bound
            // retries as well as admissions with the same turn budget.
            if fuel == 0 {
                self.flush_io_if_dirty();
                return Ok(ReadyStep::Report(ScanWorkerProgress::Yield));
            }
            fuel -= 1;
            if !self.registration.needs_input() {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Yield));
            }
            if let Some(batch) = self.pop_ready_batch()? {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Batch(batch)));
            }

            // 1. Snapshot worker + steal-pool wake epochs BEFORE polling/admitting slots so any
            //    concurrent `PendingNodeTask`, `PendingEvidence`, or stealable `PendingMorselReads` completion
            //    is guaranteed to advance them, then poll all active slots + own deque.
            let wake_epoch = self.wake_queue.epoch();
            let steal_epoch = self.registration.steal_pool.epoch();
            // A peer can complete the current prefix with a tombstone.
            // Observe its epoch before polling parked pages and inspecting output.
            let prefix_waiter = self
                .registration
                .output
                .order_buffer()
                .filter(|_| {
                    self.registration.steal_pool.metered || self.registration.frontier.uses_prefix()
                })
                .map(|ob| ob.progress_waiter());

            let polled_progress = self.poll_slots()?;
            // 2. Drain any batches answered by metadata or ready contiguous `OrderBuffer` batches before extra planning.
            if let Some(batch) = self.pop_ready_batch()? {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Batch(batch)));
            }
            if let Some(batch) = self.try_pop_ordered_batch()? {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Batch(batch)));
            }
            if self.registration.output.is_done() {
                self.abort_early();
                return Ok(ReadyStep::Report(ScanWorkerProgress::Done));
            }

            // 3. Steal ready in-RAM peer work (`UnlockIo` > `EmitBatch` > completed
            //    `PendingMorselReads`) before admitting new work when metered pressure,
            //    ordered-prefix delivery, or lack of own/discovery/bisectable-run work applies.
            //    On unmetered unordered scans, prefer local runs, discovery files, or
            //    unowned/bisectable `SharedRun`s in `Frontier::state.runs` so idle workers
            //    bisect multi-RG/multi-chunk files before stealing single morsels from peers.
            let prefer_local_work = !self.registration.steal_pool.metered
                && !self.registration.frontier.uses_prefix()
                && (!self.local_runs.is_empty()
                    || self.registration.frontier.has_discovery()
                    || self.registration.frontier.has_bisectable_run());
            if !prefer_local_work
                && !self.pipeline.has_ready_compute()
                && !self.registration.deque.has_any_ready()
                && let Some(stolen) = self
                    .registration
                    .steal_pool
                    .try_steal(&self.registration.deque, &mut self.steal_victim_hint)
            {
                self.stats.steals += 1;
                match stolen {
                    StealableTask::ReadyCompute { work, .. } => {
                        let Some(work) = self.try_revalidate_ready_compute::<INLINE>(work)? else {
                            if !INLINE {
                                let _ = self.flush_io_if_dirty();
                            }
                            continue;
                        };
                        if !(INLINE && work.unlocks_io()) {
                            let _ = self.flush_io_if_dirty();
                        }
                        return Ok(ReadyStep::Compute(work));
                    }
                    StealableTask::PendingMorselReads { pending, .. } => {
                        self.complete_pending_morsel_reads(*pending)?;
                        if !INLINE {
                            let _ = self.flush_io_if_dirty();
                        }
                        continue;
                    }
                    StealableTask::BenchDummy { .. } => {
                        unreachable!("BenchDummy is only used in BenchStealPool");
                    }
                }
            }

            // 4. Snapshot before checking returned operations or discovering work.
            let frontier_epoch = self.registration.frontier.epoch();
            if let Some(batch) = self.pop_ready_batch()? {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Batch(batch)));
            }
            if let Some(handoff) = self.registration.frontier.take_pending() {
                self.accept_handoff(handoff);
                continue;
            }

            // 4. Unified planner = stealable lookahead: advance local/discovery work BEFORE
            //    stealing peer files so multi-file scans preserve per-worker file locality.
            //    In inline mode, hold staged reads across consecutive `UnlockIo` steps so
            //    adjacent morsels coalesce into a single flush and physical read wave.
            let admitted = self.advance_subtrees(&mut fuel)?;
            let defer_flush = INLINE
                && self.has_ready_unlock()
                && self.ready_batches.is_empty()
                && self.scheduling.stop_reason != Some(SchedulingStopReason::PublishReads);
            let flushed = if defer_flush {
                false
            } else {
                self.flush_io_if_dirty()
            };
            if self.scheduling.stop_reason == Some(SchedulingStopReason::PublishReads) {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Yield));
            }
            if !self.ready_batches.is_empty() || (flushed && self.poll_slots()?) {
                continue;
            }

            // 5. Hand back the highest-priority ready CPU work unit (`UnlockIo` first, else
            //    earliest `EmitBatch`) AFTER lookahead I/O has been staged (and flushed for
            //    terminal compute or offloaded callers).
            if let Some(work) = self.pick_ready_compute() {
                let Some(work) = self.try_revalidate_ready_compute::<INLINE>(work)? else {
                    if !INLINE {
                        let _ = self.flush_io_if_dirty();
                    }
                    continue;
                };
                if !(INLINE && work.unlocks_io()) {
                    let _ = self.flush_io_if_dirty();
                }
                return Ok(ReadyStep::Compute(work));
            }

            if self.flush_io_if_dirty() {
                continue;
            }

            if polled_progress || admitted {
                continue;
            }

            // 6. No local compute ready and no local/discovery work could be admitted (either
            //    blocked on I/O, constrained by memory, or frontier exhausted): steal ready
            //    in-RAM work (`UnlockIo` > `EmitBatch` > completed `PendingMorselReads`) from
            //    peer deques before parking, draining `SegmentBudget` RAM and eliminating stragglers.
            if (!self.pipeline.has_ready_compute() && !self.registration.deque.has_any_ready())
                && let Some(stolen) = self
                    .registration
                    .steal_pool
                    .try_steal(&self.registration.deque, &mut self.steal_victim_hint)
            {
                self.stats.steals += 1;
                match stolen {
                    StealableTask::ReadyCompute { work, .. } => {
                        let Some(work) = self.try_revalidate_ready_compute::<INLINE>(work)? else {
                            if !INLINE {
                                let _ = self.flush_io_if_dirty();
                            }
                            continue;
                        };
                        if !(INLINE && work.unlocks_io()) {
                            let _ = self.flush_io_if_dirty();
                        }
                        return Ok(ReadyStep::Compute(work));
                    }
                    StealableTask::PendingMorselReads { pending, .. } => {
                        self.complete_pending_morsel_reads(*pending)?;
                        if !INLINE {
                            let _ = self.flush_io_if_dirty();
                        }
                        continue;
                    }
                    StealableTask::BenchDummy { .. } => {
                        unreachable!("BenchDummy is only used in BenchStealPool");
                    }
                }
            }

            // 7. All active local / deque slots are blocked on I/O/async, or all are empty.
            if !self.pipeline.local().is_empty() || !self.registration.deque.is_empty() {
                if let Some(waiter) = self.build_blocked_waiter(
                    self.wake_queue.waiter_at(wake_epoch),
                    self.registration.steal_pool.waiter_at(steal_epoch),
                    frontier_epoch,
                    prefix_waiter.as_ref(),
                ) {
                    self.reconsider_evidence();
                    return Ok(ReadyStep::Report(ScanWorkerProgress::Blocked(waiter)));
                }
                // A slot's waiter advanced concurrently while registering; loop immediately!
                continue;
            }

            // A short, nonblocking probe is enough while local work exists.
            // Sleeping requires a stable check of *every* victim and its epoch.
            if self
                .registration
                .steal_pool
                .ready_peer(&self.registration.deque, &mut self.steal_victim_hint)
            {
                continue;
            }
            let steal_waiter = self.registration.steal_pool.waiter_at(steal_epoch);
            if let Some(ob) = self.registration.output.order_buffer().cloned() {
                match self.pop_ordered(&ob)? {
                    OrderedStep::Batch { payload, .. } => {
                        return Ok(ReadyStep::Report(ScanWorkerProgress::Batch(payload)));
                    }
                    OrderedStep::Blocked(waiter) => {
                        let wake_waiter = self.wake_queue.waiter_at(wake_epoch);
                        if prefix_waiter.as_ref().is_some_and(Waiter::has_advanced) {
                            continue;
                        }
                        // A retiring peer may transfer an outstanding footer
                        // without advancing the ordered output boundary.
                        let frontier = self.registration.frontier.waiter_at(frontier_epoch);
                        if let Some(wait) = self.park_on(
                            WorkerWaitReason::OrderedOutput,
                            wake_waiter,
                            [waiter, steal_waiter, frontier],
                        ) {
                            return Ok(ReadyStep::Report(ScanWorkerProgress::Blocked(wait)));
                        }
                        continue;
                    }
                    OrderedStep::Done => return Ok(ReadyStep::Report(ScanWorkerProgress::Done)),
                }
            }

            if !self.registration.needs_input() {
                self.abort_early();
                return Ok(ReadyStep::Report(ScanWorkerProgress::Done));
            }
            if self.registration.steal_pool.total_len() == 0
                && self.registration.frontier.is_exhausted()
                && !steal_waiter.has_advanced()
            {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Done));
            }
            let wake_waiter = self.wake_queue.waiter_at(wake_epoch);
            let frontier = self.registration.frontier.waiter_at(frontier_epoch);
            if let Some(wait) = self.park_on(
                WorkerWaitReason::Input,
                wake_waiter,
                [steal_waiter, frontier],
            ) {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Blocked(wait)));
            }
        }
    }

    /// Builds a single [`Waiter`] that fires as soon as ANY active local or stealable deque slot
    /// makes progress. Returns `None` if a slot already became ready during registration.
    fn build_blocked_waiter(
        &mut self,
        worker_waiter: Waiter,
        steal_waiter: Waiter,
        frontier_epoch: u64,
        prefix_waiter: Option<&Waiter>,
    ) -> Option<Waiter> {
        // A sibling can satisfy LIMIT while this worker is waiting for a slow
        // footer. Register against the epochs captured before admission.
        let limited = self.registration.output.has_row_limit();
        if limited && self.registration.output.is_done() {
            return None;
        }
        let has_deque = !self.registration.deque.is_empty();
        // A peer may have taken the last queued read since our poll.
        // Re-enter the idle protocol instead of parking without a wake source.
        if !has_deque && self.pipeline.local().is_empty() {
            return None;
        }
        // Register before sleeping even for a single pending read. The host
        // may cancel without completing that read until the scan has drained.
        if self.registration.cancelled() {
            return None;
        }
        if worker_waiter.has_advanced() {
            return None;
        }
        if (has_deque && self.registration.deque.has_any_ready())
            || self
                .registration
                .steal_pool
                .ready_peer(&self.registration.deque, &mut self.steal_victim_hint)
        {
            return None;
        }
        let frontier = self.registration.frontier.waiter_at(frontier_epoch);
        self.park_on(
            WorkerWaitReason::Input,
            worker_waiter,
            std::iter::once(frontier)
                .chain(prefix_waiter.cloned())
                .chain([steal_waiter]),
        )
    }
}
