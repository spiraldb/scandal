//! A host turn owns input progress until it parks, yields or hands off compute.
//! Keep delivery obligations live through the final deferred wake callback.

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;
use std::task::Waker;

use smallvec::SmallVec;
use vortex_array::ArrayRef;
use vortex_error::VortexResult;

use super::{ScanWorker, WorkerTask, WorkerWaitReason, dispatch};
use crate::budget::segment_budget::{InputProgressGuard, InputWait, SegmentBudget};
use crate::scan::EvidenceEvent;
use crate::scan::compute::{ComputeOutput, ReadyCompute, ScanWorkerProgress};
use crate::scan::driver::DeferredInputProgressGuard;
use crate::scan::frontier::WorkerReductionPhase;
use crate::scan::scheduling::turn::MAX_PIPELINED_TASKS;
use crate::scan::steal::ParkedMeteredGuard;
use crate::sync::{CallbackPanicGuard, WaitQueue, WaitRegistration, Waiter};

// Only actual dependencies can arm a storage pull. A cooperative
// continuation owns runnable input until the host drives or pauses it.
pub(super) enum WorkerSuspension {
    Private {
        _input: Arc<DeferredInputProgressGuard>,
    },
    Queued,
    Park {
        reason: WorkerWaitReason,
        host: Waiter,
        _registrations: SmallVec<[WaitRegistration; 4]>,
        wait: Option<Arc<InputWait>>,
        _metered_park: Option<ParkedMeteredGuard>,
    },
}

// What would be lost if this host call unwound? A peer can retire
// speculative input at LIMIT. Only a delivery survives that boundary.
pub(super) enum Obligation {
    None,
    Input,
    Delivery,
}

/// Ready work stays local until the host explicitly requests a handoff.
pub(super) enum ReadyStep {
    Compute(ReadyCompute),
    Report(ScanWorkerProgress),
}

impl ScanWorker {
    pub(super) fn transition<T>(
        &mut self,
        drive: impl FnOnce(&mut Self) -> VortexResult<T>,
    ) -> VortexResult<T> {
        debug_assert!(matches!(self.obligation, Obligation::None));
        self.obligation = Obligation::Input;
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let callbacks = CallbackPanicGuard::enter();
            let result = drive(self);
            self.registration.finish_publication();
            // Offloaded work owns a completion obligation. Only a claimed
            // batch is still ours until the last deferred callback returns.
            if matches!(self.obligation, Obligation::Input) {
                self.obligation = Obligation::None;
            }
            drop(callbacks);
            result
        }));
        let obligation = std::mem::replace(&mut self.obligation, Obligation::None);
        outcome.unwrap_or_else(|panic| {
            let _callbacks = CallbackPanicGuard::enter();
            match obligation {
                Obligation::None => {}
                Obligation::Input => {
                    self.registration
                        .fail_input(vortex_error::vortex_err!("worker input panicked"));
                }
                Obligation::Delivery => {
                    self.registration
                        .fail(vortex_error::vortex_err!("worker delivery panicked"));
                }
            }
            resume_unwind(panic)
        })
    }

    // Acquire before disarming a resumed wait. One turn spans all inline
    // continuations, including filter-to-decode and pre-output lookahead.
    pub(super) fn begin_turn(&self) -> Option<InputProgressGuard> {
        self.registration
            .scheduler
            .budget()
            .and_then(SegmentBudget::input_progress_guard)
    }

    pub(super) fn poll_turn<const INLINE: bool>(
        &mut self,
        await_input: bool,
        turn: &mut Option<InputProgressGuard>,
    ) -> VortexResult<ReadyStep> {
        self.pause();
        let mut pulling = false;
        let mut step = if !self.registration.needs_input() {
            ReadyStep::Report(ScanWorkerProgress::Done)
        } else if self.compute_issuer.outstanding() >= MAX_PIPELINED_TASKS
            || (self.reduction_phase == WorkerReductionPhase::Driving
                && self.compute_issuer.pending())
        {
            self.wait_for_compute()
        } else if let Some(step) = self
            .reduction_phase
            .before_poll(&self.registration.frontier, &mut self.accumulators)
        {
            ReadyStep::Report(match step {
                ScanWorkerProgress::Blocked(turnover) => self
                    .park_on(
                        WorkerWaitReason::Reduction,
                        self.wake_queue.waiter(),
                        [turnover],
                    )
                    .map_or(ScanWorkerProgress::Yield, ScanWorkerProgress::Blocked),
                done => done,
            })
        } else {
            pulling = await_input;
            let polled = self.poll_inner::<INLINE>();
            let mut step = self
                .settle_input(polled)?
                .unwrap_or(ReadyStep::Report(ScanWorkerProgress::Done));
            if matches!(step, ReadyStep::Report(ScanWorkerProgress::Done)) {
                if self.compute_issuer.pending() {
                    step = self.wait_for_compute();
                } else {
                    self.reduction_phase.finish(&self.registration.frontier);
                }
            }
            step
        };
        if pulling
            && matches!(step, ReadyStep::Report(ScanWorkerProgress::Blocked(_)))
            && let Some(WorkerSuspension::Park {
                wait: Some(wait), ..
            }) = &self.suspension
        {
            let mut active = self.registration.steal_pool.sponsor(wait);
            for slot in self.pipeline.local() {
                active |= slot.sponsor(wait);
            }
            if active {
                self.registration.scheduler.notify_driver();
            }
        }
        if !matches!(step, ReadyStep::Report(ScanWorkerProgress::Batch(_)))
            && !self.registration.needs_input()
        {
            drop(step);
            step = ReadyStep::Report(self.drain_committed()?);
        }
        if let ReadyStep::Report(ScanWorkerProgress::Batch(arr)) = step {
            return Ok(ReadyStep::Report(
                self.finish_batch(arr)?
                    .map_or(ScanWorkerProgress::Done, ScanWorkerProgress::Batch),
            ));
        }
        if matches!(step, ReadyStep::Report(ScanWorkerProgress::Done)) {
            self.flush_telemetry();
        } else if matches!(step, ReadyStep::Report(ScanWorkerProgress::Yield)) {
            // Planning fuel and publication boundaries can also yield
            // after acquiring a payload. All three host entry points share
            // the same continuation contract here.
            self.continue_compute(turn.take());
        }
        Ok(step)
    }

    fn drain_committed(&mut self) -> VortexResult<ScanWorkerProgress> {
        self.abort_early();
        if let Some(err) = self.registration.failure() {
            return Err(err);
        }
        if !self.registration.cancelled()
            && let Some(batch) = self.try_pop_ordered_batch()?
        {
            return Ok(ScanWorkerProgress::Batch(batch));
        }
        Ok(ScanWorkerProgress::Done)
    }

    // Arm the same wake queue used for I/O parks. Completing host work
    // can make progress even when the worker is blocked on another input.
    fn wait_for_compute(&mut self) -> ReadyStep {
        let waiter = self.wake_queue.waiter();
        let frontier = &self.registration.frontier;
        let shared = frontier.waiter_at(frontier.epoch());
        if !self.registration.needs_input() {
            return ReadyStep::Report(ScanWorkerProgress::Done);
        }
        ReadyStep::Report(
            self.park_on(WorkerWaitReason::HostCompute, waiter, [shared])
                .map_or(ScanWorkerProgress::Yield, ScanWorkerProgress::Blocked),
        )
    }

    // Arm a single wait transaction. A failed registration or a wake
    // during setup drops every subscription from this attempt.
    pub(super) fn park_on(
        &mut self,
        reason: WorkerWaitReason,
        local: Waiter,
        dependencies: impl IntoIterator<Item = Waiter>,
    ) -> Option<Waiter> {
        // A waiting peer can also resume on a stolen continuation.
        // Register for this turn before exposing the wake to any source.
        let wait = self
            .registration
            .scheduler
            .budget()
            .filter(|_| self.registration.steal_pool.metered)
            .map(|b| b.input_wait(&Arc::new(WaitQueue::new())));
        let bridge = match &wait {
            Some(wait) => Waker::from(Arc::clone(wait)),
            None => Waker::from(Arc::clone(&self.wake_queue)),
        };
        let mut pending = SmallVec::new();
        // Metadata futures and local completions wake the worker queue
        // directly. Route those through the same one-shot credit as I/O.
        let host = if let Some(wait) = &wait {
            let host = wait.waiter();
            pending.push(local.register_scoped(bridge.clone())?);
            host
        } else {
            local
        };
        for waiter in dependencies {
            pending.push(waiter.register_scoped(bridge.clone())?);
        }
        let metered_park = wait
            .as_ref()
            .map(|_| self.registration.steal_pool.enter_parked_metered());
        if host.has_advanced() {
            return None;
        }
        debug_assert!(self.suspension.is_none());
        self.suspension = Some(WorkerSuspension::Park {
            host: host.clone(),
            reason,
            _registrations: pending,
            wait,
            _metered_park: metered_park,
        });
        Some(host)
    }

    /// Withdraw a pending wait when the host returns buffered output
    /// instead of awaiting this worker. The next poll rechecks all inputs.
    pub fn pause(&mut self) {
        match self.suspension.take() {
            Some(WorkerSuspension::Park {
                _registrations,
                wait,
                ..
            }) => {
                drop(_registrations);
                if let Some(wait) = wait {
                    wait.invalidate();
                } else {
                    self.wake_queue.notify_all();
                }
            }
            Some(WorkerSuspension::Queued) => self.registration.deque.pause_queued(),
            Some(WorkerSuspension::Private { .. }) | None => {}
        }
    }

    pub(super) fn continue_compute(&mut self, turn: Option<InputProgressGuard>) {
        let Some(turn) = turn else { return };
        debug_assert!(self.suspension.is_none());
        let private = self.pipeline.has_ready_compute();
        if !private && self.registration.deque.is_empty() {
            return;
        }
        let Some(input) = self.registration.defer(turn) else {
            return;
        };
        if private {
            self.suspension = Some(WorkerSuspension::Private { _input: input });
        } else if self.registration.deque.defer_queued(input) {
            self.suspension = Some(WorkerSuspension::Queued);
        }
    }

    /// A failed input operation can race successful LIMIT or cancellation.
    /// Delivery errors are latched at the claim and always survive input closure.
    pub(super) fn settle_input<T>(&mut self, result: VortexResult<T>) -> VortexResult<Option<T>> {
        match result {
            Ok(value) => Ok(Some(value)),
            Err(error) => {
                self.registration.fail_input(error);
                self.flush_telemetry();
                self.abort_early();
                self.registration.failure().map_or(Ok(None), Err)
            }
        }
    }

    fn finish_batch(&mut self, batch: ArrayRef) -> VortexResult<Option<ArrayRef>> {
        self.obligation = Obligation::Delivery;
        if self.registration.needs_input() {
            let lookahead = self.stage_pre_batch_lookahead();
            self.settle_input(lookahead)?;
        }
        if !self.registration.needs_input() {
            self.abort_early();
            if self.registration.cancelled() {
                return self.registration.failure().map_or(Ok(None), Err);
            }
        }
        self.pause();
        if let Some(observer) = &self.registration.bindings.evidence_observer {
            observer.emit(EvidenceEvent::Output {
                rows: batch.len() as u64,
            });
        }
        self.stats.batches_emitted += 1;
        self.stats.rows_emitted = self.stats.rows_emitted.saturating_add(batch.len() as u64);
        self.flush_telemetry();
        Ok(Some(batch))
    }

    pub(super) fn complete_turn<const INLINE: bool>(
        &mut self,
        result: VortexResult<ComputeOutput>,
    ) -> VortexResult<Option<ArrayRef>> {
        self.pause();
        if !self.registration.needs_input() {
            self.abort_early();
            return self.registration.failure().map_or(Ok(None), Err);
        }
        let completed = result.and_then(|output| self.complete_inner::<INLINE>(output));
        let out = self.settle_input(completed)?.flatten();
        if !INLINE && self.registration.needs_input() {
            self.flush_io_if_dirty();
        }
        self.wake_queue.notify_all();
        if let Some(batch) = out {
            if !INLINE {
                self.push_ready_batch(batch);
                return Ok(None);
            }
            self.finish_batch(batch)
        } else if !self.registration.needs_input() {
            self.abort_early();
            self.registration.failure().map_or(Ok(None), Err)
        } else {
            Ok(None)
        }
    }

    /// Refills and flushes the next lookahead I/O wave right before returning an output batch when
    /// no background wave is currently in flight (skipping row-limit scans or pure in-memory
    /// zero-I/O mocks), overlapping next-chunk reads with downstream CPU even on dynamic-filter scans.
    fn stage_pre_batch_lookahead(&mut self) -> VortexResult<()> {
        if self.partial_window().is_some()
            || self.registration.cancelled()
            || self.registration.output.is_done()
            || self.registration.output.has_row_limit()
            || (!self.scheduling.saw_payload
                && !self.registration.frontier.has_discovery()
                && !self.registration.frontier.has_lazy_prefix()
                && !self.local_runs.iter().any(|r| r.may_need_expansion_permit))
        {
            let _ = self.flush_io_if_dirty();
            return Ok(());
        }
        let has_pending = self.pipeline.local().iter().any(WorkerTask::is_pending)
            || self.registration.deque.flags().2;
        if !has_pending && !self.has_ready_unlock() {
            let mut fuel = dispatch::PLANNING_QUANTUM;
            let _ = self.advance_subtrees(&mut fuel)?;
        }
        let _ = self.flush_io_if_dirty();
        Ok(())
    }
}
