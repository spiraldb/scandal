//! A worker can pay for lookahead while no host is pulling. Until claim,
//! the successful payloads can be shed under hard pressure. The batch
//! still owns its exact keys, unfinished subscriptions and terminal errors.
use smallvec::SmallVec;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use std::collections::BTreeMap;
use vortex_error::{VortexResult, vortex_err};

use super::{
    BatchSink, BatchState, Consumer, PlacedBuffer, ReadBatch, ReadBatchOutcome, ReadBatchSlot,
};
use crate::budget::SegmentBudget;
use crate::budget::segment_budget::InputWait;
use crate::io::IoSession;
use crate::io::scheduler::IoScheduler;
use crate::io::scheduler::ReadAheadLease;
use crate::io::session::{SessionId, StagedReads};

mod pulls;
pub(crate) use pulls::ParkedPulls;
use pulls::PullDependency;

/// A host refusal belongs only to the pull which encountered it.
/// Holding this witness cannot prolong the wait or keep a consumer alive.
#[derive(Clone)]
pub(in crate::io) enum DemandOrigin {
    Direct,
    Pull(PullSnapshot, Option<u64>),
}

/// Registration snapshots only the denials this particular batch has
/// seen before the worker parked. Concurrent drains cannot advance it.
#[derive(Clone)]
pub(in crate::io) struct PullSnapshot {
    wait: Weak<InputWait>,
    yielded: u64,
}

impl DemandOrigin {
    pub(in crate::io) fn same_pull(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Direct, Self::Direct) => true,
            (Self::Pull(a, x), Self::Pull(b, y)) => a.wait.ptr_eq(&b.wait) && x == y,
            _ => false,
        }
    }
}

/// Each index belongs to the pool whose grants these waves can return.
/// It never owns the wave, its buffers or a worker.
#[derive(Default)]
pub(crate) struct UnclaimedBatchIndex {
    waves: Mutex<BTreeMap<u64, Weak<BatchState>>>,
    round: AtomicU64,
}

struct UnclaimedBatchRegistration {
    budget: SegmentBudget,
    key: u64,
}

impl Drop for UnclaimedBatchRegistration {
    fn drop(&mut self) {
        self.budget.unclaimed().waves.lock().remove(&self.key);
    }
}

pub(super) struct BatchReplay {
    // Only a consumer actually parked on this operation can justify
    // refusing it. No waiter or worker is kept alive by a dependency.
    waits: SmallVec<[PullDependency; 1]>,
    registration: UnclaimedBatchRegistration,
    retry: Option<BatchRetry>,
    // Last completed-input denial observed by this batch. Older
    // parked workers cannot spend the next pull's right to proceed.
    yielded: u64,
}

/// Only a claim can spend a retry. Neither a worker change, a driver
/// pass, nor another slot lost from the same wave starts a new attempt.
struct BatchRetry {
    session: SessionId,
    attempt: u8,
    cutoff: Option<u64>,
}

impl BatchRetry {
    // A paused consumer cannot permanently reserve memory. Conversely,
    // adversarially interleaved pulls can always displace a completed
    // wave. Bound physical work even in that case.
    const MAX_ATTEMPTS: u8 = 8;

    fn next(previous: Option<Self>, session: SessionId) -> VortexResult<Self> {
        let attempt = previous.map_or(1, |r| r.attempt + 1);
        if attempt > Self::MAX_ATTEMPTS {
            return Err(vortex_err!(
                "Host memory pressure repeatedly displaced required input after {} exact retries",
                Self::MAX_ATTEMPTS
            ));
        }
        Ok(Self {
            session,
            attempt,
            cutoff: None,
        })
    }

    // Each later attempt gives the consumer one more pull to claim its
    // result. Number these opportunities in a single budget-wide order,
    // so a challenger only needs one watermark across all completed waves.
    fn yield_until(&mut self, index: &UnclaimedBatchIndex, pull: &PullSnapshot) -> Option<u64> {
        let turns = u64::from(self.attempt);
        let end = *self
            .cutoff
            .get_or_insert_with(|| index.round.fetch_add(turns, Ordering::Relaxed) + turns);
        (pull.yielded < end).then(|| pull.yielded.max(end - turns) + 1)
    }
}

impl BatchReplay {
    pub(super) fn budget(&self) -> &SegmentBudget {
        &self.registration.budget
    }

    // Only reissued host inputs use exact, non-coalesced transfers.
    // One lost slot already commits the wave to another restage.
    fn partial(&self, slots: &[ReadBatchSlot]) -> Option<u64> {
        self.retry.as_ref()?;
        (slots
            .iter()
            .any(|s| matches!(s, ReadBatchSlot::Filled(req, _) if req.placement().is_host()))
            && !slots
                .iter()
                .any(|s| matches!(s, ReadBatchSlot::Reclaimed(_))))
        .then_some(self.registration.key)
    }

    pub(super) fn demand_origin(&self, slots: &[ReadBatchSlot]) -> Option<DemandOrigin> {
        let pull = self.waits.iter().find_map(PullDependency::first_pending)?;
        Some(DemandOrigin::Pull(pull, self.partial(slots)))
    }
}

impl BatchSink {
    // Never hold a second wave lock when recording a denial.
    fn yield_to(&self, cutoff: u64) {
        if let Some(batch) = self.0.upgrade()
            && let Consumer::Replay(owner) = &mut batch.wave.lock().consumer
            && cutoff > owner.yielded
        {
            // Later registrations must snapshot the new watermark.
            for dependencies in &owner.waits {
                dependencies.seal();
            }
            owner.yielded = cutoff;
        }
    }
}

impl SegmentBudget {
    /// Preserve the oldest intact partial retry that this driver can
    /// finish. A non-replayable consumer can displace even that wave.
    /// No balance is held for unfinished requests.
    pub(in crate::io) fn reclaim_unclaimed(
        &self,
        driver: Option<(&IoScheduler, Option<SessionId>, &BatchSink, &PullSnapshot)>,
        mut funded: impl FnMut() -> bool,
    ) -> (bool, Option<BatchSink>) {
        let candidates: Vec<_> = self.unclaimed().waves.lock().values().cloned().collect();
        let mut released = false;
        let mut protected = None;
        let mut repoll = 0;
        let yield_to = |cutoff| {
            if cutoff != 0
                && let Some((_, _, batch, contender)) = driver
                && let Some(wait) = contender.wait.upgrade()
            {
                batch.yield_to(cutoff);
                wait.invalidate();
            }
        };
        for weak in candidates {
            let mut refund = None;
            let mut retired = Vec::new();
            let Some(batch) = weak.upgrade() else {
                continue;
            };
            let mut wave = batch.wave.lock();
            let super::ReadBatchWave {
                consumer: Consumer::Replay(owner),
                output: ReadBatchOutcome::Slots(slots),
                ..
            } = &mut *wave
            else {
                continue;
            };
            if let Some((io, session, _, contender)) = driver
                && owner.partial(slots).is_some()
                && let Some(retry) = &mut owner.retry
            {
                if batch.remaining.load(Ordering::Acquire) != 0 {
                    if protected.is_none()
                        && std::ptr::eq(batch.scheduler.as_ptr(), io)
                        && session.is_none_or(|s| s == retry.session)
                        && owner.waits.iter().any(PullDependency::protect_progress)
                    {
                        protected = Some(BatchSink(weak));
                        continue;
                    }
                } else if !owner.waits.is_empty()
                    && let Some(next) = retry.yield_until(self.unclaimed(), contender)
                {
                    repoll = repoll.max(next);
                    continue;
                }
            }
            for slot in slots {
                if let ReadBatchSlot::Filled(req, _) = slot
                    && req.placement().is_host()
                {
                    if refund.is_none() {
                        refund = self.input_progress_guard();
                    }
                    let req = *req;
                    retired.push(std::mem::replace(slot, ReadBatchSlot::Reclaimed(req)));
                }
            }
            drop(wave);
            if retired.is_empty() {
                continue;
            }
            // Losing one slot commits this wave to replay. Release its
            // other aliases too, then price the actual transfer before
            // disturbing another wave. A shared alias may refund nothing.
            released = true;
            yield_to(std::mem::take(&mut repoll));
            drop(retired);
            drop(refund);
            if funded() {
                break;
            }
        }
        yield_to(repoll);
        (released, protected)
    }
}

pub(crate) enum BatchClaimResult {
    Ready(Vec<PlacedBuffer>, Option<ReadAheadLease>),
    Restaged {
        batch: ReadBatch,
        retained: usize,
        bytes: u64,
    },
}

impl BatchState {
    pub(super) fn sponsor(&self, wait: &Arc<InputWait>) -> bool {
        self.register(wait, None)
    }

    fn register(&self, wait: &Arc<InputWait>, group: Option<&Arc<ParkedPulls>>) -> bool {
        let mut wave = self.wave.lock();
        let Consumer::Replay(owner) = &mut wave.consumer else {
            return false;
        };
        if self.remaining.load(Ordering::Acquire) == 0 || !wait.pending() {
            return false;
        }
        owner.waits.retain(|p| p.retain_active());
        owner
            .waits
            .push(PullDependency::new(wait, group, owner.yielded));
        true
    }
}

impl ReadBatch {
    pub(crate) fn sponsor_payload(
        &self,
        wait: &Arc<InputWait>,
        group: Option<&Arc<ParkedPulls>>,
    ) -> bool {
        self.0.register(wait, group)
    }

    pub(crate) fn sponsor(&self, wait: &Arc<InputWait>) -> bool {
        self.0.sponsor(wait)
    }

    pub(crate) fn track(&self) {
        self.bind(None);
    }

    fn bind(&self, retry: Option<BatchRetry>) {
        let mut wave = self.0.wave.lock();
        let Consumer::Direct(Some(budget)) =
            std::mem::replace(&mut wave.consumer, Consumer::Direct(None))
        else {
            unreachable!("only a new metered batch may register for replay")
        };
        let key = {
            let mut waves = budget.unclaimed().waves.lock();
            let key = waves.last_key_value().map_or(0, |(&k, _)| k + 1);
            waves.insert(key, Arc::downgrade(&self.0));
            key
        };
        let registration = UnclaimedBatchRegistration { budget, key };
        wave.consumer = Consumer::Replay(BatchReplay {
            waits: SmallVec::new(),
            registration,
            retry,
            yielded: 0,
        });
    }

    /// A failed transfer always wins. If one host slot was lost, a
    /// surviving sibling may pin the same oversized allocation. Return all
    /// host aliases and reissue the exact set together. Device inputs stay.
    pub(crate) fn claim(self, session: &mut IoSession) -> VortexResult<BatchClaimResult> {
        self.claim_into(session.id(), &mut session.submits)
    }

    pub(super) fn claim_into(
        &self,
        id: SessionId,
        submits: &mut StagedReads,
    ) -> VortexResult<BatchClaimResult> {
        debug_assert!(self.is_ready());
        let mut wave = self.0.wave.lock();
        let mut slots = wave.take_slots().map_err(|e| vortex_err!("{e}"))?;
        let hints = wave.hints.take();
        let consumer = std::mem::replace(&mut wave.consumer, Consumer::Direct(None));
        drop(wave);
        if !slots
            .iter()
            .any(|s| matches!(s, ReadBatchSlot::Reclaimed(_)))
        {
            let delivered = slots
                .into_iter()
                .map(|slot| {
                    let ReadBatchSlot::Filled(req, buf) = slot else {
                        unreachable!("claim requires completed fetch slots")
                    };
                    ((req.target, req.placement()), buf)
                })
                .collect();
            return Ok(BatchClaimResult::Ready(delivered, hints));
        }
        let Consumer::Replay(binding) = consumer else {
            return Err(vortex_err!("reclaimed public batch"));
        };
        let retry = BatchRetry::next(binding.retry, id)?;
        let mut bytes = 0u64;
        let mut retained = 0usize;
        for slot in &mut slots {
            let req = match slot {
                ReadBatchSlot::Filled(req, _) if !req.placement().is_host() => {
                    // Replay estimates are request weights. Never re-enter a device
                    // implementation just to size an already completed slot.
                    retained = retained.saturating_add(req.target.read.len());
                    continue;
                }
                ReadBatchSlot::Filled(req, _) | ReadBatchSlot::Reclaimed(req) => *req,
                _ => unreachable!("claim requires completed fetch slots"),
            };
            bytes = bytes.saturating_add(req.target.read.len() as u64);
            *slot = ReadBatchSlot::AwaitBuffer(req);
        }
        let batch = Self::stage_ordered(
            &self.0.scheduler,
            Some(&binding.registration.budget),
            submits,
            slots.into_iter(),
        )
        .with_hints(hints);
        batch.bind(Some(retry));
        Ok(BatchClaimResult::Restaged {
            batch,
            retained,
            bytes,
        })
    }
}

/// How much backing can leave the scheduler with this consumer?
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::io) enum Extent {
    /// No hard ceiling or no exported payload.
    Flexible,
    /// Only slots in the same batch can cover a shared allocation.
    Covered,
    /// A damaged wave needs independent backing for each reissued key.
    Retry,
}

impl BatchSink {
    pub(in crate::io) fn extent(&self, slot: super::BatchSlotId) -> Extent {
        let Some(batch) = self.0.upgrade() else {
            return Extent::Flexible;
        };
        let wave = batch.wave.lock();
        match &wave.consumer {
            Consumer::Replay(b) if b.retry.is_some() => Extent::Retry,
            _ if matches!(&wave.output, ReadBatchOutcome::Slots(slots) if matches!(slots[slot.0],ReadBatchSlot::AwaitBuffer(_))) => {
                Extent::Covered
            }
            _ => Extent::Flexible,
        }
    }
}
