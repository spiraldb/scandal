//! A worker can pay for lookahead while no host is pulling. Until claim,
//! the successful payloads can be shed under hard pressure. The batch
//! still owns its exact keys, unfinished subscriptions and terminal errors.
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use std::collections::BTreeMap;
use vortex_error::{VortexResult, vortex_err};

use super::{BatchSink, BatchState, Outcome, PlacedBuffer, ReadBatch, Slot};
use crate::budget::SegmentBudget;
use crate::budget::segment_budget::InputWait;
use crate::io::scheduler::IoScheduler;
use crate::io::scheduler::ReadAhead;
use crate::io::session::Destination;
use crate::io::session::SessionId;
use crate::io::{IoRequest, IoSession};

/// A metered worker can stage reads between pulls. Its pending waves
/// all depend on the same host wait. A new wait has a new identity, even
/// when it is for the same bytes on the same worker.
#[derive(Default)]
pub(crate) struct InputPull(Mutex<Option<Arc<InputWait>>>);

impl InputPull {
    pub(super) fn pending_waiter(&self) -> Option<crate::sync::Waiter> {
        self.0
            .lock()
            .as_ref()
            .filter(|w| w.pending())
            .map(|w| w.waiter())
    }

    pub(crate) fn park(&self, wait: Arc<InputWait>) {
        let mut current = self.0.lock();
        debug_assert!(current.is_none());
        *current = Some(wait);
    }

    pub(crate) fn pause(&self) {
        let old = self.0.lock().take();
        if let Some(wait) = old {
            wait.release_progress();
        }
    }
}

/// A host refusal belongs only to the pull which encountered it.
/// Holding this witness cannot prolong the wait or keep a consumer alive.
#[derive(Clone)]
pub(in crate::io) enum RequiredBy {
    Direct,
    Pull(Weak<InputWait>, Option<u64>),
}

impl RequiredBy {
    pub(in crate::io) fn same_pull(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Direct, Self::Direct) => true,
            (Self::Pull(a, x), Self::Pull(b, y)) => a.ptr_eq(b) && x == y,
            _ => false,
        }
    }
}

/// Each index belongs to the pool whose grants these waves can return.
/// It never owns the wave, its buffers or a worker.
#[derive(Default)]
pub(crate) struct Unclaimed(Mutex<BTreeMap<u64, Weak<BatchState>>>);

struct Registration {
    index: Arc<Unclaimed>,
    key: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.index.0.lock().remove(&self.key);
    }
}

pub(super) struct Binding {
    pull: Arc<InputPull>,
    registration: Registration,
    retry: Option<SessionId>,
    // A completed retry can yield the driver once. No parked pull can
    // pin a grant indefinitely, even if its host abandons a next() future.
    yielded: bool,
}

impl Binding {
    // Only reissued host inputs use exact, non-coalesced transfers.
    // One lost slot already commits the wave to another restage.
    fn partial(&self, slots: &[Slot]) -> Option<u64> {
        self.retry?;
        (slots
            .iter()
            .any(|s| matches!(s, Slot::Filled(req, _) if req.placement().is_host()))
            && !slots.iter().any(|s| matches!(s, Slot::Reclaimed(_))))
        .then_some(self.registration.key)
    }

    pub(super) fn required_by(&self, slots: &[Slot]) -> Option<RequiredBy> {
        let wait = Arc::downgrade(self.pull.0.lock().as_ref().filter(|wait| wait.pending())?);
        Some(RequiredBy::Pull(wait, self.partial(slots)))
    }
}

impl Unclaimed {
    /// Preserve the oldest intact partial retry that this driver can
    /// finish. A non-replayable consumer can displace even that wave.
    /// No balance is held for unfinished requests.
    pub(in crate::io) fn reclaim(
        &self,
        budget: &SegmentBudget,
        driver: Option<(&IoScheduler, Option<SessionId>, &Weak<InputWait>)>,
    ) -> (bool, Option<BatchSink>) {
        let candidates: Vec<_> = self.0.lock().values().cloned().collect();
        let mut retired = Vec::new();
        let mut protected = None;
        let mut repoll = None;
        for weak in candidates {
            let Some(batch) = weak.upgrade() else {
                continue;
            };
            let mut wave = batch.wave.lock();
            let super::Wave {
                worker: Some(owner),
                output: Outcome::Slots(slots),
                ..
            } = &mut *wave
            else {
                continue;
            };
            if protected.is_none()
                && let Some((io, session, contender)) = driver
                && std::ptr::eq(batch.scheduler.as_ptr(), io)
                && owner
                    .retry
                    .is_some_and(|id| session.is_none_or(|s| s == id))
                && owner.partial(slots).is_some()
            {
                let pull = owner.pull.0.lock();
                if batch.remaining.load(Ordering::Acquire) != 0 {
                    if pull.as_ref().is_some_and(|wait| wait.protect_progress()) {
                        protected = Some(BatchSink(weak));
                        continue;
                    }
                } else if pull.is_some()
                    && !owner.yielded
                    && let Some(wait) = contender.upgrade()
                {
                    // Alternating completion and admission can otherwise
                    // replay two waves forever before either gets polled.
                    owner.yielded = true;
                    repoll = Some(wait);
                    protected = Some(BatchSink(weak));
                    continue;
                }
            }
            for slot in slots {
                if let Slot::Filled(req, _) = slot
                    && req.placement().is_host()
                {
                    let req = *req;
                    retired.push(std::mem::replace(slot, Slot::Reclaimed(req)));
                }
            }
        }
        if let Some(wait) = repoll {
            wait.invalidate();
        }
        let released = !retired.is_empty();
        if released {
            let _refunding = budget.consumer_turn();
            drop(retired);
        }
        (released, protected)
    }
}

pub(crate) enum Claim {
    Ready(Vec<PlacedBuffer>, Option<ReadAhead>),
    Restaged {
        batch: ReadBatch,
        retained: usize,
        bytes: u64,
    },
}

impl ReadBatch {
    // Only an idle continuation needs a new worker to make it required.
    pub(crate) fn can_adopt(&self) -> bool {
        let wave = self.0.wave.lock();
        wave.worker
            .as_ref()
            .is_some_and(|owner| owner.pull.0.lock().as_ref().is_none_or(|w| !w.pending()))
    }

    pub(crate) fn bind_pull(&self, pull: &Arc<InputPull>, index: &Arc<Unclaimed>) {
        self.bind(pull, index, None);
    }

    fn bind(&self, pull: &Arc<InputPull>, index: &Arc<Unclaimed>, retry: Option<SessionId>) {
        let key = {
            let mut waves = index.0.lock();
            let key = waves.last_key_value().map_or(0, |(&k, _)| k + 1);
            waves.insert(key, Arc::downgrade(&self.0));
            key
        };
        let registration = Registration {
            index: Arc::clone(index),
            key,
        };
        let mut wave = self.0.wave.lock();
        debug_assert!(wave.worker.is_none());
        wave.worker = Some(Binding {
            pull: Arc::clone(pull),
            registration,
            retry,
            yielded: false,
        });
    }

    pub(crate) fn handoff(&self, pull: &Arc<InputPull>) {
        let previous = {
            let mut wave = self.0.wave.lock();
            let Some(binding) = &mut wave.worker else {
                return;
            };
            if Arc::ptr_eq(&binding.pull, pull) {
                return;
            }
            let previous = binding.pull.0.lock().clone();
            binding.pull = Arc::clone(pull);
            previous
        };
        if let Some(wait) = previous {
            wait.release_progress();
        }
    }

    /// A failed transfer always wins. If one host slot was lost, a
    /// surviving sibling may pin the same oversized allocation. Return all
    /// host aliases and reissue the exact set together. Device inputs stay.
    pub(crate) fn claim(self, session: &mut IoSession) -> VortexResult<Claim> {
        self.claim_into(session.id(), &mut session.submits)
    }

    pub(super) fn claim_into(
        &self,
        id: SessionId,
        submits: &mut Vec<(IoRequest, Destination)>,
    ) -> VortexResult<Claim> {
        debug_assert!(self.is_ready());
        let mut wave = self.0.wave.lock();
        let mut slots = wave.take_slots().map_err(|e| vortex_err!("{e}"))?;
        let hints = wave.hints.take();
        let binding = wave.worker.take();
        drop(wave);
        if !slots.iter().any(|s| matches!(s, Slot::Reclaimed(_))) {
            let delivered = slots
                .into_iter()
                .map(|slot| {
                    let Slot::Filled(req, buf) = slot else {
                        unreachable!("claim requires completed fetch slots")
                    };
                    ((req.target, req.placement()), buf)
                })
                .collect();
            return Ok(Claim::Ready(delivered, hints));
        }
        let binding = binding.ok_or_else(|| vortex_err!("reclaimed public batch"))?;
        let mut bytes = 0u64;
        let mut retained = 0usize;
        for slot in &mut slots {
            let req = match slot {
                Slot::Filled(req, buf) if !req.placement().is_host() => {
                    retained = retained.saturating_add(buf.len());
                    continue;
                }
                Slot::Filled(req, _) | Slot::Reclaimed(req) => *req,
                _ => unreachable!("claim requires completed fetch slots"),
            };
            bytes = bytes.saturating_add(req.target.read.len() as u64);
            *slot = Slot::Fetch(req);
        }
        let batch =
            Self::stage_ordered(&self.0.scheduler, submits, slots.into_iter()).with_hints(hints);
        batch.bind(&binding.pull, &binding.registration.index, Some(id));
        Ok(Claim::Restaged {
            batch,
            retained,
            bytes,
        })
    }
}

impl BatchSink {
    pub(in crate::io) fn recovery(&self) -> bool {
        self.0.upgrade().is_some_and(|batch| {
            batch
                .wave
                .lock()
                .worker
                .as_ref()
                .is_some_and(|b| b.retry.is_some())
        })
    }
}
