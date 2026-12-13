//! A worker can pay for lookahead while no host is pulling. Until claim,
//! the successful payloads can be shed under hard pressure. The batch
//! still owns its exact keys, unfinished subscriptions and terminal errors.
use smallvec::SmallVec;
use std::sync::atomic::{AtomicU64, Ordering};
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
pub(crate) struct Unclaimed {
    waves: Mutex<BTreeMap<u64, Weak<BatchState>>>,
    round: AtomicU64,
}

struct Registration {
    index: Arc<Unclaimed>,
    key: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.index.waves.lock().remove(&self.key);
    }
}

pub(super) struct Binding {
    // Only a consumer actually parked on this operation can justify
    // refusing it. No waiter or worker is kept alive by a dependency.
    waits: SmallVec<[Weak<InputWait>; 1]>,
    registration: Registration,
    retry: Option<SessionId>,
    cutoff: Option<u64>,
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

    fn pending(&self) -> impl Iterator<Item = Arc<InputWait>> + '_ {
        self.waits
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|w| w.pending())
    }

    pub(super) fn required_by(&self, slots: &[Slot]) -> Option<RequiredBy> {
        let wait = self.pending().next()?;
        Some(RequiredBy::Pull(Arc::downgrade(&wait), self.partial(slots)))
    }
}

impl Unclaimed {
    pub(crate) fn round(&self) -> u64 {
        self.round.load(Ordering::Acquire)
    }

    /// Preserve the oldest intact partial retry that this driver can
    /// finish. A non-replayable consumer can displace even that wave.
    /// No balance is held for unfinished requests.
    pub(in crate::io) fn reclaim(
        &self,
        budget: &SegmentBudget,
        driver: Option<(&IoScheduler, Option<SessionId>, &Weak<InputWait>)>,
    ) -> (bool, Option<BatchSink>) {
        let candidates: Vec<_> = self.waves.lock().values().cloned().collect();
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
            if let Some((io, session, contender)) = driver
                && owner.partial(slots).is_some()
            {
                if batch.remaining.load(Ordering::Acquire) != 0 {
                    if protected.is_none()
                        && std::ptr::eq(batch.scheduler.as_ptr(), io)
                        && owner
                            .retry
                            .is_some_and(|id| session.is_none_or(|s| s == id))
                        && owner.pending().any(|w| w.protect_progress())
                    {
                        protected = Some(BatchSink(weak));
                        continue;
                    }
                } else if !owner.waits.is_empty()
                    && let Some(wait) = contender.upgrade()
                {
                    // Every contender parked before this first denial
                    // must repoll. A single bit would let a different
                    // stripe evict the winner during the very same drain.
                    let cutoff = *owner.cutoff.get_or_insert_with(|| {
                        self.round.fetch_add(1, Ordering::AcqRel).wrapping_add(1)
                    });
                    if wait.round < cutoff {
                        repoll = Some(wait);
                        continue;
                    }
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
    pub(crate) fn sponsor(&self, wait: &Arc<InputWait>) -> bool {
        let mut wave = self.0.wave.lock();
        let Some(owner) = wave.worker.as_mut() else {
            return false;
        };
        if self.is_ready() || !wait.pending() {
            return false;
        }
        owner
            .waits
            .retain(|w| w.upgrade().is_some_and(|old| old.pending()));
        owner.waits.push(Arc::downgrade(wait));
        true
    }

    pub(crate) fn track(&self, index: &Arc<Unclaimed>) {
        self.bind(index, None);
    }

    fn bind(&self, index: &Arc<Unclaimed>, retry: Option<SessionId>) {
        let key = {
            let mut waves = index.waves.lock();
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
            waits: SmallVec::new(),
            registration,
            retry,
            cutoff: None,
        });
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
        batch.bind(&binding.registration.index, Some(id));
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
