//! A worker can pay for lookahead while no host is pulling. Until claim,
//! the successful payloads can be shed under hard pressure. The batch
//! still owns its exact keys, unfinished subscriptions and terminal errors.
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_error::{VortexResult, vortex_err};

use super::{BatchSink, BatchState, Outcome, PlacedBuffer, ReadBatch, Slot};
use crate::budget::segment_budget::InputWait;
use crate::budget::{SegmentBudget, SegmentPermit};
use crate::io::scheduler::ReadAhead;
use crate::io::{IoIntent, IoSession, ReadDependencies};

/// A metered worker can stage reads between pulls. Its pending waves
/// all depend on the same host wait. A new wait has a new identity, even
/// when it is for the same bytes on the same worker.
#[derive(Default)]
pub(crate) struct InputPull(Mutex<Option<Parked>>);

struct Parked {
    wait: Arc<InputWait>,
    // Only the recovery keys that have not been admitted spend this
    // balance. Ending the pull releases any unspent credit.
    reserve: Option<(Weak<BatchState>, SegmentPermit)>,
}

impl InputPull {
    pub(crate) fn park(&self, wait: Arc<InputWait>) {
        let mut current = self.0.lock();
        debug_assert!(current.is_none());
        *current = Some(Parked {
            wait,
            reserve: None,
        });
    }

    pub(crate) fn pause(&self) {
        let old = self.0.lock().take();
        drop(old);
    }
}

/// A host refusal belongs only to the pull which encountered it.
/// Holding this witness cannot prolong the wait or keep a consumer alive.
#[derive(Clone)]
pub(in crate::io) enum RequiredBy {
    Direct,
    Pull(Weak<InputWait>),
}

impl RequiredBy {
    pub(in crate::io) fn same_pull(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Direct, Self::Direct) => true,
            (Self::Pull(a), Self::Pull(b)) => a.ptr_eq(b),
            _ => false,
        }
    }
}

/// Each index belongs to the pool whose grants these waves can return.
/// It never owns the wave, its buffers or a worker.
#[derive(Default)]
pub(crate) struct Unclaimed(Mutex<FxHashMap<usize, Weak<BatchState>>>);

struct Registration {
    index: Arc<Unclaimed>,
    key: usize,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.index.0.lock().remove(&self.key);
    }
}

pub(super) struct Binding {
    pull: Arc<InputPull>,
    registration: Registration,
    retry: bool,
}

impl Drop for Binding {
    fn drop(&mut self) {
        let unused = {
            let mut active = self.pull.0.lock();
            active.as_mut().and_then(|p| {
                p.reserve
                    .take_if(|(owner, _)| owner.as_ptr().addr() == self.registration.key)
            })
        };
        drop(unused);
    }
}

impl Binding {
    pub(super) fn required_by(&self) -> Option<RequiredBy> {
        self.pull
            .0
            .lock()
            .as_ref()
            .map(|wait| RequiredBy::Pull(Arc::downgrade(&wait.wait)))
    }
}

impl Unclaimed {
    /// Take a finite snapshot. Refund callbacks may immediately drive another
    /// scan, retire a batch, or claim input on another worker.
    pub(crate) fn reclaim(&self, budget: &SegmentBudget) -> bool {
        // While disposing of the snapshot an early refund can wake a
        // driver synchronously. The other refunds must remain visible.
        let _refunding = budget.consumer_turn();
        let candidates: Vec<_> = self.0.lock().values().cloned().collect();
        let mut retired = Vec::new();
        for weak in candidates {
            let Some(batch) = weak.upgrade() else {
                continue;
            };
            let mut wave = batch.wave.lock();
            let Some(owner) = &wave.worker else { continue };
            if owner.retry && owner.required_by().is_some() {
                continue;
            }
            let Outcome::Slots(slots) = &mut wave.output else {
                continue;
            };
            for slot in slots {
                if let Slot::Filled(req, _) = slot
                    && req.placement().is_host()
                {
                    let req = *req;
                    let previous = std::mem::replace(slot, Slot::Reclaimed(req));
                    retired.push(previous);
                }
            }
        }
        !retired.is_empty()
    }
}

pub(crate) enum Claim {
    Ready(Vec<PlacedBuffer>, Option<ReadAhead>),
    Restaged {
        batch: ReadBatch,
        devices: Vec<PlacedBuffer>,
        bytes: u64,
    },
}

impl ReadBatch {
    // Only an idle continuation needs a new worker to make it required.
    pub(crate) fn can_adopt(&self) -> bool {
        let wave = self.0.wave.lock();
        wave.worker
            .as_ref()
            .is_some_and(|owner| owner.required_by().is_none())
    }

    pub(crate) fn bind_pull(&self, pull: &Arc<InputPull>, index: &Arc<Unclaimed>) {
        self.bind(pull, index, false);
    }

    fn bind(&self, pull: &Arc<InputPull>, index: &Arc<Unclaimed>, retry: bool) {
        let key = Arc::as_ptr(&self.0).addr();
        index.0.lock().insert(key, Arc::downgrade(&self.0));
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
        });
    }

    pub(crate) fn handoff(&self, pull: &Arc<InputPull>) {
        if let Some(worker) = &mut self.0.wave.lock().worker {
            worker.pull = Arc::clone(pull);
        }
    }

    /// A failed transfer always wins. If one host slot was lost, a
    /// surviving sibling may pin the same oversized allocation. Return all
    /// host aliases and reissue the exact set together. Device inputs stay.
    pub(crate) fn claim(self, session: &mut IoSession) -> VortexResult<Claim> {
        debug_assert!(self.is_ready());
        let mut wave = self.0.wave.lock();
        let slots = wave.take_slots().map_err(|e| vortex_err!("{e}"))?;
        let hints = wave.hints.take();
        let worker = wave.worker.take();
        drop(wave);
        let retry = slots.iter().any(|s| matches!(s, Slot::Reclaimed(_)));
        let mut delivered = Vec::with_capacity(slots.len());
        let mut requests = Vec::new();
        for slot in slots {
            match slot {
                Slot::Filled(req, _) if retry && req.placement().is_host() => requests.push(req),
                Slot::Filled(req, buf) => delivered.push(((req.target, req.placement()), buf)),
                Slot::Reclaimed(req) => requests.push(req),
                _ => unreachable!("worker payloads have only fetch slots"),
            }
        }
        let Some(first) = requests.first() else {
            return Ok(Claim::Ready(delivered, hints));
        };
        let IoIntent::Fetch(priority) = first.intent else {
            unreachable!("payload is required")
        };
        let binding = worker.ok_or_else(|| vortex_err!("reclaimed public batch"))?;
        let bytes = ReadDependencies::bytes(&requests);
        let batch = Self::stage(
            session,
            priority,
            requests
                .iter()
                .map(|r| (r.target, r.placement(), r.scope_retain())),
        )
        .with_hints(hints);
        batch.bind(&binding.pull, &binding.registration.index, true);
        Ok(Claim::Restaged {
            batch,
            devices: delivered,
            bytes,
        })
    }
}

impl BatchSink {
    pub(in crate::io) fn recovery(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|batch| batch.wave.lock().worker.as_ref().is_some_and(|b| b.retry))
    }

    /// Reserve the unfinished set as one transaction. Physical admission
    /// splits the balance only after the seed is revalidated. A concurrent
    /// pull or callback can withdraw the attempt before installation.
    pub(in crate::io) fn fund_recovery(
        &self,
        witness: &RequiredBy,
        acquire: impl FnOnce(usize) -> VortexResult<Option<SegmentPermit>>,
    ) -> VortexResult<bool> {
        let Some(batch) = self.0.upgrade() else {
            return Ok(false);
        };
        let (pull, needed) = {
            let wave = batch.wave.lock();
            let Some(owner) = &wave.worker else {
                return Ok(false);
            };
            if !owner
                .required_by()
                .is_some_and(|now| witness.same_pull(&now))
            {
                return Ok(false);
            }
            if let Some((key, _)) = owner
                .pull
                .0
                .lock()
                .as_ref()
                .and_then(|p| p.reserve.as_ref())
            {
                return Ok(key.ptr_eq(&self.0));
            }
            let Outcome::Slots(slots) = &wave.output else {
                return Ok(false);
            };
            let needed = slots
                .iter()
                .filter_map(Slot::pending)
                .try_fold(0usize, |n, (target, _)| n.checked_add(target.read.len()))
                .ok_or_else(|| vortex_err!("recovery input size overflow"))?;
            (Arc::clone(&owner.pull), needed)
        };
        let Some(permit) = acquire(needed)? else {
            return Ok(false);
        };
        let wave = batch.wave.lock();
        if !matches!(wave.output, Outcome::Slots(_))
            || !wave
                .worker
                .as_ref()
                .is_some_and(|binding| Arc::ptr_eq(&binding.pull, &pull))
            || batch.remaining.load(Ordering::Acquire) == 0
        {
            return Ok(false);
        }
        let mut current = pull.0.lock();
        let Some(parked) = current.as_mut() else {
            return Ok(false);
        };
        if !witness.same_pull(&RequiredBy::Pull(Arc::downgrade(&parked.wait))) {
            return Ok(false);
        }
        if let Some((key, _)) = &parked.reserve {
            return Ok(key.ptr_eq(&self.0));
        }
        parked.reserve = Some((self.0.clone(), permit));
        Ok(true)
    }

    /// Called only after physical admission under the demand lock.
    pub(in crate::io) fn spend(&self, witness: &RequiredBy, bytes: usize) -> Option<SegmentPermit> {
        let batch = self.0.upgrade()?;
        let wave = batch.wave.lock();
        let owner = wave.worker.as_ref()?;
        let mut active = owner.pull.0.lock();
        let current = active.as_mut()?;
        if !witness.same_pull(&RequiredBy::Pull(Arc::downgrade(&current.wait))) {
            return None;
        }
        let (key, grant) = current.reserve.as_mut()?;
        (key.ptr_eq(&self.0) && grant.bytes() >= bytes).then(|| grant.split(bytes))
    }
}
