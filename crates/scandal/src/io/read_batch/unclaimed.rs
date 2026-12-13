//! A worker can pay for lookahead while no host is pulling. Until claim,
//! the successful payloads can be shed under hard pressure. The batch
//! still owns its exact keys, unfinished subscriptions and terminal errors.
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_error::{VortexResult, vortex_err};

use super::{BatchState, Outcome, PlacedBuffer, ReadBatch, Slot};
use crate::budget::segment_budget::InputWait;
use crate::io::IoRequest;
use crate::io::scheduler::ReadAhead;

/// A metered worker can stage reads between pulls. Its pending waves
/// all depend on the same host wait. A new wait has a new identity, even
/// when it is for the same bytes on the same worker.
#[derive(Default)]
pub(crate) struct InputPull(Mutex<Option<Arc<InputWait>>>);

impl InputPull {
    pub(crate) fn park(&self, wait: Arc<InputWait>) {
        let mut current = self.0.lock();
        debug_assert!(current.is_none());
        *current = Some(wait);
    }

    pub(crate) fn pause(&self) {
        let old = self.0.lock().take();
        drop(old);
    }
}

/// A host refusal belongs only to the pull which encountered it.
/// Holding this witness cannot prolong the wait or keep a consumer alive.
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
    _registration: Option<Registration>,
}

impl Binding {
    pub(super) fn required_by(&self) -> Option<RequiredBy> {
        self.pull
            .0
            .lock()
            .as_ref()
            .map(|wait| RequiredBy::Pull(Arc::downgrade(wait)))
    }
}

impl Unclaimed {
    /// Take a finite snapshot. Refund callbacks may immediately drive another
    /// scan, retire a batch, or claim input on another worker.
    pub(crate) fn reclaim(&self) -> bool {
        let candidates: Vec<_> = self.0.lock().values().cloned().collect();
        let mut retired = Vec::new();
        for weak in candidates {
            let Some(batch) = weak.upgrade() else {
                continue;
            };
            let mut wave = batch.wave.lock();
            let Some(owner) = &wave.worker else { continue };
            if owner.required_by().is_some() {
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

pub(crate) struct Payload {
    pub(crate) delivered: Vec<PlacedBuffer>,
    pub(crate) missing: Vec<IoRequest>,
    pub(crate) hints: Option<ReadAhead>,
}

impl ReadBatch {
    /// Bind before publishing the first dependency. Reissued input is
    /// committed and never re-enters the reclamation index.
    pub(crate) fn bind_pull(&self, pull: &Arc<InputPull>, index: Option<&Arc<Unclaimed>>) {
        let registration = index.map(|index| {
            let key = Arc::as_ptr(&self.0).addr();
            index.0.lock().insert(key, Arc::downgrade(&self.0));
            Registration {
                index: Arc::clone(index),
                key,
            }
        });
        let mut wave = self.0.wave.lock();
        debug_assert!(wave.worker.is_none());
        wave.worker = Some(Binding {
            pull: Arc::clone(pull),
            _registration: registration,
        });
    }

    pub(crate) fn handoff(&self, pull: &Arc<InputPull>) {
        if let Some(worker) = &mut self.0.wave.lock().worker {
            worker.pull = Arc::clone(pull);
        }
    }

    /// Consumption races reclamation only here. Readiness is monotone.
    /// A failure wins even if earlier slots have already been reclaimed.
    pub(crate) fn claim(self) -> VortexResult<Payload> {
        debug_assert!(self.is_ready());
        let mut wave = self.0.wave.lock();
        let slots = wave.take_slots().map_err(|e| vortex_err!("{e}"))?;
        let hints = wave.hints.take();
        drop(wave);
        let mut delivered = Vec::with_capacity(slots.len());
        let mut missing = Vec::new();
        for slot in slots {
            match slot {
                Slot::Filled(req, buf) => delivered.push(((req.target, req.placement()), buf)),
                Slot::Reclaimed(req) => missing.push(req),
                _ => unreachable!("worker payloads have only fetch slots"),
            }
        }
        Ok(Payload {
            delivered,
            missing,
            hints,
        })
    }
}
