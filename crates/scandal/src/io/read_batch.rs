//! A read batch owns its outstanding dependencies across worker handoffs.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use vortex_array::buffer::BufferHandle;
use vortex_error::{SharedVortexResult, VortexError, VortexResult, vortex_err};

use crate::budget::segment_budget::InputWait;
use crate::sync::{WaitQueue, Waiter};

use super::scheduler::{IoScheduler, ReadAhead, Settlement};
use super::session::{Destination, IoSession};
use super::types::{IoIntent, IoRequest, MemoryPlacement, Priority, ReadTarget};

/// Slot index within a [`ReadBatch`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct BatchSlotId(pub usize);

/// One consumer owns the whole wave, including optional hints. Move
/// this handle to transfer demand. Dropping it withdraws unfinished slots.
#[must_use = "dropping the batch withdraws its outstanding reads"]
pub struct ReadBatch(Arc<BatchState>);

/// Producers have no authority to extend a read's lifetime.
#[derive(Clone, Debug)]
pub(crate) struct BatchSink(Weak<BatchState>);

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
pub(super) enum RequiredBy {
    Direct,
    Pull(Weak<InputWait>),
}

impl RequiredBy {
    pub(super) fn same_pull(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Direct, Self::Direct) => true,
            (Self::Pull(a), Self::Pull(b)) => a.ptr_eq(b),
            _ => false,
        }
    }
}

impl BatchSink {
    pub(super) fn is_live(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|batch| matches!(batch.wave.lock().output, Outcome::Slots(_)))
    }

    pub(super) fn required_by(&self) -> Option<RequiredBy> {
        let batch = self.0.upgrade()?;
        let wave = batch.wave.lock();
        if !matches!(wave.output, Outcome::Slots(_)) {
            return None;
        }
        match &wave.worker {
            Some(worker) => worker
                .0
                .lock()
                .as_ref()
                .map(|wait| RequiredBy::Pull(Arc::downgrade(wait))),
            None => Some(RequiredBy::Direct),
        }
    }

    pub(super) fn ptr_addr(&self) -> usize {
        self.0.as_ptr().addr()
    }

    /// Separate final settlement from wakeup. A resource refund can itself
    /// run a synchronous callback, so close all siblings before either wake.
    pub(super) fn settle(
        &self,
        items: &[(BatchSlotId, SharedVortexResult<BufferHandle>)],
        settlement: &mut Settlement,
    ) {
        if let Some(batch) = self.0.upgrade()
            && batch.deliver(items, settlement)
        {
            settlement.wakes.push(batch.queue.clone());
        }
    }
}

/// Keep the original placed key through delivery. Only a pending key
/// authorizes withdrawal. A wake-only slot never retains a second handle.
pub(crate) type PlacedBuffer = ((ReadTarget, MemoryPlacement), BufferHandle);

enum Slot {
    Fetch(ReadTarget, MemoryPlacement),
    Notify(ReadTarget, MemoryPlacement),
    Filled(Option<PlacedBuffer>),
}

impl Slot {
    fn pending(&self) -> Option<(ReadTarget, MemoryPlacement)> {
        match self {
            Self::Fetch(target, placement) | Self::Notify(target, placement) => {
                Some((*target, *placement))
            }
            Self::Filled(_) => None,
        }
    }
}

enum Outcome {
    Slots(Vec<Slot>),
    Failed(Arc<VortexError>),
    Taken,
}

struct Wave {
    // Public requests are immediately required. A worker can publish its
    // next wave early, before it is dependent on any of those reads.
    worker: Option<Arc<InputPull>>,
    output: Outcome,
    hints: Option<ReadAhead>,
}

struct BatchState {
    scheduler: Weak<IoScheduler>,
    remaining: AtomicUsize,
    wave: Mutex<Wave>,
    queue: WaitQueue,
}

impl BatchState {
    // Serialize the first terminal transition with slot delivery. Never
    // invoke a wake, withdraw a dependency or drop an owner under this lock.
    fn deliver(
        &self,
        items: &[(BatchSlotId, SharedVortexResult<BufferHandle>)],
        settlement: &mut Settlement,
    ) -> bool {
        let mut wave = self.wave.lock();
        let Outcome::Slots(slots) = &mut wave.output else {
            return false;
        };
        let mut remaining = self.remaining.load(Ordering::Relaxed);
        if remaining == 0 {
            return false;
        }
        for (id, result) in items {
            let slot = &mut slots[id.0];
            let buffer = match result {
                Err(err) => {
                    let retired = std::mem::replace(
                        &mut *wave,
                        Wave {
                            output: Outcome::Failed(Arc::clone(err)),
                            hints: None,
                            worker: None,
                        },
                    );
                    // Failed closes further publication under the wave lock.
                    // Independent pollers can see the error only after this
                    // wave's subscriptions have left the demand tables.
                    drop(wave);
                    self.retire(retired, settlement);
                    self.remaining.store(0, Ordering::Release);
                    return true;
                }
                Ok(buffer) => buffer,
            };
            *slot = match slot {
                Slot::Fetch(target, placement) => {
                    Slot::Filled(Some(((*target, *placement), buffer.clone())))
                }
                Slot::Notify(..) => Slot::Filled(None),
                Slot::Filled(_) => continue,
            };
            remaining -= 1;
        }
        self.remaining.store(remaining, Ordering::Release);
        drop(wave);
        remaining == 0
    }

    fn retire(&self, wave: Wave, settlement: &mut Settlement) {
        if let Some(hints) = wave.hints {
            hints.retire(settlement);
        }
        if let Outcome::Slots(slots) = wave.output {
            if let Some(scheduler) = self.scheduler.upgrade() {
                scheduler.withdraw_batch(
                    std::ptr::from_ref(self).addr(),
                    settlement,
                    slots.iter().filter_map(Slot::pending),
                );
            }
            for slot in slots {
                if let Slot::Filled(Some((_, buffer))) = slot {
                    settlement.defer(buffer);
                }
            }
        }
    }
}

impl Drop for ReadBatch {
    fn drop(&mut self) {
        // A producer can still be delivering a sibling. Close publication
        // before walking the stripes so that a delayed flush cannot revive it.
        let mut wave = self.0.wave.lock();
        // The producer that installed Failed owns retirement and its wake,
        // even when the consumer disappears during withdrawal.
        if matches!(wave.output, Outcome::Failed(_)) {
            return;
        }
        let retired = std::mem::replace(
            &mut *wave,
            Wave {
                output: Outcome::Taken,
                hints: None,
                worker: None,
            },
        );
        let pending = self.0.remaining.swap(0, Ordering::AcqRel) != 0;
        drop(wave);
        // A successful result can still own hints. Retire them before
        // releasing filled slots whose backing owners can run the driver.
        if pending || retired.hints.is_some() {
            let mut settlement = Settlement::default();
            self.0.retire(retired, &mut settlement);
            if pending {
                settlement.wakes.push(self.0.queue.clone());
            }
            settlement.finish(self.0.scheduler.upgrade().as_deref());
        }
    }
}

impl fmt::Debug for ReadBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadBatch")
            .field("remaining", &self.remaining())
            .field("is_ready", &self.is_ready())
            .finish()
    }
}

mod builder;
pub use builder::ReadBatchBuilder;

/// Non-blocking poll result of [`ReadBatch::poll`].
#[derive(Debug)]
pub enum ReadBatchStep {
    /// All slots completed (or first error short-circuited); returns the contiguous buffer vector.
    Ready(SharedVortexResult<Vec<BufferHandle>>),
    /// Still waiting for in-flight reads; wake once `remaining == 0` via epoch-checked [`Waiter`].
    Blocked(Waiter),
}

impl ReadBatch {
    /// Freeze a known set of dependencies directly into the session.
    /// Slot order is identical to the input order.
    pub(crate) fn stage(
        session: &mut IoSession,
        priority: Priority,
        fetches: impl ExactSizeIterator<Item = (ReadTarget, MemoryPlacement, bool)>,
    ) -> Self {
        Self::stage_slots(session, priority, fetches, Slot::Fetch)
    }

    /// A racing cache fill needs a wakeup without pinning the delivered
    /// buffer beyond its independent cache lifetime.
    pub(crate) fn subscribe(
        session: &mut IoSession,
        target: ReadTarget,
        placement: MemoryPlacement,
    ) -> Self {
        Self::stage_slots(
            session,
            Priority::Prefetch,
            std::iter::once((target, placement, true)),
            Slot::Notify,
        )
    }

    fn stage_slots(
        session: &mut IoSession,
        priority: Priority,
        fetches: impl ExactSizeIterator<Item = (ReadTarget, MemoryPlacement, bool)>,
        slot: fn(ReadTarget, MemoryPlacement) -> Slot,
    ) -> Self {
        session.submits.reserve(fetches.len());
        // Staging has exclusive access to the session. Its producers
        // cannot publish until this batch is fully initialized.
        let owner = Arc::new_cyclic(|sink| {
            let slots: Vec<_> = fetches
                .enumerate()
                .map(|(idx, (target, placement, retain))| {
                    let req = IoRequest::new(target, IoIntent::Fetch(priority))
                        .with_placement(placement)
                        .with_scope_retain(retain);
                    let id = BatchSlotId(idx);
                    session
                        .submits
                        .push((req, Destination::Batch(BatchSink(sink.clone()), id)));
                    slot(target, placement)
                })
                .collect();
            BatchState {
                scheduler: session.scheduler.clone(),
                remaining: AtomicUsize::new(slots.len()),
                wave: Mutex::new(Wave {
                    output: Outcome::Slots(slots),
                    hints: None,
                    worker: None,
                }),
                queue: WaitQueue::new(),
            }
        });
        Self(owner)
    }

    /// Rebind on handoff. A ready steal needs no rebinding since the
    /// scheduler has already settled every read.
    pub(crate) fn bind_pull(&self, pull: &Arc<InputPull>) {
        self.0.wave.lock().worker = Some(Arc::clone(pull));
    }

    /// Install sibling interest while the session still has exclusive
    /// access to its staging buffer.
    pub(crate) fn with_hints(self, hints: Option<ReadAhead>) -> Self {
        self.0.wave.lock().hints = hints;
        self
    }

    /// The continuation takes its submitted keys, buffers and surviving
    /// hints together. No second request vector survives the handoff.
    pub(crate) fn into_ready(self) -> VortexResult<(Vec<PlacedBuffer>, Option<ReadAhead>)> {
        let entries = self.take_entries()?;
        let hints = self.0.wave.lock().hints.take();
        Ok((entries, hints))
    }

    pub(crate) fn take_entries(&self) -> VortexResult<Vec<PlacedBuffer>> {
        if !self.is_ready() {
            return Err(vortex_err!("claimed an incomplete I/O batch"));
        }
        Ok(self
            .0
            .wave
            .lock()
            .take()
            .map_err(|e| vortex_err!("{e}"))?
            .collect())
    }

    /// Total number of `Fetch` slots remaining before completion.
    #[inline]
    #[must_use]
    pub fn remaining(&self) -> usize {
        self.0.remaining.load(Ordering::Acquire)
    }

    /// Returns `true` if all slots have arrived or an error occurred.
    #[inline]
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.remaining() == 0
    }

    /// Returns a [`Waiter`] if this batch is still pending, or `None` if it is already ready
    /// without draining completed buffers (unlike [`Self::poll`]).
    #[must_use]
    pub fn waiter(&self) -> Option<Waiter> {
        let waiter = self.0.queue.waiter();
        if self.is_ready() { None } else { Some(waiter) }
    }

    /// Await all fetches in slot order. The waiter returned by poll observes
    /// completions racing the transition to sleep.
    pub async fn wait(self) -> VortexResult<Vec<BufferHandle>> {
        loop {
            match self.poll() {
                ReadBatchStep::Ready(result) => return result.map_err(|e| vortex_err!("{e}")),
                ReadBatchStep::Blocked(waiter) => waiter.wait().await,
            }
        }
    }

    /// Take the result once. Sampling the queue before checking readiness
    /// covers a completion between this check and waiter registration.
    pub fn poll(&self) -> ReadBatchStep {
        if let Some(waiter) = self.waiter() {
            return ReadBatchStep::Blocked(waiter);
        }
        ReadBatchStep::Ready(
            self.0
                .wave
                .lock()
                .take()
                .map(|entries| entries.map(|(_, buffer)| buffer).collect()),
        )
    }
}

impl Wave {
    fn take(&mut self) -> SharedVortexResult<impl Iterator<Item = PlacedBuffer> + use<>> {
        if let Outcome::Failed(error) = &self.output {
            return Err(Arc::clone(error));
        }
        let Outcome::Slots(slots) = std::mem::replace(&mut self.output, Outcome::Taken) else {
            return Err(Arc::new(vortex_err!("read batch already consumed")));
        };
        Ok(slots.into_iter().filter_map(|slot| match slot {
            Slot::Filled(value) => value,
            _ => unreachable!("batch published with unfilled slots"),
        }))
    }
}
