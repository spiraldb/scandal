//! A read batch owns its outstanding dependencies across worker handoffs.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use vortex_array::buffer::BufferHandle;
use vortex_error::{SharedVortexResult, VortexError, VortexResult, vortex_err};

use crate::budget::SegmentBudget;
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

pub(crate) mod unclaimed;
use unclaimed::Binding;
pub(super) use unclaimed::RequiredBy;

impl BatchSink {
    pub(super) fn is_live(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|batch| matches!(batch.wave.lock().output, Outcome::Slots(_)))
    }

    pub(super) fn required_by(&self) -> Option<RequiredBy> {
        let batch = self.0.upgrade()?;
        let wave = batch.wave.lock();
        let Outcome::Slots(slots) = &wave.output else {
            return None;
        };
        match &wave.consumer {
            Consumer::Replay(worker) => worker.required_by(slots),
            Consumer::Direct(_) => Some(RequiredBy::Direct),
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
    Fetch(IoRequest),
    Notify(IoRequest),
    Filled(IoRequest, BufferHandle),
    Notified,
    // Only the worker can claim this slot. It no longer owns a subscription.
    Reclaimed(IoRequest),
}

impl Slot {
    fn pending(&self) -> Option<(ReadTarget, MemoryPlacement)> {
        match self {
            Self::Fetch(req) | Self::Notify(req) => Some((req.target, req.placement())),
            _ => None,
        }
    }
}

enum Outcome {
    Slots(Vec<Slot>),
    Failed(Arc<VortexError>),
    Taken,
}

enum Consumer {
    Direct(Option<SegmentBudget>),
    Replay(Binding),
}

impl Consumer {
    fn budget(&self) -> Option<&SegmentBudget> {
        match self {
            Self::Direct(budget) => budget.as_ref(),
            Self::Replay(binding) => Some(binding.budget()),
        }
    }
}

struct Wave {
    // Public requests are immediately required. A worker can publish its
    // next wave early, before it is dependent on any of those reads.
    consumer: Consumer,
    output: Outcome,
    hints: Option<ReadAhead>,
}

impl Wave {
    /// Transfer the right to reclaim a filled input from the visible wave
    /// to its settlement before a sibling withdrawal can block or reenter.
    fn close(&mut self, output: Outcome, settlement: &mut Settlement) -> Self {
        if let Some(budget) = self.consumer.budget()
            && let Outcome::Slots(slots) = &self.output
            && slots
                .iter()
                .any(|slot| matches!(slot, Slot::Filled(req, _) if req.placement().is_host()))
        {
            settlement.protect(budget);
        }
        std::mem::replace(
            self,
            Self {
                output,
                hints: None,
                consumer: Consumer::Direct(None),
            },
        )
    }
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
                    let retired = wave.close(Outcome::Failed(Arc::clone(err)), settlement);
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
                Slot::Fetch(req) => Slot::Filled(*req, buffer.clone()),
                Slot::Notify(_) => Slot::Notified,
                _ => continue,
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
                if let Slot::Filled(_, buffer) = slot {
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
        let mut settlement = Settlement::default();
        let retired = wave.close(Outcome::Taken, &mut settlement);
        let pending = self.0.remaining.swap(0, Ordering::AcqRel) != 0;
        drop(wave);
        // A successful result can still own hints. Retire them before
        // releasing filled slots whose backing owners can run the driver.
        if pending
            || retired.consumer.budget().is_some()
            || retired.hints.is_some()
            || matches!(&retired.output,Outcome::Slots(s) if s.len()>1)
        {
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
mod format;
pub use builder::ReadBatchBuilder;
pub use format::FormatBatch;
pub(crate) use format::TaskInputs;

/// Non-blocking poll result of [`ReadBatch::poll`].
#[derive(Debug)]
pub enum ReadBatchStep<T = Vec<BufferHandle>> {
    /// All slots completed (or first error short-circuited); returns the contiguous buffer vector.
    Ready(SharedVortexResult<T>),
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
        Self::subscribe_at(session, target, placement, Priority::Prefetch)
    }

    pub(in crate::io) fn subscribe_at(
        session: &mut IoSession,
        target: ReadTarget,
        placement: MemoryPlacement,
        priority: Priority,
    ) -> Self {
        Self::stage_slots(
            session,
            priority,
            std::iter::once((target, placement, true)),
            Slot::Notify,
        )
    }

    fn stage_slots(
        session: &mut IoSession,
        priority: Priority,
        fetches: impl ExactSizeIterator<Item = (ReadTarget, MemoryPlacement, bool)>,
        slot: fn(IoRequest) -> Slot,
    ) -> Self {
        let slots = fetches.map(|(target, placement, retain)| {
            slot(
                IoRequest::new(target, IoIntent::Fetch(priority))
                    .with_placement(placement)
                    .with_scope_retain(retain),
            )
        });
        Self::stage_ordered(
            &session.scheduler,
            session.budget.as_ref(),
            &mut session.submits,
            slots,
        )
    }

    // A replay retains delivered device slots in place. Only dependencies
    // without results get new sinks and count toward readiness.
    fn stage_ordered(
        scheduler: &Weak<IoScheduler>,
        budget: Option<&SegmentBudget>,
        submits: &mut Vec<(IoRequest, Destination)>,
        slots: impl ExactSizeIterator<Item = Slot>,
    ) -> Self {
        submits.reserve(slots.len());
        let owner = Arc::new_cyclic(|sink| {
            let start = submits.len();
            let slots = slots
                .enumerate()
                .map(|(idx, slot)| {
                    if let Slot::Fetch(req) | Slot::Notify(req) = &slot {
                        submits.push((
                            *req,
                            Destination::Batch(BatchSink(sink.clone()), BatchSlotId(idx)),
                        ));
                    }
                    slot
                })
                .collect();
            BatchState {
                scheduler: scheduler.clone(),
                remaining: AtomicUsize::new(submits.len() - start),
                wave: Mutex::new(Wave {
                    output: Outcome::Slots(slots),
                    hints: None,
                    consumer: Consumer::Direct(budget.cloned()),
                }),
                queue: WaitQueue::new(),
            }
        });
        Self(owner)
    }

    /// Install sibling interest while the session still has exclusive
    /// access to its staging buffer.
    pub(crate) fn with_hints(self, hints: Option<ReadAhead>) -> Self {
        self.0.wave.lock().hints = hints;
        self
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
    fn take_slots(&mut self) -> SharedVortexResult<Vec<Slot>> {
        if let Outcome::Failed(error) = &self.output {
            return Err(Arc::clone(error));
        }
        let Outcome::Slots(slots) = std::mem::replace(&mut self.output, Outcome::Taken) else {
            return Err(Arc::new(vortex_err!("read batch already consumed")));
        };
        Ok(slots)
    }

    fn take(&mut self) -> SharedVortexResult<impl Iterator<Item = PlacedBuffer> + use<>> {
        Ok(self
            .take_slots()?
            .into_iter()
            .filter_map(|slot| match slot {
                Slot::Filled(req, buf) => Some(((req.target, req.placement()), buf)),
                Slot::Notified => None,
                _ => unreachable!("batch published with unfilled slots"),
            }))
    }
}
