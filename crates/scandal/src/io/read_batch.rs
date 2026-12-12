//! A read batch owns its outstanding dependencies across worker handoffs.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use vortex_array::buffer::BufferHandle;
use vortex_error::{SharedVortexResult, VortexError, VortexResult, vortex_err};

use crate::sync::{WaitQueue, Waiter};

use super::scheduler::{IoScheduler, ReadAhead};
use super::session::{Destination, IoSession};
use super::types::{IoIntent, IoRequest, MemoryPlacement, Priority, ReadTarget};

/// Slot index within a [`ReadBatch`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct BatchSlotId(pub u32);

/// One slot per dependency and a single readiness notification. Clones
/// share demand and a single result. Dropping the last handle withdraws
/// unfinished reads even when the session or scan remains alive.
#[derive(Clone)]
#[must_use = "dropping the batch withdraws its outstanding reads"]
pub struct ReadBatch {
    owner: Arc<BatchOwner>,
    hints: Option<ReadAhead>,
}

/// A producer may publish to the batch but cannot extend demand. Under
/// the stripe lock only inspect liveness. Upgrade after unlocking, since
/// dropping the final consumer can synchronously withdraw other slots.
#[derive(Clone, Debug)]
pub(crate) struct BatchSink(Weak<BatchOwner>);

impl BatchSink {
    // Release demand before touching slots or invoking a synchronous waker.
    fn output(&self) -> Option<Arc<BatchOutput>> {
        self.0.upgrade().map(|owner| Arc::clone(&owner.output))
    }

    pub(super) fn is_live(&self) -> bool {
        self.0.strong_count() != 0
    }

    pub(super) fn ptr_addr(&self) -> usize {
        self.0.as_ptr().addr()
    }

    pub(super) fn complete_slot(
        &self,
        slot: BatchSlotId,
        result: SharedVortexResult<BufferHandle>,
    ) {
        if let Some(output) = self.output() {
            output.complete_slot(slot, result);
        }
    }

    pub(super) fn complete_slots(
        &self,
        items: &mut [(BatchSlotId, SharedVortexResult<BufferHandle>)],
    ) {
        if let Some(output) = self.output() {
            output.complete_slots(items);
        }
    }
}

/// Delivery replaces the dependency in place. Only unresolved targets
/// participate in cancellation, including siblings of a failed read.
enum Slot {
    Manual,
    Fetch(ReadTarget, MemoryPlacement),
    Notify(ReadTarget, MemoryPlacement),
    Filled(Option<BufferHandle>),
}

impl Slot {
    fn pending(&self) -> Option<(ReadTarget, MemoryPlacement)> {
        match self {
            Self::Fetch(target, placement) | Self::Notify(target, placement) => {
                Some((*target, *placement))
            }
            Self::Manual | Self::Filled(_) => None,
        }
    }

    fn deliver(&mut self, buffer: impl FnOnce() -> BufferHandle) -> bool {
        *self = match self {
            Self::Filled(_) => return false,
            Self::Notify(..) => Self::Filled(None),
            Self::Manual | Self::Fetch(..) => Self::Filled(Some(buffer())),
        };
        true
    }
}

struct BatchOwner {
    scheduler: Weak<IoScheduler>,
    output: Arc<BatchOutput>,
}

struct BatchOutput {
    remaining: AtomicUsize,
    failed: AtomicBool,
    slots: Mutex<Vec<Slot>>,
    first_error: Mutex<Option<Arc<VortexError>>>,
    queue: WaitQueue,
}

impl BatchOutput {
    fn new(slots: Vec<Slot>) -> Self {
        Self {
            remaining: AtomicUsize::new(slots.len()),
            failed: AtomicBool::new(false),
            slots: Mutex::new(slots),
            first_error: Mutex::new(None),
            queue: WaitQueue::new(),
        }
    }
}

impl Drop for BatchOwner {
    fn drop(&mut self) {
        // An early error can wake the consumer before sibling reads finish.
        if self.output.remaining.load(Ordering::Acquire) == 0 {
            return;
        }
        let slots = std::mem::take(&mut *self.output.slots.lock());
        if let Some(scheduler) = self.scheduler.upgrade() {
            let owner = std::ptr::from_ref(self).addr();
            scheduler.withdraw_batch(owner, slots.iter().filter_map(Slot::pending));
        }
        // A waiter may outlive the last handle or move to a different worker.
        let _ = self.output.queue.notify_all();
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
            let slots = fetches
                .enumerate()
                .map(|(idx, (target, placement, retain))| {
                    let req = IoRequest::new(
                        session.next_request_id(),
                        target,
                        IoIntent::Fetch(priority),
                    )
                    .with_placement(placement)
                    .with_scope_retain(retain);
                    let id = BatchSlotId(u32::try_from(idx).unwrap_or(u32::MAX));
                    session
                        .submits
                        .push((req, Destination::Batch(BatchSink(sink.clone()), id)));
                    slot(target, placement)
                })
                .collect();
            BatchOwner {
                scheduler: session.scheduler.clone(),
                output: Arc::new(BatchOutput::new(slots)),
            }
        });
        Self { owner, hints: None }
    }

    /// Allocate a collector for a producer outside the scheduler.
    pub fn with_slots(slot_count: usize) -> Self {
        let slots = (0..slot_count).map(|_| Slot::Manual).collect();
        Self {
            owner: Arc::new(BatchOwner {
                scheduler: Weak::new(),
                output: Arc::new(BatchOutput::new(slots)),
            }),
            hints: None,
        }
    }

    /// Total number of `Fetch` slots remaining before completion.
    #[inline]
    #[must_use]
    pub fn remaining(&self) -> usize {
        self.owner.output.remaining.load(Ordering::Acquire)
    }

    /// Returns `true` if all slots have arrived or an error occurred.
    #[inline]
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.remaining() == 0 || self.owner.output.failed.load(Ordering::Acquire)
    }

    /// Returns a [`Waiter`] if this batch is still pending, or `None` if it is already ready
    /// without draining completed buffers (unlike [`Self::poll`]).
    #[must_use]
    pub fn waiter(&self) -> Option<Waiter> {
        let waiter = self.owner.output.queue.waiter();
        if self.is_ready() { None } else { Some(waiter) }
    }

    /// Deliver a group of manual completions.
    pub fn complete_slots(&self, items: &mut [(BatchSlotId, SharedVortexResult<BufferHandle>)]) {
        self.owner.output.complete_slots(items);
    }

    /// Deliver one manual completion.
    pub fn complete_slot(&self, slot: BatchSlotId, result: SharedVortexResult<BufferHandle>) {
        self.owner.output.complete_slot(slot, result);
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

    /// Polls the batch without $O(C)$ scanning: returns `Blocked(Waiter)` while `remaining > 0`,
    /// or takes the completed `Vec<BufferHandle>` in one move once ready.
    pub fn poll(&self) -> ReadBatchStep {
        let waiter = self.owner.output.queue.waiter();

        if self.owner.output.failed.load(Ordering::Acquire)
            && let Some(err) = self.owner.output.first_error.lock().clone()
        {
            return ReadBatchStep::Ready(Err(err));
        }

        if self.owner.output.remaining.load(Ordering::Acquire) == 0 {
            if let Some(err) = self.owner.output.first_error.lock().clone() {
                return ReadBatchStep::Ready(Err(err));
            }
            let mut slots = self.owner.output.slots.lock();
            let mut out = Vec::with_capacity(slots.len());
            for slot in slots.drain(..) {
                debug_assert!(matches!(slot, Slot::Filled(_)));
                if let Slot::Filled(Some(buf)) = slot {
                    out.push(buf);
                }
            }
            return ReadBatchStep::Ready(Ok(out));
        }

        ReadBatchStep::Blocked(waiter)
    }
}

impl BatchOutput {
    // Readiness is a publication barrier. A thief observing it must
    // also see the terminal error without registering a second waiter.
    fn fail(&self, err: Arc<VortexError>) {
        let mut first = self.first_error.lock();
        if first.is_none() {
            *first = Some(err);
            self.failed.store(true, Ordering::Release);
            drop(first);
            let _ = self.queue.notify_all();
        }
    }

    /// Delivers multiple slot completions under a **single** lock acquisition and atomic `fetch_sub(n)`,
    /// cutting 5,000 lock/atomic ops down to 1 when a coalesced physical read spans wide columns!
    fn complete_slots(&self, items: &mut [(BatchSlotId, SharedVortexResult<BufferHandle>)]) {
        if items.is_empty() {
            return;
        }
        let mut newly_filled = 0usize;
        let mut first_err: Option<Arc<VortexError>> = None;
        {
            let mut slots = self.slots.lock();
            for (slot, res) in items.iter_mut() {
                match res {
                    Ok(buf) => {
                        if let Some(slot) = slots.get_mut(slot.0 as usize) {
                            newly_filled += usize::from(slot.deliver(|| buf.clone()));
                        }
                    }
                    Err(e) => {
                        if first_err.is_none() {
                            first_err = Some(Arc::clone(e));
                        }
                    }
                }
            }
        }

        if let Some(err) = first_err {
            self.fail(err);
        }

        if newly_filled > 0 {
            let prev = self.remaining.fetch_sub(newly_filled, Ordering::AcqRel);
            if prev == newly_filled {
                let _ = self.queue.notify_all();
            }
        }
    }
    /// Delivers a single slot completion in $O(1)$, waking any parked [`Waiter`] **only** when
    /// `remaining` transitions `1 -> 0` (or on the first error).
    fn complete_slot(&self, slot: BatchSlotId, result: SharedVortexResult<BufferHandle>) {
        match result {
            Ok(buffer) => {
                {
                    let mut slots = self.slots.lock();
                    if !slots
                        .get_mut(slot.0 as usize)
                        .is_some_and(|slot| slot.deliver(|| buffer))
                    {
                        return;
                    }
                }
                let prev = self.remaining.fetch_sub(1, Ordering::AcqRel);
                if prev == 1 {
                    let _ = self.queue.notify_all();
                }
            }
            Err(err) => {
                self.fail(err);
            }
        }
    }
}
