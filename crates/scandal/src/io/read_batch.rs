//! Single-allocation `ReadBatch` for $O(1)$ completion wake on ultra-wide 5,000-column tables (`R12`, `S2`).

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use vortex_array::buffer::BufferHandle;
use vortex_error::{SharedVortexResult, VortexError, VortexResult, vortex_err};

use crate::sync::{WaitQueue, Waiter};

use super::scheduler::IoScheduler;
use super::session::{Destination, IoSession};
use super::types::{IoIntent, IoRequest, MemoryPlacement, Priority, ReadTarget};

/// Slot index within a [`ReadBatch`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct BatchSlotId(pub u32);

/// Single-allocation batch completion collector (`DESIGN.md` §6 `R12`, `S2`).
///
/// Replaces `futures::future::try_join_all` (which allocates $C$ futures and re-polls all $C$ slots
/// in $O(C^2)$ on every wakeup across 5,000 projected columns!). `ReadBatch` allocates ONE
/// contiguous `Vec<Option<BufferHandle>>` up front, writes arriving buffers into `slots[slot_idx]`
/// in $O(1)$, decrements a single `remaining: AtomicUsize` counter, and fires its [`WaitQueue`]
/// **exactly once** when `remaining` transitions `1 -> 0` (or immediately on the first error).
pub struct ReadBatch {
    inner: Arc<ReadBatchInner>,
}

/// A producer may publish to the batch but cannot extend demand. Under
/// the stripe lock only inspect liveness. Upgrade after unlocking, since
/// dropping the final consumer can synchronously withdraw other slots.
#[derive(Clone, Debug)]
pub(crate) struct BatchSink(Weak<ReadBatchInner>);

impl BatchSink {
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
        if let Some(inner) = self.0.upgrade() {
            ReadBatch { inner }.complete_slot(slot, result);
        }
    }

    pub(super) fn complete_slots(
        &self,
        items: &mut [(BatchSlotId, SharedVortexResult<BufferHandle>)],
    ) {
        if let Some(inner) = self.0.upgrade() {
            ReadBatch { inner }.complete_slots(items);
        }
    }
}

struct ReadBatchInner {
    scheduler: Weak<IoScheduler>,
    targets: Box<[(ReadTarget, MemoryPlacement)]>,
    wake_only: bool,
    remaining: AtomicUsize,
    failed: AtomicBool,
    slots: Mutex<Vec<Option<BufferHandle>>>,
    first_error: Mutex<Option<Arc<VortexError>>>,
    queue: WaitQueue,
}

impl Drop for ReadBatchInner {
    fn drop(&mut self) {
        // An error wakes the consumer before every sibling necessarily
        // finishes. Only a successful drain proves no fetch remains.
        if *self.remaining.get_mut() != 0
            && let Some(scheduler) = self.scheduler.upgrade()
        {
            scheduler.withdraw_batch(std::ptr::from_ref(self).addr(), &self.targets);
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

impl Clone for ReadBatch {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// Builder staging `Fetch` slots and sibling `Announce` hints for a single [`ReadBatch`].
#[derive(Debug, Default)]
pub struct ReadBatchBuilder {
    fetches: Vec<ReadTarget>,
    fetch_placements: Vec<MemoryPlacement>,
    fetch_retains: Vec<bool>,
    announces: Vec<ReadTarget>,
    announce_placements: Vec<MemoryPlacement>,
}

impl ReadBatchBuilder {
    /// Creates a `ReadBatchBuilder` pre-sized for `fetch_cap` active reads.
    #[must_use]
    pub fn with_capacity(fetch_cap: usize) -> Self {
        Self {
            fetches: Vec::with_capacity(fetch_cap),
            fetch_placements: Vec::with_capacity(fetch_cap),
            fetch_retains: Vec::with_capacity(fetch_cap),
            announces: Vec::new(),
            announce_placements: Vec::new(),
        }
    }

    /// Adds a required `Fetch` read (defaulting to [`MemoryPlacement::Host`]) and returns its O(1)
    /// [`BatchSlotId`] index inside the batch.
    pub fn add_fetch(&mut self, target: ReadTarget) -> BatchSlotId {
        self.add_fetch_placed_opts(target, MemoryPlacement::Host, false)
    }

    /// Adds a required `Fetch` read with optional scope-shared `EntryState::Held` retention.
    pub fn add_fetch_retained(&mut self, target: ReadTarget, retain_in_scope: bool) -> BatchSlotId {
        self.add_fetch_placed_opts(target, MemoryPlacement::Host, retain_in_scope)
    }

    /// Adds a required `Fetch` read with explicit [`MemoryPlacement`] (`Host` or `Device(DeviceId)`).
    pub fn add_fetch_placed(
        &mut self,
        target: ReadTarget,
        placement: MemoryPlacement,
    ) -> BatchSlotId {
        self.add_fetch_placed_opts(target, placement, false)
    }

    /// Adds a required `Fetch` read with explicit [`MemoryPlacement`] and scope-shared retention flag.
    pub fn add_fetch_placed_opts(
        &mut self,
        target: ReadTarget,
        placement: MemoryPlacement,
        retain_in_scope: bool,
    ) -> BatchSlotId {
        let idx = u32::try_from(self.fetches.len()).unwrap_or(u32::MAX);
        self.fetches.push(target);
        self.fetch_placements.push(placement);
        self.fetch_retains.push(retain_in_scope);
        BatchSlotId(idx)
    }

    /// Submits all staged `Fetch` reads (preserving per-slot `retain_in_scope` flags) and sibling
    /// `Announce` hints into `session` at `priority`, returning the single-allocation [`ReadBatch`].
    pub fn submit_into(self, session: &mut IoSession, priority: Priority) -> ReadBatch {
        let fetches = self
            .fetches
            .into_iter()
            .zip(self.fetch_placements)
            .zip(self.fetch_retains)
            .map(|((target, placement), retain)| (target, placement, retain));
        let batch = ReadBatch::stage(session, priority, fetches);
        for (target, placement) in self.announces.into_iter().zip(self.announce_placements) {
            let _ = session.submit_placed(target, IoIntent::Announce, placement);
        }
        batch
    }

    /// Adds a coalescing-only `IoIntent::Announce` hint (occupies zero completion slots).
    pub fn add_announce(&mut self, target: ReadTarget) {
        self.add_announce_placed(target, MemoryPlacement::Host);
    }

    /// Adds a coalescing-only `IoIntent::Announce` hint with explicit [`MemoryPlacement`].
    pub fn add_announce_placed(&mut self, target: ReadTarget, placement: MemoryPlacement) {
        self.announces.push(target);
        self.announce_placements.push(placement);
    }

    /// Number of active `Fetch` reads staged.
    #[must_use]
    pub fn fetch_len(&self) -> usize {
        self.fetches.len()
    }

    /// Borrowed slice of staged `Fetch` targets.
    #[must_use]
    pub fn fetches(&self) -> &[ReadTarget] {
        &self.fetches
    }

    /// Borrowed slice of staged `Announce` targets.
    #[must_use]
    pub fn announces(&self) -> &[ReadTarget] {
        &self.announces
    }

    /// Consumes staged descriptors and allocates the single-alloc [`ReadBatch`] alongside raw target vectors.
    #[must_use]
    pub fn build_parts(self) -> (ReadBatch, Vec<ReadTarget>, Vec<ReadTarget>) {
        let batch = ReadBatch::with_slots(self.fetches.len());
        (batch, self.fetches, self.announces)
    }
}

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
        let start = session.submits.len();
        session.submits.reserve(fetches.len());
        // Freeze the exact dependencies once. A moved or stolen batch
        // retains its own interest even if its producer session disappears.
        let targets = fetches
            .map(|(target, placement, retain)| {
                let req =
                    IoRequest::new(session.next_request_id(), target, IoIntent::Fetch(priority))
                        .with_placement(placement)
                        .with_scope_retain(retain);
                session.submits.push((req, Destination::Session));
                (target, placement)
            })
            .collect::<Box<[_]>>();
        let batch = Self::new(targets.len(), session.scheduler.clone(), targets, false);
        for (idx, (_, dst)) in session.submits[start..].iter_mut().enumerate() {
            *dst = Destination::Batch(
                BatchSink(Arc::downgrade(&batch.inner)),
                BatchSlotId(u32::try_from(idx).unwrap_or(u32::MAX)),
            );
        }
        batch
    }

    /// A cache-fill races a proof. Keep the subscription and wakeup,
    /// without pinning a second copy of the page after cache eviction.
    pub(crate) fn subscribe(
        session: &mut IoSession,
        target: ReadTarget,
        placement: MemoryPlacement,
    ) -> Self {
        let batch = Self::new(
            1,
            session.scheduler.clone(),
            Box::new([(target, placement)]),
            true,
        );
        let req = IoRequest::new(
            session.next_request_id(),
            target,
            IoIntent::Fetch(Priority::Prefetch),
        )
        .with_placement(placement)
        .with_scope_retain(true);
        session.submits.push((
            req,
            Destination::Batch(BatchSink(Arc::downgrade(&batch.inner)), BatchSlotId(0)),
        ));
        batch
    }

    /// Allocates a single-allocation `ReadBatch` expecting `slot_count` `Fetch` completions.
    #[must_use]
    pub fn with_slots(slot_count: usize) -> Self {
        Self::new(slot_count, Weak::new(), Box::default(), false)
    }

    fn new(
        slot_count: usize,
        scheduler: Weak<IoScheduler>,
        targets: Box<[(ReadTarget, MemoryPlacement)]>,
        wake_only: bool,
    ) -> Self {
        let mut slots = Vec::with_capacity(slot_count);
        slots.resize_with(slot_count, || None);
        let queue = WaitQueue::new();
        if slot_count == 0 {
            let _ = queue.notify_all();
        }
        Self {
            inner: Arc::new(ReadBatchInner {
                scheduler,
                targets,
                wake_only,
                remaining: AtomicUsize::new(slot_count),
                failed: AtomicBool::new(false),
                slots: Mutex::new(slots),
                first_error: Mutex::new(None),
                queue,
            }),
        }
    }

    /// Total number of `Fetch` slots remaining before completion.
    #[inline]
    #[must_use]
    pub fn remaining(&self) -> usize {
        self.inner.remaining.load(Ordering::Acquire)
    }

    /// Returns `true` if all slots have arrived or an error occurred.
    #[inline]
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.remaining() == 0 || self.inner.failed.load(Ordering::Acquire)
    }

    /// Returns a [`Waiter`] if this batch is still pending, or `None` if it is already ready
    /// without draining completed buffers (unlike [`Self::poll`]).
    #[must_use]
    pub fn waiter(&self) -> Option<Waiter> {
        let waiter = self.inner.queue.waiter();
        if self.is_ready() { None } else { Some(waiter) }
    }

    // Readiness is a publication barrier. A thief observing it must
    // also see the terminal error without registering a second waiter.
    fn fail(&self, err: Arc<VortexError>) {
        let mut first = self.inner.first_error.lock();
        if first.is_none() {
            *first = Some(err);
            self.inner.failed.store(true, Ordering::Release);
            drop(first);
            let _ = self.inner.queue.notify_all();
        }
    }

    /// Delivers multiple slot completions under a **single** lock acquisition and atomic `fetch_sub(n)`,
    /// cutting 5,000 lock/atomic ops down to 1 when a coalesced physical read spans wide columns!
    pub fn complete_slots(&self, items: &mut [(BatchSlotId, SharedVortexResult<BufferHandle>)]) {
        if items.is_empty() {
            return;
        }
        let mut newly_filled = 0usize;
        let mut first_err: Option<Arc<VortexError>> = None;
        {
            let mut slots = self.inner.slots.lock();
            for (slot, res) in items.iter_mut() {
                // Take ownership cheaply by swapping with a dummy empty Err or matching.
                match res {
                    Ok(buf) => {
                        let idx = slot.0 as usize;
                        if idx < slots.len() && slots[idx].is_none() {
                            if !self.inner.wake_only {
                                slots[idx] = Some(buf.clone());
                            }
                            newly_filled += 1;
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
            let prev = self
                .inner
                .remaining
                .fetch_sub(newly_filled, Ordering::AcqRel);
            if prev == newly_filled {
                let _ = self.inner.queue.notify_all();
            }
        }
    }
    /// Delivers a single slot completion in $O(1)$, waking any parked [`Waiter`] **only** when
    /// `remaining` transitions `1 -> 0` (or on the first error).
    pub fn complete_slot(&self, slot: BatchSlotId, result: SharedVortexResult<BufferHandle>) {
        match result {
            Ok(buffer) => {
                {
                    let mut slots = self.inner.slots.lock();
                    let idx = slot.0 as usize;
                    if idx < slots.len() {
                        if slots[idx].is_some() {
                            return;
                        }
                        if !self.inner.wake_only {
                            slots[idx] = Some(buffer);
                        }
                    } else {
                        return;
                    }
                }
                let prev = self.inner.remaining.fetch_sub(1, Ordering::AcqRel);
                if prev == 1 {
                    let _ = self.inner.queue.notify_all();
                }
            }
            Err(err) => {
                self.fail(err);
            }
        }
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
        let waiter = self.inner.queue.waiter();

        if self.inner.failed.load(Ordering::Acquire)
            && let Some(err) = self.inner.first_error.lock().clone()
        {
            return ReadBatchStep::Ready(Err(err));
        }

        if self.inner.remaining.load(Ordering::Acquire) == 0 {
            if let Some(err) = self.inner.first_error.lock().clone() {
                return ReadBatchStep::Ready(Err(err));
            }
            let mut slots = self.inner.slots.lock();
            let mut out = Vec::with_capacity(slots.len());
            for buf in slots.drain(..).flatten() {
                out.push(buf);
            }
            return ReadBatchStep::Ready(Ok(out));
        }

        ReadBatchStep::Blocked(waiter)
    }
}
