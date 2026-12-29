//! Epoch-checked waker registration (`Waiter`, `WaitRegistration`, and `WaitQueue`) with lock-free zero-waiter fast path.

#[cfg(all(scandal_loom, feature = "loom"))]
use loom::sync::Arc;
#[cfg(all(scandal_loom, feature = "loom"))]
use loom::sync::Mutex;
#[cfg(all(scandal_loom, feature = "loom"))]
use loom::sync::atomic::{AtomicU64, AtomicUsize, Ordering, fence};

#[cfg(not(all(scandal_loom, feature = "loom")))]
use parking_lot::Mutex;
#[cfg(not(all(scandal_loom, feature = "loom")))]
use std::sync::Arc;
#[cfg(not(all(scandal_loom, feature = "loom")))]
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering, fence};

use smallvec::SmallVec;
use std::fmt;
#[cfg(all(scandal_loom, feature = "loom"))]
use std::sync::PoisonError;
use std::task::Waker;

use super::callbacks::CallbackPanicGuard;

#[derive(Default)]
struct WakerSlot {
    generation: u64,
    waker: Option<Waker>,
    older: Option<usize>,
    newer: Option<usize>,
}

/// Link live registrations in arrival order. Removing an unrelated waiter
/// cannot reorder the handoff chain or leave holes for a broadcast to scan.
#[derive(Default)]
struct WakerSlab {
    slots: Vec<WakerSlot>,
    free: Vec<usize>,
    newest: Option<usize>,
    live_len: usize,
}

impl WakerSlab {
    fn insert_unique(&mut self, waker: Waker) -> (usize, u64) {
        let idx = self.free.pop().unwrap_or_else(|| {
            self.slots.push(WakerSlot::default());
            self.slots.len() - 1
        });
        let older = self.newest.replace(idx);
        if let Some(old) = older {
            self.slots[old].newer = Some(idx);
        }
        self.live_len += 1;
        let slot = &mut self.slots[idx];
        slot.older = older;
        slot.newer = None;
        slot.waker = Some(waker);
        slot.generation = slot.generation.wrapping_add(1);
        (idx, slot.generation)
    }

    fn remove(&mut self, idx: usize, generation: u64) -> Option<Waker> {
        let slot = self.slots.get_mut(idx)?;
        if slot.generation != generation {
            return None;
        }
        let waker = slot.waker.take()?;
        let (older, newer) = (slot.older, slot.newer);
        if let Some(prev) = older {
            self.slots[prev].newer = newer;
        }
        if let Some(next) = newer {
            self.slots[next].older = older;
        } else {
            self.newest = older;
        }
        self.free.push(idx);
        self.live_len -= 1;
        Some(waker)
    }

    fn drain_all(&mut self) -> SmallVec<[Waker; 4]> {
        std::iter::from_fn(|| self.pop_one()).collect()
    }

    fn pop_one(&mut self) -> Option<Waker> {
        let idx = self.newest?;
        self.remove(idx, self.slots[idx].generation)
    }
}

/// Shared epoch-stamped waker slab backing one or more [`Waiter`] handles.
/// Broadcasts skip the lock when no waiter is registered.
pub(crate) struct WaitQueue {
    inner: Arc<WaitQueueInner>,
}

#[repr(align(128))]
struct WaitQueueInner {
    epoch: AtomicU64,
    waiters_len: AtomicUsize,
    wakers: Mutex<WakerSlab>,
}

impl fmt::Debug for WaitQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WaitQueue")
            .field("epoch", &self.epoch())
            .field("waiter_count", &self.waiter_count())
            .finish_non_exhaustive()
    }
}
impl Clone for WaitQueue {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl WaitQueue {
    /// Creates a new `WaitQueue` starting at epoch `0`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(WaitQueueInner {
                epoch: AtomicU64::new(0),
                waiters_len: AtomicUsize::new(0),
                wakers: Mutex::new(WakerSlab::default()),
            }),
        }
    }

    /// Reads the current monotonic epoch.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.inner.epoch.load(Ordering::Acquire)
    }

    /// Returns the number of live [`Waker`]s currently parked in this queue.
    #[must_use]
    pub fn waiter_count(&self) -> usize {
        self.inner.waiters_len.load(Ordering::Acquire)
    }

    /// Snapshots the current epoch into an epoch-checked [`Waiter`].
    #[must_use]
    #[cfg(test)]
    pub fn waiter(&self) -> Waiter {
        let observed_epoch = self.inner.epoch.load(Ordering::Acquire);
        Waiter {
            queue: Arc::clone(&self.inner),
            observed_epoch,
        }
    }

    /// Constructs a [`Waiter`] bound to a previously observed epoch.
    #[must_use]
    pub fn waiter_at(&self, observed_epoch: u64) -> Waiter {
        Self::clone(self).waiter_with_epoch(observed_epoch)
    }

    fn waiter_with_epoch(self, observed_epoch: u64) -> Waiter {
        Waiter {
            queue: self.inner,
            observed_epoch,
        }
    }

    /// Advance the epoch, then wake the registered tasks outside the lock.
    /// The paired fences in this function and [`Waiter::register_scoped`]
    /// keep a racing wake from missing a worker just about to park.
    pub fn notify_all(&self) -> u64 {
        let prev = self.inner.epoch.fetch_add(1, Ordering::AcqRel);
        let next_epoch = prev.wrapping_add(1);
        fence(Ordering::SeqCst);
        if self.inner.waiters_len.load(Ordering::Acquire) == 0 {
            return next_epoch;
        }

        let drained = {
            let mut guard = self.inner.lock_wakers();
            self.inner.waiters_len.store(0, Ordering::Release);
            guard.drain_all()
        };
        let _callbacks = CallbackPanicGuard::enter();
        for waker in drained {
            let _ = CallbackPanicGuard::invoke(|| waker.wake());
        }
        next_epoch
    }
}

impl WaitQueueInner {
    #[cfg(all(scandal_loom, feature = "loom"))]
    fn lock_wakers(&self) -> loom::sync::MutexGuard<'_, WakerSlab> {
        self.wakers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(not(all(scandal_loom, feature = "loom")))]
    fn lock_wakers(&self) -> parking_lot::MutexGuard<'_, WakerSlab> {
        self.wakers.lock()
    }
}

/// RAII handle for a [`Waker`] parked inside a [`WaitQueue`] slab.
///
/// Dropping `WaitRegistration` (e.g. when a worker retires before [`WaitQueue::notify_all`]
/// runs) immediately evicts its `(slot_idx, generation)` entry from the slab in `O(1)` time and
/// decrements [`WaitQueue::waiter_count`] outside the waker drop, preventing stale waker accumulation.
#[must_use = "the waker is removed when the registration is dropped"]
pub(crate) struct WaitRegistration {
    queue: Arc<WaitQueueInner>,
    slot_idx: usize,
    generation: u64,
}

impl fmt::Debug for WaitRegistration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WaitRegistration")
            .field("slot_idx", &self.slot_idx)
            .field("generation", &self.generation)
            .finish()
    }
}

impl Drop for WaitRegistration {
    fn drop(&mut self) {
        let mut guard = self.queue.lock_wakers();
        let removed = guard.remove(self.slot_idx, self.generation);
        if removed.is_some() {
            self.queue
                .waiters_len
                .store(guard.live_len, Ordering::Release);
        }
        drop(guard);
        drop(removed);
    }
}

/// Worker wakeup token for one observed epoch.
pub(crate) struct Waiter {
    queue: Arc<WaitQueueInner>,
    observed_epoch: u64,
}

impl Waiter {
    /// Registers `waker` with an RAII [`WaitRegistration`] that automatically removes the parked
    /// [`Waker`] from the slab if dropped before [`WaitQueue::notify_all`] fires.
    ///
    /// Returns `None` immediately (without parking `waker`) if the underlying epoch has already
    /// advanced since this `Waiter` was created; returns `Some(WaitRegistration)` if parked.
    pub fn register_scoped(&self, waker: Waker) -> Option<WaitRegistration> {
        let queue = &self.queue;
        if queue.epoch.load(Ordering::Acquire) != self.observed_epoch {
            return None;
        }

        let mut guard = queue.lock_wakers();
        let (slot_idx, generation) = guard.insert_unique(waker);
        queue.waiters_len.store(guard.live_len, Ordering::Release);

        fence(Ordering::SeqCst);

        if queue.epoch.load(Ordering::Acquire) != self.observed_epoch {
            let removed = guard.remove(slot_idx, generation);
            queue.waiters_len.store(guard.live_len, Ordering::Release);
            drop(guard);
            drop(removed);
            return None;
        }

        Some(WaitRegistration {
            queue: Arc::clone(queue),
            slot_idx,
            generation,
        })
    }
}

#[cfg(test)]
#[path = "waiter_tests.rs"]
mod tests;
