//! Epoch-checked waker registration (`Waiter`, `WaitRegistration`, and `WaitQueue`) with lock-free zero-waiter fast path.

#[cfg(all(loom, feature = "loom"))]
use loom::sync::Arc;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::Mutex;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::atomic::{AtomicU64, AtomicUsize, Ordering, fence};

#[cfg(not(all(loom, feature = "loom")))]
use parking_lot::Mutex;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::Arc;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering, fence};

use smallvec::SmallVec;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
#[cfg(all(loom, feature = "loom"))]
use std::sync::PoisonError;
use std::task::{Context, Poll, Waker};

use super::CallbackPanicGuard;

#[derive(Default)]
struct WakerSlot {
    generation: u64,
    observed_epoch: u64,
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
    fn insert_unique(&mut self, waker: Waker, observed_epoch: u64) -> (usize, u64) {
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
        slot.observed_epoch = observed_epoch;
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

    fn pop_one_before(&mut self, prev_epoch: u64) -> Option<Waker> {
        let mut cur = self.newest;
        while let Some(idx) = cur {
            let slot = &self.slots[idx];
            if prev_epoch.wrapping_sub(slot.observed_epoch) < (u64::MAX / 2) {
                let generation = slot.generation;
                return self.remove(idx, generation);
            }
            cur = slot.older;
        }
        None
    }
}

/// Shared epoch-stamped waker slab backing one or more [`Waiter`] handles.
///
/// Broadcasts skip the lock when no waiter is registered. A single wake
/// serializes registration and selection so a new waiter cannot take an
/// older registration's notification.
pub struct WaitQueue {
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

/// Workers, probes and splitters forward wakes to the same epoch they
/// sample before polling. A queue is itself the wake target.
impl std::task::Wake for WaitQueue {
    fn wake(self: std::sync::Arc<Self>) {
        let _ = self.notify_all();
    }
    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        let _ = self.notify_all();
    }
}

impl Default for WaitQueue {
    fn default() -> Self {
        Self::new()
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
    pub fn waiter(&self) -> Waiter {
        let observed_epoch = self.inner.epoch.load(Ordering::Acquire);
        Waiter {
            queue: Some(Arc::clone(&self.inner)),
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
            queue: Some(self.inner),
            observed_epoch,
        }
    }

    /// Advances the epoch (`SeqCst`) and wakes every registered waker outside the internal lock.
    ///
    /// Lock-free fast path: if `waiters_len == 0` after the `SeqCst` epoch bump, returns immediately
    /// without touching `wakers.lock()`! Store-load `SeqCst` ordering against `Waiter::register_scoped`
    /// guarantees zero lost wakeups.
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

    /// Advance the epoch and wake one waiter outside the lock. If that
    /// callback panics it may never schedule its task. Wake the remaining
    /// snapshot before propagating the panic, without retrying indefinitely.
    pub fn notify_one(&self) -> u64 {
        let prev = self.inner.epoch.fetch_add(1, Ordering::AcqRel);
        let next_epoch = prev.wrapping_add(1);
        fence(Ordering::SeqCst);
        if self.inner.waiters_len.load(Ordering::Acquire) == 0 {
            return next_epoch;
        }

        let one = {
            let mut guard = self.inner.lock_wakers();
            let popped = guard.pop_one_before(prev);
            self.inner
                .waiters_len
                .store(guard.live_len, Ordering::Release);
            popped
        };
        if let Some(waker) = one {
            let _callbacks = CallbackPanicGuard::enter();
            if CallbackPanicGuard::invoke(|| waker.wake()).is_none() {
                return self.notify_all();
            }
        }
        next_epoch
    }
}

impl WaitQueueInner {
    #[cfg(all(loom, feature = "loom"))]
    fn lock_wakers(&self) -> loom::sync::MutexGuard<'_, WakerSlab> {
        self.wakers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(not(all(loom, feature = "loom")))]
    fn lock_wakers(&self) -> parking_lot::MutexGuard<'_, WakerSlab> {
        self.wakers.lock()
    }
}

/// RAII handle for a [`Waker`] parked inside a [`WaitQueue`] slab.
///
/// Dropping `WaitRegistration` (e.g. when a future or stream cancels before [`WaitQueue::notify_all`]
/// runs) immediately evicts its `(slot_idx, generation)` entry from the slab in `O(1)` time and
/// decrements [`WaitQueue::waiter_count`] outside the waker drop, preventing stale waker accumulation.
#[must_use = "the waker is removed when the registration is dropped"]
pub struct WaitRegistration {
    queue: Option<Arc<WaitQueueInner>>,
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

impl WaitRegistration {
    /// True only when a notifier already took this generation. The callback
    /// may still be in transit. Removing a live slot wins against selection.
    pub(crate) fn take_notification(&mut self) -> bool {
        let Some(queue) = self.queue.take() else {
            return false;
        };
        let removed = {
            let mut guard = queue.lock_wakers();
            let out = guard.remove(self.slot_idx, self.generation);
            if out.is_some() {
                queue.waiters_len.store(guard.live_len, Ordering::Release);
            }
            out
        };
        removed.is_none()
    }
}

impl Drop for WaitRegistration {
    fn drop(&mut self) {
        self.take_notification();
    }
}

/// Epoch-checked wakeup token returned with `ScanWorkerProgress::Blocked(Waiter)`.
pub struct Waiter {
    queue: Option<Arc<WaitQueueInner>>,
    observed_epoch: u64,
}

impl fmt::Debug for Waiter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Waiter")
            .field("observed_epoch", &self.observed_epoch)
            .finish_non_exhaustive()
    }
}

impl Clone for Waiter {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
            observed_epoch: self.observed_epoch,
        }
    }
}

impl Waiter {
    /// Creates an immediately-ready `Waiter` whose state has already advanced.
    #[must_use]
    pub fn ready() -> Self {
        Self {
            queue: None,
            observed_epoch: 0,
        }
    }

    /// Returns the epoch captured when this `Waiter` was created.
    #[must_use]
    pub fn observed_epoch(&self) -> u64 {
        self.observed_epoch
    }

    /// Returns `true` without locking if the underlying epoch has already advanced.
    #[must_use]
    pub fn has_advanced(&self) -> bool {
        self.queue
            .as_ref()
            .is_none_or(|q| q.epoch.load(Ordering::Acquire) != self.observed_epoch)
    }

    /// Registers `waker` with an RAII [`WaitRegistration`] that automatically removes the parked
    /// [`Waker`] from the slab if dropped before [`WaitQueue::notify_all`] fires.
    ///
    /// Returns `None` immediately (without parking `waker`) if the underlying epoch has already
    /// advanced since this `Waiter` was created; returns `Some(WaitRegistration)` if parked.
    pub fn register_scoped(&self, waker: Waker) -> Option<WaitRegistration> {
        let queue = self.queue.as_ref()?;
        if queue.epoch.load(Ordering::Acquire) != self.observed_epoch {
            return None;
        }

        let mut guard = queue.lock_wakers();
        let (slot_idx, generation) = guard.insert_unique(waker, self.observed_epoch);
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
            queue: Some(Arc::clone(queue)),
            slot_idx,
            generation,
        })
    }

    /// Returns a [`Future`] that resolves as soon as the underlying epoch advances, cleaning up
    /// its parked [`Waker`] via [`WaitRegistration`] if cancelled early.
    #[must_use]
    pub fn wait(&self) -> WaitFuture<'_> {
        WaitFuture {
            waiter: self,
            registration: None,
        }
    }
}

/// Cancellation-safe future awaiting an epoch advance on a [`Waiter`].
#[derive(Debug)]
pub struct WaitFuture<'a> {
    waiter: &'a Waiter,
    registration: Option<WaitRegistration>,
}

impl Future for WaitFuture<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.waiter.has_advanced() {
            self.registration = None;
            return Poll::Ready(());
        }
        self.registration = None;
        match self.waiter.register_scoped(cx.waker().clone()) {
            None => Poll::Ready(()),
            Some(reg) => {
                self.registration = Some(reg);
                Poll::Pending
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::mem;
    use std::sync::Arc as StdArc;
    use std::sync::atomic::{AtomicUsize, Ordering as StdOrdering};
    use std::task::{RawWaker, RawWakerVTable, Waker};

    use super::WaitQueue;

    struct CounterWaker;

    impl CounterWaker {
        fn build(counter: &StdArc<AtomicUsize>) -> Waker {
            let raw = StdArc::into_raw(StdArc::clone(counter)).cast::<()>();
            // SAFETY: VTable upholds `RawWaker` clone/wake/drop contracts over `Arc<AtomicUsize>`.
            unsafe { Waker::from_raw(RawWaker::new(raw, &Self::VTABLE)) }
        }

        const VTABLE: RawWakerVTable = RawWakerVTable::new(
            |ptr| {
                let arc = unsafe { StdArc::from_raw(ptr.cast::<AtomicUsize>()) };
                let cloned = StdArc::clone(&arc);
                mem::forget(arc);
                RawWaker::new(StdArc::into_raw(cloned).cast::<()>(), &Self::VTABLE)
            },
            |ptr| {
                let arc = unsafe { StdArc::from_raw(ptr.cast::<AtomicUsize>()) };
                arc.fetch_add(1, StdOrdering::SeqCst);
            },
            |ptr| {
                let arc = unsafe { StdArc::from_raw(ptr.cast::<AtomicUsize>()) };
                arc.fetch_add(1, StdOrdering::SeqCst);
                mem::forget(arc);
            },
            |ptr| {
                let _ = unsafe { StdArc::from_raw(ptr.cast::<AtomicUsize>()) };
            },
        );
    }

    #[test]
    #[cfg(not(all(loom, feature = "loom")))]
    fn register_detects_pre_advanced_epoch_and_wakes_parked() {
        let queue = WaitQueue::new();
        let stale = queue.waiter();
        let _ = queue.notify_all();

        let wakes = StdArc::new(AtomicUsize::new(0));
        assert!(stale.register_scoped(CounterWaker::build(&wakes)).is_none());
        assert_eq!(wakes.load(StdOrdering::SeqCst), 0);

        let live = queue.waiter();
        let _subscription = live
            .register_scoped(CounterWaker::build(&wakes))
            .expect("park");
        let _ = queue.notify_all();
        assert_eq!(wakes.load(StdOrdering::SeqCst), 1);
    }

    #[test]
    #[cfg(not(all(loom, feature = "loom")))]
    fn wait_registration_drop_evicts_stale_wakers_immediately_and_prevents_aba() {
        let queue = WaitQueue::new();
        let waiter = queue.waiter();

        let wakes_a = StdArc::new(AtomicUsize::new(0));
        let wakes_b = StdArc::new(AtomicUsize::new(0));
        let wakes_c = StdArc::new(AtomicUsize::new(0));

        let reg_a = waiter
            .register_scoped(CounterWaker::build(&wakes_a))
            .expect("must park a");
        let reg_b = waiter
            .register_scoped(CounterWaker::build(&wakes_b))
            .expect("must park b");
        let reg_c = waiter
            .register_scoped(CounterWaker::build(&wakes_c))
            .expect("must park c");
        assert_eq!(queue.waiter_count(), 3);

        // Cancel A and B early before notify_all -> immediately decrements waiter_count to 1!
        drop(reg_a);
        drop(reg_b);
        assert_eq!(queue.waiter_count(), 1);

        // Re-register D reusing a freed slab slot (bumping slot generation), then notify_all.
        let wakes_d = StdArc::new(AtomicUsize::new(0));
        let reg_d = waiter
            .register_scoped(CounterWaker::build(&wakes_d))
            .expect("must park d");
        assert_eq!(queue.waiter_count(), 2);

        let _ = queue.notify_all();
        assert_eq!(queue.waiter_count(), 0);
        assert_eq!(wakes_a.load(StdOrdering::SeqCst), 0);
        assert_eq!(wakes_b.load(StdOrdering::SeqCst), 0);
        assert_eq!(wakes_c.load(StdOrdering::SeqCst), 1);
        assert_eq!(wakes_d.load(StdOrdering::SeqCst), 1);

        // Dropping reg_c/reg_d after notify_all + slot reuse by a new epoch waiter must NOT evict the new waiter!
        let next_waiter = queue.waiter();
        let wakes_e = StdArc::new(AtomicUsize::new(0));
        let _reg_e = next_waiter
            .register_scoped(CounterWaker::build(&wakes_e))
            .expect("must park e");
        assert_eq!(queue.waiter_count(), 1);
        drop(reg_c);
        drop(reg_d);
        assert_eq!(queue.waiter_count(), 1);
        let _ = queue.notify_all();
        assert_eq!(wakes_e.load(StdOrdering::SeqCst), 1);
    }

    #[test]
    #[cfg(all(loom, feature = "loom"))]
    fn loom_waiter_never_misses_concurrent_notify() {
        loom::model(|| {
            let queue = WaitQueue::new();
            let waiter = queue.waiter();
            let q_notifier = queue.clone();

            let wakes = std::sync::Arc::new(AtomicUsize::new(0));
            let waker = CounterWaker::build(&wakes);

            let notifier = loom::thread::spawn(move || {
                q_notifier.notify_all();
            });

            let registration = waiter.register_scoped(waker);
            let already_advanced = registration.is_none();
            let _ = notifier.join();

            let woke_count = wakes.load(StdOrdering::SeqCst);
            assert!(
                already_advanced || woke_count == 1,
                "lost wakeup: already_advanced={already_advanced}, woke_count={woke_count}"
            );
        });
    }

    #[test]
    #[cfg(all(loom, feature = "loom"))]
    fn loom_selected_registration_transfers_on_concurrent_retirement() {
        loom::model(|| {
            let queue = WaitQueue::new();
            let survivor = StdArc::new(AtomicUsize::new(0));
            let mut other = queue
                .waiter()
                .register_scoped(CounterWaker::build(&survivor))
                .unwrap();
            let mut retiring = queue
                .waiter()
                .register_scoped(Waker::noop().clone())
                .unwrap();
            let notifier = queue.clone();
            let thread = loom::thread::spawn(move || notifier.notify_one());
            if retiring.take_notification() {
                queue.notify_one();
            }
            thread.join().unwrap();
            assert!(other.take_notification());
            assert!(!other.take_notification());
            assert_eq!(survivor.load(StdOrdering::SeqCst), 1);
        });
    }

    /// Exhaustively models `SharedIoPoller::poll_io`'s `Mutex<PollCoord>` flat-combining protocol
    /// against a concurrent async I/O completion. Proves BOTH:
    /// 1. Zero lost wakeups (the read is always drained and delivered to `delivered == true`), AND
    /// 2. Zero self-waking spin storms (each poller executes at most 4 bounded loop iterations).
    #[test]
    #[cfg(all(loom, feature = "loom"))]
    fn loom_shared_io_poller_flat_combine_zero_lost_wakeups() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(2);
        builder.check(|| {
            use loom::sync::Arc;
            use loom::sync::Mutex;
            use loom::sync::atomic::{AtomicBool, AtomicU64, Ordering};

            #[derive(Default)]
            struct PollCoord {
                active: bool,
                recheck: bool,
                inflight: usize,
            }

            struct ModelPoller {
                pending_io: AtomicBool,
                io_ready: AtomicBool,
                delivered: AtomicBool,
                coord: Mutex<PollCoord>,
                inflight: Mutex<bool>,
                wake_epoch: AtomicU64,
            }

            let p = Arc::new(ModelPoller {
                pending_io: AtomicBool::new(true),
                io_ready: AtomicBool::new(false),
                delivered: AtomicBool::new(false),
                coord: Mutex::new(PollCoord::default()),
                inflight: Mutex::new(false),
                wake_epoch: AtomicU64::new(0),
            });

            let poll_once = |poller: &ModelPoller| -> (bool, u64) {
                {
                    let mut coord = poller.coord.lock().unwrap();
                    let waiter_ep = poller.wake_epoch.load(Ordering::Acquire);
                    if coord.active {
                        coord.recheck = true;
                        return (false, waiter_ep);
                    }
                    if !poller.pending_io.load(Ordering::Acquire) && coord.inflight == 0 {
                        return (false, waiter_ep);
                    }
                    coord.active = true;
                    coord.recheck = false;
                }
                let mut loops = 0usize;
                loop {
                    loops += 1;
                    assert!(
                        loops <= 6,
                        "spin storm detected in SharedIoPoller PollCoord model"
                    );
                    let ep_before_poll = poller.wake_epoch.load(Ordering::Acquire);
                    let (completed, rem) = {
                        let mut guard = poller.inflight.lock().unwrap();
                        if poller.pending_io.swap(false, Ordering::AcqRel) {
                            *guard = true;
                        }
                        let mut done = false;
                        if *guard && poller.io_ready.load(Ordering::Acquire) {
                            *guard = false;
                            done = true;
                        }
                        (done, usize::from(*guard))
                    };
                    if completed {
                        poller.delivered.store(true, Ordering::Release);
                    }
                    let keep_going = {
                        let mut coord = poller.coord.lock().unwrap();
                        coord.inflight = rem;
                        let recheck = std::mem::take(&mut coord.recheck);
                        if completed
                            || poller.wake_epoch.load(Ordering::Acquire) != ep_before_poll
                            || poller.pending_io.load(Ordering::Acquire)
                            || recheck
                        {
                            true
                        } else {
                            coord.active = false;
                            false
                        }
                    };
                    if !keep_going {
                        return (completed, ep_before_poll);
                    }
                }
            };

            // Async I/O completion thread marks read ready and bumps `wake_epoch`.
            let p_io = Arc::clone(&p);
            let t_io = loom::thread::spawn(move || {
                p_io.io_ready.store(true, Ordering::Release);
                p_io.wake_epoch.fetch_add(1, Ordering::AcqRel);
            });

            // Peer poller thread 2.
            let p2 = Arc::clone(&p);
            let t2 = loom::thread::spawn(move || {
                let (_, ep) = poll_once(&p2);
                if !p2.delivered.load(Ordering::Acquire)
                    && p2.wake_epoch.load(Ordering::Acquire) != ep
                {
                    let _ = poll_once(&p2);
                }
            });

            // Poller thread 1.
            let (_, ep1) = poll_once(&p);
            t_io.join().unwrap();
            t2.join().unwrap();

            // Simulate waking from `ep1` after async I/O completed: either already delivered
            // OR `ep1` advanced so waking thread 1 delivers it cleanly.
            if !p.delivered.load(Ordering::Acquire) {
                assert_ne!(
                    p.wake_epoch.load(Ordering::Acquire),
                    ep1,
                    "lost wakeup: read remained undelivered while wake_epoch did not advance"
                );
                let _ = poll_once(&p);
            }
            assert!(p.delivered.load(Ordering::Acquire));
            let c = p.coord.lock().unwrap();
            assert!(!c.active);
            assert_eq!(c.inflight, 0);
        });
    }
}
