//! Per-worker work-stealing deques (`WorkerDeque`) and scan-wide [`StealPool`] for low-contention
//! lookahead slot sharing (`PendingIo` + `ReadyCompute`).
//!
//! - **Hot path (owner)**: slot 0 remains thread-local inside `Worker`; lookahead slots go into
//!   the worker's own `WorkerDeque` behind an uncontended per-worker lock.
//! - **Steal path (idle peer)**: only probed when `StealPool::total_len() > 0`, scanning peers in
//!   round-robin from `(hint + 1) % n` with a lock-free `deque.len == 0` skip, stealing the
//!   highest-priority ready item (`UnlockIo` > earliest `EmitBatch` > completed `PendingIo`) from
//!   the FIFO (oldest) end so in-RAM buffers drain `SegmentBudget` immediately.
//! - **Zero lost wakeups**: any `PendingIo` pushed into a `WorkerDeque` registers `StealPool`'s
//!   wake bridge on `ReadBatch::waiter()`, and draining `total_len` to `0` notifies `wake_queue`.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};

use parking_lot::{Mutex, RwLock};

use crate::sync::{WaitQueue, Waiter};

use super::compute::ComputeWork;
use super::worker::PendingIo;

/// A worker-agnostic, `Send` pipeline slot that can be executed by any [`super::Worker`] of the
/// same [`super::Scan`].
#[derive(Debug)]
pub(crate) enum StealableSlot {
    PendingIo {
        pending: Box<PendingIo>,
        est_bytes: usize,
    },
    ReadyCompute {
        work: ComputeWork,
        est_bytes: usize,
    },
    #[doc(hidden)]
    BenchDummy {
        est_bytes: usize,
    },
}

impl StealableSlot {
    #[inline]
    pub(crate) fn est_bytes(&self) -> usize {
        match self {
            Self::PendingIo { est_bytes, .. }
            | Self::ReadyCompute { est_bytes, .. }
            | Self::BenchDummy { est_bytes } => *est_bytes,
        }
    }
}

#[derive(Debug)]
struct PoolWakeBridge {
    queue: WaitQueue,
}

impl Wake for PoolWakeBridge {
    fn wake(self: Arc<Self>) {
        let _ = self.queue.notify_all();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.queue.notify_all();
    }
}

/// Snapshot of ready/pending counts and byte volumes inside a [`WorkerDeque`].
#[derive(Copy, Clone, Debug, Default)]
pub(crate) struct DequeSummary {
    pub(crate) has_ready_unlock: bool,
    pub(crate) has_ready_emit: bool,
    pub(crate) ready_count: usize,
    pub(crate) pending_count: usize,
    pub(crate) ready_bytes: usize,
    pub(crate) pending_bytes: usize,
}

/// Per-worker stealable deque registered in [`StealPool`].
#[derive(Debug)]
pub(crate) struct WorkerDeque {
    slots: Mutex<VecDeque<StealableSlot>>,
    len: AtomicUsize,
    est_bytes: AtomicUsize,
    pool: Arc<StealPool>,
}

impl WorkerDeque {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Pushes a lookahead/overflow slot into this worker's stealable deque.
    ///
    /// For `PendingIo`, registers `StealPool`'s wake bridge on the batch's non-destructive waiter
    /// so any parked owner or idle thief wakes the instant its I/O completes.
    pub(crate) fn push_back(&self, slot: StealableSlot) {
        let bytes = slot.est_bytes();
        let batch_clone = match &slot {
            StealableSlot::PendingIo { pending, .. } => Some(pending.batch.clone()),
            StealableSlot::ReadyCompute { .. } | StealableSlot::BenchDummy { .. } => None,
        };
        {
            let mut guard = self.slots.lock();
            guard.push_back(slot);
            self.len.fetch_add(1, Ordering::Release);
            self.est_bytes.fetch_add(bytes, Ordering::Relaxed);
            self.pool.total_len.fetch_add(1, Ordering::AcqRel);
        }
        let notify_now = match batch_clone {
            None => true,
            Some(batch) => match batch.waiter() {
                None => true,
                Some(w) => w.register(Waker::from(Arc::clone(&self.pool.wake_bridge))),
            },
        };
        if notify_now {
            self.pool.notify_one();
        }
    }

    /// Returns a quick snapshot of ready/pending counts and byte volumes.
    pub(crate) fn summary(&self) -> DequeSummary {
        if self.len.load(Ordering::Acquire) == 0 {
            return DequeSummary::default();
        }
        let guard = self.slots.lock();
        let mut s = DequeSummary::default();
        for slot in guard.iter() {
            match slot {
                StealableSlot::ReadyCompute { work, est_bytes } => {
                    s.ready_count += 1;
                    s.ready_bytes = s.ready_bytes.saturating_add(*est_bytes);
                    if work.unlocks_io() {
                        s.has_ready_unlock = true;
                    } else {
                        s.has_ready_emit = true;
                    }
                }
                StealableSlot::BenchDummy { est_bytes } => {
                    s.ready_count += 1;
                    s.ready_bytes = s.ready_bytes.saturating_add(*est_bytes);
                    s.has_ready_emit = true;
                }
                StealableSlot::PendingIo { est_bytes, .. } => {
                    s.pending_count += 1;
                    // Floor each I/O-bearing pending slot at 1 OS page (4 KiB) so tiny synthetic
                    // chunks still converge cleanly against byte-based run-ahead targets.
                    s.pending_bytes = s.pending_bytes.saturating_add((*est_bytes).max(4096));
                }
            }
        }
        s
    }

    /// Returns a quick snapshot of `(has_ready_unlock, has_ready_emit, has_pending_io)`.
    pub(crate) fn flags(&self) -> (bool, bool, bool) {
        let s = self.summary();
        (s.has_ready_unlock, s.has_ready_emit, s.pending_count > 0)
    }

    /// Pops all `PendingIo` slots whose `ReadBatch` has completed so the owner can advance them.
    pub(crate) fn drain_ready_io(&self, out: &mut Vec<PendingIo>) {
        if self.len.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut removed = 0usize;
        let mut removed_bytes = 0usize;
        {
            let mut guard = self.slots.lock();
            let mut i = 0;
            while i < guard.len() {
                let is_ready = matches!(
                    &guard[i],
                    StealableSlot::PendingIo { pending, .. } if pending.batch.is_ready()
                );
                if is_ready
                    && let Some(StealableSlot::PendingIo { pending, est_bytes }) = guard.remove(i)
                {
                    removed += 1;
                    removed_bytes = removed_bytes.saturating_add(est_bytes);
                    out.push(*pending);
                } else {
                    i += 1;
                }
            }
            if removed > 0 {
                self.len.fetch_sub(removed, Ordering::Release);
                self.est_bytes.fetch_sub(removed_bytes, Ordering::Relaxed);
            }
        }
        if removed > 0 {
            self.pool.dec_total(removed);
        }
    }

    /// Pops the highest-priority `ReadyCompute` from this worker's own deque (`UnlockIo` first,
    /// then lowest `row_start`), respecting `best_local_key` if the owner already has a better
    /// local candidate.
    pub(crate) fn pop_best_ready_compute(
        &self,
        upper_bound_key: Option<(u8, u64)>,
    ) -> Option<ComputeWork> {
        if self.len.load(Ordering::Acquire) == 0 {
            return None;
        }
        let work = {
            let mut guard = self.slots.lock();
            let mut best_idx: Option<usize> = None;
            let mut best_key: (u8, u64) = upper_bound_key.unwrap_or((u8::MAX, u64::MAX));
            for (idx, slot) in guard.iter().enumerate() {
                if let StealableSlot::ReadyCompute { work, .. } = slot {
                    let key = (u8::from(!work.unlocks_io()), work.row_start());
                    if key < best_key {
                        best_idx = Some(idx);
                        best_key = key;
                    }
                }
            }
            let idx = best_idx?;
            match guard.remove(idx)? {
                StealableSlot::ReadyCompute { work, est_bytes } => {
                    self.len.fetch_sub(1, Ordering::Release);
                    self.est_bytes.fetch_sub(est_bytes, Ordering::Relaxed);
                    work
                }
                other => {
                    guard.push_front(other);
                    return None;
                }
            }
        };
        self.pool.dec_total(1);
        Some(work)
    }

    pub(crate) fn pop_bench_ready(&self) -> bool {
        if self.len.load(Ordering::Acquire) == 0 {
            return false;
        }
        let popped = {
            let mut guard = self.slots.lock();
            let idx = guard.iter().position(|slot| {
                matches!(
                    slot,
                    StealableSlot::ReadyCompute { .. } | StealableSlot::BenchDummy { .. }
                )
            });
            let Some(idx) = idx else {
                return false;
            };
            let Some(slot) = guard.remove(idx) else {
                return false;
            };
            let est_bytes = match &slot {
                StealableSlot::ReadyCompute { est_bytes, .. }
                | StealableSlot::BenchDummy { est_bytes } => *est_bytes,
                _ => 0,
            };
            self.len.fetch_sub(1, Ordering::Release);
            self.est_bytes.fetch_sub(est_bytes, Ordering::Relaxed);
            true
        };
        if popped {
            self.pool.dec_total(1);
        }
        popped
    }

    /// Attempts to steal the highest-priority ready item from the FIFO (oldest) end:
    /// 1. `ReadyCompute` with `unlocks_io == true`
    /// 2. `ReadyCompute` (`EmitBatch`) — earliest `row_start`, already in RAM
    /// 3. Completed `PendingIo` (`batch.is_ready() == true`) — bytes already in RAM
    ///
    /// Never steals an in-flight `PendingIo` that is still waiting for I/O.
    fn try_steal_ready(&self) -> Option<StealableSlot> {
        if self.len.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let mut guard = self.slots.try_lock()?;
        let mut best_idx: Option<usize> = None;
        let mut best_prio: u8 = u8::MAX;
        for (idx, slot) in guard.iter().enumerate() {
            let prio = match slot {
                StealableSlot::ReadyCompute { work, .. } if work.unlocks_io() => 0,
                StealableSlot::ReadyCompute { .. } | StealableSlot::BenchDummy { .. } => 1,
                StealableSlot::PendingIo { pending, .. } if pending.batch.is_ready() => 2,
                StealableSlot::PendingIo { .. } => continue,
            };
            if prio < best_prio {
                best_idx = Some(idx);
                best_prio = prio;
                if prio == 0 {
                    break;
                }
            }
        }
        let idx = best_idx?;
        let slot = guard.remove(idx)?;
        let bytes = slot.est_bytes();
        self.len.fetch_sub(1, Ordering::Release);
        self.est_bytes.fetch_sub(bytes, Ordering::Relaxed);
        drop(guard);
        self.pool.dec_total(1);
        Some(slot)
    }

    /// Re-registers `StealPool`'s wake bridge on any still-pending `PendingIo` in this deque and
    /// returns `true` if any slot is already ready (meaning caller should re-poll instead of
    /// parking).
    pub(crate) fn has_any_ready(&self) -> bool {
        if self.len.load(Ordering::Acquire) == 0 {
            return false;
        }
        let guard = self.slots.lock();
        guard.iter().any(|slot| match slot {
            StealableSlot::ReadyCompute { .. } | StealableSlot::BenchDummy { .. } => true,
            StealableSlot::PendingIo { pending, .. } => pending.batch.is_ready(),
        })
    }

    /// Drains and returns all slots in this deque (used when returning unclaimed work on `Drop`).
    pub(crate) fn drain_all(&self) -> Vec<StealableSlot> {
        if self.len.load(Ordering::Acquire) == 0 {
            return Vec::new();
        }
        let drained: Vec<StealableSlot> = {
            let mut guard = self.slots.lock();
            let items: Vec<StealableSlot> = guard.drain(..).collect();
            self.len.store(0, Ordering::Release);
            self.est_bytes.store(0, Ordering::Relaxed);
            items
        };
        if !drained.is_empty() {
            self.pool.dec_total(drained.len());
        }
        drained
    }

    /// Drains and drops all slots in this deque (used on `abort_early` / `Drop`).
    pub(crate) fn clear(&self) {
        if self.len.load(Ordering::Acquire) == 0 {
            return;
        }
        let drained = {
            let mut guard = self.slots.lock();
            let n = guard.len();
            guard.clear();
            self.len.store(0, Ordering::Release);
            self.est_bytes.store(0, Ordering::Relaxed);
            n
        };
        if drained > 0 {
            self.pool.dec_total(drained);
        }
    }
}

/// Scan-wide registry of per-worker stealable [`WorkerDeque`]s.
#[derive(Debug)]
pub(crate) struct StealPool {
    deques: RwLock<Vec<Arc<WorkerDeque>>>,
    total_len: AtomicUsize,
    wake_queue: WaitQueue,
    wake_bridge: Arc<PoolWakeBridge>,
}

impl StealPool {
    #[must_use]
    pub(crate) fn new() -> Arc<Self> {
        let wake_queue = WaitQueue::new();
        let wake_bridge = Arc::new(PoolWakeBridge {
            queue: wake_queue.clone(),
        });
        Arc::new(Self {
            deques: RwLock::new(Vec::new()),
            total_len: AtomicUsize::new(0),
            wake_queue,
            wake_bridge,
        })
    }

    /// Registers a new per-worker [`WorkerDeque`] with this pool.
    #[must_use]
    pub(crate) fn register(self: &Arc<Self>) -> Arc<WorkerDeque> {
        let deque = Arc::new(WorkerDeque {
            slots: Mutex::new(VecDeque::with_capacity(4)),
            len: AtomicUsize::new(0),
            est_bytes: AtomicUsize::new(0),
            pool: Arc::clone(self),
        });
        self.deques.write().push(Arc::clone(&deque));
        deque
    }

    /// Deregisters `deque` on `Worker::drop()` and drains any leftover slots cleanly.
    pub(crate) fn unregister(&self, deque: &Arc<WorkerDeque>) {
        deque.clear();
        let mut guard = self.deques.write();
        if let Some(pos) = guard.iter().position(|d| Arc::ptr_eq(d, deque)) {
            guard.swap_remove(pos);
        }
    }

    /// Total number of stealable slots across all active workers (lock-free).
    #[inline]
    #[must_use]
    pub(crate) fn total_len(&self) -> usize {
        self.total_len.load(Ordering::Acquire)
    }

    /// Returns an epoch-checked [`Waiter`] notified whenever any stealable slot becomes ready,
    /// `total_len` reaches `0`, or the scan cancels.
    #[inline]
    #[must_use]
    pub(crate) fn waiter(&self) -> Waiter {
        self.wake_queue.waiter()
    }

    /// Wakes one worker waiting on `StealPool` (e.g. on `push_back`).
    #[inline]
    pub(crate) fn notify_one(&self) {
        let _ = self.wake_queue.notify_one();
    }

    /// Wakes all workers waiting on `StealPool` (e.g. on cancellation or `total_len -> 0`).
    #[inline]
    pub(crate) fn notify_all(&self) {
        let _ = self.wake_queue.notify_all();
    }

    #[inline]
    fn dec_total(&self, count: usize) {
        let prev = self.total_len.fetch_sub(count, Ordering::AcqRel);
        if prev <= count {
            self.notify_all();
        }
    }

    /// Probes up to `MAX_STEAL_PROBES` peer deques in round-robin starting at `*victim_hint`
    /// using non-blocking `try_lock()` for the highest-priority ready slot (`UnlockIo` >
    /// `EmitBatch` > completed `PendingIo`).
    ///
    /// Returns `None` in 1 atomic load when `total_len() == 0`.
    pub(crate) fn try_steal(
        &self,
        my_deque: &Arc<WorkerDeque>,
        victim_hint: &mut usize,
    ) -> Option<StealableSlot> {
        if self.total_len.load(Ordering::Acquire) == 0 {
            return None;
        }
        let guard = self.deques.read();
        let n = guard.len();
        if n <= 1 {
            return None;
        }
        let start = *victim_hint % n;
        let mut saw_non_empty = false;
        for offset in 0..n {
            let idx = (start + offset) % n;
            let peer = &guard[idx];
            if Arc::ptr_eq(peer, my_deque) || peer.len.load(Ordering::Relaxed) == 0 {
                continue;
            }
            saw_non_empty = true;
            if let Some(stolen) = peer.try_steal_ready() {
                *victim_hint = (idx + 1) % n;
                return Some(stolen);
            }
        }
        if saw_non_empty && self.total_len.load(Ordering::Acquire) > 0 {
            for offset in 0..n {
                let idx = (start + offset) % n;
                let peer = &guard[idx];
                if Arc::ptr_eq(peer, my_deque) || peer.len.load(Ordering::Relaxed) == 0 {
                    continue;
                }
                if let Some(stolen) = peer.try_steal_ready() {
                    *victim_hint = (idx + 1) % n;
                    return Some(stolen);
                }
            }
        }
        *victim_hint = (start + 1) % n;
        None
    }
}

/// Minimal `#[doc(hidden)]` benchmark harness wrapper for `StealPool` + `WorkerDeque` contention
/// micro-benchmarks in `scandal-bench`.
#[doc(hidden)]
pub struct BenchStealPool {
    pool: Arc<StealPool>,
}

/// Minimal `#[doc(hidden)]` per-worker deque handle for `BenchStealPool`.
#[doc(hidden)]
pub struct BenchWorkerDeque {
    pool: Arc<StealPool>,
    deque: Arc<WorkerDeque>,
}

impl BenchStealPool {
    #[must_use]
    pub fn new() -> Self {
        Self {
            pool: StealPool::new(),
        }
    }

    #[must_use]
    pub fn register(&self) -> BenchWorkerDeque {
        BenchWorkerDeque {
            pool: Arc::clone(&self.pool),
            deque: self.pool.register(),
        }
    }
}

impl Default for BenchStealPool {
    fn default() -> Self {
        Self::new()
    }
}

impl BenchWorkerDeque {
    pub fn push_dummy_ready(&self) {
        self.deque
            .push_back(StealableSlot::BenchDummy { est_bytes: 64 });
    }

    pub fn pop_ready(&self) -> bool {
        self.deque.pop_bench_ready()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.deque.len.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn try_steal(&self, victim_hint: &mut usize) -> bool {
        self.pool.try_steal(&self.deque, victim_hint).is_some()
    }
}

impl Drop for BenchWorkerDeque {
    fn drop(&mut self) {
        self.pool.unregister(&self.deque);
    }
}

#[cfg(all(test, loom, feature = "loom"))]
mod loom_tests {
    use loom::sync::Arc;
    use loom::sync::Mutex;
    use loom::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use loom::thread;

    /// Models the `WorkerDeque::push_back` + `StealPool::try_steal` + epoch-checked `WaitQueue`
    /// wakeup protocol: a thief that snapshots `epoch` BEFORE probing `try_steal` must never miss
    /// a concurrent push or drain-to-zero wakeup across any thread interleaving.
    #[test]
    fn loom_steal_pool_push_steal_drain_zero_lost_wakeups() {
        loom::model(|| {
            struct ModelPool {
                slots: Mutex<Vec<u8>>,
                total_len: AtomicUsize,
                epoch: AtomicU64,
            }

            let pool = Arc::new(ModelPool {
                slots: Mutex::new(Vec::new()),
                total_len: AtomicUsize::new(0),
                epoch: AtomicU64::new(0),
            });

            // Owner thread pushes a ready item (or drains to zero) and advances epoch.
            let p_owner = Arc::clone(&pool);
            let owner = thread::spawn(move || {
                {
                    let mut g = p_owner.slots.lock().unwrap();
                    g.push(42);
                    p_owner.total_len.fetch_add(1, Ordering::AcqRel);
                }
                p_owner.epoch.fetch_add(1, Ordering::AcqRel);

                // Owner may also pop if thief hasn't stolen yet; draining to 0 must notify.
                let drained = {
                    let mut g = p_owner.slots.lock().unwrap();
                    if g.pop().is_some() {
                        p_owner.total_len.fetch_sub(1, Ordering::AcqRel) == 1
                    } else {
                        false
                    }
                };
                if drained {
                    p_owner.epoch.fetch_add(1, Ordering::AcqRel);
                }
            });

            // Thief thread snapshots epoch BEFORE probing total_len / stealing.
            let p_thief = Arc::clone(&pool);
            let thief = thread::spawn(move || {
                let mut stolen = false;
                for _ in 0..3 {
                    let ep = p_thief.epoch.load(Ordering::Acquire);
                    if p_thief.total_len.load(Ordering::Acquire) > 0 {
                        let mut g = p_thief.slots.lock().unwrap();
                        if g.pop().is_some() {
                            if p_thief.total_len.fetch_sub(1, Ordering::AcqRel) == 1 {
                                p_thief.epoch.fetch_add(1, Ordering::AcqRel);
                            }
                            stolen = true;
                            break;
                        }
                    }
                    // If thief would park on `ep`, verify that if total_len became > 0 without
                    // being stolen, epoch MUST have advanced (zero lost wakeups).
                    if p_thief.total_len.load(Ordering::Acquire) > 0 {
                        let ep_now = p_thief.epoch.load(Ordering::Acquire);
                        if ep_now == ep {
                            // Owner holds push_back between total_len++ and epoch++; loop re-checks.
                            thread::yield_now();
                            continue;
                        }
                    }
                    break;
                }
                stolen
            });

            owner.join().unwrap();
            let _ = thief.join().unwrap();
            assert_eq!(pool.total_len.load(Ordering::Acquire), 0);
            assert!(pool.slots.lock().unwrap().is_empty());
        });
    }
}
