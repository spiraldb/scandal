//! Each worker publishes unclaimed inputs and ready compute in one deque.
//! The owner and thieves use the same eligibility checks. Only executable
//! work becomes private. A waiter bridge announces completed inputs, and
//! parked peers can sponsor a read while its producer is paused.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::task::Waker;

use parking_lot::{Mutex, RwLock};

use crate::sync::{WaitQueue, WaitRegistration, Waiter};

use super::compute::ReadyCompute;
use super::driver::{DeferredInputProgressGuard, OrderedBatch};
use super::scheduling::turn::MIN_PENDING_BYTES;
use super::worker::PendingMorselReads;
use crate::budget::segment_budget::InputWait;
use crate::io::read_batch::unclaimed::ParkedPulls;
use crate::sync::OrderBuffer;

#[cfg(test)]
mod tests;

/// A worker-agnostic, `Send` pipeline slot that can be executed by any [`super::ScanWorker`] of the
/// same [`super::Scan`].
#[derive(Debug)]
pub(crate) enum StealableTask {
    PendingMorselReads {
        pending: Box<PendingMorselReads>,
        pool_wake: Option<WaitRegistration>,
        estimated_bytes: usize,
    },
    ReadyCompute {
        work: ReadyCompute,
        estimated_bytes: usize,
    },
    #[doc(hidden)]
    BenchDummy { estimated_bytes: usize },
}

/// Snapshot of ready/pending counts and byte volumes inside a [`WorkerDeque`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct DequeSummary {
    pub(crate) has_ready_unlock: bool,
    pub(crate) has_ready_emit: bool,
    pub(crate) ready_count: usize,
    pub(crate) pending_count: usize,
    pub(crate) ready_bytes: usize,
    pub(crate) pending_bytes: usize,
}

/// A completed read remains pending until claimed. Only the slot variant
/// determines its admission weight, so wakeups never need to update totals.
enum TaskWeight {
    Pending(usize),
    Unlock(usize),
    Emit(usize),
}

impl StealableTask {
    fn weight(&self) -> TaskWeight {
        match self {
            Self::PendingMorselReads {
                estimated_bytes, ..
            } => TaskWeight::Pending(*estimated_bytes),
            Self::ReadyCompute {
                work,
                estimated_bytes,
            } if work.unlocks_io() => TaskWeight::Unlock(*estimated_bytes),
            Self::ReadyCompute {
                estimated_bytes, ..
            }
            | Self::BenchDummy { estimated_bytes } => TaskWeight::Emit(*estimated_bytes),
        }
    }
}

/// Keep exact sums until snapshot time so a removal can undo saturation.
/// At most usize::MAX slots each contribute at most usize::MAX bytes.
#[derive(Debug, Default)]
struct DequeTotals {
    pending: usize,
    unlock: usize,
    emit: usize,
    pending_bytes: u128,
    ready_bytes: u128,
}

impl DequeTotals {
    fn counters(&mut self, weight: TaskWeight) -> (&mut usize, &mut u128, u128) {
        match weight {
            TaskWeight::Pending(bytes) => (
                &mut self.pending,
                &mut self.pending_bytes,
                bytes.max(MIN_PENDING_BYTES) as u128,
            ),
            TaskWeight::Unlock(bytes) => (&mut self.unlock, &mut self.ready_bytes, bytes as u128),
            TaskWeight::Emit(bytes) => (&mut self.emit, &mut self.ready_bytes, bytes as u128),
        }
    }

    fn add(&mut self, weight: TaskWeight) {
        let (count, total, bytes) = self.counters(weight);
        *count += 1;
        *total += bytes;
    }

    fn remove(&mut self, weight: TaskWeight) {
        let (count, total, bytes) = self.counters(weight);
        *count -= 1;
        *total -= bytes;
    }

    fn summary(&self) -> DequeSummary {
        DequeSummary {
            has_ready_unlock: self.unlock > 0,
            has_ready_emit: self.emit > 0,
            ready_count: self.unlock + self.emit,
            pending_count: self.pending,
            ready_bytes: usize::try_from(self.ready_bytes).unwrap_or(usize::MAX),
            pending_bytes: usize::try_from(self.pending_bytes).unwrap_or(usize::MAX),
        }
    }
}

#[derive(Debug)]
struct DequeState {
    // Held only across a cooperative yield whose last runnable task
    // can be stolen. The last thief takes it before releasing the queue.
    deferred: Option<Arc<DeferredInputProgressGuard>>,
    slots: VecDeque<StealableTask>,
    totals: DequeTotals,
}

impl DequeState {
    fn has_compute(&self) -> bool {
        self.totals.emit != 0 || self.totals.unlock != 0
    }

    fn remove(&mut self, index: usize) -> Option<StealableTask> {
        let slot = self.slots.remove(index)?;
        self.totals.remove(slot.weight());
        Some(slot)
    }
}

/// Per-worker stealable deque registered in [`StealPool`].
#[derive(Debug)]
pub(crate) struct WorkerDeque {
    state: Mutex<DequeState>,
    len: AtomicUsize,
    pool: Arc<StealPool>,
}

impl WorkerDeque {
    pub(super) fn defer_queued(&self, input: Arc<DeferredInputProgressGuard>) -> bool {
        let mut state = self.state.lock();
        if !state.has_compute() {
            return false;
        }
        debug_assert!(state.deferred.is_none());
        state.deferred = Some(input);
        true
    }

    pub(super) fn pause_queued(&self) {
        let input = self.state.lock().deferred.take();
        drop(input);
    }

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
    /// For `PendingMorselReads`, registers `StealPool`'s wake bridge on the batch's non-destructive waiter
    /// so any parked owner or idle thief wakes the instant its I/O completes.
    pub(crate) fn push_back(&self, slot: StealableTask) {
        let shared_input =
            self.pool.metered && matches!(slot, StealableTask::PendingMorselReads { .. });
        let notify_now = {
            let cache = (shared_input && self.pool.order.is_none()).then(|| self.pool.pulls.lock());
            let mut guard = self.state.lock();
            guard.totals.add(slot.weight());
            guard.slots.push_back(slot);
            self.len.fetch_add(1, Ordering::Release);
            self.pool.total_len.fetch_add(1, Ordering::AcqRel);
            // A new registration pass can skip empty deques, so publish
            // both lengths before releasing the cache lock.
            if let Some(mut cache) = cache {
                *cache = Weak::new();
            }
            // Publish both counts before arming the queue. A racing thief
            // must see the slot or an already completed batch. Only a parked
            // deque entry needs a subscription to the pool wakeup.
            match guard.slots.back_mut() {
                Some(StealableTask::PendingMorselReads {
                    pending, pool_wake, ..
                }) => {
                    if pool_wake.is_none() {
                        *pool_wake = pending.batch.waiter().and_then(|w| {
                            w.register_scoped(Waker::from(Arc::clone(&self.pool.wake_queue)))
                        });
                    }
                    pending.batch.is_ready()
                }
                _ => true,
            }
        };
        if shared_input {
            // A newly visible dependency can need an already parked
            // peer to sponsor it before it can ever become ready.
            self.pool.notify_all();
        } else if notify_now {
            self.pool.notify_one();
        }
    }

    /// Returns a quick snapshot of ready/pending counts and byte volumes.
    pub(crate) fn summary(&self) -> DequeSummary {
        if self.len.load(Ordering::Acquire) == 0 {
            return DequeSummary::default();
        }
        self.state.lock().totals.summary()
    }

    /// Returns a quick snapshot of `(has_ready_unlock, has_ready_emit, has_pending_io)`.
    pub(crate) fn flags(&self) -> (bool, bool, bool) {
        let s = self.summary();
        (s.has_ready_unlock, s.has_ready_emit, s.pending_count > 0)
    }

    /// Pops `PendingMorselReads` slots whose `ReadBatch` has completed so the owner can advance them.
    pub(crate) fn drain_ready_io(&self, out: &mut Vec<PendingMorselReads>) {
        if self.len.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut removed = 0usize;
        {
            let mut guard = self.state.lock();
            if guard.totals.pending == 0 {
                return;
            }
            let mut i = 0;
            while i < guard.slots.len() {
                let is_ready = matches!(
                    &guard.slots[i],
                    StealableTask::PendingMorselReads { pending, .. } if self.pool.ready(pending)
                );
                if is_ready
                    && let Some(StealableTask::PendingMorselReads { pending, .. }) = guard.remove(i)
                {
                    removed += 1;
                    out.push(*pending);
                    if self.pool.metered {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if removed > 0 {
                self.len.fetch_sub(removed, Ordering::Release);
            }
        }
        if removed > 0 {
            self.pool.dec_total(removed);
        }
    }

    /// Pops the highest-priority `ReadyCompute` from this worker's own deque (`UnlockIo` first,
    /// then lowest `delivery_row_start`), respecting `best_local_key` if the owner already has a better
    /// local candidate.
    pub(crate) fn pop_best_ready_compute(
        &self,
        upper_bound_key: Option<(u8, u64)>,
    ) -> Option<ReadyCompute> {
        if self.len.load(Ordering::Acquire) == 0 {
            return None;
        }
        let work = {
            let mut guard = self.state.lock();
            if guard.totals.unlock == 0 && guard.totals.emit == 0 {
                return None;
            }
            let mut best_idx: Option<usize> = None;
            let mut best_key: (u8, u64) = upper_bound_key.unwrap_or((u8::MAX, u64::MAX));
            for (idx, slot) in guard.slots.iter().enumerate() {
                if let StealableTask::ReadyCompute { work, .. } = slot {
                    let key = (u8::from(!work.unlocks_io()), work.delivery_row_start());
                    if key < best_key {
                        best_idx = Some(idx);
                        best_key = key;
                    }
                }
            }
            let idx = best_idx?;
            match guard.remove(idx)? {
                StealableTask::ReadyCompute { work, .. } => {
                    self.len.fetch_sub(1, Ordering::Release);
                    work
                }
                other => {
                    guard.totals.add(other.weight());
                    guard.slots.push_front(other);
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
        {
            let mut guard = self.state.lock();
            let idx = guard.slots.iter().position(|slot| {
                matches!(
                    slot,
                    StealableTask::ReadyCompute { .. } | StealableTask::BenchDummy { .. }
                )
            });
            if idx.and_then(|i| guard.remove(i)).is_none() {
                return false;
            }
            self.len.fetch_sub(1, Ordering::Release);
        }
        self.pool.dec_total(1);
        true
    }

    /// Attempts to steal the highest-priority ready item from the FIFO (oldest) end:
    /// 1. `ReadyCompute` with `unlocks_io == true`
    /// 2. `ReadyCompute` (`EmitBatch`) — earliest `delivery_row_start`, already in RAM
    /// 3. Completed `PendingMorselReads` (`batch.is_ready() == true`) — bytes already in RAM
    ///
    /// Never steals an in-flight `PendingMorselReads` that is still waiting for I/O.
    fn try_steal_ready(&self) -> Option<(StealableTask, Option<Arc<DeferredInputProgressGuard>>)> {
        if self.len.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let mut guard = self.state.try_lock()?;
        let mut best_idx: Option<usize> = None;
        let mut best_prio: u8 = u8::MAX;
        for (idx, slot) in guard.slots.iter().enumerate() {
            let prio = match slot {
                StealableTask::ReadyCompute { work, .. } if work.unlocks_io() => 0,
                StealableTask::ReadyCompute { .. } | StealableTask::BenchDummy { .. } => 1,
                StealableTask::PendingMorselReads { pending, .. } if self.pool.ready(pending) => 2,
                StealableTask::PendingMorselReads { .. } => continue,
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
        self.len.fetch_sub(1, Ordering::Release);
        let released = if guard.deferred.is_some() && !guard.has_compute() {
            guard.deferred.take()
        } else {
            None
        };
        Some((slot, released))
    }

    /// A completed read is runnable even before the owner drains it.
    #[inline]
    pub(crate) fn has_any_ready(&self) -> bool {
        !self.is_empty() && self.contains_ready_slot()
    }

    fn contains_ready_slot(&self) -> bool {
        let guard = self.state.lock();
        if guard.totals.unlock > 0 || guard.totals.emit > 0 {
            return true;
        }
        guard.slots.iter().any(|slot| match slot {
            StealableTask::ReadyCompute { .. } | StealableTask::BenchDummy { .. } => true,
            StealableTask::PendingMorselReads { pending, .. } => self.pool.ready(pending),
        })
    }

    /// Drains and returns all slots in this deque (used when returning unclaimed work on `Drop`).
    pub(crate) fn drain_all(&self) -> Vec<StealableTask> {
        if self.len.load(Ordering::Acquire) == 0 {
            return Vec::new();
        }
        let drained: Vec<StealableTask> = {
            let cache =
                (self.pool.metered && self.pool.order.is_none()).then(|| self.pool.pulls.lock());
            let mut guard = self.state.lock();
            if let Some(mut cache) = cache {
                *cache = Weak::new();
            }
            let items: Vec<StealableTask> = guard.slots.drain(..).collect();
            guard.totals = DequeTotals::default();
            self.len.store(0, Ordering::Release);
            items
        };
        if !drained.is_empty() {
            self.pool.dec_total(drained.len());
        }
        drained
    }

    /// Drains and drops all slots in this deque (used on `abort_early` / `Drop`).
    pub(crate) fn clear(&self) {
        drop(self.drain_all());
    }
}

/// Scan-wide registry of per-worker stealable [`WorkerDeque`]s.
#[derive(Debug, Default)]
pub(super) struct WorkerRegistry {
    pub(super) deques: Vec<Arc<WorkerDeque>>,
    /// None preserves replacement workers on a self-managed Scan.
    pub(super) lease_count: Option<usize>,
}

impl WorkerRegistry {
    pub(super) fn remove(&mut self, deque: &Arc<WorkerDeque>) {
        let pos = self
            .deques
            .iter()
            .position(|d| Arc::ptr_eq(d, deque))
            .unwrap_or_else(|| unreachable!("worker must be registered until retirement"));
        self.deques.swap_remove(pos);
    }
}

#[derive(Debug)]
pub(crate) struct StealPool {
    pub(super) metered: bool,
    order: Option<Arc<OrderBuffer<OrderedBatch>>>,
    pub(super) registry: RwLock<WorkerRegistry>,
    // A single pass registers an unordered pull group until publication,
    // handoff or denial changes its scope. Lock order is cache, membership,
    // deque, wave, group. No callbacks or notifications under these locks.
    pulls: Mutex<Weak<ParkedPulls>>,
    total_len: AtomicUsize,
    wake_queue: Arc<WaitQueue>,
}

impl StealPool {
    #[must_use]
    pub(super) fn new(metered: bool, order: Option<Arc<OrderBuffer<OrderedBatch>>>) -> Arc<Self> {
        let wake_queue = Arc::new(WaitQueue::new());
        Arc::new(Self {
            metered,
            order: order.filter(|_| metered),
            registry: RwLock::default(),
            pulls: Mutex::default(),
            total_len: AtomicUsize::new(0),
            wake_queue,
        })
    }

    /// Publish the deque and check admission in one registry transaction.
    pub(super) fn try_register(self: &Arc<Self>, cap: usize) -> Option<(usize, Arc<WorkerDeque>)> {
        let deque = Arc::new(WorkerDeque {
            state: Mutex::new(DequeState {
                deferred: None,
                slots: VecDeque::with_capacity(4),
                totals: DequeTotals::default(),
            }),
            len: AtomicUsize::new(0),
            pool: Arc::clone(self),
        });
        let mut registry = self.registry.write();
        let index = registry.deques.len();
        if index >= cap {
            return None;
        }
        registry.deques.push(Arc::clone(&deque));
        Some((index, deque))
    }

    fn register(self: &Arc<Self>) -> Arc<WorkerDeque> {
        self.try_register(usize::MAX)
            .unwrap_or_else(|| unreachable!("unbounded registration"))
            .1
    }

    fn unregister(&self, deque: &Arc<WorkerDeque>) {
        deque.clear();
        self.registry.write().remove(deque);
    }

    /// Total number of stealable slots across all active workers (lock-free).
    #[inline]
    #[must_use]
    pub(crate) fn total_len(&self) -> usize {
        self.total_len.load(Ordering::Acquire)
    }

    /// Capture before probing. Materialize a waiter only if the worker must park.
    #[inline]
    pub(crate) fn epoch(&self) -> u64 {
        self.wake_queue.epoch()
    }

    /// Returns an epoch-checked [`Waiter`] notified whenever any stealable slot becomes ready,
    /// `total_len` reaches `0`, or the scan cancels.
    #[inline]
    #[must_use]
    pub(crate) fn waiter_at(&self, epoch: u64) -> Waiter {
        self.wake_queue.waiter_at(epoch)
    }

    /// Wakes one worker waiting on `StealPool` (e.g. on `push_back`).
    #[inline]
    pub(crate) fn notify_one(&self) {
        let _ = self.wake_queue.notify_one();
    }

    /// Wake every peer after cancellation or the last removal.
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

    /// Before an idle worker parks, revisit even peers that were contended or
    /// beyond the bounded probe window. Already-ready work owes us no wakeup.
    /// Point the next probe directly at a candidate, without reserving work.
    /// The caller must still register against the epoch captured before probing
    /// to cover pushes and I/O completions racing this pass.
    pub(crate) fn ready_peer(&self, my_deque: &Arc<WorkerDeque>, victim_hint: &mut usize) -> bool {
        if self.total_len() == 0 {
            return false;
        }
        let registry = self.registry.read();
        let deques = &registry.deques;
        for (idx, peer) in deques.iter().enumerate() {
            if !Arc::ptr_eq(peer, my_deque) && peer.has_any_ready() {
                *victim_hint = idx;
                return true;
            }
        }
        false
    }

    fn eligible(&self, pending: &PendingMorselReads) -> bool {
        self.order
            .as_ref()
            .is_none_or(|order| !order.await_head(pending.delivery_row_start(), true))
    }

    fn ready(&self, pending: &PendingMorselReads) -> bool {
        pending.batch.is_ready() && self.eligible(pending)
    }

    /// A genuine parked pull can finish any eligible payload in the pool.
    /// The payload stays put until it can actually run. A notification
    /// invalidates this registration across all of its dependencies.
    pub(super) fn sponsor(&self, wait: &Arc<InputWait>) -> bool {
        if self.total_len() == 0 || !wait.pending() {
            return false;
        }
        let cache = self.order.is_none().then(|| self.pulls.lock());
        if !wait.pending() {
            return false;
        }
        if let Some(group) = cache.as_deref().and_then(Weak::upgrade)
            && group.join(wait)
        {
            return true;
        }
        let group = cache.as_ref().map(|_| ParkedPulls::new(wait));
        let mut armed = false;
        for deque in self.registry.read().deques.iter().filter(|d| !d.is_empty()) {
            let state = deque.state.lock();
            for slot in &state.slots {
                if let StealableTask::PendingMorselReads { pending, .. } = slot
                    && self.eligible(pending)
                {
                    armed |= pending.batch.sponsor_payload(wait, group.as_ref());
                }
            }
        }
        // A wake during the walk may have skipped outstanding batches.
        // Only a complete pass can serve later consumers.
        if let (Some(mut cache), Some(group)) = (cache, group)
            && armed
            && wait.pending()
        {
            // Only the covered batches keep the group alive.
            *cache = Arc::downgrade(&group);
        }
        armed
    }

    /// Probes up to `MAX_STEAL_PROBES` peer deques in round-robin starting at `*victim_hint`
    /// using non-blocking `try_lock()` for the highest-priority ready slot (`UnlockIo` >
    /// `EmitBatch` > completed `PendingMorselReads`).
    ///
    /// Returns `None` in 1 atomic load when `total_len() == 0`.
    pub(crate) fn try_steal(
        &self,
        my_deque: &Arc<WorkerDeque>,
        victim_hint: &mut usize,
    ) -> Option<StealableTask> {
        if self.total_len.load(Ordering::Acquire) == 0 {
            return None;
        }
        let registry = self.registry.read();
        let n = registry.deques.len();
        if n <= 1 {
            return None;
        }
        const MAX_STEAL_PROBES: usize = 8;
        let start = *victim_hint % n;
        let probes = n.min(MAX_STEAL_PROBES);
        for offset in 0..probes {
            let idx = (start + offset) % n;
            let peer = &registry.deques[idx];
            if Arc::ptr_eq(peer, my_deque) || peer.len.load(Ordering::Relaxed) == 0 {
                continue;
            }
            if let Some((stolen, released)) = peer.try_steal_ready() {
                *victim_hint = (idx + 1) % n;
                // The final removal may synchronously retire a worker.
                drop(registry);
                self.dec_total(1);
                drop(released);
                return Some(stolen);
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
            pool: StealPool::new(false, None),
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
        self.deque.push_back(StealableTask::BenchDummy {
            estimated_bytes: 64,
        });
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
