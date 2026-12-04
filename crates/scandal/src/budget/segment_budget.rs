//! Relaxed segment-only `SegmentBudget` with Global Pioneer overshoot & 75% Prefetch gate (`R3`, `R4`, `S0`, `S9`).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use vortex_array::buffer::BufferHandle;

use crate::sync::{WaitQueue, Waiter};

use super::segment_cache::{CacheKey, SegmentCache};

/// Deterministic Global Pioneer rank `(row_start, depth)` (`DESIGN.md` §4.2, `R3`, `S0`).
///
/// Orders active workers lexicographically by `(row_start ASC, depth DESC)` so the worker holding
/// the lowest logical `row_start` — and deepest nested step (e.g., `NeedElements` at `depth=1`
/// ahead of `NeedOffsets` at `depth=0` for the same parent range) — is uniquely elected the
/// Global Pioneer and guaranteed forward progress without deadlock even on tiny budgets (`2 MiB`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct PioneerKey {
    pub row_start: u64,
    pub depth: u16,
    pub worker_id: u32,
}

impl PioneerKey {
    /// Constructs a `PioneerKey` for `(row_start, depth, worker_id)`.
    #[must_use]
    pub const fn new(row_start: u64, depth: u16, worker_id: u32) -> Self {
        Self {
            row_start,
            depth,
            worker_id,
        }
    }

    #[inline]
    const fn sort_tuple(self) -> (u64, u16, u32) {
        // Higher `depth` wins on identical `row_start`, so invert `depth`.
        (self.row_start, u16::MAX - self.depth, self.worker_id)
    }
}

impl Ord for PioneerKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.sort_tuple().cmp(&other.sort_tuple())
    }
}

impl PartialOrd for PioneerKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Acquisition intent against [`SegmentBudget`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum BudgetIntent {
    /// Required demand read by a worker carrying `PioneerKey` (eligible for Global Pioneer overshoot).
    Demand(PioneerKey),
    /// Non-pioneer demand read without an active morsel rank.
    BackgroundDemand,
    /// Speculative prefetch — strictly declined above 75% budget utilization (`R3`).
    Prefetch,
}

/// Outcome of attempting to acquire raw segment bytes from [`SegmentBudget`].
#[derive(Debug)]
pub enum BudgetAcquire {
    /// Permit granted (either within capacity or via Global Pioneer overshoot after cache eviction).
    Granted(SegmentPermit),
    /// Speculative `Prefetch` declined (> 75% utilization or insufficient free bytes).
    Declined,
    /// Demand stalled on `in_use_bytes`; wake via epoch-checked [`Waiter`] when permits release.
    Blocked(Waiter),
}

#[repr(align(128))]
struct PaddedAtomicUsize(AtomicUsize);

impl PaddedAtomicUsize {
    const fn new(v: usize) -> Self {
        Self(AtomicUsize::new(v))
    }
}

struct PioneerRegistry {
    /// Count of active registrations per `PioneerKey` (min key = current Global Pioneer).
    active: BTreeMap<PioneerKey, u32>,
}

struct SegmentBudgetInner {
    capacity_bytes: usize,
    prefetch_ceiling_bytes: usize,
    in_use_bytes: PaddedAtomicUsize,
    external_cached_bytes: PaddedAtomicUsize,
    pioneers: Mutex<PioneerRegistry>,
    cache: SegmentCache,
    queue: WaitQueue,
}

/// Relaxed segment-only memory budget (`DESIGN.md` §0.7, §4.2, `R3`, `R4`, `S0`, `S9`).
///
/// Tracks **only** `in_use_bytes + cached_bytes` for raw segments (no decoded-array upgrade
/// deadlocks):
/// 1. `Prefetch` declines immediately whenever `in_use_bytes + cached_bytes + bytes > 75% * capacity`.
/// 2. Demand evicts LRU `SegmentCache` (`cached_bytes`) on pressure before stalling.
/// 3. The single Global Pioneer (lowest `(row_start, depth)`) evicts all remaining `cached_bytes`
///    and may overshoot `capacity_bytes` so tight budgets (`2 MiB`, 16 workers) never deadlock.
#[derive(Clone)]
pub struct SegmentBudget {
    inner: Arc<SegmentBudgetInner>,
}

impl fmt::Debug for SegmentBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentBudget")
            .field("capacity_bytes", &self.capacity_bytes())
            .field("in_use_bytes", &self.in_use_bytes())
            .field("cached_bytes", &self.cached_bytes())
            .finish()
    }
}

impl SegmentBudget {
    /// Creates a `SegmentBudget` capped at `capacity_bytes` (with single-cached-item cap `capacity_bytes / 4`).
    #[must_use]
    pub fn new(capacity_bytes: usize) -> Self {
        let prefetch_ceiling_bytes = capacity_bytes.saturating_sub(capacity_bytes / 4);
        let max_single_cached = (capacity_bytes / 4).max(4096);
        Self {
            inner: Arc::new(SegmentBudgetInner {
                capacity_bytes,
                prefetch_ceiling_bytes,
                in_use_bytes: PaddedAtomicUsize::new(0),
                external_cached_bytes: PaddedAtomicUsize::new(0),
                pioneers: Mutex::new(PioneerRegistry {
                    active: BTreeMap::new(),
                }),
                cache: SegmentCache::new(max_single_cached),
                queue: WaitQueue::new(),
            }),
        }
    }

    /// Configured soft/hard capacity in bytes.
    #[must_use]
    pub fn capacity_bytes(&self) -> usize {
        self.inner.capacity_bytes
    }

    /// Bytes currently held by active [`SegmentPermit`]s (`in_use_bytes`).
    #[inline]
    #[must_use]
    pub fn in_use_bytes(&self) -> usize {
        self.inner.in_use_bytes.0.load(Ordering::Acquire)
    }

    /// Bytes currently retained in the attached [`SegmentCache`] + external `Held` slices (`cached_bytes`).
    #[inline]
    #[must_use]
    pub fn cached_bytes(&self) -> usize {
        self.inner
            .cache
            .cached_bytes()
            .saturating_add(self.inner.external_cached_bytes.0.load(Ordering::Acquire))
    }

    /// Read-only fast check for whether a speculative `Prefetch` of `bytes` fits below the 75% ceiling
    /// (never mutates atomics or fires wakeup queues!).
    #[inline]
    #[must_use]
    pub fn allows_prefetch(&self, bytes: usize) -> bool {
        self.total_bytes().saturating_add(bytes) <= self.inner.prefetch_ceiling_bytes
    }

    /// Total tracked raw segment bytes (`in_use_bytes + cached_bytes`).
    #[must_use]
    pub fn total_bytes(&self) -> usize {
        self.in_use_bytes().saturating_add(self.cached_bytes())
    }

    /// Accesses the detached LRU [`SegmentCache`] governed by this budget.
    #[must_use]
    pub fn cache(&self) -> &SegmentCache {
        &self.inner.cache
    }

    /// Registers an active worker/morsel rank in the Pioneer set, returning an RAII [`PioneerGuard`].
    #[must_use]
    pub fn register_pioneer(&self, key: PioneerKey) -> PioneerGuard {
        {
            let mut reg = self.inner.pioneers.lock();
            *reg.active.entry(key).or_insert(0) += 1;
        }
        PioneerGuard {
            inner: Arc::clone(&self.inner),
            key,
            released: false,
        }
    }

    /// Returns `true` if `candidate` is currently at or ahead of the Global Pioneer rank.
    #[must_use]
    pub fn is_global_pioneer(&self, candidate: PioneerKey) -> bool {
        let reg = self.inner.pioneers.lock();
        match reg.active.keys().next().copied() {
            Some(min_key) => candidate <= min_key,
            None => true,
        }
    }

    /// Returns the current Global Pioneer key, if any worker is registered.
    #[must_use]
    pub fn current_pioneer(&self) -> Option<PioneerKey> {
        self.inner.pioneers.lock().active.keys().next().copied()
    }

    /// Attempts to reserve `bytes` under `intent`.
    pub fn try_acquire(&self, bytes: usize, intent: BudgetIntent) -> BudgetAcquire {
        if bytes == 0 {
            return BudgetAcquire::Granted(SegmentPermit {
                inner: Arc::clone(&self.inner),
                bytes: 0,
            });
        }

        if matches!(intent, BudgetIntent::Prefetch) {
            let in_use = self.in_use_bytes();
            let cached = self.cached_bytes();
            if in_use
                .saturating_add(cached)
                .saturating_add(bytes)
                > self.inner.prefetch_ceiling_bytes
            {
                return BudgetAcquire::Declined;
            }
            if self.try_reserve_within_cap(bytes, self.inner.prefetch_ceiling_bytes) {
                return BudgetAcquire::Granted(SegmentPermit {
                    inner: Arc::clone(&self.inner),
                    bytes,
                });
            }
            return BudgetAcquire::Declined;
        }

        // Fast path: fits directly alongside current `in_use + cached`.
        if self.try_reserve_within_cap(bytes, self.inner.capacity_bytes) {
            return BudgetAcquire::Granted(SegmentPermit {
                inner: Arc::clone(&self.inner),
                bytes,
            });
        }

        // Slow path 1: evict LRU cached segments if `in_use + bytes <= capacity` (or to clear space for Pioneer).
        let cache_held = self.inner.cache.cached_bytes();
        if cache_held > 0 {
            let needed = self
                .total_bytes()
                .saturating_add(bytes)
                .saturating_sub(self.inner.capacity_bytes);
            let reclaim_target = needed.min(cache_held);
            if reclaim_target > 0 {
                let _ = self.inner.cache.evict_at_least(reclaim_target);
            }
            if self.try_reserve_within_cap(bytes, self.inner.capacity_bytes) {
                return BudgetAcquire::Granted(SegmentPermit {
                    inner: Arc::clone(&self.inner),
                    bytes,
                });
            }
        }

        // Slow path 2: Global Pioneer check — evict ALL cached bytes and allow overshoot (`R3`, `S0`).
        // Snapshot epoch BEFORE reading pioneer/in_use state so concurrent permit drops or pioneer
        // promotions cannot race past our `Waiter`!
        let waiter = self.inner.queue.waiter();

        if self.try_reserve_within_cap(bytes, self.inner.capacity_bytes) {
            return BudgetAcquire::Granted(SegmentPermit {
                inner: Arc::clone(&self.inner),
                bytes,
            });
        }

        if let BudgetIntent::Demand(key) = intent
            && self.is_global_pioneer(key)
        {
            let _ = self.inner.cache.clear();
            self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
            return BudgetAcquire::Granted(SegmentPermit {
                inner: Arc::clone(&self.inner),
                bytes,
            });
        }

        BudgetAcquire::Blocked(waiter)
    }

    /// Unconditionally reserves `bytes` as `in_use_bytes` (e.g., when accounting already-dispatched
    /// Pioneer or `OrderBuffer` segments).
    #[must_use]
    pub fn force_acquire(&self, bytes: usize) -> SegmentPermit {
        if bytes > 0 {
            self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
        }
        SegmentPermit {
            inner: Arc::clone(&self.inner),
            bytes,
        }
    }

    /// Inserts a segment into the detached [`SegmentCache`], enforcing Detach-on-Retain
    /// (`slice_len * 4 < parent_len`) and evicting older LRU entries if `in_use + cached > capacity`.
    pub fn cache_put(&self, key: CacheKey, buffer: BufferHandle, parent_len: usize) {
        let seg_len = buffer.len();
        if seg_len == 0 || seg_len > self.inner.capacity_bytes / 4 {
            return;
        }

        let projected = self.total_bytes().saturating_add(seg_len);
        if projected > self.inner.capacity_bytes {
            let excess = projected - self.inner.capacity_bytes;
            let _ = self.inner.cache.evict_at_least(excess);
        }

        if self.in_use_bytes().saturating_add(seg_len) > self.inner.capacity_bytes {
            return;
        }

        let _ = self.inner.cache.insert_from_parent(key, buffer, parent_len);
    }

    /// Looks up a cached segment by `key` ($O(1)$ LRU promotion).
    #[must_use]
    pub fn cache_get(&self, key: &CacheKey) -> Option<BufferHandle> {
        self.inner.cache.get(key)
    }

    /// Account external `cached_bytes` retained outside `SegmentCache` (e.g., `IoScheduler` `EntryState::Held`),
    /// returning `Some(CachedPermit)` if within budget (after any LRU cache eviction) or `None` if full.
    pub fn try_reserve_cached_external(&self, bytes: usize) -> Option<CachedPermit> {
        if bytes == 0 {
            return Some(CachedPermit {
                inner: Arc::clone(&self.inner),
                bytes: 0,
            });
        }
        if bytes > self.inner.capacity_bytes / 2 {
            return None;
        }

        let total = self.total_bytes().saturating_add(bytes);
        if total > self.inner.capacity_bytes {
            let _ = self
                .inner
                .cache
                .evict_at_least(total - self.inner.capacity_bytes);
        }

        let mut cur_ext = self.inner.external_cached_bytes.0.load(Ordering::Acquire);
        loop {
            let in_use = self.inner.in_use_bytes.0.load(Ordering::Acquire);
            let lru_cached = self.inner.cache.cached_bytes();
            if in_use
                .saturating_add(lru_cached)
                .saturating_add(cur_ext)
                .saturating_add(bytes)
                > self.inner.capacity_bytes
            {
                return None;
            }
            match self.inner.external_cached_bytes.0.compare_exchange_weak(
                cur_ext,
                cur_ext + bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(CachedPermit {
                        inner: Arc::clone(&self.inner),
                        bytes,
                    });
                }
                Err(actual) => cur_ext = actual,
            }
        }
    }

    fn try_reserve_within_cap(&self, bytes: usize, cap: usize) -> bool {
        let mut cur_in_use = self.inner.in_use_bytes.0.load(Ordering::Acquire);
        loop {
            let cached = self.cached_bytes();
            if cur_in_use.saturating_add(cached).saturating_add(bytes) > cap {
                return false;
            }
            match self.inner.in_use_bytes.0.compare_exchange_weak(
                cur_in_use,
                cur_in_use + bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur_in_use = actual,
            }
        }
    }
}

/// RAII registration of an active worker's `(row_start, depth)` rank in [`SegmentBudget`].
///
/// When the current Global Pioneer finishes or advances its rank, dropping/updating wakes blocked
/// workers so the next lowest `(row_start, depth)` worker immediately becomes Pioneer (`S0`).
pub struct PioneerGuard {
    inner: Arc<SegmentBudgetInner>,
    key: PioneerKey,
    released: bool,
}

impl fmt::Debug for PioneerGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PioneerGuard")
            .field("key", &self.key)
            .finish()
    }
}

impl PioneerGuard {
    /// Returns the registered `PioneerKey`.
    #[must_use]
    pub const fn key(&self) -> PioneerKey {
        self.key
    }

    /// Updates this guard's `(row_start, depth)` (e.g., transitioning `NeedOffsets` `depth=0` ->
    /// `NeedElements` `depth=1`, or advancing to the next morsel), waking waiters if Pioneer rank shifted.
    pub fn update(&mut self, next_key: PioneerKey) {
        if self.key == next_key {
            return;
        }
        let pioneer_changed = {
            let mut reg = self.inner.pioneers.lock();
            let old_min = reg.active.keys().next().copied();
            if let Some(count) = reg.active.get_mut(&self.key) {
                if *count <= 1 {
                    let _ = reg.active.remove(&self.key);
                } else {
                    *count -= 1;
                }
            }
            *reg.active.entry(next_key).or_insert(0) += 1;
            self.key = next_key;
            reg.active.keys().next().copied() != old_min
        };
        if pioneer_changed {
            let _ = self.inner.queue.notify_all();
        }
    }
}

impl Drop for PioneerGuard {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let was_pioneer = {
            let mut reg = self.inner.pioneers.lock();
            let old_min = reg.active.keys().next().copied();
            if let Some(count) = reg.active.get_mut(&self.key) {
                if *count <= 1 {
                    let _ = reg.active.remove(&self.key);
                } else {
                    *count -= 1;
                }
            }
            old_min == Some(self.key)
        };
        if was_pioneer {
            let _ = self.inner.queue.notify_all();
        }
    }
}

/// RAII permit accounting `in_use_bytes` in [`SegmentBudget`].
pub struct SegmentPermit {
    inner: Arc<SegmentBudgetInner>,
    bytes: usize,
}

impl fmt::Debug for SegmentPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentPermit")
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl SegmentPermit {
    /// Bytes reserved by this permit.
    #[must_use]
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// Splits `split_bytes` off into an independent `SegmentPermit` without touching atomics.
    pub fn split(&mut self, split_bytes: usize) -> Self {
        let taken = split_bytes.min(self.bytes);
        self.bytes -= taken;
        Self {
            inner: Arc::clone(&self.inner),
            bytes: taken,
        }
    }

    /// Merges `other`'s bytes into `self` without waking waiters prematurely.
    pub fn merge(&mut self, mut other: Self) {
        if Arc::ptr_eq(&self.inner, &other.inner) {
            self.bytes = self.bytes.saturating_add(other.bytes);
            other.bytes = 0;
        }
    }
}

impl Drop for SegmentPermit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.inner
                .in_use_bytes
                .0
                .fetch_sub(self.bytes, Ordering::AcqRel);
            let _ = self.inner.queue.notify_all();
        }
    }
}

/// RAII permit accounting externally held `cached_bytes` (e.g., `IoScheduler` `EntryState::Held`).
pub struct CachedPermit {
    inner: Arc<SegmentBudgetInner>,
    bytes: usize,
}

impl fmt::Debug for CachedPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedPermit")
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl CachedPermit {
    /// Bytes accounted as `cached_bytes`.
    #[must_use]
    pub const fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for CachedPermit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.inner
                .external_cached_bytes
                .0
                .fetch_sub(self.bytes, Ordering::AcqRel);
            let _ = self.inner.queue.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::{Alignment, ByteBuffer};

    use crate::sync::{OrderBuffer, OrderedStep};

    use super::super::segment_cache::{CacheKey, DetachPolicy};
    use super::{BudgetAcquire, BudgetIntent, PioneerKey, SegmentBudget};

    #[test]
    fn prefetch_declines_above_75_percent_and_pioneer_evicts_and_overshoots() {
        let budget = SegmentBudget::new(2 * 1024 * 1024); // 2 MiB

        // Cache 512 KiB (4 * 128 KiB segments).
        for i in 0..4u32 {
            let buf = BufferHandle::new_host(ByteBuffer::zeroed(128 * 1024));
            budget.cache_put(
                CacheKey::segment(1, u64::from(i) * 131_072, 131_072),
                buf,
                128 * 1024,
            );
        }
        assert_eq!(budget.cached_bytes(), 512 * 1024);

        // Hold 1.1 MiB in_use -> total = 1.6 MiB > 75% of 2 MiB (1.5 MiB).
        let _p_worker0 = budget.register_pioneer(PioneerKey::new(0, 0, 0));
        let _p_worker1 = budget.register_pioneer(PioneerKey::new(1000, 0, 1));

        let permit0 = match budget.try_acquire(
            1_150_000,
            BudgetIntent::Demand(PioneerKey::new(0, 0, 0)),
        ) {
            BudgetAcquire::Granted(p) => p,
            other => unreachable!("expected Granted, got {other:?}"),
        };

        // Prefetch MUST decline above 75%.
        assert!(matches!(
            budget.try_acquire(64 * 1024, BudgetIntent::Prefetch),
            BudgetAcquire::Declined
        ));

        // Non-pioneer worker 1 asking for 1.5 MiB blocks cleanly without overshooting.
        let waiter1 = match budget.try_acquire(
            1_500_000,
            BudgetIntent::Demand(PioneerKey::new(1000, 0, 1)),
        ) {
            BudgetAcquire::Blocked(w) => w,
            other => unreachable!("expected Blocked, got {other:?}"),
        };
        assert!(!waiter1.has_advanced());

        // Global Pioneer (worker 0, depth=1) asking for 3 MiB evicts ALL cached_bytes and overshoots!
        let overshoot_permit = match budget.try_acquire(
            3 * 1024 * 1024,
            BudgetIntent::Demand(PioneerKey::new(0, 1, 0)),
        ) {
            BudgetAcquire::Granted(p) => p,
            other => unreachable!("expected Pioneer overshoot Granted, got {other:?}"),
        };
        assert_eq!(budget.cached_bytes(), 0);
        assert!(budget.in_use_bytes() > budget.capacity_bytes());

        drop(overshoot_permit);
        drop(permit0);
        assert!(waiter1.has_advanced());
    }

    #[test]
    fn s9_detach_on_retain_prevents_4000x_slice_pinning() {
        // S9 Gate: 16 MiB coalesced buffer sliced into 4 KiB retained segments (4,096x amplification).
        let parent_len = 16 * 1024 * 1024;
        let slice_len = 4 * 1024;
        assert!(DetachPolicy::should_detach(slice_len, parent_len));

        let coalesced = ByteBuffer::full(0xAB, parent_len);
        let coalesced_ptr_range =
            coalesced.as_ptr().addr()..(coalesced.as_ptr().addr() + parent_len);

        let detached =
            DetachPolicy::slice_host(&coalesced, 4096..(4096 + slice_len), Alignment::new(64), true);
        drop(coalesced);

        // Detached slice MUST point outside the freed 16 MiB parent range and maintain 64B alignment!
        assert!(!coalesced_ptr_range.contains(&detached.as_ptr().addr()));
        assert_eq!(detached.len(), slice_len);
        assert!(detached.is_aligned(Alignment::new(64)));
        assert!(detached.as_slice().iter().all(|&b| b == 0xAB));
    }

    #[test]
    fn s0_tight_2mib_budget_16_workers_row_ordered_chaos() {
        // S0 Gate: Tight 2 MiB SegmentBudget, 16 OS threads executing out-of-order morsels (including
        // oversized 1.5 MiB Pioneer morsels and 0-row pruned morsels) into RowOrdered OrderBuffer.
        const TOTAL_MORSELS: u64 = 128;
        const ROWS_PER_MORSEL: u64 = 100;
        const WORKERS: usize = 16;

        let budget = SegmentBudget::new(2 * 1024 * 1024);
        let order_buf: OrderBuffer<u64> = OrderBuffer::new(TOTAL_MORSELS * ROWS_PER_MORSEL, None);
        let next_morsel = Arc::new(AtomicUsize::new(0));

        std::thread::scope(|s| {
            for worker_id in 0..WORKERS {
                let b = budget.clone();
                let ob = order_buf.clone();
                let claim = Arc::clone(&next_morsel);
                s.spawn(move || {
                    loop {
                        let m = claim.fetch_add(1, Ordering::Relaxed);
                        if m as u64 >= TOTAL_MORSELS {
                            break;
                        }
                        let row_start = (m as u64) * ROWS_PER_MORSEL;
                        let range = row_start..(row_start + ROWS_PER_MORSEL);
                        let guard = ob.guard(range);

                        // Every 5th morsel is 0-I/O pruned (drops SpanGuard directly -> Empty(range)).
                        if m % 5 == 0 {
                            drop(guard);
                            continue;
                        }

                        let key = PioneerKey::new(row_start, 0, worker_id as u32);
                        let _pioneer_reg = b.register_pioneer(key);
                        let req_bytes = if m % 17 == 0 {
                            1_600_000 // > 75% of 2 MiB budget — forces Pioneer coordination!
                        } else {
                            384 * 1024
                        };

                        // Spin-step via epoch-checked Waiter until granted.
                        let permit = loop {
                            match b.try_acquire(req_bytes, BudgetIntent::Demand(key)) {
                                BudgetAcquire::Granted(p) => break p,
                                BudgetAcquire::Blocked(waiter) => {
                                    if !waiter.has_advanced() {
                                        std::thread::yield_now();
                                    }
                                }
                                BudgetAcquire::Declined => unreachable!(),
                            }
                        };

                        // Exercise ListReadState-style depth escalation on Pioneer (depth=1).
                        let elem_key = PioneerKey::new(row_start, 1, worker_id as u32);
                        let elem_permit = loop {
                            match b.try_acquire(64 * 1024, BudgetIntent::Demand(elem_key)) {
                                BudgetAcquire::Granted(p) => break p,
                                BudgetAcquire::Blocked(waiter) => {
                                    if !waiter.has_advanced() {
                                        std::thread::yield_now();
                                    }
                                }
                                BudgetAcquire::Declined => unreachable!(),
                            }
                        };
                        drop(permit); // Drop offsets permit before completing elements (`S4`)!

                        // Populate detached cache opportunistically.
                        let cached_slice =
                            BufferHandle::new_host(ByteBuffer::full(1, 4 * 1024));
                        b.cache_put(
                            CacheKey::segment(1, row_start, 4096),
                            cached_slice,
                            16 * 1024 * 1024,
                        );

                        guard.emit_batch(ROWS_PER_MORSEL, row_start, 0);
                        drop(elem_permit);
                    }
                });
            }

            // Consumer drains RowOrdered batches concurrently, verifying exact monotonic row order & 0 gaps!
            let mut expected_morsels = Vec::new();
            for m in 0..TOTAL_MORSELS {
                if m % 5 != 0 {
                    expected_morsels.push(m * ROWS_PER_MORSEL);
                }
            }

            let mut actual = Vec::with_capacity(expected_morsels.len());
            loop {
                match order_buf.pop_next() {
                    OrderedStep::Batch {
                        range,
                        emitted_rows,
                        payload,
                        ..
                    } => {
                        assert_eq!(range.start, payload);
                        assert_eq!(emitted_rows, ROWS_PER_MORSEL);
                        actual.push(payload);
                    }
                    OrderedStep::Blocked(_) => std::thread::yield_now(),
                    OrderedStep::Done => break,
                }
            }

            assert_eq!(actual, expected_morsels);
        });

        assert_eq!(budget.in_use_bytes(), 0);
        assert!(budget.cached_bytes() <= budget.capacity_bytes());
    }
}
