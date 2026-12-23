//! Reusable cache-line-padded sharded FIFO & singleflight cache primitive with shared byte budgets.
//!
//! Backs [`crate::morsel::CanonicalSlots`] (`raw`, `eval`, `dynamic_conjuncts`, `dict_group_meta`)
//! and [`crate::scan::compute::DictionaryCache`] with lazy shard allocation, drop-outside-lock
//! eviction, and lock-free `OnceLock` singleflight deduplication.

use std::collections::VecDeque;
use std::hash::{BuildHasher, Hash};
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::{Mutex, RwLock};
use rustc_hash::{FxBuildHasher, FxHashMap};

/// Shared byte-budget and retirement state across one or more [`ShardedFifoCache`] tables.
#[derive(Debug)]
pub(crate) struct FifoByteBudget {
    retained_bytes: AtomicUsize,
    budget_bytes: usize,
    closed: AtomicBool,
}

impl FifoByteBudget {
    #[must_use]
    pub(crate) const fn new(budget_bytes: usize) -> Self {
        Self {
            retained_bytes: AtomicUsize::new(0),
            budget_bytes,
            closed: AtomicBool::new(false),
        }
    }

    #[inline]
    #[must_use]
    pub(crate) const fn budget_bytes(&self) -> usize {
        self.budget_bytes
    }

    #[cfg(test)]
    #[inline]
    #[must_use]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.retained_bytes.load(Ordering::Acquire)
    }

    #[inline]
    #[must_use]
    pub(crate) fn over_budget(&self) -> bool {
        self.retained_bytes.load(Ordering::Acquire) > self.budget_bytes
    }

    #[inline]
    pub(crate) fn add_retained(&self, bytes: usize) {
        if bytes > 0 {
            self.retained_bytes.fetch_add(bytes, Ordering::AcqRel);
        }
    }

    #[inline]
    pub(crate) fn sub_retained(&self, bytes: usize) {
        if bytes > 0 {
            self.retained_bytes.fetch_sub(bytes, Ordering::AcqRel);
        }
    }

    #[inline]
    #[must_use]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

/// Entry stored inside a [`ShardedFifoCache`] capable of releasing its accounted byte weight once.
pub(crate) trait TrackedEntry {
    fn take_bytes(&mut self) -> usize;
}

/// Plain value paired with a fixed byte weight for [`ShardedFifoCache`].
#[derive(Debug)]
pub(crate) struct SizedEntry<V> {
    pub(crate) value: V,
    pub(crate) nbytes: usize,
}

impl<V> TrackedEntry for SizedEntry<V> {
    #[inline]
    fn take_bytes(&mut self) -> usize {
        mem::take(&mut self.nbytes)
    }
}

/// Singleflight cell pinning an ABA-preventing key handle `P` alongside a lazy `OnceLock<V>`.
#[derive(Debug)]
pub(crate) struct SingleflightCell<P, V> {
    pub(crate) pin: P,
    value: OnceLock<V>,
    nbytes: AtomicUsize,
    init: Mutex<()>,
}

impl<P, V> TrackedEntry for Arc<SingleflightCell<P, V>> {
    #[inline]
    fn take_bytes(&mut self) -> usize {
        self.nbytes.swap(0, Ordering::AcqRel)
    }
}

#[derive(Debug)]
struct FifoShardState<K, E> {
    map: FxHashMap<K, E>,
    fifo: VecDeque<K>,
}

impl<K, E> Default for FifoShardState<K, E> {
    fn default() -> Self {
        Self {
            map: FxHashMap::default(),
            fifo: VecDeque::new(),
        }
    }
}

#[repr(align(128))]
#[derive(Debug)]
struct FifoShard<K, E> {
    state: RwLock<FifoShardState<K, E>>,
}

impl<K, E> Default for FifoShard<K, E> {
    fn default() -> Self {
        Self {
            state: RwLock::new(FifoShardState::default()),
        }
    }
}

/// Lazily allocated, cache-line-padded sharded FIFO cache with per-shard entry bounds and
/// shared atomic byte-budget eviction.
#[derive(Debug)]
pub(crate) struct ShardedFifoCache<K, E> {
    shards: OnceLock<Box<[FifoShard<K, E>]>>,
    num_shards: usize,
    shard_mask: usize,
    max_entries_per_shard: usize,
    budget: Arc<FifoByteBudget>,
}

impl<K, E> ShardedFifoCache<K, E>
where
    K: Clone + Eq + Hash,
    E: TrackedEntry,
{
    #[must_use]
    pub(crate) fn new(
        num_shards: usize,
        max_entries_per_shard: usize,
        budget: Arc<FifoByteBudget>,
    ) -> Self {
        debug_assert!(num_shards.is_power_of_two());
        Self {
            shards: OnceLock::new(),
            num_shards,
            shard_mask: num_shards - 1,
            max_entries_per_shard,
            budget,
        }
    }

    #[inline]
    fn initialized(&self) -> &[FifoShard<K, E>] {
        self.shards.get().map_or(&[], AsRef::as_ref)
    }

    #[inline]
    fn shards(&self) -> &[FifoShard<K, E>] {
        self.shards
            .get_or_init(|| (0..self.num_shards).map(|_| FifoShard::default()).collect())
    }

    #[inline]
    #[must_use]
    pub(crate) fn shard_for_key(&self, key: &K) -> usize {
        if self.shard_mask == 0 {
            return 0;
        }
        (FxBuildHasher.hash_one(key) as usize) & self.shard_mask
    }

    #[inline]
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.initialized()
            .iter()
            .map(|s| s.state.read().map.len())
            .sum()
    }

    #[inline]
    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.initialized()
            .iter()
            .all(|s| s.state.read().map.is_empty())
    }

    /// Evicts oldest entries across shards starting at `start_shard` until the shared byte
    /// budget is satisfied or this table has no remaining entries.
    pub(crate) fn evict_overflow(&self, start_shard: usize) {
        let shards = self.initialized();
        if shards.is_empty() {
            return;
        }
        for offset in 0..shards.len() {
            if !self.budget.over_budget() {
                return;
            }
            let idx = (start_shard + offset) % shards.len();
            let evicted = {
                let mut guard = shards[idx].state.write();
                let mut batch = Vec::new();
                while self.budget.over_budget() {
                    let Some(victim) = guard.fifo.pop_front() else {
                        break;
                    };
                    if let Some((old_key, mut removed)) = guard.map.remove_entry(&victim) {
                        self.budget.sub_retained(removed.take_bytes());
                        batch.push((old_key, removed));
                    }
                }
                batch
            };
            drop(evicted);
        }
    }

    /// Clears all resident entries, dropping keys and values strictly outside shard locks.
    pub(crate) fn clear(&self) {
        for shard in self.initialized() {
            let old = {
                let mut guard = shard.state.write();
                let mut freed = 0usize;
                for entry in guard.map.values_mut() {
                    freed = freed.saturating_add(entry.take_bytes());
                }
                self.budget.sub_retained(freed);
                mem::take(&mut *guard)
            };
            drop(old);
        }
    }

    /// Closes the shared budget and retires this table without allocating shards if unused.
    pub(crate) fn close(&self) {
        self.budget.close();
        self.shards.get_or_init(Box::default);
        self.clear();
    }
}

impl<K, V> ShardedFifoCache<K, SizedEntry<V>>
where
    K: Clone + Eq + Hash,
{
    #[inline]
    #[must_use]
    pub(crate) fn get_with<R>(
        &self,
        key: &K,
        shard_idx: usize,
        f: impl FnOnce(&V) -> Option<R>,
    ) -> Option<R> {
        let shard = self.initialized().get(shard_idx & self.shard_mask)?;
        let guard = shard.state.read();
        f(&guard.map.get(key)?.value)
    }

    #[inline]
    #[must_use]
    pub(crate) fn get(&self, key: &K, shard_idx: usize) -> Option<V>
    where
        V: Clone,
    {
        self.get_with(key, shard_idx, |v| Some(v.clone()))
    }

    /// Inserts or replaces `(key, value)` with accounted weight `entry_bytes`, dropping any
    /// displaced keys/values outside the shard lock and enforcing per-shard and byte limits.
    pub(crate) fn insert(&self, key: K, value: V, entry_bytes: usize, shard_idx: usize) {
        if entry_bytes > self.budget.budget_bytes() || self.budget.is_closed() {
            return;
        }
        let idx = shard_idx & self.shard_mask;
        let Some(shard) = self.shards().get(idx) else {
            return;
        };
        let displaced = {
            let mut guard = shard.state.write();
            if self.budget.is_closed() {
                return;
            }
            let mut evicted = Vec::new();
            if let Some((old_key, mut old)) = guard.map.remove_entry(&key) {
                self.budget.sub_retained(old.take_bytes());
                guard.fifo.retain(|k| k != &key);
                evicted.push((old_key, old));
            }
            while guard.map.len() >= self.max_entries_per_shard {
                let Some(victim) = guard.fifo.pop_front() else {
                    break;
                };
                if let Some((old_key, mut old)) = guard.map.remove_entry(&victim) {
                    self.budget.sub_retained(old.take_bytes());
                    evicted.push((old_key, old));
                }
            }
            if entry_bytes > 0 {
                self.budget.add_retained(entry_bytes);
                while self.budget.over_budget() {
                    let Some(victim) = guard.fifo.pop_front() else {
                        break;
                    };
                    if let Some((old_key, mut old)) = guard.map.remove_entry(&victim) {
                        self.budget.sub_retained(old.take_bytes());
                        evicted.push((old_key, old));
                    }
                }
            }
            guard.fifo.push_back(key.clone());
            guard.map.insert(
                key,
                SizedEntry {
                    value,
                    nbytes: entry_bytes,
                },
            );
            evicted
        };
        drop(displaced);
        if entry_bytes > 0 && self.budget.over_budget() {
            self.evict_overflow(idx + 1);
        }
    }

    /// Updates an existing matching entry in place, or inserts a fresh zero-weight entry via
    /// `make` with FIFO eviction and drop-outside-lock semantics.
    pub(crate) fn update_or_insert<R>(
        &self,
        key: K,
        shard_idx: usize,
        update: impl FnOnce(&mut V) -> Option<R>,
        make: impl FnOnce() -> (V, R),
    ) -> Option<R> {
        if self.budget.is_closed() {
            return None;
        }
        let idx = shard_idx & self.shard_mask;
        let shard = self.shards().get(idx)?;
        let (result, displaced) = {
            let mut guard = shard.state.write();
            if self.budget.is_closed() {
                return None;
            }
            if let Some(existing) = guard.map.get_mut(&key)
                && let Some(res) = update(&mut existing.value)
            {
                return Some(res);
            }
            let mut evicted = Vec::new();
            while guard.map.len() >= self.max_entries_per_shard {
                let Some(victim) = guard.fifo.pop_front() else {
                    break;
                };
                if let Some((old_key, mut old)) = guard.map.remove_entry(&victim) {
                    self.budget.sub_retained(old.take_bytes());
                    evicted.push((old_key, old));
                }
            }
            let (fresh, res) = make();
            if let Some(mut replaced) = guard.map.insert(
                key.clone(),
                SizedEntry {
                    value: fresh,
                    nbytes: 0,
                },
            ) {
                self.budget.sub_retained(replaced.take_bytes());
                evicted.push((key, replaced));
            } else {
                guard.fifo.push_back(key);
            }
            (res, evicted)
        };
        drop(displaced);
        Some(result)
    }
}

struct SingleflightInitGuard<'a, K: Clone + Eq + Hash, P, V> {
    cache: &'a ShardedFifoCache<K, Arc<SingleflightCell<P, V>>>,
    shard_idx: usize,
    pending: Option<(K, Arc<SingleflightCell<P, V>>)>,
}

impl<K: Clone + Eq + Hash, P, V> SingleflightInitGuard<'_, K, P, V> {
    fn disarm(&mut self) {
        self.pending = None;
    }
}

impl<K: Clone + Eq + Hash, P, V> Drop for SingleflightInitGuard<'_, K, P, V> {
    fn drop(&mut self) {
        let Some((key, cell)) = self.pending.take() else {
            return;
        };
        let removed = {
            let mut guard = self.cache.shards()[self.shard_idx].state.write();
            if guard.map.get(&key).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
                guard.fifo.retain(|k| *k != key);
                guard.map.remove(&key)
            } else {
                None
            }
        };
        drop(removed);
        drop(cell);
    }
}

impl<K, P, V> ShardedFifoCache<K, Arc<SingleflightCell<P, V>>>
where
    K: Clone + Eq + Hash,
    V: Clone,
{
    fn refresh_cell_bytes(
        &self,
        shard_idx: usize,
        key: &K,
        cell: &Arc<SingleflightCell<P, V>>,
        current: usize,
    ) -> bool {
        let prev = cell.nbytes.load(Ordering::Acquire);
        if prev == 0 || current <= prev {
            return false;
        }
        let over_budget = {
            let guard = self.shards()[shard_idx].state.read();
            if guard.map.get(key).is_some_and(|c| Arc::ptr_eq(c, cell)) {
                let mut observed = cell.nbytes.load(Ordering::Acquire);
                loop {
                    if observed == 0 || current <= observed {
                        break false;
                    }
                    match cell.nbytes.compare_exchange_weak(
                        observed,
                        current,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            self.budget.add_retained(current - observed);
                            break self.budget.over_budget();
                        }
                        Err(actual) => observed = actual,
                    }
                }
            } else {
                false
            }
        };
        if over_budget {
            self.evict_overflow(shard_idx);
        }
        self.budget.over_budget()
    }

    /// Singleflight lookup/initialization with ABA pin validation, panic/error cleanup,
    /// optional dynamic growth refresh on hits, and shared byte-budget eviction.
    ///
    /// Returns `(value, still_over_budget)` so multi-table owners can evict sibling tables if
    /// needed after this table finishes evicting.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn get_or_try_init_singleflight<E>(
        &self,
        key: K,
        shard_idx: usize,
        matches_pin: impl Fn(&P) -> bool,
        make_pin: impl FnOnce() -> P,
        init: impl FnOnce() -> Result<V, E>,
        size_of: impl FnOnce(&V) -> usize,
        refresh_size: Option<fn(&V) -> Option<usize>>,
    ) -> Result<(V, bool), E> {
        let idx = shard_idx & self.shard_mask;
        let Some(shard) = self.shards().get(idx) else {
            return Ok((init()?, false));
        };
        let fast = shard
            .state
            .read()
            .map
            .get(&key)
            .filter(|c| matches_pin(&c.pin))
            .cloned();
        let cell = match fast {
            Some(existing) => existing,
            None => {
                let mut evicted = Vec::new();
                let inserted = {
                    let mut guard = shard.state.write();
                    if self.budget.is_closed() {
                        drop(guard);
                        return Ok((init()?, false));
                    }
                    if let Some(existing) = guard.map.get(&key).filter(|c| matches_pin(&c.pin)) {
                        Arc::clone(existing)
                    } else {
                        while guard.map.len() >= self.max_entries_per_shard {
                            let Some(old_key) = guard.fifo.pop_front() else {
                                break;
                            };
                            if let Some((k, mut removed)) = guard.map.remove_entry(&old_key) {
                                self.budget.sub_retained(removed.take_bytes());
                                evicted.push((k, removed));
                            }
                        }
                        let fresh = Arc::new(SingleflightCell {
                            pin: make_pin(),
                            value: OnceLock::new(),
                            nbytes: AtomicUsize::new(0),
                            init: Mutex::new(()),
                        });
                        if let Some(mut replaced) =
                            guard.map.insert(key.clone(), Arc::clone(&fresh))
                        {
                            self.budget.sub_retained(replaced.take_bytes());
                            evicted.push((key.clone(), replaced));
                        } else {
                            guard.fifo.push_back(key.clone());
                        }
                        fresh
                    }
                };
                drop(evicted);
                inserted
            }
        };

        let on_hit = |existing: &V| {
            let cloned = existing.clone();
            let still_over = refresh_size
                .and_then(|f| f(&cloned))
                .is_some_and(|current| self.refresh_cell_bytes(idx, &key, &cell, current));
            (cloned, still_over)
        };
        if let Some(existing) = cell.value.get() {
            return Ok(on_hit(existing));
        }

        let mut cleanup = SingleflightInitGuard {
            cache: self,
            shard_idx: idx,
            pending: None,
        };
        let _guard = cell.init.lock();
        if let Some(existing) = cell.value.get() {
            return Ok(on_hit(existing));
        }
        cleanup.pending = Some((key.clone(), Arc::clone(&cell)));
        let value = init()?;
        let _ = cell.value.set(value.clone());
        let entry_bytes = size_of(&value);
        cleanup.disarm();

        let mut still_over = false;
        if entry_bytes > self.budget.budget_bytes() {
            let removed = {
                let mut guard = shard.state.write();
                if guard.map.get(&key).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
                    guard.fifo.retain(|k| *k != key);
                    guard.map.remove(&key)
                } else {
                    None
                }
            };
            drop(removed);
        } else {
            let accounted = {
                let guard = shard.state.read();
                if guard.map.get(&key).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
                    cell.nbytes.store(entry_bytes, Ordering::Release);
                    self.budget.add_retained(entry_bytes);
                    true
                } else {
                    false
                }
            };
            if accounted && self.budget.over_budget() {
                self.evict_overflow(idx);
                still_over = self.budget.over_budget();
            }
        }
        Ok((value, still_over))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_byte_cache_on_shared_budget_survives_over_budget_insert() {
        let budget = Arc::new(FifoByteBudget::new(64));
        let zero_weight: ShardedFifoCache<u64, SizedEntry<u64>> =
            ShardedFifoCache::new(1, 8, Arc::clone(&budget));
        zero_weight.insert(1, 10, 0, 0);
        // Simulate another table on the same budget transiently exceeding budget_bytes.
        budget.add_retained(128);
        assert!(budget.over_budget());
        zero_weight.insert(2, 20, 0, 0);
        assert_eq!(zero_weight.get(&1, 0), Some(10));
        assert_eq!(zero_weight.get(&2, 0), Some(20));
    }
}
