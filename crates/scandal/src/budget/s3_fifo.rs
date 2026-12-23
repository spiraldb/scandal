//! [S3-FIFO](https://www.pdl.cmu.edu/PDL-FTP/Storage/FIFOqueues-SOSP23_abs.shtml) is a cache
//! eviction algorithm with three FIFO queues (Small, Main and Ghost). It works with local
//! and remote data and has no dependency on Amazon S3.
//!
//! Implements the S3-FIFO eviction algorithm (Yang et al., SOSP '23) augmented with a **Pinned Tier**
//! for index/dictionary metadata (`Footer`, `ZoneMap`, `Bloom`, `DictValues`):
//! - **Pinned Tier (`CacheTier::Pinned`)**: Holds hot structural metadata (`Footer`, `ZoneMap`,
//!   `Bloom`, `DictValues`) up to a configurable reserve (`pinned_cap_bytes`) that is **immune to
//!   cold payload eviction** — one-hit-wonder point-lookup waves can never evict hot index or
//!   dictionary pages!
//! - **Small FIFO (`10%` of unpinned capacity)**: Admits newly fetched `CacheTier::Data` segments
//!   with 2-bit `freq = 0`. If `freq > 0` upon reaching the tail of Small, promotes to Main (`freq = 0`);
//!   otherwise evicts to the compact Ghost FIFO (`0` value bytes retained).
//! - **Main FIFO (`90%` of unpinned capacity)**: Re-inserts tail entries with `freq > 0` while
//!   decrementing `freq = freq - 1` (clock-style second chance); evicts when `freq == 0`.
//! - **Ghost FIFO**: Tracks recently evicted Small keys (`<= max_ghost_entries`). A hit in Ghost
//!   admits the re-fetched item **directly into Main**, rescuing Zipfian warm keys that missed a
//!   second access inside the small 10% window!

use std::collections::VecDeque;
use std::fmt;
use std::hash::{BuildHasher, Hash};

use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};

use hashbrown::{Equivalent, HashMap};
use parking_lot::RwLock;
use rustc_hash::{FxBuildHasher, FxHashSet};

use super::segment_budget::{Reclaimable, SegmentBudget};
use smallvec::SmallVec;
use std::sync::Arc;

// Retired values can own backing grants whose destructors wake a driver.
// Keep them in the caller until all shard locks have been released.
type Retired<V> = SmallVec<[V; 2]>;

/// Tier classification protecting structural/dictionary metadata from cold data-page churn.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum CacheTier {
    /// Regular data/payload segment admitted through scan-resistant Small -> Main S3-FIFO.
    #[default]
    Data,
    /// Structural index or dictionary segment (`Footer`, `ZoneMap`, `Bloom`, `DictValues`)
    /// protected inside the pinned reserve so cold point-lookup floods never evict it.
    Pinned(PinnedKind),
}

/// Sub-kind of structural segment stored in the pinned reserve tier.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum PinnedKind {
    Footer,
    ZoneMap,
    Bloom,
    DictValues,
}

/// Telemetry snapshot for [`S3FifoCache`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct S3FifoStats {
    pub hits: u64,
    pub misses: u64,
    pub ghost_hits: u64,
    pub promotions_to_main: u64,
    pub small_evictions: u64,
    pub main_evictions: u64,
    pub pinned_bytes: usize,
    pub small_bytes: usize,
    pub main_bytes: usize,
    pub ghost_len: usize,
}

impl S3FifoStats {
    /// Returns the observed cache hit ratio in `[0.0, 1.0]`.
    #[must_use]
    pub fn hit_rate(&self) -> f64 {
        let total = self.hits.saturating_add(self.misses);
        if total == 0 {
            0.0
        } else {
            (self.hits as f64) / (total as f64)
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum ResidentLoc {
    Pinned,
    Small,
    Main,
}

struct ResidentEntry<V> {
    value: V,
    weight_bytes: usize,
    loc: ResidentLoc,
    /// 2-bit saturating frequency counter (`0..=3`), incremented on `get` and decremented on Main clock sweep.
    freq: AtomicU8,
}

impl<V> ResidentEntry<V> {
    #[inline]
    fn bump_freq(&self) {
        if self.freq.load(Ordering::Relaxed) < 3 {
            let _ = self
                .freq
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |f| {
                    (f < 3).then_some(f + 1)
                });
        }
    }
}

struct S3FifoShardState<K, V> {
    data_cap_bytes: usize,
    small_target_bytes: usize,
    pinned_cap_bytes: usize,
    max_ghost_entries: usize,

    entries: HashMap<K, ResidentEntry<V>, FxBuildHasher>,
    pinned_fifo: VecDeque<K>,
    small_fifo: VecDeque<K>,
    main_fifo: VecDeque<K>,
    ghost_fifo: VecDeque<K>,
    ghost_set: FxHashSet<K>,

    pinned_bytes: usize,
    small_bytes: usize,
    main_bytes: usize,

    hits: AtomicU64,
    misses: AtomicU64,
    ghost_hits: u64,
    promotions_to_main: u64,
    small_evictions: u64,
    main_evictions: u64,
}

impl<K: Clone + Eq + Hash, V: Clone> S3FifoShardState<K, V> {
    fn new(data_cap_bytes: usize, pinned_cap_bytes: usize, max_ghost_entries: usize) -> Self {
        // S3-FIFO canonical split: 10% Small probationary FIFO, 90% Main protected FIFO.
        let small_target_bytes = (data_cap_bytes / 10).max(1);
        Self {
            data_cap_bytes,
            small_target_bytes,
            pinned_cap_bytes,
            max_ghost_entries: max_ghost_entries.max(64),
            entries: HashMap::with_hasher(FxBuildHasher),
            pinned_fifo: VecDeque::new(),
            small_fifo: VecDeque::new(),
            main_fifo: VecDeque::new(),
            ghost_fifo: VecDeque::new(),
            ghost_set: FxHashSet::default(),
            pinned_bytes: 0,
            small_bytes: 0,
            main_bytes: 0,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            ghost_hits: 0,
            promotions_to_main: 0,
            small_evictions: 0,
            main_evictions: 0,
        }
    }

    #[inline]
    fn resident_bytes(&self) -> usize {
        self.pinned_bytes
            .saturating_add(self.small_bytes)
            .saturating_add(self.main_bytes)
    }

    fn get<Q>(&self, key: &Q) -> Option<V>
    where
        Q: Hash + Equivalent<K> + ?Sized,
    {
        if let Some(entry) = self.entries.get(key) {
            entry.bump_freq();
            self.hits.fetch_add(1, Ordering::Relaxed);
            Some(entry.value.clone())
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        Q: Hash + Equivalent<K> + ?Sized,
    {
        let entry = self.entries.remove(key)?;
        match entry.loc {
            ResidentLoc::Pinned => {
                self.pinned_bytes = self.pinned_bytes.saturating_sub(entry.weight_bytes);
                self.pinned_fifo.retain(|k| !key.equivalent(k));
            }
            ResidentLoc::Small => {
                self.small_bytes = self.small_bytes.saturating_sub(entry.weight_bytes);
                self.small_fifo.retain(|k| !key.equivalent(k));
            }
            ResidentLoc::Main => {
                self.main_bytes = self.main_bytes.saturating_sub(entry.weight_bytes);
                self.main_fifo.retain(|k| !key.equivalent(k));
            }
        }
        Some(entry.value)
    }

    fn contains(&self, key: &K) -> bool {
        self.entries.contains_key(key)
    }

    fn get_if_present(&self, key: &K, min_weight: usize) -> Option<V> {
        let entry = self.entries.get(key)?;
        if entry.weight_bytes < min_weight {
            return None;
        }
        entry.bump_freq();
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(entry.value.clone())
    }

    fn insert(
        &mut self,
        key: K,
        value: V,
        weight_bytes: usize,
        tier: CacheTier,
        retired: &mut Retired<V>,
    ) -> bool {
        let weight = weight_bytes.max(1);

        // Update in place if already resident.
        if let Some(existing) = self.entries.get_mut(&key) {
            let old_w = existing.weight_bytes;
            let loc = existing.loc;
            let capacity = match loc {
                ResidentLoc::Pinned => self.pinned_cap_bytes,
                _ => self.data_cap_bytes,
            };
            if weight > capacity {
                retired.push(value);
                return false;
            }
            retired.push(std::mem::replace(&mut existing.value, value));
            existing.weight_bytes = weight;
            existing.bump_freq();
            match loc {
                ResidentLoc::Pinned => {
                    self.pinned_bytes = self
                        .pinned_bytes
                        .saturating_sub(old_w)
                        .saturating_add(weight);
                    self.evict_pinned_if_needed(retired);
                }
                ResidentLoc::Small => {
                    self.small_bytes = self
                        .small_bytes
                        .saturating_sub(old_w)
                        .saturating_add(weight);
                    self.evict_data_if_needed(retired);
                }
                ResidentLoc::Main => {
                    self.main_bytes = self.main_bytes.saturating_sub(old_w).saturating_add(weight);
                    self.evict_data_if_needed(retired);
                }
            }
            return true;
        }

        match tier {
            CacheTier::Pinned(_) => {
                if self.pinned_cap_bytes > 0 && weight <= self.pinned_cap_bytes {
                    while self.pinned_bytes.saturating_add(weight) > self.pinned_cap_bytes {
                        if !self.evict_one_pinned(retired) {
                            break;
                        }
                    }
                    self.pinned_bytes = self.pinned_bytes.saturating_add(weight);
                    self.pinned_fifo.push_back(key.clone());
                    self.entries.insert(
                        key,
                        ResidentEntry {
                            value,
                            weight_bytes: weight,
                            loc: ResidentLoc::Pinned,
                            freq: AtomicU8::new(1),
                        },
                    );
                    return true;
                }
                self.admit_data(key, value, weight, true, retired)
            }
            CacheTier::Data => {
                let ghost = self.ghost_set.contains(&key);
                if ghost && weight <= self.data_cap_bytes {
                    self.ghost_set.remove(&key);
                    self.ghost_hits += 1;
                }
                self.admit_data(key, value, weight, ghost, retired)
            }
        }
    }

    fn admit_data(
        &mut self,
        key: K,
        value: V,
        weight: usize,
        main: bool,
        retired: &mut Retired<V>,
    ) -> bool {
        if weight > self.data_cap_bytes {
            retired.push(value);
            return false;
        }
        self.evict_before_admit(weight, retired);
        let loc = if main {
            self.main_bytes += weight;
            self.main_fifo.push_back(key.clone());
            ResidentLoc::Main
        } else {
            self.small_bytes += weight;
            self.small_fifo.push_back(key.clone());
            ResidentLoc::Small
        };
        self.entries.insert(
            key,
            ResidentEntry {
                value,
                weight_bytes: weight,
                loc,
                freq: AtomicU8::new(0),
            },
        );
        true
    }

    fn evict_before_admit(&mut self, incoming_weight: usize, retired: &mut Retired<V>) {
        while self
            .small_bytes
            .saturating_add(self.main_bytes)
            .saturating_add(incoming_weight)
            > self.data_cap_bytes
        {
            if !self.evict_one_data(retired) {
                break;
            }
        }
    }

    fn evict_data_if_needed(&mut self, retired: &mut Retired<V>) {
        while self.small_bytes.saturating_add(self.main_bytes) > self.data_cap_bytes {
            if !self.evict_one_data(retired) {
                break;
            }
        }
    }

    fn evict_one_data(&mut self, retired: &mut Retired<V>) -> bool {
        if (self.small_bytes >= self.small_target_bytes || self.main_fifo.is_empty())
            && self.evict_from_small(retired)
        {
            return true;
        }
        self.evict_from_main(retired) || self.evict_from_small(retired)
    }

    fn evict_from_small(&mut self, retired: &mut Retired<V>) -> bool {
        while let Some(k) = self.small_fifo.pop_front() {
            let Some(entry) = self.entries.get_mut(&k) else {
                continue;
            };
            if entry.loc != ResidentLoc::Small {
                continue;
            }
            self.small_bytes = self.small_bytes.saturating_sub(entry.weight_bytes);
            if *entry.freq.get_mut() > 0 {
                // Accessed at least once while in Small -> promote to Main with freq reset to 0!
                entry.loc = ResidentLoc::Main;
                *entry.freq.get_mut() = 0;
                self.main_bytes = self.main_bytes.saturating_add(entry.weight_bytes);
                self.promotions_to_main += 1;
                self.main_fifo.push_back(k);
                // Promotion kept total bytes unchanged; if Main now overflows, evict from Main.
                if self.small_bytes.saturating_add(self.main_bytes) > self.data_cap_bytes {
                    return self.evict_from_main(retired);
                }
                return true;
            }
            // Cold one-hit-wonder (`freq == 0`) -> evict immediately and record key in Ghost!
            if let Some(entry) = self.entries.remove(&k) {
                retired.push(entry.value);
            }
            self.small_evictions += 1;
            self.record_ghost(k);
            return true;
        }
        false
    }

    fn evict_from_main(&mut self, retired: &mut Retired<V>) -> bool {
        while let Some(k) = self.main_fifo.pop_front() {
            let Some(entry) = self.entries.get_mut(&k) else {
                continue;
            };
            if entry.loc != ResidentLoc::Main {
                continue;
            }
            if *entry.freq.get_mut() > 0 {
                // Second-chance reinsertion at tail of Main with decremented frequency!
                *entry.freq.get_mut() -= 1;
                self.main_fifo.push_back(k);
                continue;
            }
            self.main_bytes = self.main_bytes.saturating_sub(entry.weight_bytes);
            if let Some(entry) = self.entries.remove(&k) {
                retired.push(entry.value);
            }
            self.main_evictions += 1;
            return true;
        }
        false
    }

    fn record_ghost(&mut self, key: K) {
        if self.ghost_set.insert(key.clone()) {
            self.ghost_fifo.push_back(key);
        }
        while self.ghost_fifo.len() > self.max_ghost_entries {
            if let Some(oldest) = self.ghost_fifo.pop_front() {
                self.ghost_set.remove(&oldest);
            }
        }
    }

    fn evict_pinned_if_needed(&mut self, retired: &mut Retired<V>) {
        while self.pinned_bytes > self.pinned_cap_bytes {
            if !self.evict_one_pinned(retired) {
                break;
            }
        }
    }

    fn evict_one_pinned(&mut self, retired: &mut Retired<V>) -> bool {
        while let Some(k) = self.pinned_fifo.pop_front() {
            let Some(entry) = self.entries.get_mut(&k) else {
                continue;
            };
            if entry.loc != ResidentLoc::Pinned {
                continue;
            }
            if *entry.freq.get_mut() > 1 {
                *entry.freq.get_mut() -= 1;
                self.pinned_fifo.push_back(k);
                continue;
            }
            self.pinned_bytes = self.pinned_bytes.saturating_sub(entry.weight_bytes);
            if let Some(entry) = self.entries.remove(&k) {
                retired.push(entry.value);
            }
            return true;
        }
        false
    }

    fn evict_up_to(
        &mut self,
        target_bytes: usize,
        pinned: bool,
        retired: &mut Retired<V>,
    ) -> usize {
        if target_bytes == 0 || self.resident_bytes() == 0 {
            return 0;
        }
        let start = self.resident_bytes();
        while start.saturating_sub(self.resident_bytes()) < target_bytes {
            let progress = if pinned {
                self.evict_one_pinned(retired)
            } else {
                self.evict_one_data(retired)
            };
            if !progress {
                break;
            }
        }
        start.saturating_sub(self.resident_bytes())
    }

    fn clear(&mut self, retired: &mut Retired<V>) -> usize {
        let reclaimed = self.resident_bytes();
        retired.extend(self.entries.drain().map(|(_, entry)| entry.value));
        self.pinned_fifo.clear();
        self.small_fifo.clear();
        self.main_fifo.clear();
        self.ghost_fifo.clear();
        self.ghost_set.clear();
        self.pinned_bytes = 0;
        self.small_bytes = 0;
        self.main_bytes = 0;
        reclaimed
    }

    fn stats(&self) -> S3FifoStats {
        S3FifoStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            ghost_hits: self.ghost_hits,
            promotions_to_main: self.promotions_to_main,
            small_evictions: self.small_evictions,
            main_evictions: self.main_evictions,
            pinned_bytes: self.pinned_bytes,
            small_bytes: self.small_bytes,
            main_bytes: self.main_bytes,
            ghost_len: self.ghost_set.len(),
        }
    }
}

#[repr(align(64))]
struct S3FifoShard<K, V> {
    state: RwLock<S3FifoShardState<K, V>>,
}

/// Thread-safe sharded cache using the S3-FIFO eviction algorithm.
///
/// The cache is independent of the storage backend. It requires no Amazon S3 service or SDK.
/// A separate pinned tier reserves space for metadata and dictionaries.
///
/// Designed for `RandomProbe` and point-lookup workloads where hot index/dictionary pages and
/// Zipfian working-set data segments must survive interleaved cold scan/point-probe bursts.
///
/// Weights limit index residency. Values that own allocations must carry
/// their grants through eviction and through any clones returned to clients.
pub struct S3FifoCache<K, V> {
    shards: Box<[S3FifoShard<K, V>]>,
    budget: Option<SegmentBudget>,
    shard_mask: usize,
    eviction_cursor: AtomicUsize,
    data_cap_bytes: usize,
    pinned_cap_bytes: usize,
}

impl<K, V> Drop for S3FifoCache<K, V> {
    fn drop(&mut self) {
        // The weak pressure index can no longer see these entries.
        // Protect the entire drain, including inline refund callbacks.
        let _refunds = self
            .budget
            .as_ref()
            .and_then(SegmentBudget::input_progress_guard);
        drop(std::mem::take(&mut self.shards));
    }
}

impl<K: fmt::Debug, V> fmt::Debug for S3FifoCache<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3FifoCache")
            .field("shards", &self.shards.len())
            .field("data_cap_bytes", &self.data_cap_bytes)
            .field("pinned_cap_bytes", &self.pinned_cap_bytes)
            .finish()
    }
}

impl<K: Clone + Eq + Hash, V: Clone> S3FifoCache<K, V> {
    /// Creates an `S3FifoCache` with `data_cap_bytes` for Small+Main data segments and
    /// `pinned_cap_bytes` reserved exclusively for [`CacheTier::Pinned`] metadata/dictionaries.
    ///
    /// Accept entries up to either tier's full capacity. With known block
    /// sizes use [Self::new_for_block_size] for parallel admission.
    #[must_use]
    pub fn new(data_cap_bytes: usize, pinned_cap_bytes: usize) -> Self {
        const MIN_SHARD_FLOOR: usize = 4 * 1024 * 1024;
        let min_non_zero = match (data_cap_bytes, pinned_cap_bytes) {
            (0, 0) => 0,
            (0, p) => p,
            (d, 0) => d,
            (d, p) => d.min(p),
        };
        let count = (min_non_zero / MIN_SHARD_FLOOR).clamp(1, 64);
        let shards_pow2 = 1 << count.ilog2();
        Self::with_shards(data_cap_bytes, pinned_cap_bytes, shards_pow2, 4_096)
    }

    /// Creates an `S3FifoCache` sized for fixed-size blocks (`block_size_bytes`, e.g. `256 KiB`),
    /// choosing a power-of-two shard count (`1..=64`) for eight blocks per shard when capacity allows.
    #[must_use]
    pub fn new_for_block_size(
        data_cap_bytes: usize,
        pinned_cap_bytes: usize,
        block_size_bytes: usize,
    ) -> Self {
        let blk = block_size_bytes.max(1);
        let total = data_cap_bytes.saturating_add(pinned_cap_bytes);
        let min_per_shard = blk.saturating_mul(8).max(256 * 1024);
        let mut count = (total / min_per_shard).clamp(1, 64);
        for capacity in [data_cap_bytes, pinned_cap_bytes] {
            if capacity != 0 {
                count = count.min((capacity / blk).max(1));
            }
        }
        let shards_pow2 = 1 << count.ilog2();
        Self::with_shards(data_cap_bytes, pinned_cap_bytes, shards_pow2, 4_096)
    }

    /// Returns `true` when both data and pinned cache capacities are zero (disabled / uncached mode).
    #[inline]
    #[must_use]
    pub const fn is_disabled(&self) -> bool {
        self.data_cap_bytes == 0 && self.pinned_cap_bytes == 0
    }

    /// Creates a power-of-two sharded `S3FifoCache` for low-contention concurrent point-probing.
    #[must_use]
    pub fn with_shards(
        data_cap_bytes: usize,
        pinned_cap_bytes: usize,
        num_shards: usize,
        max_ghost_entries: usize,
    ) -> Self {
        let shards_pow2 = num_shards.clamp(1, 64).next_power_of_two();
        // Distribute each byte once, even when a tiny tier gets
        // fewer bytes than there are shards.
        let share = |capacity: usize, index: usize| {
            capacity / shards_pow2 + usize::from(index < capacity % shards_pow2)
        };
        let per_shard_ghost = (max_ghost_entries / shards_pow2).max(64);
        let shards = (0..shards_pow2)
            .map(|index| S3FifoShard {
                state: RwLock::new(S3FifoShardState::new(
                    share(data_cap_bytes, index),
                    share(pinned_cap_bytes, index),
                    per_shard_ghost,
                )),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            budget: None,
            shard_mask: shards_pow2 - 1,
            eviction_cursor: AtomicUsize::new(0),
            data_cap_bytes,
            pinned_cap_bytes,
        }
    }

    #[inline]
    fn shard_idx<Q: Hash + ?Sized>(&self, key: &Q) -> usize {
        if self.shard_mask == 0 {
            return 0;
        }
        let h = FxBuildHasher.hash_one(key);
        crate::sync::shard_index(h, self.shard_mask)
    }

    /// Looks up a resident entry in its owning shard.
    #[must_use]
    pub fn get(&self, key: &K) -> Option<V> {
        self.get_equivalent(key)
    }

    /// Looks up a resident entry using a borrowed key equivalent to `K`.
    #[must_use]
    pub fn get_equivalent<Q>(&self, key: &Q) -> Option<V>
    where
        Q: Hash + Equivalent<K> + ?Sized,
    {
        self.shards[self.shard_idx(key)].state.read().get(key)
    }

    /// Removes and returns a resident entry using a borrowed key equivalent to `K`.
    pub fn remove_equivalent<Q>(&self, key: &Q) -> Option<V>
    where
        Q: Hash + Equivalent<K> + ?Sized,
    {
        let _refunds = self
            .budget
            .as_ref()
            .and_then(SegmentBudget::input_progress_guard);
        self.shards[self.shard_idx(key)].state.write().remove(key)
    }

    /// Inserts or replaces `(key, value)` and returns the previously resident value, if any.
    pub fn replace(&self, key: K, value: V, weight_bytes: usize, tier: CacheTier) -> Option<V> {
        if self.is_disabled() {
            return None;
        }
        let _refunds = self
            .budget
            .as_ref()
            .and_then(SegmentBudget::input_progress_guard);
        let mut retired = Retired::new();
        let prev = {
            let mut guard = self.shards[self.shard_idx(&key)].state.write();
            let prev = guard.entries.get(&key).map(|e| e.value.clone());
            guard
                .insert(key, value, weight_bytes, tier, &mut retired)
                .then_some(prev)
                .flatten()
        };
        drop(retired);
        prev
    }

    /// Returns the existing resident value for `key` if present, otherwise inserts `value`
    /// and returns a clone of it. Drops evicted values outside the shard lock.
    pub fn insert_or_get(&self, key: K, value: V, weight_bytes: usize, tier: CacheTier) -> V {
        if self.is_disabled() {
            return value;
        }
        let _refunds = self
            .budget
            .as_ref()
            .and_then(SegmentBudget::input_progress_guard);
        let mut retired = Retired::new();
        let out = {
            let mut guard = self.shards[self.shard_idx(&key)].state.write();
            if let Some(existing) = guard.get(&key) {
                retired.push(value);
                existing
            } else {
                let cloned = value.clone();
                guard.insert(key, value, weight_bytes, tier, &mut retired);
                cloned
            }
        };
        drop(retired);
        out
    }

    /// Total number of resident entries across all shards.
    #[must_use]
    pub fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.state.read().entries.len())
            .sum()
    }

    /// Returns `true` when zero entries are resident across all shards.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.shards
            .iter()
            .all(|s| s.state.read().entries.is_empty())
    }

    /// Non-mutating membership check that does not alter `hits`, `misses`, or frequency counters.
    #[must_use]
    pub fn contains(&self, key: &K) -> bool {
        self.shards[self.shard_idx(key)].state.read().contains(key)
    }

    /// Looks up `key`, incrementing `hits` and `freq` on hit without incrementing `misses` on miss.
    #[must_use]
    pub fn get_if_present(&self, key: &K) -> Option<V> {
        self.get_if_present_with_min_weight(key, 0)
    }

    /// Check coverage and record a hit under the same lock. In a byte-weighted
    /// cache a short prefix cannot satisfy a longer request or earn a promotion.
    #[must_use]
    pub fn get_if_present_with_min_weight(&self, key: &K, min_weight: usize) -> Option<V> {
        self.shards[self.shard_idx(key)]
            .state
            .read()
            .get_if_present(key, min_weight)
    }

    /// Resident weight for admission decisions, without recording an access.
    #[must_use]
    pub fn resident_weight(&self, key: &K) -> Option<usize> {
        self.shards[self.shard_idx(key)]
            .state
            .read()
            .entries
            .get(key)
            .map(|entry| entry.weight_bytes)
    }

    /// Inserts `(key, value)` with `weight_bytes` into `tier` (`CacheTier::Data` or `CacheTier::Pinned`).
    pub fn insert(&self, key: K, value: V, weight_bytes: usize, tier: CacheTier) -> bool {
        if self.is_disabled() {
            return false;
        }
        let _refunds = self
            .budget
            .as_ref()
            .and_then(SegmentBudget::input_progress_guard);
        let mut retired = Retired::new();
        let inserted = self.shards[self.shard_idx(&key)].state.write().insert(
            key,
            value,
            weight_bytes,
            tier,
            &mut retired,
        );
        drop(retired);
        inserted
    }

    /// Group large batches per shard. Small batches avoid allocating a bucket per shard.
    pub fn partition_batch<T>(
        &self,
        items: Vec<(K, T)>,
        hits_out: &mut Vec<(K, V)>,
        misses_out: &mut Vec<(K, T)>,
    ) {
        if items.is_empty() {
            return;
        }
        let mut consumed = Vec::new();
        if self.shard_mask == 0 {
            let guard = self.shards[0].state.read();
            for (k, meta) in items {
                if let Some(v) = guard.get(&k) {
                    hits_out.push((k, v));
                    consumed.push(meta);
                } else {
                    misses_out.push((k, meta));
                }
            }
            return;
        }
        if items.len() < self.shards.len() {
            for (key, meta) in items {
                if let Some(value) = self.get(&key) {
                    hits_out.push((key, value));
                } else {
                    misses_out.push((key, meta));
                }
            }
            return;
        }
        let nshards = self.shards.len();
        let mut buckets: Vec<Vec<(K, T)>> = (0..nshards).map(|_| Vec::new()).collect();
        for (k, meta) in items {
            let s = self.shard_idx(&k);
            buckets[s].push((k, meta));
        }
        for (s, bucket) in buckets.into_iter().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            let guard = self.shards[s].state.read();
            for (k, meta) in bucket {
                if let Some(v) = guard.get(&k) {
                    hits_out.push((k, v));
                    consumed.push(meta);
                } else {
                    misses_out.push((k, meta));
                }
            }
        }
    }

    /// Batch-inserts `(key, value, weight_bytes, tier)` items, locking each touched shard mutex
    /// at most **once** per wave.
    pub fn insert_batch(&self, items: Vec<(K, V, usize, CacheTier)>) {
        if items.is_empty() || self.is_disabled() {
            return;
        }
        if self.shard_mask == 0 {
            self.insert_in_shard(0, items);
            return;
        }
        if items.len() < self.shards.len() {
            for (key, value, weight, tier) in items {
                self.insert(key, value, weight, tier);
            }
            return;
        }
        let mut buckets: Vec<Vec<_>> = (0..self.shards.len()).map(|_| Vec::new()).collect();
        for item in items {
            buckets[self.shard_idx(&item.0)].push(item);
        }
        for (s, bucket) in buckets.into_iter().enumerate() {
            if !bucket.is_empty() {
                self.insert_in_shard(s, bucket);
            }
        }
    }

    fn insert_in_shard(&self, index: usize, items: Vec<(K, V, usize, CacheTier)>) {
        let _refunds = self
            .budget
            .as_ref()
            .and_then(SegmentBudget::input_progress_guard);
        let mut retired = Retired::new();
        let mut guard = self.shards[index].state.write();
        for (key, value, weight, tier) in items {
            guard.insert(key, value, weight, tier, &mut retired);
        }
    }

    /// Clears all resident and ghost entries across all shards.
    pub fn clear(&self) {
        let _ = self.clear_reclaimed();
    }

    /// Clears all resident and ghost entries across all shards, returning total removed index weight.
    pub fn clear_reclaimed(&self) -> usize {
        let mut total = 0usize;
        let _refunds = self
            .budget
            .as_ref()
            .and_then(SegmentBudget::input_progress_guard);
        let mut retired = Retired::new();
        for s in &self.shards {
            total = total.saturating_add(s.state.write().clear(&mut retired));
        }

        total
    }

    /// Evicts up to `target_bytes` across shards under external memory pressure, returning removed index weight.
    pub fn evict_bytes(&self, target_bytes: usize) -> usize {
        if target_bytes == 0 {
            return 0;
        }
        let _refunds = self
            .budget
            .as_ref()
            .and_then(SegmentBudget::input_progress_guard);
        let mut retired = Retired::new();
        let mut remaining = target_bytes;
        let first = self.eviction_cursor.fetch_add(1, Ordering::Relaxed);
        // Protect all pinned entries until every data queue has been tried.
        for pinned in [false, true] {
            for offset in 0..self.shards.len() {
                let s = &self.shards[first.wrapping_add(offset) & self.shard_mask];
                let freed = s.state.write().evict_up_to(remaining, pinned, &mut retired);
                if freed >= remaining {
                    return (target_bytes - remaining).saturating_add(freed);
                }
                remaining -= freed;
            }
        }
        target_bytes - remaining
    }

    /// Total resident bytes (`pinned_bytes + small_bytes + main_bytes`) across all shards.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        let mut total = 0usize;
        for s in &self.shards {
            total = total.saturating_add(s.state.read().resident_bytes());
        }
        total
    }

    /// Aggregates [`S3FifoStats`] across all shards.
    #[must_use]
    pub fn stats(&self) -> S3FifoStats {
        let mut out = S3FifoStats::default();
        for s in &self.shards {
            let st = s.state.read().stats();
            out.hits += st.hits;
            out.misses += st.misses;
            out.ghost_hits += st.ghost_hits;
            out.promotions_to_main += st.promotions_to_main;
            out.small_evictions += st.small_evictions;
            out.main_evictions += st.main_evictions;
            out.pinned_bytes += st.pinned_bytes;
            out.small_bytes += st.small_bytes;
            out.main_bytes += st.main_bytes;
            out.ghost_len += st.ghost_len;
        }
        out
    }
}

impl<K, V> S3FifoCache<K, V>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// Construct an index bound to a single pool. Values must carry
    /// their own grants. Eviction only withdraws the index's aliases.
    pub fn for_pool(
        data: usize,
        pinned: usize,
        block_size: usize,
        budget: &SegmentBudget,
    ) -> Arc<Self> {
        let mut cache = Self::new_for_block_size(data, pinned, block_size);
        cache.budget = Some(budget.clone());
        let cache = Arc::new(cache);
        budget.register_cache(&cache);
        cache
    }

    /// Reserve the backing for an item before materializing it.
    pub fn reserve_item(&self, bytes: usize) -> Option<super::ResidentBytesPermit> {
        self.budget.as_ref()?.try_reserve_resident_bytes(bytes)
    }
}

impl<K, V> Reclaimable for S3FifoCache<K, V>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    fn retained_bytes(&self) -> usize {
        self.resident_bytes()
    }
    fn evict(&self, _: &SegmentBudget, target: usize) -> usize {
        self.evict_bytes(target)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Weak};

    use rustc_hash::FxHashMap;

    use super::{CacheTier, PinnedKind, S3FifoCache};

    #[test]
    fn shard_choice_preserves_local_bucket_entropy_and_protects_pinned_across_shards() {
        use std::hash::BuildHasher;
        let cache = S3FifoCache::with_shards(640, 640, 64, 128);
        let mut buckets = [0u64; 64];
        for key in 0..65536u64 {
            let hash = rustc_hash::FxBuildHasher.hash_one(key);
            buckets[cache.shard_idx(&key)] |= 1 << (hash & 63);
        }
        assert!(buckets.iter().all(|b| b.count_ones() >= 32));
        let data = (1..65536u64)
            .find(|k| cache.shard_idx(k) != cache.shard_idx(&0))
            .unwrap();
        assert!(cache.insert(0, 0, 8, CacheTier::Pinned(PinnedKind::Footer)));
        assert!(cache.insert(data, data, 8, CacheTier::Data));
        assert_eq!(cache.evict_bytes(4), 8);
        assert!(cache.contains(&0));
        assert!(!cache.contains(&data));

        let blocks = S3FifoCache::new_for_block_size(63 << 20, 1 << 20, 1 << 20);
        assert!(blocks.insert(1, 1, 1 << 20, CacheTier::Pinned(PinnedKind::Footer)));
        assert_eq!(blocks.stats().pinned_bytes, 1 << 20);
    }

    // A credit release may re-enter cache lookup or admission synchronously.
    // A nonblocking lock check gives a deterministic failure instead of a hang.
    struct Released {
        cache: Weak<S3FifoCache<u64, Arc<Released>>>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Released {
        fn drop(&mut self) {
            let cache = self.cache.upgrade().expect("live index");
            assert!(cache.shards[0].state.try_write().is_some());
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn tiny_tiers_never_round_up_once_per_shard() {
        for (data, pinned) in [(0, 1), (3, 0), (3, 2)] {
            let cache = S3FifoCache::with_shards(data, pinned, 16, 64);
            for id in 0..128u64 {
                let tier = if id % 2 == 0 {
                    CacheTier::Pinned(PinnedKind::Footer)
                } else {
                    CacheTier::Data
                };
                cache.insert(id, id, 1, tier);
                assert!(cache.resident_bytes() <= data + pinned);
            }
            assert_eq!(cache.resident_bytes(), data + pinned);
        }
    }

    #[test]
    fn replacements_eviction_rejection_and_clear_release_after_unlock() {
        let cache = Arc::new(S3FifoCache::new(8, 8));
        let drops = Arc::new(AtomicUsize::new(0));
        let value = || {
            Arc::new(Released {
                cache: Arc::downgrade(&cache),
                drops: Arc::clone(&drops),
            })
        };
        let pinned = CacheTier::Pinned(PinnedKind::Footer);
        cache.insert_batch(vec![
            (1, value(), 8, pinned),
            (2, value(), 8, CacheTier::Data),
        ]);
        let live = cache.get(&1).unwrap();
        cache.insert_batch(vec![
            (1, value(), 8, pinned),
            (3, value(), 8, CacheTier::Data),
        ]);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        assert!(!cache.insert(1, value(), 9, pinned));
        assert_eq!(drops.load(Ordering::Relaxed), 2);
        let mut hits = Vec::new();
        cache.partition_batch(vec![(1, value())], &mut hits, &mut Vec::new());
        assert_eq!(drops.load(Ordering::Relaxed), 3);
        assert_eq!(cache.evict_bytes(8), 8);
        assert_eq!(cache.clear_reclaimed(), 8);
        assert!(!cache.contains(&1));
        assert_eq!(drops.load(Ordering::Relaxed), 4);
        drop((live, hits));
        assert_eq!(drops.load(Ordering::Relaxed), 6);
    }

    /// Simple strict-LRU reference oracle to compare scan-resistance against `S3FifoCache`.
    struct PlainLruOracle {
        cap: usize,
        order: VecDeque<u64>,
        map: FxHashMap<u64, u64>,
        hits: u64,
        misses: u64,
    }

    impl PlainLruOracle {
        fn new(cap: usize) -> Self {
            Self {
                cap,
                order: VecDeque::with_capacity(cap),
                map: FxHashMap::default(),
                hits: 0,
                misses: 0,
            }
        }

        fn access(&mut self, k: u64) {
            if self.map.contains_key(&k) {
                self.hits += 1;
                self.order.retain(|&x| x != k);
                self.order.push_back(k);
                return;
            }
            self.misses += 1;
            if self.map.len() >= self.cap
                && let Some(ev) = self.order.pop_front()
            {
                self.map.remove(&ev);
            }
            self.map.insert(k, k);
            self.order.push_back(k);
        }
    }

    fn build_zipf_cdf(n: usize, skew: f64) -> Vec<f64> {
        let mut weights = Vec::with_capacity(n);
        let mut sum = 0.0;
        for i in 1..=n {
            let w = 1.0 / (i as f64).powf(skew);
            sum += w;
            weights.push(sum);
        }
        for w in &mut weights {
            *w /= sum;
        }
        weights
    }

    fn sample_zipf(cdf: &[f64], rng: &mut u64) -> u64 {
        *rng ^= *rng << 13;
        *rng ^= *rng >> 7;
        *rng ^= *rng << 17;
        let u = ((*rng >> 11) as f64) / ((1u64 << 53) as f64);
        match cdf.binary_search_by(|p| p.total_cmp(&u)) {
            Ok(idx) | Err(idx) => idx.min(cdf.len() - 1) as u64,
        }
    }

    #[test]
    fn s3_fifo_resists_scan_pollution_under_zipf_1_1_and_protects_pinned_tier() {
        // Cache holds 100 data pages (100 B each = 10,000 B) + 4 pinned metadata pages (400 B).
        let s3 = S3FifoCache::<u64, u64>::new(10_000, 400);
        let mut lru = PlainLruOracle::new(100);

        // Pin 4 structural pages (`Footer`, `ZoneMap`, `Bloom`, `DictValues`).
        let pinned_keys = [900_001_u64, 900_002, 900_003, 900_004];
        let kinds = [
            PinnedKind::Footer,
            PinnedKind::ZoneMap,
            PinnedKind::Bloom,
            PinnedKind::DictValues,
        ];
        for (&pk, kind) in pinned_keys.iter().zip(kinds) {
            assert!(s3.insert(pk, pk, 100, CacheTier::Pinned(kind)));
        }

        let cdf = build_zipf_cdf(2_000, 1.1);
        let mut rng = 0xCAFE_BABE_1234_5678_u64;

        // 1. Warm up working set with 3,000 Zipf(1.1) point lookups.
        for _ in 0..3_000 {
            let k = sample_zipf(&cdf, &mut rng);
            if s3.get(&k).is_none() {
                s3.insert(k, k, 100, CacheTier::Data);
            }
            lru.access(k);
        }

        // 2. Interleave 10 waves of 120-page one-hit-wonder cold scans (exceeding the 100-page
        //    cache capacity every single wave -> 100% cache flush on plain LRU!) with 200 Zipf probes!
        lru.hits = 0;
        lru.misses = 0;

        let mut cold_cursor = 100_000_u64;
        let mut post_zipf_s3_hits = 0_u64;
        let mut post_zipf_lru_hits = 0_u64;
        let mut post_zipf_total = 0_u64;

        for _wave in 0..10 {
            // Cold 120-page scan burst (one-hit wonders):
            for _ in 0..120 {
                let ck = cold_cursor;
                cold_cursor += 1;
                if s3.get(&ck).is_none() {
                    s3.insert(ck, ck, 100, CacheTier::Data);
                }
                lru.access(ck);
            }
            // Measure Zipf probe survival immediately after the cold scan burst!
            let before_s3_h = s3.stats().hits;
            let before_lru_h = lru.hits;
            for _ in 0..200 {
                let k = sample_zipf(&cdf, &mut rng);
                if s3.get(&k).is_none() {
                    s3.insert(k, k, 100, CacheTier::Data);
                }
                lru.access(k);
                post_zipf_total += 1;
            }
            post_zipf_s3_hits += s3.stats().hits - before_s3_h;
            post_zipf_lru_hits += lru.hits - before_lru_h;
        }

        // Verify ALL 4 pinned metadata/dictionary pages survived 1,200 cold one-hit-wonder inserts!
        for &pk in &pinned_keys {
            assert_eq!(
                s3.get(&pk),
                Some(pk),
                "Pinned metadata/dict page {pk} must NEVER be evicted by cold data floods!"
            );
        }

        let s3_post_zipf_hr = (post_zipf_s3_hits as f64) / (post_zipf_total as f64);
        let lru_post_zipf_hr = (post_zipf_lru_hits as f64) / (post_zipf_total as f64);

        assert!(
            s3_post_zipf_hr > 0.65 && s3_post_zipf_hr > lru_post_zipf_hr + 0.15,
            "Expected S3-FIFO to strongly outperform scan-polluted LRU on Zipf working set: s3_zipf_hr={s3_post_zipf_hr:.3}, lru_zipf_hr={lru_post_zipf_hr:.3}"
        );
    }

    #[test]
    fn remove_reinsert_preserves_byte_accounting_and_replace_rejects_oversized() {
        let cache = S3FifoCache::<u64, u64>::with_shards(256, 0, 1, 64);
        assert!(cache.insert(1, 10, 100, CacheTier::Data));
        // Remove key 1 (in Small), then insert/promote key 1 into Main via ghost/freq.
        assert_eq!(cache.remove_equivalent(&1), Some(10));
        assert_eq!(cache.stats().small_bytes, 0);
        assert_eq!(cache.stats().main_bytes, 0);

        assert!(cache.insert(1, 11, 100, CacheTier::Data));
        assert_eq!(cache.get(&1), Some(11)); // bump freq so eviction promotes to Main
        assert!(cache.insert(2, 20, 100, CacheTier::Data));
        assert!(cache.insert(3, 30, 100, CacheTier::Data));
        // Evicting key 1 from Main or removing everything must leave 0 leaked bytes.
        for k in 1..=3 {
            let _ = cache.remove_equivalent(&k);
        }
        let st = cache.stats();
        assert_eq!(st.small_bytes, 0, "small_bytes leaked: {st:?}");
        assert_eq!(st.main_bytes, 0, "main_bytes leaked: {st:?}");
        assert_eq!(st.pinned_bytes, 0, "pinned_bytes leaked: {st:?}");

        // Oversized replace must leave old entry intact and return None.
        assert!(cache.insert(42, 100, 64, CacheTier::Data));
        assert_eq!(cache.replace(42, 999, 512, CacheTier::Data), None);
        assert_eq!(cache.get(&42), Some(100));
    }
}
