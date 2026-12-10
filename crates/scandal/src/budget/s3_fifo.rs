//! Scan-resistant, frequency-aware `S3FifoCache<K, V>` with a protected pinned metadata/dict tier.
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
use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};

use arc_swap::ArcSwap;
use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use rustc_hash::{FxBuildHasher, FxHashSet};

use super::segment_budget::HostMemoryAccountant;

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

struct S3FifoInner<K, V> {
    data_cap_bytes: usize,
    small_target_bytes: usize,
    pinned_cap_bytes: usize,
    max_ghost_entries: usize,
    accountant: Option<Arc<dyn HostMemoryAccountant>>,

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

impl<K, V> Drop for S3FifoInner<K, V> {
    fn drop(&mut self) {
        let reclaimed = self
            .pinned_bytes
            .saturating_add(self.small_bytes)
            .saturating_add(self.main_bytes);
        if reclaimed > 0
            && let Some(acc) = &self.accountant
        {
            acc.shrink(reclaimed);
        }
    }
}

impl<K: Clone + Eq + Hash, V: Clone> S3FifoInner<K, V> {
    fn new(
        data_cap_bytes: usize,
        pinned_cap_bytes: usize,
        max_ghost_entries: usize,
        accountant: Option<Arc<dyn HostMemoryAccountant>>,
    ) -> Self {
        // S3-FIFO canonical split: 10% Small probationary FIFO, 90% Main protected FIFO.
        let small_target_bytes = (data_cap_bytes / 10).max(1);
        Self {
            data_cap_bytes,
            small_target_bytes,
            pinned_cap_bytes,
            max_ghost_entries: max_ghost_entries.max(64),
            accountant,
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
    fn try_grow_accountant(&self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        match &self.accountant {
            Some(acc) => acc.try_grow(bytes).is_ok(),
            None => true,
        }
    }

    #[inline]
    fn shrink_accountant(&self, bytes: usize) {
        if bytes > 0
            && let Some(acc) = &self.accountant
        {
            acc.shrink(bytes);
        }
    }

    #[inline]
    fn resident_bytes(&self) -> usize {
        self.pinned_bytes
            .saturating_add(self.small_bytes)
            .saturating_add(self.main_bytes)
    }

    fn get(&self, key: &K) -> Option<V> {
        if let Some(entry) = self.entries.get(key) {
            entry.bump_freq();
            self.hits.fetch_add(1, Ordering::Relaxed);
            Some(entry.value.clone())
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    fn contains(&self, key: &K) -> bool {
        self.entries.contains_key(key)
    }

    fn get_if_present(&self, key: &K) -> Option<V> {
        let entry = self.entries.get(key)?;
        entry.bump_freq();
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(entry.value.clone())
    }

    /// Inserts `(key, value)` and returns `(inserted, pinned_touched)`, where `pinned_touched` is
    /// `true` whenever a `Pinned` entry was inserted, overwritten (even via `CacheTier::Data`),
    /// or evicted.
    fn insert_with_pinned_touched(
        &mut self,
        key: K,
        value: V,
        weight_bytes: usize,
        tier: CacheTier,
    ) -> (bool, bool) {
        let weight = weight_bytes.max(1);

        // Update in place if already resident.
        if let Some(existing) = self.entries.get_mut(&key) {
            let old_w = existing.weight_bytes;
            let loc = existing.loc;
            if weight > old_w {
                let delta = weight - old_w;
                if let Some(acc) = &self.accountant
                    && acc.try_grow(delta).is_err()
                {
                    return (false, false);
                }
            }
            existing.value = value;
            existing.weight_bytes = weight;
            existing.bump_freq();
            if weight < old_w {
                self.shrink_accountant(old_w - weight);
            }
            let mut pinned_touched = false;
            match loc {
                ResidentLoc::Pinned => {
                    pinned_touched = true;
                    self.pinned_bytes = self
                        .pinned_bytes
                        .saturating_sub(old_w)
                        .saturating_add(weight);
                    self.evict_pinned_if_needed();
                }
                ResidentLoc::Small => {
                    self.small_bytes = self
                        .small_bytes
                        .saturating_sub(old_w)
                        .saturating_add(weight);
                    self.evict_data_if_needed();
                }
                ResidentLoc::Main => {
                    self.main_bytes = self.main_bytes.saturating_sub(old_w).saturating_add(weight);
                    self.evict_data_if_needed();
                }
            }
            return (true, pinned_touched);
        }

        match tier {
            CacheTier::Pinned(_) => {
                if self.pinned_cap_bytes > 0 && weight <= self.pinned_cap_bytes {
                    while self.pinned_bytes.saturating_add(weight) > self.pinned_cap_bytes {
                        if !self.evict_one_pinned() {
                            break;
                        }
                    }
                    if !self.try_grow_accountant(weight) {
                        return (false, false);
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
                    return (true, true);
                }
                // Fall through to Main if pinned_cap_bytes == 0 or oversized for pinned reserve.
                if weight > self.data_cap_bytes || self.data_cap_bytes == 0 {
                    return (false, false);
                }
                (self.admit_to_main(key, value, weight), false)
            }
            CacheTier::Data => {
                if weight > self.data_cap_bytes || self.data_cap_bytes == 0 {
                    return (false, false);
                }
                if self.ghost_set.contains(&key) {
                    if self.admit_to_main(key.clone(), value, weight) {
                        self.ghost_set.remove(&key);
                        self.ghost_hits += 1;
                        (true, false)
                    } else {
                        (false, false)
                    }
                } else {
                    (self.admit_to_small(key, value, weight), false)
                }
            }
        }
    }

    fn admit_to_small(&mut self, key: K, value: V, weight: usize) -> bool {
        self.evict_before_admit(weight);
        if !self.try_grow_accountant(weight) {
            return false;
        }
        self.small_bytes = self.small_bytes.saturating_add(weight);
        self.small_fifo.push_back(key.clone());
        self.entries.insert(
            key,
            ResidentEntry {
                value,
                weight_bytes: weight,
                loc: ResidentLoc::Small,
                freq: AtomicU8::new(0),
            },
        );
        self.evict_data_if_needed();
        true
    }

    fn admit_to_main(&mut self, key: K, value: V, weight: usize) -> bool {
        self.evict_before_admit(weight);
        if !self.try_grow_accountant(weight) {
            return false;
        }
        self.main_bytes = self.main_bytes.saturating_add(weight);
        self.main_fifo.push_back(key.clone());
        self.entries.insert(
            key,
            ResidentEntry {
                value,
                weight_bytes: weight,
                loc: ResidentLoc::Main,
                freq: AtomicU8::new(0),
            },
        );
        self.evict_data_if_needed();
        true
    }

    fn evict_before_admit(&mut self, incoming_weight: usize) {
        while self
            .small_bytes
            .saturating_add(self.main_bytes)
            .saturating_add(incoming_weight)
            > self.data_cap_bytes
        {
            if !self.evict_one_data() {
                break;
            }
        }
    }

    fn evict_data_if_needed(&mut self) {
        while self.small_bytes.saturating_add(self.main_bytes) > self.data_cap_bytes {
            if !self.evict_one_data() {
                break;
            }
        }
    }

    fn evict_one_data(&mut self) -> bool {
        if (self.small_bytes >= self.small_target_bytes || self.main_fifo.is_empty())
            && self.evict_from_small()
        {
            return true;
        }
        self.evict_from_main() || self.evict_from_small()
    }

    fn evict_from_small(&mut self) -> bool {
        while let Some(k) = self.small_fifo.pop_front() {
            let Some(mut entry) = self.entries.remove(&k) else {
                continue;
            };
            self.small_bytes = self.small_bytes.saturating_sub(entry.weight_bytes);
            if *entry.freq.get_mut() > 0 {
                // Accessed at least once while in Small -> promote to Main with freq reset to 0!
                entry.loc = ResidentLoc::Main;
                *entry.freq.get_mut() = 0;
                self.main_bytes = self.main_bytes.saturating_add(entry.weight_bytes);
                self.promotions_to_main += 1;
                self.main_fifo.push_back(k.clone());
                self.entries.insert(k, entry);
                // Promotion kept total bytes unchanged; if Main now overflows, evict from Main.
                if self.small_bytes.saturating_add(self.main_bytes) > self.data_cap_bytes {
                    return self.evict_from_main();
                }
                return true;
            }
            // Cold one-hit-wonder (`freq == 0`) -> evict immediately and record key in Ghost!
            self.shrink_accountant(entry.weight_bytes);
            self.small_evictions += 1;
            self.record_ghost(k);
            return true;
        }
        false
    }

    fn evict_from_main(&mut self) -> bool {
        while let Some(k) = self.main_fifo.pop_front() {
            let Some(mut entry) = self.entries.remove(&k) else {
                continue;
            };
            if *entry.freq.get_mut() > 0 {
                // Second-chance reinsertion at tail of Main with decremented frequency!
                *entry.freq.get_mut() -= 1;
                self.main_fifo.push_back(k.clone());
                self.entries.insert(k, entry);
                continue;
            }
            self.main_bytes = self.main_bytes.saturating_sub(entry.weight_bytes);
            self.shrink_accountant(entry.weight_bytes);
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

    fn evict_pinned_if_needed(&mut self) {
        while self.pinned_bytes > self.pinned_cap_bytes {
            if !self.evict_one_pinned() {
                break;
            }
        }
    }

    fn evict_one_pinned(&mut self) -> bool {
        while let Some(k) = self.pinned_fifo.pop_front() {
            let Some(mut entry) = self.entries.remove(&k) else {
                continue;
            };
            if *entry.freq.get_mut() > 1 {
                *entry.freq.get_mut() -= 1;
                self.pinned_fifo.push_back(k.clone());
                self.entries.insert(k, entry);
                continue;
            }
            self.pinned_bytes = self.pinned_bytes.saturating_sub(entry.weight_bytes);
            self.shrink_accountant(entry.weight_bytes);
            return true;
        }
        false
    }

    fn evict_up_to(&mut self, target_bytes: usize) -> usize {
        if target_bytes == 0 || self.resident_bytes() == 0 {
            return 0;
        }
        let start = self.resident_bytes();
        while start.saturating_sub(self.resident_bytes()) < target_bytes {
            if !self.evict_one_data() && !self.evict_one_pinned() {
                break;
            }
        }
        start.saturating_sub(self.resident_bytes())
    }

    fn clear(&mut self) -> usize {
        let reclaimed = self.resident_bytes();
        self.entries.clear();
        self.pinned_fifo.clear();
        self.small_fifo.clear();
        self.main_fifo.clear();
        self.ghost_fifo.clear();
        self.ghost_set.clear();
        self.pinned_bytes = 0;
        self.small_bytes = 0;
        self.main_bytes = 0;
        self.shrink_accountant(reclaimed);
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
    inner: RwLock<S3FifoInner<K, V>>,
}

/// Thread-safe sharded `S3-FIFO` cache with a protected pinned metadata/dictionary tier.
///
/// Designed for Driver 4 (`Probe`) and point-lookup workloads where hot index/dictionary pages and
/// Zipfian working-set data segments must survive interleaved cold scan/point-probe bursts.
const PINNED_HIT_SLOTS: usize = 64;

static NEXT_PINNED_HIT_SLOT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static PINNED_HIT_SLOT: usize =
        NEXT_PINNED_HIT_SLOT.fetch_add(1, Ordering::Relaxed) & (PINNED_HIT_SLOTS - 1);
}

#[repr(align(128))]
struct PaddedHitCounter(AtomicU64);

pub struct S3FifoCache<K, V> {
    shards: Box<[S3FifoShard<K, V>]>,
    shard_mask: usize,
    data_cap_bytes: usize,
    pinned_cap_bytes: usize,
    pinned_snap: ArcSwap<HashMap<K, V, FxBuildHasher>>,
    pinned_write: Mutex<()>,
    pinned_hits: Box<[PaddedHitCounter]>,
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
    /// Automatically scales the power-of-two shard count (`1..=64`) with total capacity
    /// (`total / 256 KiB`, clamped to `1..=64`) to minimize contention without starving shards.
    #[must_use]
    pub fn new(data_cap_bytes: usize, pinned_cap_bytes: usize) -> Self {
        let total = data_cap_bytes.saturating_add(pinned_cap_bytes);
        let default_shards = (total / (256 * 1024))
            .clamp(1, 64)
            .next_power_of_two()
            .min(64);
        Self::with_shards(data_cap_bytes, pinned_cap_bytes, default_shards, 4_096)
    }

    /// Creates an `S3FifoCache` sized for fixed-size blocks (`block_size_bytes`, e.g. `256 KiB`),
    /// choosing a power-of-two shard count (`1..=64`) so each shard holds at least `8` blocks.
    #[must_use]
    pub fn new_for_block_size(
        data_cap_bytes: usize,
        pinned_cap_bytes: usize,
        block_size_bytes: usize,
    ) -> Self {
        let blk = block_size_bytes.max(1);
        let total = data_cap_bytes.saturating_add(pinned_cap_bytes);
        let min_per_shard = blk.saturating_mul(8).max(256 * 1024);
        let shards_pow2 = (total / min_per_shard).clamp(1, 64).next_power_of_two();
        Self::with_shards(data_cap_bytes, pinned_cap_bytes, shards_pow2, 4_096)
    }

    /// Attaches an external [`HostMemoryAccountant`] to every shard so all resident entries call
    /// `try_grow` on insert and `shrink` on eviction, `clear`, and `Drop`.
    #[must_use]
    pub fn with_accountant(self, accountant: Arc<dyn HostMemoryAccountant>) -> Self {
        for s in &self.shards {
            let mut guard = s.inner.write();
            let _ = guard.clear();
            guard.accountant = Some(Arc::clone(&accountant));
        }
        {
            let _pw = self.pinned_write.lock();
            self.pinned_snap
                .store(Arc::new(HashMap::with_hasher(FxBuildHasher)));
        }
        self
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
        let per_shard_data = if data_cap_bytes == 0 {
            0
        } else {
            (data_cap_bytes / shards_pow2).max(1)
        };
        let per_shard_pinned = if pinned_cap_bytes == 0 {
            0
        } else {
            (pinned_cap_bytes / shards_pow2).max(1)
        };
        let per_shard_ghost = (max_ghost_entries / shards_pow2).max(64);
        let shards = (0..shards_pow2)
            .map(|_| S3FifoShard {
                inner: RwLock::new(S3FifoInner::new(
                    per_shard_data,
                    per_shard_pinned,
                    per_shard_ghost,
                    None,
                )),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let pinned_hits = (0..PINNED_HIT_SLOTS)
            .map(|_| PaddedHitCounter(AtomicU64::new(0)))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            shard_mask: shards_pow2 - 1,
            data_cap_bytes,
            pinned_cap_bytes,
            pinned_snap: ArcSwap::from_pointee(HashMap::with_hasher(FxBuildHasher)),
            pinned_write: Mutex::new(()),
            pinned_hits,
        }
    }

    #[inline]
    fn shard_idx(&self, key: &K) -> usize {
        use std::hash::BuildHasher;
        if self.shard_mask == 0 {
            return 0;
        }
        let h = FxBuildHasher.hash_one(key);
        usize::try_from(h).unwrap_or(0) & self.shard_mask
    }

    fn sync_pinned_snap(&self) {
        let _pw = self.pinned_write.lock();
        let mut map = HashMap::with_hasher(FxBuildHasher);
        for s in &self.shards {
            let guard = s.inner.read();
            for k in &guard.pinned_fifo {
                if let Some(entry) = guard.entries.get(k)
                    && entry.loc == ResidentLoc::Pinned
                {
                    map.insert(k.clone(), entry.value.clone());
                }
            }
        }
        self.pinned_snap.store(Arc::new(map));
    }

    /// Looks up `key`, incrementing its 2-bit access frequency on hit.
    ///
    /// Lock-free `Pinned` hits are served from `pinned_snap` and counted in cache-line-padded
    /// per-thread slots so `stats().hits` remains exact with zero cross-core contention.
    #[must_use]
    pub fn get(&self, key: &K) -> Option<V> {
        {
            let snap = self.pinned_snap.load();
            if let Some(val) = snap.get(key) {
                let slot = PINNED_HIT_SLOT.with(|&s| s);
                self.pinned_hits[slot].0.fetch_add(1, Ordering::Relaxed);
                return Some(val.clone());
            }
        }
        self.shards[self.shard_idx(key)].inner.read().get(key)
    }

    /// Non-mutating membership check that does not alter `hits`, `misses`, or frequency counters.
    #[must_use]
    pub fn contains(&self, key: &K) -> bool {
        if self.pinned_snap.load().contains_key(key) {
            return true;
        }
        self.shards[self.shard_idx(key)].inner.read().contains(key)
    }

    /// Looks up `key`, incrementing `hits` and `freq` on hit without incrementing `misses` on miss.
    #[must_use]
    pub fn get_if_present(&self, key: &K) -> Option<V> {
        {
            let snap = self.pinned_snap.load();
            if let Some(val) = snap.get(key) {
                let slot = PINNED_HIT_SLOT.with(|&s| s);
                self.pinned_hits[slot].0.fetch_add(1, Ordering::Relaxed);
                return Some(val.clone());
            }
        }
        self.shards[self.shard_idx(key)]
            .inner
            .read()
            .get_if_present(key)
    }

    /// Inserts `(key, value)` with `weight_bytes` into `tier` (`CacheTier::Data` or `CacheTier::Pinned`).
    pub fn insert(&self, key: K, value: V, weight_bytes: usize, tier: CacheTier) -> bool {
        if self.is_disabled() {
            return false;
        }
        let (inserted, pinned_touched) = self.shards[self.shard_idx(&key)]
            .inner
            .write()
            .insert_with_pinned_touched(key, value, weight_bytes, tier);
        if pinned_touched {
            self.sync_pinned_snap();
        }
        inserted
    }

    /// Batch-probes `items` by grouping keys per shard so each touched shard mutex is locked
    /// at most **once** per wave (eliminating per-target lock churn on high-throughput NVMe probes).
    pub fn partition_batch<T>(
        &self,
        items: Vec<(K, T)>,
        hits_out: &mut Vec<(K, V)>,
        misses_out: &mut Vec<(K, T)>,
    ) {
        if items.is_empty() {
            return;
        }
        if self.shard_mask == 0 {
            let guard = self.shards[0].inner.read();
            for (k, meta) in items {
                if let Some(v) = guard.get(&k) {
                    hits_out.push((k, v));
                } else {
                    misses_out.push((k, meta));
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
            let guard = self.shards[s].inner.read();
            for (k, meta) in bucket {
                if let Some(v) = guard.get(&k) {
                    hits_out.push((k, v));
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
            let mut has_pinned = false;
            let mut guard = self.shards[0].inner.write();
            for (k, v, w, t) in items {
                let (_, pinned_touched) = guard.insert_with_pinned_touched(k, v, w, t);
                has_pinned |= pinned_touched;
            }
            drop(guard);
            if has_pinned {
                self.sync_pinned_snap();
            }
            return;
        }
        let nshards = self.shards.len();
        let mut buckets: Vec<Vec<(K, V, usize, CacheTier)>> =
            (0..nshards).map(|_| Vec::new()).collect();
        let mut has_pinned = false;
        for item in items {
            if matches!(item.3, CacheTier::Pinned(_)) {
                has_pinned = true;
            }
            let s = self.shard_idx(&item.0);
            buckets[s].push(item);
        }
        for (s, bucket) in buckets.into_iter().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            let mut guard = self.shards[s].inner.write();
            for (k, v, w, t) in bucket {
                let (_, pinned_touched) = guard.insert_with_pinned_touched(k, v, w, t);
                has_pinned |= pinned_touched;
            }
        }
        if has_pinned {
            self.sync_pinned_snap();
        }
    }

    /// Clears all resident and ghost entries across all shards.
    pub fn clear(&self) {
        let _ = self.clear_reclaimed();
    }

    /// Clears all resident and ghost entries across all shards, returning total bytes reclaimed.
    pub fn clear_reclaimed(&self) -> usize {
        let mut total = 0usize;
        for s in &self.shards {
            total = total.saturating_add(s.inner.write().clear());
        }
        self.sync_pinned_snap();
        total
    }

    /// Evicts up to `target_bytes` across shards under external memory pressure, returning bytes reclaimed.
    pub fn evict_bytes(&self, target_bytes: usize) -> usize {
        if target_bytes == 0 {
            return 0;
        }
        let mut remaining = target_bytes;
        let mut reclaimed = 0usize;
        for s in &self.shards {
            if remaining == 0 {
                break;
            }
            let freed = s.inner.write().evict_up_to(remaining);
            reclaimed = reclaimed.saturating_add(freed);
            remaining = remaining.saturating_sub(freed);
        }
        if reclaimed > 0 {
            self.sync_pinned_snap();
        }
        reclaimed
    }

    /// Total resident bytes (`pinned_bytes + small_bytes + main_bytes`) across all shards.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        let mut total = 0usize;
        for s in &self.shards {
            total = total.saturating_add(s.inner.read().resident_bytes());
        }
        total
    }

    /// Aggregates [`S3FifoStats`] across all shards.
    #[must_use]
    pub fn stats(&self) -> S3FifoStats {
        let mut out = S3FifoStats::default();
        for s in &self.shards {
            let st = s.inner.read().stats();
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
        for slot in &self.pinned_hits {
            out.hits += slot.0.load(Ordering::Relaxed);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use rustc_hash::FxHashMap;

    use super::{CacheTier, PinnedKind, S3FifoCache};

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
}
