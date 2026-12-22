//! Sharded scan-scoped singleflight cache of decoded Vortex `FlatLayout` segment arrays.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_error::VortexResult;

use scandal::io::ObjectId;

const DECODED_CACHE_SHARDS: usize = 64;

/// Default transient byte budget for [`DecodedSegmentCache`] (`64 MiB`), comfortably holding
/// hundreds of concurrent sub-chunk / `List::elements` segments across 16+ workers without
/// unbounded accumulation over multi-gigabyte scans.
pub const DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Default byte ceiling for `DecodedSegmentCache::pinned` (`64 MiB`).
///
/// Dictionary `values` and retained small segments enter the LRU-evicting `pinned` tier up to this
/// budget so concurrent workers across multi-file scans never permanently starve later files behind
/// finished ones; oversized single entries fall back to `transient` when eligible.
pub const DEFAULT_PINNED_DECODED_BUDGET_BYTES: usize = 64 * 1024 * 1024;

pub(super) type DecodedSegmentKey = (ObjectId, u32);

/// Per-key decode cell: the first worker to miss holds it while decoding outside the shard lock;
/// concurrent workers wanting the same segment block on this cell only, never on the shard.
type DecodeCell = Arc<Mutex<Option<ArrayRef>>>;

#[derive(Debug)]
struct CachedSegmentEntry {
    array: ArrayRef,
    bytes: usize,
    last_access: AtomicU64,
}

impl CachedSegmentEntry {
    fn new(array: ArrayRef, bytes: usize, stamp: u64) -> Self {
        Self {
            array,
            bytes,
            last_access: AtomicU64::new(stamp),
        }
    }

    fn touch(&self, stamp: u64) {
        self.last_access.store(stamp, Ordering::Relaxed);
    }

    fn last_access(&self) -> u64 {
        self.last_access.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Default)]
struct DecodedCacheShard {
    pinned: FxHashMap<DecodedSegmentKey, CachedSegmentEntry>,
    transient: FxHashMap<DecodedSegmentKey, CachedSegmentEntry>,
    in_flight: FxHashMap<DecodedSegmentKey, DecodeCell>,
}

#[repr(align(64))]
#[derive(Debug, Default)]
struct DecodedCacheShardSlot {
    inner: parking_lot::RwLock<DecodedCacheShard>,
}

/// Sharded scan-scoped singleflight cache of decoded Vortex `FlatLayout` segment arrays,
/// keyed by `(ObjectId, SegmentId)`.
///
/// 64 independent cache-line-padded `parking_lot::RwLock` shards eliminate cross-segment lock
/// contention across 16+ worker threads while allowing concurrent shared reads on hot pinned
/// segments, guaranteeing that two workers hitting the same shared segment (e.g., dictionary
/// `values` or a coarse chunk spanning adjacent morsels) decode it once, and safely supporting
/// multi-file scans sharing a single [`DecodedSegmentCache`].
///
/// Both `pinned` (multi-chunk dictionary `values`) and `transient` (sub-windowed segments) tiers
/// use approximate LRU eviction bounded by `pinned_budget_bytes` and `transient_budget_bytes` so
/// finished files are evicted cleanly in favor of active files across multi-file scans.
#[derive(Debug)]
pub struct DecodedSegmentCache {
    shards: [DecodedCacheShardSlot; DECODED_CACHE_SHARDS],
    clock: AtomicU64,
    pinned_bytes: AtomicUsize,
    pinned_budget_bytes: usize,
    transient_bytes: AtomicUsize,
    transient_budget_bytes: usize,
}

impl Default for DecodedSegmentCache {
    fn default() -> Self {
        Self::new()
    }
}

impl DecodedSegmentCache {
    /// Creates an empty 64-shard `DecodedSegmentCache` with [`DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES`]
    /// and [`DEFAULT_PINNED_DECODED_BUDGET_BYTES`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_budgets(
            DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES,
            DEFAULT_PINNED_DECODED_BUDGET_BYTES,
        )
    }

    /// Creates an empty 64-shard `DecodedSegmentCache` bounded to `transient_budget_bytes` for
    /// non-pinned (`pin == false`) decoded segment arrays and [`DEFAULT_PINNED_DECODED_BUDGET_BYTES`]
    /// for pinned segments.
    #[must_use]
    pub fn with_transient_budget_bytes(transient_budget_bytes: usize) -> Self {
        Self::with_budgets(transient_budget_bytes, DEFAULT_PINNED_DECODED_BUDGET_BYTES)
    }

    /// Creates an empty 64-shard `DecodedSegmentCache` with explicit `transient_budget_bytes` and
    /// `pinned_budget_bytes` ceilings.
    #[must_use]
    pub fn with_budgets(transient_budget_bytes: usize, pinned_budget_bytes: usize) -> Self {
        Self {
            shards: std::array::from_fn(|_| DecodedCacheShardSlot::default()),
            clock: AtomicU64::new(1),
            pinned_bytes: AtomicUsize::new(0),
            pinned_budget_bytes,
            transient_bytes: AtomicUsize::new(0),
            transient_budget_bytes,
        }
    }

    #[inline]
    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed)
    }

    /// Returns the configured byte ceiling for pinned (`pin == true`) decoded segment arrays.
    #[inline]
    #[must_use]
    pub const fn pinned_budget_bytes(&self) -> usize {
        self.pinned_budget_bytes
    }

    /// Returns the total bytes currently held in pinned (`pin == true`) cache entries.
    #[inline]
    #[must_use]
    pub fn pinned_bytes(&self) -> usize {
        self.pinned_bytes.load(Ordering::Acquire)
    }

    /// Returns the current number of pinned (`pin == true`) entries across all 64 shards.
    #[must_use]
    pub fn pinned_len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.inner.read().pinned.len())
            .sum()
    }

    /// Returns the configured byte budget for transient (`pin == false`) decoded segment arrays.
    #[inline]
    #[must_use]
    pub const fn transient_budget_bytes(&self) -> usize {
        self.transient_budget_bytes
    }

    /// Returns the total bytes currently held in transient (`pin == false`) cache entries.
    #[inline]
    #[must_use]
    pub fn transient_bytes(&self) -> usize {
        self.transient_bytes.load(Ordering::Acquire)
    }

    /// Returns the current number of transient (`pin == false`) entries across all 64 shards.
    #[must_use]
    pub fn transient_len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.inner.read().transient.len())
            .sum()
    }

    #[inline]
    const fn shard_idx(key: DecodedSegmentKey) -> usize {
        let mixed = key
            .0
            .0
            .wrapping_mul(0x85EB_CA6B)
            .wrapping_add(key.1.wrapping_mul(0x9E37_79B9));
        ((mixed >> 26) as usize) & (DECODED_CACHE_SHARDS - 1)
    }

    /// Looks up a previously decoded segment array by `segment_id` (`ObjectId(0)`).
    #[must_use]
    pub fn get(&self, segment_id: u32) -> Option<ArrayRef> {
        self.get_for_object(ObjectId(0), segment_id)
    }

    /// Looks up a previously decoded segment array by `(object_id, segment_id)`.
    #[must_use]
    pub fn get_for_object(&self, object_id: ObjectId, segment_id: u32) -> Option<ArrayRef> {
        let key = (object_id, segment_id);
        let guard = self.shards[Self::shard_idx(key)].inner.read();
        let entry = guard
            .pinned
            .get(&key)
            .or_else(|| guard.transient.get(&key))?;
        entry.touch(self.tick());
        Some(entry.array.clone())
    }

    /// Non-blocking cache probe for read previewing without waiting on a shard lock.
    #[must_use]
    pub(crate) fn try_get_for_object(
        &self,
        object_id: ObjectId,
        segment_id: u32,
    ) -> Option<ArrayRef> {
        let key = (object_id, segment_id);
        let guard = self.shards[Self::shard_idx(key)].inner.try_read()?;
        let entry = guard
            .pinned
            .get(&key)
            .or_else(|| guard.transient.get(&key))?;
        Some(entry.array.clone())
    }

    /// Looks up a pinned decoded segment array by `segment_id` (`ObjectId(0)`).
    #[must_use]
    pub fn get_pinned(&self, segment_id: u32) -> Option<ArrayRef> {
        self.get_pinned_for_object(ObjectId(0), segment_id)
    }

    /// Looks up a pinned decoded segment array by `(object_id, segment_id)`.
    #[must_use]
    pub fn get_pinned_for_object(&self, object_id: ObjectId, segment_id: u32) -> Option<ArrayRef> {
        let key = (object_id, segment_id);
        let guard = self.shards[Self::shard_idx(key)].inner.read();
        let entry = guard.pinned.get(&key)?;
        entry.touch(self.tick());
        Some(entry.array.clone())
    }

    /// Inserts or returns the cached transient decoded segment array for `segment_id` (`ObjectId(0)`).
    pub fn get_or_try_insert_with<F>(&self, segment_id: u32, decode: F) -> VortexResult<ArrayRef>
    where
        F: FnOnce() -> VortexResult<ArrayRef>,
    {
        self.get_or_try_insert_for_object_opts(ObjectId(0), segment_id, false, decode)
    }

    /// Inserts or returns the cached decoded segment array for `segment_id` (`ObjectId(0)`).
    pub fn get_or_try_insert_opts<F>(
        &self,
        segment_id: u32,
        pin: bool,
        decode: F,
    ) -> VortexResult<ArrayRef>
    where
        F: FnOnce() -> VortexResult<ArrayRef>,
    {
        self.get_or_try_insert_for_object_opts(ObjectId(0), segment_id, pin, decode)
    }

    /// Inserts or returns the cached decoded segment array for `(object_id, segment_id)`.
    ///
    /// When `pin == true`, admits the entry into the LRU-evicting `pinned` tier if it fits within
    /// `pinned_budget_bytes`; oversized single entries fall back to the LRU-bounded `transient`
    /// tier when eligible so neither tier exceeds its budget.
    pub fn get_or_try_insert_for_object_opts<F>(
        &self,
        object_id: ObjectId,
        segment_id: u32,
        pin: bool,
        decode: F,
    ) -> VortexResult<ArrayRef>
    where
        F: FnOnce() -> VortexResult<ArrayRef>,
    {
        self.decode_segment(object_id, segment_id, pin, 0, decode)
    }

    pub(crate) fn decode_segment(
        &self,
        object_id: ObjectId,
        segment_id: u32,
        pin: bool,
        backing_bytes: usize,
        decode: impl FnOnce() -> VortexResult<ArrayRef>,
    ) -> VortexResult<ArrayRef> {
        let key = (object_id, segment_id);
        let shard_idx = Self::shard_idx(key);

        // Phase 0 (shared read lock): fast-path hit without blocking concurrent readers.
        {
            let guard = self.shards[shard_idx].inner.read();
            if let Some(existing) = guard.pinned.get(&key) {
                existing.touch(self.tick());
                return Ok(existing.array.clone());
            }
            if !pin && let Some(existing) = guard.transient.get(&key) {
                existing.touch(self.tick());
                return Ok(existing.array.clone());
            }
        }

        // Phase 1 (shard lock, O(1)): serve a hit, or join/start the per-key decode flight.
        let cell = {
            let mut guard = self.shards[shard_idx].inner.write();
            if let Some(hit) = self.lookup_locked(&mut guard, key, pin) {
                drop(guard);
                if pin && self.pinned_bytes.load(Ordering::Acquire) > self.pinned_budget_bytes {
                    self.evict_tier_overflow(true, shard_idx, key);
                }
                return Ok(hit);
            }
            Arc::clone(guard.in_flight.entry(key).or_default())
        };

        // Phase 2 (per-key cell only): decode — possibly a full `Canonical` decompression — while
        // other segments hashing to this shard proceed unblocked. A follower that waited on the
        // cell reuses the leader's result; if the leader failed, the follower decodes itself.
        let mut slot = cell.lock();
        if let Some(done) = slot.as_ref() {
            return Ok(done.clone());
        }
        let decoded = match decode() {
            Ok(decoded) => decoded,
            Err(err) => {
                self.finish_flight(shard_idx, key, &cell);
                return Err(err);
            }
        };
        *slot = Some(decoded.clone());

        // Phase 3 (shard lock): admit into a tier and retire the flight before followers resume.
        let (evicted, admitted_pinned) =
            self.admit_locked(shard_idx, key, &cell, &decoded, pin, backing_bytes);
        drop(slot);
        drop(evicted);
        if admitted_pinned && self.pinned_bytes.load(Ordering::Acquire) > self.pinned_budget_bytes {
            self.evict_tier_overflow(true, shard_idx, key);
        }
        if self.transient_bytes.load(Ordering::Acquire) > self.transient_budget_bytes {
            self.evict_tier_overflow(false, shard_idx, key);
        }
        Ok(decoded)
    }

    /// Returns a cached entry for `key` (promoting a transient hit into `pinned` when `pin`).
    fn lookup_locked(
        &self,
        guard: &mut DecodedCacheShard,
        key: DecodedSegmentKey,
        pin: bool,
    ) -> Option<ArrayRef> {
        let stamp = self.tick();
        if let Some(existing) = guard.pinned.get(&key) {
            existing.touch(stamp);
            return Some(existing.array.clone());
        }
        let existing = guard.transient.get(&key)?;
        let cloned = existing.array.clone();
        let bytes = existing.bytes;
        existing.touch(stamp);
        if pin
            && bytes <= self.pinned_budget_bytes
            && let Some(moved) = guard.transient.remove(&key)
        {
            self.transient_bytes
                .fetch_sub(moved.bytes, Ordering::AcqRel);
            self.pinned_bytes.fetch_add(moved.bytes, Ordering::AcqRel);
            guard.pinned.insert(key, moved);
        }
        Some(cloned)
    }

    /// Removes `cell` from the shard's in-flight map if it is still the registered flight for `key`.
    fn finish_flight(&self, shard_idx: usize, key: DecodedSegmentKey, cell: &DecodeCell) {
        let mut guard = self.shards[shard_idx].inner.write();
        if guard
            .in_flight
            .get(&key)
            .is_some_and(|c| Arc::ptr_eq(c, cell))
        {
            guard.in_flight.remove(&key);
        }
    }

    /// Inserts a freshly decoded segment into the pinned or transient tier and retires its flight,
    /// returning LRU-evicted arrays from this shard so the caller drops them outside the shard lock.
    fn admit_locked(
        &self,
        shard_idx: usize,
        key: DecodedSegmentKey,
        cell: &DecodeCell,
        decoded: &ArrayRef,
        pin: bool,
        backing_bytes: usize,
    ) -> (Vec<ArrayRef>, bool) {
        // Codes and other small views may retain the whole detached segment.
        let entry_bytes = usize::try_from(decoded.nbytes())
            .unwrap_or(usize::MAX)
            .max(backing_bytes)
            .max(1);
        let stamp = self.tick();
        let mut guard = self.shards[shard_idx].inner.write();
        if guard
            .in_flight
            .get(&key)
            .is_some_and(|c| Arc::ptr_eq(c, cell))
        {
            guard.in_flight.remove(&key);
        }
        if guard.pinned.contains_key(&key) || guard.transient.contains_key(&key) {
            return (Vec::new(), false);
        }
        if pin && entry_bytes <= self.pinned_budget_bytes {
            self.pinned_bytes.fetch_add(entry_bytes, Ordering::AcqRel);
            let evicted = Self::evict_lru_in_map(
                &mut guard.pinned,
                &self.pinned_bytes,
                self.pinned_budget_bytes,
                key,
            );
            guard.pinned.insert(
                key,
                CachedSegmentEntry::new(decoded.clone(), entry_bytes, stamp),
            );
            return (evicted, true);
        }
        if entry_bytes > self.transient_budget_bytes {
            return (Vec::new(), false);
        }

        self.transient_bytes
            .fetch_add(entry_bytes, Ordering::AcqRel);
        let evicted = Self::evict_lru_in_map(
            &mut guard.transient,
            &self.transient_bytes,
            self.transient_budget_bytes,
            key,
        );
        guard.transient.insert(
            key,
            CachedSegmentEntry::new(decoded.clone(), entry_bytes, stamp),
        );
        (evicted, false)
    }

    fn evict_lru_in_map(
        map: &mut FxHashMap<DecodedSegmentKey, CachedSegmentEntry>,
        total_bytes: &AtomicUsize,
        budget_bytes: usize,
        protect: DecodedSegmentKey,
    ) -> Vec<ArrayRef> {
        let mut evicted = Vec::new();
        while total_bytes.load(Ordering::Acquire) > budget_bytes {
            let Some((&oldest_key, _)) = map
                .iter()
                .filter(|&(&k, _)| k != protect)
                .min_by_key(|(_, entry)| entry.last_access())
            else {
                break;
            };
            if let Some(old) = map.remove(&oldest_key) {
                total_bytes.fetch_sub(old.bytes, Ordering::AcqRel);
                evicted.push(old.array);
            }
        }
        evicted
    }

    fn evict_tier_overflow(&self, is_pinned: bool, start_shard: usize, protect: DecodedSegmentKey) {
        let (total_bytes, budget_bytes) = if is_pinned {
            (&self.pinned_bytes, self.pinned_budget_bytes)
        } else {
            (&self.transient_bytes, self.transient_budget_bytes)
        };
        // Pick the globally oldest entry across shards in each step so active files'
        // recently touched segments are preserved while finished files are evicted first.
        while total_bytes.load(Ordering::Acquire) > budget_bytes {
            let mut victim: Option<(usize, DecodedSegmentKey, u64)> = None;
            for offset in 0..DECODED_CACHE_SHARDS {
                let idx = (start_shard + offset) % DECODED_CACHE_SHARDS;
                let guard = self.shards[idx].inner.read();
                let map = if is_pinned {
                    &guard.pinned
                } else {
                    &guard.transient
                };
                for (&k, entry) in map {
                    if k == protect {
                        continue;
                    }
                    let ts = entry.last_access();
                    if victim.is_none_or(|(_, _, best_ts)| ts < best_ts) {
                        victim = Some((idx, k, ts));
                    }
                }
            }
            let Some((idx, victim_key, _)) = victim else {
                return;
            };
            let removed = {
                let mut guard = self.shards[idx].inner.write();
                let map = if is_pinned {
                    &mut guard.pinned
                } else {
                    &mut guard.transient
                };
                map.remove(&victim_key).map(|old| {
                    total_bytes.fetch_sub(old.bytes, Ordering::AcqRel);
                    old.array
                })
            };
            drop(removed);
        }
    }
}
