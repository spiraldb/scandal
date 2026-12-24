//! Sharded scan-scoped singleflight cache of decoded segment arrays.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_error::VortexResult;

mod retention;
#[cfg(test)]
mod tests;

pub use retention::SegmentCacheTier;

use scandal::io::ObjectId;

const DECODED_CACHE_SHARDS: usize = 64;

/// Default LRU budget for decoded segments shared across windows (64 MiB).
pub const DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Default byte ceiling for `DecodedSegmentCache::pinned` (`64 MiB`).
///
/// Dictionary `values` and retained small segments enter the LRU-evicting `pinned` tier up to this
/// budget so concurrent workers across multi-file scans never permanently starve later files behind
/// finished ones; oversized single entries fall back to `transient` when eligible.
pub const DEFAULT_PINNED_DECODED_BUDGET_BYTES: usize = 64 * 1024 * 1024;

type DecodedSegmentKey = (ObjectId, u32);

/// Per-key decode cell: the first worker to miss holds it while decoding outside the shard lock;
/// concurrent workers wanting the same segment block on this cell only, never on the shard.
type DecodeCell = Arc<Mutex<Option<ArrayRef>>>;

#[derive(Debug)]
struct CachedSegmentEntry {
    array: ArrayRef,
    bytes: usize,
    insert_seq: u64,
    last_access: AtomicU64,
}

impl CachedSegmentEntry {
    fn new(array: ArrayRef, bytes: usize, stamp: u64) -> Self {
        Self {
            array,
            bytes,
            insert_seq: stamp,
            last_access: AtomicU64::new(stamp),
        }
    }

    #[inline]
    fn touch(&self, stamp: u64) {
        if self.last_access.load(Ordering::Relaxed) != stamp {
            self.last_access.store(stamp, Ordering::Relaxed);
        }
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

#[repr(align(64))]
#[derive(Debug, Default)]
struct PaddedAtomicU64(AtomicU64);

#[repr(align(64))]
#[derive(Debug, Default)]
struct PaddedAtomicUsize(AtomicUsize);

#[repr(align(64))]
#[derive(Debug, Default)]
struct PaddedAtomicBool(AtomicBool);

struct EvictGuard<'a>(&'a AtomicBool);

impl Drop for EvictGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Scan-scoped cache of decoded arrays keyed by object and segment ID.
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
    clock: PaddedAtomicU64,
    pinned_bytes: PaddedAtomicUsize,
    pinned_budget_bytes: usize,
    evicting_pinned: PaddedAtomicBool,
    transient_bytes: PaddedAtomicUsize,
    transient_budget_bytes: usize,
    evicting_transient: PaddedAtomicBool,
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
            clock: PaddedAtomicU64(AtomicU64::new(1)),
            pinned_bytes: PaddedAtomicUsize(AtomicUsize::new(0)),
            pinned_budget_bytes,
            evicting_pinned: PaddedAtomicBool(AtomicBool::new(false)),
            transient_bytes: PaddedAtomicUsize(AtomicUsize::new(0)),
            transient_budget_bytes,
            evicting_transient: PaddedAtomicBool(AtomicBool::new(false)),
        }
    }

    #[inline]
    fn tick_insert(&self) -> u64 {
        self.clock.0.fetch_add(1, Ordering::Relaxed)
    }

    #[inline]
    fn current_clock(&self) -> u64 {
        self.clock.0.load(Ordering::Relaxed)
    }

    /// Lock-free check for whether both tiers are currently empty.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pinned_bytes.0.load(Ordering::Acquire) == 0
            && self.transient_bytes.0.load(Ordering::Acquire) == 0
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
        self.pinned_bytes.0.load(Ordering::Acquire)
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
        self.transient_bytes.0.load(Ordering::Acquire)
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
        entry.touch(self.current_clock());
        Some(entry.array.clone())
    }

    /// Probe either tier without changing LRU order. Returns `None` on contention.
    #[must_use]
    pub fn try_contains_for_object(&self, object_id: ObjectId, segment_id: u32) -> Option<bool> {
        let key = (object_id, segment_id);
        let guard = self.shards[Self::shard_idx(key)].inner.try_read()?;
        Some(guard.pinned.contains_key(&key) || guard.transient.contains_key(&key))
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
        entry.touch(self.current_clock());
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

    /// Decode on a miss, charging at least `backing_bytes` for views retaining their input.
    /// A pin request falls back to transient storage when the entry exceeds the pinned budget.
    pub fn decode_segment(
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
                existing.touch(self.current_clock());
                return Ok(existing.array.clone());
            }
            if !pin && let Some(existing) = guard.transient.get(&key) {
                existing.touch(self.current_clock());
                return Ok(existing.array.clone());
            }
        }

        // Phase 1 (shard lock, O(1)): serve a hit, or join/start the per-key decode flight.
        let cell = {
            let mut guard = self.shards[shard_idx].inner.write();
            if let Some(hit) = self.lookup_locked(&mut guard, key, pin) {
                drop(guard);
                if pin && self.pinned_bytes.0.load(Ordering::Acquire) > self.pinned_budget_bytes {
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
        let admitted_pinned =
            self.admit_locked(shard_idx, key, &cell, &decoded, pin, backing_bytes);
        drop(slot);
        if admitted_pinned && self.pinned_bytes.0.load(Ordering::Acquire) > self.pinned_budget_bytes
        {
            self.evict_tier_overflow(true, shard_idx, key);
        }
        if self.transient_bytes.0.load(Ordering::Acquire) > self.transient_budget_bytes {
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
        if let Some(existing) = guard.pinned.get(&key) {
            existing.touch(self.current_clock());
            return Some(existing.array.clone());
        }
        let existing = guard.transient.get(&key)?;
        let cloned = existing.array.clone();
        let bytes = existing.bytes;
        if !(pin && bytes <= self.pinned_budget_bytes) {
            existing.touch(self.current_clock());
            return Some(cloned);
        }
        if let Some(moved) = guard.transient.remove(&key) {
            moved.touch(self.tick_insert());
            // Increment `pinned_bytes` before decrementing `transient_bytes` so
            // lock-free `is_empty()` never transiently observes `(0, 0)` during promotion.
            self.pinned_bytes.0.fetch_add(moved.bytes, Ordering::AcqRel);
            self.transient_bytes
                .0
                .fetch_sub(moved.bytes, Ordering::AcqRel);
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

    /// Inserts a freshly decoded segment into the pinned or transient tier and retires its flight.
    ///
    /// Never evicts from the local shard against the global budget: doing so would wipe hot
    /// active-file entries in one shard while stale entries sit untouched in the other 63 shards.
    /// Global overflow is instead drained by a single serialized cross-shard pass in
    /// [`Self::evict_tier_overflow`].
    fn admit_locked(
        &self,
        shard_idx: usize,
        key: DecodedSegmentKey,
        cell: &DecodeCell,
        decoded: &ArrayRef,
        pin: bool,
        backing_bytes: usize,
    ) -> bool {
        // Codes and other small views may retain the whole detached segment.
        let entry_bytes = usize::try_from(decoded.nbytes())
            .unwrap_or(usize::MAX)
            .max(backing_bytes)
            .max(1);
        let stamp = self.tick_insert();
        let mut guard = self.shards[shard_idx].inner.write();
        if guard
            .in_flight
            .get(&key)
            .is_some_and(|c| Arc::ptr_eq(c, cell))
        {
            guard.in_flight.remove(&key);
        }
        if guard.pinned.contains_key(&key) || guard.transient.contains_key(&key) {
            return false;
        }
        if pin && entry_bytes <= self.pinned_budget_bytes {
            self.pinned_bytes.0.fetch_add(entry_bytes, Ordering::AcqRel);
            guard.pinned.insert(
                key,
                CachedSegmentEntry::new(decoded.clone(), entry_bytes, stamp),
            );
            return true;
        }
        if entry_bytes > self.transient_budget_bytes {
            return false;
        }

        self.transient_bytes
            .0
            .fetch_add(entry_bytes, Ordering::AcqRel);
        guard.transient.insert(
            key,
            CachedSegmentEntry::new(decoded.clone(), entry_bytes, stamp),
        );
        false
    }

    fn evict_tier_overflow(&self, is_pinned: bool, start_shard: usize, protect: DecodedSegmentKey) {
        let (total_bytes, budget_bytes, evicting_flag) = if is_pinned {
            (
                &self.pinned_bytes.0,
                self.pinned_budget_bytes,
                &self.evicting_pinned.0,
            )
        } else {
            (
                &self.transient_bytes.0,
                self.transient_budget_bytes,
                &self.evicting_transient.0,
            )
        };
        if evicting_flag
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let _guard = EvictGuard(evicting_flag);

        let current = total_bytes.load(Ordering::Acquire);
        if current <= budget_bytes {
            return;
        }

        // Single-pass scan across all shards to gather candidate victims.
        let mut candidates: Vec<(u64, u64, usize, DecodedSegmentKey, usize)> = Vec::new();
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
                candidates.push((entry.last_access(), entry.insert_seq, idx, k, entry.bytes));
            }
        }
        if candidates.is_empty() {
            return;
        }

        // Order oldest-first (breaking same-epoch ties by insertion sequence); drain excess
        // down to a 15/16 low-water mark whenever victims are small relative to the 1/16 slack
        // so subsequent inserts amortize the sweep.
        candidates.sort_unstable_by_key(|&(ts, seq, _, _, _)| (ts, seq));
        let slack = budget_bytes / 16;
        let low_water = budget_bytes - slack;
        let mut remaining = total_bytes.load(Ordering::Acquire);
        let mut victims: Vec<(usize, DecodedSegmentKey)> = Vec::new();
        for &(_, _, idx, k, bytes) in &candidates {
            if remaining <= budget_bytes && (remaining <= low_water || bytes > slack) {
                break;
            }
            victims.push((idx, k));
            remaining = remaining.saturating_sub(bytes);
        }
        if victims.is_empty() {
            return;
        }

        // Group victims by shard so each affected shard write lock is acquired once,
        // and drop all evicted arrays only after every shard lock is released.
        victims.sort_unstable_by_key(|&(idx, _)| idx);
        let mut evicted = Vec::with_capacity(victims.len());
        let mut i = 0;
        while i < victims.len() {
            let shard_idx = victims[i].0;
            let start = i;
            while i < victims.len() && victims[i].0 == shard_idx {
                i += 1;
            }
            let mut freed = 0_usize;
            {
                let mut guard = self.shards[shard_idx].inner.write();
                let map = if is_pinned {
                    &mut guard.pinned
                } else {
                    &mut guard.transient
                };
                for &(_, victim_key) in &victims[start..i] {
                    if let Some(old) = map.remove(&victim_key) {
                        freed += old.bytes;
                        evicted.push(old.array);
                    }
                }
            }
            if freed > 0 {
                total_bytes.fetch_sub(freed, Ordering::AcqRel);
            }
        }
        drop(evicted);
    }
}
