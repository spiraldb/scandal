//! Sharded scan-scoped singleflight cache of decoded Vortex `FlatLayout` segment arrays.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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

/// Default hard byte ceiling for `DecodedSegmentCache::pinned` (`16 MiB`).
///
/// Dictionary `values` and retained small segments enter the monotonic `pinned` tier up to this
/// budget; any overflow falls back to the FIFO-bounded `transient` tier so `pinned` can never grow
/// unbounded while `get_pinned` remains strictly monotonic for `LeafNode::reads`!
pub const DEFAULT_PINNED_DECODED_BUDGET_BYTES: usize = 16 * 1024 * 1024;

pub(super) type DecodedSegmentKey = (ObjectId, u32);

/// Per-key decode cell: the first worker to miss holds it while decoding outside the shard lock;
/// concurrent workers wanting the same segment block on this cell only, never on the shard.
type DecodeCell = Arc<Mutex<Option<ArrayRef>>>;

#[derive(Debug, Default)]
struct DecodedCacheShard {
    pinned: FxHashMap<DecodedSegmentKey, (ArrayRef, usize)>,
    transient: FxHashMap<DecodedSegmentKey, (ArrayRef, usize)>,
    fifo: VecDeque<DecodedSegmentKey>,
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
/// Scan-wide retained segments (`pin == true`, such as dictionary `values`) enter the monotonic
/// `pinned` tier up to `pinned_budget_bytes` ([`DEFAULT_PINNED_DECODED_BUDGET_BYTES`]) and fall
/// back to the bounded `transient` tier when full so neither tier can ever grow unbounded.
#[derive(Debug)]
pub struct DecodedSegmentCache {
    shards: [DecodedCacheShardSlot; DECODED_CACHE_SHARDS],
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
            pinned_bytes: AtomicUsize::new(0),
            pinned_budget_bytes,
            transient_bytes: AtomicUsize::new(0),
            transient_budget_bytes,
        }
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

    fn try_reserve_pinned(&self, entry_bytes: usize) -> bool {
        if entry_bytes > self.pinned_budget_bytes {
            return false;
        }
        let mut cur = self.pinned_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_add(entry_bytes) else {
                return false;
            };
            if next > self.pinned_budget_bytes {
                return false;
            }
            match self.pinned_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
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
        guard
            .pinned
            .get(&key)
            .map(|(arr, _)| arr.clone())
            .or_else(|| guard.transient.get(&key).map(|(arr, _)| arr.clone()))
    }

    /// Looks up a pinned (non-evictable) decoded segment array by `segment_id` (`ObjectId(0)`).
    #[must_use]
    pub fn get_pinned(&self, segment_id: u32) -> Option<ArrayRef> {
        self.get_pinned_for_object(ObjectId(0), segment_id)
    }

    /// Looks up a pinned (non-evictable) decoded segment array by `(object_id, segment_id)`.
    ///
    /// Safe to query from [`scandal::plan::LeafNode::reads`] to suppress `IoRequest`s
    /// monotonically, because admitted `pinned` entries are never evicted during a scan.
    #[must_use]
    pub fn get_pinned_for_object(&self, object_id: ObjectId, segment_id: u32) -> Option<ArrayRef> {
        let key = (object_id, segment_id);
        self.shards[Self::shard_idx(key)]
            .inner
            .read()
            .pinned
            .get(&key)
            .map(|(arr, _)| arr.clone())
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
    /// When `pin == true`, admits the entry into the non-evictable `pinned` tier if within
    /// `pinned_budget_bytes`; otherwise falls back to the FIFO-bounded `transient` tier so
    /// `pinned_bytes` never exceeds `pinned_budget_bytes`.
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
            if let Some((existing, _)) = guard.pinned.get(&key) {
                return Ok(existing.clone());
            }
            if !pin && let Some((existing, _)) = guard.transient.get(&key) {
                return Ok(existing.clone());
            }
        }

        // Phase 1 (shard lock, O(1)): serve a hit, or join/start the per-key decode flight.
        let cell = {
            let mut guard = self.shards[shard_idx].inner.write();
            if let Some(hit) = self.lookup_locked(&mut guard, key, pin) {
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
        let evicted = self.admit_locked(shard_idx, key, &cell, &decoded, pin, backing_bytes);
        drop(slot);
        drop(evicted);
        if self.transient_bytes.load(Ordering::Acquire) > self.transient_budget_bytes {
            self.evict_overflow_across_shards(shard_idx);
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
        if let Some((existing, _)) = guard.pinned.get(&key) {
            return Some(existing.clone());
        }
        let (existing, bytes) = guard.transient.get(&key)?;
        let cloned = existing.clone();
        let bytes = *bytes;
        if pin && self.try_reserve_pinned(bytes) {
            if let Some((moved, moved_bytes)) = guard.transient.remove(&key) {
                guard.fifo.retain(|&k| k != key);
                self.transient_bytes
                    .fetch_sub(moved_bytes, Ordering::AcqRel);
                guard.pinned.insert(key, (moved, moved_bytes));
            } else {
                self.pinned_bytes.fetch_sub(bytes, Ordering::AcqRel);
            }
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
    /// returning FIFO-evicted arrays so the caller drops them outside the shard lock.
    fn admit_locked(
        &self,
        shard_idx: usize,
        key: DecodedSegmentKey,
        cell: &DecodeCell,
        decoded: &ArrayRef,
        pin: bool,
        backing_bytes: usize,
    ) -> Vec<ArrayRef> {
        // Codes and other small views may retain the whole detached segment.
        let entry_bytes = usize::try_from(decoded.nbytes())
            .unwrap_or(usize::MAX)
            .max(backing_bytes)
            .max(1);
        let mut guard = self.shards[shard_idx].inner.write();
        if guard
            .in_flight
            .get(&key)
            .is_some_and(|c| Arc::ptr_eq(c, cell))
        {
            guard.in_flight.remove(&key);
        }
        if guard.pinned.contains_key(&key) || guard.transient.contains_key(&key) {
            return Vec::new();
        }
        if pin && self.try_reserve_pinned(entry_bytes) {
            guard.pinned.insert(key, (decoded.clone(), entry_bytes));
            return Vec::new();
        }
        if entry_bytes > self.transient_budget_bytes {
            return Vec::new();
        }

        self.transient_bytes
            .fetch_add(entry_bytes, Ordering::AcqRel);
        let mut evicted: Vec<ArrayRef> = Vec::new();
        while self.transient_bytes.load(Ordering::Acquire) > self.transient_budget_bytes {
            let Some(oldest) = guard.fifo.pop_front() else {
                break;
            };
            if let Some((old_arr, old_bytes)) = guard.transient.remove(&oldest) {
                self.transient_bytes.fetch_sub(old_bytes, Ordering::AcqRel);
                evicted.push(old_arr);
            }
        }
        guard.transient.insert(key, (decoded.clone(), entry_bytes));
        guard.fifo.push_back(key);
        evicted
    }

    fn evict_overflow_across_shards(&self, start_shard: usize) {
        for offset in 1..=DECODED_CACHE_SHARDS {
            if self.transient_bytes.load(Ordering::Acquire) <= self.transient_budget_bytes {
                return;
            }
            let idx = (start_shard + offset) % DECODED_CACHE_SHARDS;
            let mut evicted: Vec<ArrayRef> = Vec::new();
            {
                let mut guard = self.shards[idx].inner.write();
                while self.transient_bytes.load(Ordering::Acquire) > self.transient_budget_bytes {
                    let Some(oldest) = guard.fifo.pop_front() else {
                        break;
                    };
                    if let Some((old_arr, old_bytes)) = guard.transient.remove(&oldest) {
                        self.transient_bytes.fetch_sub(old_bytes, Ordering::AcqRel);
                        evicted.push(old_arr);
                    }
                }
            }
            drop(evicted);
        }
    }
}
