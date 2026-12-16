//! Extensible registry for lowering Vortex `LayoutRef`s into `scandal::Plan`.

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::expr::ExactBoundExpr;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::SegmentSpec;
use vortex_layout::layouts::chunked::ChunkedLayout;
use vortex_layout::segments::SegmentSource;
use vortex_layout::{DynLayout, LayoutId, LayoutRef};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::splits::SplitDemand;
use scandal::compile::ZoneStats;
use scandal::format::SubtreeDemand;
use scandal::io::ObjectId;
use scandal::morsel::CanonicalSlots;
use scandal::plan::{FieldMask, FieldOrdinal, PinnedArcKey, Plan, ShareId};

use super::leaf::FlatLowerer;
use super::list_pack::{ListLowerer, ListViewLowerer};
use super::stats::{LegacyStatsLowerer, ZonedLowerer};
use super::{ChunkedLowerer, DictLowerer, IndexedLowerer, StructLowerer};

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

type DecodedSegmentKey = (ObjectId, u32);

/// ABA-safe, [`ObjectId`]-scoped dictionary `values` cache key for [`DictLowerer`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DictCacheKey {
    /// Dictionary `values` backed by `(object_id, segment_id)`.
    Segment(ObjectId, u32),
    /// Segment-less dictionary `values` backed by `(object_id, pinned_layout)`.
    Layout(ObjectId, PinnedArcKey<dyn DynLayout>),
}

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
    /// Creates an empty 32-shard `DecodedSegmentCache` with [`DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES`]
    /// and [`DEFAULT_PINNED_DECODED_BUDGET_BYTES`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_budgets(
            DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES,
            DEFAULT_PINNED_DECODED_BUDGET_BYTES,
        )
    }

    /// Creates an empty 32-shard `DecodedSegmentCache` bounded to `transient_budget_bytes` for
    /// non-pinned (`pin == false`) decoded segment arrays and [`DEFAULT_PINNED_DECODED_BUDGET_BYTES`]
    /// for pinned segments.
    #[must_use]
    pub fn with_transient_budget_bytes(transient_budget_bytes: usize) -> Self {
        Self::with_budgets(transient_budget_bytes, DEFAULT_PINNED_DECODED_BUDGET_BYTES)
    }

    /// Creates an empty 32-shard `DecodedSegmentCache` with explicit `transient_budget_bytes` and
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

    /// Returns the current number of pinned (`pin == true`) entries across all 32 shards.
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

    /// Returns the current number of transient (`pin == false`) entries across all 32 shards.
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

/// Pre-materialized columnar zone-stat arrays (`min`, `max`, `null_count`, `nan_count`) built once
/// via [`ZoneStats::bind_stat_array`] when populating [`DecodedZoneStatsCache`] so repeated
/// file-open zone pruning and per-morsel `bind_zone_stat` clone/slice `ArrayRef`s in $O(1)$.
#[derive(Clone, Debug, Default)]
pub struct PrebuiltZoneStatColumns {
    pub col_dtype: Option<DType>,
    pub min_arr: Option<ArrayRef>,
    pub max_arr: Option<ArrayRef>,
    pub null_count_arr: Option<ArrayRef>,
    pub nan_count_arr: Option<ArrayRef>,
}

#[derive(Clone, Debug)]
struct CachedZoneStatsEntry {
    table: StructArray,
    // Sparse aggregates and prebuilt proof columns can use the table without
    // unpacking every scalar. Share the first unpack across all source windows.
    stats: Arc<OnceLock<VortexResult<Arc<[ZoneStats]>>>>,
    prebuilt: Arc<PrebuiltZoneStatColumns>,
}

type CachedSlotEntry = (LayoutRef, Option<LayoutRef>);
type CachedMorselWindowsEntry = (
    LayoutRef,
    Option<Box<[FieldOrdinal]>>,
    Option<Box<[FieldMask]>>,
    Arc<[Range<u64>]>,
);
type CachedListElementsEntry = (LayoutRef, Option<Arc<SubtreeDemand>>, Weak<Plan>);

/// Concurrent cache of decoded `ZonedLayout` statistics tables and extracted [`ZoneStats`]
/// keyed by `(ObjectId, SegmentId)`.
///
/// Eliminates redundant FlatBuffer deserialization + `ZoneStats` extraction across morsels of a
/// partitioned scan (e.g. `3,750` morsels $\times 3$ columns = `11,250` redundant decodes on
/// `SF=10` `lineitem`) and across multi-file scans sharing a single [`VortexSharedState`].
#[derive(Clone, Debug, Default)]
pub struct DecodedZoneStatsCache {
    // A suspended file open can hand the cache to an owned decoder.
    entries: Arc<RwLock<FxHashMap<(ObjectId, u32), CachedZoneStatsEntry>>>,
    single_file: bool,
}

impl DecodedZoneStatsCache {
    /// Creates an empty `DecodedZoneStatsCache`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty single-file `DecodedZoneStatsCache` that normalizes all
    /// `ObjectId` keys to `ObjectId(0)` so entries persist across queries.
    #[must_use]
    pub fn new_single_file() -> Self {
        Self {
            entries: Arc::new(RwLock::new(FxHashMap::default())),
            single_file: true,
        }
    }

    const fn key(&self, object_id: ObjectId, segment_id: u32) -> (ObjectId, u32) {
        if self.single_file {
            (ObjectId(0), segment_id)
        } else {
            (object_id, segment_id)
        }
    }

    /// Returns `true` if `segment_id` (`ObjectId(0)`) is already cached.
    #[must_use]
    pub fn contains(&self, segment_id: u32) -> bool {
        self.contains_for_object(ObjectId(0), segment_id)
    }

    /// Returns `true` if `(object_id, segment_id)` is already cached.
    #[must_use]
    pub fn contains_for_object(&self, object_id: ObjectId, segment_id: u32) -> bool {
        self.entries
            .read()
            .contains_key(&self.key(object_id, segment_id))
    }

    /// Looks up a cached `(StructArray, Arc<[ZoneStats]>)` by `segment_id` (`ObjectId(0)`).
    #[must_use]
    pub fn get(&self, segment_id: u32) -> Option<(StructArray, Arc<[ZoneStats]>)> {
        self.get_for_object(ObjectId(0), segment_id)
    }

    /// Looks up a cached `(StructArray, Arc<[ZoneStats]>)` by `(object_id, segment_id)`.
    #[must_use]
    pub fn get_for_object(
        &self,
        object_id: ObjectId,
        segment_id: u32,
    ) -> Option<(StructArray, Arc<[ZoneStats]>)> {
        let (table, stats, _) = self.get_full_for_object(object_id, segment_id)?;
        Some((table, stats))
    }

    /// Looks up the full cached `(StructArray, Arc<[ZoneStats]>, Arc<PrebuiltZoneStatColumns>)` entry (`ObjectId(0)`).
    #[must_use]
    pub fn get_full(
        &self,
        segment_id: u32,
    ) -> Option<(StructArray, Arc<[ZoneStats]>, Arc<PrebuiltZoneStatColumns>)> {
        self.get_full_for_object(ObjectId(0), segment_id)
    }

    /// Looks up the full cached `(StructArray, Arc<[ZoneStats]>, Arc<PrebuiltZoneStatColumns>)` entry for `(object_id, segment_id)`.
    #[must_use]
    pub fn get_full_for_object(
        &self,
        object_id: ObjectId,
        segment_id: u32,
    ) -> Option<(StructArray, Arc<[ZoneStats]>, Arc<PrebuiltZoneStatColumns>)> {
        let entry = self
            .entries
            .read()
            .get(&self.key(object_id, segment_id))
            .cloned()?;
        let stats = entry
            .stats
            .get()
            .and_then(|result| result.as_ref().ok())
            .cloned()
            .unwrap_or_default();
        Some((entry.table, stats, entry.prebuilt))
    }

    /// Ranking is opportunistic. Never unpack a table or wait for its decoder.
    pub(crate) fn try_stats_for_object(
        &self,
        object_id: ObjectId,
        segment_id: u32,
    ) -> Option<Arc<[ZoneStats]>> {
        let entries = self.entries.try_read()?;
        let stats = entries.get(&self.key(object_id, segment_id))?.stats.get()?;
        stats.as_ref().ok().cloned()
    }

    /// Upgrade a table-only entry without holding the map lock during extraction.
    pub(crate) fn get_or_extract_for_object(
        &self,
        object_id: ObjectId,
        segment_id: u32,
        extract: impl FnOnce(&StructArray) -> VortexResult<Vec<ZoneStats>>,
    ) -> VortexResult<Arc<[ZoneStats]>> {
        let Some(entry) = self
            .entries
            .read()
            .get(&self.key(object_id, segment_id))
            .cloned()
        else {
            vortex_bail!("missing decoded zone table for segment {segment_id}");
        };
        // The table is immutable. Extraction and any decode error are
        // deterministic, with no I/O or waits on a host future.
        entry
            .stats
            .get_or_init(|| extract(&entry.table).map(Arc::from))
            .clone()
    }

    /// Inserts a decoded `(StructArray, Arc<[ZoneStats]>)` under `segment_id` (`ObjectId(0)`).
    pub fn insert(&self, segment_id: u32, table: StructArray, stats: Arc<[ZoneStats]>) {
        self.insert_with_prebuilt_for_object(
            ObjectId(0),
            segment_id,
            table,
            stats,
            Arc::new(PrebuiltZoneStatColumns::default()),
        );
    }

    /// Inserts a decoded `(StructArray, Arc<[ZoneStats]>, Arc<PrebuiltZoneStatColumns>)` under `segment_id` (`ObjectId(0)`).
    pub fn insert_with_prebuilt(
        &self,
        segment_id: u32,
        table: StructArray,
        stats: Arc<[ZoneStats]>,
        prebuilt: Arc<PrebuiltZoneStatColumns>,
    ) {
        self.insert_with_prebuilt_for_object(ObjectId(0), segment_id, table, stats, prebuilt);
    }

    /// Inserts a decoded `(StructArray, Arc<[ZoneStats]>, Arc<PrebuiltZoneStatColumns>)` under `(object_id, segment_id)`.
    pub fn insert_with_prebuilt_for_object(
        &self,
        object_id: ObjectId,
        segment_id: u32,
        table: StructArray,
        stats: Arc<[ZoneStats]>,
        prebuilt: Arc<PrebuiltZoneStatColumns>,
    ) {
        self.entries
            .write()
            .entry(self.key(object_id, segment_id))
            .or_insert_with(|| CachedZoneStatsEntry {
                table,
                stats: Arc::new(if stats.is_empty() {
                    OnceLock::new()
                } else {
                    OnceLock::from(Ok(stats))
                }),
                prebuilt,
            });
    }

    /// Returns the number of distinct `(ObjectId, SegmentId)` entries decoded into this cache.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.read().len()
    }

    /// Returns `true` when zero entries are cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }
}

type MorselWindowsKey = (usize, Option<u64>, Option<u64>, u64, u64, Vec<FieldOrdinal>);

fn hash_split_cols_key(split_cols: Option<&[FieldOrdinal]>) -> u64 {
    use std::hash::{Hash, Hasher};
    let Some(cols) = split_cols else {
        return 0;
    };
    let mut hasher = rustc_hash::FxHasher::default();
    1u8.hash(&mut hasher);
    cols.len().hash(&mut hasher);
    for col in cols {
        col.0.hash(&mut hasher);
    }
    hasher.finish()
}

fn hash_field_masks_key(field_masks: Option<&[FieldMask]>) -> u64 {
    use std::hash::{Hash, Hasher};
    let Some(masks) = field_masks else {
        return 0;
    };
    let mut hasher = rustc_hash::FxHasher::default();
    1u8.hash(&mut hasher);
    masks.len().hash(&mut hasher);
    for m in masks {
        match m {
            FieldMask::All => 0u8.hash(&mut hasher),
            FieldMask::Prefix(fp) => {
                1u8.hash(&mut hasher);
                fp.hash(&mut hasher);
            }
            FieldMask::Exact(fp) => {
                2u8.hash(&mut hasher);
                fp.hash(&mut hasher);
            }
        }
    }
    hasher.finish()
}

/// Shared scan-scoped state for `Dict` `ShareId`s, preloaded initial-tail segments,
/// cached decoded data segments, cached `LayoutRef` slots / cumulative chunk offsets, and
/// cached decoded `ZonedLayout` statistics.
#[derive(Debug)]
pub struct VortexSharedState {
    dict_values: RwLock<FxHashMap<DictCacheKey, (ShareId, Arc<Plan>)>>,
    list_elements: RwLock<FxHashMap<(usize, ObjectId), CachedListElementsEntry>>,
    slot_cache: RwLock<FxHashMap<(usize, usize), CachedSlotEntry>>,
    chunk_offsets: RwLock<FxHashMap<usize, CachedChunkOffsetsEntry>>,
    morsel_windows: RwLock<FxHashMap<MorselWindowsKey, CachedMorselWindowsEntry>>,
    #[allow(clippy::mutable_key_type)]
    zone_proof_cache: RwLock<FxHashMap<(ObjectId, u32), FxHashMap<ExactBoundExpr, Mask>>>,
    decoded_segments: Arc<DecodedSegmentCache>,
    decoded_zone_stats: Arc<DecodedZoneStatsCache>,
    canonical_slots: Arc<CanonicalSlots>,
    preloaded_segments: Arc<FxHashMap<u32, BufferHandle>>,
    preloaded_by_object: RwLock<FxHashMap<(ObjectId, u32), BufferHandle>>,
    max_morsel_rows: Option<u64>,
    defer_canonical: bool,
    expected_workers: usize,
}

impl Default for VortexSharedState {
    fn default() -> Self {
        Self::with_preloaded_segments(FxHashMap::default())
    }
}

impl VortexSharedState {
    /// Creates a fresh `VortexSharedState`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the expected worker count used for natural chunk window splitting.
    #[must_use]
    pub fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.expected_workers = expected_workers.max(1);
        self
    }

    /// Returns the expected worker count used for natural chunk window splitting.
    #[must_use]
    pub const fn expected_workers(&self) -> usize {
        self.expected_workers
    }

    /// Creates a `VortexSharedState` pre-populated with raw segment buffers covered by the initial footer read.
    #[must_use]
    pub fn with_preloaded_segments(preloaded_segments: FxHashMap<u32, BufferHandle>) -> Self {
        Self::with_shared_segments(Arc::new(preloaded_segments))
    }

    pub(crate) fn with_shared_segments(
        preloaded_segments: Arc<FxHashMap<u32, BufferHandle>>,
    ) -> Self {
        Self {
            dict_values: RwLock::new(FxHashMap::default()),
            list_elements: RwLock::new(FxHashMap::default()),
            slot_cache: RwLock::new(FxHashMap::default()),
            chunk_offsets: RwLock::new(FxHashMap::default()),
            morsel_windows: RwLock::new(FxHashMap::default()),
            zone_proof_cache: RwLock::new(FxHashMap::default()),
            decoded_segments: Arc::new(DecodedSegmentCache::new()),
            decoded_zone_stats: Arc::new(DecodedZoneStatsCache::new()),
            canonical_slots: Arc::new(CanonicalSlots::new()),
            preloaded_segments,
            preloaded_by_object: RwLock::new(FxHashMap::default()),
            max_morsel_rows: None,
            defer_canonical: false,
            expected_workers: 1,
        }
    }

    /// Registers per-file `preloaded` tail segments under `object_id` so multiple files can safely
    /// share a single [`Arc<VortexSharedState>`] without segment-ID collisions.
    pub fn insert_preloaded_for_object(
        &self,
        object_id: ObjectId,
        preloaded: FxHashMap<u32, BufferHandle>,
    ) {
        if preloaded.is_empty() {
            return;
        }
        let mut guard = self.preloaded_by_object.write();
        for (seg_id, handle) in preloaded {
            guard.insert((object_id, seg_id), handle);
        }
    }

    /// Configures the maximum rows per natural split window (`None` by default so 1-to-1 layout
    /// chunk segments decode without `DecodedSegmentCache` retention; pass `Some(max_rows)` such as
    /// [`super::DEFAULT_MAX_MORSEL_ROWS`] when intra-chunk sub-splitting is desired).
    #[must_use]
    pub const fn with_max_morsel_rows(mut self, max_morsel_rows: Option<u64>) -> Self {
        self.max_morsel_rows = max_morsel_rows;
        self
    }

    /// Returns the maximum rows per natural split window (`None` disables sub-splitting).
    #[must_use]
    pub const fn max_morsel_rows(&self) -> Option<u64> {
        self.max_morsel_rows
    }

    /// Attaches an existing [`DecodedSegmentCache`] (e.g. sized to a per-query memory budget).
    #[must_use]
    pub fn with_decoded_segment_cache(mut self, cache: Arc<DecodedSegmentCache>) -> Self {
        self.decoded_segments = cache;
        self
    }

    /// Configures the transient byte budget of this state's [`DecodedSegmentCache`].
    #[must_use]
    pub fn with_decoded_segment_budget_bytes(mut self, budget_bytes: usize) -> Self {
        self.decoded_segments = Arc::new(DecodedSegmentCache::with_transient_budget_bytes(
            budget_bytes,
        ));
        self
    }

    /// Attaches an existing [`DecodedZoneStatsCache`] (e.g. shared across queries by a host that keeps opened files).
    #[must_use]
    pub fn with_zone_stats_cache(mut self, cache: Arc<DecodedZoneStatsCache>) -> Self {
        self.decoded_zone_stats = cache;
        self
    }

    /// Returns cached natural chunk windows for `(layout, split_cols)`, computing them at most
    /// once per file across `natural_chunk_boundaries` and all partitions' `StructLowerer::lower`.
    pub fn get_or_try_natural_windows<F>(
        &self,
        layout: &LayoutRef,
        split_cols: Option<&[FieldOrdinal]>,
        compute: F,
    ) -> VortexResult<Arc<[Range<u64>]>>
    where
        F: FnOnce() -> VortexResult<Vec<Range<u64>>>,
    {
        self.get_or_try_natural_windows_with_masks(layout, split_cols, None, compute)
    }

    /// Returns cached natural chunk windows for `(layout, split_cols, field_masks)`.
    pub fn get_or_try_natural_windows_with_masks<F>(
        &self,
        layout: &LayoutRef,
        split_cols: Option<&[FieldOrdinal]>,
        field_masks: Option<&[FieldMask]>,
        compute: F,
    ) -> VortexResult<Arc<[Range<u64>]>>
    where
        F: FnOnce() -> VortexResult<Vec<Range<u64>>>,
    {
        self.get_or_try_morsel_windows(layout, split_cols, &field_masks.into(), None, compute)
    }

    /// Share the split index across all surviving row windows. An explicit target uses
    /// different split heuristics even when it happens to equal the natural row cap.
    pub(crate) fn get_or_try_morsel_windows<F>(
        &self,
        layout: &LayoutRef,
        split_cols: Option<&[FieldOrdinal]>,
        demand: &SplitDemand<'_>,
        target: Option<u64>,
        compute: F,
    ) -> VortexResult<Arc<[Range<u64>]>>
    where
        F: FnOnce() -> VortexResult<Vec<Range<u64>>>,
    {
        let layout_ptr = Arc::as_ptr(layout) as *const () as usize;
        let cols_key = hash_split_cols_key(split_cols);
        let field_masks = demand.masks;
        let masks_key = hash_field_masks_key(field_masks);
        let key = (
            layout_ptr,
            self.max_morsel_rows,
            target,
            cols_key,
            masks_key,
            demand.lengths.clone(),
        );
        if let Some((cached_layout, cached_cols, cached_masks, windows)) =
            self.morsel_windows.read().get(&key)
            && Arc::ptr_eq(cached_layout, layout)
            && cached_cols.as_deref() == split_cols
            && cached_masks.as_deref() == field_masks
        {
            return Ok(Arc::clone(windows));
        }
        let mut guard = self.morsel_windows.write();
        if let Some((cached_layout, cached_cols, cached_masks, windows)) = guard.get(&key)
            && Arc::ptr_eq(cached_layout, layout)
            && cached_cols.as_deref() == split_cols
            && cached_masks.as_deref() == field_masks
        {
            return Ok(Arc::clone(windows));
        }
        let computed: Arc<[Range<u64>]> = Arc::from(compute()?);
        guard.insert(
            key,
            (
                Arc::clone(layout),
                split_cols.map(|c| c.to_vec().into_boxed_slice()),
                field_masks.map(|m| m.to_vec().into_boxed_slice()),
                Arc::clone(&computed),
            ),
        );
        Ok(computed)
    }

    /// Configures whether `VortexFlatLeaf::decode` preserves compressed Vortex encodings (`BitPacked`,
    /// `FoR`, `ALP`, `DateTimeParts`) instead of eagerly materializing `Canonical` arrays before
    /// predicate evaluation (requires `Scan` to carry the full `vortex-file` kernel session).
    #[must_use]
    pub const fn with_defer_canonical(mut self, defer: bool) -> Self {
        self.defer_canonical = defer;
        self
    }

    /// Returns `true` when `VortexFlatLeaf::decode` should return compressed Vortex arrays directly.
    #[must_use]
    pub const fn defer_canonical(&self) -> bool {
        self.defer_canonical
    }

    /// Memoizes a lowered `ListLayout` elements `Plan` across outer morsels so `ListLowerer`
    /// lowers multi-chunk/struct element trees once per file rather than once per morsel.
    pub fn get_or_try_insert_list_elements<F>(
        &self,
        elements_layout: &LayoutRef,
        object_id: ObjectId,
        build: F,
    ) -> VortexResult<Arc<Plan>>
    where
        F: FnOnce() -> VortexResult<Arc<Plan>>,
    {
        self.get_or_try_insert_list_elements_with_demand(elements_layout, object_id, None, build)
    }

    /// Memoizes a lowered `ListLayout` elements `Plan` scoped by its narrowed [`SubtreeDemand`]
    /// so morsels of the same query share one lowered element tree while distinct queries sharing
    /// a [`VortexSharedState`] never observe stale element pruning.
    pub fn get_or_try_insert_list_elements_with_demand<F>(
        &self,
        elements_layout: &LayoutRef,
        object_id: ObjectId,
        demand: Option<&Arc<SubtreeDemand>>,
        build: F,
    ) -> VortexResult<Arc<Plan>>
    where
        F: FnOnce() -> VortexResult<Arc<Plan>>,
    {
        let key = (
            Arc::as_ptr(elements_layout) as *const () as usize,
            object_id,
        );
        // A field table owns its shared state. Retaining its plan here
        // would keep the entire execution alive. Share only live children
        // and retain at most one generation per physical element layout.
        let active = |(layout, cached, plan): &CachedListElementsEntry| {
            (Arc::ptr_eq(layout, elements_layout) && cached.as_deref() == demand.map(Arc::as_ref))
                .then(|| plan.upgrade())
                .flatten()
        };
        if let Some(plan) = self.list_elements.read().get(&key).and_then(active) {
            return Ok(plan);
        }
        let built = build()?;
        let mut guard = self.list_elements.write();
        if let Some(plan) = guard.get(&key).and_then(active) {
            return Ok(plan);
        }
        guard.insert(
            key,
            (
                Arc::clone(elements_layout),
                demand.cloned(),
                Arc::downgrade(&built),
            ),
        );
        Ok(built)
    }

    /// Memoizes `parent.slot(slot_idx)` across morsels (retaining `Arc::clone(parent)` inside the
    /// entry so the pointer key is ABA-proof for the lifetime of `VortexSharedState`).
    pub fn get_or_try_slot(
        &self,
        parent: &LayoutRef,
        slot_idx: usize,
    ) -> VortexResult<Option<LayoutRef>> {
        let key = (Arc::as_ptr(parent) as *const () as usize, slot_idx);
        if let Some((_, cached)) = self.slot_cache.read().get(&key) {
            return Ok(cached.clone());
        }
        let resolved = parent.slot(slot_idx)?;
        let mut guard = self.slot_cache.write();
        let (_, entry) = guard
            .entry(key)
            .or_insert_with(|| (Arc::clone(parent), resolved.clone()));
        Ok(entry.clone())
    }

    /// Memoizes cumulative child row offsets (`len = nchildren + 1`) for a `ChunkedLayout` so
    /// `ChunkedLowerer` resolves morsel windows via $O(\log C)$ binary search instead of $O(C)$ scans.
    #[must_use]
    pub fn get_or_build_chunk_offsets(
        &self,
        layout: &LayoutRef,
        chunked: &ChunkedLayout,
    ) -> Arc<[u64]> {
        let key = Arc::as_ptr(layout) as *const () as usize;
        if let Some((_, offsets)) = self.chunk_offsets.read().get(&key) {
            return Arc::clone(offsets);
        }
        let n = chunked.nchildren();
        let mut offsets = Vec::with_capacity(n + 1);
        let mut acc = 0_u64;
        offsets.push(0);
        for idx in 0..n {
            acc = acc.saturating_add(chunked.child_row_count(idx));
            offsets.push(acc);
        }
        let arc_offsets: Arc<[u64]> = Arc::from(offsets);
        let mut guard = self.chunk_offsets.write();
        let (_, stored) = guard
            .entry(key)
            .or_insert_with(|| (Arc::clone(layout), Arc::clone(&arc_offsets)));
        Arc::clone(stored)
    }

    /// Looks up a previously evaluated file-wide static zone proof mask by `(stats_seg_id, proof)` (`ObjectId(0)`).
    #[must_use]
    #[allow(clippy::mutable_key_type)]
    pub fn get_zone_proof(&self, stats_seg_id: u32, proof: &ExactBoundExpr) -> Option<Mask> {
        self.get_zone_proof_for_object(ObjectId(0), stats_seg_id, proof)
    }

    /// Looks up a previously evaluated file-wide static zone proof mask by `(object_id, stats_seg_id, proof)`.
    #[must_use]
    #[allow(clippy::mutable_key_type)]
    pub fn get_zone_proof_for_object(
        &self,
        object_id: ObjectId,
        stats_seg_id: u32,
        proof: &ExactBoundExpr,
    ) -> Option<Mask> {
        self.zone_proof_cache
            .read()
            .get(&(object_id, stats_seg_id))
            .and_then(|m| m.get(proof))
            .cloned()
    }

    /// Stores a file-wide static zone proof mask keyed by `(stats_seg_id, proof)` (`ObjectId(0)`).
    #[allow(clippy::mutable_key_type)]
    pub fn insert_zone_proof(&self, stats_seg_id: u32, proof: ExactBoundExpr, mask: Mask) {
        self.insert_zone_proof_for_object(ObjectId(0), stats_seg_id, proof, mask);
    }

    /// Stores a file-wide static zone proof mask keyed by `(object_id, stats_seg_id, proof)`.
    #[allow(clippy::mutable_key_type)]
    pub fn insert_zone_proof_for_object(
        &self,
        object_id: ObjectId,
        stats_seg_id: u32,
        proof: ExactBoundExpr,
        mask: Mask,
    ) {
        self.zone_proof_cache
            .write()
            .entry((object_id, stats_seg_id))
            .or_default()
            .entry(proof)
            .or_insert(mask);
    }

    /// Looks up a preloaded raw segment buffer by `segment_id` (falling back to single-file `preloaded_segments`).
    #[must_use]
    pub fn get_preloaded(&self, segment_id: u32) -> Option<BufferHandle> {
        self.preloaded_segments.get(&segment_id).cloned()
    }

    /// Looks up a preloaded raw segment buffer by `(object_id, segment_id)`, checking per-object
    /// registrations first and falling back to single-file `preloaded_segments`.
    #[must_use]
    pub fn get_preloaded_for_object(
        &self,
        object_id: ObjectId,
        segment_id: u32,
    ) -> Option<BufferHandle> {
        if self
            .has_preloaded_by_object
            .load(std::sync::atomic::Ordering::Acquire)
            && let Some(buf) = self.preloaded_by_object.read().get(&(object_id, segment_id))
        {
            return Some(buf.clone());
        }
        self.preloaded_segments.get(&segment_id).cloned()
    }

    /// Returns the shared [`DecodedSegmentCache`].
    #[must_use]
    pub fn decoded_segments(&self) -> &Arc<DecodedSegmentCache> {
        &self.decoded_segments
    }

    /// Returns the shared [`DecodedZoneStatsCache`].
    #[must_use]
    pub fn decoded_zone_stats(&self) -> &Arc<DecodedZoneStatsCache> {
        &self.decoded_zone_stats
    }

    /// Returns the file-shared singleflight [`CanonicalSlots`] cache for dictionary values.
    #[must_use]
    pub fn canonical_slots(&self) -> &Arc<CanonicalSlots> {
        &self.canonical_slots
    }

    /// Looks up or initializes the `(ShareId, values_plan)` for an ABA-safe, [`ObjectId`]-scoped [`DictCacheKey`].
    pub fn get_or_try_insert_dict<F>(
        &self,
        key: DictCacheKey,
        init: F,
    ) -> VortexResult<(ShareId, Arc<Plan>)>
    where
        F: FnOnce() -> VortexResult<(ShareId, Arc<Plan>)>,
    {
        if let Some(existing) = self.dict_values.read().get(&key).cloned() {
            return Ok(existing);
        }
        let built = init()?;
        let mut guard = self.dict_values.write();
        let entry = guard.entry(key).or_insert_with(|| built.clone());
        Ok(entry.clone())
    }
}

/// Context passed to [`VortexLayoutLowerer::lower`] during recursive layout lowering.
#[derive(Clone)]
pub struct VortexLowerCx {
    registry: VortexLowererRegistry,
    segments: Arc<dyn SegmentSource>,
    segment_map: Arc<[SegmentSpec]>,
    session: VortexSession,
    object_id: ObjectId,
    next_share_id: Arc<AtomicU64>,
    row_window: Option<Range<u64>>,
    target_morsel_rows: Option<u64>,
    retain_segments: bool,
    in_list_elements: bool,
    is_partitioned_struct: bool,
    is_exhaustive_morsel_split: bool,
    skip_zone_evidence: bool,
    split_cols: Option<Arc<[FieldOrdinal]>>,
    demand: Option<Arc<SubtreeDemand>>,
    object_identity: Option<scandal::io::ObjectIdentity>,
    shared_state: Arc<VortexSharedState>,
}

impl fmt::Debug for VortexLowerCx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexLowerCx")
            .field("object_id", &self.object_id)
            .field("row_window", &self.row_window)
            .field("has_demand", &self.demand.is_some())
            .finish_non_exhaustive()
    }
}

impl VortexLowerCx {
    /// Creates a new lowering context.
    #[must_use]
    pub fn new(
        registry: &VortexLowererRegistry,
        segments: Arc<dyn SegmentSource>,
        segment_map: Arc<[SegmentSpec]>,
        session: &VortexSession,
        object_id: ObjectId,
        next_share_id: Arc<AtomicU64>,
    ) -> Self {
        Self {
            registry: registry.clone(),
            segments,
            segment_map,
            session: session.clone(),
            object_id,
            next_share_id,
            row_window: None,
            target_morsel_rows: Some(super::DEFAULT_VORTEX_MORSEL_ROWS),
            retain_segments: false,
            in_list_elements: false,
            is_partitioned_struct: false,
            is_exhaustive_morsel_split: false,
            skip_zone_evidence: false,
            split_cols: None,
            demand: None,
            object_identity: None,
            shared_state: Arc::new(VortexSharedState::new()),
        }
    }

    /// Attaches an optional physical storage [`scandal::io::ObjectIdentity`] propagated to lowered
    /// top-level [`crate::VortexFieldSource`] and [`crate::VortexFlatLeaf`] plan slices for KV caching.
    #[must_use]
    pub fn with_object_identity(
        mut self,
        object_identity: Option<scandal::io::ObjectIdentity>,
    ) -> Self {
        self.object_identity = object_identity;
        self
    }

    /// Returns the optional physical storage [`scandal::io::ObjectIdentity`], if configured.
    #[must_use]
    pub const fn object_identity(&self) -> Option<&scandal::io::ObjectIdentity> {
        self.object_identity.as_ref()
    }

    /// Attaches an optional narrowed [`SubtreeDemand`] (`row_predicates`, `SubtreeOutput`, and
    /// `field_masks`) scoped to the layout currently being lowered.
    #[must_use]
    pub(crate) fn with_demand(mut self, demand: Option<Arc<SubtreeDemand>>) -> Self {
        self.demand = demand;
        self
    }

    /// Returns the optional [`SubtreeDemand`] narrowed to the current layout subtree.
    #[must_use]
    pub fn demand(&self) -> Option<&SubtreeDemand> {
        self.demand.as_deref()
    }

    /// Returns the `Arc`-wrapped [`SubtreeDemand`] if configured on this context.
    #[must_use]
    pub const fn demand_arc(&self) -> Option<&Arc<SubtreeDemand>> {
        self.demand.as_ref()
    }

    /// Configures the top-level columns whose chunk boundaries drive `StructLowerer` partitioning
    /// (typically derived from the layout demand).
    #[must_use]
    pub fn with_split_cols(mut self, cols: Option<Arc<[FieldOrdinal]>>) -> Self {
        self.split_cols = cols;
        self
    }

    /// Returns the optional explicit column list used for chunk-boundary discovery.
    #[must_use]
    pub fn split_cols(&self) -> Option<&[FieldOrdinal]> {
        self.split_cols.as_deref()
    }

    /// Configures the target morsel row count (`None` preserves natural layout chunk boundaries).
    #[must_use]
    pub const fn with_target_morsel_rows(mut self, target_morsel_rows: Option<u64>) -> Self {
        self.target_morsel_rows = target_morsel_rows;
        self
    }

    /// Returns the configured target morsel row count (`None` disables sub-chunk morsel splitting).
    #[must_use]
    pub const fn target_morsel_rows(&self) -> Option<u64> {
        self.target_morsel_rows
    }

    /// Marks this lowering context as already inside a morsel-partitioned top-level struct window.
    #[must_use]
    pub const fn with_partitioned_struct(mut self) -> Self {
        self.is_partitioned_struct = true;
        self
    }

    /// Returns `true` if `StructLowerer` has already partitioned the enclosing struct into morsels.
    #[must_use]
    pub const fn is_partitioned_struct(&self) -> bool {
        self.is_partitioned_struct
    }

    /// Marks `row_window` as one slice of an exhaustive, disjoint morsel partition covering `0..full_rows`
    /// of the enclosing layout (as opposed to an external partial `row_range` filter).
    #[must_use]
    pub(crate) const fn with_exhaustive_morsel_split(mut self, exhaustive: bool) -> Self {
        self.is_exhaustive_morsel_split = exhaustive;
        self
    }

    /// Returns `true` when `row_window` comes solely from an exhaustive disjoint morsel split of `0..full_rows`.
    #[must_use]
    pub const fn is_exhaustive_morsel_split(&self) -> bool {
        self.is_exhaustive_morsel_split
    }

    /// Offset, size and validity buffers do not describe data zones.
    #[must_use]
    pub(crate) const fn with_skip_zone_evidence(mut self, skip: bool) -> Self {
        self.skip_zone_evidence = skip;
        self
    }

    /// Only physical metadata such as offsets and validity omits zone descriptors.
    /// A narrowed projection can still supply evidence to a parent aggregate or filter.
    #[must_use]
    pub fn should_skip_zone_evidence(&self) -> bool {
        self.skip_zone_evidence
    }

    /// Attaches an optional `[lo..hi)` row window and shared state for morsel-partitioned lowering.
    #[must_use]
    pub(crate) fn with_window_and_state(
        mut self,
        row_window: Option<Range<u64>>,
        shared_state: Arc<VortexSharedState>,
    ) -> Self {
        self.row_window = row_window;
        self.shared_state = shared_state;
        self
    }

    /// Narrow a physical window without transferring a whole-domain proof.
    #[must_use]
    pub fn with_row_window(&self, row_window: Option<Range<u64>>) -> Self {
        let mut child = self.window(row_window);
        if child.row_window != self.row_window
            && let Some(demand) = child.demand.take()
        {
            child.demand = Some(Arc::new(
                Arc::unwrap_or_clone(demand).with_row_restriction(),
            ));
        }
        child
    }

    /// A partition of an exhaustive layout, or a translation of its coordinates.
    pub(crate) fn window(&self, row_window: Option<Range<u64>>) -> Self {
        Self {
            row_window,
            ..self.clone()
        }
    }

    /// Offsets, sizes and validity have their own physical coordinates.
    #[must_use]
    pub fn metadata(&self, window: Option<Range<u64>>) -> Self {
        self.window(window)
            .with_partitioned_struct()
            .with_skip_zone_evidence(true)
            .with_demand(None)
            .with_object_identity(None)
    }

    /// Bind list elements. Only a complete, non-nullable offset mapping
    /// can pass a whole-list reduction into the element domain.
    #[must_use]
    pub fn list_elements(&self, dtype: &DType, exhaustive_offsets: bool) -> Self {
        let demand = self
            .demand()
            .map(|q| Arc::new(q.narrow_list_elements_for_layout(dtype, exhaustive_offsets)));
        self.window(None)
            .with_partitioned_struct()
            .with_exhaustive_morsel_split(false)
            .with_in_list_elements()
            .with_demand(demand)
            .with_object_identity(None)
    }

    /// Marks lowered `FlatLayout` leaves in this subtree (e.g. `Dict` `values` or `List` `elements`)
    /// to retain decoded segment arrays across morsels in [`DecodedSegmentCache`].
    #[must_use]
    pub fn with_retained_segments(mut self) -> Self {
        self.retain_segments = true;
        self
    }

    /// Returns `true` if `FlatLayout` leaves should retain decoded segments in [`DecodedSegmentCache`].
    #[must_use]
    pub fn retain_segments(&self) -> bool {
        self.retain_segments
    }

    /// Marks this lowering context as inside a [`Plan::List`] `elements` subtree so `FlatLayout`
    /// leaves sliced across multiple outer chunks automatically cache in [`DecodedSegmentCache`].
    #[must_use]
    pub const fn with_in_list_elements(mut self) -> Self {
        self.in_list_elements = true;
        self
    }

    /// Returns `true` when lowering inside a [`Plan::List`] `elements` subtree.
    #[must_use]
    pub const fn in_list_elements(&self) -> bool {
        self.in_list_elements
    }

    /// Recursively lowers a child `LayoutRef` using the registered lowerers.
    pub fn lower(&self, layout: &LayoutRef) -> VortexResult<Arc<Plan>> {
        self.registry.lower(layout, self)
    }

    /// Returns the active `[lo..hi)` row window if scoped to a sub-range of `layout`.
    #[must_use]
    pub fn row_window(&self) -> Option<Range<u64>> {
        self.row_window.clone()
    }

    /// Returns the shared [`VortexSharedState`].
    #[must_use]
    pub fn shared_state(&self) -> &Arc<VortexSharedState> {
        &self.shared_state
    }

    /// Returns the segment source for reading Vortex segments.
    #[must_use]
    pub fn segments(&self) -> &Arc<dyn SegmentSource> {
        &self.segments
    }

    /// Returns the file's `SegmentSpec` table for O(1) segment byte-range lookup.
    #[must_use]
    pub fn segment_map(&self) -> &Arc<[SegmentSpec]> {
        &self.segment_map
    }

    /// Returns the `VortexSession`.
    #[must_use]
    pub fn session(&self) -> &VortexSession {
        &self.session
    }

    /// Returns the `ObjectId` of the file being lowered.
    #[must_use]
    pub fn object_id(&self) -> ObjectId {
        self.object_id
    }

    /// Returns the shared `ShareId` counter.
    #[must_use]
    pub fn next_share_id(&self) -> &Arc<AtomicU64> {
        &self.next_share_id
    }

    /// Allocates a fresh [`ShareId`] for `Plan::Dict`.
    #[must_use]
    pub fn alloc_share_id(&self) -> ShareId {
        ShareId(self.next_share_id.fetch_add(1, Ordering::Relaxed))
    }

    /// Returns a reference to the [`VortexLowererRegistry`].
    #[must_use]
    pub fn registry(&self) -> &VortexLowererRegistry {
        &self.registry
    }
}

/// Public plug-in trait for lowering a Vortex `LayoutRef` (identified by [`LayoutId`])
/// into a `scandal::Plan` and its 6 plug-in traits.
pub trait VortexLayoutLowerer: Send + Sync + fmt::Debug + 'static {
    /// The Vortex [`LayoutId`] handled by this lowerer.
    fn id(&self) -> LayoutId;

    /// Lowers `layout` into a `scandal::Plan`.
    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>>;
}

/// Registry of [`VortexLayoutLowerer`]s keyed by Vortex [`LayoutId`].
///
/// Pre-populated via [`VortexLowererRegistry::with_builtins`] with built-in lowerers
/// (`Flat`, `Struct`, `Chunked`, `Dict`, `List`, `ListView`, `Zoned`, `LegacyStats`, `Indexed`),
/// and extensible with custom user-defined Vortex layouts targeting `scandal::Plan`.
#[derive(Debug, Default, Clone)]
pub struct VortexLowererRegistry {
    lowerers: Arc<FxHashMap<LayoutId, Arc<dyn VortexLayoutLowerer>>>,
    builtin: bool,
}

impl VortexLowererRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a registry pre-populated with all built-in Vortex layout lowerers.
    #[must_use]
    pub fn with_builtins() -> Self {
        let mut reg = Self::new();
        reg.register(Arc::new(FlatLowerer))
            .register(Arc::new(StructLowerer))
            .register(Arc::new(ChunkedLowerer))
            .register(Arc::new(DictLowerer))
            .register(Arc::new(ListLowerer))
            .register(Arc::new(ListViewLowerer))
            .register(Arc::new(ZonedLowerer))
            .register(Arc::new(LegacyStatsLowerer))
            .register(Arc::new(IndexedLowerer));
        reg.builtin = true;
        reg
    }

    /// Only the unmodified built-ins guarantee the native physical row mapping.
    pub(crate) const fn is_builtin(&self) -> bool {
        self.builtin
    }

    /// Registers (or replaces) a [`VortexLayoutLowerer`] for its [`LayoutId`].
    pub fn register(&mut self, lowerer: Arc<dyn VortexLayoutLowerer>) -> &mut Self {
        self.builtin = false;
        Arc::make_mut(&mut self.lowerers).insert(lowerer.id(), lowerer);
        self
    }

    /// Looks up a lowerer by [`LayoutId`].
    #[must_use]
    pub fn get(&self, id: &LayoutId) -> Option<&Arc<dyn VortexLayoutLowerer>> {
        self.lowerers.get(id)
    }

    /// Lowers `layout` using the registered lowerer for `layout.encoding_id()`.
    pub fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        let id = layout.encoding_id();
        let Some(lowerer) = self.lowerers.get(&id) else {
            vortex_bail!("no VortexLayoutLowerer registered for layout id `{id}`");
        };
        lowerer.lower(layout, cx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::ArrayContext;
    use vortex_array::IntoArray;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_error::VortexResult;
    use vortex_layout::LayoutRef;
    use vortex_layout::layouts::flat::FlatLayout;
    use vortex_layout::segments::SegmentId;
    use vortex_session::registry::ReadContext;

    use scandal::io::ObjectId;
    use scandal::plan::{PinnedArcKey, Plan, ShareId};

    use super::{DecodedSegmentCache, DictCacheKey, VortexSharedState};

    #[test]
    fn a_small_view_cannot_hide_its_segment_from_either_tier() -> VortexResult<()> {
        let cache = DecodedSegmentCache::with_budgets(1024, 1024);
        let data = PrimitiveArray::from_iter(0..4096_i64).into_array();
        for pin in [true, false] {
            let view = cache.decode_segment(ObjectId(1), 42, pin, 32768, || data.slice(0..16))?;
            assert_eq!(view.len(), 16);
            assert!(cache.get_for_object(ObjectId(1), 42).is_none());
        }
        Ok(())
    }

    #[test]
    fn decoded_segment_cache_caps_pinned_budget_and_falls_back_to_transient() -> VortexResult<()> {
        // Each 128-element i64 PrimitiveArray weighs 1,024 bytes.
        // Pinned budget = 2,500 bytes (fits at most 2 pinned entries = 2,048 bytes).
        // Transient budget = 2,500 bytes (fits at most 2 transient overflow entries = 2,048 bytes).
        let cache = DecodedSegmentCache::with_budgets(2_500, 2_500);
        for seg in 0..5_u32 {
            let base = i64::from(seg) * 1_000;
            let _ = cache.get_or_try_insert_for_object_opts(ObjectId(1), seg, true, || {
                Ok(PrimitiveArray::from_iter(base..(base + 128)).into_array())
            })?;
        }

        assert!(
            cache.pinned_bytes() <= cache.pinned_budget_bytes(),
            "pinned_bytes {} exceeded pinned_budget_bytes {}",
            cache.pinned_bytes(),
            cache.pinned_budget_bytes()
        );
        assert_eq!(cache.pinned_len(), 2);
        assert!(cache.get_pinned_for_object(ObjectId(1), 0).is_some());
        assert!(cache.get_pinned_for_object(ObjectId(1), 1).is_some());
        // Overflow `pin = true` insertions fell back to `transient` (so `get_pinned` is `None` and
        // `transient_bytes` stays within `transient_budget_bytes`).
        assert!(cache.get_pinned_for_object(ObjectId(1), 2).is_none());
        assert!(
            cache.transient_bytes() <= cache.transient_budget_bytes(),
            "transient_bytes {} exceeded transient_budget_bytes {}",
            cache.transient_bytes(),
            cache.transient_budget_bytes()
        );
        assert!(cache.transient_len() <= 2);

        // ObjectId isolation: segment 0 on ObjectId(2) must NOT collide with ObjectId(1).
        assert!(cache.get_for_object(ObjectId(2), 0).is_none());
        Ok(())
    }

    #[test]
    fn dict_cache_key_isolates_object_ids_and_pins_layout_arc() -> VortexResult<()> {
        let state = VortexSharedState::new();
        let dt = DType::Primitive(PType::I32, Nullability::NonNullable);
        let dummy = || Arc::new(Plan::Empty { dtype: dt.clone() });

        let (s1, _) = state
            .get_or_try_insert_dict(DictCacheKey::Segment(ObjectId(1), 7), || {
                Ok((ShareId(11), dummy()))
            })?;
        let (s2, _) = state
            .get_or_try_insert_dict(DictCacheKey::Segment(ObjectId(2), 7), || {
                Ok((ShareId(22), dummy()))
            })?;
        assert_eq!(s1, ShareId(11));
        assert_eq!(s2, ShareId(22));

        let read_ctx = ReadContext::new(ArrayContext::empty().to_ids());
        let layout: LayoutRef =
            FlatLayout::new(4, dt.clone(), SegmentId::from(0_u32), read_ctx).into_layout();
        let weak = Arc::downgrade(&layout);
        let key = DictCacheKey::Layout(ObjectId(3), PinnedArcKey::new(layout));
        let (s3, _) = state.get_or_try_insert_dict(key, || Ok((ShareId(33), dummy())))?;
        assert_eq!(s3, ShareId(33));
        assert!(
            weak.upgrade().is_some(),
            "DictCacheKey::Layout must keep LayoutRef pinned inside VortexSharedState"
        );
        Ok(())
    }
}
