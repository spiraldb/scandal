//! Shared scan-scoped state for Vortex layout lowering.

use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHasher};
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_layout::LayoutRef;

use scandal::cache::DecodedSegmentCache;
use scandal::format::SubtreeDemand;
use scandal::io::ObjectId;
use scandal::plan::{FieldMask, FieldOrdinal, Plan, ShareId, ZoneBounds};

use super::DictCacheKey;
use super::zone_cache::DecodedZoneStatsCache;
use crate::splits::SplitDemand;

type CachedSlotEntry = (LayoutRef, Option<LayoutRef>);
type CachedMorselWindowsEntry = (
    LayoutRef,
    Option<Box<[FieldOrdinal]>>,
    Option<Box<[FieldMask]>>,
    Arc<[Range<u64>]>,
);
type CachedListElementsEntry = (LayoutRef, Option<Arc<SubtreeDemand>>, Weak<Plan>);

type MorselWindowsKey = (usize, Option<u64>, Option<u64>, u64, u64, Vec<FieldOrdinal>);

fn hash_split_cols_key(split_cols: Option<&[FieldOrdinal]>) -> u64 {
    let mut hasher = FxHasher::default();
    split_cols.hash(&mut hasher);
    hasher.finish()
}

fn hash_field_masks_key(field_masks: Option<&[FieldMask]>) -> u64 {
    let Some(masks) = field_masks else {
        return 0;
    };
    let mut hasher = FxHasher::default();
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
/// cached decoded data segments, cached `LayoutRef` slots, and
/// cached decoded `ZonedLayout` statistics.
#[derive(Debug)]
pub struct VortexSharedState {
    dict_values: RwLock<FxHashMap<DictCacheKey, (ShareId, Arc<Plan>)>>,
    list_elements: RwLock<FxHashMap<(usize, ObjectId), CachedListElementsEntry>>,
    slot_cache: RwLock<FxHashMap<(usize, usize), CachedSlotEntry>>,
    morsel_windows: RwLock<FxHashMap<MorselWindowsKey, CachedMorselWindowsEntry>>,
    decoded_segments: OnceLock<Arc<DecodedSegmentCache>>,
    decoded_zone_stats: OnceLock<Arc<DecodedZoneStatsCache>>,
    preloaded_segments: Arc<FxHashMap<u32, BufferHandle>>,
    preloaded_by_object: OnceLock<RwLock<FxHashMap<(ObjectId, u32), BufferHandle>>>,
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
            morsel_windows: RwLock::new(FxHashMap::default()),
            decoded_segments: OnceLock::new(),
            decoded_zone_stats: OnceLock::new(),
            preloaded_segments,
            preloaded_by_object: OnceLock::new(),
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
        let mut guard = self
            .preloaded_by_object
            .get_or_init(Default::default)
            .write();
        for (seg_id, handle) in preloaded {
            guard.insert((object_id, seg_id), handle);
        }
    }

    /// Configures the maximum rows per natural split window (`None` by default so 1-to-1 layout
    /// chunk segments decode without `DecodedSegmentCache` retention; pass `Some(max_rows)` such as
    /// [`crate::DEFAULT_MAX_MORSEL_ROWS`] when intra-chunk sub-splitting is desired).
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
        self.decoded_segments = OnceLock::from(cache);
        self
    }

    /// Configures the transient byte budget of this state's [`DecodedSegmentCache`].
    #[must_use]
    pub fn with_decoded_segment_budget_bytes(mut self, budget_bytes: usize) -> Self {
        self.decoded_segments = OnceLock::from(Arc::new(
            DecodedSegmentCache::with_transient_budget_bytes(budget_bytes),
        ));
        self
    }

    /// Attaches an existing [`DecodedZoneStatsCache`] (e.g. shared across queries by a host that keeps opened files).
    #[must_use]
    pub fn with_zone_stats_cache(mut self, cache: Arc<DecodedZoneStatsCache>) -> Self {
        self.decoded_zone_stats = OnceLock::from(cache);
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
        // Public callbacks can populate the same index as StructLowerer.
        // Validate once before publication. Empty layouts may retain their
        // single zero-length struct window.
        let rows = layout.row_count();
        vortex_ensure!(
            (rows == 0 && matches!(computed.as_ref(), [range] if *range == (0..0)))
                || ZoneBounds::Ragged(Arc::clone(&computed)).covers(rows),
            "Vortex split windows must partition all {rows} layout rows"
        );
        guard.insert(
            key,
            (
                Arc::clone(layout),
                split_cols.map(Box::from),
                field_masks.map(Box::from),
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

    /// Non-blocking slot lookup for read previewing: uses the cached slot when unlocked and falls
    /// back to reading the resident FlatBuffer directly without acquiring a write lock.
    pub(crate) fn peek_slot(
        &self,
        parent: &LayoutRef,
        slot_idx: usize,
    ) -> VortexResult<Option<LayoutRef>> {
        let key = (Arc::as_ptr(parent) as *const () as usize, slot_idx);
        if let Some(guard) = self.slot_cache.try_read()
            && let Some((_, cached)) = guard.get(&key)
        {
            return Ok(cached.clone());
        }
        parent.slot(slot_idx)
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
        self.preloaded_by_object
            .get()
            .and_then(|map| map.read().get(&(object_id, segment_id)).cloned())
            .or_else(|| self.preloaded_segments.get(&segment_id).cloned())
    }

    /// A contended registration leaves the preview cost unknown.
    pub(crate) fn try_is_preloaded(&self, object_id: ObjectId, segment_id: u32) -> Option<bool> {
        if self.preloaded_segments.contains_key(&segment_id) {
            return Some(true);
        }
        let Some(map) = self.preloaded_by_object.get() else {
            return Some(false);
        };
        Some(map.try_read()?.contains_key(&(object_id, segment_id)))
    }

    /// Preview without initializing the cache or waiting for another worker to do so.
    pub(crate) fn resident_decoded_segments(&self) -> Option<&DecodedSegmentCache> {
        self.decoded_segments.get().map(Arc::as_ref)
    }

    /// Returns the shared [`DecodedSegmentCache`].
    #[must_use]
    pub fn decoded_segments(&self) -> &Arc<DecodedSegmentCache> {
        self.decoded_segments
            .get_or_init(|| Arc::new(DecodedSegmentCache::new()))
    }

    /// Returns the shared [`DecodedZoneStatsCache`].
    #[must_use]
    pub fn decoded_zone_stats(&self) -> &Arc<DecodedZoneStatsCache> {
        self.decoded_zone_stats.get_or_init(Default::default)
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
