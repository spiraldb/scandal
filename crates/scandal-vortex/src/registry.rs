//! Extensible registry for lowering Vortex `LayoutRef`s into `scandal::Plan`.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::ArrayRef;
use vortex_array::arrays::StructArray;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::SegmentSpec;
use vortex_layout::layouts::chunked::ChunkedLayout;
use vortex_layout::segments::SegmentSource;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::compile::ZoneStats;
use scandal::io::ObjectId;
use scandal::plan::{FieldId, Plan, ShareId};

use super::leaf::FlatLowerer;
use super::list_pack::{ListLowerer, ListViewLowerer};
use super::stats::{LegacyStatsLowerer, ZonedLowerer};
use super::{ChunkedLowerer, DictLowerer, IndexedLowerer, StructLowerer};

const DECODED_CACHE_SHARDS: usize = 32;

/// Sharded scan-scoped singleflight cache of decoded Vortex `FlatLayout` segment arrays,
/// keyed by `SegmentId` (`u32`).
///
/// 32 independent `parking_lot::Mutex` shards eliminate cross-segment lock contention across 16+
/// worker threads while guaranteeing that two workers hitting the same shared segment (e.g.,
/// dictionary `values` or a coarse monotonic chunk spanning multiple morsels) decode it once.
#[derive(Debug)]
pub struct DecodedSegmentCache {
    shards: [Mutex<FxHashMap<u32, ArrayRef>>; DECODED_CACHE_SHARDS],
}

impl Default for DecodedSegmentCache {
    fn default() -> Self {
        Self::new()
    }
}

impl DecodedSegmentCache {
    /// Creates an empty 32-shard `DecodedSegmentCache`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(FxHashMap::default())),
        }
    }

    #[inline]
    const fn shard_idx(segment_id: u32) -> usize {
        ((segment_id.wrapping_mul(0x9E37_79B9)) >> 27) as usize
    }

    /// Looks up a previously decoded segment array by `segment_id`.
    #[must_use]
    pub fn get(&self, segment_id: u32) -> Option<ArrayRef> {
        self.shards[Self::shard_idx(segment_id)]
            .lock()
            .get(&segment_id)
            .cloned()
    }

    /// Inserts or returns the cached decoded segment array for `segment_id` (singleflight per shard).
    pub fn get_or_try_insert_with<F>(&self, segment_id: u32, decode: F) -> VortexResult<ArrayRef>
    where
        F: FnOnce() -> VortexResult<ArrayRef>,
    {
        let mut guard = self.shards[Self::shard_idx(segment_id)].lock();
        if let Some(existing) = guard.get(&segment_id) {
            return Ok(existing.clone());
        }
        let decoded = decode()?;
        guard.insert(segment_id, decoded.clone());
        Ok(decoded)
    }
}

/// Pre-materialized columnar zone-stat arrays (`min`, `max`, `null_count`, `nan_count`) built once
/// via [`ZoneStats::bind_stat_array`] when populating [`DecodedZoneStatsCache`] so repeated
/// file-open zone pruning and per-morsel `bind_zone_stat` clone/slice `ArrayRef`s in $O(1)$.
#[derive(Clone, Debug, Default)]
pub struct PrebuiltZoneStatColumns {
    pub col_dtype: Option<vortex_array::dtype::DType>,
    pub min_arr: Option<ArrayRef>,
    pub max_arr: Option<ArrayRef>,
    pub null_count_arr: Option<ArrayRef>,
    pub nan_count_arr: Option<ArrayRef>,
}

type CachedZoneStatsEntry = (StructArray, Arc<[ZoneStats]>, Arc<PrebuiltZoneStatColumns>);
type CachedSlotEntry = (LayoutRef, Option<LayoutRef>);
type CachedChunkOffsetsEntry = (LayoutRef, Arc<[u64]>);

/// Concurrent cache of decoded `ZonedLayout` statistics tables and extracted [`ZoneStats`]
/// keyed by `u32` `SegmentId`.
///
/// Eliminates redundant FlatBuffer deserialization + `ZoneStats` extraction across morsels of a
/// partitioned scan (e.g. `3,750` morsels $\times 3$ columns = `11,250` redundant decodes on
/// `SF=10` `lineitem`) and across repeated queries on a cached Vortex file.
#[derive(Debug, Default)]
pub struct DecodedZoneStatsCache {
    entries: RwLock<FxHashMap<u32, CachedZoneStatsEntry>>,
}

impl DecodedZoneStatsCache {
    /// Creates an empty `DecodedZoneStatsCache`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if `segment_id` is already cached.
    #[must_use]
    pub fn contains(&self, segment_id: u32) -> bool {
        self.entries.read().contains_key(&segment_id)
    }

    /// Looks up a cached `(StructArray, Arc<[ZoneStats]>)` by `segment_id`.
    #[must_use]
    pub fn get(&self, segment_id: u32) -> Option<(StructArray, Arc<[ZoneStats]>)> {
        self.entries
            .read()
            .get(&segment_id)
            .map(|(st, zs, _)| (st.clone(), Arc::clone(zs)))
    }

    /// Looks up the full cached `(StructArray, Arc<[ZoneStats]>, Arc<PrebuiltZoneStatColumns>)` entry.
    #[must_use]
    pub fn get_full(
        &self,
        segment_id: u32,
    ) -> Option<(StructArray, Arc<[ZoneStats]>, Arc<PrebuiltZoneStatColumns>)> {
        self.entries.read().get(&segment_id).cloned()
    }

    /// Inserts a decoded `(StructArray, Arc<[ZoneStats]>)` under `segment_id`.
    pub fn insert(&self, segment_id: u32, table: StructArray, stats: Arc<[ZoneStats]>) {
        self.insert_with_prebuilt(
            segment_id,
            table,
            stats,
            Arc::new(PrebuiltZoneStatColumns::default()),
        );
    }

    /// Inserts a decoded `(StructArray, Arc<[ZoneStats]>, Arc<PrebuiltZoneStatColumns>)` under `segment_id`.
    pub fn insert_with_prebuilt(
        &self,
        segment_id: u32,
        table: StructArray,
        stats: Arc<[ZoneStats]>,
        prebuilt: Arc<PrebuiltZoneStatColumns>,
    ) {
        self.entries
            .write()
            .entry(segment_id)
            .or_insert((table, stats, prebuilt));
    }

    /// Returns the number of distinct `SegmentId`s decoded into this cache.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.read().len()
    }

    /// Returns `true` when zero `SegmentId`s are cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }
}

/// Shared scan-scoped state for `Dict` `ShareId`s, preloaded initial-tail segments,
/// cached decoded data segments, cached `LayoutRef` slots / cumulative chunk offsets, and
/// cached decoded `ZonedLayout` statistics.
#[derive(Debug, Default)]
pub struct VortexSharedState {
    dict_values: RwLock<FxHashMap<usize, (ShareId, Arc<Plan>)>>,
    slot_cache: RwLock<FxHashMap<(usize, usize), CachedSlotEntry>>,
    chunk_offsets: RwLock<FxHashMap<usize, CachedChunkOffsetsEntry>>,
    decoded_segments: Arc<DecodedSegmentCache>,
    decoded_zone_stats: Arc<DecodedZoneStatsCache>,
    preloaded_segments: FxHashMap<u32, vortex_array::buffer::BufferHandle>,
    zone_evidence_cols: Option<FxHashSet<FieldId>>,
    skip_zone_evidence: bool,
    defer_canonical: bool,
}

impl VortexSharedState {
    /// Creates a fresh `VortexSharedState`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a `VortexSharedState` pre-populated with raw segment buffers covered by the initial footer read.
    #[must_use]
    pub fn with_preloaded_segments(
        preloaded_segments: FxHashMap<u32, vortex_array::buffer::BufferHandle>,
    ) -> Self {
        Self {
            dict_values: RwLock::new(FxHashMap::default()),
            slot_cache: RwLock::new(FxHashMap::default()),
            chunk_offsets: RwLock::new(FxHashMap::default()),
            decoded_segments: Arc::new(DecodedSegmentCache::new()),
            decoded_zone_stats: Arc::new(DecodedZoneStatsCache::new()),
            preloaded_segments,
            zone_evidence_cols: None,
            skip_zone_evidence: false,
            defer_canonical: false,
        }
    }

    /// Attaches an existing [`DecodedZoneStatsCache`] (e.g. shared across queries on `CachedFileMetadata`).
    #[must_use]
    pub fn with_zone_stats_cache(mut self, cache: Arc<DecodedZoneStatsCache>) -> Self {
        self.decoded_zone_stats = cache;
        self
    }

    /// Restricts `ZonedLowerer`'s `Plan::Indexed { VortexZoneSource }` wrapper to top-level
    /// fields in `cols` (skipping redundant zone wrappers on columns that cannot satisfy any conjunct).
    #[must_use]
    pub fn with_zone_evidence_cols(mut self, cols: Option<FxHashSet<FieldId>>) -> Self {
        self.zone_evidence_cols = cols;
        self
    }

    /// Returns the optional allowlist of top-level fields retaining `VortexZoneSource`.
    #[must_use]
    pub const fn zone_evidence_cols(&self) -> Option<&FxHashSet<FieldId>> {
        self.zone_evidence_cols.as_ref()
    }

    /// Configures whether `ZonedLowerer` skips wrapping data leaves in `Plan::Indexed { VortexZoneSource }`
    /// when file-open zone pruning has already falsified all dead zones and zero surviving zones satisfy
    /// any static conjunct (`0` redundant per-morsel `eval_index` calls).
    #[must_use]
    pub const fn with_skip_zone_evidence(mut self, skip: bool) -> Self {
        self.skip_zone_evidence = skip;
        self
    }

    /// Returns `true` when `ZonedLowerer` should emit raw data plans without per-morsel `VortexZoneSource`.
    #[must_use]
    pub const fn skip_zone_evidence(&self) -> bool {
        self.skip_zone_evidence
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

    /// Looks up a preloaded raw segment buffer by `segment_id`.
    #[must_use]
    pub fn get_preloaded(&self, segment_id: u32) -> Option<vortex_array::buffer::BufferHandle> {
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

    /// Looks up or initializes the `(ShareId, values_plan)` for a `DictLayout` pointer key.
    pub fn get_or_try_insert_dict<F>(
        &self,
        layout_ptr: usize,
        init: F,
    ) -> VortexResult<(ShareId, Arc<Plan>)>
    where
        F: FnOnce() -> VortexResult<(ShareId, Arc<Plan>)>,
    {
        if let Some(existing) = self.dict_values.read().get(&layout_ptr).cloned() {
            return Ok(existing);
        }
        let built = init()?;
        let mut guard = self.dict_values.write();
        let entry = guard.entry(layout_ptr).or_insert_with(|| built.clone());
        Ok(entry.clone())
    }
}

/// Context passed to [`VortexLayoutLowerer::lower`] during recursive layout lowering.
pub struct VortexLowerCx<'a> {
    registry: &'a VortexLowererRegistry,
    segments: Arc<dyn SegmentSource>,
    segment_map: Arc<[SegmentSpec]>,
    session: &'a VortexSession,
    object_id: ObjectId,
    next_share_id: Arc<AtomicU64>,
    row_window: Option<Range<u64>>,
    target_morsel_rows: Option<u64>,
    current_top_field: Option<FieldId>,
    retain_segments: bool,
    shared_state: Arc<VortexSharedState>,
}

impl fmt::Debug for VortexLowerCx<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexLowerCx")
            .field("object_id", &self.object_id)
            .field("row_window", &self.row_window)
            .finish_non_exhaustive()
    }
}

impl<'a> VortexLowerCx<'a> {
    /// Creates a new lowering context.
    #[must_use]
    pub fn new(
        registry: &'a VortexLowererRegistry,
        segments: Arc<dyn SegmentSource>,
        segment_map: Arc<[SegmentSpec]>,
        session: &'a VortexSession,
        object_id: ObjectId,
        next_share_id: Arc<AtomicU64>,
    ) -> Self {
        Self {
            registry,
            segments,
            segment_map,
            session,
            object_id,
            next_share_id,
            row_window: None,
            target_morsel_rows: Some(super::DEFAULT_VORTEX_MORSEL_ROWS),
            current_top_field: None,
            retain_segments: false,
            shared_state: Arc::new(VortexSharedState::new()),
        }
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

    /// Tags the active top-level struct `FieldId` for per-column zone-evidence filtering.
    #[must_use]
    pub const fn with_top_field(mut self, field: FieldId) -> Self {
        self.current_top_field = Some(field);
        self
    }

    /// Returns `true` when `ZonedLowerer` should skip wrapping this subtree in `VortexZoneSource`.
    #[must_use]
    pub fn should_skip_zone_evidence(&self) -> bool {
        if self.shared_state.skip_zone_evidence() {
            return true;
        }
        if let (Some(allowed), Some(top_field)) = (
            self.shared_state.zone_evidence_cols(),
            self.current_top_field,
        ) {
            return !allowed.contains(&top_field);
        }
        false
    }

    /// Attaches an optional `[lo..hi)` row window and shared state for morsel-partitioned lowering.
    #[must_use]
    pub fn with_window_and_state(
        mut self,
        row_window: Option<Range<u64>>,
        shared_state: Arc<VortexSharedState>,
    ) -> Self {
        self.row_window = row_window;
        self.shared_state = shared_state;
        self
    }

    /// Creates a derived context with a replaced `row_window`, sharing all other state.
    #[must_use]
    pub fn with_row_window(&self, row_window: Option<Range<u64>>) -> Self {
        Self {
            registry: self.registry,
            segments: Arc::clone(&self.segments),
            segment_map: Arc::clone(&self.segment_map),
            session: self.session,
            object_id: self.object_id,
            next_share_id: Arc::clone(&self.next_share_id),
            row_window,
            target_morsel_rows: self.target_morsel_rows,
            current_top_field: self.current_top_field,
            retain_segments: self.retain_segments,
            shared_state: Arc::clone(&self.shared_state),
        }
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
        self.session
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
    pub fn registry(&self) -> &'a VortexLowererRegistry {
        self.registry
    }
}

/// Public plug-in trait for lowering a Vortex `LayoutRef` (identified by [`LayoutId`])
/// into a `scandal::Plan` and its 6 plug-in traits.
pub trait VortexLayoutLowerer: Send + Sync + fmt::Debug + 'static {
    /// The Vortex [`LayoutId`] handled by this lowerer.
    fn id(&self) -> LayoutId;

    /// Lowers `layout` into a `scandal::Plan`.
    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>>;
}

/// Registry of [`VortexLayoutLowerer`]s keyed by Vortex [`LayoutId`].
///
/// Pre-populated via [`VortexLowererRegistry::with_builtins`] with built-in lowerers
/// (`Flat`, `Struct`, `Chunked`, `Dict`, `List`, `ListView`, `Zoned`, `LegacyStats`, `Indexed`),
/// and extensible with custom user-defined Vortex layouts targeting `scandal::Plan`.
#[derive(Debug, Default, Clone)]
pub struct VortexLowererRegistry {
    lowerers: FxHashMap<LayoutId, Arc<dyn VortexLayoutLowerer>>,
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
        reg
    }

    /// Registers (or replaces) a [`VortexLayoutLowerer`] for its [`LayoutId`].
    pub fn register(&mut self, lowerer: Arc<dyn VortexLayoutLowerer>) -> &mut Self {
        self.lowerers.insert(lowerer.id(), lowerer);
        self
    }

    /// Looks up a lowerer by [`LayoutId`].
    #[must_use]
    pub fn get(&self, id: &LayoutId) -> Option<&Arc<dyn VortexLayoutLowerer>> {
        self.lowerers.get(id)
    }

    /// Lowers `layout` using the registered lowerer for `layout.encoding_id()`.
    pub fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let id = layout.encoding_id();
        let Some(lowerer) = self.lowerers.get(&id) else {
            vortex_bail!("no VortexLayoutLowerer registered for layout id `{id}`");
        };
        lowerer.lower(layout, cx)
    }
}
