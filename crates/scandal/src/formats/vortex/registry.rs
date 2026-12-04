//! Extensible registry for lowering Vortex `LayoutRef`s into `scandal::Plan`.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::SegmentSpec;
use vortex_layout::segments::SegmentSource;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use crate::io::ObjectId;
use crate::plan::{Plan, ShareId};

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
    pub fn get_or_try_insert_with<F>(
        &self,
        segment_id: u32,
        decode: F,
    ) -> VortexResult<ArrayRef>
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

/// Shared scan-scoped state for `Dict` `ShareId`s, preloaded initial-tail segments,
/// and cached decoded segments.
#[derive(Debug, Default)]
pub struct VortexSharedState {
    dict_values: RwLock<FxHashMap<usize, (ShareId, Arc<Plan>)>>,
    decoded_segments: Arc<DecodedSegmentCache>,
    preloaded_segments: FxHashMap<u32, vortex_array::buffer::BufferHandle>,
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
            decoded_segments: Arc::new(DecodedSegmentCache::new()),
            preloaded_segments,
        }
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
