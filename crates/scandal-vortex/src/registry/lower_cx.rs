//! Context passed to [`super::VortexLayoutLowerer::lower`] during recursive layout lowering.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use vortex_array::dtype::DType;
use vortex_error::VortexResult;
use vortex_file::SegmentSpec;
use vortex_layout::LayoutRef;
use vortex_session::VortexSession;

use scandal::format::SubtreeDemand;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::plan::{FieldOrdinal, Plan, ShareId};

use super::shared_state::VortexSharedState;
use super::{SegmentCacheTier, VortexLowererRegistry};

/// Context passed to [`VortexLayoutLowerer::lower`] during recursive layout lowering.
#[derive(Clone)]
pub struct VortexLowerCx {
    registry: VortexLowererRegistry,
    segment_map: Arc<[SegmentSpec]>,
    session: VortexSession,
    object_id: ObjectId,
    next_share_id: Arc<AtomicU64>,
    row_window: Option<Range<u64>>,
    target_morsel_rows: Option<u64>,
    segment_cache_tier: SegmentCacheTier,
    in_list_elements: bool,
    is_partitioned_struct: bool,
    is_exhaustive_morsel_split: bool,
    skip_zone_evidence: bool,
    host_io_metered: bool,
    split_cols: Option<Arc<[FieldOrdinal]>>,
    demand: Option<Arc<SubtreeDemand>>,
    object_identity: Option<ObjectIdentity>,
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
        segment_map: Arc<[SegmentSpec]>,
        session: &VortexSession,
        object_id: ObjectId,
        next_share_id: Arc<AtomicU64>,
    ) -> Self {
        Self::with_state(
            registry,
            segment_map,
            session,
            object_id,
            next_share_id,
            Arc::new(VortexSharedState::new()),
        )
    }

    pub(crate) fn with_state(
        registry: &VortexLowererRegistry,
        segment_map: Arc<[SegmentSpec]>,
        session: &VortexSession,
        object_id: ObjectId,
        next_share_id: Arc<AtomicU64>,
        shared_state: Arc<VortexSharedState>,
    ) -> Self {
        Self {
            registry: registry.clone(),
            segment_map,
            session: session.clone(),
            object_id,
            next_share_id,
            row_window: None,
            target_morsel_rows: Some(crate::DEFAULT_VORTEX_MORSEL_ROWS),
            segment_cache_tier: SegmentCacheTier::None,
            in_list_elements: false,
            is_partitioned_struct: false,
            is_exhaustive_morsel_split: false,
            skip_zone_evidence: false,
            host_io_metered: true,
            split_cols: None,
            demand: None,
            object_identity: None,
            shared_state,
        }
    }

    /// Attaches an optional physical storage [`ObjectIdentity`] propagated to lowered
    /// top-level [`crate::VortexFieldSource`] and [`crate::VortexFlatLeaf`] plan slices for KV caching.
    #[must_use]
    pub fn with_object_identity(mut self, object_identity: Option<ObjectIdentity>) -> Self {
        self.object_identity = object_identity;
        self
    }

    /// Returns the optional physical storage [`ObjectIdentity`], if configured.
    #[must_use]
    pub const fn object_identity(&self) -> Option<&ObjectIdentity> {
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

    /// Configures whether raw host I/O buffers carry a metered memory reservation
    /// (e.g. `ScanRuntime` / `SegmentBudget` with `reserves_host_io() == true`) and therefore
    /// must be detached before caching or returning decoded Vortex arrays.
    #[must_use]
    pub(crate) const fn with_host_io_metered(mut self, metered: bool) -> Self {
        self.host_io_metered = metered;
        self
    }

    /// Returns `true` when host I/O buffers carry a metered memory reservation and must be detached.
    #[must_use]
    pub(crate) const fn host_io_metered(&self) -> bool {
        self.host_io_metered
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

    /// Marks lowered `FlatLayout` leaves in this subtree (e.g. multi-chunk `Dict` `values`)
    /// to retain decoded segment arrays across morsels in [`DecodedSegmentCache`]'s pinned tier.
    #[must_use]
    pub fn with_retained_segments(mut self) -> Self {
        self.segment_cache_tier = SegmentCacheTier::Pinned;
        self
    }

    /// Marks lowered `FlatLayout` leaves in this subtree (e.g. sub-windowed single-flat `Dict`
    /// `values`) to retain decoded segment arrays in [`DecodedSegmentCache`]'s FIFO-bounded
    /// transient tier without pinning scan-wide memory.
    #[must_use]
    pub(crate) fn with_transient_segments(mut self) -> Self {
        if self.segment_cache_tier == SegmentCacheTier::None {
            self.segment_cache_tier = SegmentCacheTier::Transient;
        }
        self
    }

    /// Returns the caching tier configured for `FlatLayout` leaves in this subtree.
    #[must_use]
    pub(crate) const fn segment_cache_tier(&self) -> SegmentCacheTier {
        self.segment_cache_tier
    }

    /// Returns `true` if `FlatLayout` leaves should pin decoded segments in [`DecodedSegmentCache`].
    #[must_use]
    pub fn retain_segments(&self) -> bool {
        self.segment_cache_tier == SegmentCacheTier::Pinned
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
