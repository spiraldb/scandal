// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Vortex physical file expansion. Every open receives its layout demand
//! from the active scan. Only physical metadata belongs to a lazy file.

use std::fmt;
use std::ops::Not as _;
use std::ops::Range;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicU64;

use futures::future::BoxFuture;
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::cache::{CanonicalFingerprint, PlanCacheIdentity};
use scandal::compile::Blueprint;
use scandal::io::{
    ByteRead, IoIntent, IoRequest, IoRequestId, ObjectId, ObjectIdentity, ReadTarget,
};
use scandal::kernel::RowSet;
use scandal::plan::{
    AggRequest, DeleteSource, EvidenceSource, Field, FieldId, FieldMask, FieldMaskOps, IoCx,
    LazyNode, PartitionIndex, PartitionSource, Plan, ScanQuery, ValueBound, ZoneSelection,
};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::{Footer, SegmentSpec};
use vortex_layout::LayoutRef;
#[cfg(test)]
use vortex_layout::segments::SegmentSource;
use vortex_scan::selection::Selection;
use vortex_session::VortexSession;

use crate::registry::{
    DecodedSegmentCache, VortexLowerCx, VortexLowererRegistry, VortexSharedState,
};
use crate::stats::VortexFileZoneSource;
use crate::{UnreachableSegmentSource, open_footer_sans_io};

static BUILTIN_REGISTRY: LazyLock<VortexLowererRegistry> =
    LazyLock::new(VortexLowererRegistry::with_builtins);

static GLOBAL_NEXT_SHARE_ID: LazyLock<Arc<AtomicU64>> =
    LazyLock::new(|| Arc::new(AtomicU64::new(1)));

/// Returns a process-wide monotonic `ShareId` counter so distinct files lowered into a shared
/// [`scandal::scan::Scan`] (e.g. multi-file `VortexLazyTableFile` scans) never assign
/// colliding `ShareId`s.
#[must_use]
pub(crate) fn global_next_share_id() -> Arc<AtomicU64> {
    Arc::clone(&GLOBAL_NEXT_SHARE_ID)
}

/// Returns a shared, process-wide builtin [`VortexLowererRegistry`] so per-file lowering does not
/// reallocate the lowerer table.
#[must_use]
pub fn builtin_lowerer_registry() -> &'static VortexLowererRegistry {
    &BUILTIN_REGISTRY
}

/// Static [`DeleteSource`] adapting a precomputed deleted-row or kept-row [`RowSet`] over a scan
/// window.
#[derive(Debug)]
enum SelectionDeleteSource {
    Deleted(RowSet),
    Keep(RowSet),
}

impl DeleteSource for SelectionDeleteSource {
    fn preloaded(&self) -> scandal::plan::PreloadedDeletes<'_> {
        match self {
            Self::Deleted(deleted) => scandal::plan::PreloadedDeletes::Excluded(deleted),
            Self::Keep(keep) => scandal::plan::PreloadedDeletes::Included(keep),
        }
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'static, VortexResult<RowSet>> {
        let deleted = match self {
            Self::Deleted(deleted) => deleted.clone(),
            Self::Keep(keep) => surviving.difference(keep),
        };
        Box::pin(async move { Ok(deleted) })
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        Some(match self {
            Self::Deleted(deleted) => CanonicalFingerprint::delete_rowset_digest(deleted, false),
            Self::Keep(keep) => CanonicalFingerprint::delete_rowset_digest(keep, true),
        })
    }
}

/// Result of converting a Vortex [`Selection`] over a row window into a Scan v3 delete/keep summary.
#[derive(Debug)]
pub enum SelectionDeletes {
    /// Every row in the window is selected; no [`Plan::Deleted`] wrapper is needed.
    KeepAll,
    /// Every row in the window is excluded; the scan can short-circuit to empty immediately.
    Empty,
    /// Sparse surviving row indices in window-relative coordinates (`0..window_len`), avoiding an
    /// $O(N)$ negated bitmap allocation on multi-million-row files (e.g. DuckDB/DataFusion Top-K
    /// late materialization via `Selection::IncludeByIndex`).
    Keep(RowSet),
    /// Only a subset of rows is selected; wrap the lowered plan with [`Plan::Deleted`] using these
    /// window-relative deleted row indices.
    Deleted(RowSet),
}

impl SelectionDeletes {
    /// Returns `true` if every row in the window is kept with no selection wrapper needed.
    #[must_use]
    pub const fn is_keep_all(&self) -> bool {
        matches!(self, Self::KeepAll)
    }
}

/// Converts a Vortex [`Selection`] over `active_range` into a [`SelectionDeletes`] summary.
#[must_use]
pub fn selection_to_deletes(selection: &Selection, active_range: &Range<u64>) -> SelectionDeletes {
    if active_range.is_empty() {
        return SelectionDeletes::Empty;
    }
    match selection {
        Selection::All => SelectionDeletes::KeepAll,
        Selection::IncludeByIndex(indices) => {
            let slice = indices.as_ref();
            let lo = slice.partition_point(|&idx| idx < active_range.start);
            let hi = slice.partition_point(|&idx| idx < active_range.end);
            if lo >= hi {
                return SelectionDeletes::Empty;
            }
            let win_len = active_range.end - active_range.start;
            let count = u64::try_from(hi - lo).unwrap_or(u64::MAX);
            if count == win_len {
                return SelectionDeletes::KeepAll;
            }
            let local: Vec<u64> = slice[lo..hi]
                .iter()
                .map(|&idx| idx - active_range.start)
                .collect();
            SelectionDeletes::Keep(RowSet::from_indices(local))
        }
        _ => {
            let keep = selection.row_mask(active_range).mask().clone();
            if keep.all_false() {
                SelectionDeletes::Empty
            } else if keep.all_true() {
                SelectionDeletes::KeepAll
            } else {
                SelectionDeletes::Deleted(RowSet::from_mask(0, keep.not()))
            }
        }
    }
}

impl VortexLowerCx<'_> {
    /// Lower a physical window in the region supplied by the scan. Split
    /// columns and nested evidence follow that same view, even after schema
    /// adaptation or discharge of an ancestor predicate.
    pub(crate) fn lower_selected(
        self,
        layout: &LayoutRef,
        query: Arc<ScanQuery>,
        row_range: Option<Range<u64>>,
        selection: SelectionDeletes,
        shared_state: Arc<VortexSharedState>,
    ) -> VortexResult<Arc<Plan>> {
        if matches!(selection, SelectionDeletes::Empty) || query.is_empty() {
            return Ok(Arc::new(Plan::Empty {
                dtype: layout.dtype().clone(),
            }));
        }
        let window = row_range.filter(|r| r.start != 0 || r.end < layout.row_count());
        let query = if window.is_some() || !selection.is_keep_all() {
            Arc::new(Arc::unwrap_or_clone(query).with_row_restriction())
        } else {
            query
        };
        let cols = FieldMaskOps::resolve_struct_indices(layout.dtype(), query.field_masks());
        let split_cols = (!cols.is_empty()).then(|| cols.into_iter().map(FieldId).collect());
        let cx = self
            .with_target_morsel_rows(None)
            .with_split_cols(split_cols)
            .with_scan_query(Some(query))
            .with_window_and_state(window, shared_state);
        let mut plan = cx.lower(layout)?;
        match selection {
            SelectionDeletes::KeepAll | SelectionDeletes::Empty => {}
            SelectionDeletes::Deleted(deleted) => {
                plan = Arc::new(Plan::Deleted {
                    data: plan,
                    deletes: Arc::new(SelectionDeleteSource::Deleted(deleted)),
                });
            }
            SelectionDeletes::Keep(keep) => {
                plan = Arc::new(Plan::Deleted {
                    data: plan,
                    deletes: Arc::new(SelectionDeleteSource::Keep(keep)),
                });
            }
        }
        Ok(plan)
    }

    /// Prepare a context for a file opened with the built-in layout registry.
    #[cfg(test)]
    pub fn for_footer<'a>(
        footer: &Footer,
        session: &'a VortexSession,
        segments: Arc<dyn SegmentSource>,
        object_id: ObjectId,
    ) -> VortexLowerCx<'a> {
        VortexLowerCx::new(
            builtin_lowerer_registry(),
            segments,
            Arc::clone(footer.segment_map()),
            session,
            object_id,
            global_next_share_id(),
        )
    }

    /// Collects [`IoIntent::Announce`] requests for all non-empty data segments of the columns
    /// decoded by this query plan directly from `footer`'s layout tree and `segment_map` in
    /// $O(\text{\#projected\_segments})$ without materializing per-morsel [`Plan`] children.
    pub fn collect_projected_segment_announces(
        blueprint: &Blueprint,
        footer: &Footer,
        object_id: ObjectId,
    ) -> VortexResult<Vec<IoRequest>> {
        let root_layout = footer.layout();
        if root_layout.row_count() == 0 {
            return Ok(Vec::new());
        }
        let cols = blueprint.masks().decode_cols(blueprint.is_aggregate());
        let masks = cols.to_field_masks(root_layout.dtype());
        if masks.is_empty() {
            return Ok(Vec::new());
        }
        let segment_map = footer.segment_map().as_ref();
        let mut seen = FxHashSet::default();
        let mut out = Vec::new();
        collect_layout_segment_announces(
            root_layout,
            &masks,
            segment_map,
            object_id,
            false,
            &mut seen,
            &mut out,
        )?;
        Ok(out)
    }
}

fn collect_layout_segment_announces(
    layout: &LayoutRef,
    masks: &[FieldMask],
    segment_map: &[SegmentSpec],
    object_id: ObjectId,
    retain: bool,
    seen: &mut FxHashSet<u32>,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    if masks.is_empty() || layout.row_count() == 0 {
        return Ok(());
    }
    let id = layout.encoding_id();
    if id == crate::layout_ids::flat() {
        for seg_id in layout.segment_ids() {
            let raw_id = *seg_id;
            if !seen.insert(raw_id) {
                continue;
            }
            let idx =
                usize::try_from(raw_id).map_err(|e| vortex_err!("SegmentId overflow: {e}"))?;
            let Some(spec) = segment_map.get(idx) else {
                vortex_bail!(
                    "SegmentId({idx}) out of bounds for segment_map (len={})",
                    segment_map.len()
                );
            };
            if spec.length == 0 {
                continue;
            }
            let target = ReadTarget::new(
                object_id,
                ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
            );
            out.push(
                IoRequest::new(IoRequestId(0), target, IoIntent::Announce)
                    .with_scope_retain(retain),
            );
        }
        return Ok(());
    }
    if id == crate::layout_ids::struct_() {
        if layout.dtype().is_nullable()
            && let Some(val_layout) = layout.slot(0)?
        {
            collect_layout_segment_announces(
                &val_layout,
                &[FieldMask::All],
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        let num_fields = layout.nslots().saturating_sub(1);
        let sf_opt = layout.dtype().as_struct_fields_opt();
        let indices = FieldMaskOps::resolve_struct_indices(layout.dtype(), masks);
        for idx in indices {
            if idx >= num_fields {
                continue;
            }
            let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                None => vec![FieldMask::All],
            };
            if !child_masks.is_empty()
                && let Some(field_layout) = layout.slot(idx + 1)?
            {
                collect_layout_segment_announces(
                    &field_layout,
                    &child_masks,
                    segment_map,
                    object_id,
                    retain,
                    seen,
                    out,
                )?;
            }
        }
        return Ok(());
    }
    if id == crate::layout_ids::chunked() {
        for idx in 0..layout.nslots() {
            if let Some(child) = layout.slot(idx)? {
                collect_layout_segment_announces(
                    &child,
                    masks,
                    segment_map,
                    object_id,
                    retain,
                    seen,
                    out,
                )?;
            }
        }
        return Ok(());
    }
    if id == crate::layout_ids::zoned()
        || id == crate::layout_ids::stats()
        || id == crate::layout_ids::indexed()
    {
        if let Some(data) = layout.slot(0)? {
            collect_layout_segment_announces(
                &data,
                masks,
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        return Ok(());
    }
    if id == crate::layout_ids::dict() {
        if let Some(values) = layout.slot(0)? {
            collect_layout_segment_announces(
                &values,
                masks,
                segment_map,
                object_id,
                true,
                seen,
                out,
            )?;
        }
        if let Some(codes) = layout.slot(1)? {
            collect_layout_segment_announces(
                &codes,
                &[FieldMask::All],
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        return Ok(());
    }
    if id == crate::layout_ids::list() || id == crate::layout_ids::listview() {
        let is_listview = id == crate::layout_ids::listview();
        if let Some(offsets) = layout.slot(1)? {
            collect_layout_segment_announces(
                &offsets,
                &[FieldMask::All],
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        if is_listview && let Some(sizes) = layout.slot(2)? {
            collect_layout_segment_announces(
                &sizes,
                &[FieldMask::All],
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        let val_slot = if is_listview { 3 } else { 2 };
        if layout.dtype().is_nullable()
            && let Some(val_layout) = layout.slot(val_slot)?
        {
            collect_layout_segment_announces(
                &val_layout,
                &[FieldMask::All],
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        if let Some(elements) = layout.slot(0)? {
            let sub = FieldMaskOps::step(masks, &Field::ElementType);
            let elem_masks = if sub.is_empty() {
                vec![FieldMask::All]
            } else {
                sub
            };
            let retain_elems = retain || elements.encoding_id() == crate::layout_ids::flat();
            collect_layout_segment_announces(
                &elements,
                &elem_masks,
                segment_map,
                object_id,
                retain_elems,
                seen,
                out,
            )?;
        }
        return Ok(());
    }
    Ok(())
}

/// Optional callback invoked when [`VortexLazyTableFile`] reads a footer from storage so callers
/// (such as DuckDB's `MultiFileSession` or DataFusion's file metadata cache) can cache it.
pub type FooterCacheHook = Arc<dyn Fn(&Footer) + Send + Sync>;

/// Optional synchronous mid-scan file-pruning callback returning `Ok(true)` when a runtime dynamic
/// filter (e.g. Top-K or hash-join pushdown) proves this file can contribute zero rows.
pub type FilePruneHook = Arc<dyn Fn() -> VortexResult<bool> + Send + Sync>;

struct PrunablePartitions {
    inner: Arc<dyn PartitionSource>,
    pruner: FilePruneHook,
}

impl fmt::Debug for PrunablePartitions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrunablePartitions")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl PartitionSource for PrunablePartitions {
    fn may_open_files(&self) -> bool {
        self.inner.may_open_files()
    }

    fn region_count(&self) -> usize {
        self.inner.region_count()
    }

    fn positions(&self) -> Option<&dyn PartitionIndex> {
        self.inner.positions()
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        if (self.pruner)()? {
            return Ok(Arc::new(Plan::Empty {
                dtype: self.inner.dtype().clone(),
            }));
        }
        self.inner.materialize(idx, query)
    }
}

fn wrap_plan_with_pruner(plan: Arc<Plan>, pruner: &FilePruneHook) -> Arc<Plan> {
    match plan.as_ref() {
        Plan::RowSequence(scandal::plan::RowSequence::OnDemand(seq)) => {
            Plan::from_partition_source(Arc::new(PrunablePartitions {
                inner: Arc::clone(seq),
                pruner: Arc::clone(pruner),
            }))
        }
        Plan::Indexed { data, evidence } => {
            let wrapped = wrap_plan_with_pruner(Arc::clone(data), pruner);
            if Arc::ptr_eq(&wrapped, data) {
                plan
            } else {
                Arc::new(Plan::Indexed {
                    data: wrapped,
                    evidence: Arc::clone(evidence),
                })
            }
        }
        Plan::Deleted { data, deletes } => {
            let wrapped = wrap_plan_with_pruner(Arc::clone(data), pruner);
            if Arc::ptr_eq(&wrapped, data) {
                plan
            } else {
                Arc::new(Plan::Deleted {
                    data: wrapped,
                    deletes: Arc::clone(deletes),
                })
            }
        }
        _ => plan,
    }
}

/// A lazy file unit inside a multi-file Scan v3 table plan.
///
/// No I/O occurs until a worker claims this node; at that point it reads the footer completely
/// sans-IO through the scan's `IoScheduler` (or reuses a cached [`Footer`]), validates that its
/// schema matches the table `dtype`, and lowers the file into chunk/morsel plans that every worker
/// in the scan can steal.
#[derive(Clone)]
pub struct VortexLazyTableFile {
    object_id: ObjectId,
    object_identity: Option<ObjectIdentity>,
    known_file_size: Option<u64>,
    known_row_count: Option<u64>,
    dtype: DType,
    session: VortexSession,
    cached_footer: Option<Footer>,
    on_footer: Option<FooterCacheHook>,
    pruner: Option<FilePruneHook>,
    row_range: Option<Range<u64>>,
    selection: Selection,
    registry: VortexLowererRegistry,
    shared_state: Option<Arc<VortexSharedState>>,
    decoded_cache: Option<Arc<DecodedSegmentCache>>,
    expected_workers: usize,
}

impl fmt::Debug for VortexLazyTableFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexLazyTableFile")
            .field("object_id", &self.object_id)
            .field("known_file_size", &self.known_file_size)
            .field("known_row_count", &self.known_row_count)
            .field("has_cached_footer", &self.cached_footer.is_some())
            .field("has_pruner", &self.pruner.is_some())
            .finish_non_exhaustive()
    }
}

impl VortexLazyTableFile {
    /// Combines lazy table files into one [`Plan::RowSequence`] for cross-file work-stealing inside a
    /// single [`scandal::scan::Scan`]. The layout retains physical file order. Supply ranking
    /// per execution through [`scandal::scan::ScanBuilder::with_priority_order`].
    #[must_use]
    pub fn build_table_plan(files: Vec<Arc<VortexLazyTableFile>>, dtype: DType) -> Arc<Plan> {
        let children: Vec<Arc<Plan>> = files
            .into_iter()
            .map(|file| Arc::new(Plan::Lazy(file)))
            .collect();
        Plan::from_partitions(dtype, children)
    }

    /// Creates a lazy file node registered on the scan's `IoScheduler` under `object_id`.
    #[must_use]
    pub fn new(object_id: ObjectId, dtype: DType, session: VortexSession) -> Self {
        Self {
            object_id,
            object_identity: None,
            known_file_size: None,
            known_row_count: None,
            dtype,
            session,
            cached_footer: None,
            on_footer: None,
            pruner: None,
            row_range: None,
            selection: Selection::All,
            registry: builtin_lowerer_registry().clone(),
            shared_state: None,
            decoded_cache: None,
            expected_workers: 1,
        }
    }

    /// Custom lowerers participate in the same expansion as built-in layouts.
    /// They receive demand only when the active scan opens the file.
    #[must_use]
    pub fn with_registry(mut self, registry: VortexLowererRegistry) -> Self {
        self.registry = registry;
        self
    }

    /// Shares a single [`Arc<VortexSharedState>`] across multiple files in a table scan instead of
    /// allocating a dedicated `64 MiB` [`DecodedSegmentCache`] per file.
    #[must_use]
    pub fn with_shared_state(mut self, shared_state: Arc<VortexSharedState>) -> Self {
        self.shared_state = Some(shared_state);
        self
    }

    /// Attaches a physical storage [`ObjectIdentity`] for KV caching across lazy file opens.
    #[must_use]
    pub fn with_object_identity(mut self, identity: ObjectIdentity) -> Self {
        self.object_identity = Some(identity);
        self
    }

    /// Attaches an optional physical storage [`ObjectIdentity`] for KV caching.
    #[must_use]
    pub fn with_object_identity_opt(mut self, identity: Option<ObjectIdentity>) -> Self {
        self.object_identity = identity;
        self
    }

    /// Shares a single bounded [`Arc<DecodedSegmentCache>`] across multiple files in a table scan.
    #[must_use]
    pub fn with_decoded_cache(mut self, decoded_cache: Arc<DecodedSegmentCache>) -> Self {
        self.decoded_cache = Some(decoded_cache);
        self
    }

    /// Sets the expected worker count used for intra-chunk splitting.
    #[must_use]
    pub fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.expected_workers = expected_workers.max(1);
        self
    }

    /// Attaches a known byte length so the footer suffix read becomes an exact range read.
    #[must_use]
    pub fn with_known_file_size(mut self, size: Option<u64>) -> Self {
        self.known_file_size = size;
        self
    }

    /// Attaches a known row count so `LazyNode::row_count` is exact before opening the footer.
    #[must_use]
    pub fn with_known_row_count(mut self, row_count: u64) -> Self {
        self.known_row_count = Some(row_count);
        self
    }

    /// Attaches a pre-parsed [`Footer`] so expanding this file performs zero footer I/O.
    #[must_use]
    pub fn with_cached_footer(mut self, footer: Footer) -> Self {
        self.known_row_count = Some(footer.row_count());
        self.cached_footer = Some(footer);
        self
    }

    /// Attaches a hook invoked after reading an uncached footer via `IoScheduler`.
    #[must_use]
    pub fn with_on_footer(mut self, hook: FooterCacheHook) -> Self {
        self.on_footer = Some(hook);
        self
    }

    /// Attaches a synchronous mid-scan file-pruning callback evaluated both before opening/lowering
    /// this file and before materializing each chunk of an already-opened file.
    #[must_use]
    pub fn with_pruner(
        mut self,
        pruner: impl Fn() -> VortexResult<bool> + Send + Sync + 'static,
    ) -> Self {
        self.pruner = Some(Arc::new(pruner));
        self
    }

    /// Restricts this file to a per-file row range and selection.
    #[must_use]
    pub fn with_row_filter(mut self, row_range: Option<Range<u64>>, selection: Selection) -> Self {
        self.row_range = row_range;
        self.selection = selection;
        self
    }

    /// Exact partials require an unrestricted file, including when the pruner currently keeps it.
    #[must_use]
    pub fn summarize_cached_stats(&self, req: &AggRequest) -> Option<Scalar> {
        if self.pruner.is_some()
            || self.row_range.is_some()
            || !matches!(self.selection, Selection::All)
        {
            return None;
        }
        self.cached_source()?.eval_aggregate_sync(req)
    }

    fn cached_source(&self) -> Option<VortexFileZoneSource> {
        let footer = self.cached_footer.as_ref()?;
        if footer.dtype() != &self.dtype {
            return None;
        }
        Some(VortexFileZoneSource::new(
            footer.row_count(),
            footer.statistics().cloned().map(Arc::new),
            self.dtype.clone(),
        ))
    }

    fn lower_opened_footer(
        &self,
        footer: &Footer,
        preloaded: FxHashMap<u32, BufferHandle>,
        query: Arc<ScanQuery>,
    ) -> VortexResult<Arc<Plan>> {
        if let Some(pruner) = &self.pruner
            && pruner()?
        {
            return Ok(Arc::new(Plan::Empty {
                dtype: self.dtype.clone(),
            }));
        }
        if footer.dtype() != &self.dtype {
            vortex_bail!(
                "Vortex table file dtype {} does not match table dtype {}",
                footer.dtype(),
                self.dtype
            );
        }
        let file_rows = footer.row_count();
        let active_range = self.row_range.as_ref().map_or(0..file_rows, |r| {
            r.start.min(file_rows)..r.end.min(file_rows)
        });
        let selection = selection_to_deletes(&self.selection, &active_range);
        let whole = active_range == (0..file_rows) && selection.is_keep_all();
        let needs_evidence = query.needs_evidence();

        let shared_state = if let Some(shared) = &self.shared_state {
            shared.insert_preloaded_for_object(self.object_id, preloaded);
            Arc::clone(shared)
        } else {
            let mut st = VortexSharedState::with_preloaded_segments(preloaded)
                .with_defer_canonical(true)
                .with_expected_workers(self.expected_workers);
            if let Some(cache) = &self.decoded_cache {
                st = st.with_decoded_segment_cache(Arc::clone(cache));
            }
            Arc::new(st)
        };
        let plan = VortexLowerCx::new(
            &self.registry,
            Arc::new(UnreachableSegmentSource),
            Arc::clone(footer.segment_map()),
            &self.session,
            self.object_id,
            global_next_share_id(),
        )
        .with_object_identity(self.object_identity.clone())
        .lower_selected(
            footer.layout(),
            query,
            Some(active_range),
            selection,
            shared_state,
        )?;
        if let Some(pruner) = &self.pruner {
            return Ok(wrap_plan_with_pruner(plan, pruner));
        }
        // Footer statistics describe the full physical file. The scan or
        // splitter evaluates them against its own residuals and live inputs.
        if whole
            && needs_evidence
            && file_rows > 0
            && plan.has_exact_row_count()
            && plan.row_count() == file_rows
            && let Some(stats) = footer.statistics()
        {
            let evidence = VortexFileZoneSource::new(
                file_rows,
                Some(Arc::new(stats.clone())),
                self.dtype.clone(),
            );
            return Ok(Arc::new(Plan::Indexed {
                data: plan,
                evidence: Arc::new(evidence),
            }));
        }
        Ok(plan)
    }
}

impl LazyNode for VortexLazyTableFile {
    fn has_exact_row_count(&self) -> bool {
        self.known_row_count.is_some()
    }

    fn row_count(&self) -> u64 {
        let Some(file_rows) = self.known_row_count else {
            return 0;
        };
        let active = self.row_range.as_ref().map_or(0..file_rows, |r| {
            r.start.min(file_rows)..r.end.min(file_rows)
        });
        active.end.saturating_sub(active.start)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn bounded_summary(&self, req: &AggRequest, _max_regions: usize) -> Option<Scalar> {
        self.summarize_cached_stats(req)
    }

    fn visit_summary(&self, req: &AggRequest, _max_regions: usize) -> Option<Scalar> {
        // Only a scheduling estimate can ignore row visibility.
        if req.func.is::<ValueBound>() {
            let source = self.cached_source()?;
            let facts = source.resident_zone_facts(req.input.as_ref()).ok()??;
            return facts.partials(req, &ZoneSelection::all(1)).pop()?;
        }
        self.summarize_cached_stats(req)
    }

    fn summarize(&self, req: &AggRequest) -> Option<Scalar> {
        self.summarize_cached_stats(req)
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        if self.pruner.is_some() {
            return None;
        }
        let object = self.object_identity.clone()?;
        let file_rows = self
            .cached_footer
            .as_ref()
            .map(Footer::row_count)
            .or(self.known_row_count)?;
        let active = self.row_range.as_ref().map_or(0..file_rows, |r| {
            r.start.min(file_rows)..r.end.min(file_rows)
        });
        let mut id = PlanCacheIdentity::new("vortex", object, active.clone());
        match selection_to_deletes(&self.selection, &active) {
            SelectionDeletes::KeepAll => {}
            SelectionDeletes::Empty => return None,
            SelectionDeletes::Deleted(deleted) => {
                id = id.with_delete_digest(CanonicalFingerprint::delete_rowset_digest(
                    &deleted, false,
                ));
            }
            SelectionDeletes::Keep(keep) => {
                id = id.with_delete_digest(CanonicalFingerprint::delete_rowset_digest(&keep, true));
            }
        }
        Some(id)
    }

    fn expand<'a>(
        &'a self,
        request: &'a scandal::format::ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        if request.deletes.is_some() {
            return Box::pin(async {
                vortex_error::vortex_bail!(
                    "Vortex selection plans cannot apply an external file delete mask"
                )
            });
        }
        let query = request.query_for(self.dtype());
        if query.is_empty() {
            let dtype = self.dtype.clone();
            return Box::pin(async move { Ok(Arc::new(Plan::Empty { dtype })) });
        }
        if let Some(pruner) = &self.pruner {
            match pruner() {
                Ok(true) => {
                    let dtype = self.dtype.clone();
                    return Box::pin(async move { Ok(Arc::new(Plan::Empty { dtype })) });
                }
                Ok(false) => {}
                Err(err) => return Box::pin(async move { Err(err) }),
            }
        }
        if let Some(footer) = self.cached_footer.clone() {
            return Box::pin(async move {
                self.lower_opened_footer(&footer, FxHashMap::default(), query)
            });
        }
        let object_id = self.object_id;
        let known_file_size = self.known_file_size;
        let session = self.session.clone();
        let scope = io.child_scope();
        Box::pin(async move {
            let mut owned_sess = scope.session();
            let mut sub_io = IoCx::new(&scope, &mut owned_sess);
            let (footer, preloaded) =
                open_footer_sans_io(object_id, known_file_size, None, &session, &mut sub_io)
                    .await?;
            if let Some(hook) = &self.on_footer {
                hook(&footer);
            }
            self.lower_opened_footer(&footer, preloaded, query)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::VortexV3DataSource;
    use futures::TryStreamExt;
    use scandal::compile::Blueprint;
    use scandal::io::{
        ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
        ReadResult,
    };
    use scandal::kernel::RowSet;
    use scandal::plan::{
        AggRequest, AggregateFnVTableExt, ColMask, DeleteSource, FieldId, LazyNode,
        NumericalAggregateOpts, Plan, ValueBound, ValueBoundOptions,
    };
    use scandal::scan::{OrderMode, PriorityOrder, Progress, Scan};
    use vortex_array::aggregate_fn::fns::min::Min;
    use vortex_array::aggregate_fn::session::AggregateFnSession;
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::session::DTypeSession;
    use vortex_array::memory::MemorySession;
    use vortex_array::optimizer::kernels::KernelSession;
    use vortex_array::scalar::Scalar;
    use vortex_array::scalar_fn::session::ScalarFnSession;
    use vortex_array::session::ArraySession;
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_buffer::{Buffer, ByteBufferMut};
    use vortex_error::VortexResult;
    use vortex_expr::stats::StatsSession;
    use vortex_expr::{col, eq, lit};
    use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
    use vortex_io::runtime::single::block_on as vx_block_on;
    use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
    use vortex_layout::session::LayoutSession;
    use vortex_scan::selection::Selection;
    use vortex_scan::strict_sorted_buffer::StrictSortedBuffer;
    use vortex_scan::{DataSource, ScanRequest};
    use vortex_session::VortexSession;

    use super::{SelectionDeleteSource, SelectionDeletes, VortexLazyTableFile, VortexLowerCx};
    use crate::{ObjectStoreIoPump, VortexPlanBuilder, VortexSharedState};

    fn test_session() -> VortexSession {
        let session = VortexSession::empty()
            .with::<DTypeSession>()
            .with::<ArraySession>()
            .with::<KernelSession>()
            .with::<LayoutSession>()
            .with::<ScalarFnSession>()
            .with::<StatsSession>()
            .with::<AggregateFnSession>()
            .with::<MemorySession>()
            .with::<RuntimeSession>();
        vortex_expr::initialize(&session);
        vortex_functions::initialize(&session);
        vortex_layout::initialize(&session);
        vortex_scan::initialize(&session);
        vortex_file::register_default_encodings(&session);
        session
    }

    #[test]
    fn data_source_binds_each_projection_in_both_partition_modes() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = test_session().with_handle(handle);
            let mut ctx = session.create_execution_ctx();
            let input = StructArray::from_fields(&[
                ("key", PrimitiveArray::from_iter(0_i64..16).into_array()),
                (
                    "value",
                    PrimitiveArray::from_iter(100_i64..116).into_array(),
                ),
            ])?
            .into_array();
            let mut bytes = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .write(&mut bytes, input.to_array_stream())
                .await?;
            let bytes = bytes.freeze();
            let file = session.open_options().open_buffer(bytes.clone())?;
            let source = VortexV3DataSource::from_file(
                &file,
                Arc::new(bytes.clone()),
                "in-memory",
                Some(bytes.len() as u64),
            );
            for ordered in [false, true] {
                for (key, column, expected) in [
                    (-1_i64, "value", vec![]),
                    (7, "value", vec![107_i64]),
                    (7, "key", vec![7]),
                ] {
                    let request = ScanRequest {
                        ordered,
                        filter: Some(eq(col("key"), lit(key))),
                        projection: col(column),
                        split_concurrency: std::num::NonZeroUsize::new(1),
                        ..ScanRequest::default()
                    };
                    let scan = source.scan(request).await?;
                    let dtype = scan.dtype().clone();
                    let mut partitions = scan.partitions();
                    let mut values = Vec::new();
                    while let Some(partition) = partitions.try_next().await? {
                        let mut batches = partition.execute()?;
                        while let Some(batch) = batches.try_next().await? {
                            assert_eq!(batch.dtype(), &dtype);
                            let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
                            values.extend_from_slice(array.as_slice::<i64>());
                        }
                    }
                    assert_eq!(values, expected);
                }
            }
            Ok(())
        })
    }

    #[test]
    fn projected_segment_announces_coalesce_column_major_multi_morsel_scan() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = test_session().with_handle(handle);
            let n: i64 = 262_144;
            let col_a = PrimitiveArray::from_iter(0..n).into_array();
            let col_b = PrimitiveArray::from_iter((0..n).map(|x| x * 7)).into_array();
            let root =
                StructArray::from_fields(&[("col_a", col_a), ("col_b", col_b)])?.into_array();

            let mut out = ByteBufferMut::empty();
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(131_072)
                .with_data_block_target_bytes(None)
                .build();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut out, root.to_array_stream())
                .await?;
            let file_bytes = out.freeze();

            let vxf = session.open_options().open_buffer(file_bytes.clone())?;
            let root_dt = vxf.dtype().clone();

            let bp_a = Arc::new(Blueprint::compile(
                &root_dt,
                None,
                ColMask::from_indices(vec![FieldId(0)]),
            )?);

            let bp_b = Arc::new(Blueprint::compile(
                &root_dt,
                None,
                ColMask::from_indices(vec![FieldId(1)]),
            )?);

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-col-major-announce"),
                16,
                Some(CoalesceConfig::object_storage()),
                Some(file_bytes.len() as u64),
            ));

            let announces_a =
                VortexLowerCx::collect_projected_segment_announces(&bp_a, vxf.footer(), obj_id)?;
            let announces_b =
                VortexLowerCx::collect_projected_segment_announces(&bp_b, vxf.footer(), obj_id)?;
            assert!(
                announces_a.len() >= 2,
                "expected >= 2 chunks for col_a, got {}",
                announces_a.len()
            );
            for req_a in &announces_a {
                assert!(
                    announces_b.iter().all(|req_b| req_b.target != req_a.target),
                    "col_a announce leaked col_b segment {:?}",
                    req_a.target
                );
            }

            let shared_state = Arc::new(VortexSharedState::new());
            let request = scandal::format::ScanRequest::new(bp_a);
            let plan =
                VortexLowerCx::for_footer(vxf.footer(), &session, vxf.segment_source(), obj_id)
                    .lower_selected(
                        vxf.footer().layout(),
                        request.query_for(&root_dt),
                        None,
                        SelectionDeletes::KeepAll,
                        shared_state,
                    )?;
            let scan = Scan::builder_with_scheduler(
                plan,
                request,
                Arc::clone(&scheduler),
                OrderMode::Unordered,
            )
            .with_session(session.clone())
            .with_expected_workers(4)
            .start();
            scan.announce_reads(announces_a);

            let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
            let mut done = [false; 4];
            let mut total_rows = 0usize;
            let mut total_physical_reads = 0usize;

            while !done.iter().all(|&d| d) {
                let mut progressed = false;
                for (idx, w) in workers.iter_mut().enumerate() {
                    if done[idx] {
                        continue;
                    }
                    match w.step()? {
                        Progress::Batch(b) => {
                            total_rows += b.len();
                            progressed = true;
                        }
                        Progress::Yield => {
                            progressed = true;
                        }
                        Progress::Blocked(_) => {}
                        Progress::Done => {
                            done[idx] = true;
                            progressed = true;
                        }
                    }
                }
                let pumped = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                total_physical_reads += pumped;
                if !progressed && pumped == 0 {
                    vortex_error::vortex_bail!("stalled waiting on workers");
                }
            }

            assert_eq!(total_rows, 262_144);
            assert_eq!(
                total_physical_reads, 1,
                "expected column-major announce + shared_scopes to coalesce all col_a chunks across 4 sub-split workers into 1 physical read, got {total_physical_reads}"
            );
            Ok(())
        })
    }

    #[test]
    fn reusing_table_in_opposite_orders_prunes_files_beyond_the_first_wave() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = test_session().with_handle(handle);
            let num_files = 16usize;
            let rows_per_file = 32_768_i64;
            let mut file_blobs = Vec::with_capacity(num_files);
            let mut footers = Vec::with_capacity(num_files);

            for file_idx in 0..num_files {
                let base = (file_idx as i64) * 1_000_000;
                let ts = PrimitiveArray::from_iter(base..(base + rows_per_file)).into_array();
                let root = StructArray::from_fields(&[("event_time", ts)])?.into_array();
                let mut out = ByteBufferMut::empty();
                let strategy = WriteStrategyBuilder::from_session(&session)
                    .with_row_block_size(8_192)
                    .with_data_block_target_bytes(None)
                    .build();
                session
                    .write_options()
                    .disable_editions()
                    .with_strategy(strategy)
                    .write(&mut out, root.to_array_stream())
                    .await?;
                let bytes = out.freeze();
                let vxf = session.open_options().open_buffer(bytes.clone())?;
                footers.push(vxf.footer().clone());
                file_blobs.push(bytes);
            }

            let root_dt = footers[0].dtype().clone();
            let bp = Arc::new(Blueprint::compile(
                &root_dt,
                None,
                ColMask::from_indices(vec![FieldId(0)]),
            )?);

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let winner = Arc::new(AtomicUsize::new(usize::MAX));
            let mut obj_to_idx = rustc_hash::FxHashMap::default();
            let mut lazy_files = Vec::with_capacity(num_files);

            for (file_idx, (bytes, footer)) in file_blobs.iter().zip(footers).enumerate() {
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::unique(&format!("f-{file_idx}")),
                    16,
                    None,
                    Some(bytes.len() as u64),
                ));
                obj_to_idx.insert(obj_id, file_idx);
                let winning_file = Arc::clone(&winner);
                let lazy =
                    super::VortexLazyTableFile::new(obj_id, root_dt.clone(), session.clone())
                        .with_known_file_size(Some(bytes.len() as u64))
                        .with_cached_footer(footer)
                        .with_pruner(move || {
                            let best = winning_file.load(Ordering::Acquire);
                            Ok(best != usize::MAX && best != file_idx)
                        });
                assert!(lazy.summarize(&AggRequest::row_count()).is_none());
                lazy_files.push(Arc::new(lazy));
            }

            lazy_files.reverse();
            let key = col("event_time").bind(&root_dt)?;
            let plan = VortexLazyTableFile::build_table_plan(lazy_files, root_dt);
            for (best, priority) in [
                (0, PriorityOrder::ascending(key.clone())),
                (num_files - 1, PriorityOrder::descending(key)),
            ] {
                winner.store(usize::MAX, Ordering::Release);
                let scan = Scan::builder_with_scheduler(
                    Arc::clone(&plan),
                    scandal::format::ScanRequest::new(Arc::clone(&bp)),
                    Arc::clone(&scheduler),
                    OrderMode::Unordered,
                )
                .with_session(session.clone())
                .with_priority_order(priority.with_external_feedback())
                .with_expected_workers(4)
                .start();

                let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
                let mut done = [false; 4];
                let mut reads_per_file = vec![0usize; num_files];
                let mut pr_buf = Vec::new();
                let mut batches = 0usize;

                while !done.iter().all(|&d| d) {
                    let mut progressed = false;
                    for (idx, w) in workers.iter_mut().enumerate() {
                        if done[idx] {
                            continue;
                        }
                        match w.step()? {
                            Progress::Batch(_) => {
                                batches += 1;
                                progressed = true;
                                // Simulate a Top-K cutoff that leaves only the best file.
                                if batches == 1 {
                                    winner.store(best, Ordering::Release);
                                }
                            }
                            Progress::Yield => {
                                progressed = true;
                            }
                            Progress::Blocked(_) => {}
                            Progress::Done => {
                                done[idx] = true;
                                progressed = true;
                            }
                        }
                    }
                    pr_buf.clear();
                    let n = scheduler.take_reads(32, &mut pr_buf);
                    for pr in pr_buf.drain(..) {
                        let f_idx = obj_to_idx[&pr.object];
                        reads_per_file[f_idx] += 1;
                        let src = &file_blobs[f_idx];
                        let slice = match pr.read {
                            ByteRead::Range { offset, len, .. } => {
                                let s = offset as usize;
                                src.slice(s..(s + len as usize))
                            }
                            ByteRead::Suffix { len } => {
                                let l = (len as usize).min(src.len());
                                src.slice((src.len() - l)..src.len())
                            }
                        };
                        scheduler.complete(
                            pr.id,
                            Ok(ReadResult::new(
                                BufferHandle::new_host(slice),
                                Some(src.len() as u64),
                            )),
                        );
                    }
                    if !progressed && n == 0 {
                        vortex_error::vortex_bail!("stalled waiting on workers");
                    }
                }

                assert!(batches >= 1);
                assert!(reads_per_file[best] > 0);
                let mut other_reads = 0;
                for (idx, reads) in reads_per_file.into_iter().enumerate() {
                    match idx.abs_diff(best) {
                        0 => {}
                        1..=3 => other_reads += reads,
                        _ => assert_eq!(reads, 0, "read outside first wave at file {idx}"),
                    }
                }
                // Already-open files can also skip their remaining chunks.
                assert!(other_reads < 3 * 4, "read every chunk of the losing files");
            }
            Ok(())
        })
    }

    #[test]
    fn vortex_cache_identity_and_selection_delete_digest_invariants() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = test_session().with_handle(handle);
            let total_rows = 24_576_i64;
            let k = PrimitiveArray::from_iter(0..total_rows).into_array();
            let v = PrimitiveArray::from_iter((0..total_rows).map(|x| x * 2)).into_array();
            let root_arr = StructArray::from_fields(&[("k", k), ("v", v)])?.into_array();
            let mut out = ByteBufferMut::empty();
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(8_192)
                .with_data_block_target_bytes(None)
                .build();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut out, root_arr.to_array_stream())
                .await?;
            let bytes = out.freeze();

            let open_one = |ident: Option<ObjectIdentity>| -> VortexResult<Arc<Plan>> {
                let vxf = session.open_options().open_buffer(bytes.clone())?;
                let mut builder = VortexPlanBuilder::new(session.clone(), ObjectId(1))
                    .with_target_morsel_rows(Some(8_192));
                if let Some(id) = ident {
                    builder = builder.with_object_identity(id);
                }
                builder.build_footer(vxf.footer())
            };

            // 1. Omitted identity -> fail-closed (`None`).
            let unident_plan = open_one(None)?;
            let Plan::RowSequence(scandal::plan::RowSequence::OnDemand(unident_seq)) =
                unident_plan.as_ref()
            else {
                vortex_error::vortex_bail!("expected Plan::RowSequence, got {unident_plan:?}");
            };
            assert!(unident_seq.materialize(0, None)?.cache_identity().is_none());

            // 2. Two independent opens of the same versioned file produce identical fingerprints,
            //    distinct windows produce distinct fingerprints, and distinct versions produce
            //    distinct fingerprints.
            let id_v1_a = ObjectIdentity::versioned("s3://bucket/data.vortex", "etag-v1");
            let id_v1_b = ObjectIdentity::versioned("s3://bucket/data.vortex", "etag-v1");
            let id_v2 = ObjectIdentity::versioned("s3://bucket/data.vortex", "etag-v2");

            let plan_a = open_one(Some(id_v1_a.clone()))?;
            let plan_b = open_one(Some(id_v1_b))?;
            let plan_v2 = open_one(Some(id_v2))?;

            let (
                Plan::RowSequence(scandal::plan::RowSequence::OnDemand(seq_a)),
                Plan::RowSequence(scandal::plan::RowSequence::OnDemand(seq_b)),
                Plan::RowSequence(scandal::plan::RowSequence::OnDemand(seq_v2)),
            ) = (plan_a.as_ref(), plan_b.as_ref(), plan_v2.as_ref())
            else {
                vortex_error::vortex_bail!("expected multi-window Plan::RowSequence");
            };
            assert!(seq_a.region_count() >= 3);

            let win0_a = seq_a
                .materialize(0, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win0 cache_identity"))?;
            let win1_a = seq_a
                .materialize(1, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win1 cache_identity"))?;
            let win0_b = seq_b
                .materialize(0, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win0_b cache_identity"))?;
            let win0_v2 = seq_v2
                .materialize(0, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win0_v2 cache_identity"))?;

            assert_eq!(win0_a.format_tag, "vortex");
            assert!(win0_a.has_version_token());
            assert_eq!(win0_a.row_range, 0..8_192);
            assert_eq!(win1_a.row_range, 8_192..16_384);
            assert_eq!(win0_a.fingerprint_bytes(), win0_b.fingerprint_bytes());
            assert_ne!(win0_a.fingerprint_bytes(), win1_a.fingerprint_bytes());
            assert_ne!(win0_a.fingerprint_bytes(), win0_v2.fingerprint_bytes());

            // 3. `SelectionDeleteSource::cache_digest()` changes when deleted/kept rows change,
            //    and the table retains each physical file’s selection-specific cache identity.
            let del_1 = SelectionDeleteSource::Deleted(RowSet::from_indices(vec![1, 5]));
            let del_2 = SelectionDeleteSource::Deleted(RowSet::from_indices(vec![1, 6]));
            let keep_1 = SelectionDeleteSource::Keep(RowSet::from_indices(vec![1, 5]));
            assert_ne!(del_1.cache_digest(), del_2.cache_digest());
            assert_ne!(del_1.cache_digest(), keep_1.cache_digest());
            assert!(del_1.cache_digest().is_some());

            let vxf = session.open_options().open_buffer(bytes.clone())?;
            let root_dt = vxf.dtype().clone();
            let lazy_a = Arc::new(
                VortexLazyTableFile::new(ObjectId(1), root_dt.clone(), session.clone())
                    .with_object_identity(id_v1_a)
                    .with_cached_footer(vxf.footer().clone())
                    .with_row_filter(
                        None,
                        Selection::IncludeByIndex(StrictSortedBuffer::try_new(Buffer::from_iter(
                            [2_u64, 10],
                        ))?),
                    ),
            );
            let lazy_b = Arc::new(
                VortexLazyTableFile::new(ObjectId(2), root_dt.clone(), session.clone())
                    .with_object_identity(ObjectIdentity::versioned(
                        "s3://bucket/data.vortex",
                        "etag-v1",
                    ))
                    .with_cached_footer(vxf.footer().clone())
                    .with_row_filter(
                        None,
                        Selection::IncludeByIndex(StrictSortedBuffer::try_new(Buffer::from_iter(
                            [2_u64, 11],
                        ))?),
                    ),
            );
            let id_lazy_a = lazy_a
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing lazy_a cache_identity"))?;
            let id_lazy_b = lazy_b
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing lazy_b cache_identity"))?;
            assert_ne!(id_lazy_a.fingerprint_bytes(), id_lazy_b.fingerprint_bytes());

            // Both selections start at row 2. The file minimum is still a lower bound
            // on the selected values, but using it for their exact minimum would be wrong.
            let key = col("k").bind(&root_dt)?;
            let min = AggRequest::expr(key.clone(), Min.bind(NumericalAggregateOpts::default()));
            let lower = AggRequest::expr(key, ValueBound.bind(ValueBoundOptions { upper: false }));
            let plan = VortexLazyTableFile::build_table_plan(vec![lazy_a, lazy_b], root_dt);
            let Plan::RowSequence(scandal::plan::RowSequence::Stored(children)) = plan.as_ref()
            else {
                vortex_error::vortex_bail!("expected a stored table sequence");
            };
            for (child, identity) in children.iter().zip([id_lazy_a, id_lazy_b]) {
                assert!(child.summarize(&min).is_none());
                assert!(child.summarize(&lower).is_none());
                let Plan::Lazy(file) = child.as_ref() else {
                    vortex_error::vortex_bail!("missing file")
                };
                assert_eq!(
                    file.visit_summary(&lower, 1),
                    Some(Scalar::from(0_i64).into_nullable())
                );
                let actual = child
                    .cache_identity()
                    .ok_or_else(|| vortex_error::vortex_err!("missing file identity"))?;
                assert_eq!(actual.fingerprint_bytes(), identity.fingerprint_bytes());
            }

            Ok(())
        })
    }
}
