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
use scandal::cache::PlanCacheIdentity;
use scandal::format::SubtreeDemand;
use scandal::io::{ByteRead, IoIntent, IoRequest, ObjectId, ObjectIdentity, ReadHint, ReadTarget};
use scandal::kernel::RowSet;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{
    AggRequest, Field, FieldMask, FieldMaskOps, FieldOrdinal, IoContext, LazyNode, MetadataRequest,
    Plan, RowRestriction, ValueBound, ZoneSelection, ZoneSource,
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
/// [`scandal::operator::scan::Scan`] (e.g. multi-file `VortexLazyTableFile` scans) never assign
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

/// Query candidates in the local physical positions of a Vortex window.
#[derive(Debug, PartialEq, Eq)]
pub enum WindowSelection {
    All,
    Empty,
    Restricted(RowRestriction),
}

impl WindowSelection {
    #[must_use]
    pub const fn is_all(&self) -> bool {
        matches!(self, Self::All)
    }
}

/// Converts a Vortex [`Selection`] over `active_range` into a [`WindowSelection`] summary.
#[must_use]
pub fn window_selection(selection: &Selection, active_range: &Range<u64>) -> WindowSelection {
    if active_range.is_empty() {
        return WindowSelection::Empty;
    }
    match selection {
        Selection::All => WindowSelection::All,
        Selection::IncludeByIndex(indices) => {
            let slice = indices.as_ref();
            let lo = slice.partition_point(|&idx| idx < active_range.start);
            let hi = slice.partition_point(|&idx| idx < active_range.end);
            if lo >= hi {
                return WindowSelection::Empty;
            }
            let win_len = active_range.end - active_range.start;
            let count = u64::try_from(hi - lo).unwrap_or(u64::MAX);
            if count == win_len {
                return WindowSelection::All;
            }
            let local: Vec<u64> = slice[lo..hi]
                .iter()
                .map(|&idx| idx - active_range.start)
                .collect();
            WindowSelection::Restricted(RowRestriction::Include(
                RowSet::from_indices(local)
                    .unwrap_or_else(|_| unreachable!("indices are inside the active range")),
            ))
        }
        _ => {
            let keep = selection.row_mask(active_range).mask().clone();
            if keep.all_false() {
                WindowSelection::Empty
            } else if keep.all_true() {
                WindowSelection::All
            } else {
                WindowSelection::Restricted(RowRestriction::Exclude(
                    RowSet::from_mask(0, keep.not())
                        .unwrap_or_else(|_| unreachable!("a zero-based mask always fits")),
                ))
            }
        }
    }
}

impl VortexLowerCx {
    /// Lower a physical window using the scan’s local demand. Split
    /// columns and nested evidence follow that same view, even after schema
    /// adaptation or discharge of an ancestor predicate.
    pub(crate) fn lower_selected(
        self,
        layout: &LayoutRef,
        demand: Arc<SubtreeDemand>,
        row_range: Option<Range<u64>>,
        selection: WindowSelection,
        shared_state: Arc<VortexSharedState>,
    ) -> VortexResult<Arc<Plan>> {
        if matches!(selection, WindowSelection::Empty) || demand.is_empty() {
            return Ok(Arc::new(Plan::Empty {
                dtype: layout.dtype().clone(),
            }));
        }
        let window = row_range.filter(|r| r.start != 0 || r.end < layout.row_count());
        let demand = if window.is_some() || !selection.is_all() {
            Arc::new(Arc::unwrap_or_clone(demand).with_row_restriction())
        } else {
            demand
        };
        let cols = FieldMaskOps::resolve_struct_indices(layout.dtype(), demand.field_masks());
        let split_cols = (!cols.is_empty()).then(|| cols.into_iter().map(FieldOrdinal).collect());
        let cx = self
            .with_split_cols(split_cols)
            .with_demand(Some(demand))
            .with_window_and_state(window, shared_state);
        let data = cx.lower(layout)?;
        Ok(match selection {
            WindowSelection::Restricted(restriction) => {
                Arc::new(Plan::Selected { data, restriction })
            }
            WindowSelection::All | WindowSelection::Empty => data,
        })
    }

    /// Prepare a context for a file opened with the built-in layout registry.
    #[cfg(test)]
    pub fn for_footer(
        footer: &Footer,
        session: &VortexSession,
        segments: Arc<dyn SegmentSource>,
        object_id: ObjectId,
    ) -> VortexLowerCx {
        VortexLowerCx::new(
            builtin_lowerer_registry(),
            segments,
            Arc::clone(footer.segment_map()),
            session,
            object_id,
            global_next_share_id(),
        )
    }

    /// Collects `IoIntent::Hint(ReadHint::Announce)` requests for all non-empty data segments of the columns
    /// decoded by this query plan directly from `footer`'s layout tree and `segment_map` in
    /// $O(\text{\#projected\_segments})$ without materializing per-morsel [`Plan`] children.
    pub fn collect_projected_segment_announces(
        request: &ScanRequest,
        footer: &Footer,
        object_id: ObjectId,
    ) -> VortexResult<Vec<IoRequest>> {
        let root_layout = footer.layout();
        if root_layout.row_count() == 0 {
            return Ok(Vec::new());
        }
        let cols = request.decode_columns();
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
                IoRequest::new(target, IoIntent::Hint(ReadHint::Announce))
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
    cached_segments: Arc<FxHashMap<u32, BufferHandle>>,
    on_footer: Option<FooterCacheHook>,
    row_range: Option<Range<u64>>,
    selection: Selection,
    registry: Option<VortexLowererRegistry>,
    shared_state: Option<Arc<VortexSharedState>>,
    decoded_cache: Option<Arc<DecodedSegmentCache>>,
}

impl fmt::Debug for VortexLazyTableFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexLazyTableFile")
            .field("object_id", &self.object_id)
            .field("known_file_size", &self.known_file_size)
            .field("known_row_count", &self.known_row_count)
            .field("has_cached_footer", &self.cached_footer.is_some())
            .finish_non_exhaustive()
    }
}

impl VortexLazyTableFile {
    /// Combines lazy table files into one [`Plan::Concat`] for cross-file work-stealing inside a
    /// single [`scandal::operator::scan::Scan`]. The layout retains physical file order. Supply ranking
    /// per execution through [`scandal::operator::scan::ScanBuilder::with_subtree_ranking`].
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
            cached_segments: Arc::default(),
            on_footer: None,
            row_range: None,
            selection: Selection::All,
            registry: None,
            shared_state: None,
            decoded_cache: None,
        }
    }

    /// Custom lowerers participate in the same expansion as built-in layouts.
    /// They receive demand only when the active scan opens the file.
    #[must_use]
    pub fn with_registry(mut self, registry: VortexLowererRegistry) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Shares a single [`Arc<VortexSharedState>`] across multiple files in a table scan instead of
    /// allocating a dedicated `64 MiB` [`DecodedSegmentCache`] per file.
    /// The state caches split windows using its own fixed worker count, which
    /// overrides the scan hint. Use [`Self::with_decoded_cache`] to share only
    /// decoded segments while allowing each scan to choose its own splits.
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

    /// Attaches a known byte length so the footer suffix read becomes an exact range read.
    #[must_use]
    pub fn with_known_file_size(mut self, size: Option<u64>) -> Self {
        self.known_file_size = size;
        self
    }

    /// Attaches a known row count so `LazyNode::row_domain` is exact before opening the footer.
    #[must_use]
    pub fn with_known_row_count(mut self, row_count: u64) -> Self {
        self.known_row_count = Some(row_count);
        self
    }

    /// Attaches a pre-parsed [`Footer`] so expanding this file performs zero footer I/O.
    #[must_use]
    pub fn with_cached_footer(self, footer: Footer) -> Self {
        self.with_opened_footer(footer, FxHashMap::default())
    }

    pub(crate) fn with_opened_footer(
        mut self,
        footer: Footer,
        segments: FxHashMap<u32, BufferHandle>,
    ) -> Self {
        self.cached_segments = Arc::new(segments);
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

    /// Restricts this file to a per-file row range and selection.
    #[must_use]
    pub fn with_row_filter(mut self, row_range: Option<Range<u64>>, selection: Selection) -> Self {
        self.row_range = row_range;
        self.selection = selection;
        self
    }

    // A custom registry can reinterpret a built-in encoding. Only its
    // lowerers can supply evidence or identities for those logical values.
    fn physical_identity(&self) -> Option<ObjectIdentity> {
        self.registry
            .is_none()
            .then(|| self.object_identity.clone())
            .flatten()
    }

    fn cached_source(&self) -> Option<VortexFileZoneSource> {
        if self.registry.is_some() {
            return None;
        }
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

    async fn lower_opened_footer(
        &self,
        footer: Footer,
        preloaded: Arc<FxHashMap<u32, BufferHandle>>,
        demand: Arc<SubtreeDemand>,
        request: &scandal::format::ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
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
        let selection = if matches!(self.selection, Selection::All) {
            window_selection(&self.selection, &active_range)
        } else {
            let selection = self.selection.clone();
            let range = active_range.clone();
            io.compute(move |_| Ok(window_selection(&selection, &range)))
                .await?
        };
        let whole = active_range == (0..file_rows) && selection.is_all();

        let shared_state = if let Some(shared) = &self.shared_state {
            shared.insert_preloaded_for_object(self.object_id, (*preloaded).clone());
            Arc::clone(shared)
        } else {
            let mut st = VortexSharedState::with_shared_segments(Arc::clone(&preloaded))
                .with_defer_canonical(true)
                .with_expected_workers(request.hints().expected_workers);
            if let Some(cache) = &self.decoded_cache {
                st = st.with_decoded_segment_cache(Arc::clone(cache));
            }
            Arc::new(st)
        };
        let cx = VortexLowerCx::new(
            self.registry
                .as_ref()
                .map_or_else(|| builtin_lowerer_registry(), |registry| registry),
            Arc::new(UnreachableSegmentSource),
            Arc::clone(footer.segment_map()),
            &self.session,
            self.object_id,
            global_next_share_id(),
        )
        .with_object_identity(self.physical_identity());

        // Selections use the original physical positions. A custom decoder
        // can change logical values, invalidating built-in footer proofs.
        if whole && self.registry.is_none() {
            let expanded = cx
                .with_window_and_state(None, shared_state)
                .plan_file(footer, &preloaded, demand, request, io)
                .await?;
            return Ok(expanded.into_plan(request));
        }
        let target = request.hints().target_morsel_rows;
        io.compute(move |_| {
            cx.with_target_morsel_rows(target).lower_selected(
                footer.layout(),
                demand,
                Some(active_range),
                selection,
                shared_state,
            )
        })
        .await
    }
}

impl LazyNode for VortexLazyTableFile {
    fn row_domain(&self) -> scandal::RowDomain {
        let Some(file_rows) = self.known_row_count else {
            return scandal::RowDomain::Estimated(0);
        };
        let active = self.row_range.as_ref().map_or(0..file_rows, |r| {
            r.start.min(file_rows)..r.end.min(file_rows)
        });
        scandal::RowDomain::Exact(active.end.saturating_sub(active.start))
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn exact_summary_with_budget(&self, req: &AggRequest, max_summaries: usize) -> Option<Scalar> {
        if max_summaries == 0 {
            return None;
        }
        self.exact_summary(req)
    }

    fn value_bound(&self, req: &ValueBound) -> Option<Scalar> {
        if self.row_range.is_some() || !matches!(self.selection, Selection::All) {
            return None;
        }
        let source = self.cached_source()?;
        let facts = source.resident_zone_facts(Some(&req.input)).ok()??;
        facts.value_bounds(req, &ZoneSelection::all(1)).pop()?
    }

    fn value_bound_with_budget(&self, req: &ValueBound, max_summaries: usize) -> Option<Scalar> {
        if max_summaries == 0 {
            return None;
        }
        self.value_bound(req)
    }

    fn ranking_hint(&self, req: &MetadataRequest, max_summaries: usize) -> Option<Scalar> {
        if max_summaries == 0 {
            return None;
        }
        // Only a scheduling estimate can ignore row visibility.
        match req {
            MetadataRequest::Bound(_) => {
                self.cached_source()?.zone_ranking_hints(req, &[0])?.pop()?
            }
            MetadataRequest::Exact(req) => self.exact_summary_with_budget(req, max_summaries),
        }
    }

    fn exact_summary(&self, req: &AggRequest) -> Option<Scalar> {
        if self.row_range.is_some() || !matches!(self.selection, Selection::All) {
            return None;
        }
        self.cached_source()?.eval_aggregate_sync(req)
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        let object = self.physical_identity()?;
        let file_rows = self
            .cached_footer
            .as_ref()
            .map(Footer::row_count)
            .or(self.known_row_count)?;
        let active = self.row_range.as_ref().map_or(0..file_rows, |r| {
            r.start.min(file_rows)..r.end.min(file_rows)
        });
        // The persisted delete digest describes stored visibility only.
        if !matches!(self.selection, Selection::All) || active.is_empty() {
            return None;
        }
        Some(PlanCacheIdentity::new("vortex", object, active))
    }

    fn expand<'a>(
        &'a self,
        request: &'a scandal::format::ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        if request.deletes().is_some() {
            return Box::pin(async {
                vortex_error::vortex_bail!(
                    "Vortex selection plans cannot apply an external file delete mask"
                )
            });
        }
        let demand = request.demand_for(self.dtype());
        if demand.is_empty() {
            let dtype = self.dtype.clone();
            return Box::pin(async move { Ok(Arc::new(Plan::Empty { dtype })) });
        }
        Box::pin(async move {
            let (footer, preloaded) = if let Some(footer) = &self.cached_footer {
                (footer.clone(), Arc::clone(&self.cached_segments))
            } else {
                let opened = open_footer_sans_io(
                    self.object_id,
                    self.known_file_size,
                    None,
                    &self.session,
                    io,
                )
                .await?;
                if let Some(hook) = &self.on_footer {
                    hook(&opened.0);
                }
                (opened.0, Arc::new(opened.1))
            };
            self.lower_opened_footer(footer, preloaded, demand, request, io)
                .await
        })
    }
}

#[cfg(test)]
mod tests {
    use scandal::plan::{CompareOperator, dynamic};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, Ordering};

    use crate::{ScandalDataSource, VortexFileEntry};
    use futures::TryStreamExt;
    use scandal::io::{
        ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
        PhysicalReadResult,
    };
    use scandal::kernel::RowSet;
    use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress, SubtreeRanking};
    use scandal::plan::{
        AggRequest, AggregateFnVTableExt, ColumnSelection, FieldOrdinal, LazyNode, MetadataRequest,
        NumericalAggregateOpts, Plan, RowRestriction, ValueBound,
    };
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
    use vortex_scan::row_idx::row_idx;
    use vortex_scan::selection::Selection;
    use vortex_scan::strict_sorted_buffer::StrictSortedBuffer;
    use vortex_scan::{DataSource, ScanRequest as VortexScanRequest};
    use vortex_session::VortexSession;

    use super::{VortexLazyTableFile, VortexLowerCx, WindowSelection, window_selection};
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
            let source = ScandalDataSource::from_file(
                &file,
                Arc::new(bytes.clone()),
                "in-memory",
                Some(bytes.len() as u64),
            );
            let mut uncached = source.files()[0].clone();
            uncached.cached_footer = None;
            uncached.location = "other".into();
            let multi_file = ScandalDataSource::from_files(
                file.dtype().clone(),
                session.clone(),
                vec![source.files()[0].clone(), uncached],
            )?;
            for ordered in [false, true] {
                for limit in [None, Some(3)] {
                    let scan = multi_file
                        .scan(VortexScanRequest {
                            ordered,
                            limit,
                            projection: row_idx(),
                            row_range: Some(5..7),
                            ..VortexScanRequest::default()
                        })
                        .await?;
                    let mut stream = Box::pin(scan.into_array_stream());
                    let mut positions = Vec::new();
                    while let Some(batch) = stream.try_next().await? {
                        positions.extend_from_slice(
                            batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>(),
                        );
                    }
                    // Ordered limits are local, with final trimming left to the host.
                    let expected = if !ordered && limit.is_some() {
                        &[5, 6, 5][..]
                    } else {
                        &[5, 6, 5, 6][..]
                    };
                    assert_eq!(positions, expected, "ordered={ordered} limit={limit:?}");
                }
                let window = source
                    .scan(VortexScanRequest {
                        ordered,
                        filter: Some(eq(col("key"), lit(7_i64))),
                        projection: row_idx(),
                        row_range: Some(5..14),
                        ..VortexScanRequest::default()
                    })
                    .await?;
                let mut batches = Box::pin(window.into_array_stream());
                let mut indices = Vec::new();
                while let Some(batch) = batches.try_next().await? {
                    let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
                    indices.extend_from_slice(array.as_slice::<u64>());
                }
                assert_eq!(indices, [7], "ordered={ordered}");
                for (key, column, expected) in [
                    (-1_i64, "value", vec![]),
                    (7, "value", vec![107_i64]),
                    (7, "key", vec![7]),
                ] {
                    let request = VortexScanRequest {
                        ordered,
                        filter: Some(eq(col("key"), lit(key))),
                        projection: col(column),
                        split_concurrency: std::num::NonZeroUsize::new(2),
                        ..VortexScanRequest::default()
                    };
                    let scan = source.scan(request).await?;
                    let dtype = scan.dtype().clone();
                    let mut partitions = scan.partitions();
                    let mut values = Vec::new();
                    let mut first = true;
                    let multi = !ordered
                        && vortex_utils::parallelism::get_available_parallelism().unwrap_or(1) > 1;
                    while let Some(partition) = partitions.try_next().await? {
                        let mut batches = partition.execute()?;
                        // An unpolled sibling still in the partition stream owns
                        // a right to consume the entire shared projection.
                        if first && multi {
                            first = false;
                            drop(batches);
                            continue;
                        }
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
    fn ordered_zero_limit_skips_uncached_footer() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = test_session().with_handle(handle);
            let input = StructArray::from_fields(&[(
                "value",
                PrimitiveArray::from_iter([1_i64]).into_array(),
            )])?
            .into_array();
            // This empty object would fail any attempt to parse its footer.
            let source = ScandalDataSource::from_files(
                input.dtype().clone(),
                session,
                vec![VortexFileEntry {
                    location: "invalid".into(),
                    read_at: Arc::new(ByteBufferMut::empty().freeze()),
                    byte_size: None,
                    cached_footer: None,
                    latency_profile: None,
                }],
            )?;
            let scan = source
                .scan(VortexScanRequest {
                    ordered: true,
                    projection: col("value"),
                    limit: Some(0),
                    ..VortexScanRequest::default()
                })
                .await?;
            let mut batches = Box::pin(scan.into_array_stream());
            assert!(batches.try_next().await?.is_none());
            Ok(())
        })
    }

    #[test]
    fn ordered_uncached_partition_limits_selected_matches_in_file_order() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = test_session().with_handle(handle);
            let mut ctx = session.create_execution_ctx();
            let rows = 0..262_144_u64;
            let input = StructArray::from_fields(&[
                (
                    "key",
                    PrimitiveArray::from_iter(rows.clone().map(|r| r % 2)).into_array(),
                ),
                (
                    "value",
                    PrimitiveArray::from_iter(rows.map(|r| r + 100)).into_array(),
                ),
            ])?
            .into_array();
            let dtype = input.dtype().clone();
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(131_072)
                .with_data_block_target_bytes(None)
                .build();
            let mut bytes = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut bytes, input.to_array_stream())
                .await?;
            let source = ScandalDataSource::from_files(
                dtype,
                session,
                vec![VortexFileEntry {
                    location: "uncached".into(),
                    read_at: Arc::new(bytes.freeze()),
                    byte_size: None,
                    cached_footer: None,
                    latency_profile: None,
                }],
            )?;

            // The first two qualifying positions straddle a chunk boundary.
            // Projecting row_idx also requires an exact root at bind time,
            // making a fallback to unordered mode fail even with immediate I/O.
            for (projection, offset) in [(col("value"), 100_u64), (row_idx(), 0)] {
                let request = VortexScanRequest {
                    ordered: true,
                    projection,
                    filter: Some(eq(col("key"), lit(1_u64))),
                    row_range: Some(5..200_000),
                    selection: Selection::IncludeByIndex(StrictSortedBuffer::try_new(
                        Buffer::from_iter([1_u64, 6, 7, 131_072, 131_075, 131_077]),
                    )?),
                    limit: Some(2),
                    ..VortexScanRequest::default()
                };
                let scan = source.scan(request).await?;
                let mut batches = Box::pin(scan.into_array_stream());
                let mut values = Vec::new();
                while let Some(batch) = batches.try_next().await? {
                    let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
                    values.extend_from_slice(array.as_slice::<u64>());
                }
                assert_eq!(values, [7 + offset, 131_075 + offset]);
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

            let request_a = scandal::operator::scan::ScanRequest::project_columns(
                &root_dt,
                None,
                ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
            )?;

            let request_b = scandal::operator::scan::ScanRequest::project_columns(
                &root_dt,
                None,
                ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            )?;

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-col-major-announce"),
                16,
                Some(CoalesceConfig::object_storage()),
                Some(file_bytes.len() as u64),
            ));

            let announces_a = VortexLowerCx::collect_projected_segment_announces(
                &request_a,
                vxf.footer(),
                obj_id,
            )?;
            let announces_b = VortexLowerCx::collect_projected_segment_announces(
                &request_b,
                vxf.footer(),
                obj_id,
            )?;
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
            let request = request_a;
            let plan =
                VortexLowerCx::for_footer(vxf.footer(), &session, vxf.segment_source(), obj_id)
                    .lower_selected(
                        vxf.footer().layout(),
                        request
                            .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
                            .demand_for(&root_dt),
                        None,
                        WindowSelection::All,
                        shared_state,
                    )?;
            let scan = Scan::builder_with_scheduler(
                plan,
                request,
                Arc::clone(&scheduler),
                ScanOrder::Unordered,
            )?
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
                        ScanWorkerProgress::Compute(work) => {
                            w.complete(work.execute())?;
                            progressed = true;
                        }
                        ScanWorkerProgress::Batch(b) => {
                            total_rows += b.len();
                            progressed = true;
                        }
                        ScanWorkerProgress::Yield => {
                            progressed = true;
                        }
                        ScanWorkerProgress::Blocked(_) => {}
                        ScanWorkerProgress::Done => {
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
            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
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
                let lazy =
                    super::VortexLazyTableFile::new(obj_id, root_dt.clone(), session.clone())
                        .with_known_file_size(Some(bytes.len() as u64))
                        .with_cached_footer(footer);
                lazy_files.push(Arc::new(lazy));
            }

            lazy_files.reverse();
            let key = col("event_time").bind(&root_dt)?;
            let plan = VortexLazyTableFile::build_table_plan(lazy_files, root_dt.clone());
            for (best, priority) in [
                (0, SubtreeRanking::ascending(key.clone())),
                (num_files - 1, SubtreeRanking::descending(key.clone())),
            ] {
                // A cutoff belongs to one execution. No state on a physical
                // file is reset when another scan chooses the opposite order.
                let (op, initial, limit) = if best == 0 {
                    (CompareOperator::Lt, i64::MAX, rows_per_file)
                } else {
                    (CompareOperator::Gte, i64::MIN, (best as i64) * 1_000_000)
                };
                let cutoff = Arc::new(AtomicI64::new(initial));
                let current = Arc::clone(&cutoff);
                let predicate = dynamic(
                    op,
                    move || Scalar::from(current.load(Ordering::Acquire)).into_value(),
                    key.dtype().clone(),
                    true,
                    col("event_time"),
                )
                .bind(&root_dt)?;
                let request = scandal::operator::scan::ScanRequest::project_columns(
                    &root_dt,
                    Some(predicate),
                    ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
                )?;
                let scan = Scan::builder_with_scheduler(
                    Arc::clone(&plan),
                    request,
                    Arc::clone(&scheduler),
                    ScanOrder::Unordered,
                )?
                .with_session(session.clone())
                .with_subtree_ranking(priority.with_external_feedback())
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
                            ScanWorkerProgress::Compute(work) => {
                                w.complete(work.execute())?;
                                progressed = true;
                            }
                            ScanWorkerProgress::Batch(_) => {
                                batches += 1;
                                progressed = true;
                                // Simulate a Top-K cutoff that leaves only the best file.
                                if batches == 1 {
                                    cutoff.store(limit, Ordering::Release);
                                }
                            }
                            ScanWorkerProgress::Yield => {
                                progressed = true;
                            }
                            ScanWorkerProgress::Blocked(_) => {}
                            ScanWorkerProgress::Done => {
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
                            ByteRead::Range {
                                byte_offset: offset,
                                len_bytes: len,
                                ..
                            } => {
                                let s = offset as usize;
                                src.slice(s..(s + len as usize))
                            }
                            ByteRead::Suffix { len_bytes: len } => {
                                let l = (len as usize).min(src.len());
                                src.slice((src.len() - l)..src.len())
                            }
                        };
                        scheduler.complete(
                            pr.id,
                            Ok(PhysicalReadResult::new(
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
    fn vortex_cache_identity_declines_query_selections() -> VortexResult<()> {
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
            let Plan::Concat(scandal::plan::PartitionSequence::OnDemand(unident_seq)) =
                unident_plan.as_ref()
            else {
                vortex_error::vortex_bail!("expected Plan::Concat, got {unident_plan:?}");
            };
            assert!(
                unident_seq
                    .partition_plan(0, None)?
                    .cache_identity()
                    .is_none()
            );

            // 2. Two independent opens of the same versioned file produce identical fingerprints,
            //    distinct windows produce distinct fingerprints, and distinct versions produce
            //    distinct fingerprints.
            let id_v1_a = ObjectIdentity::immutable("s3://bucket/data.vortex", "etag-v1");
            let id_v1_b = ObjectIdentity::immutable("s3://bucket/data.vortex", "etag-v1");
            let id_v2 = ObjectIdentity::immutable("s3://bucket/data.vortex", "etag-v2");

            let plan_a = open_one(Some(id_v1_a.clone()))?;
            let plan_b = open_one(Some(id_v1_b))?;
            let plan_v2 = open_one(Some(id_v2))?;

            let (
                Plan::Concat(scandal::plan::PartitionSequence::OnDemand(seq_a)),
                Plan::Concat(scandal::plan::PartitionSequence::OnDemand(seq_b)),
                Plan::Concat(scandal::plan::PartitionSequence::OnDemand(seq_v2)),
            ) = (plan_a.as_ref(), plan_b.as_ref(), plan_v2.as_ref())
            else {
                vortex_error::vortex_bail!("expected multi-window Plan::Concat");
            };
            assert!(seq_a.partition_count() >= 3);

            let win0_a = seq_a
                .partition_plan(0, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win0 cache_identity"))?;
            let win1_a = seq_a
                .partition_plan(1, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win1 cache_identity"))?;
            let win0_b = seq_b
                .partition_plan(0, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win0_b cache_identity"))?;
            let win0_v2 = seq_v2
                .partition_plan(0, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win0_v2 cache_identity"))?;

            assert_eq!(win0_a.format_tag, "vortex");
            assert!(win0_a.has_version_token());
            assert_eq!(win0_a.row_range, 0..8_192);
            assert_eq!(win1_a.row_range, 8_192..16_384);
            assert_eq!(win0_a.fingerprint_bytes(), win0_b.fingerprint_bytes());
            assert_ne!(win0_a.fingerprint_bytes(), win1_a.fingerprint_bytes());
            assert_ne!(win0_a.fingerprint_bytes(), win0_v2.fingerprint_bytes());

            // 3. Restricted files decline result reuse before opening.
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
                    .with_object_identity(ObjectIdentity::immutable(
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
            assert!(lazy_a.cache_identity().is_none());
            assert!(lazy_b.cache_identity().is_none());
            // Both selections start at row 2. The file minimum is still a lower bound
            // on the selected values, but using it for their exact minimum would be wrong.
            let key = col("k").bind(&root_dt)?;
            let min = AggRequest::expr(key.clone(), Min.bind(NumericalAggregateOpts::default()));
            let lower = ValueBound {
                input: key,
                upper: false,
            };
            let plan = VortexLazyTableFile::build_table_plan(vec![lazy_a, lazy_b], root_dt);
            let Plan::Concat(scandal::plan::PartitionSequence::Stored(children)) = plan.as_ref()
            else {
                vortex_error::vortex_bail!("expected a stored table sequence");
            };
            for child in children.iter() {
                assert!(child.exact_summary(&min).is_none());
                assert!(child.value_bound(&lower).is_none());
                let Plan::Lazy(file) = child.as_ref() else {
                    vortex_error::vortex_bail!("missing file")
                };
                assert_eq!(
                    file.ranking_hint(&MetadataRequest::Bound(lower.clone()), 1),
                    Some(Scalar::from(0_i64).into_nullable())
                );
                assert!(child.cache_identity().is_none());
            }

            Ok(())
        })
    }

    #[test]
    fn selection_polarity_and_origin_survive_windowing() -> VortexResult<()> {
        let indices = StrictSortedBuffer::try_new(Buffer::from_iter([1_u64, 100, 103, 111]))?;
        let local = RowSet::from_indices(vec![0, 3])?;
        assert_eq!(
            window_selection(&Selection::IncludeByIndex(indices.clone()), &(100..110)),
            WindowSelection::Restricted(RowRestriction::Include(local.clone()))
        );
        assert_eq!(
            window_selection(&Selection::ExcludeByIndex(indices), &(100..110)),
            WindowSelection::Restricted(RowRestriction::Exclude(local))
        );
        Ok(())
    }
}
