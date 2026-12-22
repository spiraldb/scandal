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
use rustc_hash::FxHashMap;
use scandal::cache::PlanCacheIdentity;
use scandal::format::SubtreeDemand;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::kernel::RowSet;
use scandal::plan::{
    AggRequest, FieldMaskExt, FieldOrdinal, IoContext, LazyNode, MetadataRequest, Plan,
    ReadPreview, RowRestriction, ValueBound, ZoneSelection, ZoneSource,
};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::Footer;
use vortex_layout::LayoutRef;
use vortex_scan::selection::Selection;
use vortex_session::VortexSession;

use crate::open_footer_sans_io;
use crate::registry::{
    DecodedSegmentCache, VortexLowerCx, VortexLowererRegistry, VortexSharedState,
};
use crate::stats::VortexFileZoneSource;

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
        let cols = demand.field_masks().resolve_struct_indices(layout.dtype());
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
        object_id: ObjectId,
    ) -> VortexLowerCx {
        VortexLowerCx::new(
            builtin_lowerer_registry(),
            Arc::clone(footer.segment_map()),
            session,
            object_id,
            global_next_share_id(),
        )
    }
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
        let cx = VortexLowerCx::with_state(
            self.registry
                .as_ref()
                .map_or_else(|| builtin_lowerer_registry(), |registry| registry),
            Arc::clone(footer.segment_map()),
            &self.session,
            self.object_id,
            global_next_share_id(),
            Arc::clone(&shared_state),
        )
        .with_host_io_metered(
            io.scheduler()
                .budget()
                .is_some_and(|b| b.reserves_host_io()),
        )
        .with_target_morsel_rows(request.hints().target_morsel_rows)
        .with_object_identity(self.physical_identity());

        // Selections use the original physical positions. A custom decoder
        // can change logical values, invalidating built-in footer proofs.
        if whole && self.registry.is_none() {
            let expanded = cx
                .plan_file(footer, &preloaded, demand, request, io)
                .await?;
            return Ok(expanded.into_plan(request));
        }
        io.compute(move |_| {
            cx.lower_selected(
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
    fn proves_all_rows_visible(&self) -> bool {
        matches!(self.selection, Selection::All)
    }

    fn preview_reads(
        &self,
        field: FieldOrdinal,
        row_count: u64,
        rows: &RowSet,
    ) -> Option<ReadPreview> {
        if self.registry.is_some() {
            return None;
        }
        let footer = self.cached_footer.as_ref()?;
        if footer.dtype() != &self.dtype {
            return None;
        }
        let file_rows = footer.row_count();
        let active = self.row_range.as_ref().map_or(0..file_rows, |r| {
            r.start.min(file_rows)..r.end.min(file_rows)
        });
        if active.end.checked_sub(active.start)? != row_count {
            return None;
        }
        let decoded_cache = self.decoded_cache.as_deref().or_else(|| {
            self.shared_state
                .as_deref()
                .map(|s| s.decoded_segments().as_ref())
        });
        let preview = crate::field_source::preview_struct_field_reads(
            footer.layout(),
            footer.segment_map(),
            self.object_id,
            &active,
            Some(&self.cached_segments),
            self.shared_state.as_deref(),
            decoded_cache,
            field,
            rows,
        )?;
        // Expansion has not run yet (and may prune or apply a selection); expose as an estimate.
        Some(match preview {
            ReadPreview::Exact(reads) | ReadPreview::Estimate(reads) => {
                ReadPreview::Estimate(reads)
            }
        })
    }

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
mod tests;
