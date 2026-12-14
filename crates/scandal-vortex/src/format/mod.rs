//! Vortex as a [`FileFormat`]: opens a file's footer and zone maps once, then plans each query's
//! scan from them.

mod plan;
mod summary;
#[cfg(test)]
mod tests;
mod window;
mod zone_maps;
mod zone_stats;
mod zone_table;
mod zones;

use std::fmt;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::compile::CompiledConjunct;
use scandal::format::ExpandedFile;
use scandal::format::LayoutDemand;
use scandal::format::{ExpansionRequest, FileFormat, ZoneAnswerCache, ZoneAnswers, ZoneGrain};
use scandal::io::ObjectSpec;
use scandal::plan::{AggRequest, DeleteSource, FieldId, MetadataRequest, NodeIo, ValueBound};
use scandal::plan::{LazyLayout, LazyNode};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_layout::segments::SegmentSource;
use vortex_session::VortexSession;

pub use self::zone_stats::{CachedVortexZoneBounds, VortexZoneStatEntry};
pub(crate) use self::zone_table::VortexZoneTable;
use crate::DecodedZoneStatsCache;
use crate::builder::read_footer;

/// The Vortex file format.
#[derive(Clone, Debug)]
pub struct VortexFormat {
    session: VortexSession,
}

impl VortexFormat {
    /// A format that decodes with `session`'s encodings.
    #[must_use]
    pub const fn new(session: VortexSession) -> Self {
        Self { session }
    }
}

impl FileFormat for VortexFormat {
    fn name(&self) -> &'static str {
        "vortex"
    }

    fn extension(&self) -> &'static str {
        "vortex"
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        async move {
            let file = VortexFileNode::open(object, self.session.clone(), io).await?;
            Ok(Arc::new(file) as Arc<dyn LazyNode>)
        }
        .boxed()
    }
}

/// A Vortex file's footer and the zone-map segments of its columns, with per-column zone
/// statistics decoded on first use and kept for later queries.
#[derive(Clone)]
pub struct VortexFileNode {
    /// The file, registered on each plan's scheduler.
    object: ObjectSpec,
    footer: Footer,
    zone_segments: Arc<FxHashMap<u32, BufferHandle>>,
    zone_bounds: Arc<RwLock<CachedVortexZoneBounds>>,
    zone_tables: Arc<RwLock<CachedZoneTables>>,
    zone_answers: Arc<ZoneAnswerCache>,
    zone_stats: Arc<DecodedZoneStatsCache>,
    session: VortexSession,
}

type CachedZoneTables = FxHashMap<FieldId, Option<Arc<VortexZoneTable>>>;

impl fmt::Debug for VortexFileNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFileNode")
            .field("row_count", &self.footer.layout().row_count())
            .field("zone_segments", &self.zone_segments.len())
            .finish_non_exhaustive()
    }
}

impl VortexFileNode {
    /// Reads the footer of the file `object`, registering it on `io`'s scheduler, and prefetches
    /// the zone-map segment of every zoned column.
    pub async fn open(
        object: &ObjectSpec,
        session: VortexSession,
        io: &mut NodeIo<'_>,
    ) -> VortexResult<Self> {
        let id = io.bind_object(object)?;
        let size = io.scheduler().object_len(id);
        let (footer, tail) = read_footer(id, size, None, &session, io).await?;
        let zone_segments = Self::prefetch_zone_segments(&footer, id, tail, io).await?;
        Ok(Self::new(object.clone(), footer, zone_segments, session))
    }

    /// The metadata of the file `object`, which a host already opened through its own Vortex
    /// reader, from the reader's `footer`, with every zoned column's zone-map segment requested
    /// from the reader's `segments` (which often holds them from the footer read), so the file
    /// is not read twice.
    pub async fn from_reader(
        object: ObjectSpec,
        footer: Footer,
        segments: &dyn SegmentSource,
        session: VortexSession,
    ) -> VortexResult<Self> {
        let zone_segments = Self::request_zone_segments(&footer, segments).await?;
        Ok(Self::new(object, footer, zone_segments, session))
    }

    fn new(
        object: ObjectSpec,
        footer: Footer,
        zone_segments: FxHashMap<u32, BufferHandle>,
        session: VortexSession,
    ) -> Self {
        Self {
            object,
            footer,
            zone_segments: Arc::new(zone_segments),
            zone_bounds: Arc::default(),
            zone_tables: Arc::default(),
            zone_answers: Arc::default(),
            zone_stats: Arc::new(DecodedZoneStatsCache::new()),
            session,
        }
    }

    /// The file's footer.
    #[must_use]
    pub const fn footer(&self) -> &Footer {
        &self.footer
    }

    /// Prefetched zone-map segments, keyed by segment id.
    #[must_use]
    pub fn zone_segments(&self) -> &Arc<FxHashMap<u32, BufferHandle>> {
        &self.zone_segments
    }

    /// Decoded zone-map tables, shared with the plans built from this file.
    #[must_use]
    pub const fn zone_stats_cache(&self) -> &Arc<DecodedZoneStatsCache> {
        &self.zone_stats
    }
}

impl LazyNode for VortexFileNode {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::Opaque
    }

    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn has_exact_physical_rows(&self) -> bool {
        true
    }

    fn dtype(&self) -> &DType {
        self.footer.layout().dtype()
    }

    fn estimated_physical_rows(&self) -> u64 {
        self.footer.layout().row_count()
    }

    fn exact_summary_with_budget(
        &self,
        request: &AggRequest,
        max_summaries: usize,
    ) -> Option<Scalar> {
        if max_summaries == 0 {
            return None;
        }
        self.exact_summary(request)
    }

    fn value_bound_with_budget(
        &self,
        request: &ValueBound,
        max_summaries: usize,
    ) -> Option<Scalar> {
        if max_summaries == 0 {
            return None;
        }
        self.value_bound(request)
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        self.exact_from_footer(request)
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        self.bound_from_footer(request)
    }

    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        // Vortex keeps one zone grain per column, so both grains get the same answers.
        self.zone_answers.get_or_answer(requests, grain, || {
            self.answer_zones(requests).ok().flatten()
        })
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<scandal::plan::Plan>>> {
        let planned = self.plan_for(request, io);
        async move { Ok(planned.await?.into_plan(request)) }.boxed()
    }
}

/// How to lay out one scan of a Vortex file.
#[derive(Clone, Debug)]
pub struct VortexScanParams<'a> {
    /// Conjuncts known before the scan started.
    static_conjuncts: &'a [CompiledConjunct],
    /// Conjuncts to prune with at open time.
    open_conjuncts: &'a [CompiledConjunct],
    /// Whether `open_conjuncts` adds dynamic conjuncts to `static_conjuncts`.
    has_open_dynamic_conjuncts: bool,
    /// Columns whose per-zone statistics the plan must carry for dynamic filters.
    dynamic_zone_cols: &'a [FieldId],
    /// What to read and evaluate.
    demand: Option<Arc<LayoutDemand>>,
    /// Preferred rows per morsel.
    target_morsel_rows: Option<u64>,
    /// Split morsels along the file's natural chunk boundaries.
    prefer_natural_chunks: bool,
    /// Keep each zone in its own morsel.
    one_zone_per_morsel: bool,
    /// Workers that will scan the plan concurrently; sizes [`VortexFileNode::plan_scan`]'s
    /// shared state, and is ignored when planning dynamic zones.
    expected_workers: usize,
    /// Rows deleted from the file, in file row ordinals, applied to each planned window.
    deletes: Option<&'a Arc<dyn DeleteSource>>,
}

impl<'a> VortexScanParams<'a> {
    /// The layout `request` asks for, resolving projections against `dtype` when the request
    /// carries no [`LayoutDemand`].
    #[must_use]
    pub fn for_request(request: &'a ExpansionRequest, dtype: &DType) -> Self {
        let (requirements, hints) = (request.requirements(), request.hints());
        let one_zone_per_morsel = request.ranks_dynamic_zones() || requirements.ordered.is_some();
        let prune = request.allows_open_pruning();
        Self {
            static_conjuncts: if prune {
                request.static_conjuncts()
            } else {
                &[]
            },
            open_conjuncts: if prune { request.open_conjuncts() } else { &[] },
            has_open_dynamic_conjuncts: prune && request.has_open_dynamic_conjuncts(),
            dynamic_zone_cols: &requirements.dynamic_zone_cols,
            demand: Some(request.demand_for(dtype)),
            target_morsel_rows: hints.target_morsel_rows,
            prefer_natural_chunks: hints.target_morsel_rows.is_none() && !one_zone_per_morsel,
            one_zone_per_morsel,
            expected_workers: hints.expected_workers,
            deletes: request.deletes(),
        }
    }
}

impl VortexFileNode {
    /// Plans the file for `request`, with what planning learned.
    fn plan_for<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<ExpandedFile>> {
        async move {
            let object = io.bind_object(&self.object)?;
            let mut params = VortexScanParams::for_request(request, self.dtype());
            // An ordered scan over fine zones gets one morsel per zone of the key's zone map,
            // so each morsel lines up with the zone statistics `zone_aggregates` answers from.
            if let Some(ordered) = request.requirements().ordered
                && ordered.fine_zones
                && params.target_morsel_rows.is_none()
                && let Some(zone_len) = self.zone_len(ordered.column)
            {
                params.target_morsel_rows = Some(zone_len);
                params.prefer_natural_chunks = false;
            }
            let (plan, dynamic_zones_pruned) = self.plan_scan(object, &params, io).await?;
            let plan = ExpandedFile {
                dynamic_zones_pruned,
                ..ExpandedFile::new(plan)
            };
            // Without open predicates the windows partition the file in order.
            if params.open_conjuncts.is_empty() {
                return Ok(plan.with_file_zones(request, || Arc::new(self.clone())));
            }
            Ok(plan)
        }
        .boxed()
    }
}
