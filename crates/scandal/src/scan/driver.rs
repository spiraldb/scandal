//! Driver 1 (`Scan`): `open`, `splitter`, `worker`, `scheduler`, `dynamic_filter`, `telemetry`.

use std::cmp::Ordering as CmpOrdering;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::cache::ScanKvCache;
use crate::compile::Blueprint;
use crate::format::{PrunedZones, ScanRequest};
use crate::host::HostScanTelemetry;
use crate::io::{IoAdmission, IoIntent, IoLimits, IoRequest, IoScheduler};
use crate::kernel::{LateMatCostGate, LateMaterializationMode};
use crate::morsel::{CanonicalSlots, ConjunctEwmaTable};
use crate::plan::{
    AggRequest, BoundExpression, Chunking, Emit, EvidenceView, NumericalAggregateOpts, Plan,
    PlanSequence, RowSpan, ScanQuery, ValueBound, ValueBoundOptions,
};
use crate::split::Splitter;
use crate::sync::{OrderBuffer, RowLimit, Waiter};

use super::worker::Worker;

mod plan;
mod work;
pub use plan::ScanPlan;
use plan::ScanShape;
pub(super) use work::Work;

/// Advisory scheduling preference for [`OrderMode::Unordered`] scans.
///
/// Never affects correctness or output ordering — only reorders `Plan::Concat` children
/// (using [`crate::plan::LazyNode::summarize`]) and `Plan::Indexed` zones (using
/// [`crate::plan::EvidenceSource::eval_aggregate`]) so an upstream Top-K `DynamicExpression`
/// converges within the first 1–2 files or zones.
#[derive(Clone, Debug)]
pub struct PriorityOrder {
    /// Bound sort-key expression evaluated against file/zone `min`/`max` stats.
    pub expr: BoundExpression,
    /// `true` for `DESC` (visit highest `max` first), `false` for `ASC` (visit lowest `min` first).
    pub descending: bool,
    /// Minimum average zone span (in rows) before intra-file zone reordering activates,
    /// preserving contiguous read coalescing on fine-grained object-store layouts.
    pub min_zone_rows: u64,
}

impl PriorityOrder {
    /// Default minimum zone span (64K rows) for intra-file zone reordering.
    pub const DEFAULT_MIN_ZONE_ROWS: u64 = 65_536;

    /// Constructs an ascending (`min`-first) priority scheduling hint.
    #[must_use]
    pub const fn ascending(expr: BoundExpression) -> Self {
        Self {
            expr,
            descending: false,
            min_zone_rows: Self::DEFAULT_MIN_ZONE_ROWS,
        }
    }

    /// Constructs a descending (`max`-first) priority scheduling hint.
    #[must_use]
    pub const fn descending(expr: BoundExpression) -> Self {
        Self {
            expr,
            descending: true,
            min_zone_rows: Self::DEFAULT_MIN_ZONE_ROWS,
        }
    }

    /// Overrides the minimum average zone span (in rows) for intra-file zone reordering.
    #[must_use]
    pub const fn with_min_zone_rows(mut self, min_zone_rows: u64) -> Self {
        self.min_zone_rows = min_zone_rows;
        self
    }

    /// Returns the extreme-value [`AggRequest`] (`Max` for descending, `Min` for ascending).
    #[must_use]
    pub(crate) fn agg_request(&self) -> AggRequest {
        let func = if self.descending {
            Max.bind(NumericalAggregateOpts::default())
        } else {
            Min.bind(NumericalAggregateOpts::default())
        };
        AggRequest::expr(self.expr.clone(), func)
    }

    pub(crate) fn bound_request(&self) -> AggRequest {
        AggRequest::expr(
            self.expr.clone(),
            ValueBound.bind(ValueBoundOptions {
                upper: self.descending,
            }),
        )
    }

    /// Compares two optional extreme-value scalars so best candidates sort first; missing/null
    /// stats sort last.
    #[must_use]
    pub(crate) fn compare_scalars(
        a: Option<&Scalar>,
        b: Option<&Scalar>,
        descending: bool,
    ) -> CmpOrdering {
        let a = a.filter(|s| !s.is_null());
        let b = b.filter(|s| !s.is_null());
        match (a, b) {
            (Some(sa), Some(sb)) => {
                let ord = sa.partial_cmp(sb).unwrap_or(CmpOrdering::Equal);
                if descending { ord.reverse() } else { ord }
            }
            (Some(_), None) => CmpOrdering::Less,
            (None, Some(_)) => CmpOrdering::Greater,
            (None, None) => CmpOrdering::Equal,
        }
    }

    /// Reorders `Plan::Concat` children best-first using `LazyNode::summarize` while preserving
    /// every child's original row range. Returns `None` if no child has summary stats.
    pub(crate) fn order_concat_children(
        &self,
        base_offset: u64,
        children: &[Arc<Plan>],
    ) -> Option<Vec<(Range<u64>, Arc<Plan>)>> {
        if children.len() <= 1 {
            return None;
        }
        let req = self.bound_request();
        let exact = self.agg_request();
        let mut any_stat = false;
        let mut scored: Vec<(Option<Scalar>, Range<u64>, Arc<Plan>)> =
            Vec::with_capacity(children.len());
        let mut off = base_offset;
        for child in children {
            let end = off.saturating_add(child.row_count());
            let mut view = child.evidence();
            let mut restricted = false;
            while let EvidenceView::Restricted(data) = view {
                restricted = true;
                view = data.evidence();
            }
            let stat = match view {
                // Do not recursively traverse a table to score one branch.
                EvidenceView::Partitions(_) => None,
                _ if restricted => view.summary(&req),
                _ => view.summary(&req).or_else(|| view.summary(&exact)),
            };
            if stat.as_ref().is_some_and(|s| !s.is_null()) {
                any_stat = true;
            }
            scored.push((stat, off..end, Arc::clone(child)));
            off = end;
        }
        if !any_stat {
            return None;
        }
        let desc = self.descending;
        scored.sort_by(|a, b| Self::compare_scalars(a.0.as_ref(), b.0.as_ref(), desc));
        Some(
            scored
                .into_iter()
                .map(|(_, range, child)| (range, child))
                .collect(),
        )
    }
}

/// Controls for optional zone maps and I/O-backed secondary indexes.
/// Resident proofs and all residual predicates remain active in every mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EvidencePolicy {
    /// Use available work, latency and memory grants to choose or overlap reads.
    #[default]
    Adaptive,
    /// Wait for applicable zone maps and indexes before reading data.
    AlwaysWait,
    /// Bypass optional zone and index reads.
    AlwaysRead,
}

/// Declarative sans-IO execution options for [`Scan`].
#[derive(Clone, Debug)]
pub struct ScanOptions {
    /// Emitted batch chunking contract (`Aligned { max_rows: 65_536 }` default).
    pub chunking: Chunking,
    /// Expected number of concurrent [`Worker`]s joining this scan (`1` default).
    pub expected_workers: usize,
    /// Global row-index base offset added to `vortex.row_idx` projections (`0` default).
    pub row_idx_offset: u64,
    /// Sans-IO adaptive 1-RTT vs. 2-RTT late-materialization cost gate.
    pub late_mat_gate: LateMatCostGate,
    /// Scheduling policy for optional secondary indexes.
    pub evidence_policy: EvidencePolicy,
    /// Optional shared sans-IO KV cache (`None` default, zero overhead when disabled).
    pub kv_cache: Option<Arc<ScanKvCache>>,
    /// Optional format-agnostic scan-global [`crate::io::MetadataCache`].
    pub metadata_cache: Option<Arc<crate::io::MetadataCache>>,
    /// Maximum number of concurrent `Plan::Lazy` scouts per worker (`1` default).
    ///
    /// Increasing this value allows high-RTT object stores to overlap metadata opens across
    /// multiple lazy files/partitions simultaneously.
    pub max_concurrent_lazy_scouts: usize,
    /// Scan-wide limit on active lazy files in concat runs.
    /// A grant covers cache lookup, expansion and all descendant work. Defaults to unlimited.
    pub max_scan_lazy_scouts: usize,
}

impl PartialEq for ScanOptions {
    fn eq(&self, other: &Self) -> bool {
        self.chunking == other.chunking
            && self.expected_workers == other.expected_workers
            && self.row_idx_offset == other.row_idx_offset
            && self.evidence_policy == other.evidence_policy
            && self.late_mat_gate == other.late_mat_gate
            && match (&self.kv_cache, &other.kv_cache) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            }
            && match (&self.metadata_cache, &other.metadata_cache) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            }
            && self.max_concurrent_lazy_scouts == other.max_concurrent_lazy_scouts
            && self.max_scan_lazy_scouts == other.max_scan_lazy_scouts
    }
}

impl Eq for ScanOptions {}

impl Default for ScanOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl ScanOptions {
    /// Set the policy for optional I/O-backed secondary indexes.
    #[must_use]
    pub const fn with_evidence_policy(mut self, policy: EvidencePolicy) -> Self {
        self.evidence_policy = policy;
        self
    }

    /// Constructs default [`ScanOptions`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            chunking: Scan::DEFAULT_CHUNKING,
            expected_workers: 1,
            row_idx_offset: 0,
            late_mat_gate: LateMatCostGate::new(),
            evidence_policy: EvidencePolicy::Adaptive,
            kv_cache: None,
            metadata_cache: None,
            max_concurrent_lazy_scouts: 1,
            max_scan_lazy_scouts: usize::MAX,
        }
    }

    /// Overrides the emitted batch [`Chunking`] contract.
    #[must_use]
    pub const fn with_chunking(mut self, chunking: Chunking) -> Self {
        self.chunking = chunking;
        self
    }

    /// Hints the expected number of concurrent workers joining the scan.
    #[must_use]
    pub const fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.expected_workers = if expected_workers == 0 {
            1
        } else {
            expected_workers
        };
        self
    }

    /// Sets the global row-index base offset added to `vortex.row_idx` projections.
    #[must_use]
    pub const fn with_row_idx_offset(mut self, offset: u64) -> Self {
        self.row_idx_offset = offset;
        self
    }

    /// Configures the [`LateMatCostGate`] governing 1-RTT fusion vs. 2-RTT late materialization.
    #[must_use]
    pub const fn with_late_mat_gate(mut self, gate: LateMatCostGate) -> Self {
        self.late_mat_gate = gate;
        self
    }

    /// Attaches a format-agnostic scan-global [`crate::io::MetadataCache`].
    #[must_use]
    pub fn with_metadata_cache(mut self, cache: Arc<crate::io::MetadataCache>) -> Self {
        self.metadata_cache = Some(cache);
        self
    }

    /// Sets the [`LateMaterializationMode`] (`Adaptive`, `AlwaysLate`, or `AlwaysFuseSingleRtt`).
    #[must_use]
    pub const fn with_late_materialization_mode(mut self, mode: LateMaterializationMode) -> Self {
        self.late_mat_gate = self.late_mat_gate.with_mode(mode);
        self
    }

    /// Attaches a shared [`ScanKvCache`] for Tier-1 (`PredicateBitmap`) and Tier-2
    /// (`ScanResult` / `AggregatePartial`) caching.
    #[must_use]
    pub fn with_kv_cache(mut self, kv_cache: Arc<ScanKvCache>) -> Self {
        self.kv_cache = Some(kv_cache);
        self
    }

    /// Sets the maximum number of concurrent `Plan::Lazy` scouts per worker (`>= 1`, default `1`).
    #[must_use]
    pub const fn with_max_concurrent_lazy_scouts(mut self, max_scouts: usize) -> Self {
        self.max_concurrent_lazy_scouts = if max_scouts == 0 { 1 } else { max_scouts };
        self
    }

    /// Bounds active lazy files across workers in concat runs (minimum one).
    #[must_use]
    pub const fn with_max_scan_lazy_scouts(mut self, max_scouts: usize) -> Self {
        self.max_scan_lazy_scouts = if max_scouts == 0 { 1 } else { max_scouts };
        self
    }
}

/// Output ordering contract for `Scan`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum OrderMode {
    Unordered,
    WorkerOrdered,
    RowOrdered,
    /// Reverse row-ordered scan (`N-1` down to `0`): traverses row-level `Plan::Concat` /
    /// `Plan::Sequence` children back-to-front and reverses rows within each emitted batch while
    /// preserving `OrderBuffer` + `RowLimit` early-stop semantics (`ORDER BY col DESC LIMIT k` on
    /// ascending-sorted zones).
    Reverse,
}

/// 4-arm progress result from `Worker::step()`.
#[derive(Debug)]
pub enum Progress {
    Batch(ArrayRef),
    Yield,
    Blocked(Waiter),
    Done,
}

/// Explicit mutually-exclusive output ordering and row-limit state shared between [`Scan`] and
/// its [`Worker`]s (eliminating impossible `RowOrdered` + `unordered_remaining` combinations).
#[derive(Clone, Debug)]
pub(crate) enum OutputControl {
    Unordered {
        limit: Option<Arc<RowLimit>>,
        remaining: Option<Arc<AtomicU64>>,
    },
    RowOrdered {
        buffer: Arc<OrderBuffer<ArrayRef>>,
        reverse_row_count: Option<u64>,
    },
}

impl OutputControl {
    #[inline]
    pub(crate) fn order_buffer(&self) -> Option<&Arc<OrderBuffer<ArrayRef>>> {
        match self {
            Self::RowOrdered { buffer, .. } => Some(buffer),
            Self::Unordered { .. } => None,
        }
    }

    #[inline]
    pub(crate) fn is_reverse_rows(&self) -> bool {
        self.reverse_row_count().is_some()
    }

    pub(crate) fn reverse_row_count(&self) -> Option<u64> {
        match self {
            Self::RowOrdered {
                reverse_row_count, ..
            } => *reverse_row_count,
            Self::Unordered { .. } => None,
        }
    }

    #[inline]
    pub(crate) fn is_done(&self) -> bool {
        match self {
            Self::RowOrdered { buffer, .. } => buffer.is_done(),
            Self::Unordered { remaining, .. } => remaining
                .as_ref()
                .is_some_and(|rem| rem.load(Ordering::Acquire) == 0),
        }
    }

    #[inline]
    pub(crate) fn has_row_limit(&self) -> bool {
        match self {
            Self::RowOrdered { buffer, .. } => buffer.row_limit().initial_limit().is_some(),
            Self::Unordered { limit, remaining } => limit.is_some() || remaining.is_some(),
        }
    }

    #[inline]
    pub(crate) fn is_past_limit_cutoff(&self, row_start: u64) -> bool {
        match self {
            Self::RowOrdered { buffer, .. } => {
                row_start >= buffer.row_limit().speculative_cutoff_row()
            }
            Self::Unordered { limit, .. } => limit
                .as_ref()
                .is_some_and(|rl| row_start >= rl.speculative_cutoff_row()),
        }
    }

    #[inline]
    pub(crate) fn is_pioneer(&self, row_start: u64) -> bool {
        match self {
            Self::RowOrdered { buffer, .. } => row_start <= buffer.next_expected_row(),
            Self::Unordered { limit, .. } => limit.is_some() && row_start == 0,
        }
    }

    #[inline]
    pub(crate) fn mark_pruned(&self, row_range: Range<u64>) {
        if let Self::RowOrdered { buffer, .. } = self {
            drop(buffer.guard(row_range));
        }
    }
}

#[derive(Debug)]
pub(crate) struct ReversedPlanSequence {
    inner: Arc<dyn PlanSequence>,
}

impl ReversedPlanSequence {
    pub(crate) fn new(inner: Arc<dyn PlanSequence>) -> Self {
        Self { inner }
    }
}

impl PlanSequence for ReversedPlanSequence {
    fn len(&self) -> usize {
        self.inner.len()
    }

    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let rows = self.row_count();
        let child_count = self.len();
        if idx >= child_count {
            return rows..rows;
        }
        // Contiguous children partition 0..rows, so reflect both boundaries.
        let range = self.inner.child_row_range(child_count - 1 - idx);
        RowSpan::new(range).reversed(rows).rows()
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let rev_idx = self
            .len()
            .checked_sub(1)
            .and_then(|last| last.checked_sub(idx))
            .ok_or_else(|| vortex_err!("ReversedPlanSequence index {idx} out of bounds"))?;
        self.inner.materialize(rev_idx, query)
    }
}

/// Point-in-time admission diagnostics. Scan-local counts and shared scheduler
/// counters have different scopes. Their byte totals can overlap and must not be summed.
#[derive(Clone, Copy, Debug)]
pub struct ScanAdmission {
    /// File grants held through cache lookup, expansion and descendant work.
    pub active_file_count: usize,
    /// Peak simultaneous file grants, zero when the cap is disabled.
    pub peak_file_count: usize,
    /// Bytes behind the current prefix in this scan's order buffer.
    pub ordered_bytes: usize,
    /// Pending and submitted reads and retained buffers across this scheduler.
    pub scheduler: IoAdmission,
    /// Live permits and evictable cache charges in the shared segment budget.
    pub segment_bytes: Option<usize>,
    pub cached_bytes: Option<usize>,
}

/// A single execution, including its host bindings and outstanding work.
pub struct Scan {
    shape: ScanShape,
    work: Work,
    started: AtomicBool,
}

impl fmt::Debug for Scan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scan")
            .field("order_mode", &self.shape.order_mode)
            .field("requested_limit", &self.shape.requested_limit)
            .field("expected_workers", &self.work.expected_workers)
            .field("row_idx_offset", &self.work.row_idx_offset)
            .field("chunking", &self.work.chunking)
            .finish_non_exhaustive()
    }
}

impl Scan {
    /// Default emitted batch chunking (`Aligned { max_rows: 65_536 }`).
    pub const DEFAULT_CHUNKING: Chunking = Chunking::Aligned { max_rows: 65_536 };
    /// Opens a `Scan` of `plan` for `request` with a default `IoScheduler`.
    #[must_use]
    pub fn open(
        plan: Arc<Plan>,
        request: impl Into<Arc<ScanRequest>>,
        order_mode: OrderMode,
    ) -> Self {
        Self::open_with_scheduler(
            plan,
            request,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
            order_mode,
        )
    }

    /// Opens a `Scan` of `plan` for `request` using an existing `IoScheduler`.
    ///
    /// The scan runs `request`'s blueprint, and every lazy node it expands, however late, is
    /// expanded for `request`: the plan's root node gets it whole, every node below it without
    /// its deletes, each with the query narrowed to the node. The zones the request's nodes
    /// prune, while the host planned them or while the scan expands them, count in
    /// [`Self::telemetry`].
    #[must_use]
    pub fn open_with_scheduler(
        plan: Arc<Plan>,
        request: impl Into<Arc<ScanRequest>>,
        scheduler: Arc<IoScheduler>,
        order_mode: OrderMode,
    ) -> Self {
        Self::bind(ScanShape::new(plan, order_mode), request.into(), scheduler)
    }

    fn bind(shape: ScanShape, mut request: Arc<ScanRequest>, scheduler: Arc<IoScheduler>) -> Self {
        // The direct-tree path has the same positional contract as Layout::plan.
        // A lazy child cannot compact rows ahead of an ordered buffer or row_idx.
        if !request.needs.row_address
            && (matches!(shape.order_mode, OrderMode::RowOrdered | OrderMode::Reverse)
                || request.blueprint.emit.depends_on_row_idx())
        {
            Arc::make_mut(&mut request).spec.needs.row_address = true;
        }
        if request.pruned.is_none() {
            Arc::make_mut(&mut request).pruned = Some(Arc::new(PrunedZones::default()));
        }
        let reduction = request.blueprint.is_reduction();
        let frontier = shape.frontier(reduction);
        let rows = shape.root.row_count();
        let output = Self::build_output_control(&shape, reduction, &scheduler, false);
        let work = Work::new(frontier, request, scheduler, output);
        if !reduction && shape.requested_limit == Some(0) && rows > 0 {
            work.telemetry.mark_cancelled_early();
        }
        Self {
            shape,
            work,
            started: AtomicBool::new(false),
        }
    }

    fn build_output_control(
        shape: &ScanShape,
        is_reduction: bool,
        scheduler: &IoScheduler,
        file_cap: bool,
    ) -> OutputControl {
        let total_rows = shape.root.row_count();
        let order_mode = shape.order_mode;
        let requested_limit = shape.requested_limit;
        if is_reduction {
            return OutputControl::Unordered {
                limit: None,
                remaining: None,
            };
        }
        if matches!(order_mode, OrderMode::RowOrdered | OrderMode::Reverse) {
            let buffer = OrderBuffer::new(total_rows, requested_limit);
            // Reordering is optional. Respect small host grants, while the
            // earliest required span remains eligible even at zero headroom.
            if (requested_limit.is_some() || file_cap)
                && let Some(budget) = scheduler.budget()
            {
                buffer.set_reorder_ceiling_bytes(
                    buffer.reorder_ceiling_bytes().min(budget.capacity_bytes()),
                );
            }
            OutputControl::RowOrdered {
                buffer: Arc::new(buffer),
                reverse_row_count: (order_mode == OrderMode::Reverse).then_some(total_rows),
            }
        } else {
            match requested_limit {
                Some(limit) => OutputControl::Unordered {
                    limit: Some(Arc::new(RowLimit::bounded(limit))),
                    remaining: Some(Arc::new(AtomicU64::new(limit))),
                },
                None => OutputControl::Unordered {
                    limit: None,
                    remaining: None,
                },
            }
        }
    }

    fn require_configurable(&mut self) {
        assert!(
            !*self.started.get_mut(),
            "configure the query before attaching workers"
        );
    }

    fn rebuild_frontier(&mut self) {
        let frontier = self
            .shape
            .frontier(self.work.request.blueprint.is_reduction());
        frontier.set_lazy_scout_limit(self.work.frontier.lazy_scout_limit());
        self.work.frontier = frontier;
    }

    fn rebuild_output_control(&mut self) {
        let is_reduction = self.work.request.blueprint.is_reduction();
        self.work.output = Self::build_output_control(
            &self.shape,
            is_reduction,
            &self.work.scheduler,
            self.work.frontier.lazy_scout_limit() != usize::MAX,
        );
        if !is_reduction && self.shape.requested_limit == Some(0) && self.shape.root.row_count() > 0
        {
            self.work.telemetry.mark_cancelled_early();
        }
    }

    /// Attaches an advisory [`PriorityOrder`] scheduling hint (best-first file/zone ordering for
    /// [`OrderMode::Unordered`] Top-K scans). Ignored when `order_mode != OrderMode::Unordered`.
    #[must_use]
    pub fn with_priority_order(mut self, order: PriorityOrder) -> Self {
        if *self.started.get_mut() || self.shape.order_mode != OrderMode::Unordered {
            return self;
        }
        self.shape.priority_order = Some(order);
        self.rebuild_frontier();
        self
    }

    /// Configures a contiguous `RowLimit` for this `Scan`.
    ///
    /// Ignored when the active [`Emit`] is a reduction ([`Emit::Aggregate`] or [`Emit::GroupBy`]),
    /// and automatically preserved & applied if [`Self::with_emit`] subsequently switches back to
    /// [`Emit::Project`] or [`Emit::Unnest`].
    ///
    /// # Panics
    /// Panics if a worker has already attached to this execution.
    #[must_use]
    pub fn with_row_limit(mut self, limit: u64) -> Self {
        self.require_configurable();
        self.shape.requested_limit = Some(limit);
        self.rebuild_output_control();
        self
    }

    /// Configures or replaces the bound filter predicate on this `Scan` while preserving `Emit`.
    ///
    /// # Panics
    /// Panics if a worker has already attached to this execution.
    #[must_use]
    pub fn with_filter(mut self, filter: BoundExpression) -> Self {
        self.require_configurable();
        self.work
            .rebind(self.work.request.blueprint.with_filter(Some(filter)));
        self
    }

    /// Configures the mutually exclusive output mode (`Emit::Project`, `Emit::Aggregate`,
    /// `Emit::GroupBy`, or `Emit::Unnest`) on this `Scan`, rebuilding `OutputControl` so reduction
    /// emits disable `RowOrdered` / `row_limit` while row-emitting modes restore both.
    ///
    /// # Panics
    /// Panics after worker attachment or when adding a physical row index to
    /// a plan whose row boundaries are still estimates. Prefer binding the
    /// desired output with [`crate::format::Layout::plan`] to handle errors.
    #[must_use]
    pub fn with_emit(mut self, emit: Emit) -> Self {
        self.require_configurable();
        if emit.depends_on_row_idx() {
            assert!(
                self.shape.root.row_domain().exact_count().is_some(),
                "row index projection requires exact physical row counts"
            );
            Arc::make_mut(&mut self.work.request).spec.needs.row_address = true;
        }
        let was_reduction = self.work.request.blueprint.is_reduction();
        self.work
            .rebind(self.work.request.blueprint.with_emit(emit));
        if self.shape.order_mode == OrderMode::Reverse
            && was_reduction != self.work.request.blueprint.is_reduction()
        {
            self.rebuild_frontier();
        }
        self.rebuild_output_control();
        self
    }

    /// Overrides the [`VortexSession`] used by scan workers and Arrow host streams.
    ///
    /// # Panics
    /// Panics if a worker has already attached to this execution.
    #[must_use]
    pub fn with_session(mut self, session: VortexSession) -> Self {
        self.require_configurable();
        self.work.session = session;
        self
    }

    /// Attaches an external shared [`CanonicalSlots`] cache (e.g. shared across partitions of a
    /// single file in DataFusion so dictionary values are canonicalized once per file).
    #[must_use]
    pub fn with_canonical_slots(mut self, slots: Arc<CanonicalSlots>) -> Self {
        self.work.canonical_slots = slots;
        self
    }

    /// Sets the global row-index base offset added to `vortex.row_idx` projections (e.g. when
    /// scanning a sub-range `[start..end)` of a file).
    ///
    /// # Panics
    /// Panics if a worker has already attached to this execution.
    #[must_use]
    pub fn with_row_idx_offset(mut self, offset: u64) -> Self {
        self.require_configurable();
        self.work.row_idx_offset = offset;
        self
    }

    /// Applies a declarative [`ScanOptions`] bundle to this [`Scan`].
    ///
    /// # Panics
    /// Panics if a worker has already attached to this execution.
    #[must_use]
    pub fn with_options(mut self, options: ScanOptions) -> Self {
        self.require_configurable();
        self.work.chunking = options.chunking;
        self.work.expected_workers = options.expected_workers.max(1);
        self.work.row_idx_offset = options.row_idx_offset;
        self.work.evidence_policy = options.evidence_policy;
        self.work.late_mat_gate = options.late_mat_gate;
        self.work.kv_cache = options.kv_cache;
        if let Some(cache) = options.metadata_cache
            && let Some(sched) = Arc::get_mut(&mut self.work.scheduler)
        {
            sched.set_metadata_cache(cache);
        }
        self.work.max_concurrent_lazy_scouts = options.max_concurrent_lazy_scouts.max(1);
        self.work
            .frontier
            .set_lazy_scout_limit(options.max_scan_lazy_scouts.max(1));
        if self.work.output.order_buffer().is_some() {
            self.rebuild_output_control();
        }
        self
    }

    /// Returns the active [`ScanOptions`] configured on this [`Scan`].
    #[must_use]
    pub fn options(&self) -> ScanOptions {
        ScanOptions {
            chunking: self.work.chunking,
            expected_workers: self.work.expected_workers,
            row_idx_offset: self.work.row_idx_offset,
            late_mat_gate: self.work.late_mat_gate,
            evidence_policy: self.work.evidence_policy,
            kv_cache: self.work.kv_cache.clone(),
            metadata_cache: Some(Arc::clone(self.work.scheduler.metadata_cache())),
            max_concurrent_lazy_scouts: self.work.max_concurrent_lazy_scouts,
            max_scan_lazy_scouts: self.work.frontier.lazy_scout_limit(),
        }
    }

    /// Attaches a shared [`ScanKvCache`] to this [`Scan`].
    #[must_use]
    pub fn with_kv_cache(mut self, kv_cache: Arc<ScanKvCache>) -> Self {
        self.work.kv_cache = Some(kv_cache);
        self
    }

    /// Returns the optional [`ScanKvCache`] attached to this [`Scan`].
    #[must_use]
    pub const fn kv_cache(&self) -> Option<&Arc<ScanKvCache>> {
        self.work.kv_cache.as_ref()
    }

    /// Configures the sans-IO [`LateMatCostGate`] governing 1-RTT fusion vs. 2-RTT late materialization.
    #[must_use]
    pub const fn with_late_mat_gate(mut self, gate: LateMatCostGate) -> Self {
        self.work.late_mat_gate = gate;
        self
    }

    /// Configures the [`LateMaterializationMode`] (`Adaptive`, `AlwaysLate`, or `AlwaysFuseSingleRtt`).
    #[must_use]
    pub const fn with_late_materialization_mode(mut self, mode: LateMaterializationMode) -> Self {
        self.work.late_mat_gate = self.work.late_mat_gate.with_mode(mode);
        self
    }

    /// Returns the configured [`LateMatCostGate`].
    #[must_use]
    pub const fn late_mat_gate(&self) -> LateMatCostGate {
        self.work.late_mat_gate
    }

    /// Configures output batch [`Chunking`] (used to bound fan-out batch sizes under [`Emit::Unnest`]).
    #[must_use]
    pub const fn with_chunking(mut self, chunking: Chunking) -> Self {
        self.work.chunking = chunking;
        self
    }

    /// Returns the configured [`Chunking`] contract.
    #[must_use]
    pub const fn chunking(&self) -> Chunking {
        self.work.chunking
    }

    /// Hints the expected number of concurrent workers joining this [`Scan`] so the first worker
    /// partitions budget headroom and unclaimed chunks fairly before sibling workers arrive.
    #[must_use]
    /// Overrides the expected concurrent worker count for this scan.
    pub fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.work.expected_workers = expected_workers.max(1);
        self
    }

    /// Returns the expected concurrent worker count for this scan.
    #[must_use]
    pub const fn expected_workers(&self) -> usize {
        self.work.expected_workers
    }

    /// Returns the scan's requested row limit, if any.
    #[must_use]
    pub const fn requested_limit(&self) -> Option<u64> {
        self.shape.requested_limit
    }

    /// Returns `true` when any pushed conjunct carries a dynamic filter subscription.
    #[must_use]
    pub fn has_dynamic_filters(&self) -> bool {
        self.work
            .request
            .blueprint
            .dyn_updates()
            .iter()
            .any(Option::is_some)
    }

    /// Returns `true` when this scan runs with a TopK / priority ordering.
    #[must_use]
    pub const fn has_priority_order(&self) -> bool {
        self.shape.priority_order.is_some()
    }

    /// Shares an existing [`ConjunctEwmaTable`] across scans (e.g. across partitioned file scans
    /// or repeated query executions).
    #[must_use]
    pub fn with_ewma(mut self, ewma: Arc<ConjunctEwmaTable>) -> Self {
        self.work.ewma = ewma;
        self
    }

    /// Returns the scan's shared [`ConjunctEwmaTable`].
    #[must_use]
    pub fn ewma(&self) -> &Arc<ConjunctEwmaTable> {
        &self.work.ewma
    }

    /// Returns the [`VortexSession`] configured on this `Scan`.
    #[must_use]
    pub fn session(&self) -> &VortexSession {
        &self.work.session
    }

    /// Creates a `Splitter` to partition `plan` into `n` distributed splits.
    #[must_use]
    pub fn splitter(plan: Arc<Plan>, n: usize) -> Splitter {
        Splitter::new(plan, n)
    }

    /// Spawns a new `Worker` sharing this scan's `Frontier`, `IoScheduler`, `DynamicFilter`, and `CanonicalSlots`.
    #[must_use]
    pub fn worker(&self) -> Worker {
        self.started.store(true, Ordering::Relaxed);
        Worker::bind(
            &self.work,
            self.shape.priority_order.clone(),
            match self.shape.root.as_ref() {
                Plan::Lazy(root) => Some(Arc::clone(root)),
                _ => None,
            },
        )
    }

    /// Announces prospective [`IoRequest`] targets on this scan's shared [`crate::io::IoScope`] via
    /// [`IoIntent::Announce`] (`seed_priority == None`), enabling column-major coalescing across
    /// chunks on the first worker's `Fetch` without initiating speculative physical reads.
    pub fn announce_reads(&self, reqs: impl IntoIterator<Item = IoRequest>) {
        let mut session = self.work.scheduler.session(self.work.io_scope.as_ref());
        let mut any = false;
        for req in reqs {
            let _ = session.submit_placed(req.target, IoIntent::Announce, req.placement());
            if req.scope_retain()
                && let Some((staged, _)) = session.submits.last_mut()
            {
                *staged = staged.with_scope_retain(true);
            }
            any = true;
        }
        if any {
            self.work
                .scheduler
                .flush(&mut session, Some(self.work.io_scope.as_ref()));
        }
    }

    /// Signals early cancellation across all workers of this `Scan` and immediately purges
    /// retained `IoScope` buffers, buffered `OrderBuffer` batches, `CanonicalSlots`, and
    /// `dict_filter_cache` entries (`P0-3`).
    pub fn cancel(&self) {
        self.work.cancelled.store(true, Ordering::Release);
        self.work.telemetry.mark_cancelled_early();
        self.work.io_scope.clear();
        if let Some(ob) = self.work.output.order_buffer() {
            ob.cancel();
        }
        self.work.canonical_slots.clear();
        self.work.dict_filter_cache.clear();
        self.work.frontier.cancel();
        self.work.steal_pool.notify_all();
    }

    /// Returns `true` if [`Self::cancel`] has been called.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.work.cancelled.load(Ordering::Acquire)
    }

    /// Returns `true` while the scan still has unclaimed work units (or expanding scouts /
    /// stealable lookahead slots) for additional host worker threads to claim.
    #[must_use]
    pub fn has_unclaimed_work(&self) -> bool {
        !self.is_cancelled()
            && (self.work.frontier.has_unclaimed_work() || self.work.steal_pool.total_len() > 0)
    }

    /// Returns the number of unclaimed work units currently queued on the scan frontier plus
    /// stealable lookahead slots across active workers.
    #[must_use]
    pub fn unclaimed_work(&self) -> usize {
        if self.is_cancelled() {
            0
        } else {
            self.work
                .frontier
                .unclaimed_work()
                .saturating_add(self.work.steal_pool.total_len())
        }
    }

    /// Returns `true` when the scan is cancelled or has no queued frontier items, active scouts,
    /// unclaimed `ConcatRun` chunks, or stealable worker slots.
    #[must_use]
    pub fn is_exhausted(&self) -> bool {
        self.is_cancelled()
            || (self.work.frontier.is_exhausted() && self.work.steal_pool.total_len() == 0)
    }

    /// Reads counters on demand without adding a clock or a metrics sink to the worker.
    #[must_use]
    pub fn admission(&self) -> ScanAdmission {
        let (active_file_count, peak_file_count) = self.work.frontier.lazy_scout_counts();
        let budget = self.work.scheduler.budget();
        ScanAdmission {
            active_file_count,
            peak_file_count,
            ordered_bytes: self
                .work
                .output
                .order_buffer()
                .map_or(0, |buffer| buffer.buffered_bytes()),
            scheduler: self.work.scheduler.admission(),
            segment_bytes: budget.map(|b| b.in_use_bytes()),
            cached_bytes: budget.map(|b| b.cached_bytes()),
        }
    }

    /// Returns a live [`HostScanTelemetry`] snapshot aggregated across all workers.
    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        let mut telemetry = self.work.telemetry.snapshot();
        if let Some(pruned) = &self.work.request.pruned {
            telemetry.zones_pruned_static += pruned.static_zones();
            telemetry.zones_pruned_dynamic += pruned.dynamic_zones();
        }
        telemetry
    }

    /// Membership index counters for this execution, if requested.
    #[must_use]
    pub fn index_probes(&self) -> Option<crate::format::IndexProbeCounts> {
        self.work
            .request
            .index_probes
            .as_ref()
            .map(|counter| counter.snapshot())
    }

    /// Returns the shared IoScheduler.
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.work.scheduler
    }

    /// Returns the `OrderMode`.
    #[must_use]
    pub fn order_mode(&self) -> OrderMode {
        self.shape.order_mode
    }

    /// Returns the `Blueprint`.
    #[must_use]
    pub fn blueprint(&self) -> &Arc<Blueprint> {
        &self.work.request.blueprint
    }

    /// Returns the root `Plan`.
    #[must_use]
    pub fn plan(&self) -> &Arc<Plan> {
        &self.shape.root
    }
}
