//! Driver 1 (`Scan`): `open`, `splitter`, `worker`, `scheduler`, `dynamic_filter`, `telemetry`.

use std::cmp::Ordering as CmpOrdering;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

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
use crate::format::ScanRequest;
use crate::host::HostScanTelemetry;
use crate::io::{IoAdmission, IoIntent, IoRequest, IoScheduler};
use crate::kernel::LateMatCostGate;
use crate::morsel::ConjunctEwmaTable;
use crate::plan::{
    AggRequest, BoundExpression, Chunking, EvidenceView, NumericalAggregateOpts, Plan,
    PlanSequence, RowSpan, ScanQuery, ValueBound, ValueBoundOptions,
};
use crate::split::Splitter;
use crate::sync::{OrderBuffer, RowLimit, Waiter};

use super::worker::Worker;

mod builder;
mod options;
mod plan;
mod work;
pub use builder::ScanBuilder;
pub use options::{EvidencePolicy, ScanOptions};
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
    pub(crate) fn order_concat_children(&self, children: &[Arc<Plan>]) -> Option<Arc<[usize]>> {
        if children.len() <= 1 {
            return None;
        }
        let req = self.bound_request();
        let exact = self.agg_request();
        let mut any_stat = false;
        let mut scored = Vec::with_capacity(children.len());
        for (index, child) in children.iter().enumerate() {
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
            scored.push((stat, index));
        }
        if !any_stat {
            return None;
        }
        let desc = self.descending;
        scored.sort_by(|a, b| Self::compare_scalars(a.0.as_ref(), b.0.as_ref(), desc));
        Some(scored.into_iter().map(|(_, index)| index).collect())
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

impl OrderMode {
    fn requires_order_buffer(self) -> bool {
        matches!(self, Self::RowOrdered | Self::Reverse)
    }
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
    fn may_open_files(&self) -> bool {
        self.inner.may_open_files()
    }

    fn region_count(&self) -> usize {
        self.inner.region_count()
    }

    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let rows = self.row_count();
        let child_count = self.region_count();
        if idx >= child_count {
            return rows..rows;
        }
        // Contiguous children partition 0..rows, so reflect both boundaries.
        let range = self.inner.child_row_range(child_count - 1 - idx);
        RowSpan::new(range).reversed(rows).rows()
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let rev_idx = self
            .region_count()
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
///
/// The query is fixed before expansion, which can prune rows or entire files.
/// To change the filter or output, bind a new blueprint to the original layout
/// with [`crate::format::Layout::plan`].
pub struct Scan {
    shape: ScanShape,
    work: Work,
}

impl fmt::Debug for Scan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scan")
            .field("order_mode", &self.shape.order_mode)
            .field("requested_limit", &self.shape.requested_limit)
            .field("expected_workers", &self.work.options.expected_workers)
            .field("row_idx_offset", &self.work.options.row_idx_offset)
            .field("chunking", &self.work.options.chunking)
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
        Self::builder(plan, request, order_mode).start()
    }

    /// Opens a `Scan` of `plan` for `request` using an existing `IoScheduler`.
    ///
    /// The scan runs `request`'s blueprint, and every lazy node it expands, however late, is
    /// expanded for `request`: the plan's root node gets it whole, every node below it without
    /// its deletes, each with the query narrowed to the node. The zones the request's nodes
    /// prune, while the host planned them or while the scan expands them, count in
    /// [`Self::telemetry`]. Invalid positional or delete bindings are reported on
    /// the first worker poll. Use [`crate::format::Layout::plan`] for eager validation.
    #[must_use]
    pub fn open_with_scheduler(
        plan: Arc<Plan>,
        request: impl Into<Arc<ScanRequest>>,
        scheduler: Arc<IoScheduler>,
        order_mode: OrderMode,
    ) -> Self {
        Self::builder_with_scheduler(plan, request, scheduler, order_mode).start()
    }

    /// Returns the active [`ScanOptions`] configured on this [`Scan`].
    #[must_use]
    pub fn options(&self) -> ScanOptions {
        self.work.options.clone()
    }

    /// Returns the optional [`ScanKvCache`] attached to this [`Scan`].
    #[must_use]
    pub const fn kv_cache(&self) -> Option<&Arc<ScanKvCache>> {
        self.work.options.kv_cache.as_ref()
    }

    /// Returns the configured [`LateMatCostGate`].
    #[must_use]
    pub const fn late_mat_gate(&self) -> LateMatCostGate {
        self.work.options.late_mat_gate
    }

    /// Returns the configured [`Chunking`] contract.
    #[must_use]
    pub const fn chunking(&self) -> Chunking {
        self.work.options.chunking
    }

    /// Returns the expected concurrent worker count for this scan.
    #[must_use]
    pub const fn expected_workers(&self) -> usize {
        self.work.options.expected_workers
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
        let mut session = self.work.io_scope.session();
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
            self.work.io_scope.flush(&mut session);
            // The final worker can retire while the host publishes hints.
            if self.is_cancelled() || self.work.frontier.is_drained(&self.work.active_workers) {
                self.work.io_scope.clear();
            }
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
