//! Open a scan, attach workers and manage shared execution resources.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use vortex_array::dtype::DType;
use vortex_session::VortexSession;

use crate::cache::ScanKvCache;
use crate::host::HostScanTelemetry;
use crate::io::{IoRequest, IoResourceSnapshot, IoScheduler};
use crate::kernel::LateMatCostGate;
use crate::morsel::ConjunctEwmaTable;
use crate::operator::scan::ScanRequest;
use crate::plan::Emit;
use crate::plan::Plan;
use crate::split::SplitterBuilder;
use crate::sync::OrderBuffer;
use vortex_error::VortexResult;

use super::worker::ScanWorker;

mod builder;
mod options;
mod participation;
pub use participation::ScanLease;
pub(super) use participation::WorkerRegistration;
mod plan;
mod segments;
pub(in crate::scan) use segments::OrderedBatch;
use segments::OutputSegmentBuffer;
mod shared_scan;
pub use builder::ScanBuilder;
pub use options::{EvidencePolicy, ScanOptions};
pub use plan::PreparedScan;
use plan::ScanTraversal;
pub(super) use shared_scan::{DeferredInputProgressGuard, ResultDelivery, SharedScan};

mod priority;
pub(super) use priority::SubtreeRank;
pub use priority::SubtreeRanking;

/// Output ordering contract for `Scan`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ScanOrder {
    /// Batches may complete out of physical order, even with one worker.
    Unordered,
    /// Deliver rows in increasing physical position.
    RowOrdered,
    /// Reverse row-ordered scan (`N-1` down to `0`): traverses row partitions back-to-front and reverses rows within each emitted batch while
    /// preserving `OrderBuffer` + `RowLimit` early-stop semantics (`ORDER BY col DESC LIMIT k` on
    /// ascending-sorted zones).
    ReverseRowOrdered,
}

/// Scheduling preference independent of the output order and row coordinates.
/// Set on [ScanBuilder::with_traversal_policy] for one execution.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum TraversalPolicy {
    /// Use available subtree and zone rankings when the query permits reordering.
    #[default]
    Adaptive,
    /// Ignore rankings. Concurrent work may still finish out of input order.
    Unranked,
}

impl ScanOrder {
    fn requires_order_buffer(self) -> bool {
        matches!(self, Self::RowOrdered | Self::ReverseRowOrdered)
    }
}

/// Workers reserve rows only at delivery. Planning hints never spend this budget.
#[derive(Debug)]
pub(super) struct UnorderedLimit {
    initial: u64,
    remaining: AtomicU64,
}

impl UnorderedLimit {
    fn new(rows: u64) -> Self {
        Self {
            initial: rows,
            remaining: AtomicU64::new(rows),
        }
    }

    #[inline]
    pub(super) fn remaining(&self) -> u64 {
        self.remaining.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn claim(&self, rows: u64) -> u64 {
        let mut available = self.remaining();
        while available != 0 {
            let take = available.min(rows);
            match self.remaining.compare_exchange_weak(
                available,
                available - take,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return take,
                Err(actual) => available = actual,
            }
        }
        0
    }
}

/// Output ordering and row-limit state shared by the scan and its workers.
#[derive(Clone, Debug)]
pub(super) enum OutputControl {
    Unordered {
        limit: Option<Arc<UnorderedLimit>>,
    },
    RowOrdered {
        buffer: Arc<OrderBuffer<OrderedBatch>>,
        segments: Option<Arc<OutputSegmentBuffer>>,
        reverse_row_count: Option<u64>,
    },
}

impl OutputControl {
    #[inline]
    pub(super) fn unordered_limit(&self) -> Option<&UnorderedLimit> {
        match self {
            Self::Unordered { limit } => limit.as_deref(),
            Self::RowOrdered { .. } => None,
        }
    }

    pub(super) fn segments(&self) -> Option<&Arc<OutputSegmentBuffer>> {
        match self {
            Self::RowOrdered { segments, .. } => segments.as_ref(),
            Self::Unordered { .. } => None,
        }
    }

    #[inline]
    pub(crate) fn order_buffer(&self) -> Option<&Arc<OrderBuffer<OrderedBatch>>> {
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
            Self::Unordered { limit } => limit.as_ref().is_some_and(|limit| limit.remaining() == 0),
        }
    }

    #[inline]
    pub(crate) fn has_row_limit(&self) -> bool {
        self.initial_limit().is_some()
    }

    pub(super) fn initial_limit(&self) -> Option<u64> {
        match self {
            Self::RowOrdered { buffer, .. } => buffer.row_limit().initial_limit(),
            Self::Unordered { limit } => limit.as_ref().map(|limit| limit.initial),
        }
    }

    #[inline]
    pub(crate) fn is_past_limit_cutoff(&self, delivery_row_start: u64) -> bool {
        match self {
            Self::RowOrdered { buffer, .. } => {
                delivery_row_start >= buffer.row_limit().delivery_cutoff_row_hint()
            }
            // A positive unordered limit cannot exclude any physical row.
            // MAX is the exclusive end of the representable delivery domain.
            Self::Unordered { limit } => limit
                .as_ref()
                .is_some_and(|limit| limit.initial == 0 || delivery_row_start == u64::MAX),
        }
    }

    #[inline]
    pub(crate) fn is_pioneer(&self, delivery_row_start: u64) -> bool {
        match self {
            Self::RowOrdered { buffer, .. } => delivery_row_start <= buffer.next_delivery_row(),
            Self::Unordered { limit } => limit.is_some() && delivery_row_start == 0,
        }
    }

    /// A deferred directory may be rejected before it has any positions.
    pub(crate) fn retire_if_placed(&self, delivery_row_range: Option<Range<u64>>) {
        if let Some(range) = delivery_row_range {
            self.mark_pruned(range);
        }
    }

    #[inline]
    pub(crate) fn mark_pruned(&self, delivery_row_range: Range<u64>) {
        if let Self::RowOrdered { buffer, .. } = self {
            buffer.guard(delivery_row_range).emit_empty();
        }
    }
}

/// Point-in-time resource diagnostics. Scan-local counts and shared scheduler
/// counters have different scopes. Their byte totals can overlap and must not be summed.
#[derive(Clone, Copy, Debug)]
pub struct ScanResourceSnapshot {
    /// Expansion permits held through cache lookup, expansion and descendant work.
    /// Unlimited scans acquire no permits and report zero.
    pub active_expansion_permits: usize,
    /// Peak simultaneous expansion permits, zero when the cap is disabled.
    pub peak_expansion_permits: usize,
    /// Estimated weight of the order buffer and pending output segments.
    /// Excludes ready worker and frontier batches. A concurrent transfer can
    /// appear in both samples.
    pub buffered_output_bytes: usize,
    /// Pending and submitted reads and retained buffers across this scheduler.
    pub scheduler: IoResourceSnapshot,
    /// Active transfers in the shared host segment budget.
    pub active_segment_bytes: Option<usize>,
    /// Published backing and retained allocations in the shared host budget.
    /// Sampled independently of active transfers, including aliases after eviction.
    pub resident_segment_bytes: Option<usize>,
}

/// A single execution, including its host bindings and outstanding work.
///
/// The request is fixed before expansion, which can prune rows or entire files.
/// To change the filter or output, bind a new request to the original physical root
/// with [`crate::format::DirectorySnapshot::prepare`].
pub struct Scan {
    traversal: ScanTraversal,
    shared_scan: Arc<SharedScan>,
}

impl fmt::Debug for Scan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scan")
            .field("order_mode", &self.traversal.order_mode)
            .field("requested_limit", &self.traversal.requested_limit)
            .field(
                "expected_workers",
                &self.shared_scan.options.expected_workers,
            )
            .field("row_idx_offset", &self.shared_scan.options.row_idx_offset)
            .field("unnest_max_rows", &self.shared_scan.options.unnest_max_rows)
            .field(
                "target_output_batch_rows",
                &self.shared_scan.options.target_output_batch_rows,
            )
            .finish_non_exhaustive()
    }
}

impl Scan {
    /// Whether each worker must return its scalar accumulators after completion.
    /// Grouped and windowed scalar partials are delivered as batches instead.
    #[must_use]
    pub fn retains_accumulators(&self) -> bool {
        matches!(
            self.shared_scan.delivery,
            ResultDelivery::WorkerAccumulators
        )
    }

    /// Schema of batches delivered by workers. Scalar aggregates that
    /// retain their accumulators on workers do not produce an array stream.
    #[must_use]
    pub fn output_dtype(&self) -> Option<DType> {
        self.partial_output_dtype()
            .cloned()
            .or_else(|| self.shared_scan.request.program().expected_output_dtype())
    }

    /// Schema of scalar partial batches when started with
    /// [`ScanBuilder::start_partials`]. Columns a0, a1, ... are the
    /// Vortex state types of the corresponding aggregate requests.
    #[must_use]
    pub fn partial_output_dtype(&self) -> Option<&DType> {
        match &self.shared_scan.delivery {
            ResultDelivery::ScalarPartials(window) => Some(&window.dtype),
            _ => None,
        }
    }

    /// Default maximum row count per emitted unnest batch (`65_536`).
    pub const DEFAULT_UNNEST_MAX_ROWS: usize = 65_536;

    /// Validate a direct root and start it on a default scheduler.
    pub fn open(
        plan: Arc<Plan>,
        request: ScanRequest,
        order_mode: ScanOrder,
    ) -> VortexResult<Self> {
        Ok(Self::builder(plan, request, order_mode)?.start())
    }

    /// Validate a direct root and start it on the supplied scheduler.
    pub fn open_with_scheduler(
        plan: Arc<Plan>,
        request: ScanRequest,
        scheduler: Arc<IoScheduler>,
        order_mode: ScanOrder,
    ) -> VortexResult<Self> {
        Ok(Self::builder_with_scheduler(plan, request, scheduler, order_mode)?.start())
    }

    /// Returns the active [`ScanOptions`] configured on this [`Scan`].
    #[must_use]
    pub fn options(&self) -> ScanOptions {
        self.shared_scan.options.clone()
    }

    /// Returns the optional [`ScanKvCache`] attached to this [`Scan`].
    #[must_use]
    pub fn kv_cache(&self) -> Option<&Arc<ScanKvCache>> {
        self.shared_scan.options.kv_cache.as_ref()
    }

    /// Returns the configured [`LateMatCostGate`].
    #[must_use]
    pub fn late_mat_gate(&self) -> LateMatCostGate {
        self.shared_scan.options.late_mat_gate
    }

    /// Returns the configured maximum row count per emitted unnest batch.
    #[must_use]
    pub fn unnest_max_rows(&self) -> usize {
        self.shared_scan.options.unnest_max_rows.max(1)
    }

    /// Returns the configured target maximum row count per emitted output batch, if any.
    #[must_use]
    pub fn target_output_batch_rows(&self) -> Option<usize> {
        self.shared_scan
            .options
            .target_output_batch_rows
            .map(|rows| rows.max(1))
    }

    /// Returns the expected concurrent worker count for this scan.
    #[must_use]
    pub fn expected_workers(&self) -> usize {
        self.shared_scan.options.expected_workers
    }

    /// Initial concurrency estimate for hosts that must admit workers
    /// before the first poll. Use resident partition counts when available.
    /// An unopened root with an exact extent can estimate batches without
    /// expanding any children. This estimate is never a correctness bound.
    #[must_use]
    pub fn initial_work_units_hint(&self) -> usize {
        let root = &self.traversal.root;
        let units = root.work_units();
        if units == 1
            && root.has_lazy_nodes()
            && let Some(rows) = self.traversal.binding.domain.exact_rows()
        {
            return usize::try_from(rows)
                .unwrap_or(usize::MAX)
                .div_ceil(self.unnest_max_rows());
        }
        units
    }

    /// Returns the scan's requested row limit, if any.
    #[must_use]
    pub const fn requested_limit(&self) -> Option<u64> {
        self.traversal.requested_limit
    }

    /// Returns `true` when any pushed conjunct carries a dynamic filter subscription.
    #[must_use]
    pub fn has_dynamic_filters(&self) -> bool {
        self.shared_scan
            .request
            .program()
            .dyn_updates()
            .iter()
            .any(Option::is_some)
    }

    /// Each emitted batch is one complete physical segment. A host applying
    /// a segment-local operation must preserve these batch boundaries.
    #[must_use]
    pub fn has_output_segments(&self) -> bool {
        self.shared_scan.output.segments().is_some()
    }

    /// Returns `true` when the scan ranks subtrees before visiting them.
    #[must_use]
    pub const fn has_subtree_ranking(&self) -> bool {
        self.traversal.subtree_ranking.is_some()
    }

    /// Returns `true` when an external consumer (such as a TopK operator) feeds
    /// back from emitted scan batches to tighten pruning on remaining work.
    ///
    /// Unlike [`Self::has_result_feedback`], one-shot dynamic filters (such as a
    /// HashJoin build-side bloom or min/max filter) do not consume emitted probe
    /// batches as feedback, so output batch coalescing can remain active.
    #[must_use]
    pub fn has_external_feedback(&self) -> bool {
        self.traversal
            .subtree_ranking
            .as_ref()
            .is_some_and(|p| p.external_feedback)
    }

    /// Return early batches promptly when a consumer can use them to
    /// eliminate later work. A static visitation preference has no such need.
    #[must_use]
    pub fn has_result_feedback(&self) -> bool {
        self.has_dynamic_filters() || self.has_external_feedback()
    }

    /// Returns the scan's shared [`ConjunctEwmaTable`].
    #[must_use]
    pub fn ewma(&self) -> &Arc<ConjunctEwmaTable> {
        &self.shared_scan.bindings.ewma
    }

    /// Returns the [`VortexSession`] configured on this `Scan`.
    #[must_use]
    pub fn session(&self) -> &VortexSession {
        self.shared_scan.request.session()
    }

    /// Creates a `Splitter` to partition `plan` into `n` distributed splits.
    #[must_use]
    pub fn splitter(plan: Arc<Plan>, n: usize) -> SplitterBuilder {
        SplitterBuilder::new(plan, n)
    }

    /// Creates a worker sharing the scan frontier, I/O scheduler and dynamic predicates.
    #[must_use]
    pub fn worker(&self) -> ScanWorker {
        self.try_worker(usize::MAX)
            .unwrap_or_else(|| unreachable!("worker registry cannot contain usize::MAX deques"))
    }

    /// Join only if fewer than `cap` workers are still attached. A departing
    /// worker returns capacity after its pending work is available to peers.
    #[must_use]
    pub fn try_worker(&self, cap: usize) -> Option<ScanWorker> {
        Some(ScanWorker::bind(
            self.shared_scan.register(cap)?,
            self.traversal.subtree_ranking.clone(),
            &self.traversal.root,
            self.traversal.binding.domain,
        ))
    }

    /// Announces prospective [`IoRequest`] targets on this scan's shared [`crate::io::IoScope`] via
    /// `IoIntent::Hint(ReadHint::Announce)` (no dispatch priority), enabling column-major coalescing across
    /// chunks on the first worker's `Fetch` without initiating speculative physical reads.
    pub fn announce_reads(&self, reqs: impl IntoIterator<Item = IoRequest>) {
        let mut session = self.shared_scan.io_scope.session();
        let mut any = false;
        for req in reqs {
            session.announce(req);
            any = true;
        }
        if any {
            self.shared_scan.io_scope.flush(&mut session);
            // The final worker can retire while the host publishes hints.
            if self.is_cancelled() || self.shared_scan.inputs_drained() {
                self.shared_scan.io_scope.clear();
            }
        }
    }

    /// Signals early cancellation across all workers of this `Scan` and immediately purges
    /// retained `IoScope` buffers, buffered `OrderBuffer` batches, `CanonicalSlots`, and
    /// `dict_filter_cache` entries (`P0-3`).
    pub fn cancel(&self) {
        self.shared_scan.cancel();
    }

    /// Returns `true` if [`Self::cancel`] has been called.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.shared_scan.cancelled()
    }

    /// Returns `true` while the scan still has unclaimed work units (or active discoveries /
    /// stealable lookahead slots) for additional host worker threads to claim.
    #[must_use]
    pub fn has_unclaimed_work(&self) -> bool {
        !self.is_cancelled()
            && (self.shared_scan.steal_pool.total_len() > 0
                || self.shared_scan.frontier.has_unclaimed_work()
                || self.shared_scan.queued_delivery() > 0)
    }

    /// Returns the number of unclaimed work units currently queued on the scan frontier plus
    /// stealable lookahead slots across active workers.
    #[must_use]
    pub fn unclaimed_work(&self) -> usize {
        if self.is_cancelled() {
            0
        } else {
            self.shared_scan
                .frontier
                .unclaimed_work()
                .saturating_add(self.shared_scan.steal_pool.total_len())
                .saturating_add(self.shared_scan.queued_delivery())
        }
    }

    /// Returns `true` when the scan is cancelled or has no queued frontier items, active discoveries,
    /// unclaimed `PartitionRun` chunks, or stealable worker slots.
    /// This queue snapshot excludes private worker state and host computations.
    /// Drive participating workers to completion before collecting results.
    #[must_use]
    pub fn shared_work_exhausted(&self) -> bool {
        self.is_cancelled()
            || (self.shared_scan.steal_pool.total_len() == 0
                && self.shared_scan.frontier.is_exhausted()
                && self.shared_scan.queued_delivery() == 0)
    }

    /// Reads counters on demand without adding a clock or a metrics sink to the worker.
    #[must_use]
    pub fn resource_snapshot(&self) -> ScanResourceSnapshot {
        let (active_expansion_permits, peak_expansion_permits) =
            self.shared_scan.frontier.expansion_permit_counts();
        let budget = self.shared_scan.scheduler.budget();
        ScanResourceSnapshot {
            active_expansion_permits,
            peak_expansion_permits,
            buffered_output_bytes: self
                .shared_scan
                .output
                .order_buffer()
                .map_or(0, |buffer| buffer.buffered_bytes())
                .saturating_add(
                    self.shared_scan
                        .output
                        .segments()
                        .map_or(0, |s| s.buffered_bytes()),
                ),
            scheduler: self.shared_scan.scheduler.resource_snapshot(),
            active_segment_bytes: budget.map(|b| b.active_bytes()),
            resident_segment_bytes: budget.map(|b| b.resident_bytes()),
        }
    }

    /// Returns a live [`HostScanTelemetry`] snapshot aggregated across all workers.
    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        let mut telemetry = self.shared_scan.telemetry.snapshot();
        if let Some(pruned) = &self.shared_scan.request.pruned {
            telemetry.static_zones_pruned += pruned.static_zones();
            telemetry.dynamic_zones_pruned += pruned.dynamic_zones();
        }
        telemetry
    }

    /// Membership index counters for this execution, if requested.
    #[must_use]
    pub fn index_probes(&self) -> Option<crate::format::IndexProbeSnapshot> {
        self.shared_scan
            .request
            .index_probes
            .as_ref()
            .map(|counter| counter.snapshot())
    }

    /// Returns the shared IoScheduler.
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.shared_scan.scheduler
    }

    /// Returns the `ScanOrder`.
    #[must_use]
    pub fn order_mode(&self) -> ScanOrder {
        self.traversal.order_mode
    }

    /// Output specification used for this execution.
    #[must_use]
    pub fn emit(&self) -> &Emit {
        self.shared_scan.request.program().emit()
    }

    /// Returns the root `Plan`.
    #[must_use]
    pub fn plan(&self) -> &Arc<Plan> {
        &self.traversal.root
    }
}

impl SharedScan {
    fn queued_delivery(&self) -> usize {
        let Some(buffer) = self.output.order_buffer() else {
            return 0;
        };
        let queued = buffer.queued_spans();
        queued.saturating_add(usize::from(
            self.output.segments().is_some_and(|s| s.has_pending()),
        ))
    }
}
