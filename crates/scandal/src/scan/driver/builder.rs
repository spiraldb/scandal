//! Execution binding. Only a finalized set of options can seed the frontier.

use crate::scan::EvidenceEvent;
use crate::scan::agg::PartialWindow;
use crate::scan::scheduling::observe::EvidenceObserver;
use std::num::NonZeroUsize;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

use crate::cache::ScanKvCache;
use crate::format::{ExpansionRequest, IndexProbeCounters, ZonePruningCounters};
use crate::io::{IoLimits, IoScheduler, ObjectBinding};
use crate::kernel::{LateMatCostGate, LateMaterializationMode};
use crate::morsel::ConjunctEwmaTable;
use crate::operator::scan::ScanRequest;
use crate::plan::Plan;
use crate::sync::OrderBuffer;

use super::shared_scan::{ExecutionConfig, ResultDelivery};
use super::{
    OutputControl, Scan, ScanOptions, ScanOrder, ScanTraversal, SharedScan, SubtreeRanking,
    UnorderedLimit,
};

/// Choose host resources and execution options before starting a scan.
/// Each call to [`crate::operator::scan::PreparedScan::builder`] creates an independent builder.
/// A started scan can attach workers but its configuration is fixed.
///
/// ```compile_fail,E0599
/// use scandal::operator::scan::ScanBuilder;
///
/// fn reconfigure(builder: ScanBuilder) {
///     let scan = builder.start();
///     let _ = scan.with_row_limit(10);
/// }
/// ```
#[derive(Debug)]
#[must_use = "call start to create a scan"]
pub struct ScanBuilder {
    #[cfg(test)]
    unranked: bool,
    traversal: ScanTraversal,
    request: Arc<ScanRequest>,
    index_probes: Option<Arc<IndexProbeCounters>>,
    scheduler: Arc<IoScheduler>,
    execution_config: ExecutionConfig,
}

/// One execution with a session, traversal and merge laws. The planner
/// captures predicates on demand. Output validation precedes publication.
#[must_use = "start the bound execution"]
struct ExecutionInputs {
    traversal: ScanTraversal,
    request: Arc<ExpansionRequest>,
    scheduler: Arc<IoScheduler>,
    execution_config: ExecutionConfig,
}

impl Scan {
    /// Configure a direct scan with a default scheduler.
    pub fn builder(
        plan: Arc<Plan>,
        request: ScanRequest,
        order_mode: ScanOrder,
    ) -> VortexResult<ScanBuilder> {
        Self::builder_with_scheduler(
            plan,
            request,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
            order_mode,
        )
    }

    /// Validate a direct input before opening any file or publishing work.
    pub fn builder_with_scheduler(
        plan: Arc<Plan>,
        mut request: ScanRequest,
        scheduler: Arc<IoScheduler>,
        order_mode: ScanOrder,
    ) -> VortexResult<ScanBuilder> {
        let binding = request.validate_root(&plan, order_mode)?;
        Ok(ScanBuilder::new(
            ScanTraversal::new(plan, binding, order_mode),
            Arc::new(request),
            scheduler,
        ))
    }
}

impl ScanBuilder {
    pub(super) fn new(
        traversal: ScanTraversal,
        request: Arc<ScanRequest>,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let workers = request.hints.expected_workers;
        Self {
            #[cfg(test)]
            unranked: false,
            traversal,
            request,
            scheduler,
            index_probes: None,
            execution_config: ExecutionConfig {
                options: ScanOptions::new().with_expected_workers(workers),
                ..ExecutionConfig::default()
            },
        }
    }

    /// Offer an index over the root's physical row coordinates. Unplaced
    /// partitions remain scannable without using the index.
    pub fn with_root_index(mut self, index: Arc<dyn crate::plan::RootIndex>) -> Self {
        self.execution_config.root_index = Some(index);
        self
    }

    /// Share membership telemetry with this execution's host.
    pub fn with_index_probes(mut self, probes: Arc<IndexProbeCounters>) -> Self {
        self.index_probes = Some(probes);
        self
    }

    #[cfg(test)]
    pub(crate) const fn without_ranking(mut self) -> Self {
        self.unranked = true;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_subtree_ranking(mut self, ranking: SubtreeRanking) -> Self {
        self.traversal.subtree_ranking = Some(ranking);
        self
    }

    /// Limit emitted rows. Reductions retain their full input.
    ///
    /// If the limit cuts a projection or UNNEST chunk, the final batch
    /// may be a lazy slice. Execute it in the consumer's context if a
    /// particular physical encoding is required.
    pub const fn with_row_limit(mut self, limit: u64) -> Self {
        self.traversal.requested_limit = Some(limit);
        self
    }

    /// Override the session used by workers and Arrow host streams.
    pub fn with_session(mut self, session: VortexSession) -> Self {
        self.execution_config.session = Some(session);
        self
    }

    /// Bind physical objects on demand to the host serving this execution.
    /// The binding applies to both fresh opens and plans built from cached metadata.
    pub fn with_object_binding(mut self, binding: Arc<dyn ObjectBinding>) -> Self {
        self.execution_config.object_binding = Some(binding);
        self
    }

    /// Install host timing for sampled multi-predicate evaluation.
    pub fn with_predicate_timing(mut self) -> Self {
        self.execution_config.sample = Some(crate::host::HostSampler);
        self
    }

    /// Share learned predicate costs across scans of the same program.
    pub fn with_ewma(mut self, ewma: Arc<ConjunctEwmaTable>) -> Self {
        self.execution_config.ewma = Some(ewma);
        self
    }

    /// Observe evidence pricing and execution for this scan. The callback
    /// runs inline on workers, potentially concurrently. Keep it nonblocking.
    /// The host observes physical dispatch separately through the scheduler.
    pub fn with_evidence_observer(
        mut self,
        sink: impl Fn(EvidenceEvent) + Send + Sync + 'static,
    ) -> Self {
        self.execution_config.evidence_observer = Some(EvidenceObserver::new(sink));
        self
    }

    /// Replace the entire options bundle, including any earlier individual overrides.
    pub fn with_options(mut self, options: ScanOptions) -> Self {
        self.execution_config.options = options;
        self
    }

    /// Tune the options inherited from the host without replacing unrelated
    /// settings such as caches or the expected number of workers.
    pub fn map_options(mut self, update: impl FnOnce(ScanOptions) -> ScanOptions) -> Self {
        self.execution_config.options = update(self.execution_config.options);
        self
    }

    /// Add a global base offset to row-index projections.
    pub const fn with_row_idx_offset(mut self, offset: u64) -> Self {
        self.execution_config.options.row_idx_offset = offset;
        self
    }

    /// Share cached predicates, results and aggregate partials.
    pub fn with_kv_cache(mut self, kv_cache: Arc<ScanKvCache>) -> Self {
        self.execution_config.options.kv_cache = Some(kv_cache);
        self
    }

    /// Configure the late-materialization cost model.
    pub const fn with_late_mat_gate(mut self, gate: LateMatCostGate) -> Self {
        self.execution_config.options.late_mat_gate = gate;
        self
    }

    /// Override the late-materialization mode without changing cost parameters.
    pub const fn with_late_materialization_mode(mut self, mode: LateMaterializationMode) -> Self {
        self.execution_config.options.late_mat_gate =
            self.execution_config.options.late_mat_gate.with_mode(mode);
        self
    }

    /// Configure output batch sizes for unnest scans (`>= 1`).
    pub const fn with_unnest_max_rows(mut self, max_rows: usize) -> Self {
        self.execution_config.options.unnest_max_rows = if max_rows == 0 { 1 } else { max_rows };
        self
    }

    /// Configure the target maximum row count per emitted output batch (`>= 1`).
    pub const fn with_target_output_batch_rows(mut self, max_rows: usize) -> Self {
        self.execution_config.options.target_output_batch_rows =
            Some(if max_rows == 0 { 1 } else { max_rows });
        self
    }

    /// Hint how many workers will share the execution budget.
    pub fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.execution_config.options.expected_workers = expected_workers;
        self
    }

    /// Deliver scalar reductions as a pull stream of one-row partial state
    /// batches instead of retaining the final state on each worker. All
    /// measures must support arbitrary merge order. The host merges each
    /// column independently, starting with its empty state even when there
    /// are no batches. Never sum finalized distinct counts.
    ///
    /// Each accumulator sees at most `max_input_rows` decoded values per
    /// pull. Fixed-width states may also cover whole subtrees from metadata.
    /// This bounds cardinality growth for sets of fixed-width keys. It is
    /// not a byte quota for arbitrary functions, source batches or the
    /// consumer's final merge.
    pub fn start_partials(self, max_input_rows: NonZeroUsize) -> VortexResult<Scan> {
        self.bind().start_partials(max_input_rows)
    }

    /// Start ordinary delivery. Rows and grouped partials arrive as batches.
    /// Merge repeated keys across all workers before finalizing each group.
    /// For scalar output, collect each worker's accumulators once after Done,
    /// merge the states, then finalize once (even for empty input).
    #[must_use]
    pub fn start(self) -> Scan {
        let inputs = self.bind();
        let program = inputs.request.program();
        let delivery = if program.is_scalar_aggregate() {
            ResultDelivery::WorkerAccumulators
        } else if program.is_grouped_aggregate() {
            ResultDelivery::GroupedPartials
        } else {
            ResultDelivery::Rows
        };
        inputs.seed(delivery)
    }

    /// Resolve traversal and reduction contracts on the original root.
    fn bind(self) -> ExecutionInputs {
        let Self {
            #[cfg(test)]
            unranked,
            mut traversal,
            request,
            scheduler,
            mut execution_config,
            index_probes,
        } = self;
        #[cfg(not(test))]
        let unranked = false;
        execution_config.options.expected_workers =
            execution_config.options.expected_workers.max(1);
        execution_config
            .options
            .target_pending_expansions_per_worker = execution_config
            .options
            .target_pending_expansions_per_worker
            .max(1);
        execution_config.options.max_expansion_permits_per_scan = execution_config
            .options
            .max_expansion_permits_per_scan
            .max(1);

        let session = execution_config
            .session
            .take()
            .unwrap_or_else(|| crate::scan::worker::WORKER_SESSION.clone());
        let mut request = Arc::unwrap_or_clone(request);
        request.hints.expected_workers = execution_config.options.expected_workers;
        let mut bindings = request.for_execution(&session);
        bindings.index_probes = index_probes;
        bindings.evidence_policy = execution_config.options.evidence_policy;
        bindings.pruned = Some(Arc::new(ZonePruningCounters::default()));

        // Only legal preferences may reach either the format or the
        // frontier. Changing the order of partials can change overflow or
        // which value a First accumulator sees.
        bindings.bound_merge_strategies = traversal.binding.merge_strategies.clone();
        let reduction = bindings.program().is_aggregate();
        if unranked
            || traversal.order_mode != ScanOrder::Unordered
            || (reduction && !bindings.can_reorder_all())
        {
            traversal.subtree_ranking = None;
            bindings.clear_zone_order();
        } else if traversal.subtree_ranking.is_some() {
            // An explicitly bound expression takes precedence over a column hint.
            bindings.clear_zone_order();
        } else if let Some(hint) = bindings.hints().zone_order {
            traversal.subtree_ranking = SubtreeRanking::bind(traversal.root.dtype(), hint);
            if traversal.subtree_ranking.is_none() {
                bindings.clear_zone_order();
            }
        }

        ExecutionInputs {
            traversal,
            request: Arc::new(bindings),
            scheduler,
            execution_config,
        }
    }
}

impl ExecutionInputs {
    /// Publish mergeable partial states in windows of at most the supplied size.
    fn start_partials(self, max_input_rows: NonZeroUsize) -> VortexResult<Scan> {
        vortex_ensure!(
            self.traversal.order_mode == ScanOrder::Unordered,
            "Streamed partials require unordered delivery"
        );
        let partials = PartialWindow::bind(&self.request, max_input_rows)?;
        Ok(self.seed(ResultDelivery::ScalarPartials(partials)))
    }

    fn seed(self, delivery: ResultDelivery) -> Scan {
        let Self {
            traversal,
            request,
            scheduler,
            mut execution_config,
        } = self;
        let reduction = !matches!(delivery, ResultDelivery::Rows);
        let max_expansion_permits_per_scan =
            execution_config.options.max_expansion_permits_per_scan;
        let output = OutputControl::new(&traversal, reduction, &scheduler);
        let frontier = traversal.frontier(
            &request,
            execution_config.root_index.take(),
            &output,
            max_expansion_permits_per_scan,
        );
        let shared_scan = SharedScan::configured(
            frontier,
            request,
            scheduler,
            output,
            delivery,
            execution_config,
        );
        if !reduction
            && traversal.requested_limit == Some(0)
            && traversal.binding.domain.estimated_rows() > 0
        {
            shared_scan.telemetry.mark_cancelled_early();
        }
        Scan {
            traversal,
            shared_scan: Arc::new(shared_scan),
        }
    }
}

impl OutputControl {
    fn new(traversal: &ScanTraversal, is_aggregate: bool, scheduler: &IoScheduler) -> Self {
        let order_mode = traversal.order_mode;
        let requested_limit = traversal.requested_limit;
        if is_aggregate {
            return Self::Unordered { limit: None };
        }
        if order_mode.requires_order_buffer() {
            let Some(total_rows) = traversal.binding.domain.exact_rows() else {
                unreachable!("ordered delivery requires a validated extent")
            };
            let buffer = OrderBuffer::new(total_rows, requested_limit);
            // Reordering is optional. Respect small host grants, while the
            // earliest required span remains eligible even at zero headroom.
            if let Some(budget) = scheduler.budget() {
                buffer.set_reorder_ceiling_bytes(
                    buffer.reorder_ceiling_bytes().min(budget.capacity_bytes()),
                );
            }
            Self::RowOrdered {
                buffer: Arc::new(buffer),
                reverse_row_count: (order_mode == ScanOrder::ReverseRowOrdered)
                    .then_some(total_rows),
            }
        } else {
            Self::Unordered {
                limit: requested_limit.map(|rows| Arc::new(UnorderedLimit::new(rows))),
            }
        }
    }
}
