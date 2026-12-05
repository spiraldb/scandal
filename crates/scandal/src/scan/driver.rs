//! Driver 1 (`Scan`): `open`, `splitter`, `worker`, `scheduler`, `dynamic_filter`, `runtime_filter`, `telemetry`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use vortex_array::ArrayRef;
use vortex_session::VortexSession;

use crate::compile::Blueprint;
use crate::host::DynamicFilter as RuntimeDynamicFilter;
use crate::host::HostScanTelemetry;
use crate::host::telemetry::SharedScanTelemetry;
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::DynamicFilter;
use crate::morsel::{CanonicalSlots, ConjunctEwmaTable};
use crate::plan::{BoundExpression, Emit, Plan};
use crate::split::Splitter;
use crate::sync::{OrderBuffer, RowLimit, Waiter};

use super::frontier::{Frontier, Scout};
use super::worker::Worker;

/// Output ordering contract for `Scan`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum OrderMode {
    Unordered,
    WorkerOrdered,
    RowOrdered,
}

/// 4-arm progress result from `Worker::step(now_ns)`.
#[derive(Debug)]
pub enum Progress {
    Batch(ArrayRef),
    Yield,
    Blocked(Waiter),
    Done,
}

/// Driver 1: parallel work-stealing `Scan` over a `Plan` + `Blueprint`.
#[derive(Debug)]
pub struct Scan {
    plan: Arc<Plan>,
    blueprint: Arc<Blueprint>,
    frontier: Arc<Frontier>,
    scheduler: Arc<IoScheduler>,
    session: VortexSession,
    canonical_slots: Arc<CanonicalSlots>,
    ewma: Arc<ConjunctEwmaTable>,
    dynamic_filter: Arc<DynamicFilter>,
    runtime_filter: Arc<RuntimeDynamicFilter>,
    telemetry: Arc<SharedScanTelemetry>,
    cancelled: Arc<AtomicBool>,
    order_buffer: Option<Arc<OrderBuffer<ArrayRef>>>,
    row_limit: Option<Arc<RowLimit>>,
    unordered_remaining: Option<Arc<AtomicU64>>,
    order_mode: OrderMode,
}

impl Scan {
    /// Opens a `Scan` over `plan` and `blueprint` with a default `IoScheduler`.
    #[must_use]
    pub fn open(plan: Arc<Plan>, blueprint: Arc<Blueprint>, order_mode: OrderMode) -> Self {
        Self::open_with_scheduler(
            plan,
            blueprint,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
            order_mode,
        )
    }

    /// Opens a `Scan` over `plan` and `blueprint` using an existing `IoScheduler`.
    #[must_use]
    pub fn open_with_scheduler(
        plan: Arc<Plan>,
        blueprint: Arc<Blueprint>,
        scheduler: Arc<IoScheduler>,
        order_mode: OrderMode,
    ) -> Self {
        let frontier = Arc::new(Frontier::new());
        let rows = plan.row_count();
        if rows > 0 {
            frontier.push_scout(Scout {
                row_range: 0..rows,
                plan: Arc::clone(&plan),
            });
        }
        let order_buffer = if order_mode == OrderMode::RowOrdered && !blueprint.is_aggregate() {
            Some(Arc::new(OrderBuffer::new(rows, None)))
        } else {
            None
        };
        Self {
            plan,
            blueprint,
            frontier,
            scheduler,
            session: super::worker::WORKER_SESSION.clone(),
            canonical_slots: Arc::new(CanonicalSlots::new()),
            ewma: Arc::new(ConjunctEwmaTable::new()),
            dynamic_filter: Arc::new(DynamicFilter::new()),
            runtime_filter: Arc::new(RuntimeDynamicFilter::new()),
            telemetry: Arc::new(SharedScanTelemetry::new()),
            cancelled: Arc::new(AtomicBool::new(false)),
            order_buffer,
            row_limit: None,
            unordered_remaining: None,
            order_mode,
        }
    }

    /// Configures a contiguous `RowLimit` for this `Scan`.
    #[must_use]
    pub fn with_row_limit(mut self, limit: u64) -> Self {
        if self.order_mode == OrderMode::RowOrdered {
            let ob = Arc::new(OrderBuffer::new(self.plan.row_count(), Some(limit)));
            self.row_limit = Some(Arc::new(RowLimit::bounded(limit)));
            self.order_buffer = Some(ob);
            self.unordered_remaining = None;
        } else {
            self.row_limit = Some(Arc::new(RowLimit::bounded(limit)));
            self.unordered_remaining = Some(Arc::new(AtomicU64::new(limit)));
        }
        if limit == 0 && self.plan.row_count() > 0 {
            self.telemetry.mark_cancelled_early();
        }
        self
    }

    /// Attaches an external [`crate::host::DynamicFilter`] handle (e.g. shared with a HashJoin build operator).
    #[must_use]
    pub fn with_runtime_filter(mut self, filter: Arc<RuntimeDynamicFilter>) -> Self {
        self.runtime_filter = filter;
        self
    }

    /// Configures or replaces the bound filter predicate on this `Scan` while preserving `Emit`.
    #[must_use]
    pub fn with_filter(mut self, filter: BoundExpression) -> Self {
        self.blueprint = Arc::new(self.blueprint.with_filter(Some(filter)));
        self
    }

    /// Configures the mutually exclusive output mode (`Emit::Project` vs `Emit::Aggregate`) on this `Scan`.
    #[must_use]
    pub fn with_emit(mut self, emit: Emit) -> Self {
        let is_agg = matches!(emit, Emit::Aggregate(_));
        self.blueprint = Arc::new(self.blueprint.with_emit(emit));
        if is_agg {
            self.order_buffer = None;
        }
        self
    }

    /// Overrides the [`VortexSession`] used by scan workers and Arrow host streams.
    #[must_use]
    pub fn with_session(mut self, session: VortexSession) -> Self {
        self.session = session;
        self
    }

    /// Returns the [`VortexSession`] configured on this `Scan`.
    #[must_use]
    pub fn session(&self) -> &VortexSession {
        &self.session
    }

    /// Creates a `Splitter` to partition `plan` into `n` distributed splits.
    #[must_use]
    pub fn splitter(plan: Arc<Plan>, n: usize) -> Splitter {
        Splitter::new(plan, n)
    }

    /// Spawns a new `Worker` sharing this scan's `Frontier`, `IoScheduler`, `DynamicFilter`, and `CanonicalSlots`.
    #[must_use]
    pub fn worker(&self) -> Worker {
        Worker::new_with_host(
            Arc::clone(&self.frontier),
            Arc::clone(&self.blueprint),
            &self.scheduler,
            self.session.clone(),
            Arc::clone(&self.canonical_slots),
            Arc::clone(&self.ewma),
            self.order_buffer.clone(),
            self.row_limit.clone(),
            self.unordered_remaining.clone(),
            Arc::clone(&self.runtime_filter),
            Arc::clone(&self.telemetry),
            Arc::clone(&self.cancelled),
        )
    }

    /// Signals early cancellation across all workers of this `Scan`.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.telemetry.mark_cancelled_early();
    }

    /// Returns `true` if [`Self::cancel`] has been called.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Returns a live [`HostScanTelemetry`] snapshot aggregated across all workers.
    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        self.telemetry.snapshot()
    }

    /// Credits `count` runtime-dynamic-filter pruned zones discovered during lazy plan initialization.
    pub fn record_dynamic_zones_pruned(&self, count: u64) {
        self.telemetry.add_zones_pruned_dynamic(count);
    }

    /// Returns the shared `IoScheduler`.
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.scheduler
    }

    /// Returns the low-level row-set `Evidence` `DynamicFilter`.
    #[must_use]
    pub fn dynamic_filter(&self) -> &Arc<DynamicFilter> {
        &self.dynamic_filter
    }

    /// Returns the column-value runtime [`crate::host::DynamicFilter`] for HashJoin pushdown.
    #[must_use]
    pub fn runtime_filter(&self) -> &Arc<RuntimeDynamicFilter> {
        &self.runtime_filter
    }

    /// Returns the `OrderMode`.
    #[must_use]
    pub fn order_mode(&self) -> OrderMode {
        self.order_mode
    }

    /// Returns the `Blueprint`.
    #[must_use]
    pub fn blueprint(&self) -> &Arc<Blueprint> {
        &self.blueprint
    }

    /// Returns the root `Plan`.
    #[must_use]
    pub fn plan(&self) -> &Arc<Plan> {
        &self.plan
    }
}
