//! Driver 1 (`Scan`): `open`, `splitter`, `worker`, `scheduler`, `dynamic_filter`.

use std::sync::Arc;

use vortex_array::ArrayRef;

use crate::compile::Blueprint;
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::DynamicFilter;
use crate::morsel::{CanonicalSlots, ConjunctEwmaTable};
use crate::plan::Plan;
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
    canonical_slots: Arc<CanonicalSlots>,
    ewma: Arc<ConjunctEwmaTable>,
    dynamic_filter: Arc<DynamicFilter>,
    order_buffer: Option<Arc<OrderBuffer<ArrayRef>>>,
    row_limit: Option<Arc<RowLimit>>,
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
        let order_buffer = if order_mode == OrderMode::RowOrdered {
            Some(Arc::new(OrderBuffer::new(rows, None)))
        } else {
            None
        };
        Self {
            plan,
            blueprint,
            frontier,
            scheduler,
            canonical_slots: Arc::new(CanonicalSlots::new()),
            ewma: Arc::new(ConjunctEwmaTable::new()),
            dynamic_filter: Arc::new(DynamicFilter::new()),
            order_buffer,
            row_limit: None,
            order_mode,
        }
    }

    /// Configures a contiguous `RowLimit` for this `Scan`.
    #[must_use]
    pub fn with_row_limit(mut self, limit: u64) -> Self {
        self.row_limit = Some(Arc::new(RowLimit::bounded(limit)));
        if self.order_mode == OrderMode::RowOrdered {
            self.order_buffer = Some(Arc::new(OrderBuffer::new(
                self.plan.row_count(),
                Some(limit),
            )));
        }
        self
    }

    /// Creates a `Splitter` to partition `plan` into `n` distributed splits.
    #[must_use]
    pub fn splitter(plan: Arc<Plan>, n: usize) -> Splitter {
        Splitter::new(plan, n)
    }

    /// Spawns a new `Worker` sharing this scan's `Frontier`, `IoScheduler`, and `CanonicalSlots`.
    #[must_use]
    pub fn worker(&self) -> Worker {
        Worker::new(
            Arc::clone(&self.frontier),
            Arc::clone(&self.blueprint),
            &self.scheduler,
            Arc::clone(&self.canonical_slots),
            Arc::clone(&self.ewma),
            self.order_buffer.clone(),
            self.row_limit.clone(),
        )
    }

    /// Returns the shared `IoScheduler`.
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.scheduler
    }

    /// Returns the shared `DynamicFilter`.
    #[must_use]
    pub fn dynamic_filter(&self) -> &Arc<DynamicFilter> {
        &self.dynamic_filter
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
