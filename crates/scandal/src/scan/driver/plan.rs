//! Query binding and initial traversal. A physical root has no cursor. Every
//! execution seeds new scouts and runs, even for a repeated query.

use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};

use crate::format::{IndexProbeCounters, KeepOpened, Layout, ScanRequest, ScanSpec};
use crate::io::IoScheduler;
use crate::plan::{Emit, Plan, PlanSequence, RowDomain, SeekGranularity};
use crate::scan::compute::expr_contains_row_idx;
use crate::scan::frontier::{ConcatRun, Frontier, Scout};

use super::{OrderMode, PriorityOrder, ReversedPlanSequence, Scan};

/// A query over one immutable physical snapshot. Clones share expressions
/// (including live dynamic inputs) and metadata. Execution state is allocated
/// only by [`Self::start`]. Construct a new plan for independent dynamic inputs.
///
/// The request's counters are execution bindings. Enabling probes here requests
/// fresh counters for each start, readable through [`Scan::index_probes`].
#[derive(Clone, Debug)]
pub struct ScanPlan {
    shape: ScanShape,
    spec: ScanSpec,
    probe_indexes: bool,
}

/// Traversal constraints shared by reusable and already-opened roots. Only
/// layouts can construct a restartable plan. Existing hosts can also supply
/// a tree of execution-bound leaves through [`Scan::open_with_scheduler`].
#[derive(Clone, Debug)]
pub(super) struct ScanShape {
    pub(super) root: Arc<Plan>,
    pub(super) order_mode: OrderMode,
    pub(super) requested_limit: Option<u64>,
    pub(super) priority_order: Option<PriorityOrder>,
}

impl Emit {
    pub(in crate::scan) fn depends_on_row_idx(&self) -> bool {
        match self {
            Emit::Project(proj) => expr_contains_row_idx(proj),
            Emit::Unnest(spec) => {
                expr_contains_row_idx(&spec.projection)
                    || spec.post_filter.as_ref().is_some_and(expr_contains_row_idx)
            }
            Emit::Aggregate(_) | Emit::GroupBy { .. } => false,
        }
    }
}

impl ScanRequest {
    /// Establish the same positional contract for reusable and direct roots.
    pub(super) fn bind_root(&mut self, root: &Plan, order: OrderMode) -> Result<(), &'static str> {
        if self.deletes.is_some() && !matches!(root, Plan::Lazy(_)) {
            return Err("file-relative deletes require an unexpanded file root");
        }
        if self.needs.row_address
            || matches!(order, OrderMode::RowOrdered | OrderMode::Reverse)
            || self.blueprint.emit.depends_on_row_idx()
        {
            if !root.has_exact_row_count() {
                return Err(
                    "positional scans require exact physical row counts; open file metadata first",
                );
            }
            self.spec.needs.row_address = true;
        }
        Ok(())
    }
}

impl Layout {
    /// Bind a query without opening files or reserving host resources.
    /// Positional order requires exact input boundaries. File-relative deletes
    /// belong on a single file or its enclosing table node.
    pub fn plan(
        &self,
        request: impl Into<Arc<ScanRequest>>,
        order_mode: OrderMode,
    ) -> VortexResult<ScanPlan> {
        let mut request = Arc::unwrap_or_clone(request.into());
        if request.deletes.is_some() && self.file_count() != 1 {
            vortex_bail!("file-relative deletes require a single file layout");
        }
        if let Err(message) = request.bind_root(self.root(), order_mode) {
            vortex_bail!("{message}");
        }
        let probe_indexes = request.index_probes.is_some();
        Ok(ScanPlan {
            shape: ScanShape::new(Arc::clone(self.root()), order_mode),
            spec: request.spec,
            probe_indexes,
        })
    }
}

impl ScanPlan {
    /// Physical input extent before filters and output limits.
    #[must_use]
    pub fn row_domain(&self) -> RowDomain {
        self.shape.root.row_domain()
    }

    /// Limit emitted rows. Reductions retain their full input.
    #[must_use]
    pub const fn with_row_limit(mut self, limit: u64) -> Self {
        self.shape.requested_limit = Some(limit);
        self
    }

    /// Prefer promising children when the query permits arbitrary order.
    #[must_use]
    pub fn with_priority_order(mut self, order: PriorityOrder) -> Self {
        if self.shape.order_mode == OrderMode::Unordered {
            self.shape.priority_order = Some(order);
        }
        self
    }

    /// Start one execution against the host's scheduler.
    #[must_use]
    pub fn start(&self, scheduler: Arc<IoScheduler>) -> Scan {
        self.bind(scheduler, None)
    }

    /// Cache opened file metadata in this host for the lifetime of this execution.
    #[must_use]
    pub fn start_with_keep_opened(
        &self,
        scheduler: Arc<IoScheduler>,
        keep: Arc<dyn KeepOpened>,
    ) -> Scan {
        self.bind(scheduler, Some(keep))
    }

    fn bind(&self, scheduler: Arc<IoScheduler>, keep: Option<Arc<dyn KeepOpened>>) -> Scan {
        let mut request = self.spec.clone().bind();
        request.keep_opened = keep;
        request.index_probes = self
            .probe_indexes
            .then(|| Arc::new(IndexProbeCounters::default()));
        Scan::bind(self.shape.clone(), Arc::new(request), scheduler)
    }
}

impl ScanShape {
    pub(super) fn new(root: Arc<Plan>, order_mode: OrderMode) -> Self {
        Self {
            root,
            order_mode,
            requested_limit: None,
            priority_order: None,
        }
    }

    pub(super) fn frontier(&self, reduction: bool) -> Arc<Frontier> {
        let plan = &self.root;
        let reverse_rows = self.order_mode == OrderMode::Reverse && !reduction;
        let frontier = Arc::new(Frontier::new());
        let publish = |run: Arc<ConcatRun>| {
            if (reduction || !self.order_mode.requires_order_buffer()) && run.needs_admission() {
                frontier.push_discovery(run);
            } else {
                frontier.push_concat_run(run);
            }
        };
        if let Some(order) = &self.priority_order
            && let Plan::Concat { children, .. } = plan.as_ref()
            && let Some(ordered) = order.order_concat_children(0, children)
        {
            publish(Arc::new(ConcatRun::from_ordered_children(
                ordered,
                SeekGranularity::Row,
            )));
            return frontier;
        }
        let rows = plan.row_count();
        if !plan.is_proven_empty() {
            if let Plan::Sequence(seq) = plan.as_ref()
                && seq.len() > 1
            {
                let eff_seq: Arc<dyn PlanSequence> = if reverse_rows {
                    Arc::new(ReversedPlanSequence::new(Arc::clone(seq)))
                } else {
                    Arc::clone(seq)
                };
                publish(Arc::new(ConcatRun::from_sequence(
                    0,
                    eff_seq,
                    SeekGranularity::Row,
                )));
            } else if let Plan::Concat { children, .. } = plan.as_ref()
                && children.len() > 1
            {
                let eff_children = if reverse_rows {
                    children.iter().rev().cloned().collect()
                } else {
                    children.clone()
                };
                publish(Arc::new(ConcatRun::new(
                    0,
                    eff_children,
                    SeekGranularity::Row,
                )));
            } else {
                frontier.push_scout(Scout {
                    row_range: 0..rows,
                    plan: Arc::clone(plan),
                });
            }
        }
        frontier
    }
}
