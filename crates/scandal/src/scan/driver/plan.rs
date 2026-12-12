//! Query binding and initial traversal. A physical root has no cursor. Every
//! execution seeds new scouts and runs, even for a repeated query.

use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};

use crate::format::{Layout, ScanRequest, ScanSpec};
use crate::io::IoScheduler;
use crate::plan::{Emit, Plan, RowDomain};
use crate::scan::compute::expr_contains_row_idx;
use crate::scan::frontier::{
    Frontier, PartitionRun, RegionContext, SatisfactionVec, Scout, SourcePosition,
};

use super::{OrderMode, PriorityOrder, Scan, ScanBuilder};

/// A query over one immutable physical snapshot. Clones share expressions
/// (including live dynamic inputs) and metadata. Execution state is allocated
/// at start. Construct a new plan for independent dynamic inputs.
#[derive(Clone, Debug)]
pub struct ScanPlan {
    shape: ScanShape,
    spec: Arc<ScanSpec>,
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

impl ScanSpec {
    /// Establish the positional contract on the original physical domain.
    pub(crate) fn validate_root(&mut self, root: &Plan, order: OrderMode) -> VortexResult<()> {
        if let Some((_, aggs)) = self.blueprint.group_by()
            && aggs.iter().any(|req| req.partial_dtype().is_none())
        {
            vortex_bail!("grouped aggregates require a mergeable Vortex state type");
        }
        if self.deletes.is_some() && !matches!(root, Plan::Lazy(_)) {
            vortex_bail!("file-relative deletes require an unexpanded file root");
        }
        if self.needs.row_address
            || matches!(order, OrderMode::RowOrdered | OrderMode::Reverse)
            || self.blueprint.emit.depends_on_row_idx()
        {
            if !root.has_exact_row_count() {
                vortex_bail!(
                    "positional scans require exact physical row counts; open file metadata first"
                );
            }
            self.needs.row_address = true;
        }
        Ok(())
    }
}

impl Layout {
    /// Bind a query without opening files or reserving host resources.
    /// Positional order requires exact input boundaries. File-relative deletes
    /// belong on a single file or its enclosing table node.
    pub fn plan(&self, mut spec: ScanSpec, order_mode: OrderMode) -> VortexResult<ScanPlan> {
        if spec.deletes.is_some() && self.file_count() != 1 {
            vortex_bail!("file-relative deletes require a single file layout");
        }
        spec.validate_root(self.root(), order_mode)?;
        Ok(ScanPlan {
            shape: ScanShape::new(Arc::clone(self.root()), order_mode),
            spec: Arc::new(spec),
        })
    }
}

impl ScanPlan {
    /// Physical input extent before filters and output limits.
    #[must_use]
    pub fn row_domain(&self) -> RowDomain {
        self.shape.root.row_domain()
    }

    /// Configure one execution without capturing dynamic inputs or opening files.
    pub fn builder(&self, scheduler: Arc<IoScheduler>) -> ScanBuilder {
        ScanBuilder::new(self.shape.clone(), Arc::clone(&self.spec), scheduler)
    }

    /// Start one execution against the host's scheduler.
    #[must_use]
    pub fn start(&self, scheduler: Arc<IoScheduler>) -> Scan {
        self.builder(scheduler).start()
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

    pub(super) fn frontier(
        &self,
        request: &ScanRequest,
        index: Option<Arc<dyn crate::plan::RegionIndex>>,
    ) -> Arc<Frontier> {
        let bp = request.blueprint();
        let reduction = bp.is_reduction();
        let mut context = RegionContext::default();
        if let Some(index) = index {
            context.offer_index(index, &self.root);
        }
        if bp.needs_source_positions() {
            context.position = SourcePosition::root();
        }
        let plan = &self.root;
        let reverse_rows = self.order_mode == OrderMode::Reverse && !reduction;
        let frontier = Arc::new(Frontier::new());
        if plan.is_proven_empty() {
            return frontier;
        }
        if let Some(run) =
            PartitionRun::for_plan(0, plan, reverse_rows, self.priority_order.as_ref())
        {
            let run = run.with_retained_evidence(context);
            if !request.needs_sequential_fold()
                && (reduction || !self.order_mode.requires_order_buffer())
                && run.needs_admission()
            {
                frontier.push_discovery(Arc::new(run));
            } else {
                frontier.push_partition_run(Arc::new(run));
            }
        } else {
            frontier.push_scout_with_context(
                Scout {
                    row_range: 0..plan.row_count(),
                    plan: Arc::clone(plan),
                },
                SatisfactionVec::new(),
                context,
            );
        }
        frontier
    }
}
