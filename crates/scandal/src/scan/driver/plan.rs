//! Request binding and initial traversal. A physical root has no cursor. Every
//! execution seeds new subtrees and runs, even for a repeated request.

use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};

use crate::format::{DirectorySnapshot, ExpansionRequest};
use crate::io::IoScheduler;
use crate::operator::scan::ScanRequest;
use crate::plan::{Emit, Plan, RowDomain};
use crate::scan::compute::expr_contains_row_idx;
use crate::scan::frontier::{
    Frontier, PartitionRun, PendingSubtree, SourcePosition, SubtreeContext,
};

use super::{Scan, ScanBuilder, ScanOrder, SubtreeRanking};

/// A request over one immutable physical snapshot. Clones share expressions
/// (including live dynamic inputs) and metadata. Execution state is allocated
/// at start. Compile a fresh request for independent dynamic inputs.
#[derive(Clone, Debug)]
pub struct PreparedScan {
    traversal: ScanTraversal,
    request: Arc<ScanRequest>,
}

/// Traversal constraints shared by reusable and already-opened roots.
/// Execution-bound leaves enter through [`Scan::open_with_scheduler`].
#[derive(Clone, Debug)]
pub(super) struct ScanTraversal {
    pub(super) root: Arc<Plan>,
    pub(super) order_mode: ScanOrder,
    pub(super) requested_limit: Option<u64>,
    pub(super) subtree_ranking: Option<SubtreeRanking>,
}

impl Emit {
    /// Whether the output needs physical row positions in the scan root.
    #[must_use]
    pub fn depends_on_row_idx(&self) -> bool {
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
    /// Establish the positional contract on the original physical domain.
    pub(crate) fn validate_root(&mut self, root: &Plan, order: ScanOrder) -> VortexResult<()> {
        if let Some((_, aggs)) = self.program.group_by()
            && aggs.iter().any(|req| req.partial_dtype().is_none())
        {
            vortex_bail!("grouped aggregates require a mergeable Vortex state type");
        }
        root.validate_file_deletes(self.deletes.as_ref())?;
        self.require_output_positions();
        self.requirements.row_address |=
            matches!(order, ScanOrder::RowOrdered | ScanOrder::Reverse);
        if self.requirements.requires_positions() && !root.has_exact_physical_rows() {
            vortex_bail!(
                "positional scans require exact physical row counts; open file metadata first"
            );
        }
        Ok(())
    }
}

impl Plan {
    /// Check that independently scheduled executions can safely share this root.
    pub fn require_restartable(&self) -> VortexResult<()> {
        if !self.is_restartable() {
            vortex_bail!("preparation requires reusable metadata, found an execution-bound node");
        }
        Ok(())
    }

    /// Prepare a restartable physical root without binding it to a scheduler.
    /// Use [`DirectorySnapshot::prepare`] to bind file-relative deletes or
    /// [`Scan::builder`] for an execution-bound root.
    pub fn prepare(
        self: &Arc<Self>,
        request: ScanRequest,
        order: ScanOrder,
    ) -> VortexResult<PreparedScan> {
        if request.deletes.is_some() {
            vortex_bail!("file-relative deletes require a single file snapshot");
        }
        self.require_restartable()?;
        PreparedScan::bind(Arc::clone(self), request, order)
    }
}

impl DirectorySnapshot {
    /// Bind a request to validated directory metadata. Only this adapter
    /// knows whether the physical root represents exactly one file.
    pub fn prepare(&self, request: ScanRequest, order: ScanOrder) -> VortexResult<PreparedScan> {
        if request.deletes.is_some() && self.file_count() != 1 {
            vortex_bail!("file-relative deletes require a single file snapshot");
        }
        PreparedScan::bind(Arc::clone(self.root()), request, order)
    }
}

impl PreparedScan {
    fn bind(root: Arc<Plan>, mut request: ScanRequest, order: ScanOrder) -> VortexResult<Self> {
        if request
            .deletes
            .as_ref()
            .is_some_and(|source| !source.is_reusable_metadata())
        {
            vortex_bail!("preparation requires reusable delete metadata");
        }
        request.validate_root(&root, order)?;
        Ok(Self {
            traversal: ScanTraversal::new(root, order),
            request: Arc::new(request),
        })
    }

    /// Physical input extent before filters and output limits.
    #[must_use]
    pub fn row_domain(&self) -> RowDomain {
        self.traversal.root.row_domain()
    }

    /// Configure one execution without capturing dynamic inputs or opening files.
    pub fn builder(&self, scheduler: Arc<IoScheduler>) -> ScanBuilder {
        ScanBuilder::new(self.traversal.clone(), Arc::clone(&self.request), scheduler)
    }

    /// Start one execution against the host's scheduler.
    #[must_use]
    pub fn start(&self, scheduler: Arc<IoScheduler>) -> Scan {
        self.builder(scheduler).start()
    }
}

impl ScanTraversal {
    pub(super) fn new(root: Arc<Plan>, order_mode: ScanOrder) -> Self {
        Self {
            root,
            order_mode,
            requested_limit: None,
            subtree_ranking: None,
        }
    }

    pub(super) fn frontier(
        &self,
        request: &ExpansionRequest,
        index: Option<Arc<dyn crate::plan::RootIndex>>,
        output: &super::OutputControl,
        max_expansion_permits_per_scan: usize,
    ) -> Arc<Frontier> {
        let program = request.program();
        let reduction = program.is_reduction();
        let reverse_rows = self.order_mode == ScanOrder::Reverse && !reduction;
        let mut subtree_context = SubtreeContext::root(&self.root, reverse_rows, index);
        if program.needs_source_positions() {
            subtree_context.position = SourcePosition::root();
        }
        let plan = self.root.execution_data();
        let frontier = Arc::new(Frontier::for_output(
            output,
            request.requires_ordered_reduction(),
            max_expansion_permits_per_scan,
        ));
        if plan.is_proven_empty() {
            return frontier;
        }
        if let Plan::Concat(sequence) = plan.as_ref()
            && sequence.partition_count() != 0
        {
            let priority = self.subtree_ranking.as_ref();
            let run = PartitionRun::from_subtree(sequence, subtree_context).bind_subtree(priority);
            frontier.publish_run(Arc::new(run), false);
        } else {
            frontier.publish(
                PendingSubtree::whole(plan.clone(), Default::default(), subtree_context),
                None,
            );
        }
        frontier
    }
}
