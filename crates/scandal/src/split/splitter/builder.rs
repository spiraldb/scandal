//! Bind physical positions and file-relative visibility before discovery.

use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};
use vortex_session::VortexSession;

use crate::compile::EvidenceEvaluator;
use crate::io::{IoLimits, IoScheduler};
use crate::operator::scan::ScanRequest;
use crate::plan::Plan;
use crate::scan::ScanOrder;
use crate::sync::WaitQueue;

use super::{ExpansionDepth, Splitter, SplitterPhase, SplitterStats};

/// Configures a split before the first metadata request can be issued.
#[derive(Debug)]
pub struct SplitterBuilder {
    plan: Arc<Plan>,
    target_splits: usize,
    scheduler: Arc<IoScheduler>,
    request: Option<ScanRequest>,
    session: VortexSession,
    expansion_depth: ExpansionDepth,
    respect_seek_granularity: bool,
}

impl SplitterBuilder {
    /// Creates a new `Splitter` targeting `target_splits` balanced partitions.
    #[must_use]
    pub fn new(plan: Arc<Plan>, target_splits: usize) -> Self {
        Self {
            target_splits: target_splits.max(1),
            scheduler: Arc::new(IoScheduler::new(IoLimits::default(), None)),
            request: None,
            session: EvidenceEvaluator::default_session().clone(),
            expansion_depth: ExpansionDepth::ToConcretePlans,
            respect_seek_granularity: true,
            plan,
        }
    }

    /// Binds an external [`IoScheduler`] for sans-IO `Lazy` / `Zoned` / `Deleted` metadata reads.
    #[must_use]
    pub fn with_scheduler(mut self, scheduler: Arc<IoScheduler>) -> Self {
        self.scheduler = scheduler;
        self
    }

    /// Bind the request used for physical expansion and pruning. One snapshot
    /// governs the entire split, including children opened after an I/O wait.
    #[must_use]
    pub fn with_request(mut self, request: ScanRequest) -> Self {
        self.request = Some(request);
        self
    }

    /// Use the same host session for expansion and split evidence.
    #[must_use]
    pub fn with_session(mut self, session: VortexSession) -> Self {
        self.session = session;
        self
    }

    /// Configures how deeply `Plan::Lazy` hierarchies are expanded.
    #[must_use]
    pub const fn with_expansion_depth(mut self, depth: ExpansionDepth) -> Self {
        self.expansion_depth = depth;
        self
    }

    /// Configures whether `SeekGranularity::RowGroup` leaves remain indivisible at RowGroup boundaries.
    #[must_use]
    pub const fn with_respect_seek_granularity(mut self, respect: bool) -> Self {
        self.respect_seek_granularity = respect;
        self
    }

    /// Validate the request against the root and bind its physical extent.
    /// Dynamic predicates are captured on the first [Splitter::step].
    pub fn start(self) -> VortexResult<Splitter> {
        let mut request = self.request.unwrap_or_else(|| {
            ScanRequest::new(None, crate::plan::Emit::project_all(self.plan.dtype()))
        });
        request.requirements.row_address = true;
        let binding = request.validate_root(&self.plan, ScanOrder::Unordered)?;
        let Some(total) = binding.domain.exact_rows() else {
            vortex_bail!("splitting requires exact physical row counts");
        };
        // Move file-relative deletes exactly once, before any child can
        // reinterpret their positions in a narrower coordinate system.
        let root_plan = match request.deletes.take() {
            Some(deletes) => Arc::new(Plan::Deleted {
                data: self.plan,
                deletes,
            }),
            None => self.plan,
        };
        let mut request = request.for_execution(&self.session);
        request.bound_merge_strategies = binding.merge_strategies;
        Ok(Splitter {
            target_splits: self.target_splits,
            scheduler: self.scheduler,
            expansion_depth: self.expansion_depth,
            respect_seek_granularity: self.respect_seek_granularity,
            wake_queue: Arc::new(WaitQueue::new()),
            stats: SplitterStats::default(),
            phase: SplitterPhase::Pending {
                root_plan,
                total,
                request: Box::new(request),
            },
        })
    }
}
