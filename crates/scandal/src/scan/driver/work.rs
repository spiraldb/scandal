//! Execution resources and host bindings. The frontier owns unclaimed scouts,
//! leases and runs. A worker owns claimed slots, their proofs and pending node
//! futures until completion, handoff or drop. The scheduler accounts for I/O
//! grants and retained bytes through the execution's scope.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use vortex_session::VortexSession;

use crate::cache::ScanKvCache;
use crate::compile::Blueprint;
use crate::format::ScanRequest;
use crate::host::telemetry::SharedScanTelemetry;
use crate::io::{IoScheduler, IoScope};
use crate::kernel::LateMatCostGate;
use crate::morsel::{CanonicalSlots, ConjunctEwmaTable};
use crate::plan::{Chunking, DynamicExprUpdates, Plan, ScanQuery};
use crate::scan::frontier::Frontier;
use crate::scan::steal::StealPool;
use crate::scan::worker::SharedDictFilterCache;

use super::{OutputControl, Scan};

pub(in crate::scan) struct Work {
    pub(in crate::scan) frontier: Arc<Frontier>,
    pub(in crate::scan) steal_pool: Arc<StealPool>,
    pub(in crate::scan) scheduler: Arc<IoScheduler>,
    pub(in crate::scan) io_scope: Arc<IoScope>,
    pub(in crate::scan) session: VortexSession,
    pub(in crate::scan) canonical_slots: Arc<CanonicalSlots>,
    pub(in crate::scan) dict_filter_cache: SharedDictFilterCache,
    pub(in crate::scan) conjunct_dyn_updates: Arc<[Option<DynamicExprUpdates>]>,
    pub(in crate::scan) ewma: Arc<ConjunctEwmaTable>,
    pub(in crate::scan) telemetry: Arc<SharedScanTelemetry>,
    pub(in crate::scan) cancelled: Arc<AtomicBool>,
    pub(in crate::scan) active_workers: Arc<AtomicUsize>,
    pub(in crate::scan) expected_workers: usize,
    pub(in crate::scan) output: OutputControl,
    pub(in crate::scan) row_idx_offset: u64,
    pub(in crate::scan) chunking: Chunking,
    pub(in crate::scan) late_mat_gate: LateMatCostGate,
    pub(in crate::scan) kv_cache: Option<Arc<ScanKvCache>>,
    pub(in crate::scan) max_concurrent_lazy_scouts: usize,
    pub(in crate::scan) request: Arc<ScanRequest>,
}

impl Work {
    pub(in crate::scan) fn new(
        frontier: Arc<Frontier>,
        request: Arc<ScanRequest>,
        scheduler: Arc<IoScheduler>,
        output: OutputControl,
    ) -> Self {
        let io_scope = Arc::new(scheduler.scope());
        let conjunct_dyn_updates: Arc<[Option<DynamicExprUpdates>]> = request
            .blueprint
            .conjuncts
            .iter()
            .map(|c| DynamicExprUpdates::new(&c.eval))
            .collect();
        Self {
            frontier,
            steal_pool: StealPool::new(),
            scheduler,
            io_scope,
            session: crate::scan::worker::WORKER_SESSION.clone(),
            canonical_slots: Arc::new(CanonicalSlots::new()),
            dict_filter_cache: Arc::new(crate::scan::compute::ShardedDictFilterCache::new()),
            conjunct_dyn_updates,
            ewma: Arc::new(ConjunctEwmaTable::new()),
            telemetry: Arc::new(SharedScanTelemetry::new()),
            cancelled: Arc::new(AtomicBool::new(false)),
            active_workers: Arc::new(AtomicUsize::new(0)),
            expected_workers: 1,
            output,
            row_idx_offset: 0,
            chunking: Scan::DEFAULT_CHUNKING,
            late_mat_gate: LateMatCostGate::new(),
            kv_cache: None,
            max_concurrent_lazy_scouts: 1,
            request,
        }
    }

    /// Replace evaluation and lazy lowering atomically before attaching workers.
    pub(super) fn rebind(&mut self, root: &Plan, blueprint: Blueprint) {
        let blueprint = Arc::new(blueprint);
        self.conjunct_dyn_updates = blueprint
            .conjuncts
            .iter()
            .map(|c| DynamicExprUpdates::new(&c.eval))
            .collect();
        let mut request = (*self.request).clone().with_blueprint(blueprint);
        if let Some(parent) = &self.request.scan_query {
            let mut query = ScanQuery::from_blueprint(&request.blueprint, root.dtype());
            query.inherit_restrictions(parent);
            request.scan_query = Some(Arc::new(query));
        }
        self.request = Arc::new(request);
    }
}
