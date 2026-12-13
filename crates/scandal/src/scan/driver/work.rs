//! Execution resources and host bindings. The frontier owns unclaimed scouts,
//! leases and runs. A worker owns claimed slots, their proofs and pending node
//! futures until completion, handoff or drop. The scheduler accounts for I/O
//! grants and retained bytes through the execution's scope.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use vortex_error::VortexError;

use vortex_session::VortexSession;

use crate::format::ScanRequest;
use crate::host::telemetry::SharedScanTelemetry;
use crate::io::{IoScheduler, IoScope, ObjectBinding};
use crate::morsel::{CanonicalSlots, ConjunctEwmaTable};
use crate::scan::agg::PartialWindow;
use crate::scan::frontier::Frontier;
use crate::scan::steal::StealPool;
use crate::scan::worker::SharedDictFilterCache;

use super::{OutputControl, ScanOptions};
use crate::scan::scheduling::observe::Observer;

#[derive(Debug, Default)]
pub(super) struct WorkConfig {
    pub(super) index: Option<Arc<dyn crate::plan::RegionIndex>>,
    pub(super) observer: Option<Arc<Observer>>,
    pub(super) object_binding: Option<Arc<dyn ObjectBinding>>,
    pub(super) options: ScanOptions,
    pub(super) session: Option<VortexSession>,
    pub(super) canonical_slots: Option<Arc<CanonicalSlots>>,
    pub(super) ewma: Option<Arc<ConjunctEwmaTable>>,
}

pub(in crate::scan) struct Work {
    pub(in crate::scan) observer: Option<Arc<Observer>>,
    pub(in crate::scan) partials: Option<Arc<PartialWindow>>,
    pub(in crate::scan) frontier: Arc<Frontier>,
    pub(in crate::scan) steal_pool: Arc<StealPool>,
    pub(in crate::scan) scheduler: Arc<IoScheduler>,
    pub(in crate::scan) io_scope: Arc<IoScope>,
    pub(in crate::scan) canonical_slots: Arc<CanonicalSlots>,
    pub(in crate::scan) dict_filter_cache: SharedDictFilterCache,
    pub(in crate::scan) ewma: Arc<ConjunctEwmaTable>,
    pub(in crate::scan) telemetry: Arc<SharedScanTelemetry>,
    pub(in crate::scan) cancelled: AtomicBool,
    pub(in crate::scan) failure: OnceLock<VortexError>,
    pub(in crate::scan) active_workers: AtomicUsize,
    pub(in crate::scan) options: ScanOptions,
    pub(in crate::scan) output: OutputControl,
    pub(in crate::scan) request: Arc<ScanRequest>,
}

impl Work {
    /// Latch the first cause before closing admission and waking peers.
    pub(in crate::scan) fn fail(&self, err: VortexError) -> VortexError {
        let cause = self.failure.get_or_init(|| err).clone();
        self.cancel();
        cause
    }

    pub(in crate::scan) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.telemetry.mark_cancelled_early();
        self.io_scope.cancel_group();
        if let Some(segments) = self.output.segments() {
            segments.cancel();
        }
        if let Some(ob) = self.output.order_buffer() {
            ob.cancel();
        }
        self.canonical_slots.clear();
        self.dict_filter_cache.clear();
        self.frontier.cancel();
        self.steal_pool.notify_all();
    }

    pub(super) fn configured(
        frontier: Arc<Frontier>,
        request: Arc<ScanRequest>,
        scheduler: Arc<IoScheduler>,
        output: OutputControl,
        config: WorkConfig,
    ) -> Self {
        let scope = scheduler.scope().with_cancellation_group();
        let io_scope = Arc::new(match config.object_binding {
            Some(binding) => scope.with_object_binding(binding),
            None => scope,
        });
        let options = config.options;
        Self {
            observer: config.observer,
            partials: None,
            frontier,
            steal_pool: StealPool::new(),
            scheduler,
            io_scope,
            canonical_slots: config.canonical_slots.unwrap_or_default(),
            dict_filter_cache: Arc::new(crate::scan::compute::ShardedDictFilterCache::new()),
            ewma: config.ewma.unwrap_or_default(),
            telemetry: Arc::new(SharedScanTelemetry::new()),
            cancelled: AtomicBool::new(false),
            failure: OnceLock::new(),
            active_workers: AtomicUsize::new(0),
            options,
            output,
            request,
        }
    }
}
