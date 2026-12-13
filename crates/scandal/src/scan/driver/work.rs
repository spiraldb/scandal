//! Execution resources and host bindings. The frontier owns unclaimed scouts,
//! leases and runs. A worker owns claimed slots, their proofs and pending node
//! futures until completion, handoff or drop. The scheduler accounts for I/O
//! grants and retained bytes through the execution's scope.

use parking_lot::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use vortex_error::VortexError;

use vortex_session::VortexSession;

use crate::format::ScanRequest;
use crate::host::telemetry::SharedScanTelemetry;
use crate::io::{IoScheduler, IoScope, ObjectBinding};
use crate::morsel::ConjunctEwmaTable;
use crate::scan::agg::PartialWindow;
use crate::scan::compute::LeaseBindings;
use crate::scan::frontier::Frontier;
use crate::scan::steal::StealPool;

use super::{OutputControl, ScanOptions};
use crate::scan::scheduling::observe::Observer;

#[derive(Debug, Default)]
pub(super) struct WorkConfig {
    pub(super) index: Option<Arc<dyn crate::plan::RegionIndex>>,
    pub(super) observer: Option<Arc<Observer>>,
    pub(super) object_binding: Option<Arc<dyn ObjectBinding>>,
    pub(super) options: ScanOptions,
    pub(super) session: Option<VortexSession>,
    pub(super) ewma: Option<Arc<ConjunctEwmaTable>>,
}

// Input closure still permits delivery of committed ordered slices.
// Cancellation and failure end both lifetimes.
enum Stop {
    InputClosed,
    Cancelled,
    Failed(VortexError),
}

pub(in crate::scan) struct Work {
    pub(in crate::scan) observer: Option<Arc<Observer>>,
    pub(in crate::scan) partials: Option<Arc<PartialWindow>>,
    pub(in crate::scan) frontier: Arc<Frontier>,
    pub(in crate::scan) steal_pool: Arc<StealPool>,
    pub(in crate::scan) scheduler: Arc<IoScheduler>,
    pub(in crate::scan) io_scope: Arc<IoScope>,
    pub(in crate::scan) bindings: Arc<LeaseBindings>,
    pub(in crate::scan) telemetry: Arc<SharedScanTelemetry>,
    stop: OnceLock<Mutex<Stop>>,
    pub(in crate::scan) active_workers: AtomicUsize,
    pub(in crate::scan) options: ScanOptions,
    pub(in crate::scan) output: OutputControl,
    pub(in crate::scan) request: Arc<ScanRequest>,
}

impl Work {
    pub(in crate::scan) fn peers(&self) -> usize {
        self.active_workers
            .load(Ordering::Relaxed)
            .max(self.options.expected_workers)
            .max(1)
    }

    pub(in crate::scan) fn cancelled(&self) -> bool {
        self.stop
            .get()
            .is_some_and(|s| !matches!(*s.lock(), Stop::InputClosed))
    }

    pub(in crate::scan) fn failure(&self) -> Option<VortexError> {
        match &*self.stop.get()?.lock() {
            Stop::Failed(err) => Some(err.clone()),
            _ => None,
        }
    }

    /// Winning the last output row ends discovery and input demand. Release
    /// these resources before exposing that batch, even if the host never
    /// polls again. Ordered slices already committed are still deliverable.
    pub(in crate::scan) fn needs_input(&self) -> bool {
        if self.stop.get().is_some() {
            return false;
        }
        if !self.output.order_buffer().map_or_else(
            || self.output.is_done(),
            |buffer| buffer.input_done(super::DeliveryBatch::is_terminal),
        ) {
            return true;
        }
        if self.stop.set(Mutex::new(Stop::InputClosed)).is_ok() {
            if self.output.has_row_limit() && !self.frontier.is_exhausted() {
                self.telemetry.mark_cancelled_early();
            }
            // All ordered slices live in the shared buffer. The frontier
            // holds only unclaimed work and unordered, unclaimed output.
            self.bindings.dictionaries.close();
            self.frontier.cancel();
            self.io_scope.cancel_group();
            self.steal_pool.notify_all();
        }
        false
    }

    /// Offloaded computations and pending reads cannot invalidate an
    /// already committed LIMIT. Their local caller can still inspect errors.
    pub(in crate::scan) fn fail_input(&self, err: VortexError) -> VortexError {
        if self.needs_input() && self.stop.set(Mutex::new(Stop::Failed(err.clone()))).is_ok() {
            self.discard();
        }
        self.failure().unwrap_or(err)
    }

    pub(in crate::scan) fn fail(&self, err: VortexError) -> VortexError {
        self.stop_delivery(Stop::Failed(err.clone()));
        self.failure().unwrap_or(err)
    }

    pub(in crate::scan) fn cancel(&self) {
        self.stop_delivery(Stop::Cancelled);
    }

    fn stop_delivery(&self, reason: Stop) {
        if let Err(reason) = self.stop.set(Mutex::new(reason))
            && let Some(stop) = self.stop.get()
        {
            let mut current = stop.lock();
            if !matches!(*current, Stop::InputClosed) {
                return;
            }
            *current = reason.into_inner();
        }
        self.discard();
    }

    // No lock is held when cleanup calls reentrant wakers or destructors.
    fn discard(&self) {
        self.telemetry.mark_cancelled_early();
        self.io_scope.cancel_group();
        if let Some(segments) = self.output.segments() {
            segments.cancel();
        }
        if let Some(ob) = self.output.order_buffer() {
            ob.cancel();
        }
        self.bindings.dictionaries.close();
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
            steal_pool: StealPool::new(
                scheduler.budget().is_some_and(|b| b.accountant().is_some()),
                output.order_buffer().cloned(),
            ),
            scheduler,
            io_scope,
            bindings: Arc::new(LeaseBindings {
                blueprint: Arc::clone(request.blueprint()),
                dictionaries: Default::default(),
                ewma: config.ewma.unwrap_or_default(),
                row_idx_offset: options.row_idx_offset,
                segment_ends: output.segments().map(|s| Arc::clone(s.ends())),
                session: request.session().clone(),
            }),
            telemetry: Arc::new(SharedScanTelemetry::new()),
            stop: OnceLock::new(),
            active_workers: AtomicUsize::new(0),
            options,
            output,
            request,
        }
    }
}
