//! Execution resources and host bindings. The frontier owns pending subtrees,
//! morsels and runs. A worker owns claimed slots, their proofs and pending node
//! futures until completion, handoff or drop. The scheduler accounts for I/O
//! grants and retained bytes through the execution's scope.

use crate::budget::segment_budget::InputProgressGuard;
use crate::sync::CallbackPanicGuard;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use vortex_error::VortexError;

use vortex_session::VortexSession;

use crate::format::ExpansionRequest;
use crate::host::telemetry::SharedScanTelemetry;
use crate::io::{IoScheduler, IoScope, ObjectBinding};
use crate::morsel::ConjunctEwmaTable;
use crate::scan::agg::PartialWindow;
use crate::scan::compute::ComputeBindings;
use crate::scan::frontier::Frontier;
use crate::scan::steal::StealPool;

use super::{OutputControl, ScanOptions};
use crate::scan::scheduling::observe::EvidenceObserver;

#[derive(Debug, Default)]
pub(super) struct ExecutionConfig {
    pub(super) root_index: Option<Arc<dyn crate::plan::RootIndex>>,
    pub(super) evidence_observer: Option<Arc<EvidenceObserver>>,
    pub(super) object_binding: Option<Arc<dyn ObjectBinding>>,
    pub(super) options: ScanOptions,
    pub(super) session: Option<VortexSession>,
    pub(super) sample: Option<crate::host::HostSampler>,
    pub(super) ewma: Option<Arc<ConjunctEwmaTable>>,
}

// Input closure still permits delivery of committed ordered slices.
// Cancellation and failure end both lifetimes.
enum ScanStopReason {
    InputClosed,
    Cancelled,
    Failed(VortexError),
}

/// A suspended compute consumer can still return host memory. The pool
/// needs only one such promise per run. Bytes remain owned by their actual
/// buffers, even when closing input revokes the promise.
pub(in crate::scan) struct DeferredInputProgressGuard(Mutex<Option<InputProgressGuard>>);

impl std::fmt::Debug for DeferredInputProgressGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DeferredInputProgressGuard")
    }
}

/// Who owns the result after the scan has bound its delivery mode.
/// Ordering and positional selectors are independent of this contract.
pub(in crate::scan) enum ResultDelivery {
    Rows,
    GroupedPartials,
    WorkerAccumulators,
    ScalarPartials(Arc<PartialWindow>),
}

pub(in crate::scan) struct SharedScan {
    pub(in crate::scan) delivery: ResultDelivery,
    pub(in crate::scan) frontier: Arc<Frontier>,
    pub(in crate::scan) steal_pool: Arc<StealPool>,
    pub(in crate::scan) scheduler: Arc<IoScheduler>,
    pub(in crate::scan) io_scope: Arc<IoScope>,
    pub(in crate::scan) bindings: Arc<ComputeBindings>,
    pub(in crate::scan) telemetry: Arc<SharedScanTelemetry>,
    stop_reason: OnceLock<Mutex<ScanStopReason>>,
    deferred: Mutex<Weak<DeferredInputProgressGuard>>,
    pub(in crate::scan) options: ScanOptions,
    pub(in crate::scan) output: OutputControl,
    pub(in crate::scan) request: Arc<ExpansionRequest>,
    expansion_ratio_fixed: AtomicU64,
}

const EXPANSION_RATIO_SCALE: u64 = 256;
const MIN_EXPANSION_RATIO_FIXED: u64 = EXPANSION_RATIO_SCALE;
const MAX_EXPANSION_RATIO_FIXED: u64 = 64 * EXPANSION_RATIO_SCALE;

impl SharedScan {
    pub(in crate::scan) fn observe_expansion_ratio(
        &self,
        decoded_bytes: u64,
        storage_bytes_read: u64,
    ) {
        if storage_bytes_read == 0 {
            return;
        }
        let sample = decoded_bytes
            .saturating_mul(EXPANSION_RATIO_SCALE)
            .checked_div(storage_bytes_read)
            .unwrap_or(MAX_EXPANSION_RATIO_FIXED)
            .clamp(MIN_EXPANSION_RATIO_FIXED, MAX_EXPANSION_RATIO_FIXED);
        let _ = self.expansion_ratio_fixed.fetch_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |prev| {
                let next = (prev.saturating_mul(3).saturating_add(sample) / 4)
                    .clamp(MIN_EXPANSION_RATIO_FIXED, MAX_EXPANSION_RATIO_FIXED);
                Some(next)
            },
        );
    }

    #[inline]
    pub(in crate::scan) fn expansion_ratio_fixed(&self) -> u64 {
        self.expansion_ratio_fixed.load(Ordering::Relaxed)
    }

    #[inline]
    pub(in crate::scan) fn scale_pending_bytes(&self, raw_pending_bytes: usize) -> usize {
        let ratio = u128::from(self.expansion_ratio_fixed());
        let scaled = u128::from(raw_pending_bytes as u64)
            .saturating_mul(ratio)
            .div_ceil(u128::from(EXPANSION_RATIO_SCALE));
        usize::try_from(scaled).unwrap_or(usize::MAX)
    }
    /// Serialize publication with terminal cleanup. No late handoff can
    /// install a consumer after the terminal sweep has passed.
    pub(in crate::scan) fn defer(
        &self,
        turn: InputProgressGuard,
    ) -> Option<Arc<DeferredInputProgressGuard>> {
        let mut deferred = self.deferred.lock();
        if self.stop_reason.get().is_some() {
            return None;
        }
        if let Some(active) = deferred.upgrade() {
            return Some(active);
        }
        let active = Arc::new(DeferredInputProgressGuard(Mutex::new(Some(turn))));
        *deferred = Arc::downgrade(&active);
        Some(active)
    }

    // Keep the pool from declaring a hard refusal during reentrant wakes
    // between withdrawal of demand and the last synchronous refund.
    fn close_input(&self, discard_output: bool) {
        let _callbacks = CallbackPanicGuard::enter();
        let _cleanup = self
            .scheduler
            .budget()
            .and_then(|b| b.input_progress_guard());
        debug_assert!(self.stop_reason.get().is_some());
        let active = std::mem::take(&mut *self.deferred.lock()).upgrade();
        if let Some(active) = active {
            let turn = active.0.lock().take();
            drop(turn);
        }
        self.io_scope.cancel_group();
        self.bindings.dictionaries.close();
        self.frontier.cancel();
        if discard_output {
            if let Some(segments) = self.output.segments() {
                segments.cancel();
            }
            if let Some(ob) = self.output.order_buffer() {
                ob.cancel();
            }
        }
        self.steal_pool.notify_all();
    }

    pub(in crate::scan) fn peers(&self) -> usize {
        self.steal_pool
            .registry
            .read()
            .deques
            .len()
            .max(self.options.expected_workers)
            .max(1)
    }

    pub(in crate::scan) fn cancelled(&self) -> bool {
        self.stop_reason
            .get()
            .is_some_and(|s| !matches!(*s.lock(), ScanStopReason::InputClosed))
    }

    pub(in crate::scan) fn failure(&self) -> Option<VortexError> {
        match &*self.stop_reason.get()?.lock() {
            ScanStopReason::Failed(err) => Some(err.clone()),
            _ => None,
        }
    }

    /// Winning the last output row ends discovery and input demand. Release
    /// these resources before exposing that batch, even if the host never
    /// polls again. Ordered slices already committed are still deliverable.
    pub(in crate::scan) fn needs_input(&self) -> bool {
        if self.stop_reason.get().is_some() {
            return false;
        }
        if !self.output.order_buffer().map_or_else(
            || self.output.is_done(),
            |buffer| buffer.input_done(super::OrderedBatch::is_terminal),
        ) {
            return true;
        }
        if self
            .stop_reason
            .set(Mutex::new(ScanStopReason::InputClosed))
            .is_ok()
        {
            if self.output.has_row_limit() && !self.frontier.is_exhausted() {
                self.telemetry.mark_cancelled_early();
            }
            self.close_input(false);
        }
        false
    }

    /// Offloaded computations and pending reads cannot invalidate an
    /// already committed LIMIT. Their local caller can still inspect errors.
    pub(in crate::scan) fn fail_input(&self, err: VortexError) -> VortexError {
        if self.needs_input()
            && self
                .stop_reason
                .set(Mutex::new(ScanStopReason::Failed(err.clone())))
                .is_ok()
        {
            self.discard();
        }
        self.failure().unwrap_or(err)
    }

    pub(in crate::scan) fn fail(&self, err: VortexError) -> VortexError {
        if self.record_stop(ScanStopReason::Failed(err.clone())) {
            self.discard();
        }
        self.failure().unwrap_or(err)
    }

    pub(in crate::scan) fn cancel(&self) {
        if self.request_cancel() {
            self.discard();
        }
    }

    pub(super) fn request_cancel(&self) -> bool {
        self.record_stop(ScanStopReason::Cancelled)
    }

    fn record_stop(&self, reason: ScanStopReason) -> bool {
        if let Err(reason) = self.stop_reason.set(Mutex::new(reason))
            && let Some(stop_reason) = self.stop_reason.get()
        {
            let mut current = stop_reason.lock();
            if !matches!(*current, ScanStopReason::InputClosed) {
                return false;
            }
            *current = reason.into_inner();
        }
        true
    }

    // No lock is held when cleanup calls reentrant wakers or destructors.
    pub(super) fn discard(&self) {
        self.telemetry.mark_cancelled_early();
        self.close_input(true);
    }

    pub(super) fn configured(
        frontier: Arc<Frontier>,
        request: Arc<ExpansionRequest>,
        scheduler: Arc<IoScheduler>,
        output: OutputControl,
        delivery: ResultDelivery,
        execution_config: ExecutionConfig,
    ) -> Self {
        let scope = scheduler.scope().with_cancellation_group();
        let io_scope = Arc::new(match execution_config.object_binding {
            Some(binding) => scope.with_object_binding(binding),
            None => scope,
        });
        let options = execution_config.options;
        Self {
            delivery,
            frontier,
            steal_pool: StealPool::new(
                scheduler.budget().is_some_and(|b| b.accountant().is_some()),
                output.order_buffer().cloned(),
            ),
            scheduler,
            io_scope,
            bindings: Arc::new(ComputeBindings {
                evidence_observer: execution_config.evidence_observer,
                program: Arc::clone(request.program()),
                dictionaries: Default::default(),
                sample: execution_config
                    .sample
                    .filter(|_| request.program().conjuncts.len() > 1),
                ewma: execution_config.ewma.unwrap_or_else(|| {
                    Arc::new(ConjunctEwmaTable::new(request.program().conjuncts.len()))
                }),
                row_idx_offset: options.row_idx_offset,
                reverse_rows: output.is_reverse_rows(),
                unnest_max_rows: request
                    .program()
                    .is_unnest()
                    .then(|| options.unnest_max_rows.max(1)),
                delivery_row_ends: output.segments().map(|s| Arc::clone(s.delivery_row_ends())),
                session: request.session().clone(),
            }),
            telemetry: Arc::new(SharedScanTelemetry::new()),
            stop_reason: OnceLock::new(),
            deferred: Mutex::default(),
            options,
            output,
            request,
            expansion_ratio_fixed: AtomicU64::new(MIN_EXPANSION_RATIO_FIXED),
        }
    }
}
