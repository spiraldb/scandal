//! Lightweight per-partition [`ScanArrayStream`] (`futures::Stream<Item = VortexResult<ArrayRef>>`
//! + [`vortex_array::stream::ArrayStream`]) for multi-partition host query engines.
//!
//! A stream owns a worker and one physical pump activity until completion
//! or drop. Unstarted siblings can reserve participation without a worker.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures::Stream;
use scandal::host::HostScanTelemetry;
use scandal::operator::scan::{
    Scan, ScanLease, ScanOrder, ScanResourceSnapshot, ScanWorker, ScanWorkerProgress,
    WorkerExecutor,
};
use scandal::sync::WaitRegistration;
use vortex_array::arrays::ChunkedArray;
use vortex_array::dtype::DType;
use vortex_array::stream::ArrayStream;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};

use crate::shared_pump::{IoPumpMetrics, PumpActivityGuard, SharedIoPump};

/// Default [`ScanArrayStream::with_yield_interval`]: the longest a poll keeps running batches
/// before yielding to the executor.
const DEFAULT_YIELD_INTERVAL: Duration = Duration::from_millis(1);
/// Default [`ScanArrayStream::with_target_batch_rows`]: coalesce small surviving morsel batches
/// up to 8,192 rows before emitting downstream.
const DEFAULT_TARGET_BATCH_ROWS: usize = 8_192;

#[derive(Debug)]
enum StreamState {
    Active {
        worker: Box<ScanWorker>,
        _activity: PumpActivityGuard,
    },
    Finished,
}

/// Per-partition async `ArrayRef` stream sharing a common `Arc<Scan>` and `Arc<SharedIoPump>`.
pub struct ScanArrayStream {
    scan: Arc<Scan>,
    pump: Arc<SharedIoPump>,
    parked_registration: Option<WaitRegistration>,
    state: StreamState,
    exec_ctx: ExecutionCtx,
    dtype: DType,
    /// Yield to the executor (wake ourselves, return `Pending`) on the next poll before doing
    /// more work.
    yield_next: bool,
    turn: Turn,
    target_batch_rows: usize,
    pending_batches: Vec<ArrayRef>,
    pending_rows: usize,
}

impl fmt::Debug for ScanArrayStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanArrayStream")
            .field("dtype", &self.dtype)
            .field("finished", &matches!(self.state, StreamState::Finished))
            .finish_non_exhaustive()
    }
}

impl ScanArrayStream {
    /// Attach a partition to its scan's scheduler and derive the delivered
    /// schema before registering any consumer or transport activity.
    pub fn try_new(scan: Arc<Scan>, pump: Arc<SharedIoPump>) -> VortexResult<Self> {
        let dtype = Self::validate(&scan, &pump)?;
        Ok(Self::attach(scan.acquire_lease(), pump, dtype))
    }

    /// Transfer a pre-enrolled consumer to a worker without an idle interval.
    pub fn from_lease(resume_lease: ScanLease, pump: Arc<SharedIoPump>) -> VortexResult<Self> {
        let dtype = Self::validate(resume_lease.scan(), &pump)?;
        Ok(Self::attach(resume_lease, pump, dtype))
    }

    fn validate(scan: &Scan, pump: &SharedIoPump) -> VortexResult<DType> {
        pump.validate_attachment(scan)?;
        scan.output_dtype()
            .ok_or_else(|| vortex_err!("Worker accumulators do not produce array batches"))
    }

    fn attach(resume_lease: ScanLease, pump: Arc<SharedIoPump>, dtype: DType) -> Self {
        let scan = Arc::clone(resume_lease.scan());
        let worker = Box::new(scan.worker());
        let state = StreamState::Active {
            worker,
            _activity: pump.acquire_activity(),
        };
        let exec_ctx = ExecutionCtx::new(scan.session().clone());
        let target_batch_rows = if scan.order_mode() != ScanOrder::Unordered
            || scan.requested_limit().is_some()
            || scan.partial_output_dtype().is_some()
            || scan.has_result_feedback()
        {
            1
        } else {
            DEFAULT_TARGET_BATCH_ROWS
        };
        let yield_next = scan.expected_workers() > 1 && scan.requested_limit().is_none();
        Self {
            scan,
            pump,
            parked_registration: None,
            state,
            exec_ctx,
            dtype,
            yield_next,
            turn: Turn::default(),
            target_batch_rows,
            pending_batches: Vec::new(),
            pending_rows: 0,
        }
    }

    /// Overrides the batch yield interval (default `1ms`; zero yields after each batch).
    /// The compute budget also applies when no rows survive.
    #[must_use]
    pub fn with_yield_interval(mut self, interval: Duration) -> Self {
        self.turn.interval = interval;
        self
    }

    /// Forces (or disables) an initial cooperative yield before the first batch.
    #[must_use]
    pub fn with_yield_next(mut self, yield_next: bool) -> Self {
        self.yield_next = yield_next;
        self
    }

    /// Overrides the `ChunkedArray` coalescing row target (default `8_192`, or `1` for ordered/limited/feedback).
    /// Coalescing stops at a scheduling boundary, even below the target.
    /// Ordered, limited, feedback-driven, segmented, and scalar-partial scans always preserve `1`-row latency mode.
    #[must_use]
    pub fn with_target_batch_rows(mut self, target_batch_rows: usize) -> Self {
        if !self.scan.has_output_segments()
            && self.scan.partial_output_dtype().is_none()
            && self.scan.order_mode() == ScanOrder::Unordered
            && self.scan.requested_limit().is_none()
            && !self.scan.has_result_feedback()
        {
            self.target_batch_rows = target_batch_rows.max(1);
        }
        self
    }

    /// Reuse this partition's execution context when consuming its output.
    pub fn execution_ctx(&mut self) -> &mut ExecutionCtx {
        &mut self.exec_ctx
    }

    /// Samples scan resource use and shared scheduler demand for diagnostics.
    #[must_use]
    pub fn resource_snapshot(&self) -> ScanResourceSnapshot {
        self.scan.resource_snapshot()
    }

    /// Returns a snapshot of scan-wide telemetry.
    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        self.scan.telemetry()
    }

    /// Returns a snapshot of [`IoPumpMetrics`].
    #[must_use]
    pub fn pump_metrics(&self) -> IoPumpMetrics {
        self.pump.metrics()
    }

    fn flush_pending(&mut self) -> Option<ArrayRef> {
        if self.pending_batches.is_empty() {
            return None;
        }
        self.pending_rows = 0;
        if self.pending_batches.len() == 1 {
            return self.pending_batches.pop();
        }
        let dtype = self.pending_batches[0].dtype().clone();
        let chunks = std::mem::take(&mut self.pending_batches);
        Some(ChunkedArray::try_new(chunks, dtype).map_or_else(
            |_| unreachable!("ScanArrayStream pending_batches share stream dtype"),
            IntoArray::into_array,
        ))
    }
}

impl Unpin for ScanArrayStream {}

/// One cooperative turn can span several ready poll_next calls. Each
/// computation (or drive without compute) spends at least one unit, so
/// filtered input and inline I/O cannot monopolize the executor either.
const COMPUTE_PER_TURN: usize = 16;

pub(crate) struct Turn {
    remaining: usize,
    started: Option<Instant>,
    interval: Duration,
}

impl Default for Turn {
    fn default() -> Self {
        Self {
            remaining: COMPUTE_PER_TURN,
            started: None,
            interval: DEFAULT_YIELD_INTERVAL,
        }
    }
}

impl Turn {
    pub(crate) fn expired(&self) -> bool {
        self.remaining == 0
    }

    fn reset(&mut self) {
        self.remaining = COMPUTE_PER_TURN;
        self.started = None;
    }

    pub(crate) fn drive(
        &mut self,
        pump: &Arc<SharedIoPump>,
        worker: &mut ScanWorker,
        ctx: &mut ExecutionCtx,
        buffered: bool,
    ) -> VortexResult<ScanWorkerProgress> {
        if self.expired() {
            return Ok(ScanWorkerProgress::Yield);
        }
        let check_timer = !self.interval.is_zero() && self.interval != Duration::MAX;
        let start = check_timer.then(|| *self.started.get_or_insert_with(Instant::now));
        let before = self.remaining;
        let session_id = worker.session_id();
        let mut executor = PumpExecutor {
            pump,
            session_id,
            remaining: &mut self.remaining,
            buffered,
        };
        let step = worker.drive(ctx, &mut executor)?;
        if start.is_some_and(|t| t.elapsed() >= self.interval)
            && !(before == COMPUTE_PER_TURN && matches!(step, ScanWorkerProgress::Blocked(_)))
        {
            self.remaining = 0;
        } else if self.remaining == before {
            self.remaining -= 1;
        }
        Ok(step)
    }
}

struct PumpExecutor<'a> {
    pump: &'a Arc<SharedIoPump>,
    session_id: scandal::io::SessionId,
    remaining: &'a mut usize,
    buffered: bool,
}

impl WorkerExecutor for PumpExecutor<'_> {
    fn has_buffered_output(&self) -> bool {
        self.buffered
    }
    fn compute_budget(&self) -> usize {
        *self.remaining
    }

    fn before_compute(&mut self) -> VortexResult<()> {
        // A batch can return directly without a core Yield.
        *self.remaining -= 1;
        Ok(())
    }

    #[inline]
    fn kick_io(&mut self) {
        self.pump.kick_for_session(self.session_id);
    }
}

impl Stream for ScanArrayStream {
    type Item = VortexResult<ArrayRef>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if matches!(this.state, StreamState::Finished) {
            if let Some(batch) = this.flush_pending() {
                return Poll::Ready(Some(Ok(batch)));
            }
            return Poll::Ready(None);
        }

        if this.yield_next || this.turn.expired() {
            this.turn.reset();
            this.yield_next = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        loop {
            this.parked_registration = None;
            let StreamState::Active { worker, .. } = &mut this.state else {
                if let Some(batch) = this.flush_pending() {
                    return Poll::Ready(Some(Ok(batch)));
                }
                return Poll::Ready(None);
            };

            match this.turn.drive(
                &this.pump,
                worker,
                &mut this.exec_ctx,
                !this.pending_batches.is_empty(),
            ) {
                Ok(ScanWorkerProgress::Compute(_)) => unreachable!("drive executes inline"),
                Ok(ScanWorkerProgress::Batch(array)) => {
                    let rows = array.len();
                    if rows == 0 {
                        continue;
                    }
                    // A dropped stream cannot return claimed rows to its peers.
                    // Publish them before giving Tokio a scheduling opportunity.
                    if this.pending_batches.is_empty()
                        && (this.turn.expired() || rows >= this.target_batch_rows)
                    {
                        this.yield_next = this.turn.interval.is_zero();
                        return Poll::Ready(Some(Ok(array)));
                    }
                    this.pending_rows = this.pending_rows.saturating_add(rows);
                    this.pending_batches.push(array);
                    if (this.turn.expired() || this.pending_rows >= this.target_batch_rows)
                        && let Some(batch) = this.flush_pending()
                    {
                        this.yield_next = this.turn.interval.is_zero();
                        return Poll::Ready(Some(Ok(batch)));
                    }
                }
                Ok(ScanWorkerProgress::Yield) => {
                    // A host can discard next() after a self-wake. No
                    // runnable promise survives the executor turn.
                    worker.pause();
                    this.pump.kick_for_session(worker.session_id());
                    if let Some(batch) = this.flush_pending() {
                        this.yield_next = this.turn.interval.is_zero();
                        this.turn.reset();
                        return Poll::Ready(Some(Ok(batch)));
                    }
                    this.turn.reset();
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                Ok(ScanWorkerProgress::Blocked(waiter)) => {
                    // Withdraw the pull before an inline kick can treat
                    // lookahead as indispensable or resume this worker.
                    if !this.pending_batches.is_empty() {
                        worker.pause();
                        this.pump.kick_for_session(worker.session_id());
                        if let Some(batch) = this.flush_pending() {
                            this.yield_next = this.turn.interval.is_zero();
                            return Poll::Ready(Some(Ok(batch)));
                        }
                        continue;
                    }
                    // Do not synchronously acquire a fresh input grant right before the turn
                    // expires and yields without consuming it.
                    if this.turn.expired() && this.pump.io_driver().supports_inline_reads() {
                        worker.pause();
                        this.turn.reset();
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    this.pump.kick_for_session(worker.session_id());
                    if waiter.has_advanced() {
                        continue;
                    }
                    this.pump.kick();
                    if waiter.has_advanced() {
                        continue;
                    }
                    let Some(reg) = waiter.register_scoped(cx.waker().clone()) else {
                        continue;
                    };
                    this.turn.reset();
                    this.parked_registration = Some(reg);
                    return Poll::Pending;
                }
                Ok(ScanWorkerProgress::Done) => {
                    this.state = StreamState::Finished;
                    if let Some(batch) = this.flush_pending() {
                        return Poll::Ready(Some(Ok(batch)));
                    }
                    return Poll::Ready(None);
                }
                Err(err) => {
                    this.pending_batches.clear();
                    this.pending_rows = 0;
                    this.state = StreamState::Finished;
                    return Poll::Ready(Some(Err(err)));
                }
            }
        }
    }
}

impl ArrayStream for ScanArrayStream {
    fn dtype(&self) -> &DType {
        &self.dtype
    }
}
