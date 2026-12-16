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
/// Number of consecutive ready batches produced before checking [`Instant::now`] against
/// `yield_interval`, amortizing `clock_gettime` syscalls on hot scans.
const YIELD_CHECK_BATCH_STRIDE: u8 = 2;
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
    /// When this stream last yielded; `None` until the first stride check or yield.
    last_yield: Option<Instant>,
    yield_interval: Duration,
    batches_since_yield_check: u8,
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
            last_yield: None,
            yield_interval: DEFAULT_YIELD_INTERVAL,
            batches_since_yield_check: 0,
            target_batch_rows,
            pending_batches: Vec::new(),
            pending_rows: 0,
        }
    }

    /// Overrides the batch yield interval (default `1ms`; zero yields after each batch).
    /// The compute budget also applies when no rows survive.
    #[must_use]
    pub fn with_yield_interval(mut self, interval: Duration) -> Self {
        self.yield_interval = interval;
        self
    }

    /// Forces (or disables) an initial cooperative yield before the first batch.
    #[must_use]
    pub fn with_yield_next(mut self, yield_next: bool) -> Self {
        self.yield_next = yield_next;
        self
    }

    /// Overrides the `ChunkedArray` coalescing row target (default `8_192`, or `1` for ordered/limited).
    /// Coalescing stops at a scheduling boundary, even below the target.
    /// Segmented output and scalar partials always preserve each handoff.
    #[must_use]
    pub fn with_target_batch_rows(mut self, target_batch_rows: usize) -> Self {
        if !self.scan.has_output_segments() && self.scan.partial_output_dtype().is_none() {
            self.target_batch_rows = target_batch_rows.max(1);
        }
        self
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

    fn should_yield_now(&mut self) -> bool {
        if self.yield_interval.is_zero() {
            return true;
        }
        self.batches_since_yield_check = self.batches_since_yield_check.wrapping_add(1);
        if self.batches_since_yield_check < YIELD_CHECK_BATCH_STRIDE {
            return false;
        }
        self.batches_since_yield_check = 0;
        let now = Instant::now();
        match self.last_yield {
            None => {
                self.last_yield = Some(now);
                false
            }
            Some(prev) => {
                if now.duration_since(prev) >= self.yield_interval {
                    self.last_yield = Some(now);
                    true
                } else {
                    false
                }
            }
        }
    }
}

impl Unpin for ScanArrayStream {}

/// A turn may span multiple drive calls when small batches are coalesced
/// or the pump satisfies a wait inline.
pub(crate) const COMPUTE_PER_TURN: usize = 16;

pub(crate) struct PumpExecutor<'a> {
    pub(crate) pump: &'a Arc<SharedIoPump>,
    pub(crate) remaining: &'a mut usize,
    pub(crate) buffered: bool,
}

impl PumpExecutor<'_> {
    pub(crate) fn drive(
        mut self,
        worker: &mut ScanWorker,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ScanWorkerProgress> {
        if *self.remaining == 0 {
            return Ok(ScanWorkerProgress::Yield);
        }
        let before = *self.remaining;
        let step = worker.drive(ctx, &mut self)?;
        // Synchronous storage can satisfy every wait inline without any
        // compute, for instance when footer statistics reject each file.
        if *self.remaining == before {
            *self.remaining -= 1;
        }
        Ok(step)
    }
}

impl WorkerExecutor for PumpExecutor<'_> {
    fn has_buffered_output(&self) -> bool {
        self.buffered
    }
    fn compute_budget(&self) -> usize {
        // Pausing withdraws the promise that this worker can release memory.
        // With a host accountant, keep the existing bounded turn so a filter
        // or reduction can consume its input before a peer requests credit.
        if self
            .pump
            .scheduler()
            .budget()
            .is_some_and(|b| b.accountant().is_some())
        {
            *self.remaining
        } else {
            1
        }
    }

    fn before_compute(&mut self) -> VortexResult<()> {
        // A batch can return directly without a core Yield.
        *self.remaining = self.remaining.saturating_sub(1);
        Ok(())
    }

    #[inline]
    fn kick_io(&mut self) {
        self.pump.kick();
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

        if this.yield_next {
            this.yield_next = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        let mut remaining = COMPUTE_PER_TURN;
        loop {
            this.parked_registration = None;
            let StreamState::Active { worker, .. } = &mut this.state else {
                if let Some(batch) = this.flush_pending() {
                    return Poll::Ready(Some(Ok(batch)));
                }
                return Poll::Ready(None);
            };

            let exec = PumpExecutor {
                pump: &this.pump,
                remaining: &mut remaining,
                buffered: !this.pending_batches.is_empty(),
            };
            match exec.drive(worker, &mut this.exec_ctx) {
                Ok(ScanWorkerProgress::Compute(_)) => unreachable!("drive executes inline"),
                Ok(ScanWorkerProgress::Batch(array)) => {
                    let rows = array.len();
                    if rows == 0 {
                        continue;
                    }
                    // A dropped stream cannot return claimed rows to its peers.
                    // Publish them before giving Tokio a scheduling opportunity.
                    if this.pending_batches.is_empty()
                        && (remaining == 0 || rows >= this.target_batch_rows)
                    {
                        this.yield_next = remaining == 0 || this.should_yield_now();
                        return Poll::Ready(Some(Ok(array)));
                    }
                    this.pending_rows = this.pending_rows.saturating_add(rows);
                    this.pending_batches.push(array);
                    if (remaining == 0 || this.pending_rows >= this.target_batch_rows)
                        && let Some(batch) = this.flush_pending()
                    {
                        this.yield_next = remaining == 0 || this.should_yield_now();
                        return Poll::Ready(Some(Ok(batch)));
                    }
                }
                Ok(ScanWorkerProgress::Yield) => {
                    // A host can discard next() after a self-wake. No
                    // runnable promise survives the executor turn.
                    worker.pause();
                    this.pump.kick();
                    if let Some(batch) = this.flush_pending() {
                        this.yield_next = true;
                        return Poll::Ready(Some(Ok(batch)));
                    }
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                Ok(ScanWorkerProgress::Blocked(waiter)) => {
                    // Withdraw the pull before an inline kick can treat
                    // lookahead as indispensable or resume this worker.
                    if !this.pending_batches.is_empty() {
                        worker.pause();
                        this.pump.kick();
                        if let Some(batch) = this.flush_pending() {
                            return Poll::Ready(Some(Ok(batch)));
                        }
                        continue;
                    }
                    this.pump.kick();
                    if waiter.has_advanced() {
                        continue;
                    }
                    let Some(reg) = waiter.register_scoped(cx.waker().clone()) else {
                        continue;
                    };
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
