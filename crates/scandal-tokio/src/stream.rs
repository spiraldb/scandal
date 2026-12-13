//! Lightweight per-partition [`ScanArrayStream`] (`futures::Stream<Item = VortexResult<ArrayRef>>`
//! + [`vortex_array::stream::ArrayStream`]) for multi-partition host query engines.
//!
//! Zero per-poll `Vec<Waiter>` or `Box::pin(drive_async)` allocations: each [`ScanArrayStream`] owns
//! exactly one `Worker` bound to the shared `Arc<Scan>` + `Arc<SharedIoPump>` and releases its
//! `PartitionLease` cleanly on completion or early `Drop` without disturbing sibling partitions.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use crate::lease::StreamLease;
use futures::Stream;
use scandal::host::HostScanTelemetry;
use scandal::scan::{DriveStep, OrderMode, Scan, ScanAdmission, Worker, WorkerExecutor};
use scandal::sync::WaitRegistration;
use vortex_array::arrays::ChunkedArray;
use vortex_array::dtype::DType;
use vortex_array::stream::ArrayStream;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use crate::shared_pump::{IoPumpMetrics, PartitionLease, SharedIoPump};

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
    Active(Box<Worker>),
    Finished,
}

/// Per-partition async `ArrayRef` stream sharing a common `Arc<Scan>` and `Arc<SharedIoPump>`.
pub struct ScanArrayStream {
    scan: Arc<Scan>,
    pump: Arc<SharedIoPump>,
    lease: PartitionLease,
    stream_lease: Option<StreamLease>,
    parked_registration: Option<WaitRegistration>,
    state: StreamState,
    exec_ctx: ExecutionCtx,
    dtype: DType,
    cancel_on_drop: bool,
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
    /// Spawns one partition stream (`1` `Worker`) attached to `scan` and `pump`.
    #[must_use]
    pub fn new(scan: Arc<Scan>, pump: Arc<SharedIoPump>, dtype: DType) -> Self {
        let worker = scan.worker();
        let lease = pump.acquire_lease(Arc::clone(&scan));
        let exec_ctx = ExecutionCtx::new(scan.session().clone());
        let target_batch_rows = if scan.order_mode() != OrderMode::Unordered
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
            lease,
            stream_lease: None,
            parked_registration: None,
            state: StreamState::Active(Box::new(worker)),
            exec_ctx,
            dtype,
            cancel_on_drop: false,
            yield_next,
            last_yield: None,
            yield_interval: DEFAULT_YIELD_INTERVAL,
            batches_since_yield_check: 0,
            target_batch_rows,
            pending_batches: Vec::new(),
            pending_rows: 0,
        }
    }

    /// Attaches a [`StreamLease`] that cancels the shared `Scan` only if all streams drop early.
    #[must_use]
    pub fn with_stream_lease(mut self, lease: StreamLease) -> Self {
        self.stream_lease = Some(lease);
        self
    }

    /// Cancels `scan` immediately when this stream is dropped (useful for single-stream scans).
    #[must_use]
    pub fn with_cancel_on_drop(mut self, cancel_on_drop: bool) -> Self {
        self.cancel_on_drop = cancel_on_drop;
        self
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
    /// Segmented output and scalar partials always preserve each handoff.
    #[must_use]
    pub fn with_target_batch_rows(mut self, target_batch_rows: usize) -> Self {
        if !self.scan.has_output_segments() && self.scan.partial_output_dtype().is_none() {
            self.target_batch_rows = target_batch_rows.max(1);
        }
        self
    }

    /// Samples scan admission and shared scheduler demand for diagnostics.
    #[must_use]
    pub fn admission(&self) -> ScanAdmission {
        self.scan.admission()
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

impl Drop for ScanArrayStream {
    fn drop(&mut self) {
        if self.cancel_on_drop && !matches!(self.state, StreamState::Finished) {
            self.scan.cancel();
        }
        self.parked_registration = None;
        self.state = StreamState::Finished;
        self.lease.release();
        if let Some(sl) = self.stream_lease.take() {
            drop(sl);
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
        worker: &mut Worker,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<DriveStep> {
        if *self.remaining == 0 {
            return Ok(DriveStep::Yield);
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
        *self.remaining
    }

    fn before_compute(&mut self) -> VortexResult<()> {
        *self.remaining -= 1;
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
            let StreamState::Active(worker) = &mut this.state else {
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
                Ok(DriveStep::Batch(array)) => {
                    let rows = array.len();
                    if rows == 0 {
                        continue;
                    }
                    if this.pending_batches.is_empty() && rows >= this.target_batch_rows {
                        this.yield_next = remaining == 0 || this.should_yield_now();
                        return Poll::Ready(Some(Ok(array)));
                    }
                    this.pending_rows = this.pending_rows.saturating_add(rows);
                    this.pending_batches.push(array);
                    if this.pending_rows >= this.target_batch_rows
                        && let Some(batch) = this.flush_pending()
                    {
                        this.yield_next = remaining == 0 || this.should_yield_now();
                        return Poll::Ready(Some(Ok(batch)));
                    }
                }
                Ok(DriveStep::Yield) => {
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
                Ok(DriveStep::Blocked(waiter)) => {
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
                Ok(DriveStep::Done) => {
                    this.state = StreamState::Finished;
                    this.lease.mark_completed_cleanly();
                    this.lease.release();
                    if let Some(mut lease) = this.stream_lease.take() {
                        lease.mark_completed_cleanly();
                    }
                    if let Some(batch) = this.flush_pending() {
                        return Poll::Ready(Some(Ok(batch)));
                    }
                    return Poll::Ready(None);
                }
                Err(err) => {
                    this.pending_batches.clear();
                    this.pending_rows = 0;
                    this.state = StreamState::Finished;
                    this.lease.release();
                    if let Some(sl) = this.stream_lease.take() {
                        drop(sl);
                    }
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
