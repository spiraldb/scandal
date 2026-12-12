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
/// Minimum buffered rows to flush when a worker blocks on I/O so downstream can pipeline.
const PENDING_FLUSH_MIN_ROWS: usize = 1_024;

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
            || scan.has_dynamic_filters()
            || scan.has_priority_order()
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

    /// Overrides the cooperative yield interval (default `1ms`; `Duration::ZERO` disables).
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
    #[must_use]
    pub fn with_target_batch_rows(mut self, target_batch_rows: usize) -> Self {
        self.target_batch_rows = target_batch_rows.max(1);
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

struct PumpExecutor<'a>(&'a Arc<SharedIoPump>);

impl WorkerExecutor for PumpExecutor<'_> {
    #[inline]
    fn kick_io(&mut self) {
        self.0.kick();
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

        loop {
            this.parked_registration = None;
            let StreamState::Active(worker) = &mut this.state else {
                if let Some(batch) = this.flush_pending() {
                    return Poll::Ready(Some(Ok(batch)));
                }
                return Poll::Ready(None);
            };

            let mut exec = PumpExecutor(&this.pump);
            match worker.drive(&mut this.exec_ctx, &mut exec) {
                Ok(DriveStep::Batch(array)) => {
                    let rows = array.len();
                    if rows == 0 {
                        continue;
                    }
                    if this.pending_batches.is_empty() && rows >= this.target_batch_rows {
                        this.yield_next = this.should_yield_now();
                        return Poll::Ready(Some(Ok(array)));
                    }
                    this.pending_rows = this.pending_rows.saturating_add(rows);
                    this.pending_batches.push(array);
                    if this.pending_rows >= this.target_batch_rows
                        && let Some(batch) = this.flush_pending()
                    {
                        this.yield_next = this.should_yield_now();
                        return Poll::Ready(Some(Ok(batch)));
                    }
                }
                Ok(DriveStep::Blocked(waiter)) => {
                    this.pump.kick();
                    if this.pending_rows >= PENDING_FLUSH_MIN_ROWS
                        && let Some(batch) = this.flush_pending()
                    {
                        if !waiter.has_advanced() {
                            this.parked_registration = waiter.register_scoped(cx.waker().clone());
                        }
                        return Poll::Ready(Some(Ok(batch)));
                    }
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
