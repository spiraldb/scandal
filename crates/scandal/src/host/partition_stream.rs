//! Lightweight per-partition `PartitionStream` (`futures::Stream<Item = VortexResult<RecordBatch>>`)
//! for multi-partition host query engines (DataFusion `ExecutionPlan::execute(partition)`).
//!
//! Zero per-poll `Vec<Waiter>` or `Box::pin(drive_async)` allocations: each `PartitionStream` owns
//! exactly one `Worker` bound to the shared `Arc<Scan>` + `Arc<SharedIoPump>` and releases its
//! `PartitionLease` cleanly on completion or early `Drop` without disturbing sibling partitions!

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_schema::{Field as ArrowField, SchemaRef};
use futures::Stream;
use vortex_array::arrays::ChunkedArray;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_error::VortexResult;

use crate::scan::{DriveStep, OrderMode, Scan, Worker, WorkerExecutor};
use crate::sync::WaitRegistration;

use super::lease::StreamLease;
use super::shared_pump::{IoPumpMetrics, PartitionLease, SharedIoPump};
use super::stream::{array_to_record_batch_with_target, build_target_struct_field};
use super::telemetry::HostScanTelemetry;

/// Default [`PartitionStream::with_yield_interval`]: the longest a poll keeps running batches
/// before yielding to the executor.
const DEFAULT_YIELD_INTERVAL: Duration = Duration::from_millis(1);
/// Number of consecutive ready batches produced before checking [`Instant::now`] against
/// `yield_interval`, amortizing `clock_gettime` syscalls on hot scans.
const YIELD_CHECK_BATCH_STRIDE: u8 = 2;
/// Default [`PartitionStream::with_target_batch_rows`]: coalesce small surviving morsel batches
/// up to 8,192 rows before converting to Arrow `RecordBatch`.
const DEFAULT_TARGET_BATCH_ROWS: usize = 8_192;
/// Minimum buffered rows to flush when a worker blocks on I/O so downstream can pipeline.
const PENDING_FLUSH_MIN_ROWS: usize = 1_024;

#[derive(Debug)]
enum PartitionState {
    Active(Box<Worker>),
    Finished,
}

/// Per-partition async `RecordBatch` stream sharing a common `Arc<Scan>` and `Arc<SharedIoPump>`.
pub struct PartitionStream {
    scan: Arc<Scan>,
    pump: Arc<SharedIoPump>,
    lease: PartitionLease,
    stream_lease: Option<StreamLease>,
    parked_registration: Option<WaitRegistration>,
    state: PartitionState,
    export_opts: ArrowExportOptions,
    exec_ctx: ExecutionCtx,
    cached_schema: Option<SchemaRef>,
    target_struct_field: Option<Arc<ArrowField>>,
    /// Yield to the executor (wake ourselves, return `Pending`) on the next poll before doing
    /// more work. See [`PartitionStream::poll_next`] for why.
    yield_next: bool,
    /// When this stream last yielded; `None` until the first stride check or yield.
    last_yield: Option<Instant>,
    yield_interval: Duration,
    batches_since_yield_check: u8,
    target_batch_rows: usize,
    pending_batches: Vec<ArrayRef>,
    pending_rows: usize,
}

impl fmt::Debug for PartitionStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionStream")
            .field("finished", &matches!(self.state, PartitionState::Finished))
            .finish_non_exhaustive()
    }
}

impl PartitionStream {
    /// Spawns one partition stream (`1` `Worker`) attached to `scan` and `pump`.
    #[must_use]
    pub fn new(scan: Arc<Scan>, pump: Arc<SharedIoPump>) -> Self {
        let worker = scan.worker();
        let lease = pump.acquire_lease(Arc::clone(&scan));
        let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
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
            state: PartitionState::Active(Box::new(worker)),
            export_opts,
            exec_ctx,
            cached_schema: None,
            target_struct_field: None,
            yield_next,
            last_yield: Some(Instant::now()),
            yield_interval: DEFAULT_YIELD_INTERVAL,
            batches_since_yield_check: 0,
            target_batch_rows,
            pending_batches: Vec::new(),
            pending_rows: 0,
        }
    }

    /// Sets the target output batch size in rows for coalescing small surviving morsel batches
    /// (default `8_192`; `0` or `1` disables coalescing).
    #[must_use]
    pub const fn with_target_batch_rows(mut self, target_batch_rows: usize) -> Self {
        self.target_batch_rows = target_batch_rows;
        self
    }

    /// Sets how long this stream may keep producing batches before yielding to the executor
    /// (default 1 ms). It always yields once on its first poll. `Duration::ZERO` yields after
    /// every batch.
    #[must_use]
    pub const fn with_yield_interval(mut self, interval: Duration) -> Self {
        self.yield_interval = interval;
        self.yield_next = self.yield_next || interval.is_zero();
        if interval.is_zero() {
            self.target_batch_rows = 1;
        }
        self
    }

    /// Attaches a per-scan RAII [`StreamLease`] so dropping all sibling partition streams early
    /// immediately cancels this [`Scan`] even when sharing a multi-scan [`SharedIoPump`].
    #[must_use]
    pub fn with_stream_lease(mut self, lease: StreamLease) -> Self {
        self.stream_lease = Some(lease);
        self
    }

    /// Pre-populates the partition stream's Arrow `SchemaRef` (matching DataFusion `RecordBatchStream::schema()`).
    #[must_use]
    pub fn with_schema(mut self, schema: SchemaRef) -> Self {
        self.target_struct_field = build_target_struct_field(schema.as_ref());
        self.cached_schema = Some(schema);
        self
    }

    /// Returns the Arrow `SchemaRef` once observed or configured via [`Self::with_schema`].
    #[must_use]
    pub fn schema(&self) -> Option<&SchemaRef> {
        self.cached_schema.as_ref()
    }

    /// Returns the shared [`Scan`].
    #[must_use]
    pub fn scan(&self) -> &Arc<Scan> {
        &self.scan
    }

    /// Returns the shared [`SharedIoPump`].
    #[must_use]
    pub fn pump(&self) -> &Arc<SharedIoPump> {
        &self.pump
    }

    /// Returns a live [`HostScanTelemetry`] snapshot aggregated across all partitions of `scan`.
    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        self.scan.telemetry()
    }

    /// Returns a live [`IoPumpMetrics`] snapshot from the shared I/O pump.
    #[must_use]
    pub fn pump_metrics(&self) -> IoPumpMetrics {
        self.pump.metrics()
    }

    fn finish_batch(&mut self, arr: ArrayRef) -> VortexResult<RecordBatch> {
        let res = array_to_record_batch_with_target(
            arr,
            self.target_struct_field.as_deref(),
            self.cached_schema.as_ref(),
            &self.export_opts,
            &mut self.exec_ctx,
        );
        if let Ok(rb) = &res
            && self.cached_schema.is_none()
        {
            self.cached_schema = Some(rb.schema());
        }
        if res.is_ok() {
            if self.yield_interval.is_zero() {
                self.yield_next = true;
            } else {
                self.batches_since_yield_check += 1;
                if self.batches_since_yield_check >= YIELD_CHECK_BATCH_STRIDE {
                    self.batches_since_yield_check = 0;
                    let now = Instant::now();
                    match self.last_yield {
                        Some(t) if now.duration_since(t) >= self.yield_interval => {
                            self.yield_next = true;
                        }
                        None => {
                            self.last_yield = Some(now);
                        }
                        Some(_) => {}
                    }
                }
            }
        }
        res
    }

    fn flush_pending(&mut self) -> Option<VortexResult<RecordBatch>> {
        if self.pending_batches.is_empty() {
            return None;
        }
        self.pending_rows = 0;
        let arr = if self.pending_batches.len() == 1 {
            self.pending_batches.pop()?
        } else {
            let batches = std::mem::take(&mut self.pending_batches);
            let dtype = batches[0].dtype().clone();
            match ChunkedArray::try_new(batches, dtype) {
                Ok(chunked) => chunked.into_array(),
                Err(e) => return Some(Err(e)),
            }
        };
        Some(self.finish_batch(arr))
    }
}

struct PumpExecutor<'a> {
    pump: &'a Arc<SharedIoPump>,
    session_id: crate::io::SessionId,
}

impl WorkerExecutor for PumpExecutor<'_> {
    #[inline]
    fn kick_io(&mut self) {
        self.pump.kick_for_session(self.session_id);
    }
}

impl PartitionStream {
    /// Drives this partition's worker to its next raw decoded Vortex `ArrayRef` batch,
    /// bypassing Arrow `RecordBatch` conversion so fused dictionary-aware operators can
    /// consume `DictArray` / `PrimitiveArray` / `StructArray` chunks with zero copies.
    pub fn poll_next_vortex(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<VortexResult<vortex_array::ArrayRef>>> {
        self.parked_registration = None;
        if matches!(self.state, PartitionState::Finished) {
            return Poll::Ready(None);
        }
        if self.yield_next {
            self.yield_next = false;
            self.last_yield = Some(Instant::now());
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        loop {
            let PartitionState::Active(ref mut worker) = self.state else {
                return Poll::Ready(None);
            };

            let mut exec = PumpExecutor {
                pump: &self.pump,
                session_id: worker.session_id(),
            };
            match worker.drive(&mut self.exec_ctx, &mut exec) {
                Ok(DriveStep::Batch(arr)) => {
                    if arr.is_empty() {
                        continue;
                    }
                    self.yield_next = self
                        .last_yield
                        .is_none_or(|t| t.elapsed() >= self.yield_interval);
                    return Poll::Ready(Some(Ok(arr)));
                }
                Ok(DriveStep::Blocked(waiter)) => {
                    self.pump.kick();
                    match waiter.register_scoped(cx.waker().clone()) {
                        None => continue,
                        Some(reg) => {
                            self.parked_registration = Some(reg);
                            return Poll::Pending;
                        }
                    }
                }
                Ok(DriveStep::Done) => {
                    self.state = PartitionState::Finished;
                    self.lease.mark_completed_cleanly();
                    self.lease.release();
                    if let Some(sl) = &mut self.stream_lease {
                        sl.mark_completed_cleanly();
                        sl.release();
                    }
                    return Poll::Ready(None);
                }
                Err(e) => {
                    self.state = PartitionState::Finished;
                    self.scan.cancel();
                    self.lease.release();
                    if let Some(sl) = &mut self.stream_lease {
                        sl.release();
                    }
                    return Poll::Ready(Some(Err(e)));
                }
            }
        }
    }

    /// Awaits the next raw decoded Vortex `ArrayRef` batch from this partition.
    pub async fn next_vortex(&mut self) -> Option<VortexResult<vortex_array::ArrayRef>> {
        std::future::poll_fn(|cx| self.poll_next_vortex(cx)).await
    }
}

impl Stream for PartitionStream {
    type Item = VortexResult<RecordBatch>;

    /// Drives this partition's worker to its next batch.
    ///
    /// With a synchronous driver the worker reads inline and is almost never `Pending`, and a
    /// host operator such as a partial aggregate polls its input until it is exhausted, so a
    /// partition could run its whole share of the scan in one poll. On Tokio that starves any
    /// task parked in the same thread's LIFO slot, which other threads cannot steal: sibling
    /// partitions woken by a shared initializer then start only after the scan is over, and the
    /// running partitions do all the work. The stream therefore yields once on its first poll, and
    /// after a batch whenever the yield interval has passed since its last yield, so no poll runs
    /// much longer than the interval plus one batch.
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        this.parked_registration = None;
        if matches!(this.state, PartitionState::Finished) {
            return Poll::Ready(None);
        }
        if this.yield_next {
            this.yield_next = false;
            this.batches_since_yield_check = 0;
            this.last_yield = Some(Instant::now());
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        loop {
            let PartitionState::Active(ref mut worker) = this.state else {
                return Poll::Ready(None);
            };

            let mut exec = PumpExecutor {
                pump: &this.pump,
                session_id: worker.session_id(),
            };
            match worker.drive(&mut this.exec_ctx, &mut exec) {
                Ok(DriveStep::Batch(arr)) => {
                    if arr.is_empty() {
                        continue;
                    }
                    if this.pending_batches.is_empty()
                        && (this.target_batch_rows <= 1 || arr.len() >= this.target_batch_rows)
                    {
                        return Poll::Ready(Some(this.finish_batch(arr)));
                    }
                    this.pending_rows += arr.len();
                    this.pending_batches.push(arr);
                    if (this.pending_rows >= this.target_batch_rows
                        || this.yield_interval.is_zero())
                        && let Some(res) = this.flush_pending()
                    {
                        return Poll::Ready(Some(res));
                    }
                    if !this.yield_interval.is_zero() {
                        this.batches_since_yield_check =
                            this.batches_since_yield_check.wrapping_add(1);
                        if this.batches_since_yield_check >= YIELD_CHECK_BATCH_STRIDE {
                            this.batches_since_yield_check = 0;
                            if let Some(last) = this.last_yield
                                && last.elapsed() >= this.yield_interval
                            {
                                if let Some(res) = this.flush_pending() {
                                    this.yield_next = true;
                                    return Poll::Ready(Some(res));
                                }
                                this.last_yield = Some(Instant::now());
                                cx.waker().wake_by_ref();
                                return Poll::Pending;
                            }
                        }
                    }
                }
                Ok(DriveStep::Blocked(waiter)) => {
                    this.pump.kick_for_session(worker.session_id());
                    match waiter.register_scoped(cx.waker().clone()) {
                        None => continue,
                        Some(reg) => {
                            this.parked_registration = Some(reg);
                            if this.pending_rows >= PENDING_FLUSH_MIN_ROWS
                                && let Some(res) = this.flush_pending()
                            {
                                return Poll::Ready(Some(res));
                            }
                            return Poll::Pending;
                        }
                    }
                }
                Ok(DriveStep::Done) => {
                    this.state = PartitionState::Finished;
                    this.lease.mark_completed_cleanly();
                    this.lease.release();
                    if let Some(sl) = &mut this.stream_lease {
                        sl.mark_completed_cleanly();
                        sl.release();
                    }
                    if let Some(res) = this.flush_pending() {
                        return Poll::Ready(Some(res));
                    }
                    return Poll::Ready(None);
                }
                Err(e) => {
                    this.pending_batches.clear();
                    this.pending_rows = 0;
                    this.state = PartitionState::Finished;
                    this.scan.cancel();
                    this.lease.release();
                    if let Some(sl) = &mut this.stream_lease {
                        sl.release();
                    }
                    return Poll::Ready(Some(Err(e)));
                }
            }
        }
    }
}

impl Drop for PartitionStream {
    fn drop(&mut self) {
        // Drop any parked waker registration and our `Worker` FIRST so held `SpanGuard` /
        // `PendingIo` / `SegmentPermit`s release before releasing the stream and pump leases.
        self.parked_registration = None;
        self.state = PartitionState::Finished;
        self.lease.release();
        if let Some(sl) = &mut self.stream_lease {
            sl.release();
        }
    }
}
