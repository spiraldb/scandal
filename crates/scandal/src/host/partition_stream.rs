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

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::Stream;
use vortex_array::ExecutionCtx;
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_error::VortexResult;

use crate::scan::{DriveStep, Scan, Worker, WorkerExecutor};

use super::shared_pump::{IoPumpMetrics, PartitionLease, SharedIoPump};
use super::stream::array_to_record_batch;
use super::telemetry::HostScanTelemetry;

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
    state: PartitionState,
    export_opts: ArrowExportOptions,
    exec_ctx: ExecutionCtx,
    cached_schema: Option<SchemaRef>,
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
        Self {
            scan,
            pump,
            lease,
            state: PartitionState::Active(Box::new(worker)),
            export_opts,
            exec_ctx,
            cached_schema: None,
        }
    }

    /// Pre-populates the partition stream's Arrow `SchemaRef` (matching DataFusion `RecordBatchStream::schema()`).
    #[must_use]
    pub fn with_schema(mut self, schema: SchemaRef) -> Self {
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
}

struct PumpExecutor<'a>(&'a Arc<SharedIoPump>);

impl WorkerExecutor for PumpExecutor<'_> {
    #[inline]
    fn kick_io(&mut self) {
        self.0.kick();
    }
}

impl Stream for PartitionStream {
    type Item = VortexResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if matches!(this.state, PartitionState::Finished) {
            return Poll::Ready(None);
        }

        loop {
            let PartitionState::Active(ref mut worker) = this.state else {
                return Poll::Ready(None);
            };

            let mut exec = PumpExecutor(&this.pump);
            match worker.drive(&mut this.exec_ctx, &mut exec) {
                Ok(DriveStep::Batch(arr)) => {
                    if arr.is_empty() {
                        continue;
                    }
                    let res = array_to_record_batch(arr, &this.export_opts, &mut this.exec_ctx);
                    if let Ok(rb) = &res
                        && this.cached_schema.is_none()
                    {
                        this.cached_schema = Some(rb.schema());
                    }
                    return Poll::Ready(Some(res));
                }
                Ok(DriveStep::Blocked(waiter)) => {
                    this.pump.kick();
                    if waiter.register(cx.waker().clone()) {
                        continue;
                    }
                    return Poll::Pending;
                }
                Ok(DriveStep::Done) => {
                    this.state = PartitionState::Finished;
                    this.lease.mark_completed_cleanly();
                    this.lease.release();
                    return Poll::Ready(None);
                }
                Err(e) => {
                    this.state = PartitionState::Finished;
                    this.scan.cancel();
                    this.lease.release();
                    return Poll::Ready(Some(Err(e)));
                }
            }
        }
    }
}

impl Drop for PartitionStream {
    fn drop(&mut self) {
        // Drop our `Worker` FIRST so its held `SpanGuard` / `PendingIo` / `SegmentPermit`s release
        // immediately before releasing the `PartitionLease`.
        self.state = PartitionState::Finished;
        self.lease.release();
    }
}
