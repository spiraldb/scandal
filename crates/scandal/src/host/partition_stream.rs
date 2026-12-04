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
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::Stream;
use vortex_array::ExecutionCtx;
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_error::VortexResult;

use crate::scan::{Progress, Scan, Worker};

use super::dynamic_filter::DynamicFilter;
use super::shared_pump::{IoPumpMetrics, PartitionLease, SharedIoPump};
use super::stream::array_to_record_batch;
use super::telemetry::HostScanTelemetry;

/// Optional lightweight callback invoked on each `PartitionStream::poll_next` so host engines
/// (e.g. DataFusion 56 `DynamicFilterPhysicalExpr`) can synchronize HashJoin build bounds into
/// `scandal`'s lock-free [`DynamicFilter`] mid-flight.
pub type DynamicFilterSyncHook = Arc<dyn Fn(&DynamicFilter) + Send + Sync>;

/// Per-partition async `RecordBatch` stream sharing a common `Arc<Scan>` and `Arc<SharedIoPump>`.
pub struct PartitionStream {
    scan: Arc<Scan>,
    pump: Arc<SharedIoPump>,
    lease: PartitionLease,
    worker: Option<Worker>,
    on_poll_hook: Option<DynamicFilterSyncHook>,
    export_opts: ArrowExportOptions,
    exec_ctx: ExecutionCtx,
    cached_schema: Option<SchemaRef>,
    started_at: Instant,
    finished: bool,
}

impl fmt::Debug for PartitionStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionStream")
            .field("finished", &self.finished)
            .field("has_hook", &self.on_poll_hook.is_some())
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
        let exec_ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        Self {
            scan,
            pump,
            lease,
            worker: Some(worker),
            on_poll_hook: None,
            export_opts,
            exec_ctx,
            cached_schema: None,
            started_at: Instant::now(),
            finished: false,
        }
    }

    /// Pre-populates the partition stream's Arrow `SchemaRef` (matching DataFusion `RecordBatchStream::schema()`).
    #[must_use]
    pub fn with_schema(mut self, schema: SchemaRef) -> Self {
        self.cached_schema = Some(schema);
        self
    }

    /// Attaches a lightweight `on_poll` synchronization hook called before stepping the worker
    /// (e.g., polling DataFusion 56's `DynamicFilterPhysicalExpr` generation and updating [`DynamicFilter`]).
    #[must_use]
    pub fn with_on_poll_hook(mut self, hook: DynamicFilterSyncHook) -> Self {
        self.on_poll_hook = Some(hook);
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

    /// Returns the shared runtime [`DynamicFilter`] handle.
    #[must_use]
    pub fn dynamic_filter(&self) -> &Arc<DynamicFilter> {
        self.scan.runtime_filter()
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

impl Stream for PartitionStream {
    type Item = VortexResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.finished {
            return Poll::Ready(None);
        }

        if let Some(ref hook) = this.on_poll_hook {
            hook(this.scan.runtime_filter());
        }

        loop {
            let Some(ref mut worker) = this.worker else {
                this.finished = true;
                this.lease.mark_completed_cleanly();
                this.lease.release();
                return Poll::Ready(None);
            };

            let now_ns = u64::try_from(this.started_at.elapsed().as_nanos()).unwrap_or(u64::MAX);
            match worker.step(now_ns) {
                Ok(Progress::Batch(arr)) => {
                    if arr.is_empty() {
                        continue;
                    }
                    let res = array_to_record_batch(arr, &this.export_opts, &mut this.exec_ctx);
                    if let Ok(ref rb) = res
                        && this.cached_schema.is_none()
                    {
                        this.cached_schema = Some(rb.schema());
                    }
                    return Poll::Ready(Some(res));
                }
                Ok(Progress::Yield) => {
                    continue;
                }
                Ok(Progress::Blocked(waiter)) => {
                    // Kick the shared pump first (for synchronous drivers in `SharedRuntime` mode,
                    // `kick()` completes `PhysicalRead`s inline so `waiter.register(...)` immediately
                    // observes the advanced epoch and loops with zero task suspension!).
                    this.pump.kick();
                    if waiter.register(cx.waker().clone()) {
                        continue;
                    }
                    return Poll::Pending;
                }
                Ok(Progress::Done) => {
                    this.worker = None;
                    this.finished = true;
                    this.lease.mark_completed_cleanly();
                    this.lease.release();
                    return Poll::Ready(None);
                }
                Err(e) => {
                    this.worker = None;
                    this.finished = true;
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
        self.worker = None;
        self.lease.release();
    }
}
