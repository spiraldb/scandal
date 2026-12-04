//! Async `RecordBatchStream` (`futures::Stream<Item = VortexResult<RecordBatch>>` — DataFusion
//! `SendableRecordBatchStream` shape) over any heterogeneous `scandal::Scan`.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::{Field, Schema, SchemaRef};
use futures::Stream;
use futures::future::BoxFuture;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowExportOptions, CompactBuffers, ExecuteArrowExt};
use vortex_error::VortexResult;

use crate::scan::{Progress, Scan, Worker};
use crate::sync::Waiter;

use super::dynamic_filter::DynamicFilter;
use super::io_driver::HostIoDriver;
use super::telemetry::HostScanTelemetry;

/// Converts a decoded Vortex `ArrayRef` batch into an Arrow 60 `RecordBatch` (zero-copy buffer views).
pub(crate) fn array_to_record_batch(
    arr: ArrayRef,
    export_opts: &ArrowExportOptions,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<RecordBatch> {
    let is_struct = arr.dtype().is_struct();
    let arrow_arr = arr.execute_arrow_with_options(None, export_opts, exec_ctx)?;
    if is_struct {
        Ok(RecordBatch::from(arrow_arr.as_struct().clone()))
    } else {
        let field = Field::new(
            "value",
            arrow_arr.data_type().clone(),
            arrow_arr.is_nullable(),
        );
        let schema = Arc::new(Schema::new(vec![field]));
        RecordBatch::try_new(schema, vec![arrow_arr])
            .map_err(|e| vortex_error::vortex_err!("Arrow RecordBatch construction failed: {e}"))
    }
}

/// Async pull stream yielding Arrow `RecordBatch`es from a multi-format `scandal::Scan`
/// (DataFusion `ExecutionPlan::execute -> SendableRecordBatchStream` reference shape).
pub struct RecordBatchStream {
    scan: Arc<Scan>,
    workers: Vec<Worker>,
    worker_done: Vec<bool>,
    rr_cursor: usize,
    io_driver: Arc<dyn HostIoDriver>,
    inflight_io: Option<BoxFuture<'static, usize>>,
    export_opts: ArrowExportOptions,
    exec_ctx: ExecutionCtx,
    cached_schema: Option<SchemaRef>,
    started_at: Instant,
    finished: bool,
}

impl fmt::Debug for RecordBatchStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecordBatchStream")
            .field("num_workers", &self.workers.len())
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl RecordBatchStream {
    /// Creates an async `RecordBatchStream` driving `num_workers` over `scan` and `io_driver`.
    #[must_use]
    pub fn new(scan: Arc<Scan>, num_workers: usize, io_driver: Arc<dyn HostIoDriver>) -> Self {
        let n = num_workers.max(1);
        let workers = (0..n).map(|_| scan.worker()).collect();
        let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
        let exec_ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        Self {
            scan,
            workers,
            worker_done: vec![false; n],
            rr_cursor: 0,
            io_driver,
            inflight_io: None,
            export_opts,
            exec_ctx,
            cached_schema: None,
            started_at: Instant::now(),
            finished: false,
        }
    }

    /// Returns the shared `Scan`.
    #[must_use]
    pub fn scan(&self) -> &Arc<Scan> {
        &self.scan
    }

    /// Returns the runtime [`DynamicFilter`] handle for mid-scan HashJoin pushdown.
    #[must_use]
    pub fn dynamic_filter(&self) -> &Arc<DynamicFilter> {
        self.scan.runtime_filter()
    }

    /// Returns the Arrow `SchemaRef` once observed (or configured via [`Self::with_schema`]).
    #[must_use]
    pub fn schema(&self) -> Option<&SchemaRef> {
        self.cached_schema.as_ref()
    }

    /// Pre-populates the stream's Arrow `SchemaRef` (matching DataFusion's pre-execution schema contract).
    #[must_use]
    pub fn with_schema(mut self, schema: SchemaRef) -> Self {
        self.cached_schema = Some(schema);
        self
    }

    /// Returns a live [`HostScanTelemetry`] snapshot across all workers of this stream.
    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        self.scan.telemetry()
    }

    fn elapsed_ns(&self) -> u64 {
        u64::try_from(self.started_at.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }
}

impl Stream for RecordBatchStream {
    type Item = VortexResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.finished {
            return Poll::Ready(None);
        }

        loop {
            // 1. Poll any in-flight async I/O batch first.
            if let Some(mut fut) = this.inflight_io.take() {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(_) => {}
                    Poll::Pending => {
                        this.inflight_io = Some(fut);
                    }
                }
            }

            // 2. Step workers round-robin to advance scouts, leases, and ordered batches.
            let num_w = this.workers.len();
            let mut saw_yield = false;
            let mut pending_waiters: Vec<Waiter> = Vec::new();

            for offset in 0..num_w {
                let idx = (this.rr_cursor + offset) % num_w;
                if this.worker_done[idx] {
                    continue;
                }
                let now_ns =
                    u64::try_from(this.started_at.elapsed().as_nanos()).unwrap_or(u64::MAX);
                match this.workers[idx].step(now_ns) {
                    Ok(Progress::Batch(arr)) => {
                        this.rr_cursor = (idx + 1) % num_w;
                        if arr.is_empty() {
                            saw_yield = true;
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
                        saw_yield = true;
                    }
                    Ok(Progress::Blocked(waiter)) => {
                        pending_waiters.push(waiter);
                    }
                    Ok(Progress::Done) => {
                        this.worker_done[idx] = true;
                    }
                    Err(e) => {
                        this.finished = true;
                        this.scan.cancel();
                        this.workers.clear();
                        return Poll::Ready(Some(Err(e)));
                    }
                }
            }

            if this.worker_done.iter().all(|&d| d) {
                this.finished = true;
                this.inflight_io = None;
                this.workers.clear();
                return Poll::Ready(None);
            }

            // 3. Kick off a new async I/O wave if no wave is currently running.
            if this.inflight_io.is_none() {
                let driver = Arc::clone(&this.io_driver);
                let sched = Arc::clone(this.scan.scheduler());
                let mut fut: BoxFuture<'static, usize> =
                    Box::pin(async move { driver.drive_async(&sched, 64).await });
                match fut.as_mut().poll(cx) {
                    Poll::Ready(completed) => {
                        if completed > 0 {
                            continue;
                        }
                    }
                    Poll::Pending => {
                        this.inflight_io = Some(fut);
                    }
                }
            }

            if saw_yield {
                continue;
            }

            // 4. Register waker on all blocked `Waiter`s; retry immediately if any epoch advanced.
            let mut any_advanced = false;
            for w in &pending_waiters {
                if w.register(cx.waker().clone()) {
                    any_advanced = true;
                }
            }
            if any_advanced {
                continue;
            }
            let _ = this.elapsed_ns();
            return Poll::Pending;
        }
    }
}

impl Drop for RecordBatchStream {
    fn drop(&mut self) {
        if !self.finished {
            self.scan.cancel();
        }
        self.inflight_io = None;
        self.workers.clear();
    }
}
