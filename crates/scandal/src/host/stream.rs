//! Async `RecordBatchStream` (`futures::Stream<Item = VortexResult<RecordBatch>>` — DataFusion
//! `SendableRecordBatchStream` shape) over any heterogeneous `scandal::Scan`.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::{Field, Schema, SchemaRef};
use futures::Stream;
use futures::future::BoxFuture;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowExportOptions, CompactBuffers, ExecuteArrowExt};
use vortex_error::VortexResult;

use crate::scan::{DriveStep, InlineExecutor, Scan, Worker};
use crate::sync::Waiter;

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

enum WorkerSlot {
    Active(Box<Worker>),
    Done,
}

enum IoPumpState {
    Idle,
    WaitingForDemand(Waiter),
    InFlight(BoxFuture<'static, usize>),
}

/// Async pull stream yielding Arrow `RecordBatch`es from a multi-format `scandal::Scan`
/// (DataFusion `ExecutionPlan::execute -> SendableRecordBatchStream` reference shape).
///
/// # Async `IoScheduler` Ownership Contract
///
/// When driving asynchronous object storage (e.g. [`super::ObjectStoreDriver`] on S3/GCS/Azure)
/// without an external background I/O pump task, construct **one `RecordBatchStream` per
/// [`crate::io::IoScheduler`]** (passing `num_workers = N` to [`Self::new`]) rather than multiple
/// `RecordBatchStream` instances sharing the same `IoScheduler`.
///
/// Each `RecordBatchStream` owns its in-flight `HostIoDriver::drive_async` future and drops it on
/// completion or early `LIMIT` cancellation; if two async streams share one `IoScheduler`, one
/// stream finishing early and dropping the in-flight wave could cancel `PhysicalRead`s popped via
/// `take_reads` on behalf of the sibling stream. (Synchronous drivers whose `drive_async` resolves
/// immediately in `Poll::Ready` never park in-flight I/O and are unaffected.)
pub struct RecordBatchStream {
    scan: Arc<Scan>,
    workers: Vec<WorkerSlot>,
    pending_waiters: Vec<Waiter>,
    io_pump: IoPumpState,
    rr_cursor: usize,
    io_driver: Arc<dyn HostIoDriver>,
    export_opts: ArrowExportOptions,
    exec_ctx: ExecutionCtx,
    cached_schema: Option<SchemaRef>,
}

impl fmt::Debug for RecordBatchStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecordBatchStream")
            .field("num_workers", &self.workers.len())
            .field("finished", &self.workers.is_empty())
            .finish_non_exhaustive()
    }
}

impl RecordBatchStream {
    /// Creates an async `RecordBatchStream` driving `num_workers` over `scan` and `io_driver`.
    ///
    /// For asynchronous object-store drivers (see [`RecordBatchStream`] type docs), prefer one
    /// `RecordBatchStream` per [`crate::io::IoScheduler`] with `num_workers` set to desired
    /// scan parallelism.
    #[must_use]
    pub fn new(scan: Arc<Scan>, num_workers: usize, io_driver: Arc<dyn HostIoDriver>) -> Self {
        let n = num_workers.max(1);
        let workers = (0..n)
            .map(|_| WorkerSlot::Active(Box::new(scan.worker())))
            .collect();
        let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
        let exec_ctx = ExecutionCtx::new(scan.session().clone());
        Self {
            scan,
            workers,
            pending_waiters: Vec::with_capacity(n),
            io_pump: IoPumpState::Idle,
            rr_cursor: 0,
            io_driver,
            export_opts,
            exec_ctx,
            cached_schema: None,
        }
    }

    /// Returns the shared `Scan`.
    #[must_use]
    pub fn scan(&self) -> &Arc<Scan> {
        &self.scan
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
}

impl Stream for RecordBatchStream {
    type Item = VortexResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.workers.is_empty() {
            return Poll::Ready(None);
        }

        loop {
            // 1. Poll any in-flight async I/O batch first.
            if let IoPumpState::InFlight(mut fut) =
                std::mem::replace(&mut this.io_pump, IoPumpState::Idle)
            {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(_) => {}
                    Poll::Pending => {
                        this.io_pump = IoPumpState::InFlight(fut);
                    }
                }
            }

            // 2. Step workers round-robin to advance scouts, leases, and ordered batches.
            let num_w = this.workers.len();
            let mut saw_yield = false;
            this.pending_waiters.clear();

            for offset in 0..num_w {
                let idx = (this.rr_cursor + offset) % num_w;
                let WorkerSlot::Active(ref mut worker) = this.workers[idx] else {
                    continue;
                };
                match worker.drive(&mut this.exec_ctx, &mut InlineExecutor) {
                    Ok(DriveStep::Batch(arr)) => {
                        this.rr_cursor = (idx + 1) % num_w;
                        if arr.is_empty() {
                            saw_yield = true;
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
                        this.pending_waiters.push(waiter);
                    }
                    Ok(DriveStep::Done) => {
                        this.workers[idx] = WorkerSlot::Done;
                    }
                    Err(e) => {
                        this.scan.cancel();
                        this.io_pump = IoPumpState::Idle;
                        this.workers.clear();
                        this.pending_waiters.clear();
                        return Poll::Ready(Some(Err(e)));
                    }
                }
            }

            if this
                .workers
                .iter()
                .all(|slot| matches!(slot, WorkerSlot::Done))
            {
                this.io_pump = IoPumpState::Idle;
                this.workers.clear();
                this.pending_waiters.clear();
                return Poll::Ready(None);
            }

            // Pure local state-machine transition with zero blocked workers: step immediately
            // without allocating `Box::pin(drive_async)`!
            if saw_yield && this.pending_waiters.is_empty() {
                continue;
            }

            // 3. Kick off a new async I/O wave only when no wave is running AND the scheduler's
            //    formable-demand epoch may have advanced since the last empty drain.
            let should_drive = match &this.io_pump {
                IoPumpState::Idle => true,
                IoPumpState::WaitingForDemand(w) => w.has_advanced(),
                IoPumpState::InFlight(_) => false,
            };
            if should_drive {
                let pre_drive_waiter = this.scan.scheduler().driver_waiter();
                let driver = Arc::clone(&this.io_driver);
                let sched = Arc::clone(this.scan.scheduler());
                let mut fut: BoxFuture<'static, usize> =
                    Box::pin(async move { driver.drive_async(&sched, 64).await });
                match fut.as_mut().poll(cx) {
                    Poll::Ready(completed) => {
                        if completed > 0 {
                            this.io_pump = IoPumpState::Idle;
                            continue;
                        }
                        this.io_pump = IoPumpState::WaitingForDemand(pre_drive_waiter);
                    }
                    Poll::Pending => {
                        this.io_pump = IoPumpState::InFlight(fut);
                    }
                }
            }

            if saw_yield {
                continue;
            }

            // 4. Register waker on all blocked `Waiter`s (plus `WaitingForDemand` if parked);
            //    retry immediately if any epoch advanced.
            let mut any_advanced = false;
            for w in &this.pending_waiters {
                if w.register(cx.waker().clone()) {
                    any_advanced = true;
                }
            }
            if let IoPumpState::WaitingForDemand(dw) = &this.io_pump
                && dw.register(cx.waker().clone())
            {
                this.io_pump = IoPumpState::Idle;
                any_advanced = true;
            }
            if any_advanced {
                continue;
            }
            return Poll::Pending;
        }
    }
}

impl Drop for RecordBatchStream {
    fn drop(&mut self) {
        if !self.workers.is_empty() {
            self.scan.cancel();
        }
        self.io_pump = IoPumpState::Idle;
        self.workers.clear();
    }
}
