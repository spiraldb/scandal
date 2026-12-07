//! Synchronous pull-based `SyncPullScanner` (`next_batch(&mut self) -> VortexResult<Option<RecordBatch>>` —
//! DuckDB `TableFunction` / ClickHouse `ISource` shape) with explicit worker pool & bounded memory.

use std::fmt;
use std::sync::Arc;
use std::task::{Wake, Waker};
use std::thread::{Thread, ThreadId};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use vortex_array::ExecutionCtx;
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_error::VortexResult;

use crate::scan::{DriveStep, InlineExecutor, Scan, Worker};
use crate::sync::Waiter;

use super::io_driver::HostIoDriver;
use super::stream::array_to_record_batch;
use super::telemetry::HostScanTelemetry;

struct ThreadParkWaker(Thread);

impl Wake for ThreadParkWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

enum WorkerSlot {
    Active(Box<Worker>),
    Done,
}

/// Synchronous pull-based scanner yielding Arrow `RecordBatch`es over an explicit worker pool
/// with bounded memory (`SegmentBudget` + `IoScheduler`).
pub struct SyncPullScanner {
    scan: Arc<Scan>,
    workers: Vec<WorkerSlot>,
    pending_waiters: Vec<Waiter>,
    cached_waker: Option<(ThreadId, Waker)>,
    rr_cursor: usize,
    io_driver: Arc<dyn HostIoDriver>,
    export_opts: ArrowExportOptions,
    exec_ctx: ExecutionCtx,
    cached_schema: Option<SchemaRef>,
}

impl fmt::Debug for SyncPullScanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncPullScanner")
            .field("num_workers", &self.workers.len())
            .field("finished", &self.workers.is_empty())
            .finish_non_exhaustive()
    }
}

impl SyncPullScanner {
    /// Creates a `SyncPullScanner` with `num_workers` workers sharing `scan`'s frontier and memory budget.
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
            cached_waker: None,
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

    /// Returns the observed (or pre-configured) Arrow `SchemaRef`.
    #[must_use]
    pub fn schema(&self) -> Option<&SchemaRef> {
        self.cached_schema.as_ref()
    }

    /// Pre-configures the Arrow `SchemaRef`.
    #[must_use]
    pub fn with_schema(mut self, schema: SchemaRef) -> Self {
        self.cached_schema = Some(schema);
        self
    }

    /// Returns a live [`HostScanTelemetry`] snapshot across all workers of this scanner.
    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        self.scan.telemetry()
    }

    /// Pulls the next non-empty Arrow `RecordBatch`, or `Ok(None)` when the scan is exhausted / `LIMIT`-reached.
    pub fn next_batch(&mut self) -> VortexResult<Option<RecordBatch>> {
        if self.workers.is_empty() {
            return Ok(None);
        }

        loop {
            let num_w = self.workers.len();
            let mut saw_yield = false;
            self.pending_waiters.clear();

            for offset in 0..num_w {
                let idx = (self.rr_cursor + offset) % num_w;
                let WorkerSlot::Active(ref mut worker) = self.workers[idx] else {
                    continue;
                };
                match worker.drive(&mut self.exec_ctx, &mut InlineExecutor) {
                    Ok(DriveStep::Batch(arr)) => {
                        self.rr_cursor = (idx + 1) % num_w;
                        if arr.is_empty() {
                            saw_yield = true;
                            continue;
                        }
                        let rb = array_to_record_batch(arr, &self.export_opts, &mut self.exec_ctx)?;
                        if self.cached_schema.is_none() {
                            self.cached_schema = Some(rb.schema());
                        }
                        return Ok(Some(rb));
                    }
                    Ok(DriveStep::Blocked(waiter)) => {
                        self.pending_waiters.push(waiter);
                    }
                    Ok(DriveStep::Done) => {
                        self.workers[idx] = WorkerSlot::Done;
                    }
                    Err(e) => {
                        self.scan.cancel();
                        self.workers.clear();
                        self.pending_waiters.clear();
                        return Err(e);
                    }
                }
            }

            if self
                .workers
                .iter()
                .all(|slot| matches!(slot, WorkerSlot::Done))
            {
                self.workers.clear();
                self.pending_waiters.clear();
                return Ok(None);
            }

            if saw_yield && self.pending_waiters.is_empty() {
                continue;
            }

            let completed = self.io_driver.drive_sync(self.scan.scheduler(), 64);
            if completed > 0 || saw_yield {
                continue;
            }

            // Lazily initialize and cache the calling thread's `Waker` (updating only if migrated
            // across threads), registering on blocked `Waiter`s with zero spin or per-batch allocs.
            let cur_tid = std::thread::current().id();
            let unpark_waker = match &self.cached_waker {
                Some((tid, w)) if *tid == cur_tid => w,
                _ => {
                    let w = Waker::from(Arc::new(ThreadParkWaker(std::thread::current())));
                    &self.cached_waker.insert((cur_tid, w)).1
                }
            };

            let mut advanced = false;
            for w in &self.pending_waiters {
                if w.register(unpark_waker.clone()) {
                    advanced = true;
                }
            }
            if !advanced && !self.pending_waiters.is_empty() {
                std::thread::park_timeout(Duration::from_millis(1));
            }
        }
    }
}

impl Drop for SyncPullScanner {
    fn drop(&mut self) {
        if !self.workers.is_empty() {
            self.scan.cancel();
        }
        self.workers.clear();
    }
}
