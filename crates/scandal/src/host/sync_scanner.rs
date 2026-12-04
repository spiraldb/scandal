//! Synchronous pull-based `SyncPullScanner` (`next_batch(&mut self) -> VortexResult<Option<RecordBatch>>` —
//! DuckDB `TableFunction` / ClickHouse `ISource` shape) with explicit worker pool & bounded memory.

use std::fmt;
use std::sync::Arc;
use std::task::{Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use vortex_array::ExecutionCtx;
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_error::VortexResult;

use crate::scan::{Progress, Scan, Worker};
use crate::sync::Waiter;

use super::dynamic_filter::DynamicFilter;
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

/// Synchronous pull-based scanner yielding Arrow `RecordBatch`es over an explicit worker pool
/// with bounded memory (`SegmentBudget` + `IoScheduler`).
pub struct SyncPullScanner {
    scan: Arc<Scan>,
    workers: Vec<Worker>,
    worker_done: Vec<bool>,
    rr_cursor: usize,
    io_driver: Arc<dyn HostIoDriver>,
    export_opts: ArrowExportOptions,
    exec_ctx: ExecutionCtx,
    cached_schema: Option<SchemaRef>,
    started_at: Instant,
    finished: bool,
}

impl fmt::Debug for SyncPullScanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncPullScanner")
            .field("num_workers", &self.workers.len())
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl SyncPullScanner {
    /// Creates a `SyncPullScanner` with `num_workers` workers sharing `scan`'s frontier and memory budget.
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
        if self.finished {
            return Ok(None);
        }
        let unpark_waker = Waker::from(Arc::new(ThreadParkWaker(std::thread::current())));

        loop {
            let num_w = self.workers.len();
            let mut saw_yield = false;
            let mut waiters: Vec<Waiter> = Vec::new();

            for offset in 0..num_w {
                let idx = (self.rr_cursor + offset) % num_w;
                if self.worker_done[idx] {
                    continue;
                }
                let now_ns =
                    u64::try_from(self.started_at.elapsed().as_nanos()).unwrap_or(u64::MAX);
                match self.workers[idx].step(now_ns) {
                    Ok(Progress::Batch(arr)) => {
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
                    Ok(Progress::Yield) => {
                        saw_yield = true;
                    }
                    Ok(Progress::Blocked(waiter)) => {
                        waiters.push(waiter);
                    }
                    Ok(Progress::Done) => {
                        self.worker_done[idx] = true;
                    }
                    Err(e) => {
                        self.finished = true;
                        self.scan.cancel();
                        self.workers.clear();
                        return Err(e);
                    }
                }
            }

            if self.worker_done.iter().all(|&d| d) {
                self.finished = true;
                self.workers.clear();
                return Ok(None);
            }

            let completed = self.io_driver.drive_sync(self.scan.scheduler(), 64);
            if completed > 0 || saw_yield {
                continue;
            }

            // Register thread-park waker on blocked `Waiter`s (`SegmentBudget` / external pump) with zero spin.
            let mut advanced = false;
            for w in &waiters {
                if w.register(unpark_waker.clone()) {
                    advanced = true;
                }
            }
            if !advanced && !waiters.is_empty() {
                std::thread::park_timeout(Duration::from_millis(1));
            }
        }
    }
}

impl Drop for SyncPullScanner {
    fn drop(&mut self) {
        if !self.finished {
            self.scan.cancel();
        }
        self.workers.clear();
    }
}
