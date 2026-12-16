//! Synchronous pull-based `SyncArrayScanner` (`next_array(&mut self) -> VortexResult<Option<ArrayRef>>` —
//! DuckDB `TableFunction` / ClickHouse `ISource` shape) with explicit worker pool & bounded memory.

use std::fmt;
use std::sync::Arc;
use std::task::{Wake, Waker};
use std::thread::{self, Thread, ThreadId};
use std::time::Duration;

use smallvec::SmallVec;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail};

use crate::scan::{InlineExecutor, Scan, ScanWorker, ScanWorkerProgress};
use crate::sync::Waiter;

use super::io_driver::HostIoDriver;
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
    Active(Box<ScanWorker>),
    Done,
}

/// Synchronous pull-based scanner yielding Vortex `ArrayRef`s over an explicit worker pool
/// with bounded memory (`SegmentBudget` + `IoScheduler`).
pub struct SyncArrayScanner {
    scan: Arc<Scan>,
    workers: Vec<WorkerSlot>,
    pending_waiters: Vec<Waiter>,
    cached_waker: Option<(ThreadId, Waker)>,
    rr_cursor: usize,
    io_driver: Arc<dyn HostIoDriver>,
    exec_ctx: ExecutionCtx,
}

impl fmt::Debug for SyncArrayScanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncArrayScanner")
            .field("num_workers", &self.workers.len())
            .field("finished", &self.workers.is_empty())
            .finish_non_exhaustive()
    }
}

impl SyncArrayScanner {
    /// Creates a `SyncArrayScanner` with `num_workers` workers sharing `scan`'s frontier and memory budget.
    /// Rejects worker-local accumulators and drivers requiring a separate async
    /// pump before registering workers.
    pub fn try_new(
        scan: Arc<Scan>,
        num_workers: usize,
        io_driver: Arc<dyn HostIoDriver>,
    ) -> VortexResult<Self> {
        if scan.retains_accumulators() {
            vortex_bail!("Worker accumulators do not produce array batches");
        }
        io_driver.validate_scheduler(scan.scheduler())?;
        if !io_driver.supports_blocking() {
            vortex_bail!("SyncArrayScanner requires a blocking I/O driver");
        }
        // Reserve this host's place until its workers have all registered.
        // Other hosts can still have live or unstarted consumers at Drop.
        let _resume_lease = scan.acquire_lease();
        let n = num_workers.max(1);
        let workers = (0..n)
            .map(|_| WorkerSlot::Active(Box::new(scan.worker())))
            .collect();
        let exec_ctx = ExecutionCtx::new(scan.session().clone());
        Ok(Self {
            scan,
            workers,
            pending_waiters: Vec::with_capacity(n),
            cached_waker: None,
            rr_cursor: 0,
            io_driver,
            exec_ctx,
        })
    }

    /// Returns the shared `Scan`.
    #[must_use]
    pub fn scan(&self) -> &Arc<Scan> {
        &self.scan
    }

    /// Returns a live [`HostScanTelemetry`] snapshot across all workers of this scanner.
    #[must_use]
    pub fn telemetry(&self) -> HostScanTelemetry {
        self.scan.telemetry()
    }

    /// Pulls the next non-empty Vortex `ArrayRef`, or `Ok(None)` when the scan is exhausted / `LIMIT`-reached.
    pub fn next_array(&mut self) -> VortexResult<Option<ArrayRef>> {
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
                    Ok(ScanWorkerProgress::Compute(_)) => unreachable!("drive executes inline"),
                    Ok(ScanWorkerProgress::Batch(arr)) => {
                        self.rr_cursor = (idx + 1) % num_w;
                        if arr.is_empty() {
                            saw_yield = true;
                            continue;
                        }
                        for slot in &mut self.workers {
                            if let WorkerSlot::Active(worker) = slot {
                                worker.pause();
                            }
                        }
                        self.pending_waiters.clear();
                        return Ok(Some(arr));
                    }
                    Ok(ScanWorkerProgress::Yield) => saw_yield = true,
                    Ok(ScanWorkerProgress::Blocked(waiter)) => {
                        self.pending_waiters.push(waiter);
                    }
                    Ok(ScanWorkerProgress::Done) => {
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

            // A scanner may move to a different thread and routers may
            // acquire asynchronous routes between calls.
            if !self.io_driver.supports_blocking() {
                vortex_bail!("I/O driver can no longer make blocking progress");
            }
            let completed = self.io_driver.drive_sync(self.scan.scheduler(), 64)?;
            if completed > 0 || saw_yield {
                continue;
            }

            // Lazily initialize and cache the calling thread's `Waker` (updating only if migrated
            // across threads), registering on blocked `Waiter`s with zero spin or per-batch allocs.
            let cur_tid = thread::current().id();
            let unpark_waker = match &self.cached_waker {
                Some((tid, w)) if *tid == cur_tid => w,
                _ => {
                    let w = Waker::from(Arc::new(ThreadParkWaker(thread::current())));
                    &self.cached_waker.insert((cur_tid, w)).1
                }
            };

            let registrations: Option<SmallVec<[_; 8]>> = self
                .pending_waiters
                .iter()
                .map(|waiter| waiter.register_scoped(unpark_waker.clone()))
                .collect();
            if registrations.is_some() && !self.pending_waiters.is_empty() {
                thread::park_timeout(Duration::from_millis(1));
            }
        }
    }
}
