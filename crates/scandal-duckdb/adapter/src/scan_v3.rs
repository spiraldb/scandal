// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Drives a sans-IO V3 scan (`scandal`) for DuckDB on DuckDB's own `FileSystem` and
//! async task pool, reusing the crate's [`ArrayExporter`](crate::exporter::ArrayExporter),
//! [`ConversionCache`](crate::exporter::ConversionCache), filter/aggregate pushdown, and
//! multi-file locking.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use scandal::budget::SegmentBudget;
use scandal::io::IoLimits;
use scandal::operator::scan::AccumulatorSet;
use scandal::operator::scan::Scan;
use scandal::operator::scan::ScanLease;
use scandal::operator::scan::ScanWorker;
use vortex::array::ArrayRef;
use vortex::array::ExecutionCtx;
use vortex::error::VortexResult;

use crate::native_io::DuckDbIo;
use crate::native_io::Polled;
use crate::native_io::RegisteredObject;
use crate::native_io::Waiting;
use crate::native_io::WorkerWaitState;

/// A worker with a private execution context and DuckDB task subscription.
pub struct ScandalWorker {
    // Unsubscribe the host task before worker retirement wakes peers.
    wait_state: WorkerWaitState,
    worker: ScanWorker,
    exec_ctx: ExecutionCtx,
}

impl ScandalWorker {
    #[cfg(feature = "_test-harness")]
    pub fn worker_mut(&mut self) -> &mut ScanWorker {
        &mut self.worker
    }

    pub fn new(worker: ScanWorker, exec_ctx: ExecutionCtx) -> Self {
        Self {
            worker,
            exec_ctx,
            wait_state: WorkerWaitState::default(),
        }
    }

    pub fn next_array(
        &mut self,
        io: &DuckDbIo,
        waiting: Waiting<'_>,
    ) -> Polled<VortexResult<ArrayRef>> {
        io.step_worker(
            &mut self.worker,
            &mut self.exec_ctx,
            &mut self.wait_state,
            waiting,
        )
    }

    /// Takes this worker's accumulated `Emit::Aggregate` state when the scan finishes.
    pub fn take_accumulators(&mut self) -> VortexResult<AccumulatorSet> {
        self.worker.take_accumulators()
    }
}

/// Minimum default per-request segment memory budget (`128 MiB`).
const MIN_DEFAULT_SEGMENT_BUDGET_BYTES: usize = 128 * 1024 * 1024;

/// Per-thread segment memory budget scaling (`32 MiB` per DuckDB worker thread).
const PER_THREAD_SEGMENT_BUDGET_BYTES: usize = 32 * 1024 * 1024;

/// Returns `true` when `path` addresses a remote object store or HTTP endpoint (`s3://`, `gs://`,
/// `http://`, `https://`, `az://`, `abfs://`, etc.) rather than a local filesystem path.
pub fn is_remote_path(path: &str) -> bool {
    // Absolute local paths and Windows drive paths cannot have a URI scheme.
    // Lazy plan bindings may introduce other objects after initial registration,
    // so classify each issued read even when no remote object was declared at bind.
    if path.starts_with('/')
        || (path.as_bytes().get(1) == Some(&b':') && !path.as_bytes()[2..].starts_with(b"//"))
    {
        return false;
    }
    match path.split_once("://") {
        Some((scheme, _)) => !scheme.eq_ignore_ascii_case("file"),
        None => false,
    }
}

/// Default per-request [`SegmentBudget`] capacity scaled with DuckDB's configured `max_threads`.
pub fn default_segment_budget(max_threads: usize) -> SegmentBudget {
    let bytes = MIN_DEFAULT_SEGMENT_BUDGET_BYTES
        .max(max_threads.saturating_mul(PER_THREAD_SEGMENT_BUDGET_BYTES));
    let budget = SegmentBudget::new(bytes);
    // Keep speculative prefetch headroom bounded separately from demand capacity.
    budget.set_prefetch_target(Some(bytes / 2));
    budget
}

/// Default [`IoLimits`] for local NVMe vs remote object storage when unset on `SESSION`.
pub fn default_io_limits(is_remote: bool) -> IoLimits {
    if is_remote {
        IoLimits::object_storage()
    } else {
        IoLimits::nvme()
    }
}

/// One multi-file table scan backed by a single `scandal` [`Scan`] over `Plan::Concat` of
/// lazy per-file nodes, reading metadata and data through DuckDB's [`DuckDbIo`].
pub struct ScandalTableScan {
    resume_lease: ScanLease,
    io: DuckDbIo,
    _registered_objects: Vec<RegisteredObject>,
    initial_units: usize,
    completed_batches: AtomicUsize,
    max_progress_bps: AtomicUsize,
}

impl ScandalTableScan {
    /// Hold the resources that must outlive all worker handles.
    pub fn new(scan: Scan, registered_objects: Vec<RegisteredObject>, io: DuckDbIo) -> Self {
        let initial_units = scan.initial_work_units_hint().max(1);
        Self {
            resume_lease: Arc::new(scan).acquire_lease(),
            io,
            _registered_objects: registered_objects,
            initial_units,
            completed_batches: AtomicUsize::new(0),
            max_progress_bps: AtomicUsize::new(0),
        }
    }

    /// Creates a new work-stealing [`ScandalWorker`] attached to this table-wide scan.
    pub fn worker(&self) -> ScandalWorker {
        let scan = self.resume_lease.scan();
        ScandalWorker::new(scan.worker(), ExecutionCtx::new(scan.session().clone()))
    }

    /// Steps `worker` synchronously until it yields the next Vortex [`ArrayRef`] batch, finishes,
    /// errors, or blocks on DuckDB async I/O tasks / task parking.
    pub fn next_array(
        &self,
        worker: &mut ScandalWorker,
        waiting: Waiting<'_>,
    ) -> Polled<VortexResult<ArrayRef>> {
        let polled = worker.next_array(&self.io, waiting);
        if matches!(&polled, Polled::Ready(Some(Ok(_)))) {
            self.completed_batches.fetch_add(1, Ordering::Relaxed);
        }
        polled
    }

    pub fn is_drained(&self) -> VortexResult<bool> {
        self.resume_lease.scan().is_drained()
    }

    pub fn cancel(&self) {
        self.resume_lease.scan().cancel();
    }

    /// Only a fully drained run can publish 100%. An idle peer can
    /// reach EOF while another worker still owns private computation.
    pub fn progress(&self) -> f64 {
        if self.is_drained().unwrap_or(false) {
            self.max_progress_bps.store(10_000, Ordering::Relaxed);
            return 100.0;
        }
        let completed = self.completed_batches.load(Ordering::Relaxed);
        let total = self.initial_units.max(completed.saturating_add(1));
        let bps_u128 = ((completed as u128).saturating_mul(10_000) / (total as u128)).min(9_999);
        let bps = usize::try_from(bps_u128).unwrap_or(9_999);
        let high_water = self
            .max_progress_bps
            .fetch_max(bps, Ordering::Relaxed)
            .max(bps);
        (high_water as f64) / 100.0
    }
}
