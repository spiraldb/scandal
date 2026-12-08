// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Shared async [`SharedIoPoller`], [`ScanV3ArrayStream`], and [`VortexV3DataSource`]
//! (`vortex_scan::DataSource`) bridge for single-file and multi-file Scan v3 tables.
//!
//! Requires **zero** runtime `Handle`, background tasks, or task spawning: 1..N concurrent
//! [`ScanV3ArrayStream`] workers sharing one [`Scan`] cooperatively drive all in-flight
//! `PhysicalRead` futures inside a shared [`SharedIoPoller`] coordinated by a [`WaitQueue`]-backed
//! waker, and dropping the last stream automatically cancels all in-flight reads.

use std::any::Any;
use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Wake, Waker};

use async_trait::async_trait;
use futures::stream::{self, SelectAll};
use futures::{Stream, StreamExt as _};
use parking_lot::Mutex;
use scandal::ObjectLatencyProfile;
use scandal::budget::SegmentBudget;
use scandal::host::{HostIoBatchStream, HostIoDriver, VortexReadAtDriver};
use scandal::io::{IoLimits, IoScheduler};
use scandal::scan::{DriveStep, OrderMode, Scan, Worker, WorkerExecutor};
use scandal::sync::{WaitQueue, Waiter};
use vortex_array::dtype::{DType, FieldPath};
use vortex_array::stats::{Precision, StatsSet};
use vortex_array::stream::{ArrayStream, SendableArrayStream};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::{Footer, VortexFile};
use vortex_io::VortexReadAt;
use vortex_io::runtime::{Handle as VortexRuntimeHandle, Task as VortexRuntimeTask};
use vortex_scan::selection::Selection;
use vortex_scan::{
    DataSource, DataSourceScan, DataSourceScanRef, Partition, PartitionRef, PartitionStream,
    ScanRequest,
};
use vortex_session::VortexSession;
use vortex_utils::parallelism::get_available_parallelism;

use crate::query_plan::{VortexLazyTableFile, VortexQueryPlan};
use crate::registry::DecodedSegmentCache;

#[derive(Debug)]
struct PollerWakeBridge(WaitQueue);

impl Wake for PollerWakeBridge {
    fn wake(self: Arc<Self>) {
        let _ = self.0.notify_all();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.0.notify_all();
    }
}

/// Cooperative async I/O poller shared by 1..N [`ScanV3ArrayStream`] workers sharing an
/// [`IoScheduler`] (within one [`Scan`] or across multiple partition [`Scan`]s of the same file).
///
/// Holds zero background tasks and requires zero runtime `Handle`: whichever worker is polled
/// drains formable reads from `IoScheduler`, polls `FuturesUnordered<InflightReadFut>` under a
/// shared [`WaitQueue`]-backed `Waker`, and completes finished reads outside the lock. If any
/// worker exits early or stalls on downstream backpressure, parked sibling workers are woken by
/// the shared waker whenever an in-flight read becomes ready.
#[derive(Debug, Default)]
struct PollCoord {
    /// True while one worker exclusively owns and polls `inflight`.
    active: bool,
    /// Set by any peer that arrived while `active == true`; flat-combined by the active poller.
    recheck: bool,
    /// Exact count of futures currently inside `inflight`.
    inflight: usize,
}

/// Panic-safe guard clearing `PollCoord::active` if polling unwinds unexpectedly.
struct ActivePollGuard<'a> {
    coord: &'a Mutex<PollCoord>,
    wake_queue: &'a WaitQueue,
    armed: bool,
}

impl Drop for ActivePollGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let wake = {
                let mut c = self.coord.lock();
                c.active = false;
                std::mem::take(&mut c.recheck)
            };
            if wake {
                let _ = self.wake_queue.notify_all();
            }
        }
    }
}

struct SharedIoPollerInner {
    scheduler: Arc<IoScheduler>,
    io_driver: Arc<dyn HostIoDriver>,
    coord: Mutex<PollCoord>,
    inflight: Mutex<SelectAll<HostIoBatchStream>>,
    wake_queue: WaitQueue,
    driver_waker: Waker,
    closed: AtomicBool,
}

impl SharedIoPollerInner {
    fn try_poll_io(&self) {
        {
            let mut coord = self.coord.lock();
            if coord.active {
                if self.scheduler.has_pending_io() {
                    coord.recheck = true;
                }
                return;
            }
            if !self.scheduler.has_pending_io() && coord.inflight == 0 {
                return;
            }
            coord.active = true;
            coord.recheck = false;
        }
        let mut active_guard = ActivePollGuard {
            coord: &self.coord,
            wake_queue: &self.wake_queue,
            armed: true,
        };
        let sched = self.scheduler.as_ref();
        let mut cx = Context::from_waker(&self.driver_waker);
        let (completed, remaining) = {
            let mut inflight = self.inflight.lock();
            let mut reads = Vec::new();
            if sched.take_reads(32, &mut reads) > 0 {
                inflight.push(Arc::clone(&self.io_driver).execute_batch(reads));
            }
            let mut completed = Vec::new();
            while let Poll::Ready(Some(done)) = inflight.poll_next_unpin(&mut cx) {
                completed.push(done);
            }
            (completed, inflight.len())
        };
        for (id, res) in completed {
            sched.complete(id, res);
        }
        let wake_peers = {
            let mut coord = self.coord.lock();
            coord.inflight = remaining;
            coord.active = false;
            std::mem::take(&mut coord.recheck)
        };
        active_guard.armed = false;
        if wake_peers {
            let _ = self.wake_queue.notify_all();
        }
    }

    fn poll_io(&self) -> (bool, Option<Waiter>) {
        let initial_waiter = {
            let mut coord = self.coord.lock();
            let waiter = self.wake_queue.waiter();
            if coord.active {
                coord.recheck = true;
                return (false, Some(waiter));
            }
            if !self.scheduler.has_pending_io() && coord.inflight == 0 {
                return (false, Some(waiter));
            }
            coord.active = true;
            coord.recheck = false;
            waiter
        };
        let _ = initial_waiter;
        let mut active_guard = ActivePollGuard {
            coord: &self.coord,
            wake_queue: &self.wake_queue,
            armed: true,
        };

        let sched = self.scheduler.as_ref();
        let mut made_progress = false;
        let mut cx = Context::from_waker(&self.driver_waker);

        loop {
            let io_waiter = self.wake_queue.waiter();
            let (completed, remaining, took_full_batch) = {
                let mut inflight = self.inflight.lock();
                let mut reads = Vec::new();
                let took = sched.take_reads(32, &mut reads);
                if !reads.is_empty() {
                    inflight.push(Arc::clone(&self.io_driver).execute_batch(reads));
                }
                let mut completed = Vec::new();
                while let Poll::Ready(Some(done)) = inflight.poll_next_unpin(&mut cx) {
                    completed.push(done);
                }
                (completed, inflight.len(), took == 32)
            };

            let completed_any = !completed.is_empty();
            for (id, res) in completed {
                sched.complete(id, res);
                made_progress = true;
            }

            let keep_going = {
                let mut coord = self.coord.lock();
                coord.inflight = remaining;
                let recheck = std::mem::take(&mut coord.recheck);
                if completed_any || io_waiter.has_advanced() || took_full_batch || recheck {
                    true
                } else {
                    coord.active = false;
                    false
                }
            };
            if !keep_going {
                active_guard.armed = false;
                return (made_progress, Some(io_waiter));
            }
        }
    }
}

async fn run_background_io_pump(weak: Weak<SharedIoPollerInner>) {
    loop {
        let Some(inner) = weak.upgrade() else {
            return;
        };
        if inner.closed.load(Ordering::Acquire) {
            return;
        }
        let driver_waiter = inner.scheduler.driver_waiter();
        let (_, io_waiter) = inner.poll_io();
        if inner.closed.load(Ordering::Acquire) {
            return;
        }
        if driver_waiter.has_advanced() || io_waiter.as_ref().is_some_and(Waiter::has_advanced) {
            drop(inner);
            continue;
        }
        drop(inner);

        let keep_running = poll_fn(|cx| {
            let Some(inner) = weak.upgrade() else {
                return Poll::Ready(false);
            };
            if inner.closed.load(Ordering::Acquire) {
                return Poll::Ready(false);
            }
            if driver_waiter.has_advanced() || io_waiter.as_ref().is_some_and(Waiter::has_advanced)
            {
                return Poll::Ready(true);
            }
            let d_ready = driver_waiter.register(cx.waker().clone());
            let io_ready = io_waiter
                .as_ref()
                .is_some_and(|w| w.register(cx.waker().clone()));
            if inner.closed.load(Ordering::Acquire) {
                Poll::Ready(false)
            } else if d_ready || io_ready {
                Poll::Ready(true)
            } else {
                Poll::Pending
            }
        })
        .await;

        if !keep_running {
            return;
        }
    }
}

pub struct SharedIoPoller {
    inner: Arc<SharedIoPollerInner>,
    rt_handle: Option<VortexRuntimeHandle>,
    pump_spawned: AtomicBool,
    blocked_waits: AtomicUsize,
    pump_task: Mutex<Option<VortexRuntimeTask<()>>>,
}

impl Drop for SharedIoPoller {
    fn drop(&mut self) {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.scheduler.notify_driver();
        let _ = self.inner.wake_queue.notify_all();
        drop(self.pump_task.get_mut().take());
    }
}

impl fmt::Debug for SharedIoPoller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inflight = self.inner.coord.lock().inflight;
        f.debug_struct("SharedIoPoller")
            .field("wake_epoch", &self.inner.wake_queue.epoch())
            .field("inflight", &inflight)
            .field("has_pump_task", &self.has_background_pump())
            .finish_non_exhaustive()
    }
}

impl SharedIoPoller {
    /// Creates a new [`SharedIoPoller`] driving `scan`'s [`IoScheduler`] via `io_driver`.
    #[must_use]
    pub fn new(scan: Arc<Scan>, io_driver: Arc<dyn HostIoDriver>) -> Arc<Self> {
        Self::for_scheduler(Arc::clone(scan.scheduler()), io_driver)
    }

    /// Creates a new [`SharedIoPoller`] directly over `scheduler` so multiple partition [`Scan`]s
    /// over the same file can share one coalescing [`IoScheduler`] and background/cooperative I/O poller.
    #[must_use]
    pub fn for_scheduler(
        scheduler: Arc<IoScheduler>,
        io_driver: Arc<dyn HostIoDriver>,
    ) -> Arc<Self> {
        Self::for_scheduler_with_handle(scheduler, io_driver, VortexRuntimeHandle::find())
    }

    /// Creates a new [`SharedIoPoller`] with an optional explicit [`VortexRuntimeHandle`] for
    /// lazily spawning the lightweight background I/O pump task on first multi-chunk/concurrent
    /// async I/O wait (avoiding task spawn/abort overhead on tiny 1-chunk tables and falling back
    /// to cooperative `poll_io()` when `handle` is `None`).
    #[must_use]
    pub fn for_scheduler_with_handle(
        scheduler: Arc<IoScheduler>,
        io_driver: Arc<dyn HostIoDriver>,
        handle: Option<VortexRuntimeHandle>,
    ) -> Arc<Self> {
        let wake_queue = WaitQueue::new();
        let driver_waker = Waker::from(Arc::new(PollerWakeBridge(wake_queue.clone())));
        let inner = Arc::new(SharedIoPollerInner {
            scheduler,
            io_driver,
            coord: Mutex::new(PollCoord::default()),
            inflight: Mutex::new(SelectAll::new()),
            wake_queue,
            driver_waker,
            closed: AtomicBool::new(false),
        });
        Arc::new(Self {
            inner,
            rt_handle: handle,
            pump_spawned: AtomicBool::new(false),
            blocked_waits: AtomicUsize::new(0),
            pump_task: Mutex::new(None),
        })
    }

    /// Returns `true` if a background runtime pump task has been spawned for this poller.
    #[inline]
    #[must_use]
    pub fn has_background_pump(&self) -> bool {
        self.pump_spawned.load(Ordering::Acquire)
    }

    /// Lazily spawns the single background I/O pump task on the first genuine async I/O wait
    /// (`inflight > 0`) when either additional scan chunks/files remain (`has_more_scan_work`) or
    /// multiple workers/waves have blocked on this poller — keeping tiny 1-chunk tables (`nation`,
    /// `region`, `supplier`) completely zero-spawn!
    fn maybe_spawn_pump(&self, has_more_scan_work: bool) -> bool {
        if self.pump_spawned.load(Ordering::Acquire) {
            return true;
        }
        let Some(rt) = &self.rt_handle else {
            return false;
        };
        if !self.has_inflight() {
            return false;
        }
        let prev_waits = self.blocked_waits.fetch_add(1, Ordering::Relaxed);
        if !has_more_scan_work && prev_waits == 0 {
            return false;
        }
        let mut task_guard = self.pump_task.lock();
        if self.pump_spawned.load(Ordering::Acquire) {
            return true;
        }
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        let weak = Arc::downgrade(&self.inner);
        *task_guard = Some(rt.spawn(run_background_io_pump(weak)));
        self.pump_spawned.store(true, Ordering::Release);
        true
    }

    /// Signals the background pump task whenever new formable reads are queued in `IoScheduler`.
    #[inline]
    pub fn wake_pump(&self) {
        if self.inner.scheduler.has_formable_io() {
            self.inner.scheduler.notify_driver();
        }
    }

    /// Wakes any workers currently waiting on shared I/O readiness.
    pub fn notify_waiters(&self) {
        let _ = self.inner.wake_queue.notify_all();
    }

    /// Returns `true` if any I/O reads are currently in flight or actively being polled.
    #[must_use]
    pub fn has_inflight(&self) -> bool {
        let c = self.inner.coord.lock();
        c.active || c.inflight > 0
    }

    /// Non-blocking opportunistic I/O kick used when no background pump task is running.
    pub fn try_poll_io(&self) {
        self.inner.try_poll_io();
    }

    /// Drains formable reads from `IoScheduler`, polls all in-flight read futures, and delivers
    /// completions outside the poller lock.
    pub fn poll_io(&self) -> (bool, Option<Waiter>) {
        self.inner.poll_io()
    }
}

#[derive(Debug)]
enum StreamState {
    Running,
    Waiting(Waiter),
    Finished,
}

/// Async stream driving one [`Worker`] of a [`Scan`] cooperatively through a [`SharedIoPoller`].
///
/// Works identically for 1 worker or N concurrent workers with zero runtime `Handle` or
/// background pump tasks. Reused by both [`VortexV3DataSource`] (DataFusion `v2::VortexTable` /
/// `VortexDataSource`) and `vortex-datafusion`'s multi-file `VortexOpener`.
pub struct ScanV3ArrayStream {
    scan: Arc<Scan>,
    worker: Worker,
    exec_ctx: ExecutionCtx,
    state: StreamState,
    io_poller: Arc<SharedIoPoller>,
    dtype: DType,
    cancel_on_drop: bool,
}

impl fmt::Debug for ScanV3ArrayStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanV3ArrayStream")
            .field("dtype", &self.dtype)
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl ScanV3ArrayStream {
    /// Creates a [`ScanV3ArrayStream`] driving `worker` of `scan` using `io_poller`.
    #[must_use]
    pub fn new(
        scan: Arc<Scan>,
        worker: Worker,
        io_poller: Arc<SharedIoPoller>,
        dtype: DType,
        cancel_on_drop: bool,
    ) -> Self {
        let exec_ctx = ExecutionCtx::new(scan.session().clone());
        Self {
            scan,
            worker,
            exec_ctx,
            state: StreamState::Running,
            io_poller,
            dtype,
            cancel_on_drop,
        }
    }
}

impl Drop for ScanV3ArrayStream {
    fn drop(&mut self) {
        if self.cancel_on_drop {
            self.scan.cancel();
        }
        if matches!(self.state, StreamState::Waiting(_)) || self.io_poller.has_inflight() {
            self.io_poller.notify_waiters();
        }
    }
}

impl Unpin for ScanV3ArrayStream {}

struct PollerExecutor<'a>(&'a SharedIoPoller);

impl WorkerExecutor for PollerExecutor<'_> {
    #[inline]
    fn kick_io(&mut self) {
        self.0.try_poll_io();
    }
}

impl Stream for ScanV3ArrayStream {
    type Item = VortexResult<ArrayRef>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if matches!(this.state, StreamState::Finished) {
            return Poll::Ready(None);
        }

        loop {
            if let StreamState::Waiting(waiter) =
                std::mem::replace(&mut this.state, StreamState::Running)
            {
                if this.io_poller.has_background_pump() {
                    if !waiter.has_advanced() {
                        this.io_poller.try_poll_io();
                        if !waiter.has_advanced() {
                            if !waiter.register(cx.waker().clone()) {
                                this.state = StreamState::Waiting(waiter);
                                return Poll::Pending;
                            }
                            if !waiter.has_advanced() {
                                this.state = StreamState::Waiting(waiter);
                                continue;
                            }
                        }
                    }
                } else {
                    let (_, io_waiter) = this.io_poller.poll_io();
                    if !waiter.has_advanced() {
                        let w_ready = waiter.register(cx.waker().clone());
                        let io_ready = io_waiter.is_some_and(|iw| iw.register(cx.waker().clone()));
                        if !w_ready && !io_ready {
                            this.state = StreamState::Waiting(waiter);
                            return Poll::Pending;
                        }
                        if !waiter.has_advanced() {
                            this.state = StreamState::Waiting(waiter);
                            continue;
                        }
                    }
                }
            }

            let mut exec = PollerExecutor(&this.io_poller);
            match this.worker.drive(&mut this.exec_ctx, &mut exec) {
                Ok(DriveStep::Batch(array)) => return Poll::Ready(Some(Ok(array))),
                Ok(DriveStep::Blocked(waiter)) => {
                    if this.io_poller.has_background_pump() {
                        this.io_poller.try_poll_io();
                        if this.io_poller.inner.scheduler.has_pending_io() {
                            this.io_poller.wake_pump();
                        }
                        if waiter.has_advanced() || waiter.register(cx.waker().clone()) {
                            continue;
                        }
                        this.state = StreamState::Waiting(waiter);
                        return Poll::Pending;
                    }
                    let (progressed, io_waiter) = this.io_poller.poll_io();
                    if progressed || waiter.has_advanced() {
                        continue;
                    }
                    if this
                        .io_poller
                        .maybe_spawn_pump(this.scan.has_unclaimed_work())
                    {
                        if waiter.has_advanced() || waiter.register(cx.waker().clone()) {
                            continue;
                        }
                        this.state = StreamState::Waiting(waiter);
                        return Poll::Pending;
                    }
                    let w_ready = waiter.register(cx.waker().clone());
                    let io_ready = io_waiter.is_some_and(|iw| iw.register(cx.waker().clone()));
                    if w_ready || io_ready {
                        continue;
                    }
                    this.state = StreamState::Waiting(waiter);
                    return Poll::Pending;
                }
                Ok(DriveStep::Done) => {
                    this.state = StreamState::Finished;
                    return Poll::Ready(None);
                }
                Err(err) => {
                    this.state = StreamState::Finished;
                    return Poll::Ready(Some(Err(err)));
                }
            }
        }
    }
}

impl ArrayStream for ScanV3ArrayStream {
    fn dtype(&self) -> &DType {
        &self.dtype
    }
}

/// One file entry inside a [`VortexV3DataSource`].
#[derive(Clone)]
pub struct VortexV3FileEntry {
    /// Human-readable path or URI identifying this file.
    pub location: Arc<str>,
    /// Underlying async random-access reader for the file.
    pub read_at: Arc<dyn VortexReadAt>,
    /// Known byte size of the file, if available.
    pub byte_size: Option<u64>,
    /// Pre-parsed [`Footer`], if already opened (avoids a footer read during scan).
    pub cached_footer: Option<Footer>,
    /// Storage tier of this file. `None` infers it from `read_at` via
    /// [`VortexReadAtDriver::latency_profile_for`]; set it when the reader cannot say, e.g. an
    /// `ObjectStoreReadAt` over `LocalFileSystem` (reports the object-storage preset).
    pub latency_profile: Option<ObjectLatencyProfile>,
}

impl VortexV3FileEntry {
    /// The explicit [`Self::latency_profile`], else the one inferred from [`Self::read_at`].
    #[must_use]
    pub fn resolved_latency_profile(&self) -> ObjectLatencyProfile {
        self.latency_profile
            .unwrap_or_else(|| VortexReadAtDriver::latency_profile_for(self.read_at.as_ref()))
    }
}

impl fmt::Debug for VortexV3FileEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexV3FileEntry")
            .field("location", &self.location)
            .field("byte_size", &self.byte_size)
            .field("has_cached_footer", &self.cached_footer.is_some())
            .finish_non_exhaustive()
    }
}

/// Single-file or multi-file [`vortex_scan::DataSource`] executed on `scandal`.
///
/// Unordered scans build ONE shared `scandal::Scan` + [`SharedIoPoller`] over a
/// `Plan::Concat` of [`VortexLazyTableFile`] nodes so every partition cooperatively work-steals
/// across files with zero runtime `Handle` or background tasks; ordered scans execute one
/// `OrderMode::RowOrdered` partition per file in table order.
#[derive(Clone)]
pub struct VortexV3DataSource {
    dtype: DType,
    session: VortexSession,
    files: Vec<VortexV3FileEntry>,
}

impl fmt::Debug for VortexV3DataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexV3DataSource")
            .field("dtype", &self.dtype)
            .field("file_count", &self.files.len())
            .finish()
    }
}

impl VortexV3DataSource {
    /// Creates a [`VortexV3DataSource`] over a single already-opened [`VortexFile`].
    #[must_use]
    pub fn from_file(
        file: &VortexFile,
        read_at: Arc<dyn VortexReadAt>,
        location: impl Into<Arc<str>>,
        byte_size: Option<u64>,
    ) -> Self {
        Self {
            dtype: file.dtype().clone(),
            session: file.session().clone(),
            files: vec![VortexV3FileEntry {
                location: location.into(),
                read_at,
                byte_size,
                cached_footer: Some(file.footer().clone()),
                latency_profile: None,
            }],
        }
    }

    /// Creates a multi-file [`VortexV3DataSource`] over `files` sharing `dtype`.
    pub fn from_files(
        dtype: DType,
        session: VortexSession,
        files: Vec<VortexV3FileEntry>,
    ) -> VortexResult<Self> {
        if files.is_empty() {
            vortex_bail!("VortexV3DataSource requires at least one file");
        }
        Ok(Self {
            dtype,
            session,
            files,
        })
    }

    /// Returns the file entries backing this source.
    #[must_use]
    pub fn files(&self) -> &[VortexV3FileEntry] {
        &self.files
    }

    /// Executes a scan over this source with an explicit Scan v3 [`scandal::plan::Emit`]
    /// target (such as [`scandal::plan::Emit::Unnest`]) and output [`DType`].
    pub async fn scan_with_emit(
        &self,
        scan_request: ScanRequest,
        emit: scandal::plan::Emit,
        output_dtype: DType,
    ) -> VortexResult<DataSourceScanRef> {
        let bound_filter = scan_request
            .filter
            .as_ref()
            .map(|f| f.bind(&self.dtype)?.optimize_recursive())
            .transpose()?;
        let query_plan = Arc::new(VortexQueryPlan::compile_with_session(
            bound_filter,
            emit,
            &self.dtype,
            &self.session,
        ));
        self.execute_query_plan(scan_request, query_plan, output_dtype)
    }

    fn execute_query_plan(
        &self,
        scan_request: ScanRequest,
        query_plan: Arc<VortexQueryPlan>,
        output_dtype: DType,
    ) -> VortexResult<DataSourceScanRef> {
        let total_files = self.files.len() as u64;
        let part_range = scan_request
            .partition_range
            .clone()
            .map_or(0..total_files, |r| {
                r.start.min(total_files)..r.end.min(total_files)
            });
        let keep_mask = if matches!(scan_request.partition_selection, Selection::All) {
            None
        } else {
            Some(scan_request.partition_selection.row_mask(&part_range))
        };

        let mut selected_files = Vec::new();
        for (rel_idx, file_idx) in part_range.enumerate() {
            if let Some(mask) = &keep_mask
                && !mask.mask().value(rel_idx)
            {
                continue;
            }
            selected_files.push((file_idx as usize, self.files[file_idx as usize].clone()));
        }

        if selected_files.is_empty() {
            return Ok(Box::new(VortexV3DataSourceScan {
                dtype: output_dtype,
                partitions: Vec::new(),
            }));
        }

        if !scan_request.ordered {
            use scandal::ScanV3SessionExt;
            let budget = self
                .session
                .scan_budget()
                .unwrap_or_else(|| SegmentBudget::new(64 * 1024 * 1024));
            let limits = self.session.scan_io_limits().unwrap_or_default();
            let scheduler = Arc::new(IoScheduler::new(limits, Some(budget)));
            let io_driver = Arc::new(VortexReadAtDriver::new());
            let shared_decoded_cache = Arc::new(DecodedSegmentCache::new());
            let mut lazy_files = Vec::with_capacity(selected_files.len());
            for (_, entry) in &selected_files {
                let object_id = io_driver.register_with_profile(
                    &scheduler,
                    entry.location.as_ref(),
                    Arc::clone(&entry.read_at),
                    entry.byte_size,
                    entry.resolved_latency_profile(),
                );
                let mut lazy = VortexLazyTableFile::new(
                    object_id,
                    self.dtype.clone(),
                    self.session.clone(),
                    Arc::clone(&query_plan),
                )
                .with_decoded_cache(Arc::clone(&shared_decoded_cache))
                .with_known_file_size(entry.byte_size)
                .with_row_filter(
                    scan_request.row_range.clone(),
                    scan_request.selection.clone(),
                );
                if let Some(footer) = &entry.cached_footer {
                    lazy = lazy.with_cached_footer(footer.clone());
                }
                lazy_files.push(Arc::new(lazy));
            }
            let plan = VortexQueryPlan::build_table_plan(lazy_files, self.dtype.clone());
            let mut scan = Scan::open_with_scheduler(
                plan,
                Arc::clone(query_plan.blueprint()),
                scheduler,
                OrderMode::Unordered,
            )
            .with_session(self.session.clone());
            if let Some(limit) = scan_request.limit {
                scan = scan.with_row_limit(limit);
            }
            let scan = Arc::new(scan);
            let io_poller = SharedIoPoller::new(Arc::clone(&scan), io_driver);
            let default_parts = get_available_parallelism().unwrap_or(1).max(1);
            let worker_count = scan_request
                .split_concurrency
                .map_or(default_parts, |n| n.get())
                .min(default_parts)
                .max(1);
            let total_rows = self.row_count();
            let total_bytes = self.byte_size();
            let cancel_on_drop = worker_count == 1;
            let partitions: Vec<PartitionRef> = (0..worker_count)
                .map(|index| {
                    let p: PartitionRef = Box::new(VortexV3SharedPartition {
                        index,
                        scan: Arc::clone(&scan),
                        io_poller: Arc::clone(&io_poller),
                        dtype: output_dtype.clone(),
                        cancel_on_drop,
                        row_count: if index == 0 {
                            total_rows
                        } else {
                            Precision::Absent
                        },
                        byte_size: if index == 0 {
                            total_bytes
                        } else {
                            Precision::Absent
                        },
                    });
                    p
                })
                .collect();
            return Ok(Box::new(VortexV3DataSourceScan {
                dtype: output_dtype,
                partitions,
            }));
        }

        // Ordered mode: one independent `OrderMode::RowOrdered` partition per file in file order.
        let partitions: Vec<PartitionRef> = selected_files
            .into_iter()
            .map(|(index, entry)| {
                let p: PartitionRef = Box::new(VortexV3OrderedFilePartition {
                    index,
                    entry,
                    table_dtype: self.dtype.clone(),
                    output_dtype: output_dtype.clone(),
                    session: self.session.clone(),
                    query_plan: Arc::clone(&query_plan),
                    row_range: scan_request.row_range.clone(),
                    selection: scan_request.selection.clone(),
                    limit: scan_request.limit,
                });
                p
            })
            .collect();

        Ok(Box::new(VortexV3DataSourceScan {
            dtype: output_dtype,
            partitions,
        }))
    }
}

#[async_trait]
impl DataSource for VortexV3DataSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn row_count(&self) -> Precision<u64> {
        let mut total = 0u64;
        for file in &self.files {
            let Some(footer) = &file.cached_footer else {
                return Precision::Absent;
            };
            total = total.saturating_add(footer.row_count());
        }
        Precision::Exact(total)
    }

    fn byte_size(&self) -> Precision<u64> {
        let mut total = 0u64;
        for file in &self.files {
            let Some(size) = file.byte_size else {
                return Precision::Absent;
            };
            total = total.saturating_add(size);
        }
        Precision::Exact(total)
    }

    async fn scan(&self, scan_request: ScanRequest) -> VortexResult<DataSourceScanRef> {
        let bound_projection = scan_request
            .projection
            .bind(&self.dtype)?
            .optimize_recursive()?;
        let bound_filter = scan_request
            .filter
            .as_ref()
            .map(|f| f.bind(&self.dtype)?.optimize_recursive())
            .transpose()?;
        let output_dtype = bound_projection.dtype().clone();
        let query_plan = Arc::new(VortexQueryPlan::compile_project_with_session(
            bound_filter,
            bound_projection,
            &self.dtype,
            &self.session,
        ));
        self.execute_query_plan(scan_request, query_plan, output_dtype)
    }

    async fn field_statistics(&self, _field_path: &FieldPath) -> VortexResult<StatsSet> {
        Ok(StatsSet::default())
    }
}

struct VortexV3DataSourceScan {
    dtype: DType,
    partitions: Vec<PartitionRef>,
}

impl DataSourceScan for VortexV3DataSourceScan {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn partition_count(&self) -> Precision<usize> {
        Precision::Exact(self.partitions.len())
    }

    fn partitions(self: Box<Self>) -> PartitionStream {
        stream::iter(self.partitions.into_iter().map(Ok)).boxed()
    }
}

struct VortexV3SharedPartition {
    index: usize,
    scan: Arc<Scan>,
    io_poller: Arc<SharedIoPoller>,
    dtype: DType,
    cancel_on_drop: bool,
    row_count: Precision<u64>,
    byte_size: Precision<u64>,
}

impl Partition for VortexV3SharedPartition {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn index(&self) -> usize {
        self.index
    }

    fn row_count(&self) -> Precision<u64> {
        self.row_count
    }

    fn byte_size(&self) -> Precision<u64> {
        self.byte_size
    }

    fn execute(self: Box<Self>) -> VortexResult<SendableArrayStream> {
        let worker = self.scan.worker();
        Ok(Box::pin(ScanV3ArrayStream::new(
            self.scan,
            worker,
            self.io_poller,
            self.dtype,
            self.cancel_on_drop,
        )))
    }
}

struct VortexV3OrderedFilePartition {
    index: usize,
    entry: VortexV3FileEntry,
    table_dtype: DType,
    output_dtype: DType,
    session: VortexSession,
    query_plan: Arc<VortexQueryPlan>,
    row_range: Option<std::ops::Range<u64>>,
    selection: Selection,
    limit: Option<u64>,
}

impl Partition for VortexV3OrderedFilePartition {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn index(&self) -> usize {
        self.index
    }

    fn row_count(&self) -> Precision<u64> {
        self.entry
            .cached_footer
            .as_ref()
            .map_or(Precision::Absent, |f| Precision::Exact(f.row_count()))
    }

    fn byte_size(&self) -> Precision<u64> {
        self.entry
            .byte_size
            .map_or(Precision::Absent, Precision::Exact)
    }

    fn execute(self: Box<Self>) -> VortexResult<SendableArrayStream> {
        let budget = SegmentBudget::new(64 * 1024 * 1024);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), Some(budget)));
        let io_driver = Arc::new(VortexReadAtDriver::new());
        let object_id = io_driver.register_with_profile(
            &scheduler,
            self.entry.location.as_ref(),
            Arc::clone(&self.entry.read_at),
            self.entry.byte_size,
            self.entry.resolved_latency_profile(),
        );
        let mut lazy = VortexLazyTableFile::new(
            object_id,
            self.table_dtype,
            self.session.clone(),
            Arc::clone(&self.query_plan),
        )
        .with_known_file_size(self.entry.byte_size)
        .with_row_filter(self.row_range, self.selection);
        let has_known_rows = self.entry.cached_footer.is_some();
        if let Some(footer) = self.entry.cached_footer {
            lazy = lazy.with_cached_footer(footer);
        }
        let plan = Arc::new(scandal::plan::Plan::Lazy(Arc::new(lazy)));
        let order_mode = if has_known_rows {
            OrderMode::RowOrdered
        } else {
            // Single worker sequentially drains chunks in file order even without upfront row count.
            OrderMode::Unordered
        };
        let mut scan = Scan::open_with_scheduler(
            plan,
            Arc::clone(self.query_plan.blueprint()),
            scheduler,
            order_mode,
        )
        .with_session(self.session);
        if let Some(limit) = self.limit {
            scan = scan.with_row_limit(limit);
        }
        let scan = Arc::new(scan);
        let io_poller = SharedIoPoller::new(Arc::clone(&scan), io_driver);
        let worker = scan.worker();
        Ok(Box::pin(ScanV3ArrayStream::new(
            scan,
            worker,
            io_poller,
            self.output_dtype,
            true,
        )))
    }
}
