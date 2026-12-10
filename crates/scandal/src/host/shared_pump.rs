//! Multi-partition [`SharedIoPump`] (driven on the host's Tokio runtime) and
//! [`IoPumpMetrics`] CPU-contention diagnostics for host query engines (e.g. DataFusion `ExecutionPlan`).
//!
//! Solves the multi-partition `IoScheduler` ownership contract: all $P$ sibling `PartitionStream`s
//! share one `Arc<Scan>` + one `Arc<SharedIoPump>` so early-dropping one partition NEVER cancels or
//! orphans in-flight `PhysicalRead`s belonging to active sibling partitions, staggered partitions
//! (`execute(1)` called after `execute(0)` already finished!) cleanly restart the pump, and
//! partition release inside `Stream::poll_next` is 100% non-blocking!

use std::fmt;
use std::future::{Future, poll_fn};
use std::mem;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::Poll;
use std::thread::{self, Builder as ThreadBuilder, JoinHandle};
use std::time::Instant;

use arc_swap::ArcSwap;
use futures::stream::{FuturesUnordered, Stream};
use parking_lot::Mutex;
use tokio::runtime::{Builder as TokioBuilder, Handle as TokioHandle, RuntimeFlavor};
use tokio::sync::Notify;
use tokio::task::AbortHandle;
use vortex_error::{SharedVortexResult, VortexResult, vortex_err};

use crate::io::{IoScheduler, PhysicalRead, PhysicalReadId, ReadResult};
use crate::scan::{Progress, Scan, ScanAggState};
use crate::sync::Waiter;

use super::io_driver::HostIoDriver;

const MAX_PUMP_DRAIN_BATCH: usize = 64;
/// `PhysicalRead`s dequeued per `IoScheduler::take_reads` call on the inline path, amortising
/// the per-object scheduler lock across several reads instead of one acquisition per read.
const INLINE_SYNC_TAKE_BATCH: usize = 16;
/// Most reads one `kick` executes inline before handing the rest to the background pump, so a
/// single worker thread is never hijacked to serve every peer partition's demand.
const INLINE_SYNC_KICK_BUDGET: usize = 32;

/// Snapshot of [`SharedIoPump`] execution and host CPU-contention wake-lag telemetry.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct IoPumpMetrics {
    /// Number of worker demand wakeups serviced by the pump.
    pub pump_wakes: u64,
    /// Total `PhysicalRead` GETs dispatched through `HostIoDriver`.
    pub physical_gets: u64,
    /// Total bytes transferred across completed `PhysicalRead`s.
    pub bytes_read: u64,
    /// Peak concurrent `PhysicalRead`s simultaneously in flight inside the pump.
    pub max_in_flight_reads: usize,
    /// Cumulative scheduling lag (nanoseconds) between worker demand wakeup (`kick()`) and
    /// `HostIoDriver` dispatch — directly quantifies host Tokio runtime CPU contention!
    pub wake_to_dispatch_ns_sum: u64,
    /// Worst-case scheduling lag (nanoseconds) between worker demand wakeup (`kick()`) and dispatch.
    pub wake_to_dispatch_ns_max: u64,
}

impl IoPumpMetrics {
    /// Mean wake-to-dispatch scheduling lag in microseconds (`0` if `pump_wakes == 0`).
    #[must_use]
    pub const fn mean_wake_lag_us(&self) -> u64 {
        match self.wake_to_dispatch_ns_sum.checked_div(self.pump_wakes) {
            Some(ns) => ns / 1_000,
            None => 0,
        }
    }

    /// Maximum wake-to-dispatch scheduling lag in microseconds.
    #[must_use]
    pub const fn max_wake_lag_us(&self) -> u64 {
        self.wake_to_dispatch_ns_max / 1_000
    }
}

#[derive(Debug)]
struct SharedPumpTelemetry {
    epoch_start: Instant,
    pending_wake_ns: AtomicU64,
    pump_wakes: AtomicU64,
    physical_gets: AtomicU64,
    bytes_read: AtomicU64,
    cur_in_flight: AtomicUsize,
    max_in_flight_reads: AtomicUsize,
    wake_to_dispatch_ns_sum: AtomicU64,
    wake_to_dispatch_ns_max: AtomicU64,
}

impl SharedPumpTelemetry {
    fn new() -> Self {
        Self {
            epoch_start: Instant::now(),
            pending_wake_ns: AtomicU64::new(0),
            pump_wakes: AtomicU64::new(0),
            physical_gets: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
            cur_in_flight: AtomicUsize::new(0),
            max_in_flight_reads: AtomicUsize::new(0),
            wake_to_dispatch_ns_sum: AtomicU64::new(0),
            wake_to_dispatch_ns_max: AtomicU64::new(0),
        }
    }

    #[inline]
    fn now_ns(&self) -> u64 {
        u64::try_from(self.epoch_start.elapsed().as_nanos())
            .unwrap_or(u64::MAX)
            .max(1)
    }

    #[inline]
    fn mark_kick(&self) {
        // Every partition kicks after every compute step: skip the clock read and the RMW on this
        // shared cache line while a wake is already pending (the common case under load).
        if self.pending_wake_ns.load(Ordering::Relaxed) != 0 {
            return;
        }
        let now = self.now_ns();
        let _ = self
            .pending_wake_ns
            .compare_exchange(0, now, Ordering::AcqRel, Ordering::Relaxed);
    }

    #[inline]
    fn consume_wake_lag(&self) {
        let kicked_at = self.pending_wake_ns.swap(0, Ordering::AcqRel);
        if kicked_at > 0 {
            let lag = self.now_ns().saturating_sub(kicked_at);
            self.pump_wakes.fetch_add(1, Ordering::Relaxed);
            self.wake_to_dispatch_ns_sum
                .fetch_add(lag, Ordering::Relaxed);
            let _ = self
                .wake_to_dispatch_ns_max
                .fetch_max(lag, Ordering::Relaxed);
        }
    }

    #[inline]
    fn on_dispatch_batch(&self, count: usize) {
        if count == 0 {
            return;
        }
        self.physical_gets
            .fetch_add(u64::try_from(count).unwrap_or(0), Ordering::Relaxed);
        let cur = self.cur_in_flight.fetch_add(count, Ordering::AcqRel) + count;
        let _ = self.max_in_flight_reads.fetch_max(cur, Ordering::Relaxed);
    }

    #[inline]
    fn on_complete_one(&self, nbytes: usize) {
        self.cur_in_flight.fetch_sub(1, Ordering::AcqRel);
        if nbytes > 0 {
            self.bytes_read
                .fetch_add(u64::try_from(nbytes).unwrap_or(0), Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> IoPumpMetrics {
        IoPumpMetrics {
            pump_wakes: self.pump_wakes.load(Ordering::Acquire),
            physical_gets: self.physical_gets.load(Ordering::Acquire),
            bytes_read: self.bytes_read.load(Ordering::Acquire),
            max_in_flight_reads: self.max_in_flight_reads.load(Ordering::Acquire),
            wake_to_dispatch_ns_sum: self.wake_to_dispatch_ns_sum.load(Ordering::Acquire),
            wake_to_dispatch_ns_max: self.wake_to_dispatch_ns_max.load(Ordering::Acquire),
        }
    }
}

enum ActiveBgWorker {
    SharedTask {
        stop: Arc<AtomicBool>,
        notify: Arc<Notify>,
        abort: AbortHandle,
    },
    /// Used only when [`SharedIoPump::kick`] runs outside any Tokio runtime: the pump loop runs
    /// on its own OS thread with a `current_thread` runtime.
    FallbackThread {
        stop: Arc<AtomicBool>,
        notify: Arc<Notify>,
        join: JoinHandle<()>,
    },
}

#[derive(Default)]
struct BgState {
    active: Option<ActiveBgWorker>,
    retired_threads: Vec<JoinHandle<()>>,
    permanently_closed: bool,
}

/// Multi-partition shared `IoScheduler` -> [`HostIoDriver`] pump with RAII partition-lease lifecycle.
pub struct SharedIoPump {
    scheduler: Arc<IoScheduler>,
    io_driver: Arc<dyn HostIoDriver>,
    telemetry: Arc<SharedPumpTelemetry>,
    /// `Notify` of the current background generation, read lock-free on every [`Self::kick`].
    active_notify: ArcSwap<Notify>,
    has_active_bg: AtomicBool,
    active_partitions: AtomicUsize,
    bg: Mutex<BgState>,
}

impl fmt::Debug for SharedIoPump {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedIoPump")
            .field(
                "active_partitions",
                &self.active_partitions.load(Ordering::Relaxed),
            )
            .field("metrics", &self.metrics())
            .finish_non_exhaustive()
    }
}

impl SharedIoPump {
    /// Creates a `SharedIoPump` over `scheduler` and `io_driver`.
    ///
    /// Note: Any background task (or fallback OS thread) is started lazily on [`Self::kick`], so
    /// constructing an `ExecutionPlan` before `execute(partition)` never requires an active Tokio runtime!
    #[must_use]
    pub fn new(scheduler: Arc<IoScheduler>, io_driver: Arc<dyn HostIoDriver>) -> Arc<Self> {
        Arc::new(Self {
            scheduler,
            io_driver,
            telemetry: Arc::new(SharedPumpTelemetry::new()),
            active_notify: ArcSwap::from_pointee(Notify::new()),
            has_active_bg: AtomicBool::new(false),
            active_partitions: AtomicUsize::new(0),
            bg: Mutex::new(BgState::default()),
        })
    }

    /// Returns the shared [`IoScheduler`].
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.scheduler
    }

    /// Returns the underlying [`HostIoDriver`].
    #[must_use]
    pub fn io_driver(&self) -> &Arc<dyn HostIoDriver> {
        &self.io_driver
    }

    /// Returns a live [`IoPumpMetrics`] snapshot.
    #[must_use]
    pub fn metrics(&self) -> IoPumpMetrics {
        self.telemetry.snapshot()
    }

    /// Number of currently active partition leases attached to this pump.
    #[must_use]
    pub fn active_partitions(&self) -> usize {
        self.active_partitions.load(Ordering::Acquire)
    }

    /// Returns `true` when a background pump task (or fallback OS thread) is currently running.
    #[must_use]
    pub fn is_background_active(&self) -> bool {
        self.has_active_bg.load(Ordering::Acquire)
    }

    /// Spawns `num_partitions` sibling [`super::PartitionStream`]s bound to a single
    /// [`super::SharedScanLease`] so dropping all partition streams early immediately cancels
    /// `scan` and stops this background pump once no active partitions remain.
    #[cfg(feature = "arrow")]
    #[must_use]
    pub fn partition_streams(
        self: &Arc<Self>,
        scan: Arc<Scan>,
        num_partitions: usize,
    ) -> Vec<super::partition_stream::PartitionStream> {
        let count = num_partitions.max(1);
        let (_, leases) = super::lease::SharedScanLease::pre_leased(
            Arc::clone(&scan),
            count,
            Some(Arc::clone(self)),
        );
        leases
            .into_iter()
            .map(|sl| {
                super::partition_stream::PartitionStream::new(Arc::clone(&scan), Arc::clone(self))
                    .with_stream_lease(sl)
            })
            .collect()
    }

    /// Acquires an RAII [`PartitionLease`] for one sibling partition stream.
    #[must_use]
    pub(crate) fn acquire_lease(self: &Arc<Self>, scan: Arc<Scan>) -> PartitionLease {
        self.active_partitions.fetch_add(1, Ordering::AcqRel);
        PartitionLease {
            pump: Arc::clone(self),
            scan,
            completed_cleanly: false,
            released: false,
        }
    }

    /// Drives one `Worker` over `scan` (`Emit::Aggregate`) to completion on this shared pump,
    /// returning its accumulated [`ScanAggState`] with zero Arrow `RecordBatch` materialization.
    pub async fn drive_aggregate(self: &Arc<Self>, scan: Arc<Scan>) -> VortexResult<ScanAggState> {
        let mut lease = self.acquire_lease(Arc::clone(&scan));
        let mut worker = Some(scan.worker());
        poll_fn(|cx| {
            loop {
                let Some(ref mut w) = worker else {
                    return Poll::Ready(Ok(ScanAggState::default()));
                };
                match w.step() {
                    Ok(Progress::Batch(_) | Progress::Yield) => continue,
                    Ok(Progress::Blocked(waiter)) => {
                        self.kick();
                        if waiter.register(cx.waker().clone()) {
                            continue;
                        }
                        return Poll::Pending;
                    }
                    Ok(Progress::Done) => {
                        let out = w.take_agg_state();
                        worker = None;
                        lease.mark_completed_cleanly();
                        lease.release();
                        return Poll::Ready(Ok(out));
                    }
                    Err(e) => {
                        worker = None;
                        scan.cancel();
                        lease.release();
                        return Poll::Ready(Err(e));
                    }
                }
            }
        })
        .await
    }

    /// Drives an `Emit::Aggregate` [`Scan`] to completion across `num_workers` concurrent Tokio
    /// workers sharing `self`, merging every worker's [`ScanAggState`] at completion.
    pub async fn drive_aggregate_parallel(
        self: &Arc<Self>,
        scan: Arc<Scan>,
        num_workers: usize,
    ) -> VortexResult<ScanAggState> {
        let workers = num_workers.max(1);
        if workers == 1 {
            return self.drive_aggregate(scan).await;
        }
        let mut lease = self.acquire_lease(Arc::clone(&scan));
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let pump_c = Arc::clone(self);
            let scan_c = Arc::clone(&scan);
            handles.push(tokio::spawn(async move {
                let mut worker = Some(scan_c.worker());
                poll_fn(|cx| loop {
                    let Some(ref mut w) = worker else {
                        return Poll::Ready(Ok(ScanAggState::default()));
                    };
                    match w.step() {
                        Ok(Progress::Batch(_) | Progress::Yield) => continue,
                        Ok(Progress::Blocked(waiter)) => {
                            pump_c.kick();
                            if waiter.register(cx.waker().clone()) {
                                continue;
                            }
                            return Poll::Pending;
                        }
                        Ok(Progress::Done) => {
                            let out = w.take_agg_state();
                            worker = None;
                            return Poll::Ready(Ok(out));
                        }
                        Err(e) => {
                            worker = None;
                            scan_c.cancel();
                            return Poll::Ready(Err(e));
                        }
                    }
                })
                .await
            }));
        }

        let mut merged: Option<ScanAggState> = None;
        for h in handles {
            let mut st = h
                .await
                .map_err(|e| vortex_err!("aggregate worker task panicked: {e}"))??;
            match &mut merged {
                None => merged = Some(st),
                Some(acc) => acc.merge_from(&mut st)?,
            }
        }
        lease.mark_completed_cleanly();
        lease.release();
        Ok(merged.unwrap_or_default())
    }

    /// Notifies the pump that new formable demand is queued in `IoScheduler`. With a synchronous
    /// driver (`HostIoDriver::is_synchronous()`) it first executes a bounded batch inline, then
    /// overflows any remaining reads to the background pump.
    pub fn kick(self: &Arc<Self>) {
        self.kick_inner(None);
    }

    /// Like [`Self::kick`], but prefers draining reads for `session_id` first when running
    /// inline on a synchronous driver before falling back to global `take_reads`.
    pub fn kick_for_session(self: &Arc<Self>, session_id: crate::io::SessionId) {
        self.kick_inner(Some(session_id));
    }

    fn kick_inner(self: &Arc<Self>, session_id: Option<crate::io::SessionId>) {
        if self.io_driver.is_synchronous() {
            self.drive_inline_sync(INLINE_SYNC_KICK_BUDGET, session_id);
            if !self.scheduler.has_formable_io() {
                return;
            }
        }

        self.telemetry.mark_kick();
        // Fast path: a generation is running, so wake it through a lock-free `ArcSwap` load with
        // no `Arc` refcount traffic. Only a cold or restarted pump takes the `bg` mutex.
        if self.has_active_bg.load(Ordering::Acquire) {
            self.active_notify.load().notify_one();
            return;
        }
        self.ensure_background_started().notify_one();
    }

    /// Executes up to `max_reads` formable reads inline on the calling thread, dequeuing
    /// [`INLINE_SYNC_TAKE_BATCH`] per `take_reads` so the per-object scheduler lock is taken once
    /// per batch rather than once per read. Returns the number of reads executed.
    fn drive_inline_sync(
        self: &Arc<Self>,
        max_reads: usize,
        session_id: Option<crate::io::SessionId>,
    ) -> usize {
        if max_reads == 0 {
            return 0;
        }
        let mut reads: Vec<PhysicalRead> =
            Vec::with_capacity(max_reads.min(INLINE_SYNC_TAKE_BATCH));
        let mut executed = 0_usize;
        let mut sync_bytes = 0_usize;
        let mut async_dispatched = 0_usize;
        while executed < max_reads {
            reads.clear();
            let batch_limit = (max_reads - executed).min(INLINE_SYNC_TAKE_BATCH);
            if let Some(sid) = session_id {
                self.scheduler
                    .take_reads_for_session(sid, batch_limit, &mut reads);
            } else {
                self.scheduler.take_reads(batch_limit, &mut reads);
            }
            if reads.is_empty() {
                break;
            }
            let mut saw_async = false;
            for pr in reads.drain(..) {
                executed += 1;
                let id = pr.id;
                if let Some(res) = self.io_driver.execute_read_sync(pr.clone()) {
                    sync_bytes += res.as_ref().map_or(0, |r| r.bytes.len());
                    self.scheduler.complete(id, res);
                } else {
                    saw_async = true;
                    async_dispatched += 1;
                    let cur = self.telemetry.cur_in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                    let _ = self
                        .telemetry
                        .max_in_flight_reads
                        .fetch_max(cur, Ordering::Relaxed);
                    self.dispatch_async_fallback(pr);
                }
            }
            if saw_async {
                let notify = self.ensure_background_started();
                notify.notify_one();
                break;
            }
        }
        if executed > 0 {
            self.telemetry.pump_wakes.fetch_add(1, Ordering::Relaxed);
            self.telemetry
                .physical_gets
                .fetch_add(u64::try_from(executed).unwrap_or(0), Ordering::Relaxed);
            if sync_bytes > 0 {
                self.telemetry
                    .bytes_read
                    .fetch_add(u64::try_from(sync_bytes).unwrap_or(0), Ordering::Relaxed);
            }
            let _ = async_dispatched;
        }
        executed
    }

    fn dispatch_async_fallback(self: &Arc<Self>, pr: PhysicalRead) {
        let id = pr.id;
        let drv = Arc::clone(&self.io_driver);
        let sched = Arc::clone(&self.scheduler);
        let telem = Arc::clone(&self.telemetry);
        if let Ok(rt_handle) = TokioHandle::try_current() {
            rt_handle.spawn(async move {
                let res = drv.execute_read(pr).await;
                let nbytes = res.as_ref().map_or(0, |r| r.bytes.len());
                telem.on_complete_one(nbytes);
                sched.complete(id, res);
            });
            return;
        }
        match fallback_runtime() {
            Ok(rt) => {
                rt.spawn(async move {
                    let res = drv.execute_read(pr).await;
                    let nbytes = res.as_ref().map_or(0, |r| r.bytes.len());
                    telem.on_complete_one(nbytes);
                    sched.complete(id, res);
                });
            }
            Err(e) => {
                telem.on_complete_one(0);
                sched.complete(id, Err(Arc::new(e)));
            }
        }
    }

    fn ensure_background_started(self: &Arc<Self>) -> Arc<Notify> {
        if self.has_active_bg.load(Ordering::Acquire) {
            return self.active_notify.load_full();
        }
        let mut guard = self.bg.lock();
        if guard.permanently_closed {
            return self.active_notify.load_full();
        }
        if let Some(existing) = &guard.active {
            let n = match existing {
                ActiveBgWorker::SharedTask { notify, .. }
                | ActiveBgWorker::FallbackThread { notify, .. } => Arc::clone(notify),
            };
            return n;
        }

        // Reap any previously retired threads that have already finished cleanly without blocking.
        guard.retired_threads.retain(|j| !j.is_finished());

        let sched = Arc::clone(&self.scheduler);
        let driver = Arc::clone(&self.io_driver);
        let telem = Arc::clone(&self.telemetry);
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        self.active_notify.store(Arc::clone(&notify));

        if let Ok(rt_handle) = TokioHandle::try_current() {
            let join = rt_handle.spawn(run_pump_loop(
                sched,
                driver,
                telem,
                Arc::clone(&stop),
                Arc::clone(&notify),
            ));
            guard.active = Some(ActiveBgWorker::SharedTask {
                stop,
                notify: Arc::clone(&notify),
                abort: join.abort_handle(),
            });
            self.has_active_bg.store(true, Ordering::Release);
            return notify;
        }
        if let Some(join) =
            spawn_fallback_pump_thread(sched, driver, telem, Arc::clone(&stop), Arc::clone(&notify))
        {
            guard.active = Some(ActiveBgWorker::FallbackThread {
                stop,
                notify: Arc::clone(&notify),
                join,
            });
            self.has_active_bg.store(true, Ordering::Release);
        }
        notify
    }

    /// Stops the current background pump generation **without blocking** (safe inside `Stream::poll_next`),
    /// allowing future staggered partitions (`execute(p)`) to restart a fresh generation cleanly!
    pub fn stop_background_nonblocking(&self) {
        let mut guard = self.bg.lock();
        self.has_active_bg.store(false, Ordering::Release);
        if let Some(worker) = guard.active.take() {
            match worker {
                ActiveBgWorker::SharedTask {
                    stop,
                    notify,
                    abort,
                } => {
                    stop.store(true, Ordering::Release);
                    notify.notify_waiters();
                    abort.abort();
                }
                ActiveBgWorker::FallbackThread { stop, notify, join } => {
                    stop.store(true, Ordering::Release);
                    notify.notify_waiters();
                    if !join.is_finished() {
                        guard.retired_threads.push(join);
                    }
                }
            }
        }
        guard.retired_threads.retain(|j| !j.is_finished());
    }

    /// Permanently shuts down the pump and joins any fallback OS thread(s).
    pub fn shutdown(&self) {
        let threads_to_join = {
            let mut guard = self.bg.lock();
            guard.permanently_closed = true;
            self.has_active_bg.store(false, Ordering::Release);
            let mut joins = mem::take(&mut guard.retired_threads);
            if let Some(worker) = guard.active.take() {
                match worker {
                    ActiveBgWorker::SharedTask {
                        stop,
                        notify,
                        abort,
                    } => {
                        stop.store(true, Ordering::Release);
                        notify.notify_waiters();
                        abort.abort();
                    }
                    ActiveBgWorker::FallbackThread { stop, notify, join } => {
                        stop.store(true, Ordering::Release);
                        notify.notify_waiters();
                        joins.push(join);
                    }
                }
            }
            joins
        };

        let cur_tid = thread::current().id();
        for join in threads_to_join {
            if join.thread().id() != cur_tid {
                let _ = join.join();
            }
        }
    }
}

impl Drop for SharedIoPump {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn fallback_runtime() -> VortexResult<&'static tokio::runtime::Runtime> {
    static FALLBACK_RT: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    match FALLBACK_RT.get_or_init(|| {
        TokioBuilder::new_multi_thread()
            .worker_threads(2)
            .thread_name("scandal-io-fallback")
            .enable_all()
            .build()
            .map_err(|e| e.to_string())
    }) {
        Ok(rt) => Ok(rt),
        Err(e) => Err(vortex_err!(
            "Failed to build fallback runtime for async read: {e}"
        )),
    }
}

fn spawn_fallback_pump_thread(
    sched: Arc<IoScheduler>,
    driver: Arc<dyn HostIoDriver>,
    telem: Arc<SharedPumpTelemetry>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
) -> Option<JoinHandle<()>> {
    ThreadBuilder::new()
        .name("scandal-io-pump".to_owned())
        .spawn(move || {
            let Ok(rt) = TokioBuilder::new_current_thread().enable_all().build() else {
                return;
            };
            rt.block_on(run_pump_loop(sched, driver, telem, stop, notify));
        })
        .ok()
}

/// RAII guard ensuring every popped [`PhysicalRead`] is completed back into [`IoScheduler`] even
/// if the pump loop exits early (`stop` flag) or its Tokio task is aborted (`AbortHandle::abort`).
struct InFlightReadGuard {
    sched: Arc<IoScheduler>,
    id: PhysicalReadId,
    completed: bool,
}

impl InFlightReadGuard {
    fn new(sched: Arc<IoScheduler>, id: PhysicalReadId) -> Self {
        Self {
            sched,
            id,
            completed: false,
        }
    }

    fn complete(mut self, res: SharedVortexResult<ReadResult>) {
        self.completed = true;
        self.sched.complete(self.id, res);
    }
}

impl Drop for InFlightReadGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.sched.complete(
                self.id,
                Err(Arc::new(vortex_err!(
                    "I/O pump stopped while read was in flight"
                ))),
            );
        }
    }
}

struct AbortOnDrop(Vec<AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for h in &self.0 {
            h.abort();
        }
    }
}

async fn run_pump_loop(
    sched: Arc<IoScheduler>,
    driver: Arc<dyn HostIoDriver>,
    telem: Arc<SharedPumpTelemetry>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
) {
    let multi_thread_rt = TokioHandle::try_current()
        .ok()
        .filter(|h| h.runtime_flavor() == RuntimeFlavor::MultiThread);
    let mut spawned = AbortOnDrop(Vec::new());
    let mut in_flight = FuturesUnordered::new();
    let mut scratch: Vec<PhysicalRead> = Vec::with_capacity(MAX_PUMP_DRAIN_BATCH);
    let mut next_prune = MAX_PUMP_DRAIN_BATCH;

    loop {
        if stop.load(Ordering::Acquire) {
            break;
        }

        telem.consume_wake_lag();

        // Snapshot `driver_waiter` BEFORE draining `take_reads` to close the Dekker wakeup window:
        // any `IoScheduler::flush` occurring during or after `take_reads` bumps the epoch past
        // `driver_waiter`, so `driver_waiter.register(...)` below is guaranteed to return `true`!
        let driver_waiter: Waiter = sched.driver_waiter();
        let sync_driver = driver.is_synchronous();
        let batch_cap = if sync_driver {
            INLINE_SYNC_TAKE_BATCH
        } else {
            MAX_PUMP_DRAIN_BATCH
        };

        loop {
            telem.consume_wake_lag();
            scratch.clear();
            let popped = sched.take_reads(batch_cap, &mut scratch);
            if popped == 0 {
                break;
            }
            telem.on_dispatch_batch(popped);
            if spawned.0.len() >= next_prune {
                spawned.0.retain(|h| !h.is_finished());
                next_prune = (spawned.0.len() * 2).max(MAX_PUMP_DRAIN_BATCH);
            }
            for pr in scratch.drain(..) {
                let id = pr.id;
                if sync_driver && let Some(res) = driver.execute_read_sync(pr.clone()) {
                    let nbytes = res.as_ref().map_or(0, |r| r.bytes.len());
                    telem.on_complete_one(nbytes);
                    sched.complete(id, res);
                } else if let Some(rt_handle) = &multi_thread_rt {
                    let drv = Arc::clone(&driver);
                    let telem = Arc::clone(&telem);
                    let guard = InFlightReadGuard::new(Arc::clone(&sched), id);
                    let join = rt_handle.spawn(async move {
                        let res = drv.execute_read(pr).await;
                        let nbytes = res.as_ref().map_or(0, |r| r.bytes.len());
                        telem.on_complete_one(nbytes);
                        guard.complete(res);
                    });
                    spawned.0.push(join.abort_handle());
                } else {
                    let drv = Arc::clone(&driver);
                    let guard = InFlightReadGuard::new(Arc::clone(&sched), id);
                    in_flight.push(async move {
                        let res = drv.execute_read(pr).await;
                        (guard, res)
                    });
                }
            }
        }

        if stop.load(Ordering::Acquire) {
            break;
        }
        if driver_waiter.has_advanced() {
            continue;
        }

        let notified = notify.notified();
        tokio::pin!(notified);
        let step_outcome = poll_fn(|cx| {
            if stop.load(Ordering::Acquire) {
                return Poll::Ready(None);
            }
            let mut drained_any = false;
            while !in_flight.is_empty()
                && let Poll::Ready(Some((guard, res))) = Pin::new(&mut in_flight).poll_next(cx)
            {
                let nbytes = res.as_ref().map_or(0, |r| r.bytes.len());
                telem.on_complete_one(nbytes);
                guard.complete(res);
                drained_any = true;
            }
            if drained_any {
                return Poll::Ready(Some(()));
            }
            if notified.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Some(()));
            }
            if driver_waiter.register(cx.waker().clone()) {
                return Poll::Ready(Some(()));
            }
            Poll::Pending
        })
        .await;

        if step_outcome.is_none() {
            break;
        }
    }
}

/// RAII lease held by each [`super::PartitionStream`] sharing a [`SharedIoPump`].
///
/// - Dropping a single partition early decrements `active_partitions` WITHOUT canceling sibling
///   partitions' in-flight reads!
/// - When `active_partitions` reaches `0` (`prev == 1`), stops the background pump generation
///   **non-blockingly** (never blocking `Stream::poll_next` AND allowing staggered subsequent
///   `execute(p)` partitions to restart the pump cleanly!). If that partition had not finished
///   cleanly (e.g. `LIMIT` early-drop of the last active partition), marks `Scan::cancel()`.
pub(crate) struct PartitionLease {
    pump: Arc<SharedIoPump>,
    scan: Arc<Scan>,
    completed_cleanly: bool,
    released: bool,
}

impl PartitionLease {
    pub(crate) fn mark_completed_cleanly(&mut self) {
        self.completed_cleanly = true;
    }

    pub(crate) fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let prev = self.pump.active_partitions.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            if !self.completed_cleanly {
                self.scan.cancel();
            }
            self.pump.stop_background_nonblocking();
        }
    }
}

impl Drop for PartitionLease {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::sync::Arc;
    use std::task::Poll;

    use bytes::Bytes;
    use tokio::runtime::Builder as TokioBuilder;
    use vortex_error::{VortexResult, vortex_err};

    use super::INLINE_SYNC_KICK_BUDGET;
    use crate::host::{MemoryObjectDriver, SharedIoPump};
    use crate::io::{
        ByteRead, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, Priority, ReadBatchBuilder,
        ReadBatchStep, ReadTarget,
    };

    #[test]
    fn kick_sync_caps_inline_drain_and_completes_overflow_reads() -> VortexResult<()> {
        let rt = TokioBuilder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| vortex_err!("tokio runtime: {e}"))?;

        let total_reads = INLINE_SYNC_KICK_BUDGET * 4;
        let file_bytes = total_reads * 4096 + 64;
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj = sched.register(ObjectSpec::new(
            ObjectIdentity::named("mem://overflow_pump_test.bin"),
            128,
            None,
            Some(u64::try_from(file_bytes).unwrap_or(u64::MAX)),
        ));
        let driver = Arc::new(MemoryObjectDriver::new());
        driver.insert(obj, Bytes::from(vec![0x5A_u8; file_bytes]));
        let pump = SharedIoPump::new(Arc::clone(&sched), driver);

        rt.block_on(async {
            let scope = sched.scope();
            let mut sess = sched.session(&scope);
            let mut builder = ReadBatchBuilder::with_capacity(total_reads);
            for i in 0..total_reads {
                let off = u64::try_from(i * 4096).unwrap_or(0);
                builder.add_fetch(ReadTarget::new(obj, ByteRead::range(off, 64)));
            }
            let batch = sess.submit_batch(builder, Priority::Demand);
            sched.flush(&mut sess, Some(&scope));

            // Single `kick()` drains `INLINE_SYNC_KICK_BUDGET` inline and hands remaining reads
            // to the background pump without losing wakeups even if the caller never kicks again!
            pump.kick();
            let handles = poll_fn(|cx| match batch.poll() {
                ReadBatchStep::Ready(res) => Poll::Ready(res),
                ReadBatchStep::Blocked(waiter) => {
                    if waiter.register(cx.waker().clone()) {
                        cx.waker().wake_by_ref();
                    }
                    Poll::Pending
                }
            })
            .await?;

            assert_eq!(handles.len(), total_reads);
            for h in &handles {
                assert_eq!(h.as_host().as_slice(), &[0x5A_u8; 64]);
            }
            assert_eq!(
                pump.metrics().physical_gets,
                u64::try_from(total_reads).unwrap_or(0)
            );
            pump.stop_background_nonblocking();
            Ok::<(), vortex_error::VortexError>(())
        })
    }
}
