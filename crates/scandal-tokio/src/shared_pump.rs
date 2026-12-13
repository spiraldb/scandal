//! Shared host-side driver for one I/O scheduler. Leases track scans and
//! metadata users independently. A background generation drains issued reads
//! until idle, including reads joined by a new scan during a partition handoff.

use std::collections::hash_map::Entry;
use std::fmt;
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;

use arc_swap::ArcSwap;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use tokio::runtime::{Builder as TokioBuilder, Handle as TokioHandle, RuntimeFlavor};
use tokio::sync::{Notify, oneshot};
use tokio::task::AbortHandle;
use vortex_error::{SharedVortexResult, VortexResult, vortex_err};

use crate::stream::{COMPUTE_PER_TURN, PumpExecutor};
use scandal::budget::SegmentBudget;
use scandal::io::{IoScheduler, PhysicalRead, PhysicalReadId, ReadResult};
use scandal::scan::{DriveStep, Scan, ScanAggState};
use scandal::sync::Waiter;
use vortex_array::ExecutionCtx;

use scandal::host::HostIoDriver;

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
    active_partitions: AtomicUsize,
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
            active_partitions: AtomicUsize::new(0),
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
    fn record_bytes(&self, nbytes: usize) {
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

struct ActiveBgWorker {
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    abort: Option<AbortHandle>,
}

/// Installed before spawning so even cancellation before the first poll clears
/// the registration. A host runtime may shut down while other scans still use
/// the scheduler from another runtime.
struct GenerationGuard {
    pump: Weak<SharedIoPump>,
    stop: Arc<AtomicBool>,
}

impl Drop for GenerationGuard {
    fn drop(&mut self) {
        let Some(pump) = self.pump.upgrade() else {
            return;
        };
        let mut bg = pump.bg.lock();
        if !bg
            .active
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(&active.stop, &self.stop))
        {
            return;
        }
        bg.active = None;
        pump.has_active_bg.store(false, Ordering::Release);
        drop(bg);
        // A concurrent kick may have observed this generation before it died.
        // Never try to restart on the runtime that's currently shutting down.
        if (pump.scheduler.has_formable_io()
            || pump.telemetry.cur_in_flight.load(Ordering::Acquire) != 0)
            && let Ok(rt) = fallback_runtime()
        {
            pump.start_on(rt.handle()).notify_one();
        }
    }
}

#[derive(Default)]
struct BgState {
    active: Option<ActiveBgWorker>,
    fallback_reads: Vec<ReadTask>,
    // The leases keep each Scan allocation live for as long as its address is in the map.
    scan_leases: FxHashMap<usize, usize>,
    permanently_closed: bool,
}

/// Multi-partition shared `IoScheduler` -> [`HostIoDriver`] pump with RAII partition-lease lifecycle.
pub struct SharedIoPump {
    scheduler: Arc<IoScheduler>,
    io_driver: Arc<dyn HostIoDriver>,
    executor: Option<TokioHandle>,
    telemetry: Arc<SharedPumpTelemetry>,
    /// `Notify` of the current background generation, read lock-free on every [`Self::kick`].
    active_notify: ArcSwap<Notify>,
    has_active_bg: AtomicBool,
    bg: Mutex<BgState>,
}

impl fmt::Debug for SharedIoPump {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedIoPump")
            .field(
                "active_partitions",
                &self.telemetry.active_partitions.load(Ordering::Relaxed),
            )
            .field("metrics", &self.metrics())
            .finish_non_exhaustive()
    }
}

impl SharedIoPump {
    /// Creates a `SharedIoPump` over `scheduler` and `io_driver`.
    ///
    /// Background tasks start on the first asynchronous kick. They belong to
    /// a process-wide I/O pool so a caller can drop its runtime mid-read.
    #[must_use]
    pub fn new(scheduler: Arc<IoScheduler>, io_driver: Arc<dyn HostIoDriver>) -> Arc<Self> {
        Self::with_executor(scheduler, io_driver, None)
    }

    pub(crate) fn with_executor(
        scheduler: Arc<IoScheduler>,
        io_driver: Arc<dyn HostIoDriver>,
        executor: Option<TokioHandle>,
    ) -> Arc<Self> {
        Arc::new(Self {
            scheduler,
            io_driver,
            executor,
            telemetry: Arc::new(SharedPumpTelemetry::new()),
            active_notify: ArcSwap::from_pointee(Notify::new()),
            has_active_bg: AtomicBool::new(false),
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
        self.telemetry.active_partitions.load(Ordering::Acquire)
    }

    /// Returns `true` when a background pump task is currently running.
    #[must_use]
    pub fn is_background_active(&self) -> bool {
        self.has_active_bg.load(Ordering::Acquire)
    }

    /// Acquires an RAII [`PartitionLease`] for one sibling partition stream.
    #[must_use]
    pub(crate) fn acquire_lease(self: &Arc<Self>, scan: Arc<Scan>) -> PartitionLease {
        self.acquire_activity(Some(scan))
    }

    /// Metadata discovery keeps the pump alive without claiming a scan.
    pub(crate) fn acquire_activity(self: &Arc<Self>, scan: Option<Arc<Scan>>) -> PartitionLease {
        let mut bg = self.bg.lock();
        if let Some(owner) = &scan {
            *bg.scan_leases.entry(Arc::as_ptr(owner).addr()).or_default() += 1;
        }
        self.telemetry
            .active_partitions
            .fetch_add(1, Ordering::AcqRel);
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
        let result = self.drive_partial(&scan).await;
        if result.is_ok() {
            lease.mark_completed_cleanly();
        } else {
            scan.cancel();
        }
        result
    }

    /// The worker records the first reduction failure before waking peers.
    /// The caller holds the pump lease and propagates adapter failures.
    pub(crate) async fn drive_partial(self: &Arc<Self>, scan: &Scan) -> VortexResult<ScanAggState> {
        let mut worker = scan.worker();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut remaining = COMPUTE_PER_TURN;
        loop {
            let executor = PumpExecutor {
                pump: self,
                remaining: &mut remaining,
            };
            match executor.drive(&mut worker, &mut ctx)? {
                DriveStep::Batch(_) => {
                    return Err(vortex_err!("Expected an aggregate scan, got a row batch"));
                }
                DriveStep::Yield => {
                    self.kick();
                    tokio::task::yield_now().await;
                    remaining = COMPUTE_PER_TURN;
                }
                DriveStep::Blocked(waiter) => {
                    self.kick();
                    waiter.wait().await;
                }
                DriveStep::Done => return worker.take_agg_state(),
            }
        }
    }

    /// Notifies the pump that new formable demand is queued in `IoScheduler`. With a synchronous
    /// driver (`HostIoDriver::is_synchronous()`) it first executes a bounded batch inline, then
    /// overflows any remaining reads to the background pump.
    pub fn kick(self: &Arc<Self>) {
        self.kick_inner(None);
    }

    /// Like [`Self::kick`], but prefers draining reads for `session_id` first when running
    /// inline on a synchronous driver before falling back to global `take_reads`.
    pub fn kick_for_session(self: &Arc<Self>, session_id: scandal::io::SessionId) {
        self.kick_inner(Some(session_id));
    }

    fn kick_inner(self: &Arc<Self>, session_id: Option<scandal::io::SessionId>) {
        if self.io_driver.is_synchronous() {
            self.drive_inline_sync(INLINE_SYNC_KICK_BUDGET, session_id);
            if !self.scheduler.has_formable_io() {
                return;
            }
        }

        self.telemetry.mark_kick();
        // Fast path: a generation is running, so wake it through a lock-free `ArcSwap` load with
        // no `Arc` refcount traffic. Unleased kicks synchronize with idle retirement.
        if self.active_partitions() != 0 && self.is_background_active() {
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
        session_id: Option<scandal::io::SessionId>,
    ) -> usize {
        if max_reads == 0 {
            return 0;
        }
        let mut reads: Vec<PhysicalRead> =
            Vec::with_capacity(max_reads.min(INLINE_SYNC_TAKE_BATCH));
        let mut executed = 0_usize;
        let mut sync_bytes = 0_usize;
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
        }
        executed
    }

    fn dispatch_async_fallback(self: &Arc<Self>, pr: PhysicalRead) {
        match pump_runtime(self.executor.as_ref()) {
            Ok(handle) => self.dispatch_fallback_on(pr, handle),
            Err(e) => InFlightReadGuard::new(&self.scheduler, &self.telemetry, pr.id)
                .complete(Err(Arc::new(e))),
        }
    }

    fn dispatch_fallback_on(&self, pr: PhysicalRead, handle: &TokioHandle) {
        let guard = InFlightReadGuard::new(&self.scheduler, &self.telemetry, pr.id);
        let drv = Arc::clone(&self.io_driver);
        // A synchronous route can turn async after kick inspected the router. These
        // tasks belong to the same lifetime as reads started in the background loop.
        let id = pr.id;
        // Publish the abort handle before handing over the read. Even if spawn
        // drops the task immediately, completion runs outside the lifecycle lock.
        let (send, receive) = oneshot::channel::<InFlightReadGuard>();
        let task = handle.spawn(async move {
            let Ok(guard) = receive.await else {
                return;
            };
            // Scope release may have raced the handoff from inline dispatch.
            if !guard.sched.retire_if_unused(id) {
                guard.execute(drv, pr).await;
            }
        });
        let mut bg = self.bg.lock();
        if bg.permanently_closed {
            return;
        }
        bg.fallback_reads.retain(|read| !read.handle.is_finished());
        bg.fallback_reads.push(ReadTask {
            id,
            handle: task.abort_handle(),
        });
        drop(bg);
        let _ = send.send(guard);
    }

    fn ensure_background_started(self: &Arc<Self>) -> Arc<Notify> {
        match pump_runtime(self.executor.as_ref()) {
            Ok(handle) => self.start_on(handle),
            Err(e) => {
                // No executor exists. Fail queued reads so their consumers can
                // report the startup failure rather than waiting forever.
                let error = Arc::new(e);
                let mut reads = Vec::new();
                while self.scheduler.take_reads(MAX_PUMP_DRAIN_BATCH, &mut reads) > 0 {
                    for read in reads.drain(..) {
                        self.scheduler.complete(read.id, Err(Arc::clone(&error)));
                    }
                }
                self.active_notify.load_full()
            }
        }
    }

    fn start_on(self: &Arc<Self>, handle: &TokioHandle) -> Arc<Notify> {
        let mut bg = self.bg.lock();
        if bg.permanently_closed {
            return self.active_notify.load_full();
        }
        if let Some(existing) = &bg.active {
            return Arc::clone(&existing.notify);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        self.active_notify.store(Arc::clone(&notify));
        bg.active = Some(ActiveBgWorker {
            stop: Arc::clone(&stop),
            notify: Arc::clone(&notify),
            abort: None,
        });
        self.has_active_bg.store(true, Ordering::Release);
        drop(bg);

        // A shutting-down runtime can drop the future synchronously in spawn.
        // Publish the generation first and never spawn under the lifecycle lock.
        let task = handle.spawn(run_pump_loop(
            GenerationGuard {
                pump: Arc::downgrade(self),
                stop: Arc::clone(&stop),
            },
            Arc::clone(&self.scheduler),
            Arc::clone(&self.io_driver),
            Arc::clone(&self.telemetry),
            Arc::clone(&notify),
        ));
        let mut bg = self.bg.lock();
        if let Some(active) = &mut bg.active
            && Arc::ptr_eq(&active.stop, &stop)
        {
            active.abort = Some(task.abort_handle());
        } else {
            drop(bg);
            task.abort();
        }
        notify
    }

    // Only the pump loop can retire itself. Serialize the idle check with lease
    // acquisition and unleased kicks so a new caller always has a live generation.
    fn retire_if_idle(&self, stop: &AtomicBool) -> bool {
        let mut bg = self.bg.lock();
        if stop.load(Ordering::Acquire) {
            return true;
        }
        if self.active_partitions() != 0
            || self.telemetry.cur_in_flight.load(Ordering::Acquire) != 0
            || self.scheduler.has_formable_io()
        {
            return false;
        }
        self.has_active_bg.store(false, Ordering::Release);
        bg.active = None;
        true
    }

    /// Explicitly cancels this generation and its reads without blocking.
    /// A subsequent kick may start a new generation.
    pub fn stop_background_nonblocking(&self) {
        self.stop(false);
    }

    /// Permanently stop dispatch and cancel issued reads. Cancel the consuming
    /// scans first so queued demand no longer needs a driver.
    pub fn shutdown(&self) {
        self.stop(true);
    }

    fn stop(&self, permanent: bool) {
        let mut bg = self.bg.lock();
        bg.permanently_closed |= permanent;
        self.has_active_bg.store(false, Ordering::Release);
        let reads = mem::take(&mut bg.fallback_reads);
        let active = bg.active.take();
        if let Some(worker) = &active {
            worker.stop.store(true, Ordering::Release);
        }
        drop(bg);
        for read in reads {
            read.handle.abort();
        }
        if let Some(worker) = active {
            worker.notify.notify_one();
            if let Some(abort) = worker.abort {
                abort.abort();
            }
        }
    }
}

impl Drop for SharedIoPump {
    fn drop(&mut self) {
        self.shutdown();
    }
}

// The caller of kick may own a short-lived runtime. Only an explicitly
// supplied, continuously driven host can own work shared across callers.
pub(crate) fn pump_runtime(executor: Option<&TokioHandle>) -> VortexResult<&TokioHandle> {
    if let Some(handle) = executor
        && handle.runtime_flavor() == RuntimeFlavor::MultiThread
    {
        return Ok(handle);
    }
    Ok(fallback_runtime()?.handle())
}

fn fallback_runtime() -> VortexResult<&'static tokio::runtime::Runtime> {
    static FALLBACK_RT: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    match FALLBACK_RT.get_or_init(|| {
        TokioBuilder::new_multi_thread()
            .thread_name("scandal-io")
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

/// RAII guard ensuring every popped [`PhysicalRead`] is completed back into [`IoScheduler`] even
/// if the pump loop exits early (`stop` flag) or its Tokio task is aborted (`AbortHandle::abort`).
struct InFlightReadGuard {
    sched: Arc<IoScheduler>,
    telem: Arc<SharedPumpTelemetry>,
    id: PhysicalReadId,
    completed: bool,
}

impl InFlightReadGuard {
    fn new(sched: &Arc<IoScheduler>, telem: &Arc<SharedPumpTelemetry>, id: PhysicalReadId) -> Self {
        Self {
            sched: Arc::clone(sched),
            telem: Arc::clone(telem),
            id,
            completed: false,
        }
    }

    async fn execute(self, driver: Arc<dyn HostIoDriver>, read: PhysicalRead) {
        let res = driver
            .execute_read_with_scheduler(read, Some(&self.sched))
            .await;
        self.complete(res);
    }

    fn complete(mut self, res: SharedVortexResult<ReadResult>) {
        self.completed = true;
        let nbytes = res.as_ref().map_or(0, |r| r.bytes.len());
        // A woken consumer may immediately publish its final snapshot.
        self.telem.record_bytes(nbytes);
        self.sched.complete(self.id, res);
        self.finish();
    }

    fn finish(&self) {
        self.telem.cur_in_flight.fetch_sub(1, Ordering::AcqRel);
        if self.telem.cur_in_flight.load(Ordering::Acquire) == 0 {
            self.sched.notify_driver();
        }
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
            self.finish();
        }
    }
}

#[derive(Clone)]
struct ReadTask {
    id: PhysicalReadId,
    handle: AbortHandle,
}

impl ReadTask {
    fn cancel_unused(tasks: &mut Vec<Self>, sched: &IoScheduler) {
        tasks.retain(|task| {
            if task.handle.is_finished() {
                return false;
            }
            // Disconnect the old read under the demand lock before asking
            // Tokio to cancel it. New subscribers must get a fresh read.
            if sched.retire_if_unused(task.id) {
                task.handle.abort();
                return false;
            }
            true
        });
    }
}

struct AbortOnDrop(Vec<ReadTask>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for h in &self.0 {
            h.handle.abort();
        }
    }
}

async fn run_pump_loop(
    generation: GenerationGuard,
    sched: Arc<IoScheduler>,
    driver: Arc<dyn HostIoDriver>,
    telem: Arc<SharedPumpTelemetry>,
    notify: Arc<Notify>,
) {
    let GenerationGuard { pump, stop } = &generation;
    let mut spawned = AbortOnDrop(Vec::new());
    let mut orphan_epoch = 0;
    let mut scratch: Vec<PhysicalRead> = Vec::with_capacity(MAX_PUMP_DRAIN_BATCH);
    let mut next_prune = MAX_PUMP_DRAIN_BATCH;

    loop {
        if stop.load(Ordering::Acquire) {
            break;
        }

        telem.consume_wake_lag();

        // Snapshot `driver_waiter` BEFORE draining `take_reads` to close the Dekker wakeup window:
        // any `IoScope::flush` occurring during or after `take_reads` bumps the epoch past
        // `driver_waiter`, so waiting below will complete immediately.
        let driver_waiter: Waiter = sched.driver_waiter();
        // A permit held outside the scheduler can be the last obstacle to
        // dispatch. Its release advances only the budget epoch.
        let budget_waiter = sched.budget().map(SegmentBudget::waiter);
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
                spawned.0.retain(|h| !h.handle.is_finished());
                next_prune = (spawned.0.len() * 2).max(MAX_PUMP_DRAIN_BATCH);
            }
            for pr in scratch.drain(..) {
                let id = pr.id;
                if sync_driver && let Some(res) = driver.execute_read_sync(pr.clone()) {
                    let nbytes = res.as_ref().map_or(0, |r| r.bytes.len());
                    telem.record_bytes(nbytes);
                    telem.cur_in_flight.fetch_sub(1, Ordering::AcqRel);
                    sched.complete(id, res);
                } else {
                    let guard = InFlightReadGuard::new(&sched, &telem, id);
                    let read = guard.execute(Arc::clone(&driver), pr);
                    spawned.0.push(ReadTask {
                        id,
                        handle: tokio::spawn(read).abort_handle(),
                    });
                }
            }
        }

        if stop.load(Ordering::Acquire) {
            break;
        }
        let epoch = sched.orphan_epoch();
        if orphan_epoch != epoch {
            orphan_epoch = epoch;
            ReadTask::cancel_unused(&mut spawned.0, &sched);
            if let Some(owner) = pump.upgrade() {
                // Keep originals registered for shutdown, but never acquire a
                // demand lock while holding the pump's lifecycle lock.
                let mut fallback = owner.bg.lock().fallback_reads.clone();
                ReadTask::cancel_unused(&mut fallback, &sched);
            }
        }
        if telem.active_partitions.load(Ordering::Acquire) == 0
            && telem.cur_in_flight.load(Ordering::Acquire) == 0
            && pump
                .upgrade()
                .is_none_or(|owner| owner.retire_if_idle(stop))
        {
            break;
        }
        if driver_waiter.has_advanced() {
            continue;
        }

        let notified = notify.notified();
        if stop.load(Ordering::Acquire) {
            break;
        }
        // Include seeds temporarily off the queue in a concurrent drain.
        // Drop both registrations when a lease release or another arm wins.
        let budget_waiter = budget_waiter.filter(|_| sched.has_waiting_demand());
        tokio::select! {
            biased;
            () = notified => {}
            () = driver_waiter.wait() => {}
            () = async {
                match &budget_waiter {
                    Some(waiter) => waiter.wait().await,
                    None => std::future::pending().await,
                }
            } => {}
        }
    }
}

/// One partition's interest in a scan. Other scans and metadata guards can
/// share this pump without participating in this scan's cancellation decision.
pub(crate) struct PartitionLease {
    pump: Arc<SharedIoPump>,
    scan: Option<Arc<Scan>>,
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
        let mut bg = self.pump.bg.lock();
        let last_for_scan = self.scan.as_ref().is_some_and(|scan| {
            match bg.scan_leases.entry(Arc::as_ptr(scan).addr()) {
                Entry::Occupied(mut entry) if *entry.get() > 1 => {
                    *entry.get_mut() -= 1;
                    false
                }
                Entry::Occupied(entry) => {
                    entry.remove();
                    true
                }
                Entry::Vacant(_) => unreachable!("released an unregistered lease"),
            }
        });
        let prev = self
            .pump
            .telemetry
            .active_partitions
            .fetch_sub(1, Ordering::AcqRel);
        drop(bg);
        if last_for_scan
            && !self.completed_cleanly
            && let Some(scan) = &self.scan
        {
            scan.cancel();
        }
        if prev == 1 {
            self.pump.active_notify.load().notify_one();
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
    use std::sync::atomic::Ordering;
    use std::task::Poll;
    use std::time::Duration;

    use bytes::Bytes;
    use futures::future::BoxFuture;
    use tokio::runtime::Builder as TokioBuilder;
    use tokio::sync::Notify;
    use tokio::time::timeout;
    use vortex_error::{SharedVortexResult, VortexResult, vortex_err};

    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::DType;
    use vortex_buffer::ByteBuffer;

    use super::INLINE_SYNC_KICK_BUDGET;
    use crate::SharedIoPump;
    use scandal::budget::SegmentBudget;
    use scandal::compile::Blueprint;
    use scandal::format::ScanSpec;
    use scandal::host::{HostIoDriver, MemoryObjectDriver};
    use scandal::io::{
        ByteRead, IoIntent, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalRead,
        Priority, ReadBatchBuilder, ReadBatchStep, ReadResult, ReadTarget,
    };
    use scandal::plan::ConstantLeaf;
    use scandal::scan::{OrderMode, Scan};

    #[derive(Debug, Default)]
    struct GatedDriver {
        fallback: bool,
        started: Notify,
        finish: Notify,
    }

    impl HostIoDriver for GatedDriver {
        fn is_synchronous(&self) -> bool {
            self.fallback
        }

        fn execute_read<'a>(
            &'a self,
            _pr: PhysicalRead,
        ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
            Box::pin(async {
                self.started.notify_one();
                self.finish.notified().await;
                Ok(ReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(0x55, 64)),
                    None,
                ))
            })
        }

        fn drive_sync(&self, _scheduler: &IoScheduler, _max_batch: usize) -> usize {
            unreachable!()
        }
    }

    fn scan_on(scheduler: &Arc<IoScheduler>) -> VortexResult<Arc<Scan>> {
        Scan::open_with_scheduler(
            ConstantLeaf::null(DType::Null, 1).into_plan(),
            ScanSpec::new(Arc::new(Blueprint::project_all(&DType::Null, None))),
            Arc::clone(scheduler),
            OrderMode::Unordered,
        )
        .map(Arc::new)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn external_permit_release_resumes_parked_pump_without_a_kick() -> VortexResult<()> {
        let budget = SegmentBudget::new(64);
        let permit = budget.try_force_acquire(64)?;
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
        let object = scheduler.register(ObjectSpec::nvme("blocked", Some(64)));
        let driver = Arc::new(MemoryObjectDriver::new());
        driver.insert(object, Bytes::from_static(&[7; 64]));
        let pump = SharedIoPump::new(Arc::clone(&scheduler), driver);
        let scope = scheduler.scope();
        let mut session = scope.session();
        let _ = session.submit(
            ReadTarget::new(object, ByteRead::range(0, 64)),
            IoIntent::Fetch(Priority::Demand),
        );
        scope.flush(&mut session);

        // Keep the pump on this runtime. Once this task runs again after the
        // kick was consumed, the pump has finished its drain and parked.
        pump.start_on(&tokio::runtime::Handle::current());
        pump.kick();
        let mut completions = Vec::new();
        timeout(Duration::from_secs(2), async {
            while pump.metrics().pump_wakes == 0 {
                tokio::task::yield_now().await;
            }
            assert!(scheduler.has_formable_io());
            let waiter = session.waiter();
            drop(permit);
            waiter.wait().await;
        })
        .await
        .map_err(|e| vortex_err!("budget release failed to resume dispatch: {e}"))?;
        assert_eq!(session.poll_completions(&mut completions), 1);
        assert!(completions[0].result.is_ok());
        Ok(())
    }

    #[test]
    fn shared_reads_progress_across_parked_and_dropped_runtimes() -> VortexResult<()> {
        let runtime = || {
            TokioBuilder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| vortex_err!("tokio runtime: {e}"))
        };
        for fallback in [false, true] {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
            let object = scheduler.register(ObjectSpec::nvme("parked", Some(64)));
            let driver = Arc::new(GatedDriver {
                fallback,
                ..Default::default()
            });
            let pump =
                SharedIoPump::new(Arc::clone(&scheduler), Arc::<GatedDriver>::clone(&driver));
            for (multi_thread, drop_runtime) in [(false, false), (false, true), (true, true)] {
                let first = if multi_thread {
                    TokioBuilder::new_multi_thread()
                        .worker_threads(1)
                        .enable_all()
                        .build()
                        .map_err(|e| vortex_err!("tokio runtime: {e}"))?
                } else {
                    runtime()?
                };
                let scope = scheduler.scope();
                let mut session = scope.session();
                first.block_on(async {
                    let _lease = pump.acquire_lease(scan_on(&scheduler)?);
                    let _ = session.submit(
                        ReadTarget::new(object, ByteRead::range(0, 64)),
                        IoIntent::Fetch(Priority::Demand),
                    );
                    scope.flush(&mut session);
                    pump.kick();
                    timeout(Duration::from_secs(2), driver.started.notified())
                        .await
                        .map_err(|e| vortex_err!("initial read stalled: {e}"))
                })?;
                if drop_runtime {
                    drop(first);
                }
                // The first runtime will never be driven again. Keep the live
                // demand and finish its read from an independent runtime.
                runtime()?.block_on(async {
                    let _lease = pump.acquire_lease(scan_on(&scheduler)?);
                    pump.kick();
                    driver.finish.notify_one();
                    let mut completions = Vec::new();
                    timeout(Duration::from_secs(2), async {
                        loop {
                            let waiter = session.waiter();
                            if session.poll_completions(&mut completions) != 0 {
                                break;
                            }
                            waiter.wait().await;
                        }
                    })
                    .await
                    .map_err(|e| vortex_err!("runtime handoff stalled: {e}"))?;
                    assert_eq!(completions.len(), 1);
                    assert!(completions[0].result.is_ok());
                    Ok::<(), vortex_error::VortexError>(())
                })?;
            }
            assert_eq!(pump.metrics().physical_gets, 3);
        }
        Ok(())
    }

    #[test]
    fn cancelled_generation_before_first_poll_does_not_absorb_the_next_kick() -> VortexResult<()> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let pump = SharedIoPump::new(Arc::clone(&scheduler), Arc::new(GatedDriver::default()));
        let _lease = pump.acquire_lease(scan_on(&scheduler)?);
        let rt = TokioBuilder::new_current_thread()
            .build()
            .map_err(|e| vortex_err!("tokio runtime: {e}"))?;
        let old = pump.start_on(rt.handle());
        drop(rt);
        assert!(!pump.is_background_active());
        pump.kick();
        assert!(pump.is_background_active());
        assert!(!Arc::ptr_eq(&old, &pump.active_notify.load_full()));
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn last_lease_can_hand_an_issued_read_to_a_new_scan() -> VortexResult<()> {
        for fallback in [false, true] {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
            let object = scheduler.register(ObjectSpec::nvme("handoff", Some(64)));
            let driver = Arc::new(GatedDriver {
                fallback,
                ..Default::default()
            });
            let pump =
                SharedIoPump::new(Arc::clone(&scheduler), Arc::<GatedDriver>::clone(&driver));
            let issue = |scope: &scandal::io::IoScope| {
                let mut session = scope.session();
                let _ = session.submit(
                    ReadTarget::new(object, ByteRead::range(0, 64)),
                    IoIntent::Fetch(Priority::Demand),
                );
                scope.flush(&mut session);
                pump.kick();
                session
            };

            let first = pump.acquire_lease(scan_on(&scheduler)?);
            // Run the orphan sweep on the test thread for a deterministic
            // release + rejoin sequence before the sweep gets another turn.
            pump.start_on(&tokio::runtime::Handle::current());
            let first_scope = scheduler.scope();
            let first_session = issue(&first_scope);
            timeout(Duration::from_secs(2), driver.started.notified())
                .await
                .map_err(|e| vortex_err!("first read did not start: {e}"))?;

            // No Tokio poll between the final release and the second subscription.
            drop(first_session);
            drop(first_scope);
            drop(first);
            let second = pump.acquire_lease(scan_on(&scheduler)?);
            let second_scope = scheduler.scope();
            let mut session = issue(&second_scope);
            driver.finish.notify_one();
            let mut completions = Vec::new();
            timeout(Duration::from_secs(2), async {
                loop {
                    let waiter = session.waiter();
                    if session.poll_completions(&mut completions) != 0 {
                        break;
                    }
                    waiter.wait().await;
                }
            })
            .await
            .map_err(|e| vortex_err!("handoff stalled: {e}"))?;
            assert_eq!(completions.len(), 1);
            assert!(completions[0].result.is_ok());
            assert_eq!(pump.metrics().physical_gets, 1);
            drop(second);
            drop(second_scope);

            // Start another read, then release its final scope after both
            // leases have departed. The driver will never complete it itself.
            let scan = scan_on(&scheduler)?;
            let lease = pump.acquire_lease(Arc::clone(&scan));
            let sibling = pump.acquire_lease(Arc::clone(&scan));
            let unrelated = pump.acquire_lease(scan_on(&scheduler)?);
            let metadata = pump.acquire_activity(None);
            let scope = scheduler.scope();
            let _session = issue(&scope);
            timeout(Duration::from_secs(2), driver.started.notified())
                .await
                .map_err(|e| vortex_err!("next read did not start: {e}"))?;
            drop(lease);
            assert!(!scan.is_cancelled());
            drop(sibling);
            assert!(scan.is_cancelled());
            drop(unrelated);
            assert_eq!(pump.active_partitions(), 1);
            drop(metadata);
            tokio::task::yield_now().await;
            assert_eq!(scheduler.in_flight_reads(), 1);
            drop(scope);
            timeout(Duration::from_secs(2), async {
                while pump.is_background_active() || scheduler.has_pending_io() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .map_err(|e| vortex_err!("orphaned read did not retire: {e}"))?;
            assert_eq!(scheduler.in_flight_bytes(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn stopping_pump_cancels_pending_fallback_on_live_runtime() -> VortexResult<()> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
        let object = scheduler.register(ObjectSpec::nvme("fallback", Some(64)));
        let driver = Arc::new(GatedDriver {
            fallback: true,
            ..Default::default()
        });
        let pump = SharedIoPump::new(Arc::clone(&scheduler), Arc::<GatedDriver>::clone(&driver));
        let scope = scheduler.scope();
        let mut session = scope.session();
        for shutdown in [false, true] {
            let _ = session.submit(
                ReadTarget::new(object, ByteRead::range(0, 64)),
                IoIntent::Fetch(Priority::Demand),
            );
            scope.flush(&mut session);
            pump.kick();
            timeout(Duration::from_secs(2), driver.started.notified())
                .await
                .map_err(|e| vortex_err!("fallback failed to start: {e}"))?;
            assert_eq!(scheduler.in_flight_reads(), 1);
            if shutdown {
                pump.shutdown();
            } else {
                pump.stop_background_nonblocking();
            }
            timeout(Duration::from_secs(2), async {
                while scheduler.has_pending_io()
                    || pump.telemetry.cur_in_flight.load(Ordering::Acquire) != 0
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .map_err(|e| vortex_err!("fallback still running: {e}"))?;
            assert_eq!(scheduler.in_flight_bytes(), 0);
            assert_eq!(pump.telemetry.cur_in_flight.load(Ordering::Acquire), 0);
            let mut completions = Vec::new();
            assert_eq!(session.poll_completions(&mut completions), 1);
            assert!(completions[0].result.is_err());
        }
        Ok(())
    }

    #[test]
    fn fallback_cancelled_before_first_poll_releases_submission() -> VortexResult<()> {
        let rt = TokioBuilder::new_current_thread()
            .build()
            .map_err(|e| vortex_err!("tokio runtime: {e}"))?;
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj = sched.register(ObjectSpec::nvme("fallback", Some(64)));
        let pump = SharedIoPump::new(Arc::clone(&sched), Arc::new(MemoryObjectDriver::new()));
        let scope = sched.scope();
        let mut session = scope.session();
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(0, 64)),
            IoIntent::Fetch(Priority::Demand),
        );
        scope.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(sched.take_reads(1, &mut reads), 1);
        assert_eq!(sched.admission().submitted_bytes, 64);
        pump.telemetry.on_dispatch_batch(1);
        pump.dispatch_fallback_on(reads.remove(0), rt.handle());
        drop(rt);
        assert_eq!(sched.admission().submitted_bytes, 0);
        assert_eq!(pump.telemetry.cur_in_flight.load(Ordering::Acquire), 0);
        let mut completions = Vec::new();
        assert_eq!(session.poll_completions(&mut completions), 1);
        assert!(completions[0].result.is_err());
        Ok(())
    }

    #[test]
    fn kick_sync_caps_inline_drain_and_completes_overflow_reads() -> VortexResult<()> {
        let rt = TokioBuilder::new_multi_thread()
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
            let mut sess = scope.session();
            let mut builder = ReadBatchBuilder::with_capacity(total_reads);
            for i in 0..total_reads {
                let off = u64::try_from(i * 4096).unwrap_or(0);
                builder.add_fetch(ReadTarget::new(obj, ByteRead::range(off, 64)));
            }
            let batch = sess.submit_batch(builder, Priority::Demand);
            scope.flush(&mut sess);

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
