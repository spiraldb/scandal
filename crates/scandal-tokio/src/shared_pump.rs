//! Shared host-side driver for one I/O scheduler. Activity guards keep
//! transport available independently of run membership. A background generation drains issued reads
//! until idle, including reads joined by a new scan during a partition handoff.

use std::fmt;
use std::future::poll_fn;
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::Poll;
use std::time::Instant;

use arc_swap::ArcSwap;
use parking_lot::Mutex;
use tokio::runtime::{Builder as TokioBuilder, Handle as TokioHandle, RuntimeFlavor};
use tokio::sync::Notify;
use tokio::task::AbortHandle;
use vortex_error::{SharedVortexResult, VortexResult, vortex_err};

use crate::stream::Turn;
use scandal::io::{IoScheduler, PhysicalRead, PhysicalReadId, PhysicalReadResult};
use scandal::operator::scan::{AccumulatorSet, Scan, ScanWorkerProgress};
use scandal::sync::Waiter;
use vortex_array::ExecutionCtx;

use scandal::host::{HostIoDriver, ReadCompletion};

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
    /// Scheduler reads dispatched to the driver, including cache hits.
    pub physical_gets: u64,
    /// Returned payload bytes. Storage widening below the driver is excluded.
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

// Keep frequent kick timestamps away from read completions and lifetime
// counters, which may be changing on different executor threads.
#[derive(Debug)]
#[repr(align(64))]
struct WakeLag {
    epoch_start: Instant,
    pending_wake_ns: AtomicU64,
    wake_to_dispatch_ns_sum: AtomicU64,
    wake_to_dispatch_ns_max: AtomicU64,
}

#[derive(Debug)]
#[repr(align(64))]
struct CachePadded<T>(T);

impl<T> std::ops::Deref for CachePadded<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        &self.0
    }
}

#[derive(Debug)]
#[repr(align(64))]
struct HotCounters {
    pump_wakes: AtomicU64,
    physical_gets: AtomicU64,
    bytes_read: AtomicU64,
    tasks: CachePadded<AtomicUsize>,
}

#[derive(Debug)]
struct SharedPumpTelemetry {
    wake: WakeLag,
    active_transport_users: AtomicUsize,
    // Operations belonging to this pump can outlive a generation.
    // Physical reservations (including other hosts) live in IoScheduler.
    scheduler: Weak<IoScheduler>,
    max_in_flight_reads: AtomicUsize,
    hot: HotCounters,
}

impl SharedPumpTelemetry {
    fn new(scheduler: &Arc<IoScheduler>) -> Self {
        Self {
            scheduler: Arc::downgrade(scheduler),
            active_transport_users: AtomicUsize::new(0),
            wake: WakeLag {
                epoch_start: Instant::now(),
                pending_wake_ns: AtomicU64::new(0),
                wake_to_dispatch_ns_sum: AtomicU64::new(0),
                wake_to_dispatch_ns_max: AtomicU64::new(0),
            },
            max_in_flight_reads: AtomicUsize::new(0),
            hot: HotCounters {
                pump_wakes: AtomicU64::new(0),
                physical_gets: AtomicU64::new(0),
                bytes_read: AtomicU64::new(0),
                tasks: CachePadded(AtomicUsize::new(0)),
            },
        }
    }

    #[inline]
    fn now_ns(&self) -> u64 {
        u64::try_from(self.wake.epoch_start.elapsed().as_nanos())
            .unwrap_or(u64::MAX)
            .max(1)
    }

    #[inline]
    fn mark_kick(&self) {
        // Every partition kicks after every compute step: skip the clock read and the RMW on this
        // shared cache line while a wake is already pending (the common case under load).
        if self.wake.pending_wake_ns.load(Ordering::Relaxed) != 0 {
            return;
        }
        let now = self.now_ns();
        let _ =
            self.wake
                .pending_wake_ns
                .compare_exchange(0, now, Ordering::AcqRel, Ordering::Relaxed);
    }

    #[inline]
    fn consume_wake_lag(&self) {
        if self.wake.pending_wake_ns.load(Ordering::Relaxed) == 0 {
            return;
        }
        let kicked_at = self.wake.pending_wake_ns.swap(0, Ordering::AcqRel);
        if kicked_at > 0 {
            let lag = self.now_ns().saturating_sub(kicked_at);
            self.hot.pump_wakes.fetch_add(1, Ordering::Relaxed);
            self.wake
                .wake_to_dispatch_ns_sum
                .fetch_add(lag, Ordering::Relaxed);
            let _ = self
                .wake
                .wake_to_dispatch_ns_max
                .fetch_max(lag, Ordering::Relaxed);
        }
    }

    #[inline]
    fn record_bytes(&self, nbytes: usize) {
        if nbytes > 0 {
            self.hot
                .bytes_read
                .fetch_add(u64::try_from(nbytes).unwrap_or(0), Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> IoPumpMetrics {
        IoPumpMetrics {
            pump_wakes: self.hot.pump_wakes.load(Ordering::Acquire),
            physical_gets: self.hot.physical_gets.load(Ordering::Acquire),
            bytes_read: self.hot.bytes_read.load(Ordering::Acquire),
            max_in_flight_reads: self.max_in_flight_reads.load(Ordering::Acquire),
            wake_to_dispatch_ns_sum: self.wake.wake_to_dispatch_ns_sum.load(Ordering::Relaxed),
            wake_to_dispatch_ns_max: self.wake.wake_to_dispatch_ns_max.load(Ordering::Relaxed),
        }
    }
}

struct ActiveBgWorker {
    // An inline miss belongs to this generation before its first poll.
    // The same task set owns every asynchronous transfer after that.
    pending: Vec<(PhysicalRead, PumpRead)>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    abort: Option<AbortHandle>,
}

/// Installed before spawning so even cancellation before the first poll clears
/// the registration. A host runtime may shut down while other scans still use
/// the scheduler from another runtime.
struct PumpGenerationGuard {
    pump: Weak<SharedIoPump>,
    stop: Arc<AtomicBool>,
}

impl Drop for PumpGenerationGuard {
    fn drop(&mut self) {
        let Some(pump) = self.pump.upgrade() else {
            return;
        };
        let mut bg = pump.bg.lock();
        if !bg
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(&active.stop, &self.stop))
        {
            return;
        }
        let retired = bg.take();
        pump.has_active_bg.store(false, Ordering::Release);
        drop(bg);
        drop(retired);
        // A concurrent kick may have observed this generation before it died.
        // Never try to restart on the runtime that's currently shutting down.
        if (pump.scheduler.needs_driver() || pump.telemetry.hot.tasks.load(Ordering::Acquire) != 0)
            && let Ok(rt) = fallback_runtime()
        {
            pump.start_on(rt.handle()).notify_one();
        }
    }
}

/// A shared physical I/O driver. Execution participation belongs to the scan.
pub struct SharedIoPump {
    scheduler: Arc<IoScheduler>,
    io_driver: Arc<dyn HostIoDriver>,
    executor: Option<TokioHandle>,
    telemetry: Arc<SharedPumpTelemetry>,
    /// `Notify` of the current background generation, read lock-free on every [`Self::kick`].
    active_notify: ArcSwap<Notify>,
    has_active_bg: AtomicBool,
    has_pending: AtomicBool,
    permanently_closed: AtomicBool,
    bg: Mutex<Option<ActiveBgWorker>>,
}

impl fmt::Debug for SharedIoPump {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedIoPump")
            .field(
                "active_transport_users",
                &self
                    .telemetry
                    .active_transport_users
                    .load(Ordering::Relaxed),
            )
            .field("metrics", &self.metrics())
            .finish_non_exhaustive()
    }
}

impl SharedIoPump {
    /// Drive a format open or expansion to completion. Synchronous reads can
    /// immediately unblock the next step. Asynchronous reads wake the caller.
    pub async fn drive_open<F: Future>(self: &Arc<Self>, future: F) -> F::Output {
        let mut pinned = std::pin::pin!(future);
        poll_fn(|cx| {
            loop {
                if let Poll::Ready(out) = pinned.as_mut().poll(cx) {
                    return Poll::Ready(out);
                }
                let prev_gets = self.metrics().physical_gets;
                self.kick();
                if self.io_driver().is_synchronous() && self.metrics().physical_gets > prev_gets {
                    continue;
                }
                return Poll::Pending;
            }
        })
        .await
    }

    /// Creates a `SharedIoPump` over `scheduler` and `io_driver`.
    ///
    /// Background tasks start on the first asynchronous kick. They belong to
    /// a process-wide two-worker I/O pool so a caller can drop its runtime mid-read.
    /// Rejects drivers from a different scheduler before attaching any work.
    pub fn try_new(
        scheduler: Arc<IoScheduler>,
        io_driver: Arc<dyn HostIoDriver>,
    ) -> VortexResult<Arc<Self>> {
        Self::with_executor(scheduler, io_driver, None)
    }

    pub fn with_executor(
        scheduler: Arc<IoScheduler>,
        io_driver: Arc<dyn HostIoDriver>,
        executor: Option<TokioHandle>,
    ) -> VortexResult<Arc<Self>> {
        io_driver.validate_scheduler(&scheduler)?;
        Ok(Arc::new(Self {
            telemetry: Arc::new(SharedPumpTelemetry::new(&scheduler)),
            scheduler,
            io_driver,
            executor,

            active_notify: ArcSwap::from_pointee(Notify::new()),
            has_active_bg: AtomicBool::new(false),
            has_pending: AtomicBool::new(false),
            permanently_closed: AtomicBool::new(false),
            bg: Mutex::new(None),
        }))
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

    /// Number of currently active transport users attached to this pump.
    #[must_use]
    pub fn active_transport_users(&self) -> usize {
        self.telemetry
            .active_transport_users
            .load(Ordering::Acquire)
    }

    /// Wait for transport settlement after stopping all producers on this scheduler.
    ///
    /// This observes the entire scheduler, including other hosts and cancelled
    /// reads still awaiting acknowledgement. Extra transfer bytes can remain
    /// reserved after the base read settles. This neither drives nor cancels work.
    /// Keep the drivers running and release any inputs needed to make progress.
    /// Returned arrays and caches can still own resident bytes after this returns.
    /// A partition finishing or dropping never waits for this global boundary.
    pub async fn wait_for_idle(&self) {
        loop {
            let changed = self.scheduler.driver_waiter();
            if self.scheduler.is_transport_idle()
                && self.telemetry.hot.tasks.load(Ordering::Acquire) == 0
            {
                return;
            }
            changed.wait().await;
        }
    }

    /// Returns `true` when a background pump task is currently running.
    #[must_use]
    pub fn is_background_active(&self) -> bool {
        self.has_active_bg.load(Ordering::Acquire)
    }

    /// Serialize new transport activity with the generation's idle check.
    pub(crate) fn acquire_activity(self: &Arc<Self>) -> PumpActivityGuard {
        let _guard = self.bg.lock();
        self.telemetry
            .active_transport_users
            .fetch_add(1, Ordering::AcqRel);
        PumpActivityGuard(Arc::clone(self))
    }

    pub(crate) fn validate_attachment(&self, scan: &Scan) -> VortexResult<()> {
        if self.permanently_closed.load(Ordering::Acquire) {
            return Err(vortex_err!("I/O pump has been shut down"));
        }
        if !Arc::ptr_eq(scan.scheduler(), self.scheduler()) {
            return Err(vortex_err!("Scan and I/O pump use different schedulers"));
        }
        Ok(())
    }

    /// Drives a scalar aggregate worker to completion on this shared pump,
    /// returning its accumulated [`AccumulatorSet`] with zero Arrow `RecordBatch` materialization.
    /// Reserve the run when constructing the future so a sibling may be
    /// polled and retired before this future first acquires transport.
    pub fn drive_aggregate(
        self: &Arc<Self>,
        scan: Arc<Scan>,
    ) -> impl Future<Output = VortexResult<AccumulatorSet>> + Send + 'static {
        let lease = self.validate_attachment(&scan).and_then(|()| {
            if !scan.retains_accumulators() {
                return Err(vortex_err!("Expected worker-local scalar accumulators"));
            }
            Ok(scan.acquire_lease())
        });
        let pump = Arc::clone(self);
        async move {
            let resume_lease = lease?;
            // A reserved consumer may remain unpolled across shutdown.
            pump.validate_attachment(resume_lease.scan())?;
            let _activity = pump.acquire_activity();
            let result = pump.drive_partial(resume_lease.scan()).await;
            if result.is_err() {
                resume_lease.scan().cancel();
            }
            result
        }
    }

    async fn drive_partial(self: &Arc<Self>, scan: &Scan) -> VortexResult<AccumulatorSet> {
        let mut worker = scan.worker();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut turn = Turn::default();
        loop {
            match turn.drive(self, &mut worker, &mut ctx, false)? {
                ScanWorkerProgress::Compute(_) => unreachable!("drive executes inline"),
                ScanWorkerProgress::Batch(_) => {
                    return Err(vortex_err!("Expected an aggregate scan, got a row batch"));
                }
                ScanWorkerProgress::Yield => {
                    // The executor can retain this future without polling it.
                    worker.pause();
                    self.kick_for_session(worker.session_id());
                    tokio::task::yield_now().await;
                    turn = Turn::default();
                }
                ScanWorkerProgress::Blocked(waiter) => {
                    // Do not synchronously acquire a fresh input grant right before the turn
                    // expires and yields without consuming it.
                    if turn.expired() && self.io_driver.supports_inline_reads() {
                        worker.pause();
                        tokio::task::yield_now().await;
                        turn = Turn::default();
                        continue;
                    }
                    if self.kick_for_blocked_session(worker.session_id(), &waiter) {
                        continue;
                    }
                    waiter.wait().await;
                    turn = Turn::default();
                }
                ScanWorkerProgress::Done => return worker.take_accumulators(),
            }
        }
    }

    /// Notifies the pump that new formable demand is queued in `IoScheduler`. When the driver
    /// supports inline reads it first tries a bounded batch on the caller, then
    /// overflows any remaining reads to the background pump.
    pub fn kick(self: &Arc<Self>) {
        let _ = self.kick_inner(None);
    }

    /// Like [`Self::kick`], but prefers draining reads for `session_id` first when running
    /// inline on a synchronous driver before falling back to global `take_reads`.
    pub fn kick_for_session(self: &Arc<Self>, session_id: scandal::io::SessionId) {
        let _ = self.kick_inner(Some(session_id));
    }

    /// Drives pending I/O for a worker about to park on `waiter`, returning `true` if
    /// `waiter.has_advanced()` became true and the caller can retry immediately.
    ///
    /// Avoids double `kick()` overhead on async and cached-async drivers: only falls back to a
    /// global kick when the driver supports inline reads, the session-scoped kick did not already
    /// wake or hand off to the background pump, and queued reads remain (for example a shared read
    /// seeded by a peer session on a synchronous driver).
    pub(crate) fn kick_for_blocked_session(
        self: &Arc<Self>,
        session_id: scandal::io::SessionId,
        waiter: &Waiter,
    ) -> bool {
        if self.io_driver.supports_inline_reads() && self.io_driver.is_synchronous() {
            let (executed, handed_off, had_error) =
                self.drive_inline_sync(INLINE_SYNC_KICK_BUDGET, Some(session_id));
            if waiter.has_advanced() {
                if !handed_off
                    && (had_error
                        || executed >= INLINE_SYNC_KICK_BUDGET
                        || !self.in_flight_is_inline_only())
                {
                    self.wake_background_if_needed(executed);
                }
                return true;
            }
            if !handed_off {
                let _ = self.kick_inner(None);
                return waiter.has_advanced();
            }
            return false;
        }
        let _ = self.kick_inner(Some(session_id));
        waiter.has_advanced()
    }

    #[inline]
    fn in_flight_is_inline_only(&self) -> bool {
        self.scheduler.non_inline_in_flight_reads() == 0
    }

    fn wake_background_if_needed(self: &Arc<Self>, executed: usize) -> bool {
        let queue_empty = !self.scheduler.has_queued_reads();
        if queue_empty
            && executed > 0
            && self.telemetry.wake.pending_wake_ns.load(Ordering::Relaxed) != 0
        {
            self.telemetry
                .wake
                .pending_wake_ns
                .store(0, Ordering::Release);
        }
        if queue_empty && self.in_flight_is_inline_only() {
            return false;
        }
        self.telemetry.mark_kick();
        if self.active_transport_users() != 0 && self.is_background_active() {
            self.active_notify.load().notify_one();
            return true;
        }
        self.ensure_background_started().notify_one();
        true
    }

    /// Returns `true` when this kick handed off to or woke the background pump.
    fn kick_inner(self: &Arc<Self>, session_id: Option<scandal::io::SessionId>) -> bool {
        if self.permanently_closed.load(Ordering::Acquire) {
            return false;
        }
        if self.io_driver.supports_inline_reads() {
            let (executed, handed_off, had_error) =
                self.drive_inline_sync(INLINE_SYNC_KICK_BUDGET, session_id);
            if handed_off {
                return true;
            }
            // On pure synchronous drivers, a session-scoped kick that drained its own session
            // (`executed < budget`, including `executed == 0` when a peer already drained it, and
            // no retryable error that could requeue a peer's coalesced chunk) must not wake the
            // background pump just because another active worker's session has queued reads.
            // Blocked workers still fall back to global `kick_inner(None)` via
            // `kick_for_blocked_session`.
            let session_drained_sync = self.io_driver.is_synchronous()
                && session_id.is_some()
                && executed < INLINE_SYNC_KICK_BUDGET
                && !had_error;
            if session_drained_sync {
                if self.telemetry.wake.pending_wake_ns.load(Ordering::Relaxed) != 0
                    && !self.scheduler.has_queued_reads()
                {
                    self.telemetry
                        .wake
                        .pending_wake_ns
                        .store(0, Ordering::Release);
                }
                if self.in_flight_is_inline_only() {
                    return false;
                }
            } else {
                return self.wake_background_if_needed(executed);
            }
        }

        self.telemetry.mark_kick();
        // Fast path: a generation is running, so wake it through a lock-free `ArcSwap` load with
        // no `Arc` refcount traffic. One-shot kicks synchronize with idle retirement.
        if self.active_transport_users() != 0 && self.is_background_active() {
            self.active_notify.load().notify_one();
            return true;
        }
        self.ensure_background_started().notify_one();
        true
    }

    /// Executes up to `max_reads` formable reads inline on the calling thread, dequeuing
    /// [`INLINE_SYNC_TAKE_BATCH`] per `take_reads` so the per-object scheduler lock is taken once
    /// per batch rather than once per read. Returns `(executed, handed_off_to_bg, had_error)`.
    fn drive_inline_sync(
        self: &Arc<Self>,
        max_reads: usize,
        session_id: Option<scandal::io::SessionId>,
    ) -> (usize, bool, bool) {
        if max_reads == 0 {
            return (0, false, false);
        }
        let mut executed = 0;
        let mut handed_off = false;
        let mut had_error = false;
        let mut inline = InlineBatch::new(&self.telemetry);
        while executed < max_reads && !self.permanently_closed.load(Ordering::Acquire) {
            if !self.scheduler.has_formable_io() {
                break;
            }
            let batch_limit = (max_reads - executed).min(INLINE_SYNC_TAKE_BATCH);
            let reads = self.scheduler.issue_inline_reads(session_id, batch_limit);
            if reads.len() == 0 {
                break;
            }
            // Keep fallback operations in this scope until all inline calls
            // survive. A panic then retires the whole unsubmitted tail.
            let mut fallback = Vec::new();
            for (pr, ack) in reads {
                if self.permanently_closed.load(Ordering::Acquire) {
                    break;
                }
                executed += 1;
                if let Some((pr, guard)) =
                    inline.try_read(self.io_driver.as_ref(), pr, ack, Some(&mut had_error))
                {
                    fallback.push((pr, guard));
                }
            }
            if !fallback.is_empty() {
                let generation = self.ensure_background_started();
                self.handoff(&generation, fallback);
                handed_off = true;
                break;
            }
        }
        if executed > 0 {
            self.telemetry
                .hot
                .pump_wakes
                .fetch_add(1, Ordering::Relaxed);
        }
        (executed, handed_off, had_error)
    }

    fn handoff(&self, generation: &Arc<Notify>, mut reads: Vec<(PhysicalRead, PumpRead)>) {
        {
            let mut bg = self.bg.lock();
            let Some(active) = bg.as_mut().filter(|a| Arc::ptr_eq(&a.notify, generation)) else {
                // Stop won the race. Drop acknowledgements after unlocking.
                return;
            };
            active.pending.append(&mut reads);
            self.has_pending.store(true, Ordering::Release);
        }
        generation.notify_one();
    }

    fn ensure_background_started(self: &Arc<Self>) -> Arc<Notify> {
        match pump_runtime(self.executor.as_ref()) {
            Ok(handle) => self.start_on(handle),
            Err(e) => {
                // No executor exists. Fail queued reads so their consumers can
                // report the startup failure rather than waiting forever.
                let error = Arc::new(e);
                loop {
                    let reads = self.scheduler.issue_reads(None, MAX_PUMP_DRAIN_BATCH);
                    if reads.len() == 0 {
                        break;
                    }
                    for (_, ack) in reads {
                        ack.complete(Err(Arc::clone(&error)));
                    }
                }
                self.active_notify.load_full()
            }
        }
    }

    fn start_on(self: &Arc<Self>, handle: &TokioHandle) -> Arc<Notify> {
        let mut bg = self.bg.lock();
        if self.permanently_closed.load(Ordering::Acquire) {
            return self.active_notify.load_full();
        }
        if let Some(existing) = &*bg {
            return Arc::clone(&existing.notify);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        self.active_notify.store(Arc::clone(&notify));
        *bg = Some(ActiveBgWorker {
            pending: Vec::new(),
            stop: Arc::clone(&stop),
            notify: Arc::clone(&notify),
            abort: None,
        });
        self.has_active_bg.store(true, Ordering::Release);
        drop(bg);

        // A shutting-down runtime can drop the future synchronously in spawn.
        // Publish the generation first and never spawn under the lifecycle lock.
        let task = handle.spawn(run_pump_loop(
            PumpGenerationGuard {
                pump: Arc::downgrade(self),
                stop: Arc::clone(&stop),
            },
            Arc::clone(&self.scheduler),
            Arc::clone(&self.io_driver),
            Arc::clone(&self.telemetry),
            Arc::clone(&notify),
        ));
        let mut bg = self.bg.lock();
        if let Some(active) = &mut *bg
            && Arc::ptr_eq(&active.stop, &stop)
        {
            active.abort = Some(task.abort_handle());
        } else {
            drop(bg);
            task.abort();
        }
        notify
    }

    // Only the pump loop can retire itself. Serialize the idle check with activity
    // acquisition and one-shot kicks so a new caller always has a live generation.
    fn retire_if_idle(&self, stop: &AtomicBool) -> bool {
        let mut bg = self.bg.lock();
        if stop.load(Ordering::Acquire) {
            return true;
        }
        if self.active_transport_users() != 0
            || self.telemetry.hot.tasks.load(Ordering::Acquire) != 0
            || self.scheduler.needs_driver()
        {
            return false;
        }
        self.has_active_bg.store(false, Ordering::Release);
        *bg = None;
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
        if permanent {
            self.permanently_closed.store(true, Ordering::Release);
        }
        self.has_active_bg.store(false, Ordering::Release);
        let active = bg.take();
        if let Some(worker) = &active {
            worker.stop.store(true, Ordering::Release);
        }
        drop(bg);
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
        #[expect(
            clippy::disallowed_methods,
            reason = "process-global Tokio host fallback runtime sizing"
        )]
        let workers = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(4)
            .clamp(4, 16);
        TokioBuilder::new_multi_thread()
            .worker_threads(workers)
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

// Inline operations run sequentially. Reuse one activity slot and publish
// their bytes together, even on unwind. A deferred operation takes its
// slot with it, so generation retirement cannot race the handoff.
struct InlineBatch<'a> {
    telemetry: &'a Arc<SharedPumpTelemetry>,
    slot: Option<PumpTask>,
    bytes: usize,
    gets: u64,
}

impl<'a> InlineBatch<'a> {
    fn new(telemetry: &'a Arc<SharedPumpTelemetry>) -> Self {
        Self {
            telemetry,
            slot: None,
            bytes: 0,
            gets: 0,
        }
    }

    fn try_read(
        &mut self,
        driver: &dyn HostIoDriver,
        read: PhysicalRead,
        ack: ReadCompletion,
        had_error: Option<&mut bool>,
    ) -> Option<(PhysicalRead, PumpRead)> {
        self.gets += 1;
        let task = self
            .slot
            .take()
            .unwrap_or_else(|| PumpTask::start(self.telemetry));
        let mut guard = PumpRead { ack, task };
        match driver.execute_read_sync(&read) {
            Some(result) => {
                if result.is_err()
                    && let Some(err_flag) = had_error
                {
                    *err_flag = true;
                }
                self.bytes = self.bytes.saturating_add(guard.ack.complete(result));
                self.slot = Some(guard.task);
                None
            }
            None => {
                guard.ack.promote_to_background();
                Some((read, guard))
            }
        }
    }
}

impl Drop for InlineBatch<'_> {
    fn drop(&mut self) {
        if self.gets > 0 {
            self.telemetry
                .hot
                .physical_gets
                .fetch_add(self.gets, Ordering::Relaxed);
        }
        self.telemetry.record_bytes(self.bytes);
    }
}

// Drop order matters on abort. Finish the host operation before allowing
// the last task to retire this pump generation.
struct PumpRead {
    ack: ReadCompletion,
    task: PumpTask,
}

impl PumpRead {
    fn new(ack: ReadCompletion, telemetry: &Arc<SharedPumpTelemetry>) -> Self {
        telemetry.hot.physical_gets.fetch_add(1, Ordering::Relaxed);
        Self {
            ack,
            task: PumpTask::start(telemetry),
        }
    }

    async fn execute(self, driver: Arc<dyn HostIoDriver>, read: PhysicalRead) {
        let result = driver
            .execute_read_with_scheduler(read, Some(self.ack.scheduler()))
            .await;
        self.complete(result);
    }

    fn complete(self, result: SharedVortexResult<PhysicalReadResult>) {
        let bytes = self.ack.complete(result);
        self.task.0.record_bytes(bytes);
    }
}

struct PumpTask(Arc<SharedPumpTelemetry>);

impl PumpTask {
    fn start(telemetry: &Arc<SharedPumpTelemetry>) -> Self {
        let active = telemetry.hot.tasks.fetch_add(1, Ordering::AcqRel) + 1;
        if active > telemetry.max_in_flight_reads.load(Ordering::Relaxed) {
            telemetry
                .max_in_flight_reads
                .fetch_max(active, Ordering::Relaxed);
        }
        Self(Arc::clone(telemetry))
    }
}

impl Drop for PumpTask {
    fn drop(&mut self) {
        if self.0.hot.tasks.fetch_sub(1, Ordering::AcqRel) == 1
            && let Some(scheduler) = self.0.scheduler.upgrade()
        {
            scheduler.notify_driver();
        }
    }
}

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

tokio::task_local! {
    // Only these tasks are guaranteed to run directly on pump_runtime's
    // multithreaded executor, outside LocalSet or a caller-owned poll.
    pub(crate) static PUMP_READ: ();
}

struct AbortOnDrop(Vec<ReadTask>);

impl AbortOnDrop {
    fn start(&mut self, driver: &Arc<dyn HostIoDriver>, pr: PhysicalRead, guard: PumpRead) {
        let id = pr.id;
        let read = guard.execute(Arc::clone(driver), pr);
        self.0.push(ReadTask {
            id,
            handle: tokio::spawn(PUMP_READ.scope((), read)).abort_handle(),
        });
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for h in &self.0 {
            h.handle.abort();
        }
    }
}

async fn run_pump_loop(
    generation: PumpGenerationGuard,
    sched: Arc<IoScheduler>,
    driver: Arc<dyn HostIoDriver>,
    telem: Arc<SharedPumpTelemetry>,
    notify: Arc<Notify>,
) {
    let PumpGenerationGuard { pump, stop } = &generation;
    let mut spawned = AbortOnDrop(Vec::new());
    let mut orphan_epoch = 0;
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
        let Some(owner) = pump.upgrade() else {
            break;
        };
        let inline = driver.supports_inline_reads();
        let pending = if inline && owner.has_pending.load(Ordering::Acquire) {
            let mut bg = owner.bg.lock();
            let Some(pending) = bg
                .as_mut()
                .filter(|active| Arc::ptr_eq(stop, &active.stop))
                .map(|active| mem::take(&mut active.pending))
            else {
                break;
            };
            owner.has_pending.store(false, Ordering::Release);
            pending
        } else {
            Vec::new()
        };
        if spawned.0.len() >= next_prune {
            spawned.0.retain(|h| !h.handle.is_finished());
            next_prune = (spawned.0.len() * 2).max(MAX_PUMP_DRAIN_BATCH);
        }
        for (pr, guard) in pending {
            if stop.load(Ordering::Acquire) {
                break;
            }
            if !sched.retire_if_unused(pr.id) {
                spawned.start(&driver, pr, guard);
            }
        }
        let batch_cap = if inline {
            INLINE_SYNC_TAKE_BATCH
        } else {
            MAX_PUMP_DRAIN_BATCH
        };

        while !stop.load(Ordering::Acquire) {
            telem.consume_wake_lag();
            let reads = sched.issue_owned_reads(None, batch_cap);
            if reads.len() == 0 {
                break;
            }
            if spawned.0.len() >= next_prune {
                spawned.0.retain(|h| !h.handle.is_finished());
                next_prune = (spawned.0.len() * 2).max(MAX_PUMP_DRAIN_BATCH);
            }
            let mut batch = InlineBatch::new(&telem);
            for (pr, ack) in reads {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                if !inline {
                    spawned.start(&driver, pr, PumpRead::new(ack, &telem));
                } else if let Some((pr, guard)) = batch.try_read(driver.as_ref(), pr, ack, None) {
                    spawned.start(&driver, pr, guard);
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
        }
        if telem.active_transport_users.load(Ordering::Acquire) == 0
            && telem.hot.tasks.load(Ordering::Acquire) == 0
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
        tokio::select! {
            biased;
            () = notified => {}
            () = driver_waiter.wait() => {}
        }
    }
}

/// Holds the transport alive independently of any one scan.
#[derive(Debug)]
pub(crate) struct PumpActivityGuard(Arc<SharedIoPump>);

impl Drop for PumpActivityGuard {
    fn drop(&mut self) {
        let prev = self
            .0
            .telemetry
            .active_transport_users
            .fetch_sub(1, Ordering::AcqRel);
        debug_assert_ne!(prev, 0);
        if prev == 1 {
            self.0.active_notify.load().notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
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

    use super::{INLINE_SYNC_KICK_BUDGET, PumpRead};
    use crate::SharedIoPump;
    use scandal::budget::SegmentBudget;
    use scandal::host::{HostIoDriver, MemoryObjectDriver};
    use scandal::io::{
        ByteRead, FetchPriority, IoIntent, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec,
        PhysicalRead, PhysicalReadResult, ReadBatchBuilder, ReadTarget,
    };
    use scandal::operator::scan::ScanRequest;
    use scandal::operator::scan::{Scan, ScanOrder};
    use scandal::plan::ConstantLeaf;

    #[derive(Debug, Default)]
    struct GatedDriver {
        fallback: bool,
        started: Notify,
        finish: Notify,
    }

    impl HostIoDriver for GatedDriver {
        fn mode(&self) -> scandal::host::IoDriverMode {
            if self.fallback {
                scandal::host::IoDriverMode::Sync
            } else {
                scandal::host::IoDriverMode::Async
            }
        }

        fn execute_read<'a>(
            &'a self,
            _pr: PhysicalRead,
        ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
            Box::pin(async {
                self.started.notify_one();
                self.finish.notified().await;
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(0x55, 64)),
                    None,
                ))
            })
        }

        fn drive_sync(
            &self,
            _scheduler: &IoScheduler,
            _max_batch: usize,
        ) -> vortex_error::VortexResult<usize> {
            unreachable!()
        }
    }

    #[derive(Debug)]
    struct FaultingSync {
        fallback_first: bool,
    }

    impl HostIoDriver for FaultingSync {
        fn mode(&self) -> scandal::host::IoDriverMode {
            scandal::host::IoDriverMode::Sync
        }

        fn execute_read_sync(
            &self,
            read: &PhysicalRead,
        ) -> Option<SharedVortexResult<PhysicalReadResult>> {
            if self.fallback_first && read.read == ByteRead::range(0, 32) {
                return None;
            }
            assert_ne!(read.read, ByteRead::range(32, 32), "injected storage panic");
            Some(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(0, 32)),
                None,
            )))
        }

        fn execute_read(
            &self,
            _: PhysicalRead,
        ) -> BoxFuture<'_, SharedVortexResult<PhysicalReadResult>> {
            unreachable!()
        }
    }

    #[test]
    fn inline_panic_retires_current_and_unstarted_reads_before_restart() {
        for fallback_first in [false, true] {
            inline_panic(fallback_first);
        }
    }

    fn inline_panic(fallback_first: bool) {
        let budget = SegmentBudget::new(256);
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let pump = SharedIoPump::try_new(
            Arc::clone(&scheduler),
            Arc::new(FaultingSync { fallback_first }),
        )
        .unwrap_or_else(|_| unreachable!("standalone driver"));
        let obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("panic"),
            4,
            None,
            None,
        ));
        let scope = scheduler.scope();
        let mut session = scope.session();
        for i in 0..4 {
            let _ = session.submit(
                ReadTarget::new(obj, ByteRead::range(i * 32, 32)),
                IoIntent::Fetch(FetchPriority::Normal),
            );
        }
        scope.flush(&mut session);
        let panic = catch_unwind(AssertUnwindSafe(|| pump.drive_inline_sync(4, None)));
        assert!(panic.is_err());
        assert_eq!(
            pump.metrics().bytes_read,
            if fallback_first { 0 } else { 32 }
        );
        assert_eq!(
            pump.metrics().max_in_flight_reads,
            if fallback_first { 2 } else { 1 }
        );
        assert_eq!(pump.telemetry.hot.tasks.load(Ordering::Acquire), 0);
        assert_eq!(scheduler.non_inline_in_flight_reads(), 0);
        assert!(!scheduler.has_pending_io());
        let mut results = Vec::new();
        assert_eq!(session.poll_completions(&mut results), 4);
        assert_eq!(
            results.iter().filter(|r| r.result.is_ok()).count(),
            usize::from(!fallback_first)
        );
        drop(results);
        assert_eq!(budget.total_bytes(), 0);
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(64, 32)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut session);
        assert_eq!(pump.drive_inline_sync(4, None).0, 1);
        assert!(!scheduler.has_pending_io());
    }

    fn scan_on(scheduler: &Arc<IoScheduler>) -> VortexResult<Arc<Scan>> {
        Scan::open_with_scheduler(
            ConstantLeaf::null(DType::Null, 1).into_plan(),
            ScanRequest::new(None, scandal::plan::Emit::project_all(&DType::Null)),
            Arc::clone(scheduler),
            ScanOrder::Unordered,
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
        let pump = SharedIoPump::try_new(Arc::clone(&scheduler), driver)?;
        let scope = scheduler.scope();
        let mut session = scope.session();
        let _ = session.submit(
            ReadTarget::new(object, ByteRead::range(0, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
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
            let waiter = scope.inbox_waiter(&mut session);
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
                SharedIoPump::try_new(Arc::clone(&scheduler), Arc::<GatedDriver>::clone(&driver))?;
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
                    let _activity = pump.acquire_activity();
                    let _ = session.submit(
                        ReadTarget::new(object, ByteRead::range(0, 64)),
                        IoIntent::Fetch(FetchPriority::Normal),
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
                    let _activity = pump.acquire_activity();
                    pump.kick();
                    driver.finish.notify_one();
                    let mut completions = Vec::new();
                    timeout(Duration::from_secs(2), async {
                        loop {
                            let waiter = scope.inbox_waiter(&mut session);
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
        let pump = SharedIoPump::try_new(Arc::clone(&scheduler), Arc::new(GatedDriver::default()))?;
        let _activity = pump.acquire_activity();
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
                SharedIoPump::try_new(Arc::clone(&scheduler), Arc::<GatedDriver>::clone(&driver))?;
            let issue = |scope: &scandal::io::IoScope| {
                let mut session = scope.session();
                let _ = session.submit(
                    ReadTarget::new(object, ByteRead::range(0, 64)),
                    IoIntent::Fetch(FetchPriority::Normal),
                );
                scope.flush(&mut session);
                pump.kick();
                session
            };

            let first = pump.acquire_activity();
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
            let second = pump.acquire_activity();
            let second_scope = scheduler.scope();
            let mut session = issue(&second_scope);
            driver.finish.notify_one();
            let mut completions = Vec::new();
            timeout(Duration::from_secs(2), async {
                loop {
                    let waiter = second_scope.inbox_waiter(&mut session);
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
            // participants have departed. The driver will never complete it itself.
            let scan = scan_on(&scheduler)?;
            let resume_lease = scan.acquire_lease();
            let sibling = scan.acquire_lease();
            let unrelated = pump.acquire_activity();
            let metadata = pump.acquire_activity();
            let scope = scheduler.scope();
            let _session = issue(&scope);
            timeout(Duration::from_secs(2), driver.started.notified())
                .await
                .map_err(|e| vortex_err!("next read did not start: {e}"))?;
            drop(resume_lease);
            assert!(!scan.is_cancelled());
            drop(sibling);
            assert!(scan.is_cancelled());
            drop(unrelated);
            assert_eq!(pump.active_transport_users(), 1);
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
        let pump =
            SharedIoPump::try_new(Arc::clone(&scheduler), Arc::<GatedDriver>::clone(&driver))?;
        let scope = scheduler.scope();
        let mut session = scope.session();
        for shutdown in [false, true] {
            let _ = session.submit(
                ReadTarget::new(object, ByteRead::range(0, 64)),
                IoIntent::Fetch(FetchPriority::Normal),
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
                    || pump.telemetry.hot.tasks.load(Ordering::Acquire) != 0
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .map_err(|e| vortex_err!("fallback still running: {e}"))?;
            assert_eq!(scheduler.in_flight_bytes(), 0);
            assert_eq!(pump.telemetry.hot.tasks.load(Ordering::Acquire), 0);
            let mut completions = Vec::new();
            assert_eq!(session.poll_completions(&mut completions), 1);
            assert!(completions[0].result.is_err());
        }
        Ok(())
    }

    #[test]
    fn an_inline_handoff_cannot_cross_a_stopped_generation() -> VortexResult<()> {
        let rt = TokioBuilder::new_current_thread()
            .build()
            .map_err(|e| vortex_err!("{e}"))?;
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj = sched.register(ObjectSpec::nvme("handoff", Some(64)));
        let pump = SharedIoPump::try_new(Arc::clone(&sched), Arc::new(MemoryObjectDriver::new()))?;
        let scope = sched.scope();
        let mut session = scope.session();
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(0, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut session);
        let (read, ack) = sched
            .issue_owned_reads(None, 1)
            .next()
            .ok_or_else(|| vortex_err!("missing read"))?;
        let pending = vec![(read, PumpRead::new(ack, &pump.telemetry))];
        let old = pump.start_on(rt.handle());
        pump.stop_background_nonblocking();
        let current = pump.start_on(rt.handle());
        assert!(!Arc::ptr_eq(&old, &current));
        pump.handoff(&old, pending);
        assert_eq!(sched.in_flight_reads(), 0);
        assert_eq!(pump.telemetry.hot.tasks.load(Ordering::Acquire), 0);
        let mut completions = Vec::new();
        assert_eq!(session.poll_completions(&mut completions), 1);
        assert!(completions[0].result.is_err());
        pump.shutdown();
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(0, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut session);
        pump.kick_for_session(session.id());
        pump.kick();
        assert_eq!(sched.resource_snapshot().queued_logical_reads, 1);
        assert_eq!(sched.in_flight_reads(), 0);
        assert!(!pump.is_background_active());
        Ok(())
    }

    #[test]
    fn fallback_cancelled_before_first_poll_releases_submission() -> VortexResult<()> {
        let rt = TokioBuilder::new_current_thread()
            .build()
            .map_err(|e| vortex_err!("tokio runtime: {e}"))?;
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj = sched.register(ObjectSpec::nvme("fallback", Some(64)));
        let pump = SharedIoPump::try_new(Arc::clone(&sched), Arc::new(MemoryObjectDriver::new()))?;
        let scope = sched.scope();
        let mut session = scope.session();
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(0, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut session);
        let (pr, ack) = sched
            .issue_owned_reads(None, 1)
            .next()
            .ok_or_else(|| vortex_err!("read not issued"))?;
        assert_eq!(sched.resource_snapshot().in_flight_bytes, 64);
        let generation = pump.start_on(rt.handle());
        pump.handoff(&generation, vec![(pr, PumpRead::new(ack, &pump.telemetry))]);
        drop(rt);
        assert_eq!(sched.resource_snapshot().in_flight_bytes, 0);
        assert_eq!(pump.telemetry.hot.tasks.load(Ordering::Acquire), 0);
        let mut completions = Vec::new();
        assert_eq!(session.poll_completions(&mut completions), 1);
        assert!(completions[0].result.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn one_kick_covers_a_shared_flight_until_its_final_delivery() -> VortexResult<()> {
        for retry in [true, false] {
            let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let object = io.register(ObjectSpec::nvme("mixed", Some(64)));
            let driver = Arc::new(MemoryObjectDriver::new());
            driver.insert(object, Bytes::from_static(&[7; 64]));
            let pump = SharedIoPump::try_new(Arc::clone(&io), driver)?;
            let first = io.scope();
            let second = io.scope();
            let key = ReadTarget::new(object, ByteRead::range(32, 32));
            let mut reads = ReadBatchBuilder::default();
            reads.add_announce(ReadTarget::new(object, ByteRead::range(0, 32)));
            reads.add_fetch(key);
            let batch = first.submit_batch(&mut first.session(), reads, FetchPriority::Normal);
            let (read, ack) = io
                .issue_owned_reads(None, 1)
                .next()
                .ok_or_else(|| vortex_err!("missing mixed transfer"))?;
            assert_eq!(read.read.len(), 64);
            let mut join = ReadBatchBuilder::default();
            join.add_fetch(key);
            let late = second.submit_batch(&mut second.session(), join, FetchPriority::Normal);
            assert!(!io.has_formable_io());
            pump.kick();
            if retry {
                ack.complete(Err(Arc::new(vortex_err!("wider transfer unavailable"))));
            } else {
                ack.complete(Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(7, 64)),
                    None,
                )));
            }
            timeout(Duration::from_secs(2), async {
                for response in [late, batch] {
                    assert_eq!(response.wait().await?[0].as_host().as_slice(), &[7; 32]);
                }
                while pump.is_background_active() {
                    tokio::task::yield_now().await;
                }
                Ok::<_, vortex_error::VortexError>(())
            })
            .await
            .map_err(|e| vortex_err!("shared delivery or idle retirement stalled: {e}"))??;
            assert_eq!(pump.metrics().physical_gets, u64::from(retry));
        }
        Ok(())
    }

    #[tokio::test]
    async fn single_kick_drives_an_object_parked_behind_another_host() -> VortexResult<()> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let object = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("mem://parked"),
            1,
            None,
            Some(128),
        ));
        let driver = Arc::new(MemoryObjectDriver::new());
        driver.insert(object, Bytes::from_static(&[7; 128]));
        let pump = SharedIoPump::try_new(Arc::clone(&scheduler), driver)?;
        let scope = scheduler.scope();
        let submit = |at| {
            let mut requests = ReadBatchBuilder::default();
            requests.add_fetch(ReadTarget::new(object, ByteRead::range(at, 64)));
            scope.submit_batch(&mut scope.session(), requests, FetchPriority::Normal)
        };
        let first = submit(0);
        let (_, ack) = scheduler
            .issue_owned_reads(None, 1)
            .next()
            .ok_or_else(|| vortex_err!("the first host did not receive its read"))?;
        let second = submit(64);
        assert!(!scheduler.has_formable_io());
        pump.kick();
        tokio::task::yield_now().await;
        drop(ack);
        let handles = timeout(Duration::from_secs(2), second.wait())
            .await
            .map_err(|e| vortex_err!("parked demand missed the slot release: {e}"))??;
        assert_eq!(handles[0].as_host().as_slice(), &[7; 64]);
        assert!(first.wait().await.is_err());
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
        let pump = SharedIoPump::try_new(Arc::clone(&sched), driver)?;

        rt.block_on(async {
            let scope = sched.scope();
            let mut sess = scope.session();
            let mut builder = ReadBatchBuilder::with_capacity(total_reads);
            for i in 0..total_reads {
                let off = u64::try_from(i * 4096).unwrap_or(0);
                builder.add_fetch(ReadTarget::new(obj, ByteRead::range(off, 64)));
            }
            let batch = scope.submit_batch(&mut sess, builder, FetchPriority::Normal);

            // Single `kick()` drains `INLINE_SYNC_KICK_BUDGET` inline and hands remaining reads
            // to the background pump without losing wakeups even if the caller never kicks again!
            pump.kick();
            let handles = batch.wait().await?;

            assert_eq!(handles.len(), total_reads);
            for h in &handles {
                assert_eq!(h.as_host().as_slice(), &[0x5A_u8; 64]);
            }
            // The last completion can wake this task before InlineBatch
            // publishes its counters and releases its activity slot.
            pump.wait_for_idle().await;
            assert_eq!(
                pump.metrics().physical_gets,
                u64::try_from(total_reads).unwrap_or(0)
            );
            pump.stop_background_nonblocking();
            Ok::<(), vortex_error::VortexError>(())
        })
    }

    #[test]
    fn in_flight_inline_read_does_not_wake_background_pump() -> VortexResult<()> {
        let rt = TokioBuilder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| vortex_err!("tokio runtime: {e}"))?;

        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj = sched.register(ObjectSpec::new(
            ObjectIdentity::named("mem://inline_no_wake.bin"),
            8,
            None,
            Some(128),
        ));
        let driver = Arc::new(MemoryObjectDriver::new());
        driver.insert(obj, Bytes::from_static(&[0x33; 128]));
        let pump = SharedIoPump::try_new(Arc::clone(&sched), driver)?;

        rt.block_on(async {
            let scope = sched.scope();
            let mut sess = scope.session();
            let mut builder = ReadBatchBuilder::default();
            builder.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
            let batch = scope.submit_batch(&mut sess, builder, FetchPriority::Normal);

            // Simulate a sibling worker currently inside an inline synchronous `pread` on this pump.
            let (pr, ack) = sched
                .issue_inline_reads(None, 1)
                .next()
                .ok_or_else(|| vortex_err!("expected issued read"))?;
            assert_eq!(sched.in_flight_reads(), 1);
            assert_eq!(sched.non_inline_in_flight_reads(), 0);
            assert!(sched.needs_driver());
            assert!(!sched.has_queued_reads());

            pump.kick();
            assert_eq!(
                pump.telemetry.wake.pending_wake_ns.load(Ordering::Acquire),
                0,
                "in-flight inline read must not trigger a spurious background pump kick"
            );
            assert!(!pump.is_background_active());

            drop(pr);
            drop(ack);
            assert_eq!(sched.in_flight_reads(), 0);
            assert_eq!(sched.non_inline_in_flight_reads(), 0);
            assert!(batch.wait().await.is_err());
            Ok::<(), vortex_error::VortexError>(())
        })
    }

    #[test]
    fn non_inline_in_flight_tracks_external_reads_and_inline_promotion_conservation()
    -> VortexResult<()> {
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj = sched.register(ObjectSpec::new(
            ObjectIdentity::named("mem://non_inline_track.bin"),
            8,
            None,
            Some(256),
        ));
        let scope = sched.scope();
        let mut sess = scope.session();
        let mut b = ReadBatchBuilder::with_capacity(3);
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 32)));
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(64, 32)));
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(128, 32)));
        let _batch = scope.submit_batch(&mut sess, b, FetchPriority::Normal);

        // Concurrent inline + external non-inline read: inline never masks external.
        let (_, mut inline_ack_complete) = sched
            .issue_inline_reads(None, 1)
            .next()
            .ok_or_else(|| vortex_err!("expected inline read 1"))?;
        let (_, external_ack) = sched
            .issue_owned_reads(None, 1)
            .next()
            .ok_or_else(|| vortex_err!("expected external read"))?;
        let (_, mut inline_ack_drop) = sched
            .issue_inline_reads(None, 1)
            .next()
            .ok_or_else(|| vortex_err!("expected inline read 2"))?;
        assert_eq!(sched.in_flight_reads(), 3);
        assert_eq!(sched.non_inline_in_flight_reads(), 1);

        // Promoting an inline read increments non-inline count idempotently and conserves
        // on both `complete()` and `drop()`.
        inline_ack_complete.promote_to_background();
        inline_ack_complete.promote_to_background();
        assert_eq!(sched.non_inline_in_flight_reads(), 2);

        inline_ack_drop.promote_to_background();
        assert_eq!(sched.non_inline_in_flight_reads(), 3);

        let bytes = inline_ack_complete.complete(Ok(PhysicalReadResult::new(
            vortex_array::buffer::BufferHandle::new_host(vortex_buffer::ByteBuffer::from(vec![
                0x55;
                32
            ])),
            Some(256),
        )));
        assert_eq!(bytes, 32);
        assert_eq!(sched.in_flight_reads(), 2);
        assert_eq!(sched.non_inline_in_flight_reads(), 2);

        drop(inline_ack_drop);
        assert_eq!(sched.in_flight_reads(), 1);
        assert_eq!(sched.non_inline_in_flight_reads(), 1);

        drop(external_ack);
        assert_eq!(sched.in_flight_reads(), 0);
        assert_eq!(sched.non_inline_in_flight_reads(), 0);
        Ok(())
    }

    #[test]
    fn session_scoped_sync_kick_drains_only_own_session_without_waking_bg_pump() -> VortexResult<()>
    {
        let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let obj = sched.register(ObjectSpec::new(
            ObjectIdentity::named("mem://session_scoped.bin"),
            16,
            None,
            Some(512),
        ));
        let driver = Arc::new(MemoryObjectDriver::new());
        driver.insert(obj, Bytes::from_static(&[0x42; 512]));
        let pump = SharedIoPump::try_new(Arc::clone(&sched), driver)?;

        let scope = sched.scope();
        let mut sess_a = scope.session();
        let mut sess_b = scope.session();
        let mut b_a = ReadBatchBuilder::with_capacity(2);
        b_a.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 32)));
        b_a.add_fetch(ReadTarget::new(obj, ByteRead::range(64, 32)));
        let batch_a = scope.submit_batch(&mut sess_a, b_a, FetchPriority::Normal);

        let mut b_b = ReadBatchBuilder::with_capacity(2);
        b_b.add_fetch(ReadTarget::new(obj, ByteRead::range(128, 32)));
        b_b.add_fetch(ReadTarget::new(obj, ByteRead::range(192, 32)));
        let batch_b = scope.submit_batch(&mut sess_b, b_b, FetchPriority::Normal);

        // Session-scoped kick drains ONLY session A without hijacking session B's reads
        // or spuriously spawning/waking the background pump.
        pump.kick_for_session(sess_a.id());
        assert!(batch_a.is_ready());
        assert!(!batch_b.is_ready());
        assert!(!pump.is_background_active());
        assert_eq!(pump.metrics().physical_gets, 2);
        assert_eq!(
            pump.telemetry.wake.pending_wake_ns.load(Ordering::Acquire),
            0
        );

        // A redundant session-scoped kick (`executed == 0`) while a peer session has queued
        // reads must still not spawn or wake the background pump on a synchronous driver.
        pump.kick_for_session(sess_a.id());
        assert!(!batch_b.is_ready());
        assert!(!pump.is_background_active());
        assert_eq!(pump.metrics().physical_gets, 2);
        assert_eq!(
            pump.telemetry.wake.pending_wake_ns.load(Ordering::Acquire),
            0
        );

        // Now session B drains its own reads inline and clears any pending wake state.
        pump.kick_for_session(sess_b.id());
        assert!(batch_b.is_ready());
        assert!(!pump.is_background_active());
        assert_eq!(pump.metrics().physical_gets, 4);
        assert_eq!(
            pump.telemetry.wake.pending_wake_ns.load(Ordering::Acquire),
            0
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn kick_for_blocked_session_avoids_double_kick_on_hybrid_and_drives_peer_on_sync()
    -> VortexResult<()> {
        // 1. Hybrid driver (supports inline reads, falls back to async on miss):
        //    `kick_for_blocked_session` hands off session A's miss once without a second global
        //    inline kick stealing session B. Pin the bg task to this current_thread runtime so
        //    we observe the exact synchronous effect before the bg task is polled.
        let sched = Arc::new(IoScheduler::new(IoLimits::new(256, 4), None));
        let obj = sched.register(ObjectSpec::nvme("hybrid_blocked", Some(128)));
        let driver = Arc::new(GatedDriver {
            fallback: true,
            ..Default::default()
        });
        let pump = SharedIoPump::try_new(Arc::clone(&sched), Arc::<GatedDriver>::clone(&driver))?;
        pump.start_on(&tokio::runtime::Handle::current());
        let scope = sched.scope();
        let mut sess_a = scope.session();
        let mut sess_b = scope.session();
        let mut b_a = ReadBatchBuilder::with_capacity(1);
        b_a.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
        let batch_a = scope.submit_batch(&mut sess_a, b_a, FetchPriority::Normal);
        let mut b_b = ReadBatchBuilder::with_capacity(1);
        b_b.add_fetch(ReadTarget::new(obj, ByteRead::range(64, 64)));
        let batch_b = scope.submit_batch(&mut sess_b, b_b, FetchPriority::Normal);
        let waiter_a = batch_a
            .waiter()
            .ok_or_else(|| vortex_err!("expected pending batch_a"))?;
        assert!(!pump.kick_for_blocked_session(sess_a.id(), &waiter_a));
        assert!(pump.is_background_active());
        // Session B's read was not stolen inline by a second global kick during A's blocked call.
        assert_eq!(pump.metrics().physical_gets, 1);
        assert_eq!(sched.non_inline_in_flight_reads(), 1);
        driver.finish.notify_waiters();
        pump.stop_background_nonblocking();
        assert_eq!(sched.non_inline_in_flight_reads(), 0);
        drop((batch_a, batch_b));

        // 2. Pure sync driver: session A blocked on a shared read seeded by session B falls back
        //    to a global kick and unblocks cleanly without deadlock.
        let sync_sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let sync_obj = sync_sched.register(ObjectSpec::nvme("sync_shared", Some(128)));
        let mem = Arc::new(MemoryObjectDriver::new());
        mem.insert(sync_obj, Bytes::from_static(&[0x77; 128]));
        let sync_pump = SharedIoPump::try_new(Arc::clone(&sync_sched), mem)?;
        let sync_scope = sync_sched.scope();
        let mut sa = sync_scope.session();
        let mut sb = sync_scope.session();
        let shared = ReadTarget::new(sync_obj, ByteRead::range(0, 64));
        let mut bb = ReadBatchBuilder::with_capacity(1);
        bb.add_fetch(shared);
        let batch_peer = sync_scope.submit_batch(&mut sb, bb, FetchPriority::Normal);
        let mut ba = ReadBatchBuilder::with_capacity(1);
        ba.add_fetch(shared);
        let batch_wait = sync_scope.submit_batch(&mut sa, ba, FetchPriority::Normal);
        let waiter = batch_wait
            .waiter()
            .ok_or_else(|| vortex_err!("expected pending shared batch"))?;
        assert!(sync_pump.kick_for_blocked_session(sa.id(), &waiter));
        assert!(batch_wait.is_ready());
        assert!(batch_peer.is_ready());
        assert!(!sync_pump.is_background_active());
        assert_eq!(sync_sched.non_inline_in_flight_reads(), 0);
        Ok(())
    }
}
