// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Worker wakeups for DuckDB pipeline tasks and synchronous calls.
mod callbacks;
mod waiter;
pub(crate) use self::file_system::{ClientContextPtr, FsFile, SharedLocalFsFile, Snapshot};
pub(crate) use self::waiter::WaitQueue;
use self::waiter::{WaitRegistration, Waiter};
use std::any::Any;
use std::mem;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Wake;
use std::task::Waker;
use std::time::Duration;

use parking_lot::Condvar;
use parking_lot::Mutex;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;

use crate::cpp;

/// Returns `true` when `path` addresses a remote object store or HTTP endpoint (`s3://`, `gs://`,
/// `http://`, `https://`, `az://`, `abfs://`, etc.) rather than a local filesystem path.
pub fn is_remote_path(path: &str) -> bool {
    // Absolute local paths and Windows drive paths cannot have a URI scheme.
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

/// Counts of what the native DuckDB I/O path did in this process, for tests and diagnostics.
#[derive(Default)]
pub struct NativeIoStats {
    #[cfg(feature = "_test-harness")]
    pub active_readers: AtomicU64,
    #[cfg(feature = "_test-harness")]
    pub peak_readers: AtomicU64,
    #[cfg(feature = "_test-harness")]
    /// First registration in a single-database benchmark process.
    pub first_store: std::sync::OnceLock<std::sync::Weak<scandal::values::Store>>,
    /// Requests reaching FileHandle::Read, including bind and pinned handles.
    pub file_reads: AtomicU64,
    pub file_bytes: AtomicU64,
    /// Synchronous listings, optional length probes, and opens before a read.
    #[cfg(feature = "_test-harness")]
    pub path_requests: AtomicU64,
    /// Executions that accepted advice, changes of worker thread and rows handed to the exporter.
    pub scan_advice: AtomicU64,
    #[cfg(feature = "_test-harness")]
    pub scan_migrations: AtomicU64,
    #[cfg(feature = "_test-harness")]
    pub scan_workers: AtomicU64,
    pub scan_rows: AtomicU64,
    pub scan_bytes: AtomicU64,
    /// Local reads executed synchronously inline on the calling DuckDB worker thread.
    pub inline_reads: AtomicU64,
    /// Reads performed on a thread other than the one that stepped the worker.
    pub reads_elsewhere: AtomicU64,
    /// Scans that parked their DuckDB task.
    pub parked: AtomicU64,
    /// Parked tasks that a waiter's waker rescheduled.
    pub rescheduled: AtomicU64,
    /// Files open through DuckDB's file system now.
    pub open_files: AtomicU64,
    /// The most files open through DuckDB's file system at once.
    pub peak_open_files: AtomicU64,
}

pub static NATIVE_IO_STATS: LazyLock<NativeIoStats> = LazyLock::new(Default::default);

/// The DuckDB task calling a scan, which can park and be rescheduled later.
pub trait ParkableTask {
    /// A callback that reschedules the task once it has parked. It must run exactly once, and
    /// only for a park.
    fn rescheduler(&self) -> Rescheduler;
}

/// Reschedules a parked task.
pub type Rescheduler = Box<dyn FnOnce() + Send>;

/// How a scan waits for reads that are already in flight on other tasks.
#[derive(Clone, Copy)]
pub enum Waiting<'a> {
    /// The scan parks this task, and the worker's waiter reschedules it.
    Park(&'a dyn ParkableTask),
    /// The calling thread waits for the worker's waiter, then steps again.
    Block,
}

/// A waiter's waker for one step that may end in a park.
#[derive(Default)]
struct ParkWaker(Mutex<ParkState>);

#[derive(Default)]
enum ParkState {
    /// The scan is still deciding how to wait.
    #[default]
    Polling,
    /// The waker fired before the scan parked, so the scan steps again instead.
    WokenWhilePolling,
    /// The scan parked, and the waker owns the task's rescheduler.
    Parked(Rescheduler),
    /// The task resumed or withdrew. Any detached wake is obsolete.
    Finished,
}

impl ParkWaker {
    // A queue may have detached a callback but not invoked it yet.
    // Disarm the shared target before removing the registrations.
    fn withdraw(&self) {
        let old = mem::replace(&mut *self.0.lock(), ParkState::Finished);
        drop(old);
    }

    /// Hands the waker `task`'s rescheduler, unless the waker already fired. Returns whether the
    /// scan may park.
    fn park(&self, task: &dyn ParkableTask) -> bool {
        let mut state = self.0.lock();
        match *state {
            ParkState::Polling => {
                *state = ParkState::Parked(task.rescheduler());
                true
            }
            _ => false,
        }
    }
}

impl Wake for ParkWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let rescheduler = {
            let mut state = self.0.lock();
            match mem::take(&mut *state) {
                ParkState::Polling | ParkState::WokenWhilePolling => {
                    *state = ParkState::WokenWhilePolling;
                    None
                }
                ParkState::Parked(rescheduler) => {
                    *state = ParkState::Finished;
                    Some(rescheduler)
                }
                ParkState::Finished => {
                    *state = ParkState::Finished;
                    None
                }
            }
        };
        if let Some(rescheduler) = rescheduler {
            NATIVE_IO_STATS.rescheduled.fetch_add(1, Ordering::Relaxed);
            rescheduler();
        }
    }
}

/// A waiter's waker that a thread can wait on in synchronous mode.
#[derive(Default)]
pub(crate) struct Latch {
    is_set: Mutex<bool>,
    woken: Condvar,
}

impl Latch {
    /// Synchronous DuckDB calls have an interrupt flag but no task to reschedule.
    /// Check the flag outside the lock, at least every millisecond.
    pub(crate) fn wait_interruptible(
        &self,
        mut interrupted: impl FnMut() -> bool,
    ) -> VortexResult<()> {
        loop {
            if interrupted() {
                vortex_bail!("DuckDB query interrupted")
            }
            let mut ready = self.is_set.lock();
            if mem::take(&mut *ready) {
                return Ok(());
            }
            self.woken.wait_for(&mut ready, Duration::from_millis(1));
        }
    }

    fn reset(&self) {
        *self.is_set.lock() = false;
    }
}

/// Reusable per-worker waker state so DuckDB threads do not heap-allocate a fresh `Arc<ParkWaker>`
/// or `Arc<Latch>` on every blocked poll.
#[derive(Default)]
pub struct WorkerWaitState {
    parked: Option<WaitRegistration>,
    park_waker: Option<Arc<ParkWaker>>,
    latch: Option<(Arc<Latch>, Waker)>,
}

impl Drop for WorkerWaitState {
    fn drop(&mut self) {
        self.withdraw();
    }
}

impl WorkerWaitState {
    pub(crate) fn withdraw(&mut self) {
        if let Some(waker) = &self.park_waker {
            waker.withdraw();
        }
        self.parked = None;
    }

    /// Wait on this worker’s bell. A wake during
    /// the step or registration means retry immediately.
    pub(crate) fn wait(
        &mut self,
        waiter: Waiter,
        waiting: Waiting<'_>,
        interrupted: impl FnMut() -> bool,
    ) -> VortexResult<bool> {
        match waiting {
            Waiting::Park(task) => {
                let (target, waker) = self.park_waker();
                if let Some(registration) = waiter.register_scoped(waker)
                    && target.park(task)
                {
                    self.parked = Some(registration);
                    NATIVE_IO_STATS.parked.fetch_add(1, Ordering::Relaxed);
                    return Ok(true);
                }
            }
            Waiting::Block => {
                let (latch, waker) = self.latch();
                if let Some(_registration) = waiter.register_scoped(waker.clone()) {
                    latch.wait_interruptible(interrupted)?;
                }
            }
        }
        Ok(false)
    }

    fn park_waker(&mut self) -> (&Arc<ParkWaker>, Waker) {
        let inner = self.park_waker.get_or_insert_with(Arc::default);
        // Reuse only if no detached wake can target this generation.
        if let Some(unique) = Arc::get_mut(inner) {
            *unique = ParkWaker::default();
        } else {
            *inner = Arc::default();
        }
        (inner, Waker::from(Arc::clone(inner)))
    }

    fn latch(&mut self) -> (&Arc<Latch>, &Waker) {
        let (latch_inner, waker) = self.latch.get_or_insert_with(|| {
            let inner = Arc::new(Latch::default());
            let waker = Waker::from(Arc::clone(&inner));
            (inner, waker)
        });
        latch_inner.reset();
        (latch_inner, waker)
    }
}

impl Wake for Latch {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *self.is_set.lock() = true;
        self.woken.notify_all();
    }
}

/// What one step of a worker produced.
pub enum Polled<T> {
    /// The worker's next batch, or `None` at its end.
    Ready(Option<T>),
    /// The worker waits on reads, and the DuckDB scan returns `BLOCKED`.
    Blocked,
}

/// What one call of the DuckDB scan produced.
pub enum ReaderScan {
    /// The reader has no more rows.
    Finished,
    /// The chunk holds rows, or is empty and the reader may produce more.
    HaveMoreOutput,
    /// The scan waits on DuckDB async I/O tasks or parked on reads in flight elsewhere.
    Blocked,
}

pub(crate) fn panic_message(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("a panic without a message")
}

/// The interrupt state of the DuckDB task calling a scan, borrowed for the call.
pub struct DuckDbTask(NonNull<cpp::duckdb_vx_interrupt_>);

impl DuckDbTask {
    /// # Safety
    ///
    /// A non-null `interrupt` must be the calling task's interrupt state, valid for as long as
    /// the returned value is used.
    pub unsafe fn from_raw(interrupt: cpp::duckdb_vx_interrupt) -> Option<Self> {
        NonNull::new(interrupt).map(Self)
    }
}

impl ParkableTask for DuckDbTask {
    fn rescheduler(&self) -> Rescheduler {
        let copy = OwnedInterrupt(
            NonNull::new(unsafe { cpp::duckdb_vx_interrupt_copy(self.0.as_ptr()) })
                .vortex_expect("copied a null interrupt state"),
        );
        Box::new(move || copy.reschedule())
    }
}

/// A copy of a task's interrupt state, which holds only weak references to the task.
struct OwnedInterrupt(NonNull<cpp::duckdb_vx_interrupt_>);

// SAFETY: DuckDB reschedules tasks from any thread through their interrupt states.
unsafe impl Send for OwnedInterrupt {}

impl OwnedInterrupt {
    fn reschedule(self) {
        let interrupt = mem::ManuallyDrop::new(self);
        // SAFETY: the copy is ours, and rescheduling frees it.
        unsafe { cpp::duckdb_vx_interrupt_reschedule(interrupt.0.as_ptr()) };
    }
}

impl Drop for OwnedInterrupt {
    fn drop(&mut self) {
        // SAFETY: the copy is ours, and was not freed by rescheduling.
        unsafe { cpp::duckdb_vx_interrupt_free(self.0.as_ptr()) };
    }
}

mod file_system;

#[cfg(test)]
#[test]
fn bind_keeps_an_early_wake_and_observes_interruption() {
    let latch = Arc::new(Latch::default());
    latch.wake_by_ref();
    let mut polls = 0;
    let mut interrupted = || {
        assert!(latch.is_set.try_lock().is_some());
        polls += 1;
        polls >= 3
    };
    assert!(latch.wait_interruptible(&mut interrupted).is_ok());
    assert!(latch.wait_interruptible(interrupted).is_err());
    assert_eq!(polls, 3);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use std::sync::Barrier;
    use std::task::{Wake, Waker};
    use std::thread;

    use super::ParkableTask;
    use super::Rescheduler;
    use super::WaitQueue;
    use super::Waiting;
    use super::WorkerWaitState;
    use super::is_remote_path;

    #[test]
    fn remote_paths_use_uri_schemes() {
        for remote in [
            "s3://bucket/part-0.vortex",
            "gs://bucket/part-0.vortex",
            "http://example.com/a.vortex",
            "https://example.com/a.vortex",
            "az://container/a.vortex",
            "abfs://container/a.vortex",
        ] {
            assert!(is_remote_path(remote), "{remote} should be remote");
        }
        for local in [
            "/tmp/part-0.vortex",
            "relative/part-0.vortex",
            "file:///tmp/part-0.vortex",
            "C:/tmp/part-0.vortex",
        ] {
            assert!(!is_remote_path(local), "{local} should be local");
        }
    }

    struct CountingTask(Arc<AtomicUsize>);

    impl ParkableTask for CountingTask {
        fn rescheduler(&self) -> Rescheduler {
            let count = Arc::clone(&self.0);
            Box::new(move || {
                count.fetch_add(1, Ordering::AcqRel);
            })
        }
    }

    struct HoldWake(Barrier, Waker);

    impl Wake for HoldWake {
        fn wake(self: Arc<Self>) {
            self.0.wait();
            self.0.wait();
            self.1.wake_by_ref();
        }
    }

    #[test]
    fn synchronous_interrupt_needs_no_progress_notification() {
        let progress = WaitQueue::new();
        let mut state = WorkerWaitState::default();
        let mut polls = 0;
        let error = state
            .wait(progress.waiter(), Waiting::Block, || {
                polls += 1;
                polls == 2
            })
            .unwrap_err();
        assert!(error.to_string().contains("interrupted"));
        assert_eq!(progress.waiter_count(), 0);
    }

    #[test]
    fn next_broadcast_before_park_after_park_and_after_drop() {
        let progress = WaitQueue::new();
        let task = CountingTask(Arc::default());
        let mut state = WorkerWaitState::default();
        let before_step = progress.epoch();
        progress.notify_all();
        assert!(
            !state
                .wait(
                    progress.waiter_at(before_step),
                    Waiting::Park(&task),
                    || false
                )
                .unwrap()
        );

        let mut peer = WorkerWaitState::default();
        let mut retired = WorkerWaitState::default();
        for worker in [&mut state, &mut peer, &mut retired] {
            assert!(
                worker
                    .wait(progress.waiter(), Waiting::Park(&task), || false)
                    .unwrap()
            );
        }
        drop(retired);
        thread::scope(|threads| {
            threads.spawn(|| progress.notify_all());
        });
        progress.notify_all();
        assert_eq!(task.0.load(Ordering::Acquire), 2);
        assert_eq!(progress.waiter_count(), 0);
    }

    #[test]
    fn a_detached_notification_cannot_reschedule_a_retired_park() {
        let queue = WaitQueue::new();
        let task = CountingTask(Arc::default());
        let mut state = WorkerWaitState::default();
        let (park, waker) = state.park_waker();
        // Hold this callback after detachment, independent of wait queue order.
        let gate = Arc::new(HoldWake(Barrier::new(2), waker));
        let registration = queue
            .waiter()
            .register_scoped(Waker::from(Arc::clone(&gate)))
            .unwrap();
        assert!(park.park(&task));
        state.parked = Some(registration);
        thread::scope(|threads| {
            threads.spawn(|| queue.notify_all());
            gate.0.wait();
            drop(state);
            gate.0.wait();
        });
        assert_eq!(task.0.load(Ordering::Acquire), 0);
    }

    #[test]
    fn worker_wait_state_reuses_park_waker_across_cycles() {
        let mut wait_state = WorkerWaitState::default();
        let reschedules = Arc::new(AtomicUsize::new(0));
        let task = CountingTask(Arc::clone(&reschedules));

        let first_ptr = {
            let (park_waker, waker) = wait_state.park_waker();
            assert!(park_waker.park(&task));
            waker.wake_by_ref();
            waker.wake_by_ref();
            Arc::as_ptr(park_waker)
        };
        assert_eq!(reschedules.load(Ordering::Acquire), 1);

        let second_ptr = {
            let (park_waker, waker) = wait_state.park_waker();
            waker.wake_by_ref();
            assert!(!park_waker.park(&task));
            Arc::as_ptr(park_waker)
        };
        assert_eq!(first_ptr, second_ptr);
        assert_eq!(reschedules.load(Ordering::Acquire), 1);

        let third_ptr = {
            let (park_waker, waker) = wait_state.park_waker();
            assert!(park_waker.park(&task));
            waker.wake_by_ref();
            Arc::as_ptr(park_waker)
        };
        assert_eq!(first_ptr, third_ptr);
        assert_eq!(reschedules.load(Ordering::Acquire), 2);
    }
}

#[cfg(feature = "_test-harness")]
thread_local! {
    pub static AFTER_PLAN_HIT: std::cell::Cell<Option<fn(&str)>> = const { std::cell::Cell::new(None) };
    pub static AFTER_TABLE_OPEN: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
    pub static BEFORE_SCAN: std::cell::Cell<Option<fn(&str)>> = const { std::cell::Cell::new(None) };
}
