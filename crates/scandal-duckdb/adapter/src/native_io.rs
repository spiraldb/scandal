// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Performing sans-IO V3 scan reads through DuckDB's `FileSystem` as DuckDB async tasks.
//!
//! A V3 scan steps its [`ScanWorker`](scandal::operator::scan::ScanWorker) synchronously on the DuckDB
//! thread with zero `block_on`. When the worker blocks on I/O:
//!
//! - If the query's [`IoScheduler`] has formable reads, the scan returns `BLOCKED` with one
//!   [`DuckDbReadTask`] per read, executed on DuckDB's async task pool through pooled DuckDB
//!   `FileHandle`s. Each task completes its read and drains any newly formable reads before
//!   returning so no parked scan can wait on an unclaimed read.
//! - If all reads are already in flight on other DuckDB tasks, the scan returns `BLOCKED` without
//!   tasks (parking the DuckDB task while holding zero threads) and reschedules it via a copy of
//!   the task's `InterruptState` when its worker is ready or it is selected to drive reads.
//! - In DuckDB's synchronous mode (no interrupt state), the calling thread drains formable reads
//!   and waits on a condvar latch until woken.

use std::any::Any;
use std::fmt;
use std::future::Future;
use std::mem;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::pin;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::thread;
use std::thread::ThreadId;
use std::time::Duration;

use parking_lot::Condvar;
use parking_lot::Mutex;
use scandal::host::{IssuedReads, ReadCompletion};
use scandal::io::ByteRead;
use scandal::io::DispatchRegistration;
use scandal::io::IoScheduler;
use scandal::io::ObjectSpec;
use scandal::io::PhysicalRead;
use scandal::io::PhysicalReadResult;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::operator::scan::InlineExecutor;
use scandal::operator::scan::ScanWorker;
use scandal::operator::scan::ScanWorkerProgress;
use scandal::sync::{WaitRegistration, Waiter};
use vortex::array::ArrayRef;
use vortex::array::ExecutionCtx;
use vortex::array::buffer::BufferHandle;
use vortex::array::memory::MemorySessionExt;
use vortex::buffer::{Alignment, BufferMut};
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_err;
use vortex::session::VortexSession;
use vortex_utils::aliases::hash_map::HashMap;

pub(crate) use self::file_system::{
    ClientContextPtr, DuckDbFileSystem, FsFile, LocalFileIdentity, SharedLocalFsFile, Snapshot,
    SnapshotReader,
};
use crate::cpp;
use crate::scan_v3::is_remote_path;

/// Outcome of [`DuckDbIo::try_drain_or_defer`].
enum DrainOutcome<T> {
    PerformedInline,
    Blocked(Polled<T>),
    Empty,
}

/// How many reads one blocked scan hands DuckDB at most.
const MAX_READ_TASKS: usize = 64;

/// Maximum number of additional formable reads a remote `DuckDbReadTask` drains after its own.
const MAX_CHAINED_READS: usize = 4;

/// Resolves reads against the full object identity, including revision and scope.
pub trait ObjectReader: Send + Sync {
    /// Reject a revision the reader cannot enforce, including on a cache hit.
    /// A suffix result carries the object's length.
    fn read(
        &self,
        object_id: ObjectId,
        identity: &ObjectIdentity,
        read: ByteRead,
    ) -> VortexResult<PhysicalReadResult>;
}

/// Reads an object through positional reads of a handle that knows the object's length.
pub fn read_with(
    session: &VortexSession,
    read: ByteRead,
    object_len_bytes: impl FnOnce() -> VortexResult<u64>,
    read_into: impl FnOnce(&mut [u8], u64) -> VortexResult<()>,
) -> VortexResult<PhysicalReadResult> {
    read_resolved(read, object_len_bytes, |offset, len, alignment| {
        let mut buffer = BufferMut::<u8>::zeroed_aligned_in(len, alignment, session.allocator());
        read_into(buffer.as_mut_slice(), offset)?;
        Ok(buffer)
    })
}

fn read_resolved(
    read: ByteRead,
    object_len_bytes: impl FnOnce() -> VortexResult<u64>,
    read_at: impl FnOnce(u64, usize, Alignment) -> VortexResult<BufferMut<u8>>,
) -> VortexResult<PhysicalReadResult> {
    let (offset, len, alignment, object_len_bytes) = match read {
        ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } => (offset, len, alignment, None),
        ByteRead::Suffix { len_bytes: len } => {
            let object_len_bytes = object_len_bytes()?;
            let len = u64::from(len).min(object_len_bytes);
            let len = u32::try_from(len)?;
            (
                object_len_bytes - u64::from(len),
                len,
                Alignment::none(),
                Some(object_len_bytes),
            )
        }
    };
    let buffer = read_at(offset, usize::try_from(len)?, alignment)?;
    Ok(PhysicalReadResult::new(
        BufferHandle::new_host(buffer.freeze()),
        object_len_bytes,
    ))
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
    pub first_store: std::sync::OnceLock<std::sync::Weak<scandal_next::values::Store>>,
    /// Requests reaching FileHandle::Read, including bind and pinned handles.
    pub file_reads: AtomicU64,
    pub file_bytes: AtomicU64,
    /// Synchronous listings, optional length probes, and opens before a read.
    #[cfg(feature = "_test-harness")]
    pub path_requests: AtomicU64,
    /// Executions that accepted advice, changes of worker thread and rows handed to the exporter.
    pub next_advice: AtomicU64,
    pub next_migrations: AtomicU64,
    pub next_workers: AtomicU64,
    pub next_rows: AtomicU64,
    pub next_bytes: AtomicU64,
    /// Reads performed.
    pub reads: AtomicU64,
    /// Local reads executed synchronously inline on the calling DuckDB worker thread.
    pub inline_reads: AtomicU64,
    /// Reads performed on a thread other than the one that stepped the worker.
    pub reads_elsewhere: AtomicU64,
    /// Scans that returned `BLOCKED` with read tasks.
    pub blocked_on_reads: AtomicU64,
    /// Scans that parked their DuckDB task.
    pub parked: AtomicU64,
    /// Parked tasks that a waiter's waker rescheduled.
    pub rescheduled: AtomicU64,
    /// Scans that waited for a waiter's waker on their own thread (synchronous mode).
    pub blocked_waits: AtomicU64,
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

    fn wait(&self) {
        let mut is_set = self.is_set.lock();
        while !*is_set {
            self.woken.wait(&mut is_set);
        }
    }
}

/// Reusable per-worker waker state so DuckDB threads do not heap-allocate a fresh `Arc<ParkWaker>`
/// or `Arc<Latch>` on every blocked poll.
#[derive(Default)]
pub struct WorkerWaitState {
    // A parked DuckDB task outlives step_worker. The next drive or task
    // cancellation retires both subscriptions together.
    parked: Option<(WaitRegistration, Option<DispatchRegistration>)>,
    park_waker: Option<Arc<ParkWaker>>,
    latch: Option<(Arc<Latch>, Waker)>,
}

impl Drop for WorkerWaitState {
    fn drop(&mut self) {
        drop(self.withdraw());
    }
}

impl WorkerWaitState {
    pub(crate) fn withdraw(&mut self) -> Option<DispatchRegistration> {
        if let Some(waker) = &self.park_waker {
            waker.withdraw();
        }
        self.parked.take().and_then(|(_, dispatch)| dispatch)
    }

    /// The next engine waits on this worker’s bell. A wake during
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
                    self.parked = Some((registration, None));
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

/// Performs a V3 [`IoScheduler`]'s reads through an [`ObjectReader`] on DuckDB's threads.
#[derive(Clone)]
pub struct DuckDbIo(Arc<Inner>);

struct Inner {
    scheduler: Arc<IoScheduler>,
    reader: Arc<dyn ObjectReader>,
    registered_refs: Mutex<HashMap<ObjectId, usize>>,
    has_remote_objects: AtomicBool,
}

/// RAII lease on an [`ObjectId`] registered with [`DuckDbIo`]'s [`IoScheduler`].
///
/// Tracks concurrent references per `ObjectId` (so duplicate paths in one multi-file scan never
/// prematurely unregister an active sibling) and calls `scheduler.unregister(object_id)` when the
/// final lease drops.
pub struct RegisteredObject {
    io: DuckDbIo,
    object_id: ObjectId,
}

impl RegisteredObject {
    pub fn id(&self) -> ObjectId {
        self.object_id
    }
}

impl Drop for RegisteredObject {
    fn drop(&mut self) {
        let mut refs = self.io.0.registered_refs.lock();
        let Some(count) = refs.get_mut(&self.object_id) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            refs.remove(&self.object_id);
            self.io.0.scheduler.unregister_guarded(self.object_id, refs);
        }
    }
}

/// What one step of a worker produced.
pub enum Polled<T> {
    /// The worker's next batch, or `None` at its end.
    Ready(Option<T>),
    /// The worker waits on reads, and the DuckDB scan returns `BLOCKED`.
    Blocked(IoWait),
}

/// What one call of the DuckDB scan produced.
pub enum ReaderScan {
    /// The reader has no more rows.
    Finished,
    /// The chunk holds rows, or is empty and the reader may produce more.
    HaveMoreOutput,
    /// The scan waits on DuckDB async I/O tasks or parked on reads in flight elsewhere.
    Blocked(IoWait),
}

/// How a blocked scan waits.
pub enum IoWait {
    /// On reads to run on DuckDB's async pool.
    Reads(Vec<DuckDbReadTask>),
    /// Parked, on reads in flight elsewhere. The worker's waiter reschedules the task.
    Parked,
}

impl DuckDbIo {
    pub fn has_remote_objects(&self) -> bool {
        self.0.has_remote_objects.load(Ordering::Relaxed)
    }

    /// Performs `scheduler`'s reads through `reader`.
    pub fn new(scheduler: Arc<IoScheduler>, reader: Arc<dyn ObjectReader>) -> Self {
        Self(Arc::new(Inner {
            scheduler,
            reader,
            registered_refs: Mutex::default(),
            has_remote_objects: AtomicBool::new(false),
        }))
    }

    /// The scheduler whose reads this performs.
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.0.scheduler
    }

    /// Registers `spec` with the query's [`IoScheduler`], returning an RAII [`RegisteredObject`]
    /// that unregisters the object once all scans referencing it have dropped.
    pub fn register_object(&self, spec: ObjectSpec) -> RegisteredObject {
        if is_remote_path(&spec.identity.location) {
            self.0.has_remote_objects.store(true, Ordering::Relaxed);
        }
        let mut refs = self.0.registered_refs.lock();
        let object_id = self.0.scheduler.register(spec);
        *refs.entry(object_id).or_insert(0) += 1;
        drop(refs);
        RegisteredObject {
            io: self.clone(),
            object_id,
        }
    }

    /// Steps a sans-IO V3 [`ScanWorker`] until it produces an [`ArrayRef`], finishes, errors, or
    /// blocks on reads that DuckDB executes on its async pool (or parks when reads are in flight
    /// elsewhere).
    pub(crate) fn step_worker(
        &self,
        worker: &mut ScanWorker,
        exec_ctx: &mut ExecutionCtx,
        wait_state: &mut WorkerWaitState,
        waiting: Waiting<'_>,
    ) -> Polled<VortexResult<ArrayRef>> {
        let resumed = wait_state.withdraw();
        // Selection can race the worker wake. Honor the global dispatch
        // before the worker can return output, retire or park again.
        if let Some(dispatch) = resumed {
            let max = if self.has_remote_objects() {
                MAX_READ_TASKS
            } else {
                1
            };
            if let DrainOutcome::Blocked(reads) = self.serve(dispatch.resume(max)) {
                return reads;
            }
        }
        loop {
            match worker.drive(exec_ctx, &mut InlineExecutor) {
                Ok(ScanWorkerProgress::Compute(_)) => unreachable!("drive executes inline"),
                Ok(ScanWorkerProgress::Batch(array)) => return Polled::Ready(Some(Ok(array))),
                Ok(ScanWorkerProgress::Done) => return Polled::Ready(None),
                Err(err) => return Polled::Ready(Some(Err(err))),
                Ok(progress @ (ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_))) => {
                    match self.try_drain_or_defer(worker.session_id()) {
                        DrainOutcome::PerformedInline => continue,
                        DrainOutcome::Blocked(polled) => return polled,
                        DrainOutcome::Empty => {}
                    }
                    if !self.0.has_remote_objects.load(Ordering::Relaxed) {
                        if self.perform_next_inline() {
                            continue;
                        }
                    } else if let Some(reads) = self.blocked_on_reads() {
                        return reads;
                    }
                    // Format operations can publish reads from a separate
                    // session. Drain those too before resuming a yielded worker.
                    let ScanWorkerProgress::Blocked(waiter) = progress else {
                        continue;
                    };
                    // Register before checking globally. Even a format
                    // session with no worker of its own must be serviced.
                    match waiting {
                        Waiting::Park(task) => {
                            let (park_waker, waker) = wait_state.park_waker();
                            let Some(worker_wait) = waiter.register_scoped(waker.clone()) else {
                                continue;
                            };
                            let Some(dispatch) = self.0.scheduler.register_dispatch(waker) else {
                                continue;
                            };
                            if !self.0.has_remote_objects.load(Ordering::Relaxed) {
                                if self.perform_next_inline() {
                                    continue;
                                }
                            } else if let Some(reads) = self.blocked_on_reads() {
                                return reads;
                            }
                            if park_waker.park(task) {
                                wait_state.parked = Some((worker_wait, Some(dispatch)));
                                NATIVE_IO_STATS.parked.fetch_add(1, Ordering::Relaxed);
                                return Polled::Blocked(IoWait::Parked);
                            }
                        }
                        Waiting::Block => {
                            let (latch, waker) = wait_state.latch();
                            // This thread may occupy the last executor slot.
                            // It must be able to drain independently of a
                            // selected task waiting to be scheduled.
                            let driver = self.0.scheduler.driver_waiter();
                            let Some(_worker) = waiter.register_scoped(waker.clone()) else {
                                continue;
                            };
                            let Some(_driver) = driver.register_scoped(waker.clone()) else {
                                continue;
                            };
                            if !self.0.has_remote_objects.load(Ordering::Relaxed) {
                                if self.perform_next_inline() {
                                    continue;
                                }
                            } else if let Some(reads) = self.blocked_on_reads() {
                                return reads;
                            }
                            NATIVE_IO_STATS
                                .blocked_waits
                                .fetch_add(1, Ordering::Relaxed);
                            latch.wait();
                        }
                    }
                }
            }
        }
    }

    /// Drains formable reads belonging to `session_id`.
    ///
    /// Local-filesystem reads are executed synchronously inline on the calling DuckDB worker
    /// thread (`DrainOutcome::PerformedInline`). Remote VFS reads are wrapped in [`DuckDbReadTask`]
    /// so DuckDB executes them on its async task pool (`DrainOutcome::Blocked`).
    fn try_drain_or_defer<T>(&self, session_id: scandal::io::SessionId) -> DrainOutcome<T> {
        let reads = self
            .0
            .scheduler
            .issue_owned_reads(Some(session_id), MAX_READ_TASKS);
        self.serve(reads)
    }

    fn serve<T>(&self, reads: IssuedReads<Arc<IoScheduler>>) -> DrainOutcome<T> {
        if reads.len() == 0 {
            return DrainOutcome::Empty;
        }
        if reads
            .as_slice()
            .iter()
            .all(|(r, _)| !is_remote_path(&r.identity.location))
        {
            for read in reads {
                self.perform_inline(read);
            }
            return DrainOutcome::PerformedInline;
        }
        let tasks = self.tasks(reads);
        NATIVE_IO_STATS
            .blocked_on_reads
            .fetch_add(1, Ordering::Relaxed);
        DrainOutcome::Blocked(Polled::Blocked(IoWait::Reads(tasks)))
    }

    /// The read tasks of a blocked worker, if the scheduler can form any.
    fn blocked_on_reads<T>(&self) -> Option<Polled<T>> {
        if !self.0.has_remote_objects.load(Ordering::Relaxed) {
            return None;
        }
        let reads = self.take_tasks(MAX_READ_TASKS);
        if reads.is_empty() {
            return None;
        }
        NATIVE_IO_STATS
            .blocked_on_reads
            .fetch_add(1, Ordering::Relaxed);
        Some(Polled::Blocked(IoWait::Reads(reads)))
    }

    /// One task for each read the scheduler can form now, up to `max`. Never blocks.
    fn take_tasks(&self, max: usize) -> Vec<DuckDbReadTask> {
        self.tasks(self.0.scheduler.issue_owned_reads(None, max))
    }

    fn tasks(&self, reads: IssuedReads<Arc<IoScheduler>>) -> Vec<DuckDbReadTask> {
        let origin = thread::current().id();
        reads
            .map(|read| DuckDbReadTask {
                read: Some((self.clone(), read)),
                origin,
            })
            .collect()
    }

    /// Drives a sans-IO future to completion on this thread, performing its reads inline.
    ///
    /// For metadata reads at bind time, where DuckDB offers no task to block on.
    pub fn block_on<T>(&self, fut: impl Future<Output = VortexResult<T>>) -> VortexResult<T> {
        let mut fut = pin!(fut);
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            if let Poll::Ready(result) = fut.as_mut().poll(&mut cx) {
                return result;
            }
            if !self.perform_next() {
                vortex_bail!("a metadata read is pending with no read to perform");
            }
            while self.perform_next() {}
        }
    }

    fn next_read(&self) -> Option<(PhysicalRead, ReadCompletion)> {
        self.0.scheduler.issue_owned_reads(None, 1).next()
    }

    // A worker can also serve a peer or a format session inline. Bind-time
    // reads and DuckDbReadTask chains use perform_next outside the worker.
    fn perform_next_inline(&self) -> bool {
        let Some(read) = self.next_read() else {
            return false;
        };
        if is_remote_path(&read.0.identity.location) {
            self.0.has_remote_objects.store(true, Ordering::Relaxed);
            self.perform(read);
        } else {
            self.perform_inline(read);
        }
        true
    }

    fn perform_inline(&self, read: (PhysicalRead, ReadCompletion)) {
        if cfg!(any(test, feature = "_test-harness")) && !is_remote_path(&read.0.identity.location)
        {
            NATIVE_IO_STATS.inline_reads.fetch_add(1, Ordering::Relaxed);
        }
        self.perform(read);
    }

    /// Performs the next formable read, if any. Returns whether there was one.
    fn perform_next(&self) -> bool {
        let Some(read) = self.next_read() else {
            return false;
        };
        self.perform(read);
        true
    }

    /// Performs `read` and completes it. A reader that panics fails the read.
    fn perform(&self, (read, ack): (PhysicalRead, ReadCompletion)) {
        if cfg!(any(test, feature = "_test-harness")) {
            NATIVE_IO_STATS.reads.fetch_add(1, Ordering::Relaxed);
        }
        let location = &read.identity.location;
        let result = catch_unwind(AssertUnwindSafe(|| {
            self.0.reader.read(read.object, &read.identity, read.read)
        }))
        .unwrap_or_else(|panic| {
            Err(vortex_err!(
                "reading {location} panicked: {}",
                panic_message(&*panic)
            ))
        });
        ack.complete(result.map_err(Arc::new));
    }
}

/// DuckDB owns this read until it runs or discards the task. Dropping an
/// unexecuted read settles it as an error.
pub struct DuckDbReadTask {
    read: Option<(DuckDbIo, (PhysicalRead, ReadCompletion))>,
    origin: ThreadId,
}

impl DuckDbReadTask {
    pub fn io_size(&self) -> u64 {
        self.read
            .as_ref()
            .map_or(0, |(_, (read, _))| read.read.len() as u64)
    }

    pub fn execute(&mut self) {
        let Some((io, read)) = self.read.take() else {
            return;
        };
        if thread::current().id() != self.origin {
            NATIVE_IO_STATS
                .reads_elsewhere
                .fetch_add(1, Ordering::Relaxed);
        }
        io.perform(read);
        for _ in 0..MAX_CHAINED_READS {
            if !io.perform_next() {
                break;
            }
        }
    }
}

impl fmt::Debug for DuckDbReadTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckDbReadTask")
            .field("size", &self.io_size())
            .finish_non_exhaustive()
    }
}

/// The message of a caught panic.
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

    use scandal::budget::SegmentBudget;
    use scandal::io::{
        ByteRead, FetchPriority, IoIntent, IoLimits, IoScheduler, ObjectSpec, ReadTarget,
    };
    use scandal::sync::WaitQueue;
    use std::sync::Barrier;
    use std::task::{Wake, Waker};
    use std::thread;

    use super::ParkableTask;
    use super::Rescheduler;
    use super::Waiting;
    use super::WorkerWaitState;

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
    fn idle_driver_observes_new_demand_then_a_refund() {
        let budget = SegmentBudget::new(64);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
        let object = scheduler.register(ObjectSpec::nvme("queued", Some(64)));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let held = budget.try_force_acquire(64).unwrap();
        let driver = scheduler.driver_waiter();
        let _ = session.submit(
            ReadTarget::new(object, ByteRead::range(0, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut session);
        assert!(driver.has_advanced());
        assert!(scheduler.issue_reads(None, 1).next().is_none());
        let task = CountingTask(Arc::default());
        let mut state = WorkerWaitState::default();
        let (park, waker) = state.park_waker();
        let registration = scheduler.register_dispatch(waker).expect("stable dispatch");
        assert!(park.park(&task));
        drop(held);
        assert_eq!(task.0.load(Ordering::Acquire), 1);
        assert!(registration.resume(1).next().is_some());
    }

    #[test]
    fn worker_wake_does_not_consume_a_racing_dispatch() {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let worker = WaitQueue::new();
        let mut state = WorkerWaitState::default();
        let task = CountingTask(Arc::default());
        let (park, waker) = state.park_waker();
        let worker_wait = worker.waiter().register_scoped(waker.clone()).unwrap();
        let dispatch = scheduler.register_dispatch(waker).unwrap();
        assert!(park.park(&task));
        state.parked = Some((worker_wait, Some(dispatch)));

        worker.notify_all();
        let object = scheduler.register(ObjectSpec::nvme("other-session", Some(64)));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let _ = session.submit(
            ReadTarget::new(object, ByteRead::range(0, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut session);
        assert_eq!(task.0.load(Ordering::Acquire), 1);
        assert_eq!(state.withdraw().unwrap().resume(1).len(), 1);
        assert!(state.withdraw().is_none());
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
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let dispatch = scheduler.register_dispatch(Waker::noop().clone()).unwrap();
        state.parked = Some((registration, Some(dispatch)));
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
    pub static BEFORE_SCAN: std::cell::Cell<Option<fn(&str)>> = const { std::cell::Cell::new(None) };
}
