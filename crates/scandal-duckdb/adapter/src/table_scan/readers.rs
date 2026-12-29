// SPDX-License-Identifier: Apache-2.0
//! Who reads for a scan. A pipeline task reads itself when it is polled. For files that are not
//! local, tasks on DuckDB's async pool read as well, one read each at a time, as many as the scan asks for.

use std::ops::Deref;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr::{self, NonNull};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Weak};

use crate::native_io::WaitQueue;
use parking_lot::{Condvar, Mutex};
use scandal_next::files::Reader as FileReader;
use scandal_next::scan::{QueuedReader, Read, ReaderQueue, Scan};
use vortex::error::{VortexResult, vortex_err};

use super::next::{File, now};
use crate::cpp;
use crate::duckdb::check_vx_error;
use crate::native_io::{FsFile, NATIVE_IO_STATS, panic_message};

/// Drain must wait for ScheduleTask to return, even on unwind. A call
/// into DuckDB can itself run a task, so it cannot hold the drain lock.
#[derive(Default)]
struct Submissions {
    state: Mutex<Submitting>,
    idle: Condvar,
}

#[derive(Default)]
struct Submitting {
    active: usize,
    closed: bool,
}

struct Submission<'a>(&'a Submissions);

impl Drop for Submission<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        state.active -= 1;
        if state.active == 0 && state.closed {
            self.0.idle.notify_all();
        }
    }
}

impl Submissions {
    fn submit(&self, schedule: impl FnOnce()) {
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        state.active += 1;
        drop(state);
        let _submission = Submission(self);
        schedule();
    }

    fn drain(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        while state.active != 0 {
            self.idle.wait(&mut state);
        }
    }
}

/// DuckDB's executor for the async tasks of one scan.
pub(super) struct AsyncPool {
    executor: NonNull<cpp::duckdb_vx_readers_>,
    queue: ReaderQueue,
    submissions: Submissions,
}

// SAFETY: DuckDB schedules tasks from any thread.
unsafe impl Send for AsyncPool {}
// SAFETY: as above.
unsafe impl Sync for AsyncPool {}

impl AsyncPool {
    fn schedule(&self, task: Reader) -> VortexResult<()> {
        let task = Box::into_raw(Box::new(task));
        let mut error = ptr::null_mut();
        // SAFETY: DuckDB consumes the task even on failure.
        unsafe {
            let _ = cpp::duckdb_vx_readers_schedule(
                self.executor.as_ptr(),
                task.cast(),
                &raw mut error,
            );
            check_vx_error(error)
        }
    }

    pub(super) fn metadata(&self, task: impl FnOnce() + Send + 'static) -> VortexResult<()> {
        self.schedule(Reader::Metadata(Box::new(task)))
    }

    pub(super) fn join(&self) -> VortexResult<()> {
        let mut error = ptr::null_mut();
        // SAFETY: the caller owns the pool until the executor returns.
        unsafe {
            let _ = cpp::duckdb_vx_readers_join(self.executor.as_ptr(), &raw mut error);
            check_vx_error(error)
        }
    }

    pub(super) fn drain(&self) {
        // SAFETY: called by the submitting pipeline thread.
        unsafe { cpp::duckdb_vx_readers_end(self.executor.as_ptr()) }
    }

    /// Nothing if DuckDB has no async threads. Otherwise also how many it has.
    ///
    /// # Safety
    /// The context must be live, and stay so until this is dropped.
    pub unsafe fn new(context: cpp::duckdb_client_context) -> Option<(Self, usize)> {
        let mut threads = 0;
        // SAFETY: the caller's.
        let pool = unsafe { cpp::duckdb_vx_readers_new(context, &raw mut threads) };
        Some((
            Self {
                executor: NonNull::new(pool)?,
                queue: ReaderQueue::default(),
                submissions: Submissions::default(),
            },
            usize::try_from(threads).unwrap_or(usize::MAX),
        ))
    }
}

impl Drop for AsyncPool {
    // SAFETY: it is ours, and freed once.
    fn drop(&mut self) {
        unsafe { cpp::duckdb_vx_readers_free(self.executor.as_ptr()) }
    }
}

/// Where each worker waits, so that a ring wakes no other.
pub(super) struct Bells(pub Box<[WaitQueue]>);

impl Bells {
    pub fn new(workers: usize) -> Self {
        Self((0..workers).map(|_| WaitQueue::new()).collect())
    }

    pub fn pass(&self, wanted: usize) {
        if wanted > 0 {
            self.ring_one();
        }
    }

    /// One that waits. If none does, those that are about to look again.
    pub fn ring_one(&self) {
        match self.0.iter().find(|bell| bell.waiter_count() > 0) {
            Some(bell) => {
                bell.notify_all();
            }
            None => {
                for bell in &self.0 {
                    bell.notify_all();
                }
            }
        }
    }
}

/// A scan with its files and those who read them.
pub(crate) struct Reading {
    pub scan: Scan,
    pub(super) completed_bytes: std::sync::atomic::AtomicU64,
    pub file: File,
    pub(super) bells: Arc<Bells>,
    pool: Option<AsyncPool>,
}

impl Reading {
    pub(super) fn new(scan: Scan, file: File, bells: Arc<Bells>, pool: Option<AsyncPool>) -> Self {
        Self {
            scan,
            completed_bytes: Default::default(),
            file,
            bells,
            pool,
        }
    }

    pub fn has_tasks(&self) -> bool {
        self.pool.is_some()
    }

    /// A pipeline worker pulls on demand or before it parks, without an async pool.
    pub fn read_one(&self, reader: &mut FileReader<FsFile>) -> bool {
        let Some(read) = self.scan.next_read(now()) else {
            return false;
        };
        if cfg!(any(test, feature = "_test-harness")) {
            NATIVE_IO_STATS.inline_reads.fetch_add(1, Relaxed);
        }
        self.bells.pass(self.scan.more_reads());
        self.complete(read, reader);
        true
    }

    fn complete(&self, read: Read, reader: &mut FileReader<FsFile>) {
        #[cfg(feature = "_test-harness")]
        {
            let active = NATIVE_IO_STATS.active_readers.fetch_add(1, Relaxed) + 1;
            NATIVE_IO_STATS.peak_readers.fetch_max(active, Relaxed);
        }
        let sent = now();
        let bytes = catch_unwind(AssertUnwindSafe(|| self.file.fetch_read(&read, reader)))
            .unwrap_or_else(|panic| {
                Err(vortex_err!("a read panicked: {}", panic_message(&*panic)))
            });
        #[cfg(feature = "_test-harness")]
        NATIVE_IO_STATS.active_readers.fetch_sub(1, Relaxed);
        if let Ok(data) = &bytes {
            self.completed_bytes.fetch_add(data.len() as u64, Relaxed);
        }
        read.complete_timed(sent, now, bytes);
    }

    /// After a pipeline step or async completion. Only queued calls count against demand.
    pub fn keep_reading(self: &Arc<Self>) {
        let Some(pool) = &self.pool else { return };
        let batch = pool.queue.fill(&self.scan);
        if batch.len() == 0 {
            return;
        }
        pool.submissions.submit(|| {
            for queued in batch {
                if let Err(error) = pool.schedule(Reader::Scan(Arc::downgrade(self), queued)) {
                    return self.scan.cancel(error);
                }
            }
        });
    }

    /// No task runs or will run after it.
    fn end(&self) {
        if let Some(pool) = &self.pool {
            // Close demand, then wait for submissions that already took a
            // batch. A landing inside CancelAndDrain must see an empty queue.
            self.scan.cancel(vortex_err!("DuckDB stopped reading"));
            pool.submissions.drain();
            pool.drain();
        }
    }
}

/// A queued task owns no file. DuckDB executes it once or drops it during cancellation.
pub(crate) enum Reader {
    Scan(Weak<Reading>, QueuedReader),
    Metadata(Box<dyn FnOnce() + Send>),
}

impl Reader {
    pub(crate) fn execute(self) {
        let (reading, queued) = match self {
            Self::Scan(reading, queued) => (reading, queued),
            Self::Metadata(task) => return task(),
        };
        let Some(reading) = reading.upgrade() else {
            return;
        };
        let result = catch_unwind(AssertUnwindSafe(|| {
            if reading.file.interrupted() {
                return reading.scan.cancel(vortex_err!("DuckDB query interrupted"));
            }
            let Some(read) = queued.next_read(&reading.scan, now()) else {
                return;
            };
            NATIVE_IO_STATS.reads_elsewhere.fetch_add(1, Relaxed);
            // Give the shared pool another scheduling decision after each read.
            reading.complete(read, &mut FileReader::default());
            reading.keep_reading();
        }));
        if let Err(panic) = result {
            reading.scan.cancel(vortex_err!(
                "a read task panicked: {}",
                panic_message(&*panic)
            ));
        }
    }
}

/// The scan as a pipeline sees it. Its tasks end before anything that they use.
pub(super) struct Readers(Arc<Reading>);

impl Readers {
    pub fn new(reading: Reading) -> Self {
        Self(Arc::new(reading))
    }
}

impl Deref for Readers {
    type Target = Arc<Reading>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for Readers {
    fn drop(&mut self) {
        self.0.end()
    }
}

#[cfg(test)]
#[test]
fn scheduling_does_not_hold_the_drain_lock() {
    let queue = Submissions::default();
    queue.submit(|| {
        assert_eq!(queue.state.try_lock().unwrap().active, 1);
        queue.submit(|| assert_eq!(queue.state.try_lock().unwrap().active, 2));
    });
    queue.drain();
    queue.submit(|| panic!("scheduled after drain"));
}

#[cfg(test)]
#[test]
fn output_passes_the_consumed_reader_wake() {
    let bells = Arc::new(Bells::new(2));
    let target = Arc::clone(&bells);
    let ask = scandal_next_core::work::Ask::new(move || target.ring_one());
    let _parked: Vec<_> = bells
        .0
        .iter()
        .map(|bell| {
            bell.waiter()
                .register_scoped(std::task::Waker::noop().clone())
                .unwrap()
        })
        .collect();
    let sleeping = || bells.0.iter().map(WaitQueue::waiter_count).sum::<usize>();
    let queued = || 1;
    ask.changed(queued);
    assert_eq!(sleeping(), 1);
    // The first worker takes output. Demand has not changed, so no second edge.
    ask.changed(queued);
    assert_eq!(sleeping(), 1);
    bells.pass(ask.arm(queued));
    assert_eq!(sleeping(), 0);
}
