// SPDX-License-Identifier: Apache-2.0
//! Who reads for a scan. A pipeline task reads itself when it is polled. For files that are not
//! local, tasks on DuckDB's async pool read as well, one read each at a time, as many as the scan asks for.

use std::ops::Deref;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::{Relaxed, SeqCst}};
use std::sync::{Arc, Weak};

use scandal::sync::WaitQueue;
use scandal_next::scan::Scan;
use vortex::error::{VortexResult, vortex_err};

use super::next::File;
use crate::cpp;
use crate::duckdb::check_vx_error;
use crate::native_io::{NATIVE_IO_STATS, panic_message};

/// DuckDB's executor for the async tasks of one scan.
pub(super) struct AsyncPool(NonNull<cpp::duckdb_vx_readers_>);

// SAFETY: DuckDB schedules tasks from any thread.
unsafe impl Send for AsyncPool {}
// SAFETY: as above.
unsafe impl Sync for AsyncPool {}

impl AsyncPool {
    /// Nothing if DuckDB has no async threads. Otherwise also how many it has.
    ///
    /// # Safety
    /// The context must be live, and stay so until this is dropped.
    pub unsafe fn new(context: cpp::duckdb_client_context) -> Option<(Self, usize)> {
        let mut threads = 0;
        // SAFETY: the caller's.
        let pool = unsafe { cpp::duckdb_vx_readers_new(context, &raw mut threads) };
        Some((Self(NonNull::new(pool)?), usize::try_from(threads).unwrap_or(usize::MAX)))
    }
}

impl Drop for AsyncPool {
    // SAFETY: it is ours, and freed once.
    fn drop(&mut self) { unsafe { cpp::duckdb_vx_readers_free(self.0.as_ptr()) } }
}

/// The scan has more reads to give than it said when it was last asked.
pub(super) struct Demand {
    wanted: AtomicBool,
    /// Where each worker waits, so that a ring wakes no other.
    pub bells: Box<[WaitQueue]>,
    /// Tasks hear of it from whoever steps the scan or completes a read. Workers have to be woken.
    by_tasks: bool,
}

impl Demand {
    pub fn new(workers: usize, by_tasks: bool) -> Self {
        Self { wanted: AtomicBool::new(false), bells: (0..workers).map(|_| WaitQueue::new()).collect(), by_tasks }
    }

    pub fn rose(&self) { if self.by_tasks { self.wanted.store(true, SeqCst) } else { self.ring_one() } }

    /// One that waits. If none does, those that are about to look again.
    fn ring_one(&self) {
        match self.bells.iter().find(|bell| bell.waiter_count() > 0) {
            Some(bell) => { bell.notify_all(); }
            None => for bell in &self.bells { bell.notify_all(); }
        }
    }
}

/// A scan with its files and those who read them.
pub(super) struct Reading {
    pub scan: Scan,
    pub file: File,
    pub demand: Arc<Demand>,
    pool: Option<AsyncPool>,
    /// Tasks that are scheduled and have still to ask the scan for a read.
    coming: AtomicUsize,
}

impl Reading {
    pub fn new(scan: Scan, file: File, demand: Arc<Demand>, pool: Option<AsyncPool>) -> Self {
        Self { scan, file, demand, pool, coming: AtomicUsize::new(0) }
    }

    pub fn has_tasks(&self) -> bool { self.pool.is_some() }

    /// Does the read that the scan wants most now, if it wants one.
    pub fn read_one(&self) -> bool {
        let Some(read) = self.scan.next_read(self.file.now()) else { return false };
        if cfg!(any(test, feature = "_test-harness")) { NATIVE_IO_STATS.inline_reads.fetch_add(1, Relaxed); }
        // Tasks are kept coming by the caller.
        if !self.has_tasks() && self.scan.more_reads() > 0 { self.demand.ring_one() }
        let bytes = self.perform(read.span());
        read.complete(self.file.now(), bytes);
        true
    }

    fn perform(&self, span: scandal_next::plan::Span) -> VortexResult<vortex::buffer::ByteBuffer> {
        catch_unwind(AssertUnwindSafe(|| self.file.fetch(span)))
            .unwrap_or_else(|panic| Err(vortex_err!("a read panicked: {}", panic_message(&*panic))))
    }

    /// Schedules as many tasks as the scan has reads for. After every step, and by every task.
    pub fn keep_reading(self: &Arc<Self>) {
        let Some(pool) = &self.pool else { return };
        if !self.demand.wanted.swap(false, SeqCst) { return }
        let more = self.scan.more_reads();
        while let Ok(_) = self.coming.fetch_update(SeqCst, SeqCst, |coming| (coming < more).then_some(coming + 1)) {
            let task = Box::into_raw(Box::new(Reader(Arc::downgrade(self))));
            let mut error = ptr::null_mut();
            // SAFETY: the pool is live, and DuckDB frees the task.
            let _ = unsafe { cpp::duckdb_vx_readers_schedule(pool.0.as_ptr(), task.cast(), &raw mut error) };
            // SAFETY: DuckDB made the error, or none.
            if let Err(error) = unsafe { check_vx_error(error) } {
                self.coming.fetch_sub(1, SeqCst);
                return self.scan.cancel(error);
            }
        }
    }

    /// No task runs or will run after it.
    pub fn end(&self) {
        // SAFETY: the pool is live. This is not one of its threads.
        if let Some(pool) = &self.pool { unsafe { cpp::duckdb_vx_readers_end(pool.0.as_ptr()) } }
    }
}

/// A task on DuckDB's async pool. It keeps nothing of the scan alive between its turns, so that
/// one that DuckDB never runs, or frees late, holds no file.
pub(crate) struct Reader(Weak<Reading>);

impl Reader {
    /// One read, and whether to come back. Others may have the thread in between.
    pub(crate) fn step(&self) -> bool {
        let Some(reading) = self.0.upgrade() else { return false };
        catch_unwind(AssertUnwindSafe(|| reading.turn())).unwrap_or_else(|panic| {
            reading.scan.cancel(vortex_err!("a read task panicked: {}", panic_message(&*panic)));
            false
        })
    }
}

impl Reading {
    fn turn(self: &Arc<Self>) -> bool {
        if self.file.interrupted() { self.scan.cancel(vortex_err!("DuckDB query interrupted")) }
        let read = self.scan.next_read(self.file.now());
        self.coming.fetch_sub(1, SeqCst);
        self.keep_reading();
        let Some(read) = read else { return false };
        NATIVE_IO_STATS.reads_elsewhere.fetch_add(1, Relaxed);
        let bytes = self.perform(read.span());
        read.complete(self.file.now(), bytes);
        // It asks again itself.
        self.coming.fetch_add(1, SeqCst);
        self.keep_reading();
        true
    }
}

/// The scan as a pipeline sees it. Its tasks end before anything that they use.
pub(super) struct Readers(Arc<Reading>);

impl Readers {
    pub fn new(reading: Reading) -> Self { Self(Arc::new(reading)) }
}

impl Deref for Readers {
    type Target = Arc<Reading>;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl Drop for Readers {
    fn drop(&mut self) { self.0.end() }
}
