//! The same host for both engines: workers, and either a pool of `pread` threads or none.

use std::fs::File;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};

use parking_lot::{Condvar, Mutex};
use scandal::host::LocalFileDriver;
use vortex_array::ExecutionCtx;
use vortex_array::ArrayRef;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{SharedVortexResult, VortexResult};

pub enum Progress {
    Batch(ArrayRef),
    Continue,
    Idle,
    Done,
}

#[derive(Clone, Copy, Debug)]
pub struct ReadAt {
    pub id: u64,
    pub offset: u64,
    pub len: usize,
    pub align: Alignment,
}

/// A running scan of either engine.
pub trait Job: Sync {
    type Worker;
    fn worker(&self) -> Self::Worker;
    /// What this worker sleeps on when it is idle.
    fn bell<'a>(&'a self, worker: &'a Self::Worker) -> &'a Bell;
    /// What threads that only read sleep on.
    fn readers(&self) -> &Bell;
    fn step(&self, worker: &mut Self::Worker, ctx: &mut ExecutionCtx) -> VortexResult<Progress>;
    fn take_reads(&self, max: usize) -> Vec<ReadAt>;
    fn complete(&self, read: ReadAt, bytes: SharedVortexResult<ByteBuffer>);
}

/// Threads park on this.
#[derive(Default)]
pub struct Bell {
    epoch: AtomicU64,
    waiting: Mutex<usize>,
    rung: Condvar,
}

impl Bell {
    pub fn epoch(&self) -> u64 {
        self.epoch.load(SeqCst)
    }
    pub fn ring(&self) {
        self.epoch.fetch_add(1, SeqCst);
        if *self.waiting.lock() > 0 {
            self.rung.notify_all();
        }
    }
    /// Wakes one thread at most, for something that one can deal with.
    pub fn ring_one(&self) {
        self.epoch.fetch_add(1, SeqCst);
        if *self.waiting.lock() > 0 {
            self.rung.notify_one();
        }
    }
    pub fn wait(&self, seen: u64) {
        let mut waiting = self.waiting.lock();
        *waiting += 1;
        while self.epoch() == seen {
            self.rung.wait(&mut waiting);
        }
        *waiting -= 1;
    }
}

/// Which readers to use.
#[derive(Clone, Debug)]
pub enum Format {
    Parquet,
    Vortex,
    /// One table of a database file.
    DuckDb { table: String },
}

/// Everything read from the file, the footer included.
pub struct Disk {
    pub file: File,
    pub len: u64,
    pub format: Format,
    pub trace: bool,
    pub reads: AtomicU64,
    pub bytes: AtomicU64,
}

impl Disk {
    pub fn read(&self, offset: u64, len: usize, align: Alignment) -> SharedVortexResult<ByteBuffer> {
        let n = self.reads.fetch_add(1, SeqCst);
        self.bytes.fetch_add(len as u64, SeqCst);
        if self.trace {
            eprintln!("read {n:4} {offset:>12} +{len}");
        }
        LocalFileDriver::read_at(&self.file, offset, len, align)
    }
}

pub struct Pool {
    pub workers: usize,
    /// Threads that only read. With none, an idle worker reads instead.
    pub io: usize,
}

/// Runs the scan to its end. `sink` sees every batch on the worker that made it.
pub fn run<J: Job>(
    job: &J,
    disk: &Disk,
    pool: &Pool,
    ctx: impl Fn() -> ExecutionCtx + Sync,
    sink: impl Fn(ArrayRef, &mut ExecutionCtx) -> VortexResult<()> + Sync,
) -> VortexResult<()> {
    let readers = job.readers();
    let over = AtomicBool::new(false);
    let serve = |max: usize| {
        let reads = job.take_reads(max);
        for &read in &reads {
            job.complete(read, disk.read(read.offset, read.len, read.align));
        }
        !reads.is_empty()
    };
    let work = || -> VortexResult<()> {
        let (mut worker, mut ctx) = (job.worker(), ctx());
        loop {
            let seen = job.bell(&worker).epoch();
            let progress = job.step(&mut worker, &mut ctx)?;
            match progress {
                Progress::Batch(array) => sink(array, &mut ctx)?,
                Progress::Continue => {}
                Progress::Idle if pool.io == 0 && serve(8) => {}
                Progress::Idle => job.bell(&worker).wait(seen),
                Progress::Done => return Ok(()),
            }
        }
    };
    if pool.io == 0 && pool.workers == 1 {
        return work();
    }
    std::thread::scope(|scope| {
        for _ in 0..pool.io {
            scope.spawn(|| {
                while !over.load(SeqCst) {
                    let seen = readers.epoch();
                    // The flag is set before the last ring.
                    if !serve(1) && !over.load(SeqCst) {
                        readers.wait(seen);
                    }
                }
            });
        }
        let handles: Vec<_> = (0..pool.workers).map(|_| scope.spawn(work)).collect();
        let results: Vec<_> = handles.into_iter().map(|handle| handle.join().expect("worker")).collect();
        over.store(true, SeqCst);
        readers.ring();
        results.into_iter().collect()
    })
}
