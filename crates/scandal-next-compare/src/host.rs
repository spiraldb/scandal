//! The same host for both engines: workers, and either a pool of `pread` threads or none.

use std::fs::File;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{self, Sender};
use std::time::Instant;

use crate::store::Remote;
use parking_lot::{Condvar, Mutex};
use rustix::time::{ClockId, clock_gettime};
use scandal::host::LocalFileDriver;
use vortex_array::ArrayRef;
use vortex_array::ExecutionCtx;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{SharedVortexResult, VortexResult};

pub enum Progress<R> {
    Batch(ArrayRef),
    Reads(Vec<R>),
    Continue,
    Idle,
    Done,
}

#[derive(Clone, Copy, Debug)]
pub struct ReadAt {
    pub offset: u64,
    pub len: usize,
    pub align: Alignment,
}

/// A running scan of either engine.
pub trait Job: Sync {
    type Worker;
    type Read: Send;
    fn worker(&self) -> Self::Worker;
    /// What this worker sleeps on when it is idle.
    fn bell<'a>(&'a self, worker: &'a Self::Worker) -> &'a Bell;
    /// Wakes every worker, because there is room for reads again.
    fn ring(&self);
    /// Returns no more than `max_reads`.
    fn step(
        &self,
        worker: &mut Self::Worker,
        ctx: &mut ExecutionCtx,
        max_reads: usize,
    ) -> VortexResult<Progress<Self::Read>>;
    fn serve(&self, read: Self::Read, disk: &Disk);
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
    Lance,
    /// One table of a database file.
    DuckDb {
        table: String,
    },
}

/// Everything read from the file, the footer included.
pub struct Disk {
    pub file: File,
    pub remote: Option<Remote>,
    pub len: u64,
    pub format: Format,
    pub trace: bool,
    pub reads: AtomicU64,
    pub bytes: AtomicU64,
}

impl Disk {
    pub fn read(
        &self,
        offset: u64,
        len: usize,
        align: Alignment,
    ) -> SharedVortexResult<ByteBuffer> {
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
#[expect(
    clippy::expect_used,
    reason = "The comparison harness fails immediately on invalid setup or test data."
)]
pub fn run<J: Job>(
    job: &J,
    disk: &Disk,
    pool: &Pool,
    ctx: impl Fn() -> ExecutionCtx + Sync,
    sink: impl Fn(ArrayRef, &mut ExecutionCtx) -> VortexResult<()> + Sync,
) -> VortexResult<()> {
    // Reads that no thread has begun. A few more than `pool.io` if workers ask at the same moment.
    let queued = AtomicUsize::new(0);
    let parked = AtomicUsize::new(0);
    let (send, receive) = mpsc::channel::<J::Read>();
    let receive = Mutex::new(receive);
    let epoch = disk.trace.then(Instant::now);
    // Lance decoders can spawn from any scan worker.
    let runtime = tokio::runtime::Handle::try_current().ok();
    let work = |send: Sender<J::Read>| -> VortexResult<()> {
        let _entered = runtime.as_ref().map(|handle| handle.enter());
        let thread_ns = || {
            let t = clock_gettime(ClockId::ThreadCPUTime);
            t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
        };
        let (mut steps, mut idle, mut step_ns, mut sink_ns) = (0, 0, 0, 0);
        let (mut batches, mut first_us, mut last_us, mut wait_us) = (0, 0, 0, 0);
        let (mut worker, mut ctx) = (job.worker(), ctx());
        loop {
            let seen = job.bell(&worker).epoch();
            let start = disk.trace.then(thread_ns);
            let max_reads = match &disk.remote {
                Some(remote) => remote.store.limit,
                None => pool.io.saturating_sub(queued.load(SeqCst)),
            };
            let mut progress = job.step(&mut worker, &mut ctx, max_reads)?;
            // A worker that has to read by itself does what it can first.
            if disk.remote.is_none() && pool.io == 0 && matches!(progress, Progress::Idle) {
                progress = job.step(&mut worker, &mut ctx, 8)?;
            }
            if let Some(start) = start {
                steps += 1;
                step_ns += thread_ns() - start;
            }
            match progress {
                Progress::Batch(array) => {
                    if let Some(epoch) = epoch {
                        last_us = epoch.elapsed().as_micros();
                        if batches == 0 {
                            first_us = last_us;
                        }
                        batches += 1;
                    }
                    let start = disk.trace.then(thread_ns);
                    sink(array, &mut ctx)?;
                    if let Some(start) = start {
                        sink_ns += thread_ns() - start;
                    }
                }
                Progress::Continue => {}
                Progress::Reads(reads) if pool.io == 0 => {
                    reads.into_iter().for_each(|read| job.serve(read, disk))
                }
                Progress::Reads(reads) => {
                    for read in reads {
                        queued.fetch_add(1, SeqCst);
                        send.send(read).expect("readers outlive workers");
                    }
                }
                Progress::Idle => {
                    idle += 1;
                    let wait = disk.trace.then(Instant::now);
                    if disk.trace
                        && let Some(remote) = &disk.remote
                    {
                        if parked.fetch_add(1, SeqCst) + 1 == pool.workers {
                            eprintln!("idle {}", remote.store.us());
                        }
                        job.bell(&worker).wait(seen);
                        if parked.fetch_sub(1, SeqCst) == pool.workers {
                            eprintln!("wake {}", remote.store.us());
                        }
                    } else {
                        job.bell(&worker).wait(seen);
                    }
                    if let Some(wait) = wait {
                        wait_us += wait.elapsed().as_micros();
                    }
                }
                Progress::Done => {
                    if disk.trace {
                        eprintln!(
                            "worker steps={steps} idle={idle} step_ns={step_ns} sink_ns={sink_ns} batches={batches} first_us={first_us} last_us={last_us} wait_us={wait_us}"
                        );
                    }
                    return Ok(());
                }
            }
        }
    };
    let work = &work;
    if pool.io == 0 && pool.workers == 1 {
        return work(send);
    }
    std::thread::scope(|scope| {
        for _ in 0..pool.io {
            scope.spawn(|| {
                // Ends when the last worker does.
                while let Ok(read) = { receive.lock().recv() } {
                    if queued.fetch_sub(1, SeqCst) == pool.io {
                        job.ring();
                    }
                    job.serve(read, disk);
                }
            });
        }
        let handles: Vec<_> = (0..pool.workers)
            .map(|_| {
                let send = send.clone();
                scope.spawn(move || work(send))
            })
            .collect();
        drop(send);
        handles
            .into_iter()
            .try_for_each(|handle| handle.join().expect("worker"))
    })
}
