//! A single-threaded host: virtual clock, workers and device.
//!
//! A step runs at once in real time and then occupies its worker for the cost it accrued. So other
//! workers can see its effects a little early, and the clock can run backwards between steps of
//! different workers, by at most one step.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use parking_lot::Mutex;
use scandal_next::plan::Span;
use scandal_next::scan::{Batch, Progress, Read, ReadId, Scan, Stats};
use vortex_array::ExecutionCtx;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::table::Rng;
use crate::toy::{Probe, Toy};

pub trait Engine: Send + Sync {
    fn step(&self, ctx: &mut ExecutionCtx) -> VortexResult<Progress>;
    fn take_reads(&self, max: usize) -> Vec<Read>;
    fn complete(&self, id: ReadId, result: VortexResult<ByteBuffer>);
    fn set_wake(&self, wake: Arc<dyn Fn() + Send + Sync>);
    fn cancel(&self);
    fn stats(&self) -> Stats;
}

impl Engine for Scan {
    fn step(&self, ctx: &mut ExecutionCtx) -> VortexResult<Progress> { Scan::step(self, ctx) }
    fn take_reads(&self, max: usize) -> Vec<Read> { Scan::take_reads(self, max) }
    fn complete(&self, id: ReadId, result: VortexResult<ByteBuffer>) { Scan::complete(self, id, result) }
    fn set_wake(&self, wake: Arc<dyn Fn() + Send + Sync>) { Scan::set_wake(self, wake) }
    fn cancel(&self) { Scan::cancel(self) }
    fn stats(&self) -> Stats { Scan::stats(self) }
}

#[derive(Clone, Copy, Debug)]
pub struct Profile {
    pub name: &'static str,
    pub latency_ns: u64,
    /// None is infinite.
    pub bytes_per_s: Option<u64>,
    pub concurrency: usize,
}

pub const PROFILES: [Profile; 4] = [
    Profile { name: "resident", latency_ns: 0, bytes_per_s: None, concurrency: 1024 },
    Profile { name: "nvme", latency_ns: 100_000, bytes_per_s: Some(3_000_000_000), concurrency: 128 },
    Profile { name: "object", latency_ns: 30_000_000, bytes_per_s: Some(1_000_000_000), concurrency: 64 },
    Profile { name: "slow", latency_ns: 30_000_000, bytes_per_s: Some(50_000_000), concurrency: 64 },
];

/// Requests wait out their latency in parallel and then share one pipe in arrival order.
pub struct Device {
    profile: Profile,
    pipe_free: u64,
    pub in_flight: usize,
}

impl Device {
    pub fn new(profile: Profile) -> Self {
        Self { profile, pipe_free: 0, in_flight: 0 }
    }
    pub fn room(&self) -> usize {
        self.profile.concurrency - self.in_flight
    }
    /// When the first byte is ready.
    pub fn start(&mut self, now: u64, jitter: Option<&mut Rng>) -> u64 {
        assert!(self.room() > 0, "over the concurrency limit");
        self.in_flight += 1;
        let base = self.profile.latency_ns;
        now + jitter.map_or(base, |rng| base / 2 + rng.next() % (base + 1))
    }
    /// When the last byte arrives, given that the first is ready now.
    pub fn transfer(&mut self, now: u64, len: u64) -> u64 {
        let Some(rate) = self.profile.bytes_per_s else { return now };
        self.pipe_free = self.pipe_free.max(now) + (u128::from(len) * 1_000_000_000).div_ceil(rate.into()) as u64;
        self.pipe_free
    }
    pub fn finish(&mut self) {
        self.in_flight -= 1;
    }
}

/// Time of the running step or event, plus the CPU charged to it so far.
pub struct Clock {
    start: std::time::Instant,
    base: AtomicU64,
    probe: Arc<Probe>,
}

impl Clock {
    pub fn new(probe: Arc<Probe>) -> Arc<Self> {
        Arc::new(Self { start: std::time::Instant::now(), base: AtomicU64::new(0), probe })
    }
    pub fn now(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }
    fn start(&self, now: u64) {
        self.base.store(now, Relaxed);
        self.probe.cpu_ns.store(0, Relaxed);
    }
}

pub struct Setup<'a> {
    pub toy: &'a Toy,
    pub probe: Arc<Probe>,
    pub clock: Arc<Clock>,
    pub workers: usize,
    pub profile: Profile,
    pub step_ns: u64,
    pub seed: u64,
    /// Vary latency and step cost, so that completions overtake each other.
    pub jitter: bool,
    /// Reads covering this byte of this object fail.
    pub fail: Option<(u32, u64)>,
    pub cancel_at_step: Option<u64>,
    pub max_steps: u64,
    /// Before each step, with the number of steps so far.
    pub before_step: Box<dyn FnMut(u64) + Send + 'a>,
    /// When a batch reaches the host.
    pub on_batch: Box<dyn FnMut(&Batch) + Send + 'a>,
}

#[derive(Default)]
pub struct Outcome {
    pub batches: Vec<Batch>,
    pub error: Option<String>,
    /// A broken promise of the loop itself, such as a stall.
    pub fault: Option<String>,
    /// Until the last batch or `Done`. Reads that nobody waited for do not count.
    pub elapsed: u64,
    pub cpu: u64,
    /// Summed over workers: parked until a read completed.
    pub stalled_io: u64,
    /// Parked until another worker did something.
    pub stalled_other: u64,
    pub steps: u64,
    pub reads: u64,
    pub bytes: u64,
    /// Bytes read that never reached a codec or parser that finished.
    pub wasted: u64,
    /// Bytes read more than once.
    pub reread: u64,
    pub reads_failed: u64,
    pub bytes_failed: u64,
    /// Metadata parsed again in the same scan.
    pub reparsed: u64,
    pub reads_after_cancel: u64,
    pub cancelled: bool,
    pub engine: Stats,
}


struct Io { heap: BinaryHeap<Reverse<(std::time::Instant, u64)>>, reads: HashMap<u64, Read>, flying: usize, over: bool }

pub fn run(engine: &dyn Engine, setup: Setup, ctx: &mut ExecutionCtx) -> Outcome {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    use std::time::{Duration, Instant};
    use parking_lot::Condvar;
    let session = ctx.session().clone();
    let out = Mutex::new(Outcome::default());
    let signal = Arc::new((Mutex::new(0_u64), Condvar::new()));
    let notify = Arc::clone(&signal);
    engine.set_wake(Arc::new(move || { *notify.0.lock() += 1; notify.1.notify_all(); }));
    let io = (Mutex::new(Io { heap: BinaryHeap::new(), reads: HashMap::new(), flying: 0, over: false }), Condvar::new());
    let rng = Mutex::new(Rng::new(setup.seed ^ 0xD15C));
    let concurrency = 1 + rng.lock().below(12);
    let most = [0, 20, 200][rng.lock().below(3)];
    let before = Mutex::new((0_u64, setup.before_step));
    let (toy, fail, cancel_at, workers) = (setup.toy, setup.fail, setup.cancel_at_step, setup.workers.max(2));
    let (stop, cancelled, left) = (AtomicBool::new(false), AtomicBool::new(false), AtomicUsize::new(workers));
    let pump = || {
        let mut io_state = io.0.lock();
        while io_state.flying < concurrency && !io_state.over {
            let after = cancelled.load(SeqCst);
            let reads = engine.take_reads(concurrency - io_state.flying);
            if reads.is_empty() { break }
            let mut out = out.lock();
            for read in reads {
                out.reads += 1;
                out.bytes += u64::from(read.span.len);
                out.reads_after_cancel += u64::from(after);
                let at = Instant::now() + Duration::from_micros(rng.lock().below(most + 1) as u64);
                io_state.flying += 1;
                io_state.heap.push(Reverse((at, read.id.0)));
                io_state.reads.insert(read.id.0, read);
            }
            io.1.notify_all();
        }
    };
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| loop {
                let read = {
                    let mut state = io.0.lock();
                    loop {
                        match state.heap.peek().map(|Reverse(top)| *top) {
                            Some((at, id)) if at <= Instant::now() || state.over => { state.heap.pop(); break state.reads.remove(&id).unwrap() }
                            Some((at, _)) => { io.1.wait_until(&mut state, at); }
                            None if state.over => return,
                            None => { io.1.wait(&mut state); }
                        }
                    }
                };
                let Span { object, offset, len } = read.span;
                let fails = fail.is_some_and(|(o, at)| o == object && (offset..offset + u64::from(len)).contains(&at));
                if fails { let mut o = out.lock(); o.reads_failed += 1; o.bytes_failed += u64::from(len); }
                engine.complete(read.id, if fails { Err(vortex_err!("injected failure")) } else { Ok(toy.device(read.span)) });
                io.0.lock().flying -= 1;
                pump();
            });
        }
        for _ in 0..workers {
            scope.spawn(|| {
                let mut c = ExecutionCtx::new(session.clone());
                while !stop.load(SeqCst) {
                    let step = { let mut b = before.lock(); let n = b.0; (b.1)(n); b.0 += 1; b.0 };
                    let seen = *signal.0.lock();
                    let progress = engine.step(&mut c);
                    if cancel_at == Some(step) { engine.cancel(); cancelled.store(true, SeqCst); }
                    pump();
                    match progress {
                        Err(e) => { out.lock().error.get_or_insert(e.to_string()); stop.store(true, SeqCst); }
                        Ok(Progress::Batch(b)) => out.lock().batches.push(b),
                        Ok(Progress::Done) => break,
                        Ok(Progress::Continue) => {}
                        Ok(Progress::Idle) => {
                            let mut now = signal.0.lock();
                            let mut waited = 0;
                            while *now == seen && !stop.load(SeqCst) {
                                if signal.1.wait_for(&mut now, Duration::from_millis(50)).timed_out() { waited += 1 }
                                if waited == 100 { out.lock().fault.get_or_insert(format!("hang: idle, {} reads flying", io.0.try_lock().map_or(999, |io| io.flying))); stop.store(true, SeqCst); }
                            }
                        }
                    }
                }
                if left.fetch_sub(1, SeqCst) == 1 { io.0.lock().over = true; io.1.notify_all(); }
            });
        }
    });
    let mut out = out.into_inner();
    out.cancelled = cancelled.load(SeqCst);
    out.batches.sort_by_key(|b| b.start);
    out.wasted = 0;
    out.engine = engine.stats();
    out
}
