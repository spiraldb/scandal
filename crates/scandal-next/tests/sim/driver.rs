//! A single-threaded host: virtual clock, workers and device. [`crate::threads`] is the other host.
//!
//! A step runs at once in real time and then occupies its worker for the cost it accrued. So other
//! workers can see its effects a little early, and the clock can run backwards between steps of
//! different workers, by at most one step.

use rustc_hash::FxHashMap as HashMap;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use scandal_next::plan::Span;
use scandal_next::scan::{Batch, Progress, Read, Scan, Stats, Worker};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::table::Rng;
use crate::toy::{Probe, Toy};

/// What the hosts here can drive, which is the scan or [`crate::naive::Naive`].
pub trait ScanSource: Sync {
    fn pull(&self, now: u64) -> Option<Issued>;
    fn worker(&self) -> Box<dyn Stepper>;
    fn cancel(&self);
    fn stats(&self) -> Stats;
}

pub trait Stepper: Send {
    fn step(&mut self, now: &dyn Fn() -> u64) -> VortexResult<Act>;
}

/// [`Progress`], with a read that both kinds of engine can make.
pub enum Act {
    Output(Batch),
    Reads(Vec<Issued>),
    Continue,
    Idle,
    Done,
}

pub struct Issued {
    pub span: Span,
    pub settle: Settle,
}
pub type Settle = Box<dyn FnOnce(u64, VortexResult<ByteBuffer>) + Send>;

impl ScanSource for Scan {
    fn pull(&self, now: u64) -> Option<Issued> {
        self.next_read(now).map(Issued::from)
    }
    fn worker(&self) -> Box<dyn Stepper> {
        Box::new(Scan::worker(self))
    }
    fn cancel(&self) {
        Scan::cancel(self, vortex_err!("the host cancelled"))
    }
    fn stats(&self) -> Stats {
        Scan::stats(self)
    }
}

impl Stepper for Worker {
    fn step(&mut self, now: &dyn Fn() -> u64) -> VortexResult<Act> {
        Ok(match Worker::step(self, now)? {
            Progress::Output(batch) => Act::Output(batch),
            Progress::Continue => Act::Continue,
            Progress::Idle => Act::Idle,
            Progress::Done => Act::Done,
        })
    }
}

impl From<Read> for Issued {
    fn from(read: Read) -> Self {
        Self {
            span: read.span(),
            settle: Box::new(|now, result| read.complete(now, result)),
        }
    }
}

/// Everybody hears it, and rings that nobody listened to in between are one.
pub struct Bell {
    clock: Arc<Clock>,
    rings: Mutex<u64>,
    heard: Condvar,
    first: AtomicU64,
}

impl Bell {
    pub fn new(clock: &Arc<Clock>) -> Arc<Self> {
        Arc::new(Self {
            clock: Arc::clone(clock),
            rings: Mutex::default(),
            heard: Condvar::new(),
            first: AtomicU64::new(u64::MAX),
        })
    }
    pub fn ring(&self) {
        self.first.fetch_min(self.clock.now(), Relaxed);
        *self.rings.lock() += 1;
        self.heard.notify_all();
    }
    pub fn rings(&self) -> u64 {
        *self.rings.lock()
    }
    /// When it was first rung since the last look.
    fn take(&self) -> Option<u64> {
        Some(self.first.swap(u64::MAX, Relaxed)).filter(|at| *at < u64::MAX)
    }
    /// False if it stays silent.
    pub fn wait(&self, seen: u64) -> bool {
        let mut rings = self.rings.lock();
        while *rings == seen {
            if self
                .heard
                .wait_for(&mut rings, Duration::from_secs(10))
                .timed_out()
            {
                return false;
            }
        }
        true
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Profile {
    pub name: &'static str,
    pub latency_ns: u64,
    /// None is infinite.
    pub bytes_per_s: Option<u64>,
    pub concurrency: usize,
    /// From this time on the bandwidth is another.
    pub change: Option<(u64, u64)>,
}

pub const PROFILES: [Profile; 4] = [
    Profile {
        name: "resident",
        latency_ns: 0,
        bytes_per_s: None,
        concurrency: 1024,
        change: None,
    },
    Profile {
        name: "nvme",
        latency_ns: 100_000,
        bytes_per_s: Some(3_000_000_000),
        concurrency: 128,
        change: None,
    },
    Profile {
        name: "object",
        latency_ns: 30_000_000,
        bytes_per_s: Some(1_000_000_000),
        concurrency: 64,
        change: None,
    },
    Profile {
        name: "slow",
        latency_ns: 30_000_000,
        bytes_per_s: Some(50_000_000),
        concurrency: 64,
        change: None,
    },
];

/// Requests wait out their latency in parallel and then share one pipe in arrival order.
pub struct Device {
    profile: Profile,
    pipe_free: u64,
    pub in_flight: usize,
}

impl Device {
    pub fn new(profile: Profile) -> Self {
        Self {
            profile,
            pipe_free: 0,
            in_flight: 0,
        }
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
        let Some(rate) = self.profile.bytes_per_s else {
            return now;
        };
        let start = self.pipe_free.max(now);
        let rate = self
            .profile
            .change
            .filter(|(at, _)| start >= *at)
            .map_or(rate, |(_, rate)| rate);
        self.pipe_free = start + (u128::from(len) * 1_000_000_000).div_ceil(rate.into()) as u64;
        self.pipe_free
    }
    pub fn finish(&mut self) {
        self.in_flight -= 1;
    }
}

/// Time of the running step or event, plus the CPU charged to it so far.
pub struct Clock {
    base: AtomicU64,
    probe: Arc<Probe>,
    /// Real time instead.
    real: Option<Instant>,
}

impl Clock {
    pub fn new(probe: Arc<Probe>, is_real: bool) -> Arc<Self> {
        Arc::new(Self {
            base: AtomicU64::new(0),
            probe,
            real: is_real.then(Instant::now),
        })
    }
    pub fn now(&self) -> u64 {
        self.real.map_or_else(
            || self.base.load(Relaxed) + self.probe.cpu_ns.load(Relaxed),
            |start| u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX),
        )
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
    /// The engine rings it.
    pub bell: Arc<Bell>,
    pub workers: usize,
    pub profile: Profile,
    pub step_ns: u64,
    pub seed: u64,
    /// Vary latency and step cost, so that completions overtake each other.
    pub jitter: bool,
    /// Reads covering this byte of this object fail.
    pub fail: Option<(u32, u64)>,
    pub cancel_at_step: Option<u64>,
    /// Of those that find something to do.
    pub max_steps: u64,
    /// Before each step, with the number of steps so far.
    pub before_step: Box<dyn FnMut(u64) + Send + 'a>,
    /// When a batch reaches the host.
    pub on_batch: Box<dyn FnMut(&Batch) + Send + 'a>,
}

/// What waits before the link, on the link and before the workers. Times are summed over idle workers.
#[derive(Default)]
pub struct Stocks {
    pub idle: u64,
    /// Nothing on the way or unopened.
    pub idle_unread: u64,
    /// Nothing registered that could be issued.
    pub idle_queued: u64,
    /// Neither.
    pub idle_unread_queued: u64,
    pub most_queued: usize,
    pub most_unread: usize,
    pub most_ready: usize,
}

#[derive(Default)]
pub struct Outcome {
    pub stocks: Stocks,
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
    /// Steps that found nothing to do, and times that a sleeping worker was woken.
    pub empty: u64,
    pub woken: u64,
    /// Steps actually taken after waking, and how many went straight back to sleep.
    pub wakes: u64,
    pub idle_after_wake: u64,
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

enum Event {
    Worker(usize),
    FirstByte(Issued),
    Complete(Issued),
    Deliver(Batch),
}

struct Queue {
    heap: BinaryHeap<Reverse<(u64, u64, u64)>>,
    events: HashMap<u64, Event>,
    next: u64,
    rng: Rng,
}

impl Queue {
    /// Simultaneous events run in random order.
    fn push(&mut self, at: u64, event: Event) {
        self.next += 1;
        self.heap.push(Reverse((at, self.rng.next(), self.next)));
        self.events.insert(self.next, event);
    }
    fn pop(&mut self) -> Option<(u64, Event)> {
        let Reverse((at, _, id)) = self.heap.pop()?;
        Some((at, self.events.remove(&id).unwrap()))
    }
}

pub fn run(engine: &dyn ScanSource, mut setup: Setup) -> Outcome {
    let mut out = Outcome::default();
    let mut last_output = 0;
    let mut rng = Rng::new(setup.seed ^ 0xD15C);
    let mut queue = Queue {
        heap: BinaryHeap::new(),
        events: HashMap::default(),
        next: 0,
        rng: Rng::new(setup.seed),
    };
    let mut device = Device::new(setup.profile);
    let clock = Arc::clone(&setup.clock);
    let mut workers: Vec<_> = (0..setup.workers).map(|_| engine.worker()).collect();
    let mut parked: Vec<(usize, u64)> = vec![];
    let mut resumed = vec![false; setup.workers];
    let mut done = 0;
    let mut covered: Vec<Span> = vec![];
    for worker in 0..setup.workers {
        queue.push(0, Event::Worker(worker));
    }
    // One extra step for every parked worker before a stall is reported, to tell the causes apart.
    let mut rescued = false;
    let (mut before, mut stock) = (0, Stats::default());
    loop {
        let Some((now, event)) = queue.pop() else {
            if done == setup.workers || out.error.is_some() || out.fault.is_some() {
                break;
            }
            assert_eq!(device.in_flight, 0);
            if rescued {
                out.fault = Some(format!(
                    "stall: {} workers idle, {done} done, nothing in flight",
                    parked.len()
                ));
                break;
            }
            rescued = true;
            for (worker, at) in parked.drain(..) {
                queue.push(at, Event::Worker(worker));
            }
            continue;
        };
        if done == 0 {
            let time = now.saturating_sub(before) * parked.len() as u64;
            before = before.max(now);
            let Stats {
                queued_bytes,
                bytes_in_flight,
                ready,
                ..
            } = stock;
            out.stocks.idle += time;
            out.stocks.idle_unread += if bytes_in_flight == 0 { time } else { 0 };
            out.stocks.idle_queued += if queued_bytes == 0 { time } else { 0 };
            out.stocks.idle_unread_queued += if queued_bytes + bytes_in_flight == 0 {
                time
            } else {
                0
            };
            out.stocks.most_queued = out.stocks.most_queued.max(queued_bytes);
            out.stocks.most_unread = out.stocks.most_unread.max(bytes_in_flight);
            out.stocks.most_ready = out.stocks.most_ready.max(ready);
        }
        clock.start(now);
        setup.bell.take();
        let mut by_read = false;
        // The host hears of that itself.
        let mut has_room = None;
        let over = out.error.is_some() || out.fault.is_some();
        match event {
            Event::Worker(_) if over => {}
            Event::Worker(worker) => {
                (setup.before_step)(out.steps);
                // Everybody hears of a step or a read that has news, so at most all workers step for nothing.
                let busy = out.steps - out.empty;
                let spins = out.empty > setup.workers as u64 * (1 + busy + out.reads);
                // Bound work without delivery and the number of deliveries separately.
                // A wide scan can exceed the work limit while steadily returning rows.
                if busy - last_output >= setup.max_steps
                    || out.batches.len() as u64 >= setup.max_steps
                    || spins
                {
                    out.fault = Some(format!(
                        "no end after {} steps, {} of them empty",
                        out.steps, out.empty
                    ));
                    continue;
                }
                let progress = if device.room() > 0
                    && let Some(read) = engine.pull(clock.now())
                {
                    Ok(Act::Reads(vec![read]))
                } else {
                    workers[worker].step(&|| clock.now())
                };
                if std::mem::take(&mut resumed[worker]) {
                    out.wakes += 1;
                    out.idle_after_wake += u64::from(matches!(progress, Ok(Act::Idle)));
                }
                out.steps += 1;
                // Starting a read costs next to nothing.
                let is_read = matches!(progress, Ok(Act::Reads(_)));
                let mut cost =
                    setup.probe.cpu_ns.load(Relaxed) + if is_read { 0 } else { setup.step_ns };
                if setup.jitter {
                    cost += rng.next() % (cost + 1);
                }
                out.cpu += cost;
                let end = now + cost;
                if rescued && !matches!(progress, Ok(Act::Idle)) {
                    out.fault.get_or_insert_with(|| {
                        "a missing notification: nothing in flight, but a step made progress".into()
                    });
                }
                match progress {
                    Err(_) if out.cancelled => done += 1,
                    Err(error) => {
                        let error = error.to_string();
                        for worker in &mut workers {
                            if worker
                                .step(&|| clock.now())
                                .err()
                                .is_none_or(|other| other.to_string() != error)
                            {
                                out.fault = Some(format!("not every worker was told: {error}"));
                            }
                        }
                        out.error = Some(error);
                    }
                    Ok(Act::Idle) => {
                        out.empty += 1;
                        parked.push((worker, end));
                    }
                    Ok(Act::Done) => {
                        done += 1;
                        out.elapsed = out.elapsed.max(end);
                    }
                    Ok(Act::Continue) => queue.push(end, Event::Worker(worker)),
                    Ok(Act::Reads(reads)) => {
                        for read in reads {
                            assert!(read.span.len > 0, "an empty read");
                            out.reads += 1;
                            out.bytes += u64::from(read.span.len);
                            out.reads_after_cancel += u64::from(out.cancelled);
                            covered.push(read.span);
                            let at = device.start(now, setup.jitter.then_some(&mut rng));
                            queue.push(at, Event::FirstByte(read));
                        }
                        queue.push(end, Event::Worker(worker));
                    }
                    Ok(Act::Output(batch)) => {
                        last_output = busy;
                        out.elapsed = out.elapsed.max(end);
                        // Ordered output means the order in which steps returned batches.
                        out.batches.push(Batch {
                            array: batch.array.clone(),
                            rows: batch.rows.clone(),
                            ..batch
                        });
                        queue.push(end, Event::Deliver(batch));
                        queue.push(end, Event::Worker(worker));
                    }
                }
                if setup.cancel_at_step == Some(out.steps) {
                    engine.cancel();
                    out.cancelled = true;
                }
            }
            Event::FirstByte(read) => {
                let at = device.transfer(now, read.span.len.into());
                queue.push(at, Event::Complete(read));
            }
            Event::Complete(read) => {
                has_room = (device.room() == 0).then_some(now);
                device.finish();
                let Span {
                    object,
                    offset,
                    len,
                } = read.span;
                let fails = setup.fail.is_some_and(|(o, at)| {
                    o == object && (offset..offset + u64::from(len)).contains(&at)
                });
                out.reads_failed += u64::from(fails);
                out.bytes_failed += if fails { len.into() } else { 0 };
                let result = if fails {
                    Err(vortex_err!("injected failure"))
                } else {
                    Ok(setup.toy.device(read.span))
                };
                (read.settle)(clock.now(), result);
                by_read = true;
            }
            Event::Deliver(batch) => (setup.on_batch)(&batch),
        }
        stock = engine.stats();
        if let Some(at) = setup.bell.take().or(has_room) {
            out.woken += parked.len() as u64;
            for (worker, since) in parked.drain(..) {
                resumed[worker] = true;
                let at = at.max(since);
                *(if by_read {
                    &mut out.stalled_io
                } else {
                    &mut out.stalled_other
                }) += at - since;
                queue.push(at, Event::Worker(worker));
            }
        }
    }
    let mut merged: Vec<(u32, u64, u64)> = vec![];
    covered.sort_unstable();
    for Span {
        object,
        offset,
        len,
    } in covered
    {
        let end = offset + u64::from(len);
        match merged.last_mut() {
            Some((o, _, to)) if *o == object && offset < *to => {
                out.reread += end.min(*to) - offset;
                *to = end.max(*to);
            }
            _ => merged.push((object, offset, end)),
        }
    }
    // Only used bytes that came from the device: a file that was already open read none.
    let used: u64 = setup.probe.used.lock().values().sum();
    out.wasted = (out.bytes - out.bytes_failed).saturating_sub(used);
    out.reparsed = setup.probe.reparsed();
    out.engine = engine.stats();
    out
}

#[test]
fn device_model() {
    let object = PROFILES[2];
    let mut device = Device::new(object);
    // Latency overlaps and transfers queue: 64 reads of 1 MB take 30 ms + 64 ms.
    let mut last = 0;
    for _ in 0..64 {
        let first = device.start(0, None);
        assert_eq!(first, 30_000_000);
        last = device.transfer(first, 1_000_000);
    }
    assert_eq!(last, 94_000_000);
    assert_eq!(device.room(), 0);
    device.finish();
    assert_eq!(device.room(), 1);
    // An idle pipe does not save up bandwidth.
    let first = device.start(200_000_000, None);
    assert_eq!(device.transfer(first, 1_000), 230_001_000);

    let mut resident = Device::new(PROFILES[0]);
    let first = resident.start(5, None);
    assert_eq!(resident.transfer(first, 1 << 30), 5);
}
