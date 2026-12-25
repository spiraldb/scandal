use std::sync::{Arc, Mutex, OnceLock, Weak};
use scandal_next_core::{Bank, Budget};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use scandal_next_core::{Cell, Device, Input::*, Inputs, Plan, Read, Scan, Selection, Span, Step, Turned, Worker};
use super::{Cause, ErrorAt, Log, RetryOn, Rng, Trial, When, byte, mask, ranges, shape, shuffle};
use Trial::*;

mod values;
mod events;

type Trace = Arc<Mutex<Log>>;

fn span(id: u32) -> Span { Span::new(id, 0, 8) }

fn ready(v: u64) -> Result<Step, u32> { Ok(Step::Ready(Arc::new(v), 0)) }

fn collect(log: &Trace, args: Inputs<'_>) -> Result<Step, u32> {
    log.lock().unwrap().given.extend(args.values.iter().flatten().map(|v| *v.downcast_ref::<u64>().unwrap()));
    ready(0)
}

#[derive(Default)]
struct Disk {
    issued: Vec<Span>,
    air: Vec<Read>,
}

impl Device for Disk {
    fn submit(&mut self, reads: Vec<Read>) {
        self.issued.extend(reads.iter().map(Read::span));
        self.air.extend(reads);
    }
}

struct Run {
    scan: Arc<Scan>,
    disk: Disk,
    trace: Trace,
    workers: [Worker; 2],
    done: bool,
    landed: Arc<AtomicUsize>,
}

impl Run {
    fn new(plan: Plan, trace: Trace) -> Self {
        Self::budget(plan, trace, Arc::new(Mutex::new(Bank::new(4096, 128))), None)
    }

    fn budget(plan: Plan, trace: Trace, bank: Budget, limit: Option<u64>) -> Self {
        Self { scan: Arc::new(Scan::limited(plan, bank, limit)), disk: Disk::default(), trace, workers: [Worker(0), Worker(1)], done: false, landed: Arc::default() }
    }

    fn turn(&mut self, worker: usize) -> bool {
        let result = self.scan.turn(&mut self.workers[worker], 0, &mut self.disk);
        self.done = result == Turned::Done;
        result == Turned::Did
    }

    fn drain(&mut self) {
        for _ in 0..512 {
            if !self.turn(0) { return; }
        }
        panic!("workers did not quiesce");
    }

    fn arrive(&mut self, id: u32) {
        let at = self.disk.air.iter().position(|r| r.span().object == id).unwrap();
        let read = self.disk.air.remove(at);
        let s = read.span();
        let bytes = (s.start..s.end).map(|i| byte(id % 3, i)).collect();
        self.landed.fetch_add(1, Relaxed);
        self.scan.land(read, Ok(bytes), 0);
    }

    fn log(self) -> Log {
        let mut log = std::mem::take(&mut *self.trace.lock().unwrap());
        log.reads = self.disk.issued.iter().map(|r| (r.object, r.start..r.end)).collect();
        if self.done { log.end = Some(Ok(())); }
        while let Some(batch) = self.scan.next() {
            match batch {
                Ok(batch) => log.rows.push((batch.at, batch.rows.count())),
                Err(code) => log.end = Some(Err(code)),
            }
        }
        log
    }
}

impl Trial {
    pub(super) fn present(self, seed: u64) -> Log {
        match self {
            Collision | Repeat(_) | Shrink(_) | Page(_) => self.values(seed, None).0,
            Join(n) | Dictionary(n) => {
                let trace = Trace::default();
                let log = trace.clone();
                let landed = Arc::new(AtomicUsize::new(0));
                let count = landed.clone();
                let mut inputs: Vec<_> = (0..n as u32).map(|i| Bytes(span(i))).collect();
                if matches!(self, Dictionary(_)) {
                    inputs[0] = Required(Cell::new([Bytes(span(0))], move |_| {
                        log.lock().unwrap().made_at.push(count.load(Relaxed));
                        ready(1)
                    }));
                }
                let mut run = Run::new(Plan::batch(1, Cell::new(inputs, |_| ready(1))), trace);
                run.drain();
                run.landed = landed;
                for column in self.order(seed) {
                    run.arrive(column);
                    assert!(run.turn(0)); // landing
                    if run.turn(1) { run.trace.lock().unwrap().wakes += 1; }
                    run.drain();
                }
                run.log()
            }
            Overlap(when) => events::overlap(when, seed),
            Failure(_) | Retry(_) | Last(_) | Close(_) | Abandon | Leave(_) | Pressure => self.events(seed),
            Divide(_) => unimplemented!("pending {self:?}"),
        }
    }
}

#[test]
fn cumulative() {
    let count = std::env::var("SCENARIO_CASES").map(|s| s.parse().unwrap()).unwrap_or(128);
    for seed in 0..count {
        for t in Trial::catalogue(seed) {
            if matches!(t, Collision | Repeat(_) | Shrink(_) | Page(_) | Join(_) | Overlap(_) | Failure(_) | Retry(_) | Last(_) | Close(_) | Abandon | Leave(_) | Pressure) {
                let log = t.present(seed);
                assert_eq!(t.check(seed, &log), Ok(()), "{t:?} seed={seed} {log:?}");
            }
        }
    }
}
