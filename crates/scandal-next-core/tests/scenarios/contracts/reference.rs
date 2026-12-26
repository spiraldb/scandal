//! Stepped supplies all execution. This device adds finite admission, ordered
//! stop, and link samples. A turn woken by a landing must actually make progress.
use super::*;
use host::Config;
use scandal_next_core::seam::{Device, Value, step::Stepped, serial::Held};
use std::collections::VecDeque;
use std::sync::Barrier;
use Plant::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Plant {
    Clean, LostWake, WrongKey, DoubleClose, Leak, FatalAdvice, IgnoreAsker, StaleDeletes,
    LostHandle, LateError, EarlyJoin, PrivatePage, PrivateCell, Identity, Idle, Debt, Premature, FalseMade, Missing, Stale, Meet, Pause,
}

impl Script {
    // Only the bank needs the first asker of a read. No slot execution here.
    pub(super) fn observe(&self, region: &Region, ask: &Ask<Test>) {
        if !matches!(self.trial, Retry(_) | Big | Pressure) { return; }
        let mut log = self.trace.lock().unwrap();
        match ask {
            Ask::Enter(scope) => {
                let l = scope.layout();
                for i in 0..l.len() as u32 {
                    log.sources.insert((l.at(), i), l.get(i).unwrap().spans.iter().map(|s| s.source).collect());
                }
            }
            Ask::Slots(list) => for &(at, i, _) in list {
                for s in log.sources[&(at, i)].clone() {
                    let row = log.askers.entry(s).or_insert(region.rows.start);
                    if self.fault != IgnoreAsker { *row = (*row).min(region.rows.start); }
                }
            },
            Ask::Close(..) if region.rows.start == log.head => log.head = region.rows.end,
            _ => {}
        }
    }
}

// The timeout test holds this gate until the watchdog returns.
pub(super) static PAUSE: Mutex<()> = Mutex::new(());
pub(super) type Reference = Mutex<State>;
pub(super) struct State {
    meet: Option<Arc<Barrier>>,
    scan: Stepped<Test, Script, fn() -> u64>,
    config: Config, trace: Trace, fault: Plant,
    pending: Vec<Read>, out: VecDeque<Result<Batch<Test>, Fault<Test>>>,
    flights: usize, charged: usize, wakes: usize, landed: bool, stopped: bool,
    bytes: u64, ns: u64,
}

impl Core for Reference {
    type Worker = (usize, usize);
    fn worker(id: usize) -> Self::Worker { (id, 0) }
    fn start(script: Script, config: Config) -> Self {
        let meet = (script.fault == Meet).then(|| Arc::new(Barrier::new(config.workers + 1)));
        Mutex::new(State { meet, trace: script.trace.clone(), fault: script.fault, scan: Stepped::start(script, || 0), config,
            pending: vec![], out: VecDeque::new(), flights: 0, charged: 0, wakes: 0,
            landed: false, stopped: false, bytes: 0, ns: 0 })
    }

    fn turn(&self, worker: &mut Self::Worker, device: &mut impl Device) -> bool {
        // Projection issues in round one. Its first landing must overlap every second turn.
        if worker.0 == 1 && worker.1 == 0 && self.lock().unwrap().fault == Pause {
            drop(PAUSE.lock().unwrap());
        }
        worker.1 += 1;
        if worker.1 == 2 {
            let meet = self.lock().unwrap().meet.clone();
            if let Some(barrier) = meet { barrier.wait(); }
        }
        self.lock().unwrap().turn(worker.0, device)
    }
    fn land(&self, read: Read, bytes: Result<Arc<[u8]>, u32>, elapsed: u64) {
        let mut s = self.lock().unwrap();
        if let Some(barrier) = s.meet.clone() {
            drop(s);
            barrier.wait();
            s = self.lock().unwrap();
            s.meet = None;
        }
        s.land(read, bytes, elapsed);
    }
    fn next(&self) -> Option<Result<Batch<Test>, Fault<Test>>> { self.lock().unwrap().out.pop_front() }
    fn done(&self) -> bool {
        let s = self.lock().unwrap();
        s.out.is_empty() && if s.stopped { s.fault != Idle } else { s.scan.done() }
    }
    fn released(&self) -> bool {
        let s = self.lock().unwrap();
        s.scan.held() == Held::default() && s.pending.is_empty() && s.memory() == 0
    }
    fn memory(&self) -> usize { self.lock().unwrap().memory() }
    fn grant(&self, bytes: usize) { self.lock().unwrap().config.memory = bytes; }
    fn wakes(&self) -> usize { self.lock().unwrap().wakes }
    fn prices(&self, _: u64) -> (u64, u64) {
        let s = self.lock().unwrap();
        let (delay, rate) = s.config.link;
        (delay * rate, if s.bytes >= 2 << 20 || s.ns >= 1_000_000 {
            s.bytes * 1_000_000_000 / s.ns
        } else { rate * 1_000_000 })
    }
}

impl State {
    fn turn(&mut self, worker: usize, device: &mut impl Device) -> bool {
        assert!(worker < self.config.workers);
        if self.stopped { return false; }
        let did = match self.scan.turn(&mut self.pending) {
            Ok(did) => did,
            Err(e) if e.rule == "Wait with nothing unmade" => {
                self.stopped = true;
                if self.fault != Idle { self.out.push_back(Err(Fault::Stuck(e.rows, e.rule))); }
                return false;
            }
            Err(e) => panic!("{e:?}"),
        };
        if std::mem::take(&mut self.landed) && did && self.fault != LostWake { self.wakes += 1; }
        while let Some(batch) = self.scan.next() {
            if self.stopped { continue; }
            // Stepped queues individual region results. The ordered scan ends at its first error.
            if batch.is_err() { self.stopped = true; }
            if self.fault == Premature && batch.is_err() { self.out.push_front(batch); }
            else { self.out.push_back(batch); }
            if self.config.limit == Some(1) && self.fault != LateError { self.stopped = true; break; }
        }
        let mut send = vec![];
        let log = self.trace.lock().unwrap();
        for read in std::mem::take(&mut self.pending) {
            let source = read.span.source;
            if self.scan.name(source).is_none() { continue; }
            let size = read.span.len() as usize;
            let debt = self.fault != Debt && log.askers.get(&source) == Some(&log.head);
            if self.flights == self.config.flights || self.memory() + size > self.config.memory && !debt {
                self.pending.push(read);
            } else {
                self.charged += size;
                self.flights += 1;
                send.push(read);
            }
        }
        drop(log);
        if !send.is_empty() { device.submit(send, &|s| self.scan.name(s)); }
        if self.scan.done() { assert_eq!(self.scan.held(), Held::default()); }
        did
    }

    fn land(&mut self, read: Read, bytes: Result<Arc<[u8]>, u32>, elapsed: u64) {
        if self.fault == DoubleClose && self.scan.name(read.span.source).is_none() {
            self.out.push_back(Ok(Batch { rows: Rows::all(0..1), value: Value::new(0) }));
        }
        if self.fault != Leak || bytes.is_ok() { self.charged -= read.span.len() as usize; }
        self.flights -= 1;
        self.bytes += read.span.len();
        self.ns += elapsed;
        self.landed = true;
        self.scan.land(read, bytes);
    }
    fn memory(&self) -> usize {
        let h = self.scan.held();
        self.charged + h.values + h.bytes as usize + self.out.iter().filter_map(|b|
            b.as_ref().ok()?.value.downcast_ref::<Weight>().map(|w| w.0)).sum::<usize>()
    }
}

pub(super) struct Weight(pub usize);

// Exercise each defect on its own trial. Unrelated failures cannot count as witnesses.
#[test]
fn wrong_cores() {
    for (fault, t) in [
        (LostWake, Join(105)), (WrongKey, Collision), (DoubleClose, Close(true)), (Leak, FailedCharge),
        (FatalAdvice, Failure(ErrorAt::Optional)), (IgnoreAsker, Retry(RetryOn::NewAsker)),
        (StaleDeletes, Shrink(Cause::Deletes)), (LostHandle, Page(When::After)),
        (LateError, Failure(ErrorAt::BeyondLimit)), (EarlyJoin, JoinTiming(105)),
        (PrivatePage, Twice), (PrivateCell, Unaided), (Identity, Equal), (Idle, Stuck), (Debt, Big),
        (Premature, Fail), (FalseMade, Observe), (Missing, Observe),
    ] {
        for seed in [0, 1, 47] {
            let log = t.run::<Reference>(seed, t.workers(seed), fault, None);
            assert!(t.check(seed, &log).is_err(), "{fault:?} survived {t:?} seed={seed}");
        }
    }
    assert_eq!(Observe.check(0, &Observe.run::<Reference>(0, 1, Stale, None)), Ok(()));
}
