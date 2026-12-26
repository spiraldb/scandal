//! Only the host sees the device, deliveries, credit and notifications.
use super::*;
use std::sync::mpsc::{self, Sender};
use std::thread;
use std::time::Duration;
use scandal_next_core::seam::Device;

pub(super) type Trace = Arc<Mutex<Log>>;
#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub(super) struct Test;
impl Kinds for Test {
    type Selection = Rows;
    type Error = u32;
    type Bytes = Arc<[u8]>;
}

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub(super) struct Rows(pub Vec<Range<u64>>);

impl Rows {
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ { self.0.iter().cloned().flatten() }
    pub fn mask(&self) -> u64 { self.iter().fold(0, |m, i| m | 1 << i) }
    pub fn bits(bits: u64) -> Self { Self::from_rows((0..64).filter(|i| bits & (1 << i) != 0)) }
    pub fn from_rows(rows: impl Iterator<Item = u64>) -> Self {
        let mut runs: Vec<Range<u64>> = vec![];
        for row in rows {
            if let Some(last) = runs.last_mut().filter(|r| r.end == row) { last.end += 1; }
            else { runs.push(row..row+1); }
        }
        Self(runs)
    }
}

impl Selection for Rows {
    fn all(rows: Range<u64>) -> Self { Self(if rows.is_empty() { vec![] } else { vec![rows] }) }
    fn count(&self) -> u64 { self.0.iter().map(|r| r.end - r.start).sum() }
    fn first(&self, n: u64) -> Self { Self::from_rows(self.iter().take(n as usize)) }
    fn clip(&self, rows: &Range<u64>) -> Self {
        Self(self.0.iter().map(|r| r.start.max(rows.start)..r.end.min(rows.end)).filter(|r| !r.is_empty()).collect())
    }
    fn meets(&self, rows: &Range<u64>) -> bool { !self.clip(rows).0.is_empty() }
    fn and(&self, other: &Self) -> Self { Self(other.0.iter().flat_map(|r| self.clip(r).0).collect()) }
}

pub(super) struct Config {
    pub workers: usize, pub memory: usize, pub flights: usize,
    pub limit: Option<u64>, pub link: (u64, u64),
}

pub(super) trait Core: Sync {
    type Worker;
    fn worker(id: usize) -> Self::Worker;
    fn start(frontier: Script, config: Config) -> Self;
    /// One turn of this worker. Return false if idle. Submit with names still borrowed.
    fn turn(&self, worker: &mut Self::Worker, device: &mut impl Device) -> bool;
    fn land(&self, read: Read, bytes: Result<Arc<[u8]>, u32>, elapsed_ns: u64);
    fn next(&self) -> Option<Result<Batch<Test>, Fault<Test>>>;
    fn done(&self) -> bool;
    fn released(&self) -> bool;
    fn memory(&self) -> usize;
    fn grant(&self, bytes: usize);
    fn wakes(&self) -> usize;
    fn prices(&self, drain: u64) -> (u64, u64);
}

struct Disk<'a>(&'a mut Vec<(Read, u32)>, &'a Trace, Trial);
impl Device for Disk<'_> {
    fn submit<'n>(&mut self, reads: Vec<Read>, name: &'n dyn Fn(Source) -> Option<Name<'n>>) {
        let mut log = self.1.lock().unwrap();
        for read in reads {
            let source = name(read.span.source).expect("unbound source");
            assert_eq!((source.source(), source.object), (read.span.source, &b"file"[..]));
            let v = u32::from_le_bytes(source.revision.try_into().unwrap());
            if self.2 == Projection && v == 1 {
                log.projection.extend(read.span.bytes.clone().map(selection::Event::Issue));
            }
            log.reads.push((v, read.span.bytes.clone()));
            self.0.push((read, v));
        }
    }
}

impl Trial {
    pub(super) fn run<C: Core>(self, seed: u64, workers: usize, fault: Plant, progress: Option<&Sender<String>>) -> Log {
        let first = self.scan::<C>(seed, workers, fault, progress);
        if self != Twice { return first; }
        let second = self.scan::<C>(seed, workers, fault, progress);
        assert_eq!(first.declarations, second.declarations, "reopening changed declaration identity");
        if self.check(seed, &first).is_err() { first } else { second }
    }

    fn scan<C: Core>(self, seed: u64, workers: usize, fault: Plant, progress: Option<&Sender<String>>) -> Log {
        let trace = Trace::default();
        let link = link(seed);
        let core = C::start(Script { fault, trial: self, seed, trace: trace.clone() }, Config {
            memory: match self { Big | Retry(_) => 1, Pressure => 12, _ => usize::MAX },
            flights: if matches!(self, Close(false)) { 1 } else { 128 },
            limit: matches!(self, Failure(ErrorAt::BeyondLimit)).then_some(1),
            link, workers,
        });
        thread::scope(|scope| {
            let mut lanes = vec![];
            let mut handles = vec![];
            for id in 0..workers {
                if progress.is_none() {
                    handles.push(C::worker(id));
                    continue;
                }
                let (go, begin) = mpsc::channel();
                let (finish, result) = mpsc::channel();
                let (core, trace) = (&core, &trace);
                scope.spawn(move || {
                    let mut worker = C::worker(id);
                    while begin.recv().is_ok() {
                        let mut issued = vec![];
                        let did = core.turn(&mut worker, &mut Disk(&mut issued, trace, self));
                        if finish.send((did, issued)).is_err() { break; }
                    }
                });
                lanes.push((go, result));
            }
            let mut turns: Vec<_> = (0..workers).collect();
            let mut idle = 0;
            let report = |round, stage: &str| {
                if let Some(tx) = progress {
                    let _ = tx.send(format!("{self:?} seed={seed} workers={workers} round={round} {stage}"));
                }
            };
            self.drive(&core, &trace, seed, &report, |round, air, race| {
                let limit = if progress.is_some() { 2048 } else { 2048 * workers as u64 };
                assert!(round < limit, "{self:?} seed={seed} workers={workers} no end in {limit} rounds, flights={air:?}");
                if idle == 0 { shuffle(&mut turns, seed.wrapping_add(round)); }
                if progress.is_none() {
                    let did = core.turn(&mut handles[turns[idle]], &mut Disk(air, &trace, self));
                    if let Some(i) = race {
                        self.land(&core, &trace, air.remove(i), 0);
                        idle = 0;
                        return true;
                    }
                    idle = if did { 0 } else { (idle + 1) % workers };
                    return did || idle != 0;
                }
                for &id in &turns { lanes[id].0.send(()).unwrap(); }
                let mut busy = false;
                if let Some(i) = race {
                    report(round, "land");
                    self.land(&core, &trace, air.remove(i), 0);
                    busy = true;
                }
                for &id in &turns {
                    report(round, &format!("turn {id}"));
                    let (did, issued) = lanes[id].1.recv().unwrap();
                    air.extend(issued);
                    busy |= did;
                }
                report(round, "drain");
                busy
            })
        })
    }

    fn drive(self, core: &impl Core, trace: &Trace, seed: u64, report: impl Fn(u64, &str),
        mut turn: impl FnMut(u64, &mut Vec<(Read, u32)>, Option<usize>) -> bool) -> Log {
        let mut air = vec![];
        let mut rng = Rng(seed);
        let mut order = self.order(seed).into_iter();
        let mut step = 0;
        let free = matches!(self, Positions | Projection | Page(When::Before) | Overlap(When::Before));
        for round in 0.. {
            let race = (free && !air.is_empty()).then(|| rng.pick(air.len()));
            let busy = turn(round, &mut air, race);
            let mut log = trace.lock().unwrap();
            let held = core.memory().checked_sub(air.iter().map(|(r, _)| r.span.len() as usize).sum::<usize>())
                .expect("outstanding device reads must stay charged");
            if log.memory.is_empty() && matches!((self, held), (Pressure, 12) | (Leave(_), 8)) { log.memory.push(held); }
            while let Some(item) = core.next() {
                if matches!(self, Big) { log.memory.push(held); }
                match item {
                    Ok(batch) => match self {
                        Shrink(_) => {
                            log.selected = Some(batch.rows.mask());
                            log.rows.push((0, batch.rows.count()));
                        }
                        Last(empty) => {
                            assert_eq!(batch.rows, Rows::all(0..u64::from(!empty)));
                            assert_eq!(batch.value.downcast_ref::<u64>(), Some(&1));
                            if !empty { log.rows.push((0, 1)); }
                            log.given.push(1);
                        }
                        Positions => log.batches.push((batch.rows.iter().collect(), batch.value.downcast_ref::<Vec<u64>>().unwrap().clone())),
                        Projection => log.rows.extend(batch.rows.iter().map(|r| (r, 1))),
                        Expression(_) => {
                            let &(i, value) = batch.value.downcast_ref::<(u64,u64)>().unwrap();
                            log.rows.push((i, batch.rows.count()));
                            log.given.push(value);
                        }
                        _ => log.rows.extend(batch.rows.0.iter().map(|r| (r.start, r.end - r.start))),
                    },
                    Err(Fault::Format(e)) => {
                        let before = log.rows.len();
                        log.errors.push(before);
                        log.end = Some(Err(e));
                    }
                    Err(Fault::Stuck(rows, _)) => { log.stuck = rows == (0..1); log.end = Some(Err(99)); }
                    Err(_) => log.end = Some(Err(99)),
                }
            }
            if busy { continue; }
            if matches!(self, Leave(_) | Pressure) && step == 0 { log.memory.push(held); }
            if matches!(self, Remake(_)) && air.len() == 1 && air[0].1 >= 8 { log.memory.push(held); }
            if core.done() { log.end.get_or_insert(Ok(())); }
            if step == 0 {
                log.issued_before_close = log.reads.len();
                log.ended_before_landing = core.done();
                log.refused = air.len() == 1 && air[0].1 == if matches!(self, Big) { 1 } else { 9 };
                if matches!(self, Retry(RetryOn::Memory)) { core.grant(9); step += 1; continue; }
            }
            if self == Retry(RetryOn::Memory) && step == 1 { log.refused &= air.iter().any(|r| r.1 == 1); }
            if matches!(self, Unaided) && step < 2 { log.memory.push(held); }
            if matches!(self, FailedCharge) { log.memory.push(core.memory()); }
            if matches!(self, Rate(_)) && step > 0 { log.prices.push(core.prices(0).1); }
            if air.is_empty() || matches!(self, Last(_) | Failure(ErrorAt::Required)) && step > 0 { break; }
            let target = match self {
                Fail => Some(3 - step),
                Failure(_) | Page(When::During) | Observe if step == 0 => Some(2),
                Overlap(When::During) if step == 0 => Some(9),
                Unaided | Overlap(When::After) if step == 0 => Some(1),
                Remake(_) => air.iter().map(|r| r.1).min(),
                Close(_) | Abandon | Last(_) => Some(step + 1),
                Retry(RetryOn::Memory) if step == 1 => Some(1),
                _ => order.next(),
            };
            let i = target.and_then(|v| air.iter().position(|r| r.1 == v)).unwrap_or_else(|| rng.pick(air.len()));
            drop(log);
            report(round, "land");
            self.land(core, trace, air.remove(i), step);
            step += 1;
        }
        let mut log = std::mem::take(&mut *trace.lock().unwrap());
        if matches!(self, Last(_)) { assert_eq!(log.given, [1], "seed={seed} lost closed batch"); }
        if self == Fail { log.released = core.done() && air.is_empty() && core.released(); }
        log.parts.sort_unstable();
        log.wakes = core.wakes();
        if matches!(self, RoundTrip) { log.prices = [link(seed).1 / 4, link(seed).1 * 4].map(|d| core.prices(d).0).to_vec(); }
        if matches!(self, Leave(_) | Pressure) { log.memory.push(core.memory()); }
        if matches!(self, Close(_)) { log.closed.extend(log.rows.iter().map(|r| r.0)); }
        log
    }

    fn land(self, core: &impl Core, trace: &Trace, (read, v): (Read, u32), step: u32) {
        let s = &read.span;
        let bytes = match self {
            Failure(_) | FailedCharge if v == 2 => Err(42),
            Rate(_) => Ok(vec![0; s.len() as usize].into()),
            _ => Ok(s.bytes.clone().map(|i| byte(v % 3, i)).collect()),
        };
        let elapsed = if let Rate(b) = self { samples(b)[step as usize].1 * 1000 } else { 1 };
        trace.lock().unwrap().landed += 1;
        core.land(read, bytes, elapsed);
    }
}

// Joining a stalled scope would also strand its watchdog. Only join after disconnect.
fn watch(timeout: Duration, run: impl FnOnce(Sender<String>) + Send + 'static) -> Result<(), String> {
    let (tx, rx) = mpsc::channel();
    let job = thread::spawn(move || run(tx.clone()));
    let mut last = String::from("startup");
    loop {
        match rx.recv_timeout(timeout) {
            Ok(stage) => last = stage,
            Err(mpsc::RecvTimeoutError::Timeout) => return Err(last),
            Err(mpsc::RecvTimeoutError::Disconnected) => return job.join().map_err(|e| std::panic::resume_unwind(e)),
        }
    }
}

pub(super) fn threaded<C: Core>() {
    watch(Duration::from_secs(10), |progress| {
        let counts = env::var("SCENARIO_WORKERS").map_or_else(|_| vec![1, 2, 8, 32], |s| vec![s.parse().unwrap()]);
        let seeds = env::var("SCENARIO_SEED").map_or_else(|_| vec![0, 1, 6, 26, 47], |s| vec![s.parse().unwrap()]);
        for workers in counts {
            assert!((1..=64).contains(&workers));
            for &seed in &seeds {
                for t in Trial::all(seed) {
                    let t = match t {
                        Divide(1) => Divide(workers),
                        Divide(_) => continue,
                        Pressure | Leave(_) if workers > 1 => continue,
                        t => t,
                    };
                    progress.send(format!("{t:?} seed={seed} workers={workers} start")).unwrap();
                    let log = t.run::<C>(seed, workers, Plant::Clean, Some(&progress));
                    assert_eq!(t.check(seed, &log), Ok(()), "{t:?} seed={seed} workers={workers} {log:?}");
                }
            }
        }
    }).unwrap_or_else(|stage| panic!("stuck at {stage}"));
}

#[test]
fn turns_overlap_a_landing() {
    watch(Duration::from_secs(5), |progress| {
        let log = Projection.run::<Reference>(0, 2, Plant::Meet, Some(&progress));
        assert_eq!(Projection.check(0, &log), Ok(()));
    }).unwrap();
}

#[test]
fn watchdog_names_the_stalled_turn() {
    let gate = reference::PAUSE.lock().unwrap();
    let stuck = watch(Duration::from_millis(500), |progress| {
        Observe.run::<Reference>(7, 2, Plant::Pause, Some(&progress));
    });
    drop(gate);
    assert_eq!(stuck.unwrap_err(), "Observe seed=7 workers=2 round=0 turn 1");
}
