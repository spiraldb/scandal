//! The shell of the measurement: one mutex around the owner, one around the bank, workers that
//! report and step in one section, and for reads that are not resident one thread that lands them.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, Thread};
use std::time::Instant;

use scandal_next_core::{Bank, Caller, Effects, Issue, Lack, Next, Owner, ScanId, Teller, Who};

use crate::shape::{Charge, Fail, Item, Shape, TILL, Val};

/// Whether bytes are resident, so that the caller that issues a read lands it in the same section,
/// or come from a device thread that lands up to sixteen in a section of its own.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    Local,
    Io,
    /// Like `Io`, but the device lands one read every 300 µs, so that all workers sleep between two.
    Herd,
}

pub struct Shared {
    pub owner: Mutex<Owner<Item, Val, Fail>>,
    pub bank: Mutex<Bank>,
    pub scan: ScanId,
    /// Reads on their way to the device thread.
    pub reads: Mutex<Vec<Issue>>,
    pub done: AtomicBool,
    /// The workers by number, then the device thread.
    pub threads: OnceLock<Vec<Thread>>,
}

/// The bank behind its own lock, taken for one call at a time inside the owner's.
struct Counter<'a> {
    bank: &'a Mutex<Bank>,
    scan: ScanId,
}

impl Teller for Counter<'_> {
    fn draw(&mut self, bytes: usize, debt: bool, or_wait: Who) -> bool {
        self.bank.lock().unwrap().account(self.scan).draw(bytes, debt, or_wait)
    }

    fn fly(&mut self, bytes: usize, more: usize, debt: bool, or_wait: Who) -> Result<usize, Lack> {
        self.bank.lock().unwrap().account(self.scan).fly(bytes, more, debt, or_wait)
    }

    fn landed(&mut self, wake: &mut Vec<Who>) {
        self.bank.lock().unwrap().account(self.scan).landed(wake);
    }

    fn deliver(&mut self, part: u32, or_wait: Who) -> Option<u64> {
        self.bank.lock().unwrap().account(self.scan).deliver(part, or_wait)
    }

    fn end(&mut self, wake: &mut Vec<Who>) -> bool {
        self.bank.lock().unwrap().account(self.scan).end(wake)
    }
}

#[derive(Default)]
pub struct Stats {
    /// Nanoseconds each section was held, when traced.
    pub held: Vec<u64>,
    /// Nanoseconds spent getting the lock, and parked.
    pub wait: Vec<u64>,
    pub idle: u64,
    pub sections: u64,
    pub packets: u64,
    pub tasks: u64,
    pub reports: u64,
    pub reads: u64,
    pub bytes: u64,
    pub outputs: u64,
    pub rows: u64,
    pub wakes: u64,
    pub parks: u64,
    pub device: bool,
    /// Nanoseconds inside each transition, when traced.
    pub in_report: u64,
    pub in_step: u64,
    pub in_arrive: u64,
    pub in_arrive_step: u64,
    pub in_output: u64,
}

impl Shared {
    fn wake(&self, who: &mut Vec<Who>, stats: &mut Stats) {
        let threads = self.threads.get().expect("threads are set before the gate opens");
        for Who(index) in who.drain(..) {
            stats.wakes += 1;
            threads[index as usize].unpark();
        }
    }

    /// What a thread does after it has unlocked: wake, drop, and give back what the drops freed.
    fn after(&self, fx: &mut Effects<Item, Val, Fail>, stats: &mut Stats) {
        self.wake(&mut fx.wake, stats);
        fx.jobs.clear();
        fx.values.clear();
        fx.errors.clear();
        let back = TILL.with(|till| till.take());
        if back > 0 {
            let mut wake = Vec::new();
            self.bank.lock().unwrap().give(back, &mut wake);
            self.wake(&mut wake, stats);
        }
    }

    pub fn worker(&self, index: u64, shape: Shape, mode: Mode, trace: bool) -> Stats {
        let caller = Caller { who: Who(index), reads: 16, advice: 0, debt: false };
        let mut stats = Stats::default();
        let (mut reports, mut fx, mut outputs, mut hand) = (Vec::new(), Effects::new(), Vec::new(), Vec::new());
        loop {
            let before = trace.then(Instant::now);
            let mut owner = self.owner.lock().unwrap();
            let start = trace.then(Instant::now);
            let mut teller = Counter { bank: &self.bank, scan: self.scan };
            if !reports.is_empty() {
                stats.reports += reports.len() as u64;
                owner.report(&mut teller, 0, &mut reports, &mut fx);
            }
            let mut clock = start;
            let mut lap = |into: &mut u64| {
                if let Some(since) = clock.replace(Instant::now()) {
                    *into += since.elapsed().as_nanos() as u64;
                }
            };
            lap(&mut stats.in_report);
            let next = loop {
                let next = owner.step(&mut teller, caller, &mut fx);
                lap(match &next {
                    Next::Reads(_) => &mut stats.in_arrive_step,
                    Next::Output(_) => &mut stats.in_output,
                    _ => &mut stats.in_step,
                });
                match next {
                    Next::Reads(issues) => {
                        stats.reads += issues.len() as u64;
                        stats.bytes += issues.iter().map(|issue| issue.drawn as u64).sum::<u64>();
                        if mode != Mode::Local {
                            hand.extend(issues);
                            continue;
                        }
                        for issue in issues {
                            owner.arrive(&mut teller, issue.flight, Ok(value(&issue)), &mut fx);
                        }
                        lap(&mut stats.in_arrive);
                    }
                    Next::Output(output) => {
                        assert_eq!(output.at, output.sequence, "rows came out of order");
                        stats.outputs += 1;
                        stats.rows += output.rows;
                        outputs.push(output.value);
                    }
                    other => break other,
                }
            };
            let stop = trace.then(Instant::now);
            drop(owner);
            stats.sections += 1;
            if let (Some(before), Some(start), Some(stop)) = (before, start, stop) {
                stats.wait.push((start - before).as_nanos() as u64);
                stats.held.push((stop - start).as_nanos() as u64);
            }
            if !hand.is_empty() {
                self.reads.lock().unwrap().append(&mut hand);
                self.threads.get().and_then(|threads| threads.last()).expect("a device thread").unpark();
            }
            outputs.clear();
            self.after(&mut fx, &mut stats);
            match next {
                Next::Packet(tasks) => {
                    stats.packets += 1;
                    stats.tasks += tasks.len() as u64;
                    reports.extend(tasks.into_iter().map(|task| (task.id, shape.run(task))));
                }
                Next::Idle | Next::NeedMemory(_) => {
                    stats.parks += 1;
                    let since = trace.then(Instant::now);
                    thread::park();
                    stats.idle += since.map_or(0, |since| since.elapsed().as_nanos() as u64);
                }
                Next::Done(end) => {
                    assert_eq!(end, Ok(()), "the scan ended badly");
                    return stats;
                }
                Next::Reads(_) | Next::Output(_) => unreachable!(),
            }
        }
    }

    /// The device: lands the reads that workers issued, up to sixteen in one section.
    pub fn device(&self, mode: Mode, trace: bool) -> Stats {
        let mut stats = Stats { device: true, ..Stats::default() };
        let mut fx = Effects::new();
        loop {
            let batch: Vec<Issue> = {
                let mut reads = self.reads.lock().unwrap();
                let most = reads.len().min(if mode == Mode::Herd { 1 } else { 16 });
                reads.drain(..most).collect()
            };
            if batch.is_empty() {
                if self.done.load(Relaxed) {
                    return stats;
                }
                thread::park();
                continue;
            }
            let values: Vec<Val> = batch.iter().map(value).collect();
            let before = trace.then(Instant::now);
            let mut owner = self.owner.lock().unwrap();
            let start = trace.then(Instant::now);
            let mut teller = Counter { bank: &self.bank, scan: self.scan };
            for (issue, value) in batch.iter().zip(values) {
                owner.arrive(&mut teller, issue.flight, Ok(value), &mut fx);
            }
            let stop = trace.then(Instant::now);
            drop(owner);
            stats.sections += 1;
            if let (Some(before), Some(start), Some(stop)) = (before, start, stop) {
                stats.wait.push((start - before).as_nanos() as u64);
                stats.held.push((stop - start).as_nanos() as u64);
            }
            self.after(&mut fx, &mut stats);
            if mode == Mode::Herd {
                thread::sleep(std::time::Duration::from_micros(300));
            }
        }
    }
}

/// The bytes of a read, with the charge that was drawn for them.
fn value(issue: &Issue) -> Val {
    Val { token: issue.span.start ^ u64::from(issue.span.object), _paid: Some(Arc::new(Charge(issue.drawn))) }
}
