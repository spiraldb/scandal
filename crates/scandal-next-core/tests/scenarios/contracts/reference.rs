//! Stepped supplies all execution. This device adds finite admission, ordered
//! stop, and link samples. A turn woken by a landing must actually make progress.
use super::*;
use host::Config;
use scandal_next_core::seam::{Device, Value, step::Stepped, serial::Held};
use std::collections::VecDeque;
use Plant::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Plant {
    Clean, LostWake, WrongKey, DoubleClose, Leak, FatalAdvice, IgnoreAsker, StaleDeletes,
    LostHandle, LateError, EarlyJoin, PrivatePage, PrivateCell, Identity, Idle, Debt,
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

pub(super) struct Reference {
    scan: Stepped<Test, Script, fn() -> u64>,
    config: Config, trace: Trace, fault: Plant,
    pending: Vec<Read>, out: VecDeque<Result<Batch<Test>, Fault<Test>>>,
    flights: usize, charged: usize, wakes: usize, landed: bool, stopped: bool,
    bytes: u64, ns: u64,
}

impl Core for Reference {
    fn start(script: Script, config: Config) -> Self {
        Self { trace: script.trace.clone(), fault: script.fault, scan: Stepped::start(script, || 0), config,
            pending: vec![], out: VecDeque::new(), flights: 0, charged: 0, wakes: 0,
            landed: false, stopped: false, bytes: 0, ns: 0 }
    }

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
            self.out.push_back(batch);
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
    fn next(&mut self) -> Option<Result<Batch<Test>, Fault<Test>>> { self.out.pop_front() }
    fn done(&self) -> bool { self.out.is_empty() && if self.stopped { self.fault != Idle } else { self.scan.done() } }
    fn grant(&mut self, bytes: usize) { self.config.memory = bytes; }
    fn wakes(&self) -> usize { self.wakes }
    fn prices(&self, _: u64) -> (u64, u64) {
        let (delay, rate) = self.config.link;
        (delay * rate, if self.bytes >= 2 << 20 || self.ns >= 1_000_000 {
            self.bytes * 1_000_000_000 / self.ns
        } else { rate * 1_000_000 })
    }
}

pub(super) struct Weight(pub usize);
