use std::ops::Range;
use std::sync::atomic::Ordering::{Relaxed, Release};

use scandal_next_core::seam::{Batch, Failure, Frontier, Kinds};

use super::{Closed, Job, Read, Scan, State, lock};
use super::region::Shared;

pub(super) struct Lease<'a, K: Kinds, F: Frontier<K>> {
    pub scan: &'a Scan<K, F>,
    pub job: Option<Box<Job<K, F::Facts>>>,
    pub reads: Vec<Read<K>>,
    pub calls: u64,
    worker: Option<usize>,
    rows: Range<u64>,
    start: u64,
    active: bool,
    packet: usize,
    rest: Vec<Job<K, F::Facts>>,
    finished: Vec<(u64, Closed<K>)>,
}

impl<K: Kinds, F: Frontier<K>> Drop for Lease<'_, K, F> {
    fn drop(&mut self) {
        if self.active { self.scan.cancel(Failure::Lost(self.rows.clone())); }
    }
}

impl<'a, K: Kinds, F: Frontier<K>> Lease<'a, K, F> {
    pub fn new(scan: &'a Scan<K, F>, job: Box<Job<K, F::Facts>>, start: u64, packet: usize) -> Self {
        Self { scan, worker: job.last, rows: job.region.rows.clone(), job: Some(job), reads: vec![], calls: 0, start, active: true, packet, rest: vec![], finished: vec![] }
    }

    pub fn charge(&self, n: usize, cell: Option<&Shared<K>>) {
        let gate = &self.scan.gate;
        if let State::Live(live) = &mut *gate.enter() {
            lock(&gate.bank).draw(n, true);
            live.held += n;
            if let Some(c) = cell { live.shared.get_mut(&c.key).unwrap().weight += n; }
        }
    }

    pub fn park(&mut self, job: Box<Job<K, F::Facts>>, now: u64) {
        let gate = &self.scan.gate;
        let mut state = gate.enter();
        if let State::Live(live) = &mut *state { self.park_in(live, job, now); }
    }

    pub fn park_in(&mut self, live: &mut super::Live<K, F::Facts>, mut job: Box<Job<K, F::Facts>>, now: u64) {
        job.last = self.worker;
        live.rates.sample(self.start, now, false);
        if job.enabled() { live.ready.push(job); }
        else { live.parked.push(job); }
        self.scan.gate.transfers.fetch_add(1, Relaxed);
        self.active = false;
        self.scan.gate.signal();
    }

    // An ordered, wholly resident packet holds one contiguous interval
    // in Live until publication. Its right branches are still unopened.
    // A shared declaration forces that interval to become visible before
    // any shared operation, even if this is the first visit to its node.
    pub fn expose(&mut self) {
        if self.rest.is_empty() && self.finished.is_empty() { return; }
        let gate = &self.scan.gate;
        if let State::Live(live) = &mut *gate.enter() {
            for job in self.rest.drain(..) { live.insert(job); }
            for (start, c) in self.finished.drain(..) {
                live.open.remove(&start);
                live.output(start, c, true);
            }
            live.open.insert(self.rows.start, self.rows.end);
            if !live.output.is_empty() { gate.deliverable.store(true, Release); }
            gate.signal();
        }
    }

    // The first child takes this very claim. Only the remainder needs
    // publishing. Ranked scans re-elect the best position at the gate.
    pub fn cut(&mut self, children: [Job<K, F::Facts>; 2], plain: bool) -> Option<Job<K, F::Facts>> {
        let [left, right] = children;
        if plain && self.packet > 1 &&
            self.rows.end-self.rows.start <= self.scan.grain.saturating_mul(self.packet as u64) {
            self.rest.push(right);
            self.rows = left.region.rows.clone();
            return Some(left);
        }
        let gate = &self.scan.gate;
        let mut state = gate.enter();
        let State::Live(live) = &mut *state else { return None };
        live.io.retire(self.rows.start, Some(right.region.rows.start));
        live.insert(right);
        gate.signal();
        let next = if gate.config.ordered {
            *live.open.get_mut(&self.rows.start).unwrap() = left.region.rows.end;
            left
        } else {
            live.insert(left);
            *live.fresh.pop_first().unwrap().1
        };
        self.rows = next.region.rows.clone();
        Some(next)
    }

    pub fn close(&mut self, mut job: Box<Job<K, F::Facts>>,
                 batch: Result<Option<Batch<K>>, Failure<K>>, now: u64) -> Option<Job<K, F::Facts>> {
        if let Ok(Some(b)) = &batch && !self.rest.is_empty() && job.weight == 0 {
            let item = Batch { rows: b.rows.clone(), value: b.value.clone() };
            self.finished.push((self.rows.start, Closed { end: self.rows.end, batch: Some(item), weight: 0 }));
            let next = self.rest.pop().unwrap();
            self.rows = next.region.rows.clone();
            return Some(next);
        }
        let gate = &self.scan.gate;
        let mut state = gate.enter();
        let State::Live(live) = &mut *state else { return None };
        let batch = match batch {
            Ok(b) => b,
            Err(e) => { gate.end(state, Some(e)); return None; }
        };
        let first = self.rows.start;
        for job in self.rest.drain(..) { live.insert(job); }
        for (start, c) in self.finished.drain(..) {
            live.open.remove(&start);
            live.output(start, c, true);
        }
        live.open.remove(&first);
        live.io.retire(first, None);
        live.rates.sample(self.start, now, true);
        let mut refund = live.io.release(std::mem::take(&mut job.pins));
        let mut retired = Vec::new();
        if !live.shared.is_empty() {
            for (_, entry) in live.shared.extract_if(|_, e| {
                live.open.range(..e.cover.end).next_back().is_none_or(|(_, end)| *end <= e.cover.start)
            }) {
                refund += live.io.release(entry.pins) + entry.weight;
                live.held -= entry.weight;
                retired.push(entry.cell);
            }
        }
        if batch.is_none() { refund += job.weight; live.held -= job.weight; }
        if refund > 0 { lock(&gate.bank).drawn -= refund; }
        let closed = Closed { end: self.rows.end, batch, weight: job.weight };
        live.output(first, closed, gate.config.ordered);
        if !live.output.is_empty() { gate.deliverable.store(true, Release); }
        self.active = false;
        if live.open.is_empty() && live.output.is_empty() {
            gate.end(state, None);
        } else {
            gate.signal();
            drop(state);
        }
        drop(retired);
        None
    }
}
