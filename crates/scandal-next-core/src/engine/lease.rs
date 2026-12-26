use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use crate::seam::{Batch, Failure, Frontier, Kinds};
use super::{Charge, Closed, Job, Live, Scan, State};

pub(super) struct Lease<'a,K: Kinds,F: Frontier<K>> {
    pub scan: &'a Scan<K,F>,
    pub job: Option<Box<Job<K,F::Facts>>>,
    pub calls: u64,
    worker: usize,
    rows: Range<u64>,
    start: u64,
    active: bool,
    packet: usize,
    rest: Vec<Job<K,F::Facts>>,
    resumed: Vec<Box<Job<K,F::Facts>>>,
    parked: Vec<Box<Job<K,F::Facts>>>,
    released: Vec<crate::seam::Span>,
    finished: Vec<(u64,Closed<K>)>,
}

impl<K: Kinds,F: Frontier<K>> Drop for Lease<'_,K,F> {
    fn drop(&mut self) {
        if self.active { self.scan.cancel(Failure::Lost(self.rows.clone())); }
    }
}

impl<'a,K: Kinds,F: Frontier<K>> Lease<'a,K,F> {
    pub fn new(scan: &'a Scan<K,F>, job: Box<Job<K,F::Facts>>, start: u64, packet: usize,
               worker: usize, resumed: Vec<Box<Job<K,F::Facts>>>) -> Self {
        Self { scan, worker, rows: job.region.rows.clone(), job: Some(job), calls: 0, start,
            active: true, packet, rest: vec![], resumed, parked: vec![], released: vec![], finished: vec![] }
    }

    fn next_job(&mut self, now: u64) -> Option<Box<Job<K,F::Facts>>> {
        if now.saturating_sub(self.start) >= 1_000_000 { return None; }
        let job = self.rest.pop().map(Box::new).or_else(|| self.resumed.pop())?;
        if job.last.is_some_and(|previous| previous != self.worker) {
            self.scan.gate.migrations.fetch_add(1,Relaxed);
        }
        self.rows = job.region.rows.clone();
        Some(job)
    }

    pub fn park(&mut self, mut job: Box<Job<K,F::Facts>>, now: u64) -> Option<Box<Job<K,F::Facts>>> {
        job.last = Some(self.worker);
        self.parked.push(job);
        if let Some(next) = self.next_job(now) { return Some(next); }
        self.commit(now);
        None
    }

    // Flush a private prefix before a shared operation. Until this point
    // one interval in open covers the entire run including its right branches.
    pub fn expose(&mut self) {
        if self.rest.is_empty() && self.finished.is_empty() && self.parked.is_empty() { return; }
        let gate = &self.scan.gate;
        if let State::Live(live) = &mut *gate.enter() {
            live.open.insert(self.rows.start,self.rows.end);
            self.flush(live);
        }
    }

    pub fn offer(&mut self, children: [Job<K,F::Facts>;2], now: u64) {
        self.rest.extend(children);
        self.commit(now);
    }

    pub fn cut(&mut self, children: [Job<K,F::Facts>;2], plain: bool) -> Option<Job<K,F::Facts>> {
        let [left,right] = children;
        if plain && self.packet > 1 && self.rows.end-self.rows.start <= self.scan.grain.saturating_mul(self.packet as u64) {
            self.rest.push(right);
            self.rows = left.region.rows.clone();
            return Some(left);
        }
        let gate = &self.scan.gate;
        let mut state = gate.enter();
        let State::Live(live) = &mut *state else { return None };
        live.insert(right);
        gate.signal();
        let next = if gate.config.ordered {
            live.open.insert(self.rows.start,left.region.rows.end);
            left
        } else {
            live.insert(left);
            *live.fresh.pop_first().unwrap().1
        };
        self.rows = next.region.rows.clone();
        Some(next)
    }

    fn flush(&mut self, live: &mut Live<K,F::Facts>) {
        let gate = &self.scan.gate;
        for job in self.rest.drain(..) { live.insert(job); }
        live.ready.append(&mut self.resumed);
        if !self.parked.is_empty() { live.next_park += 1; }
        for mut job in self.parked.drain(..) {
            job.bind_wait(&mut live.io);
            job.park = Some(live.next_park);
            live.open.insert(job.region.rows.start,job.region.rows.end);
            if job.enabled(&live.shared,&live.io) { live.ready.push(job); }
            else { live.parked.push(job); }
            gate.transfers.fetch_add(1,Relaxed);
        }
        for (start,c) in self.finished.drain(..) {
            live.open.remove(&start);
            live.output(start,c,gate.config.ordered);
        }
        if !live.output.is_empty() { gate.events.signal_host(); }
        gate.signal();
    }

    fn commit(&mut self, now: u64) {
        let gate = &self.scan.gate;
        let mut retired = vec![];
        let mut bytes = vec![];
        let mut state = gate.enter();
        let State::Live(live) = &mut *state else { return };
        live.rates.sample(self.start,now,self.finished.len(),self.parked.len());
        self.flush(live);
        live.io.finish(self.worker,&mut bytes);
        live.io.release(std::mem::take(&mut self.released),&mut bytes);
        for (_,entry) in live.shared.extract_if(|_,e| {
            live.open.range(..e.cover.end).next_back().is_none_or(|(_,end)| *end <= e.cover.start)
        }) {
            live.io.release(entry.pins,&mut bytes);
            retired.push(entry.cell);
        }
        self.active = false;
        if live.open.is_empty() && live.output.is_empty() { gate.end(state,None); }
        else { drop(state); }
        drop(retired);
        super::io::Backing::refund(bytes);
    }

    pub fn close(&mut self, mut job: Box<Job<K,F::Facts>>, batch: Option<Result<Batch<K>,Failure<K>>>,
                 charge: Option<Arc<Charge>>, terminal: bool, now: u64) -> Option<Box<Job<K,F::Facts>>> {
        let c = Closed { end: self.rows.end, batch, _charge: charge, terminal };
        self.finished.push((self.rows.start,c));
        self.released.append(&mut job.pins);
        if !job.shared() && !terminal {
            if let Some(next) = self.next_job(now) { return Some(next); }
        }
        drop(job);
        self.commit(now);
        None
    }
}
