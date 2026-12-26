use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use crate::seam::{Batch, Failure, Frontier, Kinds};
use super::{Charge, Closed, Job, Live, Position, Scan, State};

pub(super) struct Lease<'a,K: Kinds,F: Frontier<K>> {
    pub scan: &'a Scan<K,F>,
    pub job: Option<Box<Job<K,F::Facts>>>,
    pub calls: u64,
    worker: usize,
    rows: Range<u64>,
    rank: u64,
    start: u64,
    active: bool,
    packet: usize,
    rest: Vec<Job<K,F::Facts>>,
    parked: Vec<Box<Job<K,F::Facts>>>,
    released: Vec<crate::seam::Span>,
    finished: Vec<(Position,Closed<K>)>,
    retired: Vec<super::io::Landed<K>>,
}

impl<K: Kinds,F: Frontier<K>> Drop for Lease<'_,K,F> {
    fn drop(&mut self) {
        if self.active { self.scan.cancel(Failure::Lost(self.rows.clone())); }
    }
}

impl<'a,K: Kinds,F: Frontier<K>> Lease<'a,K,F> {
    pub fn new(scan: &'a Scan<K,F>, job: Box<Job<K,F::Facts>>, start: u64, packet: usize,
               worker: usize) -> Self {
        Self { scan, worker, rank: job.rank, rows: job.region.rows.clone(), job: Some(job), calls: 0, start,
            active: true, packet, rest: vec![], parked: vec![], released: vec![], finished: vec![], retired: vec![] }
    }

    fn next_job(&mut self, now: u64) -> Option<Box<Job<K,F::Facts>>> {
        if now.saturating_sub(self.start) >= 1_000_000 { return None; }
        let job = if let Some(job) = self.rest.pop() { Box::new(job) }
        else {
            if self.packet <= 1 { return None; }
            self.packet -= 1;
            let mut state = self.scan.gate.enter();
            let State::Live(live) = &mut *state else { return None };
            // A failed backing expires at the last close even inside
            // a packet. Only successes can be lent across active binds.
            live.io.release(std::mem::take(&mut self.released),&mut self.retired);
            if live.io.failed_bytes != 0 { return None; }
            live.ready.pop()?
        };
        if job.last.is_some_and(|previous| previous != self.worker) {
            self.scan.gate.migrations.fetch_add(1,Relaxed);
        }
        self.rank = job.rank;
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
            live.open.insert((self.rank,self.rows.start),self.rows.end);
            self.flush(live);
            gate.exit(live,None);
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
            self.rank = left.rank;
            self.rows = left.region.rows.clone();
            return Some(left);
        }
        let gate = &self.scan.gate;
        let mut state = gate.enter();
        let State::Live(live) = &mut *state else { return None };
        live.insert(right);
        let next = if gate.config.ordered {
            live.open.insert(left.pos(),left.region.rows.end);
            left
        } else {
            live.open.remove(&(self.rank,self.rows.start));
            live.insert(left);
            *live.fresh.pop().unwrap()
        };
        gate.exit(live,None);
        self.rank = next.rank;
        self.rows = next.region.rows.clone();
        Some(next)
    }

    fn flush(&mut self, live: &mut Live<K,F::Facts>) {
        let gate = &self.scan.gate;
        if !gate.config.ordered && !self.rest.is_empty() {
            live.open.remove(&(self.rank,self.rows.start));
        }
        for job in self.rest.drain(..) { live.insert(job); }
        for mut job in self.parked.drain(..) {
            job.bind_wait(&mut live.io);
            live.open.insert(job.pos(),job.region.rows.end);
            live.park(job);
            gate.transfers.fetch_add(1,Relaxed);
        }
        for (start,c) in self.finished.drain(..) {
            live.open.remove(&start);
            live.output(start.1,c,gate.config.ordered);
        }
    }

    fn commit(&mut self, now: u64) {
        let gate = &self.scan.gate;
        let mut retired = vec![];
        let mut bytes = std::mem::take(&mut self.retired);
        let mut state = gate.enter();
        let State::Live(live) = &mut *state else { return };
        live.rates.sample(self.start,now,self.finished.len(),self.parked.len());
        self.flush(live);
        live.io.finish(self.worker,&mut bytes);
        live.io.release(std::mem::take(&mut self.released),&mut bytes);
        for (_,entry) in live.shared.extract_if(|_,e| {
            if gate.config.ordered {
                live.open.range(..(e.cover.end,0)).next_back().is_none_or(|(_,end)| *end <= e.cover.start)
            } else {
                !live.open.iter().any(|(&(_,row),&end)| row < e.cover.end && end > e.cover.start)
            }
        }) {
            live.io.release(entry.pins,&mut bytes);
            retired.push(entry.cell);
        }
        self.active = false;
        if live.open.is_empty() && live.output.is_empty() { gate.end(state,None); }
        else { gate.exit(live,None); drop(state); }
        drop(retired);
        super::io::Backing::refund(bytes);
    }

    pub fn close(&mut self, mut job: Box<Job<K,F::Facts>>, batch: Option<Result<Batch<K>,Failure<K>>>,
                 charge: Option<Arc<Charge<K>>>, now: u64) -> Option<Box<Job<K,F::Facts>>> {
        let failed = batch.as_ref().is_some_and(Result::is_err);
        let full = self.packet > 1 && charge.is_some() && super::lock(&self.scan.gate.bank).available() == 0;
        let c = Closed { end: self.rows.end, batch, charge };
        self.finished.push((job.pos(),c));
        if self.released.is_empty() { self.released = std::mem::take(&mut job.pins); }
        else { self.released.append(&mut job.pins); }
        if !job.shared() && !failed && !full {
            if let Some(next) = self.next_job(now) { return Some(next); }
        }
        drop(job);
        self.commit(now);
        None
    }
}
