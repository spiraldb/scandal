use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use crate::seam::{Batch, Failure, Frontier, Kinds};
use super::{Grant,Charge, Closed, Job, Park, Live, Position, Scan, Shared, State};

#[cfg(all(test,not(loom)))]
thread_local! { static RECHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

pub(super) struct Lease<'a,K: Kinds,F: Frontier<K>> {
    pub scan: &'a Scan<K,F>,
    pub job: Option<Box<Job<K,F::Facts>>>,
    pub calls: u64,
    pub weight: usize,
    pub prices: super::region::Snapshot,
    worker: usize,
    rows: Range<u64>,
    rank: u64,
    start: u64,
    active: bool,
    packet: usize,
    rest: Vec<Job<K,F::Facts>>,
    parked: Vec<super::region::Prepared<K,F::Facts>>,
    released: super::io::Pins<K>,
    // What only the closed regions of this lease have named.
    cells: Vec<Arc<Shared<K>>>,
    finished: Vec<(Position,Closed<K>)>,
    // Includes any private prefix already flushed by expose.
    closing: Range<u64>,
    pub grant: Grant<'a>,
}

impl<K: Kinds,F: Frontier<K>> Drop for Lease<'_,K,F> {
    fn drop(&mut self) {
        if self.active { self.scan.cancel(Failure::Lost(self.rows.clone())); }
    }
}

impl<'a,K: Kinds,F: Frontier<K>> Lease<'a,K,F> {
    pub fn new(scan: &'a Scan<K,F>, mut job: Box<Job<K,F::Facts>>, start: u64, packet: usize,
               worker: usize, prices: super::region::Snapshot, mut grant: Grant<'a>) -> Self {
        grant.resume(job.returns.take());
        Self { scan, worker, prices, grant, rank: job.rank, rows: job.region.rows.clone(), job: Some(job), calls: 0, weight: 0, start,
            active: true, packet, rest: vec![], parked: vec![], released: vec![], cells: vec![], finished: vec![], closing: u64::MAX..0 }
    }

    pub fn renew(&mut self) {
        let gate = &self.scan.gate;
        // Renewal spends only bank credit. Reuse this lease's estimate
        // and check both the current share and availability under the bank.
        let estimate = self.grant.reserved;
        let bank = super::lock(&gate.bank);
        let returns = self.grant.park();
        self.grant = gate.grant(estimate,bank.memory(),bank.available());
        self.grant.resume(returns);
    }

    fn next_job(&mut self, now: u64) -> Option<Box<Job<K,F::Facts>>> {
        if now.saturating_sub(self.start) >= 1_000_000 { return None; }
        let job = if let Some(job) = self.rest.pop() { Box::new(job) }
        else {
            if self.packet <= 1 { return None; }
            self.packet -= 1;
            let mut state = self.scan.gate.enter();
            let State::Live(live) = &mut *state else { return None };
            live.ready.pop()?.1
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
        // Preserve the refund destination, never the spare bytes.
        if self.packet == 1 { job.returns = self.grant.park(); }
        self.parked.push(Park::prepare(job));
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
            // Keep the prefix leased even when a completed suffix fills the window.
            live.open.insert(left.pos(),left.region.rows.end);
            left
        } else {
            live.open.remove(&(self.rank,self.rows.start));
            live.insert(left);
            *live.fresh.pop().unwrap().1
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
        for mut prepared in self.parked.drain(..) {
            let job = &mut prepared.0.job;
            job.bind_wait(&mut live.io);
            live.open.insert(job.pos(),job.region.rows.end);
            live.park(prepared);
            gate.transfers.fetch_add(1,Relaxed);
        }
        for (start,c) in self.finished.drain(..) {
            live.open.remove(&start);
            live.output(start.1,c,gate.config.ordered);
        }
    }

    fn commit(&mut self, now: u64) {
        let gate = &self.scan.gate;
        let mut state = gate.enter();
        let State::Live(live) = &mut *state else { return };
        if self.calls != 0 {
            let n = self.finished.len();
            live.rates.sample(self.start,now,self.finished.len(),self.parked.len());
            if n != 0 {
                // Output is charged separately through handoff. Forecast
                // the larger of the build and delivery phases of a turn.
                let output: usize = self.finished.iter().filter_map(|(_,c)| c.charge.as_ref().map(|q| q.1)).sum();
                let sample = output.max(self.weight.saturating_sub(output)).div_ceil(n);
                let prior = live.rates.weight;
                live.rates.weight = if prior == 0 { sample } else { prior.saturating_mul(7).saturating_add(sample).div_ceil(8) };
            }
        }
        self.flush(live);
        live.work.hold(self.cells.drain(..));
        live.io.finish(self.worker,&mut live.retired.bytes);
        live.io.release(&self.released,&mut live.retired.bytes);
        live.retired.pins.append(&mut self.released);
        // A key promises reuse through its declared reach. A handle
        // bound before a failure or a cut keeps its own slot beyond it.
        if !self.closing.is_empty() {
            let (open,closing) = (&live.open,&self.closing);
            live.work.retain(|reach| {
                if reach.end <= closing.start || closing.end <= reach.start { return true }
                #[cfg(all(test,not(loom)))]
                RECHECKS.update(|n| n+1);
                if gate.config.ordered {
                    open.range(..(reach.end,0)).next_back().is_some_and(|(_,end)| *end > reach.start)
                } else {
                    open.iter().any(|(&(_,row),&end)| row < reach.end && end > reach.start)
                }
            });
        }
        live.work.sweep(&mut live.io,&mut live.retired);
        self.grant.settle();
        self.active = false;
        if live.open.is_empty() && live.output.is_empty() { gate.end(state,None); }
        else { gate.exit(live,None); }
    }

    pub fn close(&mut self, mut job: Box<Job<K,F::Facts>>, batch: Option<Result<Batch<K>,Failure<K>>>,
                 charge: Option<Arc<Charge>>, now: u64) -> Option<Box<Job<K,F::Facts>>> {
        let failed = batch.as_ref().is_some_and(Result::is_err);
        let full = self.packet > 1 && charge.is_some() && self.grant.exhausted();
        let c = Closed { end: self.rows.end, batch, charge };
        self.closing.start = self.closing.start.min(self.rows.start);
        self.closing.end = self.closing.end.max(self.rows.end);
        self.finished.push((job.pos(),c));
        self.cells.append(&mut job.local);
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

#[cfg(all(test,not(loom)))]
mod tests {
    use super::*;
    use crate::{Bank,Config,Worker};
    use crate::seam::{Ask,Made,Node,Region,Selection,Span,Standings,Step,Value,Work};
    use crate::toy::{Build,FILE,Rows,Toy};
    use std::sync::Mutex;
    use std::task::Poll;
    use super::super::region::VISITS;

    struct Groups { shared: bool, offer: bool }
    impl Frontier<Toy> for Groups {
        type Facts = u8;
        fn open(&self) -> (Range<u64>,u8) { (0..8,0) }
        fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { (0,0) }
        fn next(&self,r:&Region,f:&mut u8,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
            let i = r.rows.start;
            if r.rows.end > i+1 { return Ask::Cut(i+1); }
            let node = Node::root(b"groups").child(i as u32);
            *f += 1;
            match *f {
                1 => {
                    let mut group = Build::new(0,node.id(),r.rows.clone())
                        .slot(Work::Cell(node.declare()),r.rows.clone(),&[],&[Span::new(FILE.source(),i..i+1)],
                            |_| Ok(Step::Ready(Value::new(()),0)));
                    if self.shared { group.0.reach(0,r.rows.clone()); }
                    if self.offer { group.0.ahead.push((Span::new(FILE.source(),32+i..33+i),1.0)); }
                    group.enter()
                }
                2 => Ask::Slots(vec![(0,0,Rows::all(r.rows.clone()))]),
                _ => Ask::Close(Rows::all(r.rows.clone()),None),
            }
        }
    }

    #[test]
    fn a_cuttable_local_read_never_enters_the_directory() {
        let (tx,rx) = std::sync::mpsc::channel();
        let bank = Arc::new(Mutex::new(Bank::new(4096,8,move |reads| tx.send(reads).unwrap())));
        let scan = Scan::open(Groups { shared:false, offer:false },bank.clone(),Config { workers:8,..Config::default() });
        let mut worker = Worker::new(0);
        for _ in 0..16 { scan.turn(&mut worker,&||0); }
        let flights: Vec<_> = rx.try_iter().flatten().collect();
        assert_eq!(flights.len(),8);
        {
            let g = scan.gate.enter();
            let State::Live(live) = &*g else { panic!() };
            assert_eq!(live.work.len(),0);
            for (_,park) in &live.blocked {
                assert!(park.job.pins.is_empty(),"cuttable pins belong to the slot");
            }
        }
        VISITS.set(0);
        for read in flights.into_iter().rev() { read.take(0).complete(Ok(Arc::from([1])),1); }
        assert_eq!(VISITS.get(),8,"one visit per settled job");
        assert_eq!(scan.landing_wakes(),8);
        for _ in 0..8 { scan.turn(&mut worker,&||1); }
        assert_eq!(scan.recipes(),8);
        assert_eq!(bank.lock().unwrap().drawn(),0);
    }

    #[test]
    fn parked_offers_stay_with_the_cuttable_slot() {
        let (tx,rx) = std::sync::mpsc::channel();
        let bank = Arc::new(Mutex::new(Bank::new(4096,1,move |reads| tx.send(reads).unwrap())));
        let scan = Scan::open(Groups { shared:false, offer:true },bank,Config::default());
        let mut worker = Worker::new(0);
        for _ in 0..16 { scan.turn(&mut worker,&||0); }
        let flights: Vec<_> = rx.try_iter().flatten().collect();
        assert_eq!(flights.len(),1);
        let g = scan.gate.enter();
        let State::Live(live) = &*g else { panic!() };
        assert!(live.io.spans.cover().iter().any(|span| span.bytes.start >= 32));
        for (_,park) in live.parked.iter().chain(&live.blocked) {
            assert!(park.job.pins.is_empty(), "the offer must move with its slot across a cut");
        }
    }

    #[test]
    fn waiting_regions_do_not_recheck_each_others_reach() {
        let (tx,rx) = std::sync::mpsc::channel();
        let bank = Arc::new(Mutex::new(Bank::new(4096,8,move |reads| tx.send(reads).unwrap())));
        let scan = Scan::open(Groups { shared:true, offer:false },bank,Config { workers:8,..Config::default() });
        let mut w = Worker::new(0);
        RECHECKS.set(0);
        for _ in 0..16 { scan.turn(&mut w,&||0); }
        let mut flights: Vec<_> = rx.try_iter().flatten().collect();
        assert_eq!(flights.len(),8);
        assert_eq!(RECHECKS.get(),0);
        while let Some(read) = flights.pop() {
            read.take(0).complete(Ok(Arc::from([1])),1);
            scan.turn(&mut w,&||1);
        }
        assert!(scan.ended());
        assert!(RECHECKS.get() <= 8);
    }

    struct Duplicate;

    impl Frontier<Toy> for Duplicate {
        type Facts = u8;
        fn open(&self) -> (Range<u64>,u8) { (0..8,0) }
        fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { unreachable!() }
        fn next(&self,r:&Region,f:&mut u8,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
            let rows = Rows::all(r.rows.clone());
            *f += 1;
            match *f {
                1 | 2 => Build::new((*f-1).into(),Node::root(b"duplicate").id(),r.rows.clone())
                    .slot(Work::Emit,r.rows.clone(),&[],&[],|_| Ok(Step::Ready(Value::new(()),0))).enter(),
                3 => Ask::Slots(vec![(0,0,rows.clone()),(1,0,rows)]),
                _ => Ask::Close(rows,None),
            }
        }
    }

    #[test]
    fn local_scopes_must_declare_aliases() {
        let bank = Arc::new(Mutex::new(Bank::new(4096,8,|_| unreachable!())));
        let scan = Scan::open(Duplicate,bank,Config::default());
        scan.turn(&mut Worker::new(0),&||0);
        assert!(matches!(scan.next(1),Poll::Ready(Some(Err(Failure::Stuck(_,"duplicate key"))))));
        assert_eq!(scan.recipes(),0);
    }

    #[cfg(feature="counts")]
    #[test]
    fn no_input_lock_on_a_local_page() {
        let bank = Arc::new(Mutex::new(Bank::new(4096,8,|_| unreachable!())));
        let scan = Scan::open(Groups { shared:false, offer:false },bank,Config::default());
        let before = crate::lock_count();
        scan.turn(&mut Worker::new(0),&||0);
        assert_eq!(crate::lock_count()-before,5,"dispatch, bank, cut, pin, park");
    }

    #[cfg(feature="counts")]
    #[test]
    fn fit_before_dispatch() {
        let bank = Arc::new(Mutex::new(Bank::new(4096,8,|_| unreachable!())));
        let scan = Scan::open(Groups { shared:false, offer:false },bank,Config::default());
        let before = crate::lock_count();
        crate::link::FIT_AT.set(None);
        scan.turn(&mut Worker::new(0),&||0);
        assert_eq!(crate::link::FIT_AT.get(),Some(before));
    }
}
