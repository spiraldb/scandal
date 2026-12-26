//! One turn owns one packet. Only the I/O role touches the extent table.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::task::Poll;

use crate::{Budget, Counted, Link, ScanId, SleepKey, Teller, event::EventCount};
use crate::{fetch, output, scope};
use crate::seam::{Batch, Device, Failure, Frontier, Kinds, Read, Region, Span};
use crate::stage::{Marks, Role, Stage, View};
mod schedule;
pub use schedule::{Config, Worker, Turned};

type Rows<K,F> = output::Rows<K,Job<K,F>>;
type Task<K,F> = scope::Token<K,F,Rows<K,F>>;
type Target<K,F> = scope::Waiter<K,F,Rows<K,F>>;
type Landing<K> = (Read,Result<<K as Kinds>::Bytes,<K as Kinds>::Error>,u64);
type Reply<K,F> = (Address<K,F>,Result<<K as Kinds>::Bytes,Failure<K>>);

struct Job<K: Kinds,F: Send> {
    rank: u64,
    task: Task<K,F>,
}

impl<K: Kinds,F: Send> output::Token<K> for Job<K,F> {
    fn rows(&self) -> &Rows<K,F> { self.task.region().2 }
    fn rank(&self) -> u64 { self.rank }
    const BACKPRESSURE: bool = true;
}

// After landing only a weak pin remains in the extent table.
struct Address<K: Kinds,F: Send> {
    target: Option<Target<K,F>>,
    pin: Weak<scope::Holding<K>>,
}

impl<K: Kinds,F: Send> Clone for Address<K,F> {
    fn clone(&self) -> Self {
        Self { target: self.target.as_ref().map(Target::copy_address), pin: self.pin.clone() }
    }
}

impl<K: Kinds,F: Send> fetch::Waiter for Address<K,F> {
    fn live(&self) -> bool { self.pin.strong_count() != 0 }
    fn sent(&mut self) { self.target = None; }
}

struct Wave<K: Kinds,F: Send> {
    requests: Vec<(Span,Address<K,F>)>,
    ready: Vec<Task<K,F>>,
    finished: Vec<output::Finish<K,Job<K,F>>>,
}

pub struct Scan<K: Kinds,F: Frontier<K>> {
    frontier: F,
    division: Option<fn(&F,&Region,&F::Facts) -> Option<(u64,u64)>>,
    config: Config,
    output: output::Output<K,Job<K,F::Facts>>,
    releases: Arc<Stage<Span>>,
    cpu: Stage<Task<K,F::Facts>>,
    requests: Stage<Wave<K,F::Facts>>,
    landed: Stage<Landing<K>>,
    replies: Stage<Reply<K,F::Facts>>,
    flights: Weak<dyn crate::seam::Guard>,
    reads: Mutex<fetch::Reads<K,Address<K,F::Facts>>>,
    events: Arc<EventCount>,
    bank: Budget,
    id: ScanId,
    recipes: AtomicU64,
    wakes: AtomicU64,
}

impl<K: Kinds,F: Frontier<K>> Scan<K,F> {
    pub fn open(frontier: F, bank: Budget, config: Config) -> Self {
        assert!((1..=64).contains(&config.workers));
        let (rows,facts) = frontier.open();
        let (id,events) = {
            let mut b = bank.lock().counted().unwrap();
            let id = b.open();
            (id,b.sleep(id))
        };
        let (output,root) = output::Output::open(rows.clone(),config.ordered,None,u64::MAX,events.clone());
        let lanes = config.workers+1;
        let reads = fetch::Reads::new(bank.clone(),id,config.link.clone());
        let scan = Self {
            frontier,output,division: None,wakes: 0.into(),recipes: 0.into(),
            releases: Arc::new(Stage::connected(lanes,events.clone())),
            cpu: Stage::connected(lanes,events.clone()),
            landed: Stage::connected(lanes,events.clone()),
            requests: Stage::connected(lanes,events.clone()),
            replies: Stage::connected(lanes,events.clone()),
            flights: reads.flights(),reads: Mutex::new(reads),
            events,bank,id,config,
        };
        if let Some(root) = root {
            let task = Task::new(Region { rows },facts,root);
            scan.output.packet().offer(scan.job(task));
        }
        scan
    }

    /// The plan walker supplies a legal boundary and estimated decode ns.
    /// The core chooses whether to use the boundary on each claim.
    pub fn with_division(mut self, offer: fn(&F,&Region,&F::Facts) -> Option<(u64,u64)>) -> Self {
        self.division = Some(offer);
        self
    }

    fn job(&self,task: Task<K,F::Facts>) -> Job<K,F::Facts> {
        let (region,facts,_) = task.region();
        let rank = if self.config.ordered { region.rows.start } else { self.frontier.rank(region,facts) };
        Job { task,rank }
    }

    pub fn events(&self) -> &EventCount { &self.events }
    pub fn landing_wakes(&self) -> u64 { self.wakes.load(Relaxed) }
    pub fn recipes(&self) -> u64 { self.recipes.load(Relaxed) }
    pub fn next(&self) -> Poll<Option<Result<Batch<K>,Failure<K>>>> { self.output.next() }
    pub fn drain(&self) -> Poll<impl Iterator<Item=Result<Batch<K>,Failure<K>>>> {
        if self.output.ready()==0 && !self.ended() { return Poll::Pending; }
        self.output.drain()
    }
    pub fn cancel(&self,error: Failure<K>) {
        self.output.cancel(error);
        self.stop();
    }

    fn stop(&self) {
        self.bank.lock().counted().unwrap().account(self.id).end(&mut vec![]);
        self.cpu.clear();
        self.requests.clear();
        self.landed.clear();
        self.replies.clear();
        self.reads.lock().counted().unwrap().cancel();
        self.releases.clear();
    }
    pub fn ended(&self) -> bool { self.output.ended() }

    /// Inspect after workers have stopped and the host has drained output.
    /// Each live scope owns a release queue handle, even for zero-weight
    /// values. Only the scan keeps one after the last scope leaves.
    pub fn released(&self) -> bool {
        self.ended() && self.output.ready() == 0 && Arc::strong_count(&self.releases) == 1
            && self.flights.strong_count() == 1 && self.cpu.is_empty() && self.requests.is_empty()
            && self.landed.is_empty() && self.replies.is_empty()
    }

    pub fn land(&self,read: Read,bytes: Result<K::Bytes,K::Error>,now: u64) {
        self.land_packet([(read,bytes)],now);
    }

    pub fn land_packet(&self,packet: impl IntoIterator<Item=(Read,Result<K::Bytes,K::Error>)>,now: u64) {
        if self.ended() { return; }
        let items: Vec<_> = packet.into_iter().map(|(read,bytes)| (read,bytes,now)).collect();
        if !items.is_empty() {
            self.landed.push(self.config.workers,items);
            if self.ended() { self.landed.clear(); }
        }
    }

    fn issue(&self,id: usize,now: &dyn Fn() -> u64,dev: &mut dyn Device) -> bool {
        let mut reads = self.reads.lock().counted().unwrap();
        if self.ended() { return false; }
        // Let the landed work withdraw pending reads before spending a
        // newly returned slot. The grant remains set until the next issue.
        if let Some(landings) = self.landed.pop(id) {
            for (read,bytes,at) in landings { reads.land(read,bytes,at); }
            let replies: Vec<_> = reads.ready().collect();
            if !replies.is_empty() { self.replies.push(id,replies); }
            return true;
        }
        // Recheck under the I/O lock. A grant can arrive between a
        // scheduling sample and the publication of that landing's replies.
        if self.events.retry() && (self.replies.unfinished() || self.cpu.unfinished()) { return false; }
        let retry = self.events.granted();
        let packet = self.requests.pop(id);
        if !retry && packet.is_none() && self.releases.is_empty() { return false; }
        let mut ready = vec![];
        let mut finished = vec![];
        let packet = packet.into_iter().flatten().flat_map(|wave| {
            ready.extend(wave.ready);
            finished.extend(wave.finished);
            wave.requests
        }).inspect(|(span,w)| {
            if let Some(holding) = w.pin.upgrade() && !span.is_empty() {
                holding.spans.lock().counted().unwrap().push(span.clone());
            }
        });
        while let Some(spans) = self.releases.pop(id) {
            for span in spans { reads.release(&span); }
        }
        let flights = reads.issue_with_gap(packet,|w| {
            self.events.arm();
            self.output.head().is_some_and(|head| w.target.as_ref().is_some_and(|t| t.holds(head)))
        },now(),0);
        let mut names = HashMap::new();
        for read in &flights {
            names.entry(read.span.source).or_insert_with(|| reads.users(read)
                .find_map(|w| w.target.as_ref()?.name.upgrade()));
        }
        let replies: Vec<_> = reads.ready().collect();
        drop(reads);
        if !finished.is_empty() {
            self.output.packet().exchange(finished,0);
            if self.ended() {
                self.stop();
                return true;
            }
        }
        if !ready.is_empty() { self.cpu.push(id,ready); }
        if !replies.is_empty() { self.replies.push(id,replies); }
        if !flights.is_empty() {
            dev.submit(flights,&|source| {
                names.get(&source)?.as_ref()?.layout().sources().find(|(s,_)| *s == source).map(|(_,n)| n)
            });
        }
        true
    }
}

impl<K: Kinds,F: Frontier<K>> Drop for Scan<K,F> {
    fn drop(&mut self) {
        self.bank.lock().counted().unwrap().account(self.id).end(&mut vec![]);
    }
}

struct Packet<'a,K: Kinds,F: Frontier<K>> {
    scan: &'a Scan<K,F>,
    output: output::Packet<K,Job<K,F::Facts>>,
    finished: Vec<output::Finish<K,Job<K,F::Facts>>>,
    requests: Vec<(Span,Address<K,F::Facts>)>,
    ready: Vec<Task<K,F::Facts>>,
    now: &'a dyn Fn() -> u64,
    recipes: std::cell::Cell<u64>,
}

impl<K: Kinds,F: Frontier<K>> scope::Sink<K,F::Facts,Rows<K,F::Facts>> for Packet<'_,K,F> {
    fn request(&mut self,span: Span,_: u64,w: Target<K,F::Facts>) {
        self.requests.push((span,Address { pin: w.asker.clone(),target: Some(w) }));
    }
    fn wake(&mut self,t: Task<K,F::Facts>) { self.ready.push(t); }
    fn cut(&mut self,rows: Rows<K,F::Facts>,at: u64) -> (Rows<K,F::Facts>,Rows<K,F::Facts>) {
        rows.split(at,&mut self.output).unwrap()
    }
    fn explore(&mut self,t: Task<K,F::Facts>) { self.output.offer(self.scan.job(t)); }
    fn finish(&mut self,rows: Rows<K,F::Facts>,result: Result<Option<Batch<K>>,Failure<K>>) {
        self.finished.push((rows, result.map_err(|e| Box::new(match e {
            Failure::Lost(_) | Failure::Stuck(..) => output::Error::Terminal(e),
            _ => output::Error::Region(e),
        }))));
    }
    fn fail(&mut self, rows: Rows<K,F::Facts>, error: Failure<K>) {
        self.finished.push((rows, Err(Box::new(output::Error::Terminal(error)))));
    }
    fn now(&self) -> u64 { (self.now)() }
    fn account(&self) -> Option<(&Budget,ScanId)> { Some((&self.scan.bank,self.scan.id)) }
    fn releases(&self) -> Option<Arc<Stage<Span>>> { Some(self.scan.releases.clone()) }
    fn divide(&self,r: &Region,f: &F::Facts) -> Option<u64> {
        let (at,cost) = (self.scan.division?)( &self.scan.frontier,r,f)?;
        let w = self.scan.config.workers;
        (cost > 1_000_000 && self.scan.output.open_regions() < w && self.scan.cpu.below_low(w)).then_some(at)
    }
    fn registering(&self) -> bool { !self.requests.is_empty() }
    fn parked(&self) { self.scan.events.reconsider(); }
    fn keep(&self,rows: &mut Rows<K,F::Facts>,charge: Option<Arc<scope::Charge>>) { rows.charge = charge; }
    fn ran(&self) { self.recipes.set(self.recipes.get()+1); }
}
