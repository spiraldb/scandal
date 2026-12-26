//! A lease owns an open interval until it publishes its work or ends the scan.
#[cfg(feature="counts")]
pub mod timeline;
mod io;
mod extents;
mod region;
mod schedule;
mod lease;
mod issue;

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::task::Poll;
use std::panic::{catch_unwind, AssertUnwindSafe};

#[cfg(all(loom, feature = "loom"))]
use loom::sync::{Mutex as GateMutex, MutexGuard as GateGuard};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Mutex as GateMutex, MutexGuard as GateGuard};

use crate::{Budget, Counted, Link};
use crate::seam::{Batch, Buffer, Failure, Frontier, Kinds, Region, Span};

pub use schedule::{Turned, Worker};
use io::Io;
use lease::Lease;
use region::{Directory, Job, Retired, Shared};
use schedule::Rates;

pub struct Config {
    pub workers: usize,
    pub ordered: bool,
    pub move_ns: u64,
    pub batch_ns: u64,
    pub link: Arc<Link>,
}

impl Default for Config {
    fn default() -> Self {
        Self { workers: 1, ordered: true, move_ns: 0, batch_ns: 1_000_000, link: Arc::default() }
    }
}

pub(crate) fn lock<T>(m: &GateMutex<T>) -> GateGuard<'_, T> {
    #[cfg(feature="counts")]
    let _wait = timeline::Lock::waiting();
    m.lock().counted().unwrap_or_else(|e| e.into_inner())
}

mod credit;
use credit::{Charge,Grant};

type Position = (u64,u64);
// The window bounds the number of contenders. Store the least rank
// last so a claim is a pop and a wave can be visited in one pass.
struct Regions<K: Kinds,T>(Vec<(Position,Box<Job<K,T>>)>);

impl<K: Kinds,T> Regions<K,T> {
    fn new() -> Self { Self(Vec::new()) }
    fn len(&self) -> usize { self.0.len() }
    fn is_empty(&self) -> bool { self.0.is_empty() }
    fn insert(&mut self, job: Box<Job<K,T>>) {
        let pos = job.pos();
        let i = self.0.partition_point(|(p,_)| *p > pos);
        debug_assert!(self.0.get(i).is_none_or(|(p,_)| *p != pos));
        self.0.insert(i,(pos,job));
    }
    fn pop(&mut self) -> Option<Box<Job<K,T>>> { self.0.pop().map(|(_,job)| job) }
    fn index(&self, pos: Position) -> Option<usize> {
        self.0.binary_search_by(|(p,_)| pos.cmp(p)).ok()
    }
    fn get(&self, pos: Position) -> Option<&Job<K,T>> {
        Some(&self.0[self.index(pos)?].1)
    }
    fn remove(&mut self, pos: Position) -> Option<Box<Job<K,T>>> {
        Some(self.0.remove(self.index(pos)?).1)
    }
}

struct Closed<K: Kinds> {
    end: u64,
    batch: Option<Result<Batch<K>,Failure<K>>>,
    charge: Option<Arc<Charge>>,
}

struct Live<K: Kinds, T> {
    image: Option<Arc<Charge>>,
    open: BTreeMap<Position, u64>,
    // Disjoint ranges of one order. A position changes home, never
    // duplicated in an issue queue. Drained waits cannot slow a refusal.
    fresh: Regions<K,T>,
    parked: Regions<K,T>,
    blocked: Regions<K,T>,
    ready: Regions<K,T>,
    idle: u64,
    notified: u64,
    issuer: Option<usize>,
    work: Directory<K>,
    io: Io<K>,
    retired: Retired<K>,
    closed: BTreeMap<u64, Closed<K>>,
    output: VecDeque<Closed<K>>,
    next: u64,
    rates: Rates,
    output_width: usize,
    bound_sensitive: bool,
    packet: usize,
}

impl<K: Kinds, T> Live<K, T> {
    fn insert(&mut self, job: Job<K, T>) {
        self.open.insert(job.pos(),job.region.rows.end);
        self.fresh.insert(Box::new(job));
    }

    fn output(&mut self, first: u64, result: Closed<K>, ordered: bool) {
        if ordered {
            self.closed.insert(first, result);
            while let Some(c) = self.closed.remove(&self.next) {
                self.next = c.end;
                if c.batch.is_some() { self.output.push_back(c); }
            }
        } else if result.batch.is_some() {
            self.output.push_back(result);
        }
    }
}

enum State<K: Kinds, T> {
    Live(Box<Live<K, T>>),
    End(Option<Failure<K>>),
}

/// One visit to the gate. What leaves the state goes to `Live::retired`, and is dropped here once
/// the gate is free, whichever way the visit ends.
struct Visit<'a, K: Kinds, T>(Option<GateGuard<'a, State<K, T>>>);

impl<K: Kinds, T> Deref for Visit<'_, K, T> {
    type Target = State<K, T>;
    fn deref(&self) -> &State<K, T> { self.0.as_ref().unwrap() }
}

impl<K: Kinds, T> DerefMut for Visit<'_, K, T> {
    fn deref_mut(&mut self) -> &mut State<K, T> { self.0.as_mut().unwrap() }
}

impl<K: Kinds, T> Drop for Visit<'_, K, T> {
    fn drop(&mut self) {
        let mut retired = match &mut **self {
            State::Live(live) => std::mem::take(&mut live.retired),
            State::End(_) => Retired::default(),
        };
        self.0 = None;
        io::Backing::refund(std::mem::take(&mut retired.bytes));
    }
}

struct Gate<K: Kinds, T> {
    state: GateMutex<State<K, T>>,
    bank: Budget<K>,
    balance: Arc<crate::bank::Balance>,
    config: Config,
    pressure: AtomicU64,
    selected: AtomicU64,
    host: AtomicU64,
    move_ns: AtomicU64,
    #[cfg(feature = "counts")]
    peak: AtomicU64,
    #[cfg(feature="counts")]
    observer: Option<Box<dyn Fn(timeline::Wait)+Send+Sync>>,
    wakes: AtomicU64,
    recipes: AtomicU64,
    transfers: AtomicU64,
    migrations: AtomicU64,
    /// Reads issued and their bytes, padding included.
    issued: [AtomicU64; 2],
}

impl<K: Kinds, T> Gate<K, T> {
    fn enter(&self) -> Visit<'_, K, T> { Visit(Some(lock(&self.state))) }

    fn charge(&self, bytes: usize) -> Option<Arc<Charge>> {
        if bytes == 0 { return None; }
        let mut bank = lock(&self.bank);
        bank.draw(bytes);
        #[cfg(feature = "counts")]
        self.peak.fetch_max(bank.drawn() as u64, Relaxed);
        drop(bank);
        Some(Arc::new(Charge::direct(&self.balance,bytes,false)))
    }

    fn end(&self, mut guard: Visit<'_, K, T>, reason: Option<Failure<K>>) {
        let mut old = State::End(reason);
        if matches!(*guard, State::Live(_)) { std::mem::swap(&mut *guard,&mut old); }
        if let State::Live(live) = &old {
            self.selected.fetch_or(live.idle,Relaxed);
            self.host.store(1,Relaxed);
        }
        drop(guard);
        drop(old);
    }
}

type Resident<K> = dyn Fn(&Span) -> Option<<K as Kinds>::Bytes> + Send + Sync;
pub struct Scan<K: Kinds, F: Frontier<K>> {
    frontier: F,
    gate: Arc<Gate<K, F::Facts>>,
    request_limit: usize,
    grain: u64,
    division: Option<fn(&F,&Region,&F::Facts) -> Option<(u64,u64)>>,
    resident: Option<Box<Resident<K>>>,
    image: Option<std::sync::Weak<Charge>>,
}

impl<K: Kinds, F: Frontier<K>> Drop for Scan<K, F> {
    fn drop(&mut self) { self.cancel(Failure::Lost(0..0)); }
}

impl<K: Kinds, F: Frontier<K>> Scan<K, F> {
    pub fn open(frontier: F, bank: Budget<K>, config: Config) -> Self {
        assert!((1..=64).contains(&config.workers));
        let root = catch_unwind(AssertUnwindSafe(|| {
            let (rows, facts) = frontier.open();
            let mut job = Job::new(rows, facts);
            if !config.ordered && !job.region.rows.is_empty() {
                job.rank = frontier.rank(&job.region, &job.facts);
            }
            (job,!config.ordered && frontier.bound_sensitive(),frontier.output_width())
        }));
        let state = match root {
            Err(_) => State::End(Some(Failure::Lost(0..0))),
            Ok((root,_,_)) if root.region.rows.is_empty() => State::End(None),
            Ok((root,bound_sensitive,output_width)) => {
                let mut live = Live {
                    image: None, open: BTreeMap::new(), fresh: Regions::new(), parked: Regions::new(),
                    ready: Regions::new(), blocked: Regions::new(), idle: 0, notified: 0, issuer: None,
                    work: Directory::default(), io: Io::default(), retired: Retired::default(), closed: BTreeMap::new(), output: VecDeque::new(),
                    next: root.region.rows.start, bound_sensitive, output_width, rates: Rates::new(&config),
                    packet: if config.ordered { (1_000_000 / config.batch_ns.max(1)).max(1) as usize } else { 1 },
                };
                live.insert(root);
                State::Live(Box::new(live))
            }
        };
        let (request_limit,balance) = {
            let bank = lock(&bank);
            (bank.slots(),bank.balance.clone())
        };
        let gate = Arc::new(Gate {
            balance,
            state: GateMutex::new(state), bank, move_ns: config.move_ns.into(), config,
            #[cfg(feature = "counts")]
            peak: 0.into(),
            #[cfg(feature="counts")]
            observer: None,
            pressure: 0.into(), selected: 0.into(), host: 0.into(), wakes: 0.into(),
            recipes: 0.into(), transfers: 0.into(), migrations: 0.into(), issued: Default::default(),
        });
        Self { frontier, gate, request_limit, grain: 0, division: None, resident: None, image: None }
    }

    /// Offer a legal cut and the CPU nanoseconds still in this region.
    /// Only unsealed work with spare workers can be divided.
    pub fn with_division(mut self, offer: fn(&F,&Region,&F::Facts) -> Option<(u64,u64)>) -> Self {
        self.division = Some(offer);
        self
    }

    fn divide(&self, job: &Job<K,F::Facts>) -> Option<u64> {
        let offer = self.division?;
        if self.gate.config.workers == 1 { return None; }
        let (at, cost) = offer(&self.frontier,&job.region,&job.facts)?;
        (cost > self.division_cost()?).then_some(at)
    }

    fn division_cost(&self) -> Option<u64> {
        (self.gate.pressure.load(Relaxed) != 0).then(|| self.move_ns())
    }

    /// Typical length in root rows, for grouping small adjacent pieces only.
    pub fn with_grain(mut self, rows: u64) -> Self {
        self.grain = rows;
        self
    }

    /// Nonblocking host lookup of immutable bytes by revision and range.
    pub fn with_resident(mut self, lookup: impl Fn(&Span) -> Option<K::Bytes> + Send + Sync + 'static) -> Self {
        assert!(self.resident.is_none());
        self.resident = Some(Box::new(lookup));
        self
    }

    /// A single immutable image, already resident. Its slices share one
    /// charge until handover or the return of the last outstanding lease.
    pub fn with_image(self, bytes: usize, lookup: impl Fn(&Span) -> Option<K::Bytes> + Send + Sync + 'static) -> Self {
        let mut scan = self.with_resident(lookup);
        let charge = scan.gate.charge(bytes);
        if let State::Live(live) = &mut *scan.gate.enter() {
            scan.image = charge.as_ref().map(Arc::downgrade);
            live.image = charge;
        }
        scan
    }

    fn hit(&self, span: &Span) -> Option<K::Bytes> {
        if span.is_empty() { return Some(K::Bytes::empty()); }
        let bytes = self.resident.as_ref()?(span)?;
        assert_eq!(bytes.len() as u64, span.len());
        Some(bytes)
    }

    pub fn cancel(&self, e: Failure<K>) { self.gate.end(self.gate.enter(), Some(e)); }
    pub fn ended(&self) -> bool { matches!(*self.gate.enter(), State::End(_)) }
    pub fn released(&self) -> bool { self.ended() && Arc::strong_count(&self.gate) == 1 }
    /// Highest bank draw at a charge or issue on this scan.
    #[cfg(feature = "counts")]
    pub fn peak_drawn(&self) -> u64 { self.gate.peak.load(Relaxed) }

    /// Snapshot at a host observation, independent of notification delivery.
    #[cfg(feature = "counts")]
    pub fn queues(&self) -> (usize, usize, usize, usize, usize) {
        let state = self.gate.enter();
        let State::Live(live) = &*state else { return Default::default() };
        (live.open.len(), live.parked.len(), live.ready.len(), live.closed.len(), live.output.len())
    }

    /// The reads this scan has issued and their bytes, padding included. A read belongs to one
    /// scan: a gate mints it from the missing bytes of its own regions, on a shared bank too.
    pub fn issued(&self) -> (u64, u64) {
        (self.gate.issued[0].load(Relaxed), self.gate.issued[1].load(Relaxed))
    }
    pub fn recipes(&self) -> u64 { self.gate.recipes.load(Relaxed) }
    pub fn transfers(&self) -> u64 { self.gate.transfers.load(Relaxed) }
    pub fn migrations(&self) -> u64 { self.gate.migrations.load(Relaxed) }
    pub fn landing_wakes(&self) -> u64 { self.gate.wakes.load(Relaxed) }
    pub fn take_wakes(&self) -> u64 { self.gate.selected.swap(0,Relaxed) }
    pub fn take_host_wake(&self) -> bool { self.gate.host.swap(0,Relaxed) != 0 }
    pub fn move_ns(&self) -> u64 { self.gate.move_ns.load(Relaxed) }

    fn take(&self, limit: usize, now: u64) -> Poll<Vec<Result<Batch<K>, Failure<K>>>> {
        let mut g = self.gate.enter();
        let live = match &mut *g {
            State::Live(live) => live,
            State::End(reason) => return Poll::Ready(reason.take().map(Err).into_iter().collect()),
        };
        if live.output.is_empty() { return Poll::Pending; }
        let mut items = Vec::new();
        while items.len() < limit && let Some(closed) = live.output.pop_front() {
            drop(closed.charge);
            items.extend(closed.batch);
            if items.last().is_some_and(Result::is_err) { break; }
        }
        live.rates.take(now,items.len());
        if items.last().is_some_and(Result::is_err) || (live.open.is_empty() && live.output.is_empty()) { self.gate.end(g, None); }
        else { self.gate.exit(live,None); }
        Poll::Ready(items)
    }

    /// Poll one batch and sample the drain interval on successful handoff.
    pub fn next(&self, now_ns: u64) -> Poll<Option<Result<Batch<K>, Failure<K>>>> {
        self.take(1,now_ns).map(|mut v| v.pop())
    }

    pub fn drain(&self, now_ns: u64) -> Poll<Vec<Result<Batch<K>, Failure<K>>>> {
        self.take(usize::MAX,now_ns)
    }
}
