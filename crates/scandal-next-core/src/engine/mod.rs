//! A lease owns an open interval until it publishes its work or ends the scan.
mod io;
mod region;
mod schedule;
mod lease;
mod issue;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;
use std::panic::{catch_unwind, AssertUnwindSafe};

#[cfg(all(loom, feature = "loom"))]
use loom::sync::{Mutex as GateMutex, MutexGuard as GateGuard};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Mutex as GateMutex, MutexGuard as GateGuard};

use crate::{Budget, Counted, ScanId, Link, Teller, Who};
use crate::event::EventCount;
use crate::seam::{Batch, Buffer, Failure, Frontier, Key, Kinds, Region, Span};

pub use schedule::{Turned, Worker};
use io::Io;
use lease::Lease;
use region::{Entry, Job};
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

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().counted().unwrap_or_else(|e| e.into_inner())
}

/// Shared by slices of a single landing, or the maker and all queued emits.
/// The last engine reference gives back the whole allocation.
struct Charge(Budget, usize);

impl Drop for Charge {
    fn drop(&mut self) {
        if self.1 == 0 { return; }
        let mut bank = lock(&self.0);
        bank.give(self.1,&mut vec![]);
        let grants = bank.grants();
        drop(bank);
        grants.send();
    }
}

struct Closed<K: Kinds> {
    end: u64,
    batch: Option<Result<Batch<K>,Failure<K>>>,
    _charge: Option<Arc<Charge>>,
    terminal: bool,
}

struct Live<K: Kinds, T> {
    image: Option<Arc<Charge>>,
    open: BTreeMap<u64, u64>,
    fresh: BTreeMap<(u64, u64), Box<Job<K, T>>>,
    parked: Vec<Box<Job<K, T>>>,
    ready: Vec<Box<Job<K, T>>>,
    shared: HashMap<Key<K>, Entry<K>>,
    io: Io<K>,
    closed: BTreeMap<u64, Closed<K>>,
    output: VecDeque<Closed<K>>,
    next: u64,
    issuing: bool,
    next_park: u64,
    rates: Rates,
    packet: usize,
}

impl<K: Kinds, T> Live<K, T> {
    fn insert(&mut self, job: Job<K, T>) {
        let first = job.region.rows.start;
        self.open.insert(first, job.region.rows.end);
        self.fresh.insert((job.rank, first), Box::new(job));
    }

    fn wake(&mut self, changed: std::ops::Range<u64>) {
        // No reverse dependency index. Recheck forward edges at publication.
        let mut i = 0;
        while i < self.parked.len() {
            let job = &self.parked[i];
            let rows = &job.region.rows;
            if rows.start < changed.end && changed.start < rows.end && job.enabled(&self.shared, &self.io) {
                self.ready.push(self.parked.remove(i));
            } else { i += 1; }
        }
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

struct Gate<K: Kinds, T> {
    state: GateMutex<State<K, T>>,
    bank: Budget,
    id: ScanId,
    config: Config,
    events: Arc<EventCount>,
    wakes: AtomicU64,
    recipes: AtomicU64,
    transfers: AtomicU64,
    migrations: AtomicU64,
}

impl<K: Kinds, T> Gate<K, T> {
    fn enter(&self) -> GateGuard<'_, State<K, T>> {
        self.state.lock().counted().unwrap_or_else(|e| e.into_inner())
    }

    fn signal(&self) { self.events.signal(); }

    fn charge(&self, bytes: usize) -> Option<Arc<Charge>> {
        if bytes == 0 { return None; }
        if !lock(&self.bank).account(self.id).draw(bytes,true,Who(0)) { return None; }
        Some(Arc::new(Charge(self.bank.clone(),bytes)))
    }

    fn end(&self, mut guard: GateGuard<'_, State<K, T>>, reason: Option<Failure<K>>) {
        if matches!(*guard, State::End(_)) { return; }
        let old = std::mem::replace(&mut *guard, State::End(reason));
        let grants = {
            let mut bank = lock(&self.bank);
            bank.account(self.id).end(&mut vec![]);
            bank.grants()
        };
        self.events.end();
        drop(guard);
        drop(old);
        grants.send();
    }
}

type Resident<K> = dyn Fn(&Span) -> Option<<K as Kinds>::Bytes> + Send + Sync;
pub struct Scan<K: Kinds, F: Frontier<K>> {
    frontier: F,
    gate: Arc<Gate<K, F::Facts>>,
    grain: u64,
    division: Option<fn(&F,&Region,&F::Facts) -> Option<(u64,u64)>>,
    resident: Option<Box<Resident<K>>>,
    image: Option<std::sync::Weak<Charge>>,
}

impl<K: Kinds, F: Frontier<K>> Drop for Scan<K, F> {
    fn drop(&mut self) { self.cancel(Failure::Lost(0..0)); }
}

impl<K: Kinds, F: Frontier<K>> Scan<K, F> {
    pub fn open(frontier: F, bank: Budget, config: Config) -> Self {
        assert!((1..=64).contains(&config.workers));
        let root = catch_unwind(AssertUnwindSafe(|| {
            let (rows, facts) = frontier.open();
            let mut job = Job::new(rows, facts);
            if !config.ordered && !job.region.rows.is_empty() {
                job.rank = frontier.rank(&job.region, &job.facts);
            }
            job
        }));
        let state = match root {
            Err(_) => State::End(Some(Failure::Lost(0..0))),
            Ok(root) if root.region.rows.is_empty() => State::End(None),
            Ok(root) => {
                let mut live = Live {
                    image: None, open: BTreeMap::new(), fresh: BTreeMap::new(), parked: vec![], ready: vec![],
                    shared: HashMap::new(), io: Io::default(), closed: BTreeMap::new(), output: VecDeque::new(),
                    next: root.region.rows.start, issuing: false, next_park: 0, rates: Rates::new(&config),
                    packet: if config.ordered { (1_000_000 / config.batch_ns.max(1)).max(1) as usize } else { 1 },
                };
                live.insert(root);
                State::Live(Box::new(live))
            }
        };
        let (id,events) = {
            let mut b = lock(&bank);
            let id = b.open();
            let events = b.sleep(id);
            if matches!(state, State::End(_)) { b.account(id).end(&mut vec![]); }
            (id,events)
        };
        let gate = Arc::new(Gate {
            state: GateMutex::new(state), bank, config, id, events, wakes: 0.into(),
            recipes: 0.into(), transfers: 0.into(), migrations: 0.into(),
        });
        Self { frontier, gate, grain: 0, division: None, resident: None, image: None }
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
        if cost <= 1_000_000 { return None; }
        let mut state = self.gate.enter();
        let State::Live(live) = &mut *state else { return None; };
        let busy = live.io.owners.count_ones() as usize + live.fresh.len() + live.ready.len();
        (busy < self.gate.config.workers && live.open.len() < 2*self.gate.config.workers).then_some(at)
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

    fn resident_charge(&self, span: &Span) -> Option<Arc<Charge>> {
        match &self.image {
            Some(charge) => charge.upgrade(),
            None => self.gate.charge(span.len() as usize),
        }
    }

    fn hit(&self, span: &Span) -> Option<K::Bytes> {
        if span.is_empty() { return Some(K::Bytes::empty()); }
        let bytes = self.resident.as_ref()?(span)?;
        assert_eq!(bytes.len() as u64, span.len());
        Some(bytes)
    }

    /// Register once, before starting workers that share a bank. A grant
    /// on another scan tells this host to drain its own selected permits.
    pub fn on_grant(&self, notify: impl Fn() + Send + Sync + 'static) {
        lock(&self.gate.bank).on_grant(self.gate.id,Arc::new(notify));
    }

    pub fn cancel(&self, e: Failure<K>) { self.gate.end(self.gate.enter(), Some(e)); }
    pub fn ended(&self) -> bool { matches!(*self.gate.enter(), State::End(_)) }
    pub fn released(&self) -> bool { self.ended() && Arc::strong_count(&self.gate) == 1 }
    pub fn recipes(&self) -> u64 { self.gate.recipes.load(Relaxed) }
    pub fn transfers(&self) -> u64 { self.gate.transfers.load(Relaxed) }
    pub fn migrations(&self) -> u64 { self.gate.migrations.load(Relaxed) }
    pub fn landing_wakes(&self) -> u64 { self.gate.wakes.load(Relaxed) }
    pub fn events(&self) -> &EventCount { &self.gate.events }

    fn take(&self, limit: usize, now: Option<u64>) -> Poll<Vec<Result<Batch<K>, Failure<K>>>> {
        let mut charges = vec![];
        let mut g = self.gate.enter();
        let live = match &mut *g {
            State::Live(live) => live,
            State::End(reason) => return Poll::Ready(reason.take().map(Err).into_iter().collect()),
        };
        if live.output.is_empty() { return Poll::Pending; }
        let mut items = Vec::new();
        let mut terminal = false;
        while items.len() < limit && let Some(closed) = live.output.pop_front() {
            charges.extend(closed._charge);
            items.extend(closed.batch);
            if closed.terminal { terminal = true; break; }
        }
        if let Some(t) = now { live.rates.take(t,items.len()); }
        if terminal || (live.open.is_empty() && live.output.is_empty()) { self.gate.end(g, None); }
        else { self.gate.signal(); }
        Poll::Ready(items)
    }

    pub fn next(&self) -> Poll<Option<Result<Batch<K>, Failure<K>>>> {
        self.take(1,None).map(|mut v| v.pop())
    }

    pub fn drain(&self, now_ns: u64) -> Poll<Vec<Result<Batch<K>, Failure<K>>>> {
        self.take(usize::MAX,Some(now_ns))
    }
}
