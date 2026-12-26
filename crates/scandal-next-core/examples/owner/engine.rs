//! Prototype required by core-owner.md. All shared publications go through
//! one Live borrow. The only I/O the host receives is a committed read.
#[path="io.rs"] mod io;
#[path="region.rs"] mod region;
#[path="schedule.rs"] mod schedule;
#[path="lease.rs"] mod lease;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::{Acquire, Release, Relaxed}};
use std::sync::{Arc, Mutex, MutexGuard};
#[cfg(test)]
use std::task::Poll;

#[cfg(all(loom, feature = "loom"))]
use loom::sync::{Mutex as GateMutex, MutexGuard as GateGuard};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Mutex as GateMutex, MutexGuard as GateGuard};

use scandal_next_core::Config;
use scandal_next_core::event::EventCount;
use scandal_next_core::seam::{Batch, Buffer, Failure, Frontier, Key, Kinds, Span};

pub use io::Read;
pub use schedule::{Turned, Worker};
use io::{Io, Route};
use lease::Lease;
use region::{Entry, Job};
use schedule::Rates;

#[cfg(feature="counts")]
thread_local! { static LOCKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }

pub fn locks() -> u64 {
    #[cfg(feature="counts")]
    return LOCKS.get();
    #[cfg(not(feature="counts"))]
    0
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    #[cfg(feature="counts")]
    LOCKS.update(|n| n+1);
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// A single device and memory account. A flight owns both until settlement.
pub struct Bank {
    memory: usize,
    drawn: usize,
    slots: usize,
    taken: usize,
}

impl Bank {
    pub fn new(memory: usize, slots: usize) -> Self {
        assert!(slots > 0);
        Self { memory, drawn: 0, slots, taken: 0 }
    }
    pub fn taken(&self) -> usize { self.taken }
    pub fn drawn(&self) -> usize { self.drawn }
    fn draw(&mut self, n: usize, head: bool) -> bool {
        if !head && self.memory.saturating_sub(self.drawn) < n { return false; }
        self.drawn += n;
        true
    }
}

struct Closed<K: Kinds> {
    end: u64,
    batch: Option<Batch<K>>,
    weight: usize,
}

struct Live<K: Kinds, T> {
    open: BTreeMap<u64, u64>,
    fresh: BTreeMap<(u64, u64), Box<Job<K, T>>>,
    parked: Vec<Box<Job<K, T>>>,
    ready: Vec<Box<Job<K, T>>>,
    shared: HashMap<Key<K>, Entry<K>>,
    io: Io<K>,
    closed: BTreeMap<u64, Closed<K>>,
    output: VecDeque<Closed<K>>,
    next: u64,
    held: usize,
    rates: Rates,
    packet: usize,
}

impl<K: Kinds, T> Live<K, T> {
    fn insert(&mut self, job: Job<K, T>) {
        let first = job.region.rows.start;
        self.open.insert(first, job.region.rows.end);
        self.fresh.insert((job.rank, first), Box::new(job));
    }

    fn head(&self) -> u64 { *self.open.first_key_value().unwrap().0 }

    fn wake(&mut self, changed: std::ops::Range<u64>) {
        // No reverse dependency index. Recheck forward edges at publication.
        let mut i = 0;
        while i < self.parked.len() {
            let job = &self.parked[i];
            let rows = &job.region.rows;
            if rows.start < changed.end && changed.start < rows.end && job.enabled() {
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
    bank: Arc<Mutex<Bank>>,
    config: Config,
    events: EventCount,
    wakes: AtomicU64,
    stopped: AtomicBool,
    deliverable: AtomicBool,
    recipes: AtomicU64,
    transfers: AtomicU64,
    migrations: AtomicU64,
}

impl<K: Kinds, T> Gate<K, T> {
    fn enter(&self) -> GateGuard<'_, State<K, T>> {
        #[cfg(feature="counts")]
        LOCKS.update(|n| n+1);
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn stopped(&self) -> bool { self.stopped.load(Acquire) }

    fn signal(&self) {
        if let Some(id) = self.events.notify() { self.wakes.fetch_or(1 << id, Release); }
    }

    fn publish(&self) {
        if let State::Live(live) = &mut *self.enter() {
            live.wake(0..u64::MAX);
            self.signal();
        }
    }

    // Detach the whole scan at once. In-flight reservations belong to the
    // device. Everything else leaves with Live, including withheld output.
    fn end(&self, mut guard: GateGuard<'_, State<K, T>>, reason: Option<Failure<K>>) {
        if matches!(*guard, State::End(_)) { return; }
        let State::Live(old) = std::mem::replace(&mut *guard, State::End(reason)) else { unreachable!() };
        self.stopped.store(true, Release);
        lock(&self.bank).drawn -= old.io.retained() + old.held;
        self.wakes.fetch_or(self.events.notify_all().0, Release);
        drop(guard);
        drop(old);
    }
}

pub struct Scan<K: Kinds, F: Frontier<K>> {
    frontier: F,
    gate: Arc<Gate<K, F::Facts>>,
    origin: Arc<dyn Route<K>>,
    grain: u64,
    resident: Option<fn(&Span) -> K::Bytes>,
}

impl<K: Kinds, F: Frontier<K>> Drop for Scan<K, F> {
    fn drop(&mut self) {
        if !self.gate.stopped() {
            self.gate.end(self.gate.enter(), Some(Failure::Lost(0..0)));
        }
    }
}

impl<K: Kinds, F: Frontier<K>> Scan<K, F> {
    pub fn open(frontier: F, bank: Arc<Mutex<Bank>>, config: Config) -> Self where F::Facts: 'static {
        let (rows, facts) = frontier.open();
        assert!((1..=64).contains(&config.workers));
        let mut live = Live {
            open: BTreeMap::new(), fresh: BTreeMap::new(), parked: vec![], ready: vec![],
            shared: HashMap::new(), io: Io::default(), closed: BTreeMap::new(), output: VecDeque::new(),
            next: rows.start, held: 0, rates: Rates::new(&config), packet: 1,
        };
        let empty = rows.is_empty();
        if !empty {
            let mut root = Job::new(rows, facts);
            if !config.ordered { root.rank = frontier.rank(&root.region, &root.facts); }
            live.insert(root);
        }
        let state = if empty { State::End(None) } else { State::Live(Box::new(live)) };
        let gate = Arc::new(Gate {
            state: GateMutex::new(state), bank, config, events: EventCount::default(), wakes: 0.into(),
            stopped: empty.into(), deliverable: false.into(), recipes: 0.into(), transfers: 0.into(), migrations: 0.into(),
        });
        Self { frontier, origin: gate.clone(), gate, grain: 0, resident: None }
    }

    /// Engine proof of a regular tiling with unique local declarations
    /// and no cuts below one tile. Unknown layouts stay shareable.
    pub fn with_grain(mut self, rows: u64) -> Self {
        self.grain = rows;
        self
    }

    /// A host-owned immutable image, charged once, wholly resident for this scan.
    pub fn resident(mut self, image: fn(&Span) -> K::Bytes, bytes: usize) -> Self {
        if let State::Live(live) = &mut *self.gate.enter() {
            assert!(lock(&self.gate.bank).draw(bytes, false));
            live.held += bytes;
            if self.gate.config.ordered {
                live.packet = (1_000_000 / self.gate.config.batch_ns.max(1)).max(1) as usize;
            }
        }
        self.resident = Some(image);
        self
    }

    fn hit(&self, span: &Span) -> Option<K::Bytes> {
        if span.is_empty() { return Some(K::Bytes::empty()); }
        self.resident.map(|f| {
            let bytes = f(span);
            assert_eq!(bytes.len() as u64, span.len());
            bytes
        })
    }

    pub fn cancel(&self, e: Failure<K>) { self.gate.end(self.gate.enter(), Some(e)); }
    pub fn ended(&self) -> bool { self.gate.stopped() }
    pub fn recipes(&self) -> u64 { self.gate.recipes.load(Relaxed) }
    pub fn transfers(&self) -> u64 { self.gate.transfers.load(Relaxed) }
    pub fn migrations(&self) -> u64 { self.gate.migrations.load(Relaxed) }
    pub fn wakes(&self) -> u64 { self.gate.wakes.swap(0, Acquire) }

    // Transfer one complete ordered prefix to the host per section.
    pub fn drain(&self) -> impl Iterator<Item = Result<Batch<K>, Failure<K>>> {
        let mut out = VecDeque::new();
        let mut error = None;
        if self.gate.deliverable.load(Acquire) || self.ended() {
            let mut g = self.gate.enter();
            match &mut *g {
                State::End(reason) => error = reason.take(),
                State::Live(live) => {
                    out = std::mem::take(&mut live.output);
                    self.gate.deliverable.store(false, Release);
                    let refund: usize = out.iter().map(|c| c.weight).sum();
                    if refund != 0 {
                        live.held -= refund;
                        lock(&self.gate.bank).drawn -= refund;
                    }
                    if live.open.is_empty() { self.gate.end(g, None); }
                    else if !out.is_empty() { self.gate.signal(); }
                }
            }
        }
        out.into_iter().filter_map(|c| c.batch.map(Ok)).chain(error.map(Err))
    }

    #[cfg(test)]
    pub fn next(&self) -> Poll<Option<Result<Batch<K>, Failure<K>>>> {
        if !self.gate.deliverable.load(Acquire) && !self.ended() { return Poll::Pending; }
        let mut g = self.gate.enter();
        let live = match &mut *g {
            State::Live(live) => live,
            State::End(reason) => return Poll::Ready(reason.take().map(Err)),
        };
        let Some(out) = live.output.pop_front() else { return Poll::Pending };
        if live.output.is_empty() { self.gate.deliverable.store(false, Release); }
        if out.weight != 0 {
            lock(&self.gate.bank).drawn -= out.weight;
            live.held -= out.weight;
        }
        if live.open.is_empty() && live.output.is_empty() { self.gate.end(g, None); }
        else { self.gate.signal(); }
        Poll::Ready(out.batch.map(Ok))
    }
}
