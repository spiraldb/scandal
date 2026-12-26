//! A region owns its layout and all private results. On a cut it can
//! share a declaration, but it cannot convert a private one into shared.
#[path="drive.rs"] mod drive;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use crate::seam::{Failure, Frontier, Inputs, Key, Kinds,
    Region, Scope, Source, Step, Value, Standing, Standings, File, Span};
use smallvec::SmallVec;

use super::{Scan, Io, Charge, Position};
use super::io::{Edge, Pins};

type Id = (u16, u32);
type Answer<K> = Result<Value, Failure<K>>;
type Edges<K> = SmallVec<[Edge<K>; 1]>;

pub(super) struct Entry<K: Kinds> {
    pub cover: Range<u64>,
    pub cell: Arc<Shared<K>>,
    pub making: bool,
    pub waiters: Vec<Position>,
    pub pins: Pins,
}

pub(super) struct Shared<K: Kinds> {
    pub key: Key<K>,
    slot: Slot<K>,
}

struct Slot<K: Kinds> {
    under: K::Selection,
    result: OnceLock<Answer<K>>,
    bytes: Edges<K>,
    more: OnceLock<Box<More<K>>>,
    charge: OnceLock<Arc<Charge<K>>>,
}

impl<K: Kinds> Slot<K> {
    fn new(under: K::Selection, bytes: Edges<K>) -> Self {
        Self { under, bytes, result: OnceLock::new(), more: OnceLock::new(), charge: OnceLock::new() }
    }

    fn edges(&self) -> impl Iterator<Item=&Edge<K>> {
        let more = std::iter::successors(self.more.get(), |m| m.next.get());
        self.bytes.iter().chain(more.flat_map(|m| &m.edges))
    }
    fn extend(&self, edges: Edges<K>) {
        let mut tail = &self.more;
        while let Some(m) = tail.get() { tail = &m.next; }
        assert!(tail.set(Box::new(More { edges, next: OnceLock::new() })).is_ok());
    }
}

struct More<K: Kinds> {
    edges: Edges<K>,
    next: OnceLock<Box<More<K>>>,
}

struct Block<K: Kinds, S> {
    scope: Scope<K>,
    slots: Vec<S>,
}

enum Binding<K: Kinds> {
    Private(Block<K, Option<Slot<K>>>),
    Public(Arc<Block<K, OnceLock<Arc<Shared<K>>>>>),
}

impl<K: Kinds> Binding<K> {
    fn scope(&self) -> &Scope<K> {
        match self { Self::Private(b) => &b.scope, Self::Public(b) => &b.scope }
    }

    fn get(&self, i: u32) -> Option<(&Slot<K>, Option<&Shared<K>>)> {
        match self {
            Self::Private(b) => Some((b.slots.get(i as usize)?.as_ref()?, None)),
            Self::Public(b) => {
                let cell = b.slots.get(i as usize)?.get()?;
                let layout = b.scope.layout();
                let shared = !layout.sealed() || layout.get(i)?.aliased;
                Some((&cell.slot, shared.then_some(cell)))
            }
        }
    }
}

pub(super) struct Job<K: Kinds, T> {
    pub region: Region,
    pub facts: T,
    scopes: Vec<Binding<K>>,
    files: OnceLock<HashMap<Source, File>>,
    waiting: Vec<Id>,
    sealed: bool,
    pub pins: Pins,
    pub rank: u64,
    pub reads: SmallVec<[(bool,Span);2]>,
    pub last: Option<usize>,
    fresh: bool,
}

impl<K: Kinds, T> Job<K, T> {
    pub fn new(rows: Range<u64>, facts: T) -> Self {
        Self { reads: SmallVec::new(), rank: rows.start, last: None, region: Region { rows }, facts, scopes: vec![], files: OnceLock::new(), waiting: vec![],
               sealed: false, pins: Pins::default(), fresh: true }
    }

    pub fn pos(&self) -> Position { (self.rank,self.region.rows.start) }

    pub fn shared(&self) -> bool { self.scopes.iter().any(|b| matches!(b,Binding::Public(_))) }

    fn binding(&self, at: u16) -> &Binding<K> {
        self.scopes.iter().find(|b| b.scope().layout().at() == at).expect("missing scope")
    }

    fn slot(&self, id: Id) -> &Slot<K> { self.binding(id.0).get(id.1).expect("unasked slot").0 }

    fn runnable(&self, id: Id) -> bool {
        let binding = self.binding(id.0);
        let (slot, _) = binding.get(id.1).unwrap();
        if slot.result.get().is_some() { return true; }

        let spec = binding.scope().layout().get(id.1).unwrap();
        let mut ready = true;
        for input in spec.inputs {
            match self.slot((input.scope, input.slot)).result.get() {
                None => ready = false,
                Some(Err(_)) if input.required => return true,
                _ => {}
            }
        }
        ready && slot.edges().all(Edge::ready)
    }

    pub fn enabled(&self, shared: &HashMap<Key<K>,Entry<K>>, io: &Io<K>) -> bool {
        let mut enabled = self.fresh;
        for &id in &self.waiting {
            let (slot,cell) = self.binding(id.0).get(id.1).unwrap();
            if cell.is_some_and(|c| shared[&c.key].making) { continue; }
            // All bytes of this slot are prerequisites. The extent
            // waiters cover the suffix even if it lands out of order.
            for edge in slot.edges() {
                if !io.resolve(edge) { break; }
            }
            enabled |= self.runnable(id);
        }
        enabled
    }

    /// A private, entirely blocked first ask can travel with other unopened
    /// asks in the same lease. Acceptance and pinning are one transaction.
    pub fn bind_wait(&mut self, io: &mut Io<K>) {
        if self.shared() || !self.pins.is_empty() { return; }
        let Some(files) = self.files.get() else { return };
        let mut pins = vec![];
        for &id in &self.waiting {
            for edge in self.slot(id).edges() { io.pin(edge,files,&mut pins); }
        }
        self.pins = pins;
    }

    // Resolve against live extent state on each registration, including
    // More. A shared maker can publish even without a device landing.
    pub fn watch(&mut self, io: &mut Io<K>, shared: &mut HashMap<Key<K>,Entry<K>>, add: bool) {
        let pos = self.pos();
        let mut reads = std::mem::take(&mut self.reads);
        reads.clear();
        for &id in &self.waiting {
            let b = self.binding(id.0);
            let (slot,cell) = b.get(id.1).unwrap();
            if let Some(c) = cell {
                let users = &mut shared.get_mut(&c.key).unwrap().waiters;
                if add { users.push(pos); } else { users.retain(|p| *p != pos); }
            }
            for edge in slot.edges() {
                let Edge::Device(span,parts) = edge else { continue };
                if parts.get().is_some() { continue; }
                let evidence = b.scope().layout().get(id.1).unwrap().evidence;
                for (&(_,at),e) in io.spans.range_mut((span.source,span.bytes.start)..(span.source,span.bytes.end)) {
                    if !add { e.users.retain(|p| *p != pos); continue; }
                    if matches!(e.status,super::io::Status::Known(_)) { continue; }
                    e.users.push(pos);
                    if matches!(e.status,super::io::Status::Missing(_)) {
                        reads.push((evidence,Span::new(span.source,at..e.end)));
                    }
                }
            }
        }
        reads.sort_unstable_by_key(|(optional,s)| std::cmp::Reverse((*optional,s.source,s.bytes.start)));
        self.reads = reads;
    }

    fn enter(&mut self, scope: Scope<K>) -> bool {
        self.files.take();
        let layout = scope.layout();
        assert!(!self.scopes.iter().any(|b| b.scope().layout().at() == layout.at()));
        let rows = &self.region.rows;
        assert!(rows.start <= layout.rows().start && layout.rows().end <= rows.end);
        self.sealed |= layout.sealed();
        let private = layout.sealed() && (0..layout.len() as u32).all(|i| {
            !layout.get(i).unwrap().aliased
        });
        let len = layout.len();
        self.scopes.push(if private {
            Binding::Private(Block { scope, slots: (0..len).map(|_| None).collect() })
        } else {
            Binding::Public(Arc::new(Block { scope, slots: (0..len).map(|_| OnceLock::new()).collect() }))
        });
        private
    }

    fn divisible(self) -> Result<Divisible<K,T>,Failure<K>> {
        if self.sealed { return Err(Failure::Stuck(self.region.rows,"cut after seal")); }
        Ok(Divisible(self))
    }

    fn names(scopes: &[Binding<K>]) -> HashMap<Source, File> {
        scopes.iter().flat_map(|b| b.scope().layout().sources()).map(|(s, n)| (s, n.into())).collect()
    }

    fn make(&self, id: Id, now: &dyn Fn() -> u64, scratch: &mut K::Scratch) -> (Result<Step, Failure<K>>, u64, bool) {
        let binding = self.binding(id.0);
        let slot = self.slot(id);
        let spec = binding.scope().layout().get(id.1).unwrap();
        let start = now();
        let mut called = false;
        let result = (|| {
            let mut values = SmallVec::<[_; 8]>::new();
            for input in spec.inputs {
                let result = self.slot((input.scope, input.slot)).result.get();
                if let Some(Err(e)) = result && input.required { return Err(e.clone()); }
                // A still absent input is legal only on the short-circuit
                // path to a later required error. No recipe then runs.
                values.push(result.and_then(|r| r.as_ref().ok()));
            }
            let mut bytes = SmallVec::<[_; 2]>::new();
            for edge in slot.edges() { bytes.push(edge.bytes()?); }
            let args = Inputs { scratch, rows: spec.rows.clone(), under: &slot.under, values: &values, bytes: &bytes };
            called = true;
            binding.scope().run(id.1, args).map_err(Failure::Format)
        })();
        (result, now().saturating_sub(start), called)
    }
}

struct Divisible<K: Kinds,T>(Job<K,T>);

impl<K: Kinds,T> Divisible<K,T> {
    fn split(self, at: u64, f: &impl Frontier<K, Facts=T>) -> [Job<K,T>; 2] {
        let parent = self.0;
        let rows = &parent.region.rows;
        assert!(rows.start < at && at < rows.end);
        let (l, r) = f.split(&parent.region, parent.facts, at);
        let child = |rows: Range<u64>, facts| {
            let mut job = Job::new(rows, facts);
            for b in &parent.scopes {
                let Binding::Public(block) = b else { panic!("cut after seal") };
                let reach = block.scope.layout().rows();
                if reach.start < job.region.rows.end && job.region.rows.start < reach.end {
                    job.scopes.push(Binding::Public(block.clone()));
                }
            }
            job.waiting.extend(parent.waiting.iter().copied().filter(|id|
                job.scopes.iter().any(|b| b.scope().layout().at() == id.0)));
            job
        };
        [child(rows.start..at, l), child(at..rows.end, r)]
    }
}

impl<K: Kinds, F: Frontier<K>> Scan<K, F> {
    pub(super) fn rank(&self, job: &mut Job<K, F::Facts>) {
        if !self.gate.config.ordered { job.rank = self.frontier.rank(&job.region, &job.facts); }
    }
}

struct Prices<'a,K: Kinds,F: Frontier<K>> {
    scan: &'a Scan<K,F>,
    scopes: &'a [Binding<K>],
    snapshot: std::cell::OnceCell<(crate::Estimate,Vec<Span>)>,
}

impl<K: Kinds,F: Frontier<K>> Prices<'_,K,F> {
    fn snapshot(&self) -> &(crate::Estimate,Vec<Span>) {
        self.snapshot.get_or_init(|| {
            let mut link = self.scan.gate.config.link.estimate();
            if link.bytes_per_s == 0 { link.bytes_per_s = 3_000_000_000; }
            let g = self.scan.gate.enter();
            if let super::State::Live(live) = &*g {
                link.latency_ns = link.latency_ns.saturating_sub(live.rates.cover(live.ready.len(),self.scan.gate.config.workers));
                let mut spans = live.io.cover();
                drop(g);
                for b in self.scopes {
                    for i in 0..b.scope().layout().len() {
                        if let Some((slot,_)) = b.get(i as u32) {
                            for edge in slot.edges() {
                                if let Edge::Hit(span,..) = edge { spans.push(span.clone()); }
                            }
                        }
                    }
                }
                spans.sort_unstable_by_key(|s| (s.source,s.bytes.start));
                let mut held: Vec<Span> = vec![];
                for span in spans {
                    if let Some(h) = held.last_mut() && h.source == span.source && h.bytes.end >= span.bytes.start {
                        h.bytes.end = h.bytes.end.max(span.bytes.end);
                    } else { held.push(span); }
                }
                (link,held)
            } else { (link,vec![]) }
        })
    }
}

impl<K: Kinds,F: Frontier<K>> Standings for Prices<'_,K,F> {
    fn pressure(&self) -> usize { self.scan.gate.pressure.load(std::sync::atomic::Ordering::Relaxed) as usize }

    fn division_cost(&self) -> Option<u64> { self.scan.division_cost() }

    fn standing(&self, at: u16, slot: u32) -> Option<Standing> {
        let b = self.scopes.iter().find(|b| b.scope().layout().at() == at)?;
        b.scope().layout().get(slot)?;
        Some(match b.get(slot) {
            None => Standing::Unasked,
            Some((s,_)) if s.result.get().is_some() => Standing::Made,
            _ => Standing::Asked,
        })
    }
    fn link(&self) -> crate::Estimate { self.snapshot().0 }
    fn cost(&self, asks: &[Span]) -> i128 {
        let held = &self.snapshot().1;
        let mut asks = asks.to_vec();
        asks.sort_unstable_by_key(|s| (s.source,s.bytes.start));
        let mut cost = 0;
        for group in asks.chunk_by(|a,b| a.source == b.source) {
            let mut end = 0;
            for span in group {
                if self.scan.hit(span).is_some() { continue; }
                let start = end.max(span.bytes.start);
                end = end.max(span.bytes.end);
                if start >= end { continue; }
                cost += i128::from(end-start);
                let first = held.partition_point(|h| h.source < span.source ||
                    (h.source == span.source && h.bytes.end <= start));
                for h in &held[first..] {
                    if h.source != span.source || h.bytes.start >= end { break; }
                    cost -= i128::from(end.min(h.bytes.end)-start.max(h.bytes.start));
                }
            }
        }
        cost
    }
}
