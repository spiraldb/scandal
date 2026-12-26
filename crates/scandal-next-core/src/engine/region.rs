//! A region owns its layout and all private results. On a cut it can
//! share a declaration, but it cannot convert a private one into shared.
#[path="drive.rs"] mod drive;
#[path="prices.rs"] mod prices;
use prices::Prices;
use std::collections::HashMap;
use rustc_hash::FxHashMap;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use crate::seam::{Failure, Frontier, Input, Inputs, Key, Kinds,
    Region, Scope, Source, Step, Value, File, Span};
use smallvec::SmallVec;

use super::{Scan, Io, Charge, Position};
use super::io::{Edge, Pins, Status};
use super::issue::Class;

type Id = (u16, u32);
type Answer<K> = Result<(Value,Option<Arc<Charge<K>>>), Box<Failure<K>>>;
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
    edges: Edges<K>,
}

enum ResultSlot<K: Kinds> {
    Private(Option<Answer<K>>),
    Shared(OnceLock<Answer<K>>),
}

impl<K: Kinds> ResultSlot<K> {
    #[inline]
    fn get(&self) -> Option<&Answer<K>> {
        match self {
            Self::Private(value) => value.as_ref(),
            Self::Shared(value) => value.get(),
        }
    }
}

struct Slot<K: Kinds> {
    under: K::Selection,
    result: ResultSlot<K>,
    bytes: Range<u32>,
    more: OnceLock<Box<More<K>>>,
}

impl<K: Kinds> Slot<K> {
    fn new(under: K::Selection, bytes: Range<usize>, result: ResultSlot<K>) -> Self {
        let bytes = u32::try_from(bytes.start).unwrap()..u32::try_from(bytes.end).unwrap();
        Self { under, bytes, result, more: OnceLock::new() }
    }

    fn range(&self) -> Range<usize> {
        self.bytes.start as usize..self.bytes.end as usize
    }

    #[inline]
    fn edges<'a>(&'a self, initial: &'a [Edge<K>]) -> impl Iterator<Item=&'a Edge<K>> {
        let more = std::iter::successors(self.more.get(), |m| m.next.get());
        initial.iter().chain(more.flat_map(|m| &m.edges))
    }
    // Gather dependencies once. A missing input must not hide a
    // required error later in the list. Aliases inherit the input charge.
    #[inline]
    fn make<'a>(&self, i: u32, scope: &Scope<K>, spec: crate::seam::Slot<'_>, initial: &[Edge<K>],
                input: impl Fn(&Input) -> &'a Slot<K>, now: &dyn Fn() -> u64,
                scratch: &mut K::Scratch, calls: &mut u64, ns: &mut u64, alias: &mut (Option<Arc<Charge<K>>>,Vec<Arc<Charge<K>>>)) -> Option<Result<Step,Box<Failure<K>>>> {
        let mut inline = [None; 4];
        let mut extra;
        let values = if spec.inputs.len() <= inline.len() {
            &mut inline[..spec.inputs.len()]
        } else {
            extra = vec![None; spec.inputs.len()];
            &mut extra[..]
        };
        let mut missing = false;
        let mut weighted = false;
        for (arg,value) in spec.inputs.iter().zip(values.iter_mut()) {
            let slot = input(arg);
            let result = slot.result.get();
            if let Some(Err(e)) = result && arg.required { return Some(Err(e.clone())); }
            missing |= result.is_none();
            if let Some(Ok((v,charge))) = result {
                weighted |= charge.is_some();
                *value = Some(v);
            }
        }
        if missing { return None; }
        let mut bytes = SmallVec::<[_;1]>::new();
        if !self.bytes.is_empty() || self.more.get().is_some() {
            if !self.edges(initial).all(Edge::ready) { return None; }
            for edge in self.edges(initial) {
                match edge.bytes() {
                    Ok(b) => bytes.push(b),
                    Err(e) => return Some(Err(Box::new(e))),
                }
            }
        }
        let args = Inputs { scratch, rows: spec.rows.clone(), under: &self.under, values, bytes: &bytes };
        let start = now();
        let result = scope.run(i,args);
        *ns += now().saturating_sub(start);
        *calls += 1;
        if weighted && let Ok(Step::Ready(value,_)) = &result {
            for (arg,v) in spec.inputs.iter().zip(values.iter()) {
                if v.is_some_and(|v| v.same_allocation(value))
                    && let Some(Ok((_,Some(charge)))) = input(arg).result.get() {
                    alias.0 = Some(charge.clone());
                    break;
                }
            }
            if alias.0.is_none() && spec.work == crate::seam::Work::Emit {
                K::retained(value,values,&mut |i| {
                    if let Some(Ok((_,Some(c)))) = input(&spec.inputs[i]).result.get() { alias.1.push(c.clone()); }
                });
            }
        }
        Some(result.map_err(|e| Box::new(Failure::Format(e))))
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
    edges: Vec<Edge<K>>,
}

enum Binding<K: Kinds> {
    Private(Block<K, Option<Slot<K>>>),
    Public(Arc<Block<K, OnceLock<Arc<Shared<K>>>>>),
}

impl<K: Kinds> Binding<K> {
    #[inline]
    fn scope(&self) -> &Scope<K> {
        match self { Self::Private(b) => &b.scope, Self::Public(b) => &b.scope }
    }

    #[inline]
    fn get(&self, i: u32) -> Option<(&Slot<K>, Option<&Shared<K>>, &[Edge<K>])> {
        match self {
            Self::Private(b) => {
                let slot = b.slots.get(i as usize)?.as_ref()?;
                Some((slot,None,&b.edges[slot.range()]))
            }
            Self::Public(b) => {
                let cell = b.slots.get(i as usize)?.get()?;
                let layout = b.scope.layout();
                let shared = !layout.sealed() || layout.get(i)?.aliased;
                Some((&cell.slot, shared.then_some(cell),&cell.edges))
            }
        }
    }
}

pub(super) struct Job<K: Kinds, T> {
    pub region: Region,
    pub facts: T,
    scopes: Vec<Binding<K>>,
    files: OnceLock<Arc<FxHashMap<Source, File>>>,
    waiting: Vec<Id>,
    sealed: bool,
    pub pins: Pins,
    pub rank: u64,
    pub reads: SmallVec<[(Class,Span,usize);2]>,
    pub last: Option<usize>,
    fresh: bool,
}

impl<K: Kinds, T> Job<K, T> {
    pub fn new(rows: Range<u64>, facts: T) -> Self {
        Self { reads: SmallVec::new(), rank: rows.start, last: None, region: Region { rows }, facts, scopes: vec![], files: OnceLock::new(), waiting: vec![],
               sealed: false, pins: Pins::default(), fresh: true }
    }

    pub fn pos(&self) -> Position { (self.rank,self.region.rows.start) }

    pub(super) fn awaiting_payload(&self) -> bool {
        self.waiting.iter().rev().any(|&(at,_)| {
            !self.binding(at).scope().layout().structure
        })
    }

    pub fn shared(&self) -> bool { self.scopes.iter().any(|b| matches!(b,Binding::Public(_))) }

    #[inline]
    fn binding(&self, at: u16) -> &Binding<K> {
        if let [only] = self.scopes.as_slice() {
            assert_eq!(only.scope().layout().at(),at);
            return only;
        }
        self.scopes.iter().find(|b| b.scope().layout().at() == at).expect("missing scope")
    }

    #[inline]
    fn slot(&self, id: Id) -> &Slot<K> { self.binding(id.0).get(id.1).expect("unasked slot").0 }

    fn runnable(&self, id: Id) -> bool {
        let binding = self.binding(id.0);
        let (slot, _, initial) = binding.get(id.1).unwrap();
        slot.result.get().is_some() || self.ready(slot,initial,binding.scope().layout().get(id.1).unwrap().inputs)
    }

    #[inline]
    fn ready(&self, slot: &Slot<K>, initial: &[Edge<K>], inputs: &[crate::seam::Input]) -> bool {
        let mut ready = true;
        for input in inputs {
            match self.slot((input.scope, input.slot)).result.get() {
                None => ready = false,
                Some(Err(_)) if input.required => return true,
                _ => {}
            }
        }
        ready && slot.edges(initial).all(Edge::ready)
    }

    pub fn enabled(&self, shared: &HashMap<Key<K>,Entry<K>>, io: &Io<K>) -> bool {
        let mut enabled = self.fresh;
        let private = !self.shared();
        for &id in &self.waiting {
            let (slot,cell,initial) = self.binding(id.0).get(id.1).unwrap();
            if cell.is_some_and(|c| shared[&c.key].making) { continue; }
            // All bytes of this slot are prerequisites. The extent
            // waiters cover the suffix even if it lands out of order.
            // Private input results cannot change during a park. Only
            // a byte dependency can have become runnable since advance.
            if private && slot.bytes.is_empty() && slot.more.get().is_none() { continue; }
            let resolved = slot.edges(initial).all(|edge| io.resolve(edge));
            if !enabled && (resolved || !private) { enabled = self.runnable(id); }
        }
        enabled
    }

    /// A private, entirely blocked first ask can travel with other unopened
    /// asks in the same lease. Acceptance and pinning are one transaction.
    pub fn bind_wait(&mut self, io: &mut Io<K>) {
        if self.shared() || !self.pins.is_empty() { return; }
        let Some(files) = self.files.get() else { return };
        let mut pins = vec![];
        for &(at,i) in &self.waiting {
            let Some(Binding::Private(b)) = self.scopes.iter_mut().find(|b| b.scope().layout().at() == at)
                else { unreachable!() };
            for edge in &mut b.edges[b.slots[i as usize].as_ref().unwrap().range()] { io.pin(edge,files,&mut pins); }
        }
        self.pins = pins;
    }

    // Resolve against live extent state on each registration, including
    // More. A shared maker can publish even without a device landing.
    pub fn watch(&mut self, io: &mut Io<K>, shared: &mut HashMap<Key<K>,Entry<K>>, add: bool) {
        let pos = self.pos();
        let mut reads = std::mem::take(&mut self.reads);
        reads.clear();
        if add { reads.reserve(self.pins.len()); }
        for &id in &self.waiting {
            let b = self.binding(id.0);
            let (slot,cell,initial) = b.get(id.1).unwrap();
            if let Some(c) = cell {
                let users = &mut shared.get_mut(&c.key).unwrap().waiters;
                if add { users.push(pos); } else { users.retain(|p| *p != pos); }
            }
            if slot.bytes.is_empty() && slot.more.get().is_none() { continue; }
            let spec = b.scope().layout().get(id.1).unwrap();
            if add && !spec.ahead.is_empty() && let Some(c) = cell && let Some(files) = self.files.get() {
                let pins = &mut shared.get_mut(&c.key).unwrap().pins;
                for (span,p) in spec.ahead {
                    if !files.contains_key(&span.source) { continue }
                    let index = if pins.contains(span) { io.spans.index_of((span.source,span.bytes.start)) }
                        else { io.hold(span,files,pins,true) };
                    reads.push((Class::Ahead(*p),span.clone(),index));
                }
            }
            for edge in slot.edges(initial) {
                let Edge::Device(span,parts,first) = edge else { continue };
                if parts.get().is_some() { continue; }
                let class = if spec.evidence { Class::Evidence } else { Class::Required };
                let mut at = span.bytes.start;
                let mut index = *first;
                loop {
                    let e = &mut io.spans.entries[index];
                    if !add { e.users.retain(|p| *p != pos); }
                    else if !matches!(e.status,Status::Known(_)) {
                        e.users.push(pos);
                        if matches!(e.status,Status::Missing(_)) {
                            reads.push((class,Span::new(span.source,at..e.end),index));
                        }
                    }
                    at = e.end;
                    if at == span.bytes.end { break; }
                    index = io.spans.index_of((span.source,at));
                }
            }
        }
        // Physical ordering happens once, across the whole issue wave.
        reads.reverse();
        if reads.iter().any(|r| r.0 != Class::Required) { reads.sort_by_key(|r| std::cmp::Reverse(r.0.priority())); }
        self.reads = reads;
    }

    fn enter(&mut self, scope: Scope<K>) -> bool {
        let layout = scope.layout();
        if layout.sources().next().is_some() { self.files.take(); }
        assert!(!self.scopes.iter().any(|b| b.scope().layout().at() == layout.at()));
        let rows = &self.region.rows;
        assert!(rows.start <= layout.rows().start && layout.rows().end <= rows.end);
        self.sealed |= layout.sealed();
        let private = layout.private();
        let len = layout.len();
        self.scopes.push(if private {
            Binding::Private(Block { scope, edges: vec![], slots: (0..len).map(|_| None).collect() })
        } else {
            Binding::Public(Arc::new(Block { scope, edges: vec![], slots: (0..len).map(|_| OnceLock::new()).collect() }))
        });
        private
    }

    fn divisible(self) -> Result<Divisible<K,T>,Failure<K>> {
        if self.sealed { return Err(Failure::Stuck(self.region.rows,"cut after seal")); }
        Ok(Divisible(self))
    }

    fn names(scopes: &[Binding<K>]) -> Arc<FxHashMap<Source, File>> {
        let mut files = FxHashMap::default();
        for b in scopes {
            let names = b.scope().layout().sources();
            files.reserve(names.size_hint().0);
            files.extend(names.map(|(s,n)| {
                #[cfg(all(test,not(loom)))]
                NAMES.set(NAMES.get()+1);
                (s,n.into())
            }));
        }
        Arc::new(files)
    }
}

struct Divisible<K: Kinds,T>(Job<K,T>);

impl<K: Kinds,T> Divisible<K,T> {
    fn split(self, at: u64, f: &impl Frontier<K, Facts=T>) -> [Job<K,T>; 2] {
        let parent = self.0;
        let rows = &parent.region.rows;
        assert!(rows.start < at && at < rows.end);
        let (l, r) = f.split(&parent.region, parent.facts, at);
        // Freeze a listing once before publishing siblings. A narrower
        // scope can drop its names on just one side of this boundary.
        if parent.scopes.iter().any(|b| b.scope().layout().sources().next().is_some()) {
            parent.files.get_or_init(|| Job::<K,T>::names(&parent.scopes));
        }
        let child = |rows: Range<u64>, facts| {
            let mut job = Job::new(rows, facts);
            let mut inherit = true;
            for b in &parent.scopes {
                let Binding::Public(block) = b else { panic!("cut after seal") };
                let reach = block.scope.layout().rows();
                if reach.start < job.region.rows.end && job.region.rows.start < reach.end {
                    job.scopes.push(Binding::Public(block.clone()));
                } else if block.scope.layout().sources().next().is_some() {
                    inherit = false;
                }
            }
            if inherit { job.files = parent.files.clone(); }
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

// The cost of byte edges must scale with the number of spans, even
// for a wide declaration with hundreds of byte-free consumers.
#[cfg(test)]
#[test]
fn a_recipe_does_not_reserve_a_whole_device_edge() {
    assert!(size_of::<Slot<crate::toy::Toy>>() < size_of::<Edge<crate::toy::Toy>>());
}

#[cfg(all(test,not(loom)))]
thread_local! { static NAMES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(all(test,not(loom)))]
mod tests {
    use super::*;
    use crate::seam::{Ask,Layout,Name,Node};
    use crate::toy::{Build,FILE,Toy};

    #[test]
    fn recipe_scopes_borrow_the_table_listing() {
        let mut job = Job::<Toy,()>::new(0..8,());
        let node = Node::root(b"listing").id();
        let mut root = Build::new(0,node,0..8);
        for i in 1..100u32 {
            root.0.source(Name { object:&i.to_le_bytes(), revision:b"v1" });
        }
        NAMES.set(0);
        let Ask::Enter(scope) = root.enter() else { unreachable!() };
        job.enter(scope);
        for at in 1..=8 {
            let Ask::Enter(scope) = Build(Layout::new(at,node,0..8),vec![]).enter() else { unreachable!() };
            job.enter(scope);
            let files = job.files.get_or_init(|| Job::<Toy,()>::names(&job.scopes));
            assert!(files.contains_key(&FILE.source()));
        }
        assert_eq!(NAMES.get(),100);
    }
}
