//! A region owns its layout and all private results. On a cut it can
//! share a declaration, but it cannot convert a private one into shared.
//! A shared slot is bound to its inputs of other scopes when it is first
//! asked. No cut and no later scope under the same number comes between them.
#[path="drive.rs"] mod drive;
#[path="prices.rs"] mod prices;
use prices::Prices;
use std::collections::HashMap;
use rustc_hash::FxHashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use crate::seam::{Failure, Frontier, Input, Inputs, Key, Kinds,
    Region, Scope, Source, Step, Value, File, Span};
use smallvec::SmallVec;

use super::{Scan, Io, Charge, Position};
use super::io::{Edge, Pins, Status};

type Id = (u16, u32);
type Answer<K> = Result<(Value,Option<Arc<Charge<K>>>), Box<Failure<K>>>;
type Edges<K> = SmallVec<[Edge<K>; 1]>;

pub(super) struct Entry<K: Kinds> {
    pub cover: Range<u64>,
    /// With the reach of every slot bound to this one. They are its users while it is lent.
    pub users: Range<u64>,
    pub cell: Arc<Shared<K>>,
    pub making: bool,
    pub waiters: Vec<Position>,
    pub pins: Pins,
}

pub(super) struct Shared<K: Kinds> {
    pub key: Key<K>,
    slot: Slot<K>,
    edges: Edges<K>,
    /// Held once more by every unmade slot of another scope that is bound to this one.
    lent: Arc<()>,
}

impl<K: Kinds> Shared<K> {
    fn new(key: Key<K>, slot: Slot<K>, edges: Edges<K>) -> Self { Self { key, slot, edges, lent: Arc::new(()) } }

    /// A region that does not hold this slot's scope may be waiting for it.
    pub fn lent(&self) -> bool { Arc::strong_count(&self.lent) > 1 }
}

/// An input in another scope, bound when its user is first asked, from the scope that the
/// asking region holds under the input's number. From then on the user reads this slot and no
/// number. Dropped when the user is made.
struct Bound<K: Kinds> {
    cell: Arc<Shared<K>>,
    /// Where it is made, for a region that waits for the user and no longer holds this scope.
    home: Weak<Public<K>>,
    slot: u32,
    _lent: Arc<()>,
}

/// An asked slot of a shared scope and its bound inputs, each at the place of the input.
struct Asked<K: Kinds> {
    cell: Arc<Shared<K>>,
    inputs: Mutex<Box<[Option<Bound<K>>]>>,
}

type Public<K> = Block<K, OnceLock<Asked<K>>>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> { m.lock().unwrap_or_else(PoisonError::into_inner) }

/// What a region waits for: a slot it asked, by the number of a scope it holds, or an unmade
/// input of such a slot in a scope that has left the region. The region reads and makes the
/// second like the first, and the frontier is not told of it.
enum Wait<K: Kinds> {
    Asked(Id),
    Owed(Binding<K>, u32),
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
                input: impl Fn(usize,&Input) -> &'a Slot<K>, now: &dyn Fn() -> u64,
                scratch: &mut K::Scratch, calls: &mut u64, ns: &mut u64, alias: &mut Option<Arc<Charge<K>>>) -> Option<Result<Step,Box<Failure<K>>>> {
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
        for (k,(arg,value)) in spec.inputs.iter().zip(values.iter_mut()).enumerate() {
            let slot = input(k,arg);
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
            for (k,(arg,v)) in spec.inputs.iter().zip(values.iter()).enumerate() {
                if v.is_some_and(|v| v.same_allocation(value))
                    && let Some(Ok((_,Some(charge)))) = input(k,arg).result.get() {
                    *alias = Some(charge.clone());
                    break;
                }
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
    /// Its place among the scopes that its region and the regions before the cuts entered.
    born: u64,
}

enum Binding<K: Kinds> {
    Private(Block<K, Option<Slot<K>>>),
    Public(Arc<Public<K>>),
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
                let cell = &b.slots.get(i as usize)?.get()?.cell;
                let layout = b.scope.layout();
                let shared = !layout.sealed() || layout.get(i)?.aliased;
                Some((&cell.slot, shared.then_some(&**cell),&cell.edges))
            }
        }
    }

    /// The bound inputs of an asked slot, if it has an input in another scope.
    fn bound(&self, i: u32, inputs: &[Input]) -> Option<MutexGuard<'_, Box<[Option<Bound<K>>]>>> {
        let Self::Public(b) = self else { return None };
        let at = b.scope.layout().at();
        if inputs.iter().all(|input| input.scope == at) { return None; }
        Some(lock(&b.slots.get(i as usize)?.get()?.inputs))
    }

    /// The slots that the bound inputs name, to read them without the lock.
    fn cells(&self, i: u32, inputs: &[Input]) -> SmallVec<[Option<Arc<Shared<K>>>;4]> {
        self.bound(i,inputs).map(|b| b.iter().map(|b| b.as_ref().map(|b| b.cell.clone())).collect()).unwrap_or_default()
    }

    /// A made slot reads nothing more: its inputs are free to leave.
    fn release(&self, i: u32) {
        let inputs = self.scope().layout().get(i).unwrap().inputs;
        let bound = self.bound(i,inputs).map(|mut b| std::mem::take(&mut *b));
        drop(bound);
    }
}

pub(super) struct Job<K: Kinds, T> {
    pub region: Region,
    pub facts: T,
    scopes: Vec<Binding<K>>,
    entered: u64,
    files: OnceLock<FxHashMap<Source, File>>,
    waiting: Vec<Wait<K>>,
    sealed: bool,
    pub pins: Pins,
    pub rank: u64,
    pub reads: SmallVec<[(bool,Span,usize);2]>,
    pub last: Option<usize>,
    fresh: bool,
}

impl<K: Kinds, T> Job<K, T> {
    pub fn new(rows: Range<u64>, facts: T) -> Self {
        Self { reads: SmallVec::new(), rank: rows.start, last: None, region: Region { rows }, facts, scopes: vec![], entered: 0, files: OnceLock::new(), waiting: vec![],
               sealed: false, pins: Pins::default(), fresh: true }
    }

    pub fn pos(&self) -> Position { (self.rank,self.region.rows.start) }

    pub fn shared(&self) -> bool { self.scopes.iter().any(|b| matches!(b,Binding::Public(_))) }

    #[inline]
    fn binding(&self, at: u16) -> &Binding<K> {
        if let [only] = self.scopes.as_slice() {
            assert_eq!(only.scope().layout().at(),at);
            return only;
        }
        self.scopes.iter().find(|b| b.scope().layout().at() == at).expect("missing scope")
    }

    /// The scope and the slot of a wait.
    #[inline]
    fn at<'a>(&'a self, wait: &'a Wait<K>) -> (&'a Binding<K>, u32) {
        match wait {
            Wait::Asked(id) => (self.binding(id.0),id.1),
            Wait::Owed(binding,slot) => (binding,*slot),
        }
    }

    fn waits(&self, id: Id) -> bool {
        self.waiting.iter().any(|w| matches!(w,Wait::Asked(asked) if *asked == id))
    }

    /// An input that is not bound: of its user's own scope, or of a private scope. Only a
    /// sealed region has private scopes, and it is never cut, so that what it holds under a
    /// number stays.
    #[inline]
    fn input<'a>(&'a self, user: &'a Binding<K>, arg: &Input) -> &'a Slot<K> {
        let held = if arg.scope == user.scope().layout().at() { user } else {
            assert!(self.sealed,"an input by number in a region that can be cut");
            self.binding(arg.scope)
        };
        held.get(arg.slot).expect("unasked slot").0
    }

    /// Binds the inputs of a slot that is asked for the first time. An input in another scope
    /// is taken from the scope that the region holds under its number now. That scope was
    /// entered before the user's, or the number has passed to another scope.
    fn bind(&self, user: &Binding<K>, inputs: &[Input]) -> Result<Box<[Option<Bound<K>>]>,&'static str> {
        let at = user.scope().layout().at();
        let mut bound = vec![];
        for (k,input) in inputs.iter().enumerate() {
            let held = if input.scope == at { user } else {
                self.scopes.iter().find(|b| b.scope().layout().at() == input.scope).ok_or("input in a scope not held")?
            };
            if held.get(input.slot).is_none() { return Err("input not asked"); }
            let (Binding::Public(home),Binding::Public(of)) = (held,user) else { continue };
            if input.scope == at { continue; }
            if home.born > of.born { return Err("input in a scope not held"); }
            let cell = home.slots[input.slot as usize].get().unwrap().cell.clone();
            bound.resize_with(k,|| None);
            bound.push(Some(Bound { _lent: cell.lent.clone(), cell, home: Arc::downgrade(home), slot: input.slot }));
        }
        Ok(bound.into())
    }

    /// Waits also for the unmade inputs of an asked slot that lie in scopes the region does
    /// not hold, each before its user, so that their reads have an owner as long as a user
    /// waits. False if one can no longer be made, because no region holds its scope.
    fn owe(&mut self, user: &Arc<Public<K>>, i: u32) -> bool {
        let Some(asked) = user.slots[i as usize].get() else { return true };
        if asked.cell.slot.result.get().is_some() { return true; }
        let at = user.scope.layout().at();
        if user.scope.layout().get(i).unwrap().inputs.iter().all(|input| input.scope == at) { return true; }
        let unmade: SmallVec<[_;2]> = lock(&asked.inputs).iter().flatten()
            .filter(|b| b.cell.slot.result.get().is_none()).map(|b| (b.home.clone(),b.slot)).collect();
        for (home,slot) in unmade {
            let is = |b: &Binding<K>| matches!(b,Binding::Public(p) if std::ptr::eq(Arc::as_ptr(p),home.as_ptr()));
            if self.scopes.iter().any(is) || self.waiting.iter().any(|w| matches!(w,Wait::Owed(b,j) if *j == slot && is(b))) { continue; }
            let Some(home) = home.upgrade() else { return false };
            if !self.owe(&home,slot) { return false; }
            self.waiting.push(Wait::Owed(Binding::Public(home),slot));
        }
        true
    }

    fn runnable(&self, binding: &Binding<K>, i: u32) -> bool {
        let (slot, _, initial) = binding.get(i).unwrap();
        slot.result.get().is_some() || self.ready(binding,i,slot,initial,binding.scope().layout().get(i).unwrap().inputs)
    }

    #[inline]
    fn ready(&self, user: &Binding<K>, i: u32, slot: &Slot<K>, initial: &[Edge<K>], inputs: &[Input]) -> bool {
        let bound = user.bound(i,inputs);
        // The maker sets the result before it lets the inputs go.
        if slot.result.get().is_some() { return true; }
        let mut ready = true;
        for (k,input) in inputs.iter().enumerate() {
            let from = match bound.as_ref().and_then(|b| b.get(k)).and_then(Option::as_ref) {
                Some(b) => &b.cell.slot,
                None => self.input(user,input),
            };
            match from.result.get() {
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
        for wait in &self.waiting {
            let (binding,i) = self.at(wait);
            let (slot,cell,initial) = binding.get(i).unwrap();
            if cell.is_some_and(|c| shared[&c.key].making) { continue; }
            // All bytes of this slot are prerequisites. The extent
            // waiters cover the suffix even if it lands out of order.
            // Private input results cannot change during a park. Only
            // a byte dependency can have become runnable since advance.
            if private && slot.bytes.is_empty() && slot.more.get().is_none() { continue; }
            let resolved = slot.edges(initial).all(|edge| io.resolve(edge));
            if !enabled && (resolved || !private) { enabled = self.runnable(binding,i); }
        }
        enabled
    }

    /// A private, entirely blocked first ask can travel with other unopened
    /// asks in the same lease. Acceptance and pinning are one transaction.
    pub fn bind_wait(&mut self, io: &mut Io<K>) {
        if self.shared() || !self.pins.is_empty() { return; }
        let Some(files) = self.files.get() else { return };
        let mut pins = vec![];
        for wait in &self.waiting {
            let &Wait::Asked((at,i)) = wait else { unreachable!() };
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
        for wait in &self.waiting {
            let (b,i) = self.at(wait);
            let (slot,cell,initial) = b.get(i).unwrap();
            if let Some(c) = cell {
                let users = &mut shared.get_mut(&c.key).unwrap().waiters;
                if add { users.push(pos); } else { users.retain(|p| *p != pos); }
            }
            if slot.bytes.is_empty() && slot.more.get().is_none() { continue; }
            for edge in slot.edges(initial) {
                let Edge::Device(span,parts,first) = edge else { continue };
                if parts.get().is_some() { continue; }
                let evidence = b.scope().layout().get(i).unwrap().evidence;
                let mut at = span.bytes.start;
                let mut index = *first;
                loop {
                    let e = &mut io.spans.entries[index];
                    if !add { e.users.retain(|p| *p != pos); }
                    else if !matches!(e.status,Status::Known(_)) {
                        e.users.push(pos);
                        if matches!(e.status,Status::Missing(_)) {
                            reads.push((evidence,Span::new(span.source,at..e.end),index));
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
        if reads.iter().any(|r| r.0) { reads.sort_unstable_by_key(|r| !r.0); }
        self.reads = reads;
    }

    fn enter(&mut self, scope: Scope<K>) -> bool {
        self.files.take();
        let layout = scope.layout();
        assert!(!self.scopes.iter().any(|b| b.scope().layout().at() == layout.at()));
        let rows = &self.region.rows;
        assert!(rows.start <= layout.rows().start && layout.rows().end <= rows.end);
        self.sealed |= layout.sealed();
        let private = layout.private();
        let len = layout.len();
        let born = self.entered;
        self.entered += 1;
        self.scopes.push(if private {
            Binding::Private(Block { scope, born, edges: vec![], slots: (0..len).map(|_| None).collect() })
        } else {
            Binding::Public(Arc::new(Block { scope, born, edges: vec![], slots: (0..len).map(|_| OnceLock::new()).collect() }))
        });
        private
    }

    fn divisible(self) -> Result<Divisible<K,T>,Failure<K>> {
        if self.sealed { return Err(Failure::Stuck(self.region.rows,"cut after seal")); }
        Ok(Divisible(self))
    }

    fn names(scopes: &[Binding<K>]) -> FxHashMap<Source, File> {
        let mut files = FxHashMap::default();
        for b in scopes {
            let names = b.scope().layout().sources();
            files.reserve(names.size_hint().0);
            files.extend(names.map(|(s,n)| (s,n.into())));
        }
        files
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
            job.entered = parent.entered;
            for b in &parent.scopes {
                let Binding::Public(block) = b else { panic!("cut after seal") };
                let reach = block.scope.layout().rows();
                if reach.start < job.region.rows.end && job.region.rows.start < reach.end {
                    job.scopes.push(Binding::Public(block.clone()));
                }
            }
            // What the parent owed is owed again by the half that keeps the user.
            for wait in &parent.waiting {
                let &Wait::Asked(id) = wait else { continue };
                let Some(Binding::Public(block)) = job.scopes.iter().find(|b| b.scope().layout().at() == id.0) else { continue };
                let block = block.clone();
                // The parent held the scope of each unmade input, or owed it.
                assert!(job.owe(&block,id.1));
                job.waiting.push(Wait::Asked(id));
            }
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
