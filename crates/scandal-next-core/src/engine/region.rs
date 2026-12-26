//! A region owns its layout and all private results. On a cut it can
//! share a declaration, but it cannot convert a private one into shared.
//! A shared slot owns itself and what it reads: the scopes that asked it,
//! the unmade slots that read it and its key keep it, and with the last of
//! them go its value and its bytes. It is bound to its inputs when it is
//! first asked, so no cut and no later scope under a number comes between
//! them, whoever waits for it can make them, and their failure is its own.
#[path="drive.rs"] mod drive;
#[path="prices.rs"] mod prices;
use prices::Prices;
pub(super) use prices::Snapshot;
use crate::Counted;
use rustc_hash::FxHashMap;
use std::borrow::Borrow;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use crate::seam::{Failure, Frontier, Input, Inputs, Key, Kinds,
    Region, Scope, Selection, Source, Step, Value, File, Span};
use smallvec::SmallVec;

use super::{Scan, Io, Charge, Position};
use super::io::{Edge, Landed, Pins, Status};
use super::issue::Class;

#[cfg(all(test,not(loom)))]
thread_local! { pub(super) static VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

type Id = (u16, u32);
type Answer<K> = Result<(Value,Option<Arc<Charge>>), Box<Failure<K>>>;
type Edges<K> = SmallVec<[Edge<K>; 1]>;

/// What a slot reads, by its inputs' places, and whether it can do without. An input in a
/// private scope is `None`: only a sealed region has one, and reads it by number.
type Bound<K> = SmallVec<[Option<(Arc<Asked<K>>,bool)>;4]>;

/// A slot that is not bound to one region's own block. Whoever names it holds it: the scopes that
/// asked it (an [`Asked`] in each), the unmade slots that read it and the [`Directory`]. A region
/// that alone can name it makes it without the gate. The gate never lacks a name for it.
pub(super) struct Shared<K: Kinds> {
    key: Key<K>,
    slot: Slot<K>,
    edges: Edges<K>,
    /// Let go once it is made.
    inputs: Option<Mutex<Bound<K>>>,
    reach: Range<u64>,
    aliased: bool,
    /// The rows in which a region can wait for it: its reach and that of every slot bound to it.
    wide: [AtomicU64; 2],
    /// Changed at the gate alone.
    turn: Mutex<Turn<K>>,
}

struct Turn<K: Kinds> {
    making: bool,
    waiters: Vec<Position>,
    pins: Pins<K>,
}

impl<K: Kinds> Shared<K> {
    fn new(key: Key<K>, edges: Edges<K>, inputs: Bound<K>, reach: &Range<u64>, wide: &Range<u64>, aliased: bool, pins: Pins<K>) -> Self {
        let slot = Slot::new(key.under.clone(),0..edges.len(),ResultSlot::Shared(OnceLock::new()));
        Self { key, slot, edges, inputs: (!inputs.is_empty()).then(|| Mutex::new(inputs)), reach: reach.clone(), aliased,
            wide: [wide.start.into(),wide.end.into()], turn: Mutex::new(Turn { making: false, waiters: vec![], pins }) }
    }

    fn made(&self) -> bool { self.slot.result.get().is_some() }

    /// Why it cannot be made any more: it failed, its bytes did, or an input that it needs did.
    /// Known from these alone, whoever asked for them and whoever is still there.
    fn failure(self: &Arc<Self>) -> Option<Failure<K>> {
        let mut needs = SmallVec::<[_;4]>::from_elem(self.clone(),1);
        let mut k = 0;
        while let Some(cell) = needs.get(k).cloned() {
            k += 1;
            match cell.slot.result.get() {
                Some(Err(e)) => return Some((**e).clone()),
                Some(Ok(_)) => continue,
                None => if let Some(e) = cell.slot.edges(&cell.edges).find_map(Edge::failure) { return Some(e.clone()); }
            }
            let Some(inputs) = &cell.inputs else { continue };
            for (input,required) in lock(inputs).iter().flatten() {
                if *required && !needs.iter().any(|seen| Arc::ptr_eq(seen,&input.cell)) { needs.push(input.cell.clone()); }
            }
        }
        None
    }

    fn failed(self: &Arc<Self>) -> bool { self.failure().is_some() }

    fn bound(&self) -> Bound<K> { self.inputs.as_ref().map(|inputs| lock(inputs).clone()).unwrap_or_default() }

    /// A made slot reads nothing more: its inputs are free to go. Not at the gate.
    fn release(&self) {
        let Some(inputs) = &self.inputs else { return };
        let inputs = std::mem::take(&mut *lock(inputs));
        drop(inputs);
    }

    /// No region outside these rows can wait for it.
    fn within(&self, rows: &Range<u64>) -> bool {
        rows.start <= self.wide[0].load(Relaxed) && self.wide[1].load(Relaxed) <= rows.end
    }

    /// A slot whose reach goes beyond this one's was bound to it. Regions there can wait for it
    /// now, and for what it still reads.
    fn widen(&self, reach: &Range<u64>) {
        let before = (self.wide[0].fetch_min(reach.start,Relaxed),self.wide[1].fetch_max(reach.end,Relaxed));
        if self.made() || before.0 <= reach.start && reach.end <= before.1 { return; }
        let Some(inputs) = &self.inputs else { return };
        for (input,_) in lock(inputs).iter().flatten() { input.cell.widen(reach); }
    }
}

struct Named<K: Kinds>(Arc<Shared<K>>);
impl<K: Kinds> Borrow<Key<K>> for Named<K> { fn borrow(&self) -> &Key<K> { &self.0.key } }
impl<K: Kinds> Hash for Named<K> { fn hash<H: Hasher>(&self, h: &mut H) { self.0.key.hash(h); } }
impl<K: Kinds> PartialEq for Named<K> { fn eq(&self, other: &Self) -> bool { self.0.key == other.0.key } }
impl<K: Kinds> Eq for Named<K> {}

/// The shared slots that more than one lease may hold, and the keys by which an ask joins one.
/// A slot that a job or a lease alone made known is in their list instead, so that the pins of
/// every slot are given back here.
pub(super) struct Directory<K: Kinds> {
    keys: HashSet<Named<K>>,
    cells: Vec<Arc<Shared<K>>>,
}

impl<K: Kinds> Default for Directory<K> { fn default() -> Self { Self { keys: HashSet::new(), cells: vec![] } } }

impl<K: Kinds> Directory<K> {
    /// The only way from a key to a slot. It leads to none that has failed.
    fn find(&self, key: &Key<K>) -> Option<&Arc<Shared<K>>> {
        self.keys.get(key).map(|named| &named.0).filter(|cell| !cell.failed())
    }

    fn name(&mut self, cell: &Arc<Shared<K>>) { self.keys.replace(Named(cell.clone())); }

    pub fn hold(&mut self, cells: impl IntoIterator<Item=Arc<Shared<K>>>) { self.cells.extend(cells); }

    /// Something failed. That is the result of all that needs it: none keeps a key or its inputs.
    /// A slot that is being made gets its result from the maker.
    pub fn forget(&mut self, retired: &mut Retired<K>) {
        for cell in self.cells.iter().filter(|cell| !cell.made()) {
            if lock(&cell.turn).making { continue; }
            let Some(error) = cell.failure() else { continue };
            let ResultSlot::Shared(result) = &cell.slot.result else { unreachable!() };
            result.get_or_init(|| Err(Box::new(error)));
            if let Some(inputs) = &cell.inputs { retired.unbind(&mut lock(inputs)); }
        }
        self.keys.retain(|named| !named.0.failed());
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&Range<u64>) -> bool) { self.keys.retain(|named| keep(&named.0.reach)); }

    pub fn sweep(&mut self, io: &mut Io<K>, retired: &mut Retired<K>) {
        loop {
            // An unmade slot holds its inputs, so they can follow it.
            let (before,mut next) = (self.cells.len(),retired.cells.len());
            if before == self.keys.len() { return; }
            retired.cells.extend(self.cells.extract_if(..,|cell| Arc::get_mut(cell).is_some()));
            if before == self.cells.len() { return; }
            while let Some(cell) = retired.cells.get_mut(next) {
                next += 1;
                let cell = Arc::get_mut(cell).unwrap();
                io.release(&cell.turn.get_mut().unwrap_or_else(PoisonError::into_inner).pins,&mut retired.bytes);
                let Some(inputs) = &mut cell.inputs else { continue };
                let mut inputs = std::mem::take(inputs.get_mut().unwrap_or_else(PoisonError::into_inner));
                retired.unbind(&mut inputs);
            }
        }
    }

    #[cfg(test)]
    pub fn len(&self) -> usize { self.cells.len() }
}

/// What left the state of the scan in one visit to its gate. A value, a recipe, an error and
/// bytes run what they like when they go, so [`super::Visit`] drops it when the gate is free.
pub(super) struct Retired<K: Kinds> {
    pub bytes: Vec<Landed<K>>,
    pub pins: Pins<K>,
    cells: Vec<Arc<Shared<K>>>,
    homes: Vec<Arc<Home<K>>>,
}

impl<K: Kinds> Default for Retired<K> { fn default() -> Self { Self { bytes: vec![], pins: vec![], cells: vec![], homes: vec![] } } }

impl<K: Kinds> Retired<K> {
    fn unbind(&mut self, inputs: &mut Bound<K>) {
        for asked in inputs.drain(..).flatten().filter_map(|(input,_)| Arc::into_inner(input)) {
            self.homes.push(asked.home);
            self.cells.extend(Arc::into_inner(asked.cell).map(Arc::new));
        }
    }
}

/// A scope and its place among the scopes that its region and the regions before the cuts entered.
struct Home<K: Kinds> {
    scope: Scope<K>,
    born: u64,
}

/// An asked slot of a shared scope: the work, and where this scope makes it.
struct Asked<K: Kinds> {
    cell: Arc<Shared<K>>,
    home: Arc<Home<K>>,
    i: u32,
}

struct Public<K: Kinds> {
    home: Arc<Home<K>>,
    slots: Vec<OnceLock<Arc<Asked<K>>>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> { m.lock().counted().unwrap_or_else(PoisonError::into_inner) }

/// An asked slot where a region makes it: in a scope it holds, or reached through a slot that
/// is bound to it.
#[derive(Clone, Copy)]
struct Spot<'a, K: Kinds> {
    scope: &'a Scope<K>,
    i: u32,
    slot: &'a Slot<K>,
    edges: &'a [Edge<K>],
    cell: Option<&'a Arc<Shared<K>>>,
}

impl<'a, K: Kinds> Spot<'a, K> {
    fn far(asked: &'a Asked<K>) -> Self {
        Self { scope: &asked.home.scope, i: asked.i, slot: &asked.cell.slot, edges: &asked.cell.edges, cell: Some(&asked.cell) }
    }

    fn spec(&self) -> crate::seam::Slot<'a> { self.scope.layout().get(self.i).unwrap() }

    /// The slot, if a region beyond these rows can wait for it too.
    fn peers(&self, rows: &Range<u64>) -> Option<&'a Arc<Shared<K>>> { self.cell.filter(|cell| !cell.within(rows)) }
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
                scratch: &mut K::Scratch, calls: &mut u64, ns: &mut u64, alias: &mut (Option<Arc<Charge>>,Vec<Arc<Charge>>)) -> Option<Result<Step,Box<Failure<K>>>> {
        if let Some(e) = self.edges(initial).find_map(Edge::failure) {
            return Some(Err(Box::new(e.clone())));
        }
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
                    alias.0 = Some(charge.clone());
                    break;
                }
            }
            if alias.0.is_none() && spec.work == crate::seam::Work::Emit {
                K::retained(value,values,&mut |i| {
                    if let Some(Ok((_,Some(c)))) = input(i,&spec.inputs[i]).result.get() { alias.1.push(c.clone()); }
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

struct Block<K: Kinds> {
    scope: Scope<K>,
    slots: Vec<Option<Slot<K>>>,
    edges: Vec<Edge<K>>,
}

enum Binding<K: Kinds> {
    Private(Block<K>),
    Public(Arc<Public<K>>),
}

impl<K: Kinds> Binding<K> {
    #[inline]
    fn scope(&self) -> &Scope<K> {
        match self { Self::Private(b) => &b.scope, Self::Public(b) => &b.home.scope }
    }

    #[inline]
    fn get(&self, i: u32) -> Option<(&Slot<K>, &[Edge<K>])> {
        match self {
            Self::Private(b) => {
                let slot = b.slots.get(i as usize)?.as_ref()?;
                Some((slot,&b.edges[slot.range()]))
            }
            Self::Public(_) => self.asked(i).map(|asked| (&asked.cell.slot,&*asked.cell.edges)),
        }
    }

    #[inline]
    fn asked(&self, i: u32) -> Option<&Arc<Asked<K>>> {
        match self { Self::Private(_) => None, Self::Public(b) => b.slots.get(i as usize)?.get() }
    }

    #[inline]
    fn spot(&self, i: u32) -> Option<Spot<'_, K>> {
        let (slot,edges) = self.get(i)?;
        Some(Spot { scope: self.scope(), i, slot, edges, cell: self.asked(i).map(|a| &a.cell) })
    }
}

type Request<A> = (Class<(f64,A)>,Span,usize);
/// One park owns the box and its cursor. Only a parked box can issue.
pub(super) struct Park<K: Kinds,T> {
    pub job: Box<Job<K,T>>,
    pub payload: bool,
    pub reads: Vec<Request<super::io::Answer<K>>>,
}

/// Before registration an offer names the owner that will keep its pin.
pub(super) type Prepared<K,T> = (Park<K,T>,SmallVec<[Request<Option<Arc<Shared<K>>>>;2]>);

impl<K: Kinds,T> Park<K,T> {
    #[cfg(all(test,not(loom)))]
    pub fn required(job: Box<Job<K,T>>, span: Span) -> Self {
        Self { job, payload:false, reads:vec![(Class::Required,span,0)] }
    }

    pub fn prepare(job: Box<Job<K,T>>) -> Prepared<K,T> {
        let mut reads = SmallVec::with_capacity(job.pins.len());
        job.spots(&mut |spot| {
            if spot.slot.bytes.is_empty() && spot.slot.more.get().is_none() { return }
            let spec = spot.spec();
            for (span,p) in spec.ahead {
                if !job.files.get().is_some_and(|f| f.contains_key(&span.source)) { continue }
                let owner = spot.cell.cloned();
                reads.push((Class::Ahead((*p,owner)),span.clone(),usize::MAX));
            }
            for edge in spot.slot.edges(spot.edges) {
                if let Edge::Device(span,_,first) = edge && !edge.ready() {
                    let class = if spec.evidence { Class::Evidence } else { Class::Required };
                    reads.push((class,span.clone(),*first));
                }
            }
        });
        (Self { payload:job.awaiting_payload(), job, reads:Vec::with_capacity(reads.len()) },reads)
    }

    pub fn register((park,requests): Prepared<K,T>, io: &mut Io<K>) -> Self {
        let pos = park.job.pos();
        // Only shared makers can append More or retire bound inputs
        // between preparation and registration.
        let mut revisit = park.job.far;
        if park.job.shared() {
            park.job.spots(&mut |s| if let Some(c) = s.cell {
                if let Some(peer) = s.peers(&park.job.region.rows) { lock(&peer.turn).waiters.push(pos); }
                revisit |= c.slot.more.get().is_some();
            });
        }
        let (mut park,requests) = if revisit { Self::prepare(park.job) } else { (park,requests) };
        let (job,reads) = (&mut park.job,&mut park.reads);
        for (class,span,first) in requests {
            let class = match class {
                Class::Required => Class::Required,
                Class::Evidence => Class::Evidence,
                Class::Ahead((p,owner)) => {
                    let mut turn = owner.as_ref().map(|cell| lock(&cell.turn));
                    let pins = turn.as_mut().map_or(&mut job.pins, |turn| &mut turn.pins);
                    let (index,answer) = if let Some((_,answer)) = pins.iter().find(|(s,_)| *s == span) {
                        if answer.get().is_some() { continue }
                        (io.spans.index_of((span.source,span.bytes.start)),answer)
                    } else {
                        let index = io.hold(&span,job.files.get().unwrap(),pins,None);
                        (index,&pins.last().unwrap().1)
                    };
                    reads.push((Class::Ahead((p,answer.clone())),span,index));
                    continue
                }
            };
            let mut at = span.bytes.start;
            while at < span.bytes.end {
                let index = if first != usize::MAX && at == span.bytes.start { first } else { io.spans.index_of((span.source,at)) };
                let e = &mut io.spans.entries[index];
                if !matches!(e.status,Status::Known(_)) { e.users.push(pos); }
                if matches!(e.status,Status::Missing(_)) {
                    reads.push((class.clone(),Span::new(span.source,at..e.end),index));
                }
                at = e.end;
            }
        }
        reads.reverse();
        if reads.iter().any(|r| !matches!(r.0,Class::Required)) { reads.sort_by_key(|r| std::cmp::Reverse(r.0.priority())); }
        park
    }
}

pub(super) struct Job<K: Kinds, T> {
    pub region: Region,
    pub facts: T,
    scopes: Vec<Binding<K>>,
    entered: u64,
    files: OnceLock<Arc<FxHashMap<Source, File>>>,
    waiting: Vec<Id>,
    /// A slot it waits for reads an unmade slot of a scope it does not hold.
    pub(super) far: bool,
    sealed: bool,
    /// The slots that only this job has named.
    pub(super) local: Vec<Arc<Shared<K>>>,
    pub pins: Pins<K>,
    pub rank: u64,
    pub last: Option<usize>,
    pub returns: Option<Arc<super::credit::Returns>>,
    fresh: bool,
}

impl<K: Kinds, T> Job<K, T> {
    pub fn new(rows: Range<u64>, facts: T) -> Self {
        Self { rank: rows.start, last: None, returns: None, region: Region { rows }, facts, scopes: vec![], entered: 0, files: OnceLock::new(), waiting: vec![],
               far: false, sealed: false, local: vec![], pins: Pins::default(), fresh: true }
    }

    // Preserve the admission allowance for a box and two inline requests.
    pub const QUEUED_BYTES: usize = size_of::<(Self,SmallVec<[Request<super::io::Answer<K>>;2]>)>();

    pub fn pos(&self) -> Position { (self.rank,self.region.rows.start) }

    pub(super) fn output_rows(&self) -> Option<u64> {
        self.waiting.iter().rev().find_map(|&(at,i)| {
            let binding = self.binding(at);
            (binding.scope().layout().get(i).unwrap().work == crate::seam::Work::Emit)
                .then(|| binding.get(i).unwrap().0.under.count())
        })
    }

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

    fn holds(&self, home: &Arc<Home<K>>) -> bool {
        self.scopes.iter().any(|b| matches!(b,Binding::Public(p) if Arc::ptr_eq(&p.home,home)))
    }

    /// An input that is not bound: of a private scope. Only a sealed region has one, and it is
    /// never cut, so that what it holds under a number stays.
    #[inline]
    fn input(&self, user: u16, arg: &Input) -> &Slot<K> {
        assert!(self.sealed || arg.scope == user,"an input by number in a region that can be cut");
        self.binding(arg.scope).get(arg.slot).expect("unasked slot").0
    }

    /// Binds the inputs of a slot that is asked for the first time, each to the slot that the
    /// region holds under the input's number now. Its scope was entered before the user's, or
    /// the number has passed to another scope. The region has asked each input itself, so that
    /// it waits for those that are unmade.
    fn bind(&self, user: &Binding<K>, inputs: &[Input]) -> Result<Bound<K>,&'static str> {
        let at = user.scope().layout().at();
        let mut bound = Bound::new();
        for input in inputs {
            let held = if input.scope == at { user } else {
                self.scopes.iter().find(|b| b.scope().layout().at() == input.scope).ok_or("input in a scope not held")?
            };
            let Some((slot,..)) = held.get(input.slot) else { return Err("input not asked") };
            if slot.result.get().is_none() && !self.waits((input.scope,input.slot)) { return Err("input not asked") }
            let Binding::Public(of) = user else { continue };
            let Binding::Public(home) = held else { bound.push(None); continue };
            if home.home.born > of.home.born { return Err("input in a scope not held"); }
            bound.push(home.slots[input.slot as usize].get().map(|asked| (asked.clone(),input.required)));
        }
        Ok(bound)
    }

    /// A slot that another region asked first is asked here. Its inputs were bound then: those
    /// in scopes this region holds it has asked too, and the others it makes with the slot.
    /// True if it has to make one.
    fn join(&self, cell: &Shared<K>) -> Result<bool,&'static str> {
        let mut far = false;
        if cell.made() { return Ok(far); }
        let Some(inputs) = &cell.inputs else { return Ok(far) };
        for (input,_) in lock(inputs).iter().flatten().filter(|(input,_)| self.beyond(input)) {
            if self.holds(&input.home) { return Err("input not asked"); }
            far = true;
        }
        Ok(far)
    }

    fn waits(&self, id: Id) -> bool { self.waiting.iter().rev().any(|asked| *asked == id) }

    /// An unmade input that the region does not itself wait for: it makes it with its user.
    fn beyond(&self, input: &Asked<K>) -> bool {
        !input.cell.made() && !self.waiting.iter().any(|&(at,i)| {
            self.binding(at).asked(i).is_some_and(|asked| Arc::ptr_eq(&asked.cell,&input.cell))
        })
    }

    /// Every slot the region may have to make: those it waits for, and before each the unmade
    /// slots it reads in scopes the region does not hold.
    fn spots(&self, f: &mut impl FnMut(Spot<'_, K>)) {
        #[cfg(all(test,not(loom)))]
        VISITS.update(|n| n+1);
        for &(at,i) in &self.waiting {
            let b = self.binding(at);
            if self.far && let Some(asked) = b.asked(i) { self.below(&asked.cell,f); }
            f(b.spot(i).unwrap());
        }
    }

    // Copies of these handles could be the last ones at the end of a visit to the gate.
    fn below(&self, cell: &Shared<K>, f: &mut impl FnMut(Spot<'_, K>)) {
        if cell.made() { return; }
        let Some(inputs) = &cell.inputs else { return };
        for (input,_) in lock(inputs).iter().flatten().filter(|(input,_)| self.beyond(input)) {
            self.below(&input.cell,f);
            f(Spot::far(input));
        }
    }

    fn runnable(&self, spot: Spot<'_, K>) -> bool {
        spot.slot.result.get().is_some() || self.ready(spot)
    }

    #[inline]
    fn ready(&self, spot: Spot<'_, K>) -> bool {
        let spec = spot.spec();
        let bound = spot.cell.and_then(|cell| cell.inputs.as_ref()).map(lock);
        // The maker sets the result before it lets the inputs go.
        if spot.slot.result.get().is_some() { return true; }
        let mut ready = true;
        for (k,input) in spec.inputs.iter().enumerate() {
            let from = match bound.as_ref().and_then(|b| b.get(k)).and_then(Option::as_ref) {
                Some((b,_)) => &b.cell.slot,
                None => self.input(spot.scope.layout().at(),input),
            };
            match from.result.get() {
                None => ready = false,
                Some(Err(_)) if input.required => return true,
                _ => {}
            }
        }
        ready && spot.slot.edges(spot.edges).all(Edge::ready) || spot.slot.edges(spot.edges).any(|e| e.failure().is_some())
    }

    // Only a complete local success has already drained every listener.
    pub fn enabled(&self, io: &Io<K>) -> (bool,bool) {
        let mut enabled = self.fresh;
        let mut subscribed = false;
        let private = !self.shared();
        self.spots(&mut |spot| {
            if let Some(cell) = spot.peers(&self.region.rows) {
                subscribed = true;
                if lock(&cell.turn).making { return; }
            }
            // Private input results cannot change during a park. Only
            // a byte dependency can have become runnable since advance.
            if private && spot.slot.bytes.is_empty() && spot.slot.more.get().is_none() { return; }
            let resolved = spot.slot.edges(spot.edges).all(|edge| io.resolve(edge));
            let failed = spot.slot.edges(spot.edges).any(|e| e.failure().is_some());
            subscribed |= !resolved || failed;
            if !enabled && (resolved || !private || failed) { enabled = self.runnable(spot); }
        });
        (enabled,subscribed)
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

    pub fn unwatch(&self, io: &mut Io<K>) {
        let pos = self.pos();
        self.spots(&mut |spot| {
            if let Some(c) = spot.peers(&self.region.rows) { lock(&c.turn).waiters.retain(|p| *p != pos); }
            for edge in spot.slot.edges(spot.edges) {
                if let Edge::Device(span,parts,_) = edge && (!edge.ready() || edge.failure().is_some()) {
                    for key in io.remaining(span,&parts.failure) {
                        io.spans.get_mut(&key).users.retain(|p| *p != pos);
                    }
                }
            }
        });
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
        let born = self.entered;
        self.entered += 1;
        self.scopes.push(if private {
            Binding::Private(Block { scope, edges: vec![], slots: (0..len).map(|_| None).collect() })
        } else {
            Binding::Public(Arc::new(Public { home: Arc::new(Home { scope, born }), slots: (0..len).map(|_| OnceLock::new()).collect() }))
        });
        private
    }

    fn divisible(self) -> Result<Divisible<K,T>,Failure<K>> {
        if self.sealed { return Err(Failure::Stuck(self.region.rows,"cut after seal")); }
        Ok(Divisible(self))
    }

    fn names(scopes: &[Binding<K>]) -> Arc<FxHashMap<Source, File>> {
        let mut files = FxHashMap::default();
        for b in scopes { Self::brought(b.scope(),&mut files); }
        Arc::new(files)
    }

    fn brought(scope: &Scope<K>, files: &mut FxHashMap<Source, File>) {
        let names = scope.layout().sources();
        files.reserve(names.size_hint().0);
        files.extend(names.map(|(s,n)| {
            #[cfg(all(test,not(loom)))]
            NAMES.set(NAMES.get()+1);
            (s,n.into())
        }));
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
            job.entered = parent.entered;
            for b in &parent.scopes {
                let Binding::Public(block) = b else { panic!("cut after seal") };
                let reach = block.home.scope.layout().rows();
                if reach.start < job.region.rows.end && job.region.rows.start < reach.end {
                    job.scopes.push(Binding::Public(block.clone()));
                } else if block.home.scope.layout().sources().next().is_some() {
                    inherit = false;
                }
            }
            if inherit { job.files = parent.files.clone(); }
            // Each half waits for what the region asked in the scopes it keeps. What such a
            // slot reads in a scope that the half lost, the half makes with it.
            for &id in &parent.waiting {
                let Some(asked) = job.scopes.iter().find(|b| b.scope().layout().at() == id.0).and_then(|b| b.asked(id.1)) else { continue };
                job.far |= asked.cell.bound().iter().flatten().any(|(input,_)| job.beyond(input));
                job.waiting.push(id);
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
