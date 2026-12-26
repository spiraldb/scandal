//! A region owns its layout and all private results. On a cut it can
//! share a declaration, but it cannot convert a private one into shared.
//! A shared slot owns itself: the scopes that hold it, the unmade slots
//! bound to it and the gate's entry keep it, and with the last of them go
//! its value, its bytes and its entry. It is bound to its inputs when it
//! is first asked, so no cut and no later scope under a number comes
//! between them, and whoever waits for it can make them.
#[path="drive.rs"] mod drive;
#[path="prices.rs"] mod prices;
use prices::Prices;
pub(super) use prices::Snapshot;
use slab::Slab;
use crate::Counted;
use rustc_hash::FxHashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use crate::seam::{Failure, Frontier, Input, Inputs, Key, Kinds,
    Region, Scope, Source, Step, Value, File, Span};
use smallvec::SmallVec;

use super::{Scan, Io, Charge, Position};
use super::io::{Edge, Pins, Status};
use super::issue::Class;

#[cfg(all(test,not(loom)))]
thread_local! { pub(super) static VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

type Id = (u16, u32);
type Answer<K> = Result<(Value,Option<Arc<Charge>>), Box<Failure<K>>>;
type Edges<K> = SmallVec<[Edge<K>; 1]>;

/// The gate's side of a shared slot, there exactly as long as the slot.
pub(super) struct Entry<K: Kinds> {
    pub cover: Range<u64>,
    pub aliased: bool,
    pub cell: Arc<Shared<K>>,
    maker: Weak<Asked<K>>,
    pub making: bool,
    pub waiters: Vec<Position>,
    pub pins: Pins<K>,
}

/// A shared slot. Three owners keep it, and with the last go its value, its bytes and its
/// entry: the scopes that hold it (an [`Asked`] in each), the unmade slots bound to it (through
/// their inputs), and the gate's entry while an open region meets its declared reach.
pub(super) struct Shared<K: Kinds> {
    pub key: Key<K>,
    slot: Slot<K>,
    edges: Edges<K>,
    /// The rows in which a region can wait for it: its reach and that of every slot bound to it.
    wide: [AtomicU64; 2],
    // An exported handle identifies its own entry even after a retry
    // puts a different entry under the same key.
    id: OnceLock<usize>,
}

impl<K: Kinds> Shared<K> {
    fn new(key: Key<K>, slot: Slot<K>, edges: Edges<K>, reach: &Range<u64>) -> Self {
        Self { key, slot, edges, wide: [reach.start.into(),reach.end.into()], id: OnceLock::new() }
    }

    fn id(&self) -> usize { *self.id.get().unwrap() }

    pub fn failed(&self) -> bool {
        matches!(self.slot.result.get(),Some(Err(_))) ||
            self.slot.edges(&self.edges).any(|edge| edge.failure().is_some())
    }

    /// No region outside these rows can wait for it.
    fn within(&self, rows: &Range<u64>) -> bool {
        rows.start <= self.wide[0].load(Relaxed) && self.wide[1].load(Relaxed) <= rows.end
    }

    fn widen(&self, reach: &Range<u64>) -> bool {
        let before = (self.wide[0].fetch_min(reach.start,Relaxed),self.wide[1].fetch_max(reach.end,Relaxed));
        reach.start < before.0 || before.1 < reach.end
    }

}

impl<K: Kinds, T> super::Live<K,T> {
    // A ready or fresh sibling may still hold a required chain when
    // its producer closes. Settle the chain before any later bind.
    pub fn fail_inputs(&mut self) {
        loop {
            let mut changed = false;
            for (_,entry) in &self.shared {
                if entry.making || entry.cell.slot.result.get().is_some() { continue; }
                let Some(asked) = entry.maker.upgrade() else { continue };
                let cell = &entry.cell;
                let failed = cell.slot.edges(&cell.edges).find_map(Edge::failure).cloned().map(Box::new)
                    .or_else(|| {
                        let spec = asked.home.scope.layout().get(asked.i).unwrap();
                        spec.inputs.iter().zip(asked.bound()).find_map(|(input,bound)| {
                            if !input.required { return None; }
                            bound?.cell.slot.result.get()?.as_ref().err().cloned()
                        })
                    });
                if let Some(error) = failed {
                    let ResultSlot::Shared(result) = &cell.slot.result else { unreachable!() };
                    if result.set(Err(error)).is_ok() {
                        asked.release();
                        changed = true;
                    }
                }
            }
            if !changed { break; }
        }
        self.keys.retain(|_,id| !self.shared[*id].cell.failed());
    }

    fn publish(&mut self, entry: Entry<K>) {
        let id = self.shared.insert(entry);
        let cell = &self.shared[id].cell;
        cell.id.set(id).unwrap();
        if !cell.failed() { self.keys.insert(cell.key.clone(),id); }
    }
}

/// A scope and its place among the scopes that its region and the regions before the cuts entered.
struct Home<K: Kinds> {
    scope: Scope<K>,
    born: u64,
}

/// An asked slot of a shared scope: where it is made, and the slots it reads until it is made.
/// An input in a private scope is `None`: only a sealed region has one, and reads it by number.
struct Asked<K: Kinds> {
    cell: Arc<Shared<K>>,
    home: Arc<Home<K>>,
    i: u32,
    inputs: Option<Mutex<Vec<Option<Arc<Asked<K>>>>>>,
}

impl<K: Kinds> Asked<K> {
    fn made(&self) -> bool { self.cell.slot.result.get().is_some() }

    fn bound(&self) -> SmallVec<[Option<Arc<Self>>;4]> {
        let Some(inputs) = &self.inputs else { return SmallVec::new() };
        lock(inputs).iter().cloned().collect()
    }

    /// A made slot reads nothing more: its inputs are free to go.
    fn release(&self) {
        let Some(inputs) = &self.inputs else { return };
        let inputs = std::mem::take(&mut *lock(inputs));
        drop(inputs);
    }

    /// A slot whose reach goes beyond this one's was bound to it. Regions there can wait for it
    /// now, and for what it still reads.
    fn widen(&self, reach: &Range<u64>) {
        if !self.cell.widen(reach) || self.made() { return; }
        for input in self.bound().iter().flatten() { input.widen(reach); }
    }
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
    cell: Option<&'a Shared<K>>,
    edges: &'a [Edge<K>],
    asked: Option<&'a Asked<K>>,
}

impl<'a, K: Kinds> Spot<'a, K> {
    fn far(asked: &'a Asked<K>) -> Self {
        Self { scope: &asked.home.scope, i: asked.i, slot: &asked.cell.slot, cell: Some(&asked.cell), edges: &asked.cell.edges, asked: Some(asked) }
    }

    fn spec(&self) -> crate::seam::Slot<'a> { self.scope.layout().get(self.i).unwrap() }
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
    fn get(&self, i: u32) -> Option<(&Slot<K>, Option<&Shared<K>>, &[Edge<K>])> {
        match self {
            Self::Private(b) => {
                let slot = b.slots.get(i as usize)?.as_ref()?;
                Some((slot,None,&b.edges[slot.range()]))
            }
            Self::Public(b) => {
                let cell = &b.slots.get(i as usize)?.get()?.cell;
                let shared = cell.id.get().is_some();
                Some((&cell.slot, shared.then_some(&**cell),&cell.edges))
            }
        }
    }

    #[inline]
    fn asked(&self, i: u32) -> Option<&Arc<Asked<K>>> {
        match self { Self::Private(_) => None, Self::Public(b) => b.slots.get(i as usize)?.get() }
    }

    #[inline]
    fn spot(&self, i: u32) -> Option<Spot<'_, K>> {
        let (slot,cell,edges) = self.get(i)?;
        Some(Spot { scope: self.scope(), i, slot, cell, edges, asked: self.asked(i).map(|a| &**a) })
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
pub(super) enum Owner { Shared(usize), Local(Id), Private }
pub(super) type Prepared<K,T> = (Park<K,T>,SmallVec<[Request<Owner>;2]>);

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
                let owner = if let Some(c) = spot.cell { Owner::Shared(c.id()) }
                    else if spot.asked.is_some() { Owner::Local((spot.scope.layout().at(),spot.i)) }
                    else { Owner::Private };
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

    pub fn register((park,requests): Prepared<K,T>, io: &mut Io<K>, shared: &mut Slab<Entry<K>>) -> Self {
        let pos = park.job.pos();
        // Only shared makers can append More or retire bound inputs
        // between preparation and registration.
        let mut revisit = park.job.far;
        if park.job.shared() {
            park.job.spots(&mut |s| if let Some(c) = s.cell {
                shared[c.id()].waiters.push(pos);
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
                    let pins = match owner {
                        Owner::Shared(id) => &mut shared[id].pins,
                        Owner::Local(id) => &mut job.local.iter_mut().find(|(slot,_)| *slot == id).unwrap().1,
                        Owner::Private => &mut job.pins,
                    };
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
    // Unexported handles and exactly the pins each acquired, including More.
    pub(super) local: Vec<(Id,Pins<K>)>,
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

    fn holds(&self, home: &Arc<Home<K>>) -> Option<&Arc<Public<K>>> {
        self.scopes.iter().find_map(|b| match b {
            Binding::Public(p) if Arc::ptr_eq(&p.home,home) => Some(p),
            _ => None,
        })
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
    fn bind(&self, user: &Binding<K>, inputs: &[Input]) -> Result<Vec<Option<Arc<Asked<K>>>>,&'static str> {
        let at = user.scope().layout().at();
        let mut bound = Vec::with_capacity(if matches!(user,Binding::Public(_)) { inputs.len() } else { 0 });
        for input in inputs {
            let held = if input.scope == at { user } else {
                self.scopes.iter().find(|b| b.scope().layout().at() == input.scope).ok_or("input in a scope not held")?
            };
            let Some((slot,..)) = held.get(input.slot) else { return Err("input not asked") };
            if slot.result.get().is_none() && !self.waits((input.scope,input.slot)) { return Err("input not asked") }
            let Binding::Public(of) = user else { continue };
            let Binding::Public(home) = held else { bound.push(None); continue };
            if home.home.born > of.home.born { return Err("input in a scope not held"); }
            bound.push(home.slots[input.slot as usize].get().cloned());
        }
        Ok(bound)
    }

    /// A slot that another region asked first is asked here. Its inputs were bound then: those
    /// in scopes this region holds it has asked too, and the others it makes with the slot.
    /// True if it has to make one.
    fn join(&self, asked: &Asked<K>) -> Result<bool,&'static str> {
        let mut far = false;
        if asked.made() { return Ok(far); }
        for input in asked.bound().iter().flatten().filter(|input| !input.made()) {
            match self.holds(&input.home) {
                Some(held) if self.waits((held.home.scope.layout().at(),input.i)) => {}
                Some(_) => return Err("input not asked"),
                None => far = true,
            }
        }
        Ok(far)
    }

    fn waits(&self, id: Id) -> bool { self.waiting.iter().rev().any(|asked| *asked == id) }

    /// The unmade inputs of an unmade slot in scopes the region does not hold. It waits for the
    /// others by number.
    fn beyond(&self, asked: &Asked<K>) -> SmallVec<[Arc<Asked<K>>;2]> {
        if asked.made() { return SmallVec::new(); }
        let Some(inputs) = &asked.inputs else { return SmallVec::new() };
        lock(inputs).iter().flatten().filter(|input| !input.made() && self.holds(&input.home).is_none()).cloned().collect()
    }

    /// Every slot the region may have to make: those it waits for, and before each the unmade
    /// slots it reads in scopes the region does not hold.
    fn spots(&self, f: &mut impl FnMut(Spot<'_, K>)) {
        #[cfg(all(test,not(loom)))]
        VISITS.update(|n| n+1);
        for &(at,i) in &self.waiting {
            let b = self.binding(at);
            if self.far && let Some(asked) = b.asked(i) { self.below(asked,f); }
            f(b.spot(i).unwrap());
        }
    }

    fn below(&self, asked: &Asked<K>, f: &mut impl FnMut(Spot<'_, K>)) {
        for input in self.beyond(asked) {
            self.below(&input,f);
            f(Spot::far(&input));
        }
    }

    fn runnable(&self, spot: Spot<'_, K>) -> bool {
        spot.slot.result.get().is_some() || self.ready(spot)
    }

    #[inline]
    fn ready(&self, spot: Spot<'_, K>) -> bool {
        let spec = spot.spec();
        let bound = spot.asked.and_then(|a| a.inputs.as_ref()).map(lock);
        // The maker sets the result before it lets the inputs go.
        if spot.slot.result.get().is_some() { return true; }
        let mut ready = true;
        for (k,input) in spec.inputs.iter().enumerate() {
            let from = match bound.as_ref().and_then(|b| b.get(k)).and_then(Option::as_ref) {
                Some(b) => &b.cell.slot,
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
    pub fn enabled(&self, shared: &Slab<Entry<K>>, io: &Io<K>) -> (bool,bool) {
        let mut enabled = self.fresh;
        let mut subscribed = false;
        let private = !self.shared();
        self.spots(&mut |spot| {
            if let Some(c) = spot.cell {
                subscribed = true;
                if shared[c.id()].making { return; }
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

    pub fn unwatch(&self, io: &mut Io<K>, shared: &mut Slab<Entry<K>>) {
        let pos = self.pos();
        self.spots(&mut |spot| {
            if let Some(c) = spot.cell { shared[c.id()].waiters.retain(|p| *p != pos); }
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

    // Until publication only this lease can name the declaration. All
    // unsealed pins outside the directory belong to those local handles.
    // Transfer them without a second pin, including any More edges.
    fn exports(&mut self) -> Vec<Entry<K>> {
        std::mem::take(&mut self.local).into_iter().map(|((at,i),pins)| {
            let asked = self.binding(at).asked(i).unwrap();
            let cell = &asked.cell;
            let spec = asked.home.scope.layout().get(i).unwrap();
            Entry {
                cover:spec.reach.clone(), aliased:spec.aliased, cell:cell.clone(), maker:Arc::downgrade(asked),
                pins, making:false, waiters:vec![],
            }
        }).collect()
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
                job.far |= !job.beyond(asked).is_empty();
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
