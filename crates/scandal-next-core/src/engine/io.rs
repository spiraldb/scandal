//! Disjoint pinned intervals. Intervals split at demand boundaries.
//! All slices of a flight share its one backing and reservation.
use std::collections::BTreeMap;
use rustc_hash::FxHashMap;
use std::sync::{Arc,OnceLock};
use smallvec::SmallVec;
use slab::Slab;
use crate::Bank;
use crate::seam::{Buffer, Failure, File, Kinds, Read, Reply, Route, Source, Span};
use super::{Charge, Enqueue, Gate, Live, Park, Position, State};
use std::sync::atomic::Ordering::Relaxed;

use super::extents::{Extents,Ranges};

pub(super) type Address = (Source,u64);
// An exact reply stays inline. Only slices need a shared allocation.
pub(super) enum Landed<K: Kinds> {
    Whole(Backing<K>),
    Shared(Arc<Backing<K>>),
}

pub(super) type Parts<K> = SmallVec<[(Part<K>,u64);1]>;
pub(super) enum Part<K: Kinds> {
    Whole(K::Bytes),
    Slice(Arc<Backing<K>>),
}
type Bytes<K> = Result<<K as Kinds>::Bytes,Failure<K>>;

pub(super) struct Backing<K: Kinds> {
    span: Span,
    bytes: Bytes<K>,
    _charge: Option<Charge>,
}

impl<K: Kinds> Backing<K> {
    /// Combine refunds only when the last slice is actually leaving.
    pub fn refund(retired: Vec<Landed<K>>) {
        let mut refund: Option<Charge> = None;
        for backing in retired {
            let last = match backing {
                Landed::Whole(b) => Some(b),
                Landed::Shared(b) => Arc::into_inner(b),
            };
            if let Some(b) = last
                && let Some(mut charge) = b._charge {
                if let Some(total) = &mut refund {
                    total.1 += std::mem::take(&mut charge.1);
                } else { refund = Some(charge); }
            }
        }
    }
}

pub(super) struct Device<K: Kinds> {
    parts: OnceLock<Parts<K>>,
    pub failure: Answer<K>,
}

impl<K: Kinds> Default for Device<K> {
    fn default() -> Self { Self { parts: OnceLock::new(), failure: Arc::default() } }
}

pub(super) enum Edge<K: Kinds> {
    Hit(Span,K::Bytes, Option<Arc<Charge>>),
    Device(Span, Device<K>, usize),
}

impl<K: Kinds> Edge<K> {
    pub fn ready(&self) -> bool {
        match self {
            Self::Hit(..) => true,
            Self::Device(_, parts,_) => parts.parts.get().is_some() || parts.failure.get().is_some(),
        }
    }

    pub fn failure(&self) -> Option<&Failure<K>> {
        let Self::Device(_,answer,_) = self else { return None };
        answer.failure.get()
    }

    pub fn bytes(&self) -> Bytes<K> {
        let Self::Device(span, parts,_) = self else {
            let Self::Hit(_,bytes, _charge) = self else { unreachable!() };
            return Ok(bytes.clone());
        };
        if let Some(error) = parts.failure.get() { return Err(error.clone()); }
        let slices = parts.parts.get().unwrap();
        if let [(Part::Whole(bytes),_)] = slices.as_slice() { return Ok(bytes.clone()); }
        let mut at = span.bytes.start;
        let mut pieces = SmallVec::<[_;1]>::new();
        for (part,limit) in slices {
            let part = match part {
                Part::Whole(bytes) => {
                    pieces.push(bytes.clone());
                    at = *limit;
                    continue;
                }
                Part::Slice(b) => b,
            };
            let bytes = part.bytes.as_ref().map_err(Clone::clone)?;
            let end = span.bytes.end.min(*limit);
            let start = part.span.bytes.start;
            pieces.push(if start == at && end == part.span.bytes.end { bytes.clone() }
                else { bytes.slice((at-start) as usize..(end-start) as usize) });
            at = end;
        }
        if pieces.len() == 1 { return Ok(pieces.pop().unwrap()); }
        Ok(K::Bytes::concat(&pieces))
    }
}

pub(super) enum Status<K: Kinds> {
    Missing(File),
    Flying(Position, u64), // issuing region and next wanted offset
    Known(Landed<K>),
}

pub(super) struct Extent<K: Kinds> {
    pub end: u64,
    pub ahead: bool,
    pub users: SmallVec<[Position;1]>,
    holds: SmallVec<[Answer<K>;1]>,
    binding: u64,
    pub status: Status<K>,
}

// The same answer follows a pin through every split. A failed piece
// completes its original answers and leaves the index immediately.
pub(super) type Answer<K> = Arc<OnceLock<Failure<K>>>;
pub(super) type Pins<K> = Vec<(Span,Answer<K>)>;

pub(super) struct Io<K: Kinds> {
    pub spans: Extents<K>,
    /// Outstanding pieces by issuing region. A join can cover several.
    pub flying: BTreeMap<Position,usize>,
    pub owners: u64,
    binding: Vec<(u64,Vec<Span>)>,
    pub issued: u64,
    // Unclaimed bets include flights. A real consumer refunds the risk
    // on its exact subrange. Unclaimed releases spend the allowance.
    pub risk: u64,
    pub wasted: u64,
    pub holes: Vec<super::issue::Hole>,
    pub groups: Vec<super::issue::Group>,
}

impl<K: Kinds> Default for Io<K> {
    fn default() -> Self { Self { owners: 0, binding: vec![], spans: Extents::new(), flying: BTreeMap::new(), issued: 0, risk: 0, wasted: 0, holes: vec![], groups: vec![] } }
}

impl<K: Kinds> Io<K> {
    fn split(v: &mut Ranges, entries: &mut Slab<Extent<K>>, at: u64, flying: &mut BTreeMap<Position,usize>) -> usize {
        let i = v.partition_point(|(a,..)| *a < at);
        if i == 0 || entries[v[i-1].1].end <= at { return i; }
        let e = &mut entries[v[i-1].1];
        let status = match &mut e.status {
            Status::Missing(file) => Status::Missing(file.clone()),
            Status::Flying(park,next) => {
                *flying.get_mut(park).unwrap() += 1;
                Status::Flying(*park,std::mem::replace(next,at))
            }
            Status::Known(Landed::Shared(b)) => Status::Known(Landed::Shared(b.clone())),
            Status::Known(landed @ Landed::Whole(_)) => {
                let Landed::Whole(b) = landed else { unreachable!() };
                let shared = Arc::new(Backing {
                    span: b.span.clone(),
                    bytes: std::mem::replace(&mut b.bytes,Err(Failure::Dropped(b.span.clone()))),
                    _charge: b._charge.take(),
                });
                *landed = Landed::Shared(shared.clone());
                Status::Known(Landed::Shared(shared))
            }
        };
        let right = Extent { ahead: e.ahead, end: e.end, users: e.users.clone(), holds: e.holds.clone(), binding: e.binding, status };
        e.end = at;
        v.split(i,at,entries.insert(right));
        i
    }

    pub fn pin(&mut self, edge: &mut Edge<K>, files: &FxHashMap<Source,File>, pins: &mut Pins<K>) {
        let Edge::Device(span,answer,first) = edge else { return };
        if *first != usize::MAX { return; }
        *first = self.hold(span,files,pins,Some(answer.failure.clone()));
        self.resolve(edge);
    }

    pub fn hold(&mut self, span:&Span, files:&FxHashMap<Source,File>, pins:&mut Pins<K>, demand:Option<Answer<K>>) -> usize {
        let ahead = demand.is_none();
        let answer = demand.unwrap_or_default();
        let v = self.spans.by_source.source(span.source);
        let entries = &mut self.spans.entries;
        let mut at = span.bytes.start;
        let mut i = Self::split(v,entries,at,&mut self.flying);
        if i < v.len() { Self::split(v,entries,span.bytes.end,&mut self.flying); }
        let mut first = usize::MAX;
        while at < span.bytes.end {
            if i == v.len() || v[i].0 != at {
                let end = v.get(i).map_or(span.bytes.end, |(a,..)| (*a).min(span.bytes.end));
                v.insert(i,(at,entries.insert(Extent { ahead: false, end, users: SmallVec::new(), holds: SmallVec::new(), binding: 0,
                    status: Status::Missing(files[&span.source].clone()) }),end,!ahead));
            }
            if !ahead { v.pay(i); }
            if at == span.bytes.start { first = v[i].1; }
            let e = &mut entries[v[i].1];
            e.holds.push(answer.clone());
            if !ahead && std::mem::take(&mut e.ahead) { self.risk -= e.end-at; }
            at = e.end;
            i += 1;
        }
        pins.push((span.clone(),answer));
        first
    }

    pub fn resolve(&self, edge: &Edge<K>) -> bool {
        let Edge::Device(span,parts,first) = edge else { return true };
        if parts.parts.get().is_some() || parts.failure.get().is_some() { return true; }
        let mut found = Parts::new();
        let mut at = span.bytes.start;
        while at < span.bytes.end {
            // Binding splits both endpoints and retains every boundary.
            let e = if at == span.bytes.start { &self.spans.entries[*first] }
                else { &self.spans[&(span.source,at)] };
            match &e.status {
                Status::Known(Landed::Whole(b)) => {
                    found.push((Part::Whole(b.bytes.as_ref().unwrap().clone()),e.end));
                }
                Status::Known(Landed::Shared(b)) => {
                    if let Some((Part::Slice(last),end)) = found.last_mut() && Arc::ptr_eq(last,b) {
                        *end = e.end;
                    } else { found.push((Part::Slice(b.clone()),e.end)); }
                }
                _ => return false,
            }
            at = e.end;
        }
        parts.parts.get_or_init(|| found);
        true
    }

    // A concurrent lease can already have received Slots or More and
    // still be looking up resident spans. Lend immutable bytes through
    // those binds. A failure has no backing and dies with its last user.
    pub fn finish(&mut self, worker: usize, retired: &mut Vec<Landed<K>>) {
        let bit = 1u64 << worker;
        self.owners &= !bit;
        // Each set of pins belongs to the leases out when it was released.
        // A later lease reusing the worker number cannot prolong that set.
        for (owners,_) in &mut self.binding { *owners &= !bit; }
        // Older sets are subsets of newer ones. Coalescing equal neighbours
        // bounds the number of masks by the number of active workers.
        self.binding.dedup_by(|new,old| {
            if new.0 != old.0 { return false; }
            if new.1.len() > old.1.len() { std::mem::swap(&mut old.1,&mut new.1); }
            old.1.append(&mut new.1);
            true
        });
        for (_,pins) in self.binding.extract_if(..,|(owners,_)| *owners == 0) {
            for span in pins {
                let mut at = span.bytes.start;
                while at < span.bytes.end {
                    let key = (span.source,at);
                    let e = self.spans.get_mut(&key);
                    at = e.end;
                    e.binding -= 1;
                    if e.binding == 0 && e.holds.is_empty() {
                        let Status::Known(b) = self.spans.remove(&key).status else { unreachable!() };
                        retired.push(b);
                    }
                }
            }
        }
    }

    // A success can lose its last holder on either side of landing.
    fn lend(&mut self, key: Address) {
        let e = self.spans.get_mut(&key);
        e.binding += 1;
        if self.binding.last().is_none_or(|(mask,_)| *mask != self.owners) {
            self.binding.push((self.owners,vec![]));
        }
        self.binding.last_mut().unwrap().1.push(Span::new(key.0,key.1..e.end));
    }

    // On failure the first index may already belong to a retry. Follow
    // only surviving pieces of this pin, never a replacement at the same offset.
    pub fn remaining(&self, span:&Span, answer:&Answer<K>) -> Vec<Address> {
        let Some(v) = self.spans.by_source.0.get(&span.source) else { return vec![] };
        let i = v.partition_point(|&(start,..)| start < span.bytes.start);
        v[i..].iter().take_while(|(start,..)| *start < span.bytes.end)
            .filter(|(_,id,..)| self.spans.entries[*id].holds.iter().any(|a| Arc::ptr_eq(a,answer)))
            .map(|(start,..)| (span.source,*start)).collect()
    }

    pub fn release(&mut self, pins: &[(Span,Answer<K>)], retired: &mut Vec<Landed<K>>) {
        retired.reserve(pins.len());
        for (span,answer) in pins {
            if answer.get().is_some() {
                for key in self.remaining(span,answer) { self.unpin(key,answer,retired); }
            } else {
                let mut at = span.bytes.start;
                while at < span.bytes.end {
                    at = self.unpin((span.source,at),answer,retired);
                }
            }
        }
    }

    fn unpin(&mut self, key:Address, answer:&Answer<K>, retired:&mut Vec<Landed<K>>) -> u64 {
        let e = self.spans.get_mut(&key);
        let at = e.end;
        let i = e.holds.iter().position(|a| Arc::ptr_eq(a,answer)).unwrap();
        e.holds.swap_remove(i);
        if e.holds.is_empty() {
            if std::mem::take(&mut e.ahead) { self.wasted += at-key.1; }
            if self.owners != 0 && matches!(e.status,Status::Known(_)) {
                self.lend(key);
            } else if e.binding == 0 && !matches!(e.status,Status::Flying(..))
                && let Status::Known(b) = self.spans.remove(&key).status {
                retired.push(b);
            }
        }
        at
    }

    fn settle(&mut self, backing: Backing<K>, users: &mut SmallVec<[Position;4]>, retired: &mut Vec<Landed<K>>) {
        let span = backing.span.clone();
        let first = self.spans.index_of((span.source,span.bytes.start));
        let exact = backing.bytes.is_err() || self.spans.entries[first].end == span.bytes.end;
        let mut backing = if exact { Some(Landed::Whole(backing)) }
            else { Some(Landed::Shared(Arc::new(backing))) };
        let mut at = span.bytes.start;
        while at < span.bytes.end {
            let key = (span.source,at);
            let index = if at == span.bytes.start { first } else { self.spans.index_of(key) };
            let e = &mut self.spans.entries[index];
            // Follow demand boundaries, skipping padding even when a
            // different read has since been issued inside that gap.
            let Status::Flying(park,next) = e.status else { unreachable!() };
            let left = self.flying.get_mut(&park).unwrap();
            *left -= 1;
            if *left == 0 { self.flying.remove(&park); }
            at = next;
            for user in e.users.drain(..) {
                if users.last() != Some(&user) { users.push(user); }
            }
            if let Some(Landed::Whole(Backing { bytes: Err(error),.. })) = &backing {
                for answer in &e.holds { answer.get_or_init(|| error.clone()); }
                if e.ahead { self.wasted += e.end-key.1; }
                self.spans.remove(&key);
                continue;
            }
            if e.holds.is_empty() && self.owners == 0 {
                self.spans.remove(&key);
                continue;
            }
            let landed = if at == span.bytes.end { backing.take().unwrap() }
                else {
                    let Some(Landed::Shared(b)) = &backing else { unreachable!() };
                    Landed::Shared(b.clone())
                };
            e.status = Status::Known(landed);
            if e.holds.is_empty() { self.lend(key); }
        }
        if let Some(b) = backing { retired.push(b); }
    }
}

impl<K: Kinds,T: Send + 'static> Route<K> for Gate<K,T> {
    fn ask(self: Arc<Self>, now: u64) -> Vec<Read<K>> {
        let mut state = self.enter();
        let State::Live(live) = &mut *state else { return vec![] };
        let mut exchange = super::schedule::Exchange::new(&self.bank);
        let reads = self.issue(live,now,&mut exchange);
        self.finish(live,None,&mut exchange);
        reads
    }

    fn land(self: Arc<Self>, replies: Vec<Reply<K>>) {
        let last = replies.last().unwrap();
        let now = last.now;
        let timed = !matches!(last.result,Err(Failure::Dropped(_)));
        let count = replies.len();
        let landed:usize = replies.iter().map(|r| r.span.len() as usize).sum();
        let mut late = Vec::new();
        let mut state = self.enter();
        let mut exchange = super::schedule::Exchange::new(&self.bank);
        let mut refund = 0;
        let mut users = SmallVec::new();
        let flying = match &*state { State::Live(live) => live.io.flying.len(), _ => 0 };
        for reply in replies {
            let n = reply.span.len() as usize;
            let charge = if reply.result.is_ok() {
                self.config.link.land(n as u64,reply.issued,reply.started,reply.now);
                Some(Charge::direct(&self.balance,n,true))
            } else { refund += n; None };
            let b = Backing { span: reply.span, bytes: reply.result, _charge: charge };
            if let State::Live(live) = &mut *state {
                live.io.settle(b,&mut users,&mut live.retired.bytes);
            } else { late.push(Landed::Whole(b)); }
        }
        if let State::Live(live) = &mut *state {
            if timed { live.rates.landed(now,flying-live.io.flying.len()); }
            users.sort_unstable();
            users.dedup();
            let before = live.ready.len();
            for pos in users { live.recheck(pos,false); }
            if refund != 0 { live.work.forget(&mut live.retired); }
            self.wakes.fetch_add((live.ready.len()-before) as u64,Relaxed);
            self.finish(live,None,&mut exchange);
        }
        // Register any newly eligible issuer before freeing capacity.
        // The device itself may consume that turn, with no worker wake.
        let count = {
            let (bank,_) = exchange.sample();
            #[cfg(feature="counts")]
            { bank.balance.bytes.fetch_sub(refund,Relaxed); }
            bank.flying -= landed;
            bank.give(refund);
            bank.landed(count)
        };
        drop(exchange);
        drop(state);
        Backing::refund(late);
        Bank::refill(&self.bank,count,now)
    }
}

impl<K: Kinds,T> Live<K,T> {
    pub fn park(&mut self, prepared: super::region::Prepared<K,T>) {
        let job = &prepared.0.job;
        // A parked open may still divide. Price the output only once
        // its rows are committed to an emit.
        if self.rates.weight == 0 && self.output_width != 0 && job.awaiting_output() {
            let rows = job.region.rows.end-job.region.rows.start;
            self.rates.weight = self.output_width.saturating_mul(rows as usize);
        }
        if job.enabled(&self.io).0 {
            self.ready.enqueue(job.pos(),prepared.0.job);
        } else {
            let park = Park::register(prepared,&mut self.io);
            let queue = if park.reads.is_empty() { &mut self.blocked } else { &mut self.parked };
            queue.enqueue(park.job.pos(),park);
        }
    }

    pub fn refresh(&mut self, users: Vec<Position>) {
        for pos in users { self.recheck(pos,true); }
    }

    fn recheck(&mut self, pos: Position, refresh: bool) {
        let Some((queue,i)) = [&mut self.parked,&mut self.blocked].into_iter().find_map(|q|
            q.binary_search_by(|(p,_)| pos.cmp(p)).ok().map(|i| (q,i))) else { return };
        let (ready,subscribed) = if refresh { (false,true) } else { queue[i].1.job.enabled(&self.io) };
        if !ready && !refresh { return }
        let job = queue.remove(i).1.job;
        if subscribed { job.unwatch(&mut self.io); }
        if ready { self.ready.enqueue(pos,job); } else { self.park(Park::prepare(job)); }
    }
}

#[cfg(test)]
#[path="io_tests.rs"]
mod tests;
