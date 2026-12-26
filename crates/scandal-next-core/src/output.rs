//! Workers move whole exploration tokens. A packet can keep cuts and tasks,
//! never finishes. Exchange accepts already made results together and commits
//! them before returning. A single finish uses the same path.
//!
//! The window is in root addresses. Only the last unsplit suffix can start
//! beyond it. That cursor cannot be explored until the head moves.
use std::collections::VecDeque;
use std::mem;
use std::ops::Range;
use std::sync::{Arc, Weak};
use std::sync::atomic::Ordering::Acquire;
use std::task::Poll;

use crate::event::EventCount;
use crate::seam::{Batch, Failure, Kinds, Selection};

mod live;
mod state;
use state::{Run, Shared};

#[cfg(test)]
mod tests;

type Item<K> = Result<Batch<K>, Failure<K>>;
/// A slot failure belongs to its region. A direct frontier failure ends
/// the scan when its region reaches the front of the output queue.
#[derive(Debug)]
pub enum Error<K: Kinds> {
    Region(Failure<K>),
    Terminal(Failure<K>),
}

impl<K: Kinds> Error<K> {
    fn terminal(error: Failure<K>) -> Box<Self> { Box::new(Self::Terminal(error)) }
    fn into_failure(self) -> Failure<K> {
        match self { Self::Region(e) | Self::Terminal(e) => e }
    }
}

/// A closed region supplied by a scope. The empty success emits nothing.
pub type Finish<K,T> = (Rows<K,T>,Result<Option<Batch<K>>,Box<Error<K>>>);
// Preserve the allocation and release the weak references together at the
// consumer. Dropping them on many producers bounces the scan counter.
type Close<K,T> = (Range<u64>, Option<Result<Batch<K>,Box<Error<K>>>>, (Weak<Shared<K,T>>,Option<Arc<crate::scope::Charge>>));

/// Stop after the first whole batch that reaches this many rows.
/// Any final slicing belongs to the consumer.
pub struct Limit { pub rows: u64 }

/// A scope's region token owns its rows through offer, claim and execution.
pub trait Token<K: Kinds>: Sized {
    fn rows(&self) -> &Rows<K,Self>;
    fn rank(&self) -> u64 { self.rows().range.start }
    const BACKPRESSURE: bool = false;
}

pub struct Output<K: Kinds,T: Token<K>> {
    shared: Arc<Shared<K,T>>,
}

/// The sole right to settle a range. A queued token must not keep its own
/// queue alive. Dropping one after withdrawal or scan destruction is inert.
#[must_use]
pub struct Rows<K: Kinds,T: Token<K>> {
    range: Range<u64>,
    owner: Weak<Shared<K,T>>,
    pub(crate) charge: Option<Arc<crate::scope::Charge>>,
}

impl<K: Kinds,T: Token<K>> std::fmt::Debug for Rows<K,T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.range.fmt(f) }
}

impl<K: Kinds,T: Token<K>> Rows<K,T> {
    pub fn range(&self) -> Range<u64> { self.range.clone() }

    pub fn wanted(&self) -> bool {
        self.owner.upgrade().is_some_and(|s| s.wants(&self.range))
    }

    fn check(&self, p: &Packet<K,T>) {
        assert_eq!(self.owner.as_ptr(), Arc::as_ptr(&p.owner.shared), "foreign token");
    }

    /// An edge-crossing physical unit is legal. Return the untouched
    /// remainder for re-offer if the cut would open another one.
    pub fn split(mut self, at: u64, p: &mut Packet<K,T>) -> Result<(Self,Self),Self> {
        self.check(p);
        let s = &p.owner.shared;
        let edge = s.edge();
        if at <= self.range.start || at >= self.range.end || self.range.start >= edge
            || (at >= edge && self.range.end != s.end) {
            return Err(self);
        }
        p.cuts.push(at);
        let end = mem::replace(&mut self.range.end,at);
        let right = Self { range: at..end, owner: self.owner.clone(), charge: None };
        Ok((self,right))
    }

    pub fn finish(self, result: Result<Option<Batch<K>>,Failure<K>>, p: &mut Packet<K,T>) {
        p.exchange(vec![(self,result.map_err(Error::terminal))],0);
    }
}

impl<K: Kinds,T: Token<K>> Drop for Rows<K,T> {
    fn drop(&mut self) {
        if !self.range.is_empty() && let Some(shared) = self.owner.upgrade()
            && shared.wants(&self.range) {
            let range = self.range();
            let mut p = Output { shared }.packet();
            p.transfer(VecDeque::from([(range.clone(),Some(Err(Error::terminal(Failure::Lost(range)))),Default::default())]),false,0);
        }
    }
}

impl<K: Kinds,T: Token<K>> Output<K,T> {
    pub fn open(rows: Range<u64>, ordered: bool, limit: Option<Limit>, window: u64,
                events: Arc<EventCount>) -> (Self,Option<Rows<K,T>>) {
        let shared = Arc::new(Shared::new(rows.clone(),ordered,limit,window,events));
        let root = (!shared.ended()).then(|| Rows { range: rows, owner: Arc::downgrade(&shared), charge: None });
        (Self { shared }, root)
    }

    pub fn packet(&self) -> Packet<K,T> {
        Packet { owner: Self { shared: self.shared.clone() }, revision: 0, cuts: vec![], offered: vec![], local: VecDeque::new() }
    }

    /// Independent scheduling samples. Exchange rechecks the window.
    pub fn head(&self) -> Option<u64> {
        let at = self.shared.view.head.load(Acquire);
        (at != u64::MAX).then_some(at)
    }
    pub fn open_regions(&self) -> usize { self.shared.view.open.load(Acquire) }
    pub fn waiting(&self) -> usize { self.shared.view.waiting.load(Acquire) }
    pub fn ready(&self) -> usize { self.shared.ready.0.load(Acquire) }
    pub fn ended(&self) -> bool { self.shared.ended() }

    pub fn cancel(&self, error: Failure<K>) {
        let mut pending = Some(error);
        self.shared.change(false, |s,d| if !s.live.is_empty() { s.cancel(pending.take().unwrap(),d) });
    }

    /// Advice withdraws whole regions. It is ignored under a hard limit.
    pub fn tighten(&self, selection: K::Selection) {
        self.shared.change(false, |s,d| s.tighten(&selection,d));
    }

    /// One look. A terminal failure is the last item. Ready(None) means drained.
    pub fn next(&self) -> Poll<Option<Item<K>>> {
        self.shared.take(false).map(|mut items| items.next())
    }

    /// Detach all ready runs in one section. Pending means the scan is
    /// live but empty. An empty ready iterator is the end.
    pub fn drain(&self) -> Poll<impl Iterator<Item=Item<K>>> {
        self.shared.take(true)
    }
}

pub struct Packet<K: Kinds,T: Token<K>> {
    owner: Output<K,T>,
    revision: u64,
    cuts: Vec<u64>,
    offered: Vec<T>,
    local: VecDeque<T>,
}

impl<K: Kinds,T: Token<K>> Packet<K,T> {
    pub fn offer(&mut self, token: T) {
        token.rows().check(self);
        self.offered.push(token);
    }

    /// Start the entire claimed packet, swapping in an empty buffer for
    /// the next claim. Use pop when only one task can start.
    pub fn start(&mut self, jobs: &mut VecDeque<T>) {
        assert!(jobs.is_empty());
        mem::swap(jobs,&mut self.local);
        if self.owner.ended() { jobs.clear(); }
        else if self.revision != self.owner.shared.revision() {
            jobs.retain(|t| self.owner.shared.wants(&t.rows().range));
        }
    }

    pub fn pop(&mut self) -> Option<T> {
        while let Some(t) = self.local.pop_front() {
            if !self.local.is_empty() && self.owner.waiting() == 0 { self.flush(); }
            if !self.owner.ended() && (self.revision == self.owner.shared.revision()
                || self.owner.shared.wants(&t.rows().range)) { return Some(t); }
        }
        None
    }

    pub fn flush(&mut self) {
        if !self.empty() { self.transfer(Run::new(),false,0); }
    }

    fn empty(&self) -> bool {
        self.cuts.is_empty() && self.offered.is_empty() && self.local.is_empty()
    }

    /// Publish together and take at most what can start this turn. Only
    /// a pure claim can return busy. No result survives in the packet.
    pub fn exchange(&mut self, made: Vec<Finish<K,T>>, room: usize) -> bool {
        if made.is_empty() && self.empty() && (room == 0 || self.owner.waiting() == 0) { return true; }
        let mut whole = !made.is_empty();
        let mut end = None;
        let done: Vec<_> = made.into_iter().map(|(mut row,result)| {
            row.check(self);
            let range = mem::take(&mut row.range);
            let item = match result {
                Ok(Some(b)) if b.rows.clip(&range) != b.rows =>
                    Some(Err(Error::terminal(Failure::Stuck(range.clone(),"closed with rows outside the region")))),
                other => other.transpose(),
            };
            whole &= matches!(item,Some(Ok(_))) && end.is_none_or(|e| e == range.start);
            end = Some(range.end);
            (range,item,(mem::take(&mut row.owner),row.charge.take()))
        }).collect();
        self.transfer(done.into(),whole,room)
    }

    fn transfer(&mut self, mut done: Run<K,T>, whole: bool, room: usize) -> bool {
        let shared = &self.owner.shared;
        let attempt = done.is_empty() && self.empty();
        self.local.reserve(room.min(self.owner.waiting()).saturating_sub(self.local.len()));
        let ok = shared.change(attempt, |s,d| {
            if s.live.is_empty() { return; }
            let span = (whole && s.bound.is_none()).then(|| done[0].0.start..done.back().unwrap().0.end);
            for at in self.cuts.drain(..) {
                if span.as_ref().is_none_or(|r| at <= r.start || at >= r.end) {
                    s.live.cut(at,s.bound.as_ref());
                }
            }
            for t in self.offered.drain(..).chain(self.local.drain(..)) {
                if s.wants(&t.rows().range) { s.offer(t); }
                else { d.tasks.push(t); }
            }
            if let Some(r) = span {
                s.close(&r,mem::take(&mut done),d);
            } else {
                for (r,item,owner) in &mut done {
                    if !s.wants(r) {
                        s.live.cut(r.start,s.bound.as_ref());
                        s.live.cut(r.end,s.bound.as_ref());
                    } else {
                        let run = item.take().map(|x| VecDeque::from([(r.clone(),Some(x),mem::take(owner))])).unwrap_or_default();
                        s.close(r,run,d);
                        if s.live.is_empty() { break; }
                    }
                }
            }
            s.advance(d);
            if room > 0 && !s.live.is_empty() {
                // Admission already checked advice. Recheck only if it
                // changes between this claim and the start of work.
                self.revision = shared.revision();
                let n = s.waiting(shared.window);
                let take = room.min(n.div_ceil(2));
                self.local.extend(s.frontier.drain(..take));
            }
        });
        if self.owner.ended() {
            self.cuts.clear();
            self.offered.clear();
            self.local.clear();
        }
        ok
    }
}

impl<K: Kinds,T: Token<K>> Drop for Packet<K,T> {
    fn drop(&mut self) { self.flush(); }
}
