//! The frontier and the host's delivery queue. One worker owns a packet.
//! Flush before parking, returning a turn, or waiting for a change of head.
//!
//! Open gives the root directly to its owner. For deferred exploration,
//! offer it with its continuation to a packet and flush. Exchange publishes
//! a worker's changes and claims the next packet in one try-lock. Pop gives
//! the worker each range with its continuation. A split records a boundary,
//! so either child can finish elsewhere before the boundary is published.
//!
//! The lock protects the order in which results become deliverable. No
//! worker holds it while exploring or making values. The host drains next
//! through the terminal item (if any), even after ended becomes true.
use std::collections::VecDeque;
use std::mem;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire, Release};

use arc_swap::ArcSwapOption;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::{Mutex, atomic::{AtomicBool, AtomicU64, AtomicUsize}};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Mutex, atomic::{AtomicBool, AtomicU64, AtomicUsize}};

use crate::Counted;
use crate::seam::{Batch, Failure, Kinds, Selection, Value};

mod live;
mod state;
use state::{Discard, State};

#[cfg(test)]
mod tests;

type Item<K> = Result<Batch<K>, Failure<K>>;
// Keep the largest failure (a work key) out of every successful batch.
type Close<K> = (Range<u64>, Option<Result<Batch<K>,Box<Failure<K>>>>);

/// T is the frontier's continuation, moved with its region, never inspected.
#[repr(align(64))]
pub struct Output<K: Kinds, T = ()> {
    shared: Arc<Shared<K,T>>,
}

// Keep polling off both the mutex and the worker's reference count.
#[repr(align(64))]
struct Published {
    head: AtomicU64,
    open: AtomicUsize,
    waiting: AtomicUsize,
    first: AtomicU64,
    ready: AtomicUsize,
}

#[repr(align(64))]
struct Interest<S> {
    ended: AtomicBool,
    tightened: AtomicBool,
    bound: ArcSwapOption<S>,
}

struct Shared<K: Kinds, T> {
    state: Mutex<State<K,T>>,
    view: Published,
    interest: Interest<K::Selection>,
}

/// The sole right to settle a range. The extra indirection keeps the Arc
/// counter local to the claiming worker even when it cuts many children.
#[must_use]
pub struct Rows<K: Kinds, T = ()> {
    range: Range<u64>,
    owner: Option<Arc<Output<K,T>>>,
}

impl<K: Kinds, T> Rows<K,T> {
    pub fn range(&self) -> Range<u64> { self.range.clone() }

    /// A scheduling hint. Publication checks the current bound again.
    pub fn wanted(&self) -> bool {
        self.owner.as_ref().unwrap().wants(&self.range)
    }

    fn consume(mut self, packet: &Packet<K,T>) -> Range<u64> {
        assert!(Arc::ptr_eq(&self.owner.as_ref().unwrap().shared, &packet.owner.shared));
        self.owner.take();
        self.range.clone()
    }

    pub fn split(self, at: u64, p: &mut Packet<K,T>) -> Option<(Self,Self)> {
        if at <= self.range.start || at >= self.range.end {
            let error = Failure::Stuck(self.range(), "a cut must lie inside the region");
            self.fail(error, p);
            return None;
        }
        let range = self.consume(p);
        p.cuts.push(at);
        Some((p.rows(range.start..at), p.rows(at..range.end)))
    }

    /// Stage a close. A missing value emits nothing, even for nonempty rows.
    pub fn finish(self, rows: K::Selection, value: Option<Value>, p: &mut Packet<K,T>) {
        let result = if rows.clip(&self.range) != rows {
            Some(Err(Failure::Stuck(self.range(), "closed with rows outside the region")))
        } else {
            value.filter(|_| rows.count() != 0).map(|value| Ok(Batch { rows, value }))
        };
        let range = self.consume(p);
        p.record(range,result);
    }

    pub fn fail(self, error: Failure<K>, p: &mut Packet<K,T>) {
        let range = self.consume(p);
        p.record(range,Some(Err(error)));
    }
}

impl<K: Kinds,T> Drop for Rows<K,T> {
    fn drop(&mut self) {
        if let Some(o) = &self.owner && o.wants(&self.range) {
            let mut p = o.packet();
            p.record(self.range(),Some(Err(Failure::Lost(self.range()))));
        }
    }
}

impl<K: Kinds,T> Output<K,T> {
    /// An empty range or a zero limit returns an already ended output.
    pub fn open(rows: Range<u64>, ordered: bool, limit: Option<u64>) -> (Self, Option<Rows<K,T>>) {
        let ended = rows.is_empty() || limit == Some(0);
        let shared = Arc::new(Shared {
            state: Mutex::new(State::new(rows.clone(), ordered, limit, ended)),
            view: Published {
                head: AtomicU64::new(if ended { u64::MAX } else { rows.start }),
                open: AtomicUsize::new(usize::from(!ended)),
                waiting: AtomicUsize::new(0),
                first: AtomicU64::new(u64::MAX),
                ready: AtomicUsize::new(0),
            },
            interest: Interest {
                ended: AtomicBool::new(ended),
                tightened: AtomicBool::new(false),
                bound: ArcSwapOption::empty(),
            },
        });
        let root = (!ended).then(|| Rows { range: rows, owner: Some(Arc::new(Self { shared: shared.clone() })) });
        (Self { shared }, root)
    }

    /// Reuse one packet per worker to keep the reference counter local.
    pub fn packet(&self) -> Packet<K,T> {
        Packet {
            owner: Arc::new(Self { shared: self.shared.clone() }),
            cuts: vec![], done: VecDeque::new(), contiguous: true, offered: vec![], local: VecDeque::new(),
            room: 0, until: 0,
        }
    }

    fn wants(&self, range: &Range<u64>) -> bool {
        let interest = &self.shared.interest;
        !self.ended() && (!interest.tightened.load(Acquire)
            || interest.bound.load().as_ref().is_none_or(|b| b.meets(range)))
    }

    /// Independent scheduling samples. Exchange rechecks the actual window.
    pub fn head(&self) -> Option<u64> {
        let at = self.shared.view.head.load(Acquire);
        (at != u64::MAX).then_some(at)
    }
    pub fn open_regions(&self) -> usize { self.shared.view.open.load(Acquire) }
    pub fn waiting(&self) -> usize { self.shared.view.waiting.load(Acquire) }
    pub fn can_claim(&self, window: u64) -> bool {
        let first = self.shared.view.first.load(Acquire);
        first < self.shared.view.head.load(Acquire).saturating_add(window.max(1))
    }
    pub fn ready(&self) -> usize { self.shared.view.ready.load(Acquire) }
    pub fn ended(&self) -> bool { self.shared.interest.ended.load(Acquire) }

    pub fn cancel(&self, error: Failure<K>) {
        let mut s = self.shared.state.lock().counted().unwrap();
        if s.live.is_empty() { return; }
        s.cancel(error);
        let dead = s.clear();
        s.publish(&self.shared);
        drop(s);
        drop(dead);
    }

    /// Only open rows and results still waiting behind the head can change.
    pub fn tighten(&self, selection: K::Selection) {
        let mut s = self.shared.state.lock().counted().unwrap();
        if s.live.is_empty() { return; }
        let interest = &self.shared.interest;
        let old = interest.bound.load_full();
        let bound = Arc::new(match &old { Some(b) => b.and(&selection), None => selection });
        interest.bound.store(Some(bound.clone()));
        interest.tightened.store(true,Release);
        let mut discard = Discard::new();
        let dead = s.tighten(&bound, &mut discard);
        let rest = (!s.advance(&mut discard)).then(|| s.clear());
        s.publish(&self.shared);
        drop(s);
        drop((old,dead,rest));
    }

    /// Drain in delivery order. None means empty now. An error is last
    /// and is delivered once. The caller can test ended separately.
    pub fn next(&self) -> Option<Item<K>> {
        let mut s = self.shared.state.lock().counted().unwrap();
        s.pop(&self.shared)
    }
}

/// Worker-local staging. An unsuccessful exchange retains everything for
/// retry. Flush commits without claiming and is also run on drop.
pub struct Packet<K: Kinds,T = ()> {
    owner: Arc<Output<K,T>>,
    cuts: Vec<u64>,
    done: VecDeque<Close<K>>,
    contiguous: bool,
    offered: Vec<(Range<u64>,T)>,
    local: VecDeque<(Range<u64>,T)>,
    room: usize,
    until: u64,
}

impl<K: Kinds,T> Packet<K,T> {
    fn record(&mut self, range: Range<u64>, item: Option<Item<K>>) {
        self.contiguous &= matches!(item,Some(Ok(_)))
            && self.done.back().is_none_or(|(r,_)| r.end == range.start);
        self.done.push_back((range,item.map(|x| x.map_err(Box::new))));
    }

    fn rows(&self, range: Range<u64>) -> Rows<K,T> {
        Rows { range, owner: Some(self.owner.clone()) }
    }

    /// Offer children in row order. Prefer the earliest ones locally.
    pub fn offer(&mut self, rows: Rows<K,T>, task: T) {
        let range = rows.consume(self);
        if self.room > 0 && range.start < self.until {
            let i = self.local.partition_point(|(r,_)| r.start < range.start);
            self.local.insert(i,(range,task));
            if self.local.len() > self.room { self.offered.push(self.local.pop_back().unwrap()); }
        } else {
            self.offered.push((range,task));
        }
    }

    pub fn pop(&mut self) -> Option<(Rows<K,T>,T)> {
        while let Some((r,t)) = self.local.pop_front() {
            if self.owner.wants(&r) {
                self.room -= 1;
                return Some((self.rows(r),t));
            }
        }
        None
    }

    /// Publish the last packet and claim up to room regions whose first
    /// row is less than window rows ahead of the head. Never waits.
    pub fn exchange(&mut self, room: usize, window: u64) -> bool {
        if self.empty() && !self.owner.can_claim(window) {
            self.room = 0;
            return true;
        }
        self.local.reserve(room.saturating_sub(self.local.len()).min(self.owner.waiting()));
        self.transfer(Some((room,window)))
    }

    fn empty(&self) -> bool {
        self.done.is_empty() && self.cuts.is_empty() && self.offered.is_empty() && self.local.is_empty()
    }

    /// Publish without claiming. Unused local work returns to the frontier.
    pub fn flush(&mut self) {
        if !self.empty() {
            let n = self.done.len();
            self.transfer(None);
            if !self.owner.ended() { self.done.reserve(n); }
        }
    }

    fn transfer(&mut self, claim: Option<(usize,u64)>) -> bool {
        let shared = &self.owner.shared;
        let mut s = if claim.is_some() {
            let Ok(s) = shared.state.try_lock().counted() else { return false };
            s
        } else {
            shared.state.lock().counted().unwrap()
        };
        let mut tasks = vec![];
        let mut discard = Discard::new();
        let mut dead = None;
        if !s.live.is_empty() {
            let interest = &shared.interest;
            let bound = interest.tightened.load(Acquire).then(|| interest.bound.load_full().unwrap());
            // A whole run has no gaps, failures or withdrawals. Its interior
            // cuts cease to matter when it moves into the first position.
            let whole = self.contiguous && bound.is_none() && !self.done.is_empty();
            let span = whole.then(|| self.done[0].0.start..self.done.back().unwrap().0.end);
            for at in self.cuts.drain(..) {
                if span.as_ref().is_none_or(|r| at <= r.start || at >= r.end) {
                    s.live.cut(at, bound.as_deref());
                }
            }
            for (r,t) in self.offered.drain(..).chain(self.local.drain(..)) {
                if self.owner.wants(&r) { s.offer(r,t); }
                else { tasks.push(t); }
            }
            let mut more = true;
            if let Some(rows) = span {
                more = s.close(&rows, mem::take(&mut self.done), None, &mut discard);
            } else {
                for (r,item) in &mut self.done {
                    if let Some(b) = &bound {
                        if !b.meets(r) {
                            s.live.cut(r.start, Some(b));
                            s.live.cut(r.end, Some(b));
                            continue;
                        }
                        if let Some(Ok(batch)) = item {
                            let narrowed = batch.rows.and(b);
                            discard.selections.push(mem::replace(&mut batch.rows, narrowed));
                            if batch.rows.count() == 0 {
                                s.close(r, VecDeque::new(), Some(b), &mut discard);
                                continue;
                            }
                        }
                    }
                    let run = item.take().map(|x| VecDeque::from([(r.clone(), Some(x))])).unwrap_or_default();
                    more = s.close(r, run, bound.as_deref(), &mut discard);
                    if !more { break; }
                }
            }
            if !more || !s.advance(&mut discard) { dead = Some(s.clear()); }
        }
        self.room = 0;
        if let Some((room,window)) = claim && !s.live.is_empty() {
            self.room = room;
            self.until = s.live.head().saturating_add(window.max(1));
            let n = room.min(s.frontier.len());
            let n = if n == 0 || s.frontier[n-1].0.start < self.until { n }
                else { s.frontier.partition_point(|(r,_)| r.start < self.until) };
            self.local.extend(s.frontier.drain(..n));
        }
        s.publish(shared);
        drop(s);
        drop((dead,tasks,discard));
        self.cuts.clear();
        self.done.clear();
        self.contiguous = true;
        self.offered.clear();
        if self.owner.ended() { self.local.clear(); }
        self.done.reserve(self.local.len());
        true
    }

}

impl<K: Kinds,T> Drop for Packet<K,T> {
    fn drop(&mut self) {
        if !self.empty() { self.transfer(None); }
    }
}
