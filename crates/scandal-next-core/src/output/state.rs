//! Only change mutates the scan. It samples state and selects sleepers
//! under the mutex. Retired payloads drop after unlocking.
use std::collections::VecDeque;
use std::mem;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::task::Poll;

#[cfg(all(loom, feature = "loom"))]
use loom::sync::{Mutex, atomic::{AtomicU64, AtomicUsize}};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Mutex, atomic::{AtomicU64, AtomicUsize}};

use super::live::Live;
use super::{Close, EventCount, Failure, Item, Kinds, Limit, Selection, Token};
use crate::Counted;

pub(super) type Run<K,T> = VecDeque<Close<K,T>>;
#[cfg(all(test, not(loom)))]
std::thread_local! { pub(super) static WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[repr(align(64))]
pub(super) struct Published {
    pub head: AtomicU64,
    pub open: AtomicUsize,
    pub waiting: AtomicUsize,
    revision: AtomicU64,
}

#[repr(align(64))]
pub(super) struct Ready(pub AtomicUsize);

pub(super) struct Shared<K: Kinds,T> {
    state: Mutex<State<K,T>>,
    pub view: Published,
    pub ready: Ready,
    pub window: u64,
    pub end: u64,
    pub events: Arc<EventCount>,
}

impl<K: Kinds,T: Token<K>> Shared<K,T> {
    pub fn new(rows: Range<u64>, ordered: bool, limit: Option<Limit>, window: u64, events: Arc<EventCount>) -> Self {
        let ended = rows.is_empty() || limit.as_ref().is_some_and(|l| l.rows == 0);
        let live = Live::new(rows.clone(),ended);
        if ended { events.end(); }
        Self {
            view: Published { head: AtomicU64::new(live.head()), open: AtomicUsize::new(live.len()),
                waiting: AtomicUsize::new(0), revision: AtomicU64::new(0) },
            ready: Ready(AtomicUsize::new(0)), window: window.max(1), end: rows.end, events,
            state: Mutex::new(State { live, ordered, limit, bound: None,
                frontier: VecDeque::new(), ready: VecDeque::new(), batches: 0 }),
        }
    }

    pub fn revision(&self) -> u64 { self.view.revision.load(Acquire) }
    pub fn ended(&self) -> bool { self.view.head.load(Acquire) == u64::MAX }
    pub fn edge(&self) -> u64 { self.view.head.load(Acquire).saturating_add(self.window) }

    pub fn wants(&self, r: &Range<u64>) -> bool {
        !self.ended() && (self.revision() == 0 || self.state.lock().counted().unwrap().wants(r))
    }

    pub fn change(&self, attempt: bool, f: impl FnOnce(&mut State<K,T>, &mut Discard<K,T>)) -> bool {
        let mut discard = Discard { dead: None, tasks: vec![], items: Run::new(), bound: None };
        let mut s = if attempt {
            let Ok(s) = self.state.try_lock().counted() else { return false };
            s
        } else { self.state.lock().counted().unwrap() };
        f(&mut s,&mut discard);
        let v = &self.view;
        let head = s.live.head();
        let waiting = s.waiting(self.window);
        macro_rules! publish {
            ($field:expr, $value:expr) => {{
                let old = $field.load(Relaxed);
                let new = $value;
                if old != new {
                    $field.store(new,Release);
                    crate::shared_write();
                    #[cfg(all(test, not(loom)))] WRITES.set(WRITES.get()+1);
                }
                old
            }}
        }
        publish!(v.open, s.live.open_before(head.saturating_add(self.window)));
        // A claim that leaves another claimable region passes the wake on.
        let more = publish!(v.waiting, waiting) != waiting && waiting != 0;
        if s.bound.is_some() && (self.revision() == 0 || (discard.bound.is_some() && discard.bound != s.bound)) {
            publish!(v.revision, self.revision()+1);
        }
        let delivered = publish!(self.ready.0, s.batches) < s.batches;
        let moved = publish!(v.head, head) != head;
        if moved { self.events.reconsider(); }
        if moved && s.live.is_empty() {
            self.events.end();
        } else {
            if (more || moved) && self.events.has_workers() { self.events.signal(); }
            if delivered { self.events.signal_host(); }
        }
        true
    }

    pub fn take(&self, all: bool) -> Poll<impl Iterator<Item=Item<K>>> {
        let mut result = None;
        self.change(false, |s,_| {
            if s.ready.is_empty() && !s.live.is_empty() { return; }
            let mut one = None;
            let runs = if all {
                s.batches = 0;
                mem::take(&mut s.ready)
            } else {
                if let Some(run) = s.ready.front_mut() {
                    one = run.pop_front();
                    if run.is_empty() { s.ready.pop_front(); }
                    s.batches = s.batches.saturating_sub(1);
                }
                VecDeque::new()
            };
            result = Some((one,runs));
        });
        let Some((one,runs)) = result else { return Poll::Pending };
        if T::BACKPRESSURE && !self.ended() && self.events.has_workers() { self.events.signal(); }
        Poll::Ready(one.into_iter().chain(runs.into_iter().flatten())
            .map(|(_,item,_)| item.unwrap().map_err(|e| *e)))
    }

    #[cfg(all(test,not(loom)))]
    pub fn locked(&self) -> bool { self.state.try_lock().is_err() }
    #[cfg(all(test,not(loom)))]
    pub fn inspect<R>(&self, f: impl FnOnce(&Live<K,T>) -> R) -> R { f(&self.state.lock().unwrap().live) }
}

pub(super) struct Discard<K: Kinds,T> {
    dead: Option<(Live<K,T>,VecDeque<T>)>,
    pub tasks: Vec<T>,
    items: Run<K,T>,
    bound: Option<K::Selection>,
}

#[repr(align(64))]
pub(super) struct State<K: Kinds,T> {
    pub live: Live<K,T>,
    pub frontier: VecDeque<T>,
    pub bound: Option<K::Selection>,
    ready: VecDeque<Run<K,T>>,
    batches: usize,
    ordered: bool,
    limit: Option<Limit>,
}

fn recoverable<K: Kinds>(failure: &Failure<K>) -> bool {
    !matches!(failure,Failure::Lost(_) | Failure::Stuck(..))
}

impl<K: Kinds,T: Token<K>> State<K,T> {
    pub fn waiting(&self, window: u64) -> usize {
        let edge = self.live.head().saturating_add(window);
        self.frontier.len() - usize::from(self.frontier.back().is_some_and(|t| t.rows().range.start >= edge))
    }

    pub fn wants(&self, r: &Range<u64>) -> bool {
        self.bound.as_ref().is_none_or(|b| b.meets(r))
    }

    fn clear(&mut self, d: &mut Discard<K,T>) {
        d.dead = Some((mem::replace(&mut self.live,Live::new(0..0,true)),mem::take(&mut self.frontier)));
    }

    pub fn cancel(&mut self, error: Failure<K>, d: &mut Discard<K,T>) {
        self.ready.push_back(VecDeque::from([(0..0,Some(Err(Box::new(error))),Default::default())]));
        self.clear(d);
    }

    pub fn offer(&mut self, t: T) {
        let key = |a: &T| (a.rank(),a.rows().range.start);
        let at = key(&t);
        let i = self.frontier.partition_point(|a| key(a) < at);
        self.frontier.insert(i,t);
    }

    pub fn tighten(&mut self, selection: &K::Selection, d: &mut Discard<K,T>) {
        if self.live.is_empty() || self.limit.is_some() { return; }
        d.bound = self.bound.replace(self.bound.as_ref().map_or_else(|| selection.clone(),|b| b.and(selection)));
        let bound = self.bound.as_ref().unwrap();
        for _ in 0..self.frontier.len() {
            let t = self.frontier.pop_front().unwrap();
            if bound.meets(&t.rows().range) { self.frontier.push_back(t); }
            else { d.tasks.push(t); }
        }
        self.live.tighten(bound, |run| {
            for _ in 0..run.len() {
                let entry = run.pop_front().unwrap();
                if bound.meets(&entry.0) { run.push_back(entry); }
                else { d.items.push_back(entry); }
            }
        });
        self.advance(d);
    }

    fn deliver(&mut self, mut run: Run<K,T>, d: &mut Discard<K,T>) {
        if let Some(Err(error)) = &run[0].1 {
            if T::REGION_ERRORS && recoverable(error) {
                self.batches += 1;
                self.ready.push_back(run);
                return;
            }
            self.ready.push_back(run);
            self.clear(d);
            return;
        }
        if let Some(limit) = &mut self.limit {
            for (i,(_,item,_)) in run.iter().enumerate() {
                let count = item.as_ref().unwrap().as_ref().unwrap().rows.count();
                if count >= limit.rows {
                    d.items.extend(run.drain(i+1..));
                    self.clear(d);
                    break;
                }
                limit.rows -= count;
            }
        }
        self.batches += run.len();
        self.ready.push_back(run);
    }

    pub fn close(&mut self, r: &Range<u64>, run: Run<K,T>, d: &mut Discard<K,T>) {
        if let Some(run) = self.live.close(r,run,self.ordered,self.bound.as_ref()) { self.deliver(run,d); }
    }

    pub fn advance(&mut self, d: &mut Discard<K,T>) {
        while let Some(run) = self.live.advance() { self.deliver(run,d); }
    }
}
