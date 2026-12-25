//! A packet of consecutive closes moves intact from its worker through
//! the watermark to delivery. Gaps need separate positions in the order.
use std::collections::VecDeque;
use std::mem;
use std::ops::Range;
use std::sync::atomic::Ordering::Release;

use super::live::Live;
use super::{Close, Item, Kinds, Selection, Shared};

pub(super) type Run<K> = VecDeque<Close<K>>;
type Tasks<T> = VecDeque<(Range<u64>,T)>;

// A selection or a batch can release a backing allocation on its last
// reference. Keep both alive through the mutex guard.
pub(super) struct Discard<K: Kinds> {
    items: Run<K>,
    pub selections: Vec<K::Selection>,
}

impl<K: Kinds> Discard<K> {
    pub fn new() -> Self {
        Self { items: VecDeque::new(), selections: vec![] }
    }
}

// Failed try-locks must not invalidate the publisher's deque indices.
#[repr(align(64))]
pub(super) struct State<K: Kinds,T> {
    pub live: Live<K>,
    pub frontier: Tasks<T>,
    ready: VecDeque<Run<K>>,
    batches: usize,
    ordered: bool,
    left: Option<u64>,
}

impl<K: Kinds,T> State<K,T> {
    pub fn new(rows: Range<u64>, ordered: bool, left: Option<u64>, ended: bool) -> Self {
        Self {
            live: Live::new(rows, ended), ordered, left, frontier: VecDeque::new(),
            ready: VecDeque::new(), batches: 0,
        }
    }

    pub fn pop(&mut self, shared: &Shared<K,T>) -> Option<Item<K>> {
        let run = self.ready.front_mut()?;
        let (_,item) = run.pop_front().unwrap();
        if run.is_empty() { self.ready.pop_front(); }
        self.batches -= usize::from(item.as_ref().unwrap().is_ok());
        shared.view.ready.store(self.batches,Release);
        item.map(|x| x.map_err(|e| *e))
    }

    pub fn publish(&self, shared: &Shared<K,T>) {
        let view = &shared.view;
        view.head.store(self.live.head(),Release);
        view.open.store(self.live.len(),Release);
        view.first.store(self.frontier.front().map_or(u64::MAX, |(r,_)| r.start),Release);
        view.waiting.store(self.frontier.len(),Release);
        view.ready.store(self.batches,Release);
        if self.live.is_empty() { shared.interest.ended.store(true,Release); }
    }

    pub fn clear(&mut self) -> (Live<K>, Tasks<T>) {
        (mem::replace(&mut self.live, Live::new(0..0,true)), mem::take(&mut self.frontier))
    }

    pub fn cancel(&mut self, error: super::Failure<K>) {
        self.ready.push_back(VecDeque::from([(0..0,Some(Err(Box::new(error))))]));
    }

    pub fn offer(&mut self, r: Range<u64>, t: T) {
        let i = self.frontier.partition_point(|(a,_)| a.start < r.start);
        self.frontier.insert(i,(r,t));
    }

    pub fn tighten(&mut self, bound: &K::Selection, discard: &mut Discard<K>) -> Vec<T> {
        let mut tasks = vec![];
        for _ in 0..self.frontier.len() {
            let (r,t) = self.frontier.pop_front().unwrap();
            if bound.meets(&r) { self.frontier.push_back((r,t)); }
            else { tasks.push(t); }
        }
        self.live.tighten(bound, |run| {
            for _ in 0..run.len() {
                let (r,mut item) = run.pop_front().unwrap();
                let keep = match item.as_mut().unwrap() {
                    Ok(batch) => {
                        let narrowed = batch.rows.and(bound);
                        discard.selections.push(mem::replace(&mut batch.rows, narrowed));
                        batch.rows.count() > 0
                    }
                    Err(_) => bound.meets(&r),
                };
                if keep { run.push_back((r,item)); }
                else { discard.items.push_back((r,item)); }
            }
        });
        tasks
    }

    // A run contains either successes only, or a single failure.
    fn deliver(&mut self, mut run: Run<K>, discard: &mut Discard<K>) -> bool {
        if matches!(run[0].1, Some(Err(_))) {
            self.ready.push_back(run);
            return false;
        }
        if let Some(left) = &mut self.left {
            for (i,(_,item)) in run.iter_mut().enumerate() {
                let batch = item.as_mut().unwrap().as_mut().unwrap();
                if batch.rows.count() > *left {
                    let narrowed = batch.rows.first(*left);
                    discard.selections.push(mem::replace(&mut batch.rows, narrowed));
                }
                *left -= batch.rows.count();
                if *left == 0 {
                    discard.items.extend(run.drain(i+1..));
                    break;
                }
            }
        }
        self.batches += run.len();
        self.ready.push_back(run);
        self.left != Some(0)
    }

    pub fn close(&mut self, rows: &Range<u64>, run: Run<K>, bound: Option<&K::Selection>, discard: &mut Discard<K>) -> bool {
        let Some(run) = self.live.close(rows, run, self.ordered, bound) else { return true };
        self.deliver(run, discard)
    }

    pub fn advance(&mut self, discard: &mut Discard<K>) -> bool {
        while let Some(run) = self.live.advance() {
            if !self.deliver(run, discard) { return false; }
        }
        true
    }
}
