//! A ring in row order. A closed position keeps its end for searches,
//! and holds a packet only if delivery must wait for a gap. Closing the
//! prefix advances the deque without copying the following positions.
use std::collections::{HashMap, VecDeque};
use std::ops::Range;

use super::state::Run;
use crate::seam::{Kinds, Selection};

pub(super) struct Live<K: Kinds,T> {
    // A prefix can be drained without visiting a destructor per row.
    positions: VecDeque<Range<u64>>,
    // Keyed by the first retired position's immutable end. Tightening
    // can remove batches but never changes a packet's span in positions.
    pending: HashMap<u64,(usize,Run<K,T>)>,
    open: usize,
}

impl<K: Kinds,T> Live<K,T> {
    pub fn new(rows: Range<u64>, ended: bool) -> Self {
        let mut positions = VecDeque::new();
        if !ended { positions.push_back(rows); }
        Self { positions, pending: HashMap::new(), open: usize::from(!ended) }
    }

    pub fn len(&self) -> usize { self.open }
    pub fn open_before(&self, edge: u64) -> usize {
        self.open - usize::from(self.positions.back().is_some_and(|p| !p.is_empty() && p.start >= edge))
    }
    pub fn is_empty(&self) -> bool { self.open == 0 }
    pub fn head(&self) -> u64 { self.positions.front().map_or(u64::MAX, |p| p.start) }

    pub fn tighten(&mut self, bound: &K::Selection, mut narrow: impl FnMut(&mut Run<K,T>)) {
        let mut i = 0;
        while let Some(p) = self.positions.get_mut(i) {
            if p.is_empty() && let Some((n,run)) = self.pending.get_mut(&p.end) {
                narrow(run);
                i += *n;
            } else {
                if !p.is_empty() && !bound.meets(p) {
                    p.start = p.end;
                    self.open -= 1;
                }
                i += 1;
            }
        }
    }

    pub fn cut(&mut self, at: u64, bound: Option<&K::Selection>) {
        let i = if self.positions.back().is_some_and(|p| p.start < at) {
            self.positions.len() - 1
        } else {
            self.positions.partition_point(|p| p.end <= at)
        };
        let Some(r) = self.positions.get_mut(i) else { return };
        if at <= r.start || at >= r.end { return; }

        // The parent met the bound, so at least one half survives.
        let right = at..r.end;
        r.end = at;
        if bound.is_some_and(|b| !b.meets(r)) {
            *r = right;
        } else if bound.is_none_or(|b| b.meets(&right)) {
            self.positions.insert(i + 1, right);
            self.open += 1;
        }
    }

    fn index(&self, at: u64) -> usize {
        self.positions.partition_point(|p| p.end <= at)
    }

    /// Return the run for immediate delivery or hold it at its position.
    pub fn close(&mut self, rows: &Range<u64>, run: Run<K,T>, ordered: bool, bound: Option<&K::Selection>) -> Option<Run<K,T>> {
        let mut i = if self.head() == rows.start { 0 } else { self.index(rows.start) };
        let n = run.len().max(1);
        let mut end = i + n;
        if self.positions.get(i).is_none_or(|p| p.start != rows.start)
            || self.positions.get(end - 1).is_none_or(|p| p.end != rows.end)
        {
            // A child can arrive before its cut. Preserve both neighbours.
            self.cut(rows.start, bound);
            self.cut(rows.end, bound);
            i = self.index(rows.start);
            end = self.index(rows.end);
            if i == end { return None; }
        }
        self.open -= end - i;
        if i == 0 {
            self.positions.drain(..end);
        } else {
            // The usual packet has one result per existing position.
            // Only a split still in another packet can later try to add
            // a boundary inside a retired position. In that case mark
            // each affected range so the late cut is a no-op.
            let mark = if end - i == n { i + 1 } else { end };
            for j in i..mark {
                let r = &mut self.positions[j];
                r.start = r.end;
            }
            if ordered && !run.is_empty() {
                self.pending.insert(self.positions[i].end,(end-i,run));
                return None;
            }
            if end - i > 1 {
                self.pending.insert(self.positions[i].end,(end-i,Run::new()));
            }
        }
        (!run.is_empty()).then_some(run)
    }

    pub fn advance(&mut self) -> Option<Run<K,T>> {
        while self.positions.front().is_some_and(|p| p.is_empty()) {
            if let Some((n,run)) = self.pending.remove(&self.positions.pop_front().unwrap().end) {
                self.positions.drain(..n - 1);
                if !run.is_empty() { return Some(run); }
            }
        }
        None
    }
}

#[cfg(all(test, not(all(loom, feature = "loom"))))]
impl<K: Kinds,T> Live<K,T> {
    pub(super) fn positions(&self) -> &VecDeque<Range<u64>> { &self.positions }
}
