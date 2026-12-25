//! What is known about a range of rows.

use std::ops::Range;

use scandal::kernel::RowSet;
use smallvec::SmallVec;

use crate::condition::ConditionId;

#[derive(Clone, Default)]
pub struct Known {
    /// Only shrinks.
    pub candidates: RowSet,
    /// Rows where a condition is known true. Only grows.
    proven: SmallVec<[(ConditionId, RowSet); 2]>,
}

/// What one evidence source decided, in root rows.
pub struct Finding {
    /// Rows the source covers.
    pub rows: Range<u64>,
    pub condition: ConditionId,
    pub proven_false: RowSet,
    pub proven_true: RowSet,
}

impl Known {
    pub fn all(rows: Range<u64>) -> Self {
        Self { candidates: RowSet::from_range(rows), proven: SmallVec::new() }
    }

    pub fn clip(&self, rows: Range<u64>) -> Self {
        let rows = RowSet::from_range(rows);
        Self {
            candidates: self.candidates.intersect(&rows),
            proven: self.proven.iter().map(|(id, set)| (*id, set.intersect(&rows))).filter(|(_, set)| !set.is_empty()).collect(),
        }
    }

    pub fn apply(&mut self, finding: &Finding) {
        self.candidates = self.candidates.difference(&finding.proven_false);
        self.prove(finding.condition, &finding.proven_true);
    }

    fn prove(&mut self, id: ConditionId, rows: &RowSet) {
        if rows.is_empty() {
            return;
        }
        match self.proven.iter_mut().find(|(other, _)| *other == id) {
            Some((_, set)) => *set = set.union(rows),
            None => self.proven.push((id, rows.clone())),
        }
    }

    /// Candidates for which the condition is still open.
    pub fn open(&self, id: ConditionId) -> RowSet {
        match self.proven.iter().find(|(other, _)| *other == id) {
            Some((_, set)) => self.candidates.difference(set),
            None => self.candidates.clone(),
        }
    }

    fn extend(&mut self, other: &Self) {
        self.candidates = self.candidates.union(&other.candidates);
        for (id, rows) in &other.proven {
            self.prove(*id, rows);
        }
    }
}

/// First member at or after `from`, in logarithmic time.
pub fn next_row(rows: &RowSet, from: u64, end: u64) -> Option<u64> {
    let mut lo = from;
    let mut width = 1;
    loop {
        if lo >= end {
            return None;
        }
        let hi = lo.saturating_add(width).min(end);
        if rows.overlaps_range(lo..hi) {
            let mut hi = hi;
            while hi - lo > 1 {
                let mid = lo + (hi - lo) / 2;
                if rows.overlaps_range(lo..mid) { hi = mid } else { lo = mid }
            }
            return Some(lo);
        }
        lo = hi;
        width = width.saturating_mul(2);
    }
}

/// Knowledge about the rows of a struct that have not been cut yet. Evidence found part of the way
/// down a column covers few rows, so those are split off and narrowed apart from the rest. That
/// keeps the cost of each node independent of the length of the struct.
pub struct Ahead {
    near: Known,
    edge: u64,
    far: Known,
    start: u64,
    end: u64,
}

impl Ahead {
    pub fn new(known: Known, rows: Range<u64>) -> Self {
        Self { near: Known::default(), edge: rows.start, far: known, start: rows.start, end: rows.end }
    }

    pub fn next_row(&self, from: u64) -> Option<u64> {
        if from < self.edge && let Some(row) = next_row(&self.near.candidates, from, self.edge) {
            return Some(row);
        }
        next_row(&self.far.candidates, from.max(self.edge), self.end)
    }

    pub fn apply(&mut self, finding: &Finding) {
        if finding.rows.start <= self.start && finding.rows.end >= self.end {
            self.far.apply(finding);
        } else if finding.rows.end > self.edge {
            self.near.extend(&self.far.clip(self.edge..finding.rows.end));
            self.edge = finding.rows.end;
        }
        self.near.apply(finding);
    }

    pub fn clip(&self, rows: Range<u64>) -> Known {
        let mut known = self.near.clip(rows.start..rows.end.min(self.edge).max(rows.start));
        if rows.end > self.edge {
            known.extend(&self.far.clip(rows.start.max(self.edge)..rows.end));
        }
        known
    }

    pub fn advance(&mut self, to: u64) {
        self.start = to;
        if to >= self.edge {
            (self.near, self.edge) = (Known::default(), to);
        } else {
            self.near = self.near.clip(to..self.edge);
        }
    }
}
