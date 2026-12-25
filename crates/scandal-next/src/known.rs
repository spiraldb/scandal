//! What is known about a range of rows.

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_error::VortexResult;

use crate::condition::ConditionId;
use crate::fields::Path;

/// What may be known of rows besides that some are ruled out.
#[derive(Clone, PartialEq, Eq)]
pub enum Fact { Holds(ConditionId), NotNull(Path), Answered(usize) }

#[derive(Clone, Default)]
pub struct Known {
    /// Only shrinks.
    pub candidates: RowSet,
    /// Rows where a fact is known. Only grows.
    proven: SmallVec<[(Fact, RowSet); 2]>,
    /// (First root row of the zone, measure, non-null contribution).
    /// Sorted by row before the first cut. `extend` appends disjoint ranges in order.
    pub partials: Vec<(u64, usize, i128)>,
}

/// What one source decided about the rows of a node, in root rows.
pub struct Finding {
    /// Rows the source covers.
    pub rows: Range<u64>,
    /// Not candidates any more.
    pub excluded: RowSet,
    pub proven: Option<(Fact, RowSet)>,
}

/// The part within `span` of rows counted from `base`, as root rows. Everything a node says about its
/// rows goes through here, because a table may describe rows past the end of its node. It costs what
/// `span` holds, however long the node is.
pub fn root_rows(rows: &RowSet, base: u64, span: &Range<u64>) -> VortexResult<RowSet> {
    rows.intersect(&RowSet::from_range(span.start - base..span.end - base)).shifted_forward(base)
}

impl Known {
    pub fn all(rows: Range<u64>) -> Self {
        Self { candidates: RowSet::from_range(rows), ..Self::default() }
    }

    pub fn clip(&self, rows: Range<u64>) -> Self {
        let first = self.partials.partition_point(|&(at, ..)| at < rows.start);
        let end = self.partials.partition_point(|&(at, ..)| at < rows.end);
        let rows = RowSet::from_range(rows);
        Self {
            candidates: self.candidates.intersect(&rows),
            partials: self.partials[first..end].to_vec(),
            proven: self.proven.iter().map(|(fact, set)| (fact.clone(), set.intersect(&rows))).filter(|(_, set)| !set.is_empty()).collect(),
        }
    }

    pub fn apply(&mut self, finding: &Finding) {
        self.exclude(&finding.excluded);
        if let Some((fact, rows)) = &finding.proven {
            self.prove(fact, rows);
        }
    }

    /// The row that leaves `count` of the candidates in `rows` before it.
    pub fn split_at(&self, count: u64, rows: Range<u64>) -> u64 {
        let (mut lo, mut hi, mut left) = (rows.start, rows.end, count);
        while hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            let before = self.candidates.intersect(&RowSet::from_range(lo..mid)).len();
            if before < left { (lo, left) = (mid, left - before) } else { hi = mid }
        }
        hi
    }

    /// `rows` may cover far more than the candidates.
    pub fn exclude(&mut self, rows: &RowSet) {
        if let Some(bounds) = self.candidates.bounds() {
            self.candidates = self.candidates.difference(&rows.intersect(&RowSet::from_range(bounds)));
        }
    }

    fn prove(&mut self, fact: &Fact, rows: &RowSet) {
        if rows.is_empty() {
            return;
        }
        match self.proven.iter_mut().find(|(other, _)| other == fact) {
            Some((_, set)) => *set = set.union(rows),
            None => self.proven.push((fact.clone(), rows.clone())),
        }
    }

    /// Two tables can describe overlapping zones. A partial cannot be
    /// trimmed, so the second offer must be disjoint from every accepted one.
    pub fn answer(&mut self, slot: usize, zone: Range<u64>, value: Option<i128>) {
        let fact = Fact::Answered(slot);
        if self.proven.iter().any(|(other, rows)| *other == fact && rows.overlaps_range(zone.clone())) {
            return;
        }
        if let Some(value) = value {
            self.partials.push((zone.start, slot, value));
        }
        self.prove(&fact, &RowSet::from_range(zone));
    }

    /// Candidates for which the condition is still open.
    pub fn open(&self, id: ConditionId) -> RowSet { self.lacking(&Fact::Holds(id)) }

    /// Candidates for which the fact is not known.
    pub fn lacking(&self, fact: &Fact) -> RowSet {
        match self.proven.iter().find(|(other, _)| other == fact) {
            Some((_, set)) => self.candidates.difference(set),
            None => self.candidates.clone(),
        }
    }

    pub fn extend(&mut self, other: &Self) {
        self.candidates = self.candidates.union(&other.candidates);
        self.partials.extend_from_slice(&other.partials);
        for (fact, rows) in &other.proven {
            self.prove(fact, rows);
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
    /// Shared with the other parts of the struct. It may hold rows that are not ahead.
    far: Arc<Known>,
    start: u64,
    pub end: u64,
}

impl Ahead {
    pub fn new(known: Arc<Known>, rows: Range<u64>) -> Self {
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
            if Arc::get_mut(&mut self.far).is_none() {
                // Each part pays for its own rows only.
                self.far = Arc::new(self.far.clip(self.edge..self.end));
            }
            Arc::make_mut(&mut self.far).apply(finding);
        } else if finding.rows.end > self.edge {
            let edge = finding.rows.end.min(self.end);
            self.near.extend(&self.far.clip(self.edge..edge));
            self.edge = edge;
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

    /// Leaves the rows from `at` on to another. Takes no longer if there are more of them.
    pub fn split(&mut self, at: u64) -> Self {
        let near = if at < self.edge { self.near.clip(at..self.edge) } else { Known::default() };
        let rest = Self { near, edge: self.edge.max(at), far: Arc::clone(&self.far), start: at, end: self.end };
        self.end = at;
        if at < self.edge {
            (self.near, self.edge) = (self.near.clip(self.start..at), at);
        }
        rest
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
