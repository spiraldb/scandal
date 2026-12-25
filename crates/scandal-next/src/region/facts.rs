//! What is known about a range of rows.

use std::ops::Range;

use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_error::VortexResult;

use crate::condition::ConditionId;
use crate::fields::Path;

/// What may be known of rows besides that some are ruled out.
#[derive(Clone, PartialEq, Eq)]
pub enum Fact { Holds(ConditionId), NotNull(Path) }

#[derive(Clone, Default)]
pub struct Known {
    /// Only shrinks.
    pub(super) candidates: RowSet,
    /// Rows where a fact is known. Only grows.
    proven: SmallVec<[(Fact, RowSet); 2]>,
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
    if span.is_empty() { return Ok(RowSet::empty()) }
    rows.intersect(&RowSet::from_range(span.start - base..span.end - base)).shifted_forward(base)
}

impl Known {
    pub(super) fn all(rows: Range<u64>) -> Self {
        Self { candidates: RowSet::from_range(rows), proven: SmallVec::new() }
    }

    pub(super) fn clip(&self, rows: Range<u64>) -> Self {
        let rows = RowSet::from_range(rows);
        Self {
            candidates: self.candidates.intersect(&rows),
            proven: self.proven.iter().map(|(fact, set)| (fact.clone(), set.intersect(&rows))).filter(|(_, set)| !set.is_empty()).collect(),
        }
    }

    pub(super) fn apply(&mut self, finding: &Finding) {
        self.exclude(&finding.excluded);
        if let Some((fact, rows)) = &finding.proven { self.prove(fact, rows) }
    }

    pub fn len(&self) -> u64 { self.candidates.len() }
    pub fn overlaps(&self, rows: &Range<u64>) -> bool { self.candidates.overlaps_range(rows.clone()) }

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
    pub(super) fn exclude(&mut self, rows: &RowSet) {
        if let Some(bounds) = self.candidates.bounds() {
            self.candidates = self.candidates.difference(&rows.intersect(&RowSet::from_range(bounds)));
        }
    }

    pub(super) fn prove(&mut self, fact: &Fact, rows: &RowSet) {
        if rows.is_empty() { return }
        match self.proven.iter_mut().find(|(other, _)| other == fact) {
            Some((_, set)) => *set = set.union(rows),
            None => self.proven.push((fact.clone(), rows.clone())),
        }
    }

    /// Candidates for which the condition is still open.
    pub fn open(&self, id: ConditionId) -> RowSet { self.lacking(&Fact::Holds(id)) }

    /// Candidates for which the fact is not known.
    pub fn lacking(&self, fact: &Fact) -> RowSet { self.missing(self.candidates.clone(), fact) }

    pub(super) fn missing(&self, live: RowSet, fact: &Fact) -> RowSet {
        match self.proven.iter().find(|(other, _)| other == fact) {
            Some((_, set)) if set == &live => RowSet::empty(),
            Some((_, set)) => live.difference(set),
            None => live,
        }
    }

    pub(super) fn extend(&mut self, other: &Self) {
        self.candidates = self.candidates.union(&other.candidates);
        for (fact, rows) in &other.proven { self.prove(fact, rows) }
    }
}

/// First member at or after `from`, in logarithmic time.
pub fn next_row(rows: &RowSet, from: u64, end: u64) -> Option<u64> {
    let (mut lo, mut width) = (from, 1);
    while lo < end {
        let mut hi = lo.saturating_add(width).min(end);
        if rows.overlaps_range(lo..hi) {
            while hi - lo > 1 {
                let mid = lo + (hi - lo) / 2;
                if rows.overlaps_range(lo..mid) { hi = mid } else { lo = mid }
            }
            return Some(lo);
        }
        lo = hi;
        width = width.saturating_mul(2);
    }
    None
}
