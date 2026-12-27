//! What is known about a range of rows.

use scandal::kernel::row_set::RowRanks;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_error::VortexResult;

use crate::condition::ConditionId;

type Index = Arc<OnceLock<RowRanks>>;
type Proven = (ConditionId, RowSet, Index);

fn count(set: &RowSet, ranks: &Index, span: Range<u64>) -> u64 {
    if set.is_empty() || span.is_empty() {
        return 0;
    }
    if let Some(b) = set.bounds() {
        if span.start <= b.start && b.end <= span.end {
            return set.len();
        }
        if b.end - b.start == set.len() {
            return b.end.min(span.end).saturating_sub(b.start.max(span.start));
        }
    }
    let index = ranks.get_or_init(|| set.ranks());
    index.before(span.end) - index.before(span.start)
}

#[derive(Clone, Default)]
pub struct Known {
    ranks: Index,
    /// Only shrinks.
    pub(super) candidates: RowSet,
    /// Subsets of candidates. Removing a row drops its proofs too.
    pub(super) proven: SmallVec<[Proven; 2]>,
}

/// The part within `span` of rows counted from `base`, as root rows. Everything a node says about its
/// rows goes through here, because a table may describe rows past the end of its node. It costs what
/// `span` holds, however long the node is.
pub fn root_rows(rows: &RowSet, base: u64, span: &Range<u64>) -> VortexResult<RowSet> {
    if span.is_empty() {
        return Ok(RowSet::empty());
    }
    rows.intersect(&RowSet::from_range(span.start - base..span.end - base))
        .shifted_forward(base)
}

impl Known {
    pub(crate) fn all(rows: Range<u64>) -> Self {
        Self {
            ranks: Default::default(),
            candidates: RowSet::from_range(rows),
            proven: SmallVec::new(),
        }
    }

    /// `rows` may cover far more than the candidates.
    pub(super) fn exclude(&mut self, rows: &RowSet) {
        if !rows.is_empty()
            && let Some(bounds) = self.candidates.bounds()
        {
            self.keep(
                self.candidates
                    .difference(&rows.intersect(&RowSet::from_range(bounds))),
            );
        }
    }

    pub(super) fn keep(&mut self, live: RowSet) {
        #[cfg(test)]
        crate::tests::work::FACTS.set(crate::tests::work::FACTS.get() + self.proven.len());
        self.proven.retain_mut(|(_, set, index)| {
            let Some(bounds) = live.bounds() else {
                return false;
            };
            *set = set.intersect(&RowSet::from_range(bounds)).intersect(&live);
            *index = Index::default();
            !set.is_empty()
        });
        self.ranks = Default::default();
        self.candidates = live;
    }

    pub(super) fn count(&self, span: Range<u64>) -> u64 {
        count(&self.candidates, &self.ranks, span)
    }

    pub(super) fn undecided(&self, span: Range<u64>, id: &ConditionId) -> u64 {
        let total = self.count(span.clone());
        let Some(i) = self.index(id) else {
            return total;
        };
        let (_, set, index) = &self.proven[i];
        total - count(set, index, span)
    }

    pub(super) fn cut(&self, start: u64, count: u64) -> u64 {
        if let Some(b) = self.candidates.bounds()
            && b.end - b.start == self.candidates.len()
        {
            return start.max(b.start) + count;
        }
        #[cfg(test)]
        if self.ranks.get().is_none() {
            crate::tests::work::RANKS.update(|n| n + 1);
        }
        let index = self.ranks.get_or_init(|| self.candidates.ranks());
        index.select(index.before(start) + (count - 1)).unwrap() + 1
    }

    #[cfg(test)]
    pub(crate) fn prove(&mut self, fact: &ConditionId, rows: &RowSet) -> bool {
        let Some(bounds) = self.candidates.bounds() else {
            return false;
        };
        let rows = self
            .candidates
            .intersect(&rows.intersect(&RowSet::from_range(bounds)));
        if rows.is_empty() {
            return false;
        }
        self.record(*fact, rows)
    }

    pub(super) fn record(&mut self, fact: ConditionId, rows: RowSet) -> bool {
        if let Some(i) = self.index(&fact) {
            let (_, set, ranks) = &mut self.proven[i];
            let before = set.len();
            *set = if rows.len() == self.candidates.len() {
                rows
            } else {
                set.union(&rows)
            };
            *ranks = Index::default();
            return set.len() > before;
        }
        self.proven.push((fact, rows, Index::default()));
        true
    }

    pub(super) fn get(&self, fact: &ConditionId) -> Option<&RowSet> {
        Some(&self.proven[self.index(fact)?].1)
    }

    fn index(&self, fact: &ConditionId) -> Option<usize> {
        self.proven.iter().position(|(other, _, _)| {
            #[cfg(test)]
            crate::tests::work::FACTS.set(crate::tests::work::FACTS.get() + 1);
            other == fact
        })
    }

    pub(crate) fn open(&self, id: ConditionId) -> RowSet {
        match self.get(&id) {
            Some(set) if set.len() == self.candidates.len() => RowSet::empty(),
            Some(set) => self.candidates.difference(set),
            None => self.candidates.clone(),
        }
    }
}
