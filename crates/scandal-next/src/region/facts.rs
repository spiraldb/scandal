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
    /// Subsets of candidates. Removing a row drops its proofs too.
    pub(super) proven: SmallVec<[(Fact, RowSet); 2]>,
}

/// The part within `span` of rows counted from `base`, as root rows. Everything a node says about its
/// rows goes through here, because a table may describe rows past the end of its node. It costs what
/// `span` holds, however long the node is.
pub fn root_rows(rows: &RowSet, base: u64, span: &Range<u64>) -> VortexResult<RowSet> {
    if span.is_empty() { return Ok(RowSet::empty()) }
    rows.intersect(&RowSet::from_range(span.start - base..span.end - base)).shifted_forward(base)
}

impl Known {
    pub(crate) fn all(rows: Range<u64>) -> Self {
        Self { candidates: RowSet::from_range(rows), proven: SmallVec::new() }
    }

    /// `rows` may cover far more than the candidates.
    pub(super) fn exclude(&mut self, rows: &RowSet) {
        if !rows.is_empty() && let Some(bounds) = self.candidates.bounds() {
            self.keep(self.candidates.difference(&rows.intersect(&RowSet::from_range(bounds))));
        }
    }

    pub(super) fn keep(&mut self, live: RowSet) {
        #[cfg(test)]
        crate::tests::work::FACTS.set(crate::tests::work::FACTS.get() + self.proven.len());
        self.proven.retain_mut(|(_, set)| {
            *set = set.intersect(&live);
            !set.is_empty()
        });
        self.candidates = live;
    }

    pub(crate) fn supported(&self, mut rows: RowSet, needs: &[Fact]) -> RowSet {
        for fact in needs {
            let Some(valid) = self.get(fact) else { return RowSet::empty() };
            rows = rows.intersect(valid);
        }
        rows
    }

    pub(crate) fn prove(&mut self, fact: &Fact, rows: &RowSet) -> bool {
        let Some(bounds) = self.candidates.bounds() else { return false };
        let rows = self.candidates.intersect(&rows.intersect(&RowSet::from_range(bounds)));
        if rows.is_empty() { return false }
        self.record(fact.clone(), rows)
    }

    pub(super) fn record(&mut self, fact: Fact, rows: RowSet) -> bool {
        match self.index(&fact) {
            Some(i) => {
                let set = &mut self.proven[i].1;
                let before = set.len();
                *set = if rows.len() == self.candidates.len() { rows } else { set.union(&rows) };
                set.len() > before
            }
            None => { self.proven.push((fact, rows)); true }
        }
    }

    pub(super) fn get(&self, fact: &Fact) -> Option<&RowSet> { Some(&self.proven[self.index(fact)?].1) }

    fn index(&self, fact: &Fact) -> Option<usize> {
        self.proven.iter().position(|(other, _)| {
            #[cfg(test)]
            crate::tests::work::FACTS.set(crate::tests::work::FACTS.get() + 1);
            other == fact
        })
    }

    pub(crate) fn open(&self, id: ConditionId) -> RowSet {
        match self.get(&Fact::Holds(id)) {
            Some(set) if set.len() == self.candidates.len() => RowSet::empty(),
            Some(set) => self.candidates.difference(set),
            None => self.candidates.clone(),
        }
    }
}
