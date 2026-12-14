//! Residual filter planning for a single scope of surviving rows.

use crate::plan::{ConjunctSatisfaction, DynamicExprUpdates};

impl super::ScanProgram {
    pub(crate) fn residuals<'a>(
        &self,
        satisfaction: &'a [ConjunctSatisfaction],
    ) -> ResidualConjuncts<'a> {
        ResidualConjuncts::new(self.conjuncts.len(), satisfaction)
    }
}

/// Worker decisions use live versions. Dispatched compute uses its immutable
/// generation snapshot. Unversioned callers cannot consume dynamic proofs.
#[derive(Clone, Copy)]
enum Generations<'a> {
    Live(&'a [Option<DynamicExprUpdates>]),
    Snapshot(&'a [Option<u64>]),
}

/// Only whole-scope proofs can remove a filter. Missing entries still require evaluation.
pub(crate) struct ResidualConjuncts<'a> {
    count: usize,
    satisfaction: &'a [ConjunctSatisfaction],
    generations: Generations<'a>,
}

impl<'a> ResidualConjuncts<'a> {
    fn new(count: usize, satisfaction: &'a [ConjunctSatisfaction]) -> Self {
        Self {
            count,
            satisfaction,
            generations: Generations::Snapshot(&[]),
        }
    }

    pub(crate) fn live(mut self, updates: &'a [Option<DynamicExprUpdates>]) -> Self {
        self.generations = Generations::Live(updates);
        self
    }

    pub(crate) fn snapshot(mut self, versions: &'a [Option<u64>]) -> Self {
        self.generations = Generations::Snapshot(versions);
        self
    }

    pub(crate) fn covers(&self, idx: usize) -> bool {
        self.satisfaction.get(idx).is_some_and(|proof| {
            proof.covers_at(|| match self.generations {
                Generations::Live(updates) => {
                    updates.get(idx)?.as_ref().map(DynamicExprUpdates::version)
                }
                Generations::Snapshot(versions) => versions.get(idx).copied().flatten(),
            })
        })
    }

    /// Partial proofs have static row scope. Missing and stale generation
    /// proofs cannot discharge any part of a residual.
    pub(crate) fn proven_rows(&self, idx: usize) -> Option<&crate::plan::RowSet> {
        match self.satisfaction.get(idx)? {
            ConjunctSatisfaction::Partial(rows) => Some(rows),
            _ => None,
        }
    }

    pub(crate) fn remaining(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.count).filter(|&idx| !self.covers(idx))
    }

    pub(crate) fn any_remaining(&self) -> bool {
        self.remaining().next().is_some()
    }

    /// Whether a residual region differs from the full predicate set.
    pub(crate) fn has_discharged(&self) -> bool {
        (0..self.satisfaction.len().min(self.count)).any(|idx| self.covers(idx))
    }
}
