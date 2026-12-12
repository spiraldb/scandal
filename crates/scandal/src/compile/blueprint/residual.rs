//! Residual filter planning for a single scope of surviving rows.

use std::sync::Arc;

use vortex_array::expr::BoundExpression;

use crate::plan::{ConjunctSatisfaction, DynamicExprUpdates, ScanQuery};

impl super::Blueprint {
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

    pub(crate) fn remaining(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.count).filter(|&idx| !self.covers(idx))
    }

    pub(crate) fn any_remaining(&self) -> bool {
        self.remaining().next().is_some()
    }

    /// Reuse the cached query unless ancestor proofs or row restrictions require a change.
    /// The caller supplies fresh dynamic snapshots only for filters that survive pruning.
    pub(crate) fn lazy_query(
        &self,
        base: Arc<ScanQuery>,
        has_row_restriction: bool,
        snapshot: impl FnMut(usize) -> BoundExpression,
    ) -> Arc<ScanQuery> {
        let any_satisfied = self.satisfaction.iter().any(ConjunctSatisfaction::is_all);
        if !any_satisfied
            && (!has_row_restriction || (base.has_opaque_filters && !base.compaction_allowed()))
        {
            return base;
        }

        let mut query = base.as_ref().clone();
        if any_satisfied {
            let slots: Arc<[usize]> = self.remaining().collect();
            query.filters = slots.iter().copied().map(snapshot).collect();
            query.residual_slots = Some(slots);
        }
        if has_row_restriction {
            // Preserve row coordinates for the enclosing delete or index selection.
            query = query.with_row_restriction();
        }
        Arc::new(query)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_expr::bound::lit;

    use super::ResidualConjuncts;
    use crate::plan::{ConjunctSatisfaction, RowSet, ScanQuery};

    #[test]
    fn ancestor_proofs_prune_filters_without_losing_row_coordinates() {
        let base = Arc::new(ScanQuery::new(vec![lit(true); 3], None, vec![]));
        let proofs = [
            ConjunctSatisfaction::AllAtGen(7),
            ConjunctSatisfaction::Partial(RowSet::from_range(0..2)),
        ];
        let mut requested = Vec::new();
        let query = ResidualConjuncts::new(3, &proofs)
            .snapshot(&[Some(7)])
            .lazy_query(Arc::clone(&base), true, |idx| {
                requested.push(idx);
                lit(idx == 2)
            });

        assert_eq!(requested, [1, 2]);
        assert_eq!(query.filters, [lit(false), lit(true)]);
        assert!(query.has_opaque_filters);
        assert!(!query.compaction_allowed());
        assert!(base.compaction_allowed());

        let reused = ResidualConjuncts::new(2, &[]).lazy_query(Arc::clone(&query), true, |_| {
            unreachable!("an already restricted query needs no new snapshots")
        });
        assert!(Arc::ptr_eq(&query, &reused));
    }
}
