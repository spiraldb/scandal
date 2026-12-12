//! Residual filter planning for a single scope of surviving rows.

use std::sync::Arc;

use vortex_array::expr::BoundExpression;

use crate::plan::{ConjunctSatisfaction, ScanQuery};

/// Only whole-scope proofs can remove a filter. Missing entries still require evaluation.
pub(super) struct ResidualConjuncts<'a> {
    count: usize,
    satisfaction: &'a [ConjunctSatisfaction],
}

impl<'a> ResidualConjuncts<'a> {
    pub(super) fn new(count: usize, satisfaction: &'a [ConjunctSatisfaction]) -> Self {
        Self {
            count,
            satisfaction,
        }
    }

    fn remaining(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.count).filter(|&idx| self.satisfaction.get(idx).is_none_or(|s| !s.is_all()))
    }

    pub(super) fn any_remaining(&self) -> bool {
        self.remaining().next().is_some()
    }

    /// Reuse the cached query unless ancestor proofs or row restrictions require a change.
    /// The caller supplies fresh dynamic snapshots only for filters that survive pruning.
    pub(super) fn lazy_query(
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
            query = query.with_filters(self.remaining().map(snapshot).collect());
        }
        if has_row_restriction {
            // Preserve row coordinates for the enclosing delete or index selection.
            query = query
                .with_has_opaque_filters(true)
                .with_compaction_allowed(false);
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
        let query = ResidualConjuncts::new(3, &proofs).lazy_query(Arc::clone(&base), true, |idx| {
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
