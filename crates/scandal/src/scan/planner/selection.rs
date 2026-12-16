//! Predicate progress in the physical coordinates of one scan domain.
//!
//! Rejections narrow the shared upper bound. Each proof is a lower bound
//! relative to that selection. Borrow the worker's storage so inline compute
//! can retain its masks and column cache without copying either.

use crate::plan::{ConjunctSatisfaction, RowSet};

pub(in crate::scan) struct Selection<'a> {
    live: &'a RowSet,
    proofs: &'a mut [ConjunctSatisfaction],
}

impl<'a> Selection<'a> {
    pub(in crate::scan) fn new(live: &'a RowSet, proofs: &'a mut [ConjunctSatisfaction]) -> Self {
        Self { live, proofs }
    }

    /// Record exact evaluation after the executor has narrowed the live rows.
    /// A dynamic proof is only good for the generation that produced it.
    pub(in crate::scan) fn resolve(&mut self, idx: usize, generation: Option<u64>) {
        if let Some(proof) = self.proofs.get_mut(idx) {
            *proof = ConjunctSatisfaction::satisfied_for(generation);
        }
    }

    pub(in crate::scan) fn prove(&mut self, idx: usize, matches: &RowSet) {
        self.proofs[idx].merge_satisfied(matches, self.live);
    }

    /// Sibling evidence can remove the last unknown row of a static proof.
    pub(in crate::scan) fn promote(&mut self, idx: usize) {
        if let Some(ConjunctSatisfaction::Partial(rows)) = self.proofs.get(idx)
            && rows.len() >= self.live.len()
            && self.live.difference(rows).is_empty()
        {
            self.resolve(idx, None);
        }
    }

    /// An exact answer for part of the live selection rejects only failures
    /// inside its scope. Even a late or overbroad answer cannot restore rows.
    pub(in crate::scan) fn survivors(live: &RowSet, scope: &RowSet, matches: &RowSet) -> RowSet {
        live.difference(&scope.difference(matches))
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_error::VortexResult;
    use vortex_mask::Mask;

    use super::*;
    use crate::compile::ScanProgram;
    use crate::plan::{ZoneBounds, and, gt, lit, lt, root};
    use crate::scan::planner::ProofStrength;
    use crate::scan::planner::progress::PruningEvidence;

    #[test]
    fn late_exact_results_preserve_other_proofs_and_never_restore_rows() {
        let rows = |bits: u32| {
            RowSet::from_indices(
                (0..5)
                    .filter(|&i| bits & (1 << i) != 0)
                    .map(|i| 7 + i * 13)
                    .collect(),
            )
            .unwrap()
        };
        for scope in 0..32 {
            for live in 0..32 {
                for matched in 0..32 {
                    let next = Selection::survivors(&rows(live), &rows(scope), &rows(matched));
                    assert_eq!(next, rows(live & (!scope | matched)));
                }
            }
        }
    }

    #[test]
    fn independent_pages_discharge_a_sibling_without_another_filter() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let filter = and(gt(root(), lit(10_i64)), lt(root(), lit(20_i64))).bind(&dtype)?;
        let program = ScanProgram::project_all(&dtype, Some(filter));
        let mut proofs = [ConjunctSatisfaction::None, ConjunctSatisfaction::None];
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: 4,
            row_count: 24,
        };
        let mut a = PruningEvidence::new(6);
        a.falsify(
            &Mask::from_iter([true, false, false, true, true, true]),
            ProofStrength::Static,
        );
        a.satisfy(
            0,
            Mask::from_iter([false, true, false, false, false, false]),
            ProofStrength::Static,
        );
        let live = a
            .finish(&bounds, &RowSet::from_range(0..24), &mut proofs)
            .candidate_rows;
        let mut b = PruningEvidence::new(4);
        for zone in [0, 3] {
            b.satisfy(
                1,
                Mask::from_iter((0..4).map(|i| i == zone)),
                ProofStrength::Static,
            );
        }
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: 6,
            row_count: 24,
        };
        let live = b.finish(&bounds, &live, &mut proofs).candidate_rows;
        let pending = program.residuals(&proofs);
        assert_eq!(*pending.outstanding(0, &live), RowSet::from_range(8..12));
        let scope = pending.outstanding(1, &live);
        assert_eq!(*scope, RowSet::from_range(6..12));
        let live = Selection::survivors(&live, &scope, &RowSet::from_range(6..8));
        assert_eq!(live, RowSet::from_range(4..8));
        let mut selection = Selection::new(&live, &mut proofs);
        selection.resolve(1, Some(7));
        selection.promote(0);
        let pending = program.residuals(&proofs).snapshot(&[None, Some(7)]);
        assert!(!pending.any_remaining());
        let tightened = program.residuals(&proofs).snapshot(&[None, Some(8)]);
        assert_eq!(*tightened.outstanding(1, &live), live);
        assert!(tightened.outstanding(0, &live).is_empty());
        Ok(())
    }
}
