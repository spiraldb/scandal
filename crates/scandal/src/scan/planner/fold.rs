//! Legality of exact reductions. The same selection may be fully covered by
//! one field's zones and cut through another field's zones.

mod fields;
mod groups;
mod ordering;
mod slots;
#[cfg(test)]
mod tests;

pub(in crate::scan) use fields::FieldBatches;
pub(in crate::scan) use groups::GroupRequest;
pub(in crate::scan) use ordering::SumBounds;
pub(crate) use slots::AggregateInputs;

use vortex_array::scalar::Scalar;
use vortex_mask::Mask;

use super::coverage::ZoneCoverage;
use crate::compile::blueprint::ResidualConjuncts;
use crate::plan::{AggRequest, RowSet, ZoneBounds, ZoneMask};

/// Whole physical zones on which every residual has been discharged.
/// A partial selection, including an exact bitmap result, is still useful for
/// pruning, but cannot consume an exact partial for the whole zone.
pub(in crate::scan) struct ZoneFold<'a> {
    coverage: ZoneCoverage<'a>,
    eligible: ZoneMask,
}

impl<'a> ZoneFold<'a> {
    pub(in crate::scan) fn selected(
        bounds: &'a ZoneBounds,
        row_count: u64,
        rows: &'a RowSet,
    ) -> Option<Self> {
        let coverage = ZoneCoverage::new(bounds, row_count, rows)?;
        let eligible = coverage.whole().clone();
        Some(Self { coverage, eligible })
    }

    pub(in crate::scan) fn require_proofs(
        mut self,
        residuals: ResidualConjuncts<'_>,
        satisfied: &[Option<Mask>],
    ) -> Self {
        for idx in residuals.remaining() {
            let Some(proof) = satisfied
                .get(idx)
                .and_then(Option::as_ref)
                .filter(|proof| proof.len() == self.eligible.live.len())
            else {
                self.eligible.live.fill(false);
                break;
            };
            for (z, eligible) in self.eligible.live.iter_mut().enumerate() {
                *eligible = *eligible && proof.value(z);
            }
        }
        self
    }

    pub(in crate::scan) fn mask(&self) -> &ZoneMask {
        &self.eligible
    }

    pub(in crate::scan) fn bounds(&self) -> &ZoneBounds {
        self.coverage.bounds()
    }

    pub(in crate::scan) fn possible(&self, require_all: bool) -> bool {
        self.eligible.live.contains(&true)
            && (!require_all
                || (self.coverage.all_whole() && self.coverage.whole() == &self.eligible))
    }

    /// Commit only zones with complete answers. Even a malformed response
    /// cannot restore holes left by an index, a deletion, or a sibling filter.
    pub(in crate::scan) fn residual(&self, folded: &ZoneMask) -> RowSet {
        self.coverage.residual(folded)
    }

    pub(in crate::scan) fn complete(&self, columns: &[Vec<Option<Scalar>>]) -> ZoneMask {
        let mut folded = self.eligible.clone();
        for column in columns {
            if column.len() != folded.live.len() {
                folded.live.fill(false);
                break;
            }
            for (ok, partial) in folded.live.iter_mut().zip(column) {
                *ok &= partial.is_some();
            }
        }
        folded
    }

    pub(in crate::scan) fn counts(&self, request: &AggRequest) -> Vec<Option<Scalar>> {
        self.eligible
            .live
            .iter()
            .enumerate()
            .map(|(z, &eligible)| {
                if !eligible {
                    return None;
                }
                let span = self.bounds().range(z)?;
                request.try_satisfy_from_zone_stats(None, span.end - span.start, None)
            })
            .collect()
    }
}
