//! Legality of exact reductions. The same selection may be fully covered by
//! one field's zones and cut through another field's zones.

#[cfg(test)]
mod coverage;
mod fields;
mod groups;
mod ordering;
mod projections;
mod slots;
#[cfg(test)]
mod tests;

pub(in crate::scan) use fields::FieldBatches;
pub(in crate::scan) use groups::GroupRequest;
pub(in crate::scan) use ordering::SumBounds;
pub(in crate::scan) use slots::MeasureRequests;
pub(crate) use slots::{AggregateDemand, AggregateInputs};

use std::ops::Range;

use vortex_array::scalar::Scalar;

use crate::compile::blueprint::ResidualConjuncts;
use crate::kernel::zone_set::ZoneSet;
use crate::plan::{AggRequest, RowSet, ZoneBounds, ZoneSelection};

/// Whole physical zones on which every residual has been discharged.
/// A partial selection, including an exact bitmap result, is still useful for
/// pruning, but cannot consume an exact partial for the whole zone.
pub(in crate::scan) struct ZoneFold<'a> {
    bounds: &'a ZoneBounds,
    rows: &'a RowSet,
    eligible: ZoneSelection,
}

impl<'a> ZoneFold<'a> {
    pub(in crate::scan) fn selected(
        bounds: &'a ZoneBounds,
        row_count: u64,
        rows: &'a RowSet,
    ) -> Option<Self> {
        if bounds.is_empty() || !bounds.covers(row_count) {
            return None;
        }
        rows.checked_row_count_within(row_count)?;
        let eligible = ZoneSelection::new(bounds.len(), ZoneSet::whole(bounds, rows));
        Some(Self {
            bounds,
            rows,
            eligible,
        })
    }

    /// Proofs travel between sources in row coordinates. Only a whole
    /// physical zone covered by every remaining proof can supply a state.
    pub(in crate::scan) fn require_proofs(mut self, residuals: ResidualConjuncts<'_>) -> Self {
        for idx in residuals.remaining() {
            let Some(rows) = residuals.proven_rows(idx) else {
                self.eligible.selected = ZoneSet::default();
                break;
            };
            self.eligible.selected = self
                .eligible
                .selected
                .intersection(&ZoneSet::whole(self.bounds, rows));
            if self.eligible.selected.is_empty() {
                break;
            }
        }
        self
    }

    pub(in crate::scan) fn selection(&self) -> &ZoneSelection {
        &self.eligible
    }

    pub(in crate::scan) fn bounds(&self) -> &ZoneBounds {
        self.bounds
    }

    pub(in crate::scan) fn possible(&self, require_all: bool) -> bool {
        !self.eligible.selected.is_empty()
            && (!require_all || self.eligible.selected.rows(self.bounds).len() == self.rows.len())
    }

    /// Response offsets are local to this request. Translate back to the
    /// physical domain only for the zones whose states we actually consumed.
    pub(in crate::scan) fn residual(&self, folded: &[bool]) -> RowSet {
        if folded.len() != self.eligible.selected_count() {
            return self.rows.clone();
        }
        if folded.iter().all(|&done| done) {
            return self
                .rows
                .difference(&self.eligible.selected.rows(self.bounds));
        }
        let mut removed: Vec<Range<u64>> = Vec::new();
        for (z, &done) in self.eligible.ordinals().zip(folded) {
            if done && let Some(zone) = self.bounds.range(z) {
                if let Some(prev) = removed.last_mut()
                    && prev.end == zone.start
                {
                    prev.end = zone.end;
                } else {
                    removed.push(zone);
                }
            }
        }
        self.rows
            .difference(&RowSet::from_sorted_disjoint_runs(removed))
    }

    pub(in crate::scan) fn complete(&self, columns: &[Vec<Option<Scalar>>]) -> Vec<bool> {
        let mut folded = vec![true; self.eligible.selected_count()];
        for column in columns {
            if column.len() != folded.len() {
                folded.fill(false);
                break;
            }
            for (ok, partial) in folded.iter_mut().zip(column) {
                *ok &= partial.is_some();
            }
        }
        folded
    }

    pub(in crate::scan) fn counts(&self, request: &AggRequest) -> Vec<Option<Scalar>> {
        self.eligible
            .ordinals()
            .map(|z| {
                let span = self.bounds.range(z)?;
                request.try_satisfy_from_zone_stats(None, span.end - span.start, None)
            })
            .collect()
    }
}
