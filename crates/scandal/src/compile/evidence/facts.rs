//! Resident physical facts. A source owns the snapshot and its coordinate system.
//! Only the source can supply facts to a proof or fold. No query mask is cached.

use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use crate::compile::ZoneStats;
use crate::plan::{AggRequest, DynamicExprUpdates, ZoneBounds, ZoneMask, ZoneStatRequest};

/// Immutable statistics projected onto one source's physical zones. A missing
/// column denotes row counts only. Bounds are useful for proofs even where
/// they are too imprecise to produce a Vortex aggregate partial.
#[derive(Debug)]
pub struct ZoneFacts {
    bounds: ZoneBounds,
    column: Option<(BoundExpression, Vec<Option<ZoneStats>>)>,
}

impl ZoneFacts {
    /// Supply only physical row counts, with no implicit column facts.
    #[must_use]
    pub fn rows(bounds: ZoneBounds) -> Self {
        Self {
            bounds,
            column: None,
        }
    }

    /// Each entry must already describe the corresponding range in this
    /// snapshot, with precision weakened for any partial parent coverage.
    pub fn column(
        bounds: ZoneBounds,
        input: BoundExpression,
        zones: Vec<Option<ZoneStats>>,
    ) -> VortexResult<Self> {
        if DynamicExprUpdates::new(&input).is_some() {
            vortex_bail!("Dynamic inputs cannot be cached as physical column facts");
        }
        if zones.len() != bounds.len() {
            vortex_bail!("Expected {} zones, got {}", bounds.len(), zones.len());
        }
        Ok(Self {
            bounds,
            column: Some((input, zones)),
        })
    }

    pub(crate) fn bind(&self, request: ZoneStatRequest<'_>) -> VortexResult<Option<ArrayRef>> {
        let Some((input, zones)) = &self.column else {
            return Ok(None);
        };
        if input != request.input {
            return Ok(None);
        }
        ZoneStats::bind_stat_array(
            zones,
            &self.bounds,
            request.input.dtype(),
            request.agg,
            request.stat_dtype,
        )
    }

    pub(crate) fn matches_bounds(&self, bounds: &ZoneBounds) -> bool {
        match (&self.bounds, bounds) {
            (ZoneBounds::Ragged(lhs), ZoneBounds::Ragged(rhs)) => {
                Arc::ptr_eq(lhs, rhs) || lhs == rhs
            }
            (lhs, rhs) => lhs == rhs,
        }
    }

    /// A whole-plan summary requires disjoint, gapless coverage in plan order.
    pub(crate) fn covers(&self, bounds: &ZoneBounds, rows: u64) -> bool {
        self.matches_bounds(bounds) && bounds.covers(rows)
    }

    /// Only whole physical zones certified by ZoneFold may be selected.
    /// Never reinterpret a pruning array (e.g. widened signed zero) as state.
    #[must_use]
    pub fn partials(&self, req: &AggRequest, whole: &ZoneMask) -> Vec<Option<Scalar>> {
        let n = whole.live.len();
        if self.bounds.len() != n {
            return vec![None; n];
        }
        let stats = match (&self.column, &req.input) {
            (None, None) => None,
            (Some((key, zones)), Some(input)) if key == input => Some(zones),
            _ => return vec![None; n],
        };
        whole
            .live
            .iter()
            .enumerate()
            .map(|(z, &live)| {
                if !live {
                    return None;
                }
                let range = self.bounds.range(z)?;
                let rows = range.end.checked_sub(range.start)?;
                req.try_satisfy_from_zone_stats(stats.and_then(|s| s[z].as_ref()), rows, None)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::ZoneFacts;
    use crate::plan::ZoneBounds;

    #[test]
    fn summary_rejects_overlaps_gaps_and_changed_partitions() {
        let regular = ZoneBounds::Ragged(Arc::from([0..4, 4..8]));
        let facts = ZoneFacts::rows(regular.clone());
        assert!(facts.covers(&regular, 8));
        assert!(!facts.covers(&regular, 9));
        for ranges in [[0..5, 4..8], [0..3, 4..8], [0..5, 5..8]] {
            let valid = ranges[0].end == ranges[1].start;
            let other = ZoneBounds::Ragged(Arc::from(ranges));
            assert!(!facts.covers(&other, 8));
            assert_eq!(ZoneFacts::rows(other.clone()).covers(&other, 8), valid);
        }
    }
}
