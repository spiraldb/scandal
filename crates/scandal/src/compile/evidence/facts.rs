//! Resident physical facts. A source owns the snapshot and its coordinate system.
//! Only the source can supply facts to a proof or fold. No request mask is cached.

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use super::ProofColumn;
use crate::compile::ZoneStats;
use crate::plan::{
    AggRequest, DynamicExprUpdates, IoContext, MetadataRequest, ResidentAggregates, ValueBound,
    ZoneBounds, ZoneSelection, ZoneSource, ZoneStatRequest,
};

/// Immutable statistics projected onto one source's physical zones. A missing
/// column denotes row counts only. Bounds are useful for proofs even where
/// they are too imprecise to produce a Vortex aggregate partial.
#[derive(Clone, Debug)]
pub struct ZoneFacts {
    pub(super) bounds: ZoneBounds,
    column: Option<(BoundExpression, Arc<[Option<ZoneStats>]>)>,
}

/// A validated resident partition can be attached to an entire subtree.
/// Workers share one generation of dynamic proofs across its children.
impl ZoneSource for ZoneFacts {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
        Some(Arc::new(self.clone()))
    }

    fn resident_proof_column(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<ProofColumn>> {
        Ok(match input {
            Some(expr) if self.describes(expr) => Some(ProofColumn::Facts(Arc::new(self.clone()))),
            Some(_) => None,
            None => Some(ProofColumn::Facts(Arc::new(Self::rows(
                self.bounds.clone(),
            )))),
        })
    }

    fn zone_ranking_hints(
        &self,
        request: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.zone_ranking_hints(request, &self.bounds, zones)
    }
}

impl ZoneFacts {
    /// Bind resident statistics as one CPU operation. Use this in
    /// [ZoneSource::bind_zone_stats] when obtaining the facts themselves
    /// may decode a table. Never combine columns from different partitions.
    pub(crate) fn bind_batch(
        source: Arc<dyn ZoneSource>,
        requests: &[ZoneStatRequest<'_>],
        io: &IoContext<'_>,
    ) -> BoxFuture<'static, VortexResult<Vec<Option<ArrayRef>>>> {
        let requests: Vec<_> = requests
            .iter()
            .map(|r| (r.input.clone(), r.agg.clone(), r.stat_dtype.clone()))
            .collect();
        Box::pin(io.compute(move |ctx| {
            let bounds = source.zone_bounds();
            requests
                .iter()
                .map(|(input, agg, stat_dtype)| {
                    let Some(column) = source.resident_proof_column(Some(input))? else {
                        return Ok(None);
                    };
                    if !column.matches_bounds(&bounds) {
                        return Ok(None);
                    }
                    column.bind(
                        ZoneStatRequest {
                            input,
                            agg,
                            stat_dtype,
                        },
                        ctx,
                    )
                })
                .collect()
        }))
    }

    /// Evaluate an ordered batch over a source whose exact answers come
    /// entirely from resident facts. Acquire and validate the physical
    /// partition on the CPU executor, including any window projection.
    pub fn aggregate_job(
        source: Arc<dyn ZoneSource>,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> ResidentAggregates {
        let requests = requests.to_vec();
        let live = live.clone();
        Box::new(move |ctx| {
            let bounds = source.zone_bounds();
            requests
                .iter()
                .map(|request| {
                    let column = source.resident_proof_column(request.input())?;
                    Ok(match column {
                        Some(column) if column.matches_bounds(&bounds) => {
                            let facts = column.facts(ctx)?;
                            facts.partials(request, &live)
                        }
                        _ => vec![None; live.selected_count()],
                    })
                })
                .collect()
        })
    }

    /// The native partition of these facts.
    #[must_use]
    pub const fn bounds(&self) -> &ZoneBounds {
        &self.bounds
    }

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
        Self::shared_column(bounds, input, zones.into())
    }

    /// Share one immutable physical vector across validated bindings to
    /// the same field. Windows with different coverage require new facts.
    pub fn shared_column(
        bounds: ZoneBounds,
        input: BoundExpression,
        zones: Arc<[Option<ZoneStats>]>,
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

    pub(crate) fn describes(&self, input: &BoundExpression) -> bool {
        self.column.as_ref().is_some_and(|(key, _)| key == input)
    }

    pub(crate) fn for_field(&self, input: &BoundExpression) -> Self {
        Self {
            bounds: self.bounds.clone(),
            column: self
                .column
                .as_ref()
                .map(|(_, stats)| (input.clone(), stats.clone())),
        }
    }

    /// Rebase a contiguous interval within a validated physical partition.
    /// Only whole zones retain exact extrema and counts.
    #[must_use]
    pub fn window(&self, window: &Range<u64>) -> Self {
        let bounds = self.bounds.window(window);
        let column = self.column.as_ref().map(|(input, stats)| {
            let selected = self
                .bounds
                .overlapping(window.clone())
                .enumerate()
                .map(|(idx, parent)| {
                    let child = bounds.zone_row_range(idx)?;
                    let span = self.bounds.zone_row_range(parent)?;
                    Some(
                        stats[parent]
                            .as_ref()?
                            .project_to_subrange(child.end - child.start, span.end - span.start),
                    )
                })
                .collect();
            (input.clone(), selected)
        });
        Self { bounds, column }
    }

    /// Both partitions have already been validated over the same rows.
    pub(super) fn refine(&self, bounds: &ZoneBounds) -> VortexResult<Self> {
        let Some((input, zones)) = &self.column else {
            return Ok(Self::rows(bounds.clone()));
        };
        let mut parent = 0;
        let stats = (0..bounds.len())
            .map(|idx| {
                let child = bounds.zone_row_range(idx)?;
                let span = self.bounds.zone_row_range(parent)?;
                let stat = &zones[parent];
                if child.end == span.end {
                    parent += 1;
                }
                if child.start < span.start || child.end > span.end {
                    return None;
                }
                Some(
                    stat.as_ref()?
                        .project_to_subrange(child.end - child.start, span.end - span.start),
                )
            })
            .collect();
        Self::column(bounds.clone(), input.clone(), stats)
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

    /// Split physical chunks only if surviving zones can rank differently.
    /// An unknown score differs from a known score, including a known NULL.
    /// Equal scores still support dynamic proofs over the unsplit chunks.
    #[must_use]
    pub fn has_distinct_ranking_bounds(&self, windows: &[Range<u64>], bound: &ValueBound) -> bool {
        let Some((input, stats)) = &self.column else {
            return false;
        };
        if input != &bound.input {
            return false;
        }
        let mut scores = windows
            .iter()
            .flat_map(|rows| self.bounds.overlapping(rows.clone()))
            .map(|zone| {
                let span = self.bounds.zone_row_range(zone)?;
                bound.from_zone_stats(
                    stats.get(zone)?.as_ref()?,
                    span.end.checked_sub(span.start)?,
                )
            });
        let Some(first) = scores.next() else {
            return false;
        };
        scores.any(|score| score != first)
    }

    /// Project advisory scores from resident facts for the given ordinals,
    /// checking only their coordinates against the provider's partition.
    pub fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        bounds: &ZoneBounds,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        let (input, stats) = self.column.as_ref()?;
        if req.input()? != input || self.bounds.len() != bounds.len() {
            return None;
        }
        // A ragged partition may have millions of cuts. Check only requested
        // coordinates, since these hints can never certify coverage.
        req.zone_ranking_hints(bounds, zones, |z| {
            if self.bounds.zone_row_range(z) != bounds.zone_row_range(z) {
                return None;
            }
            stats.get(z)?.as_ref()
        })
    }

    /// A whole-plan summary requires disjoint, gapless coverage in plan order.
    pub(crate) fn covers(&self, bounds: &ZoneBounds, rows: u64) -> bool {
        self.matches_bounds(bounds) && bounds.covers(rows)
    }

    /// Build final values for this column at its original boundaries.
    ///
    /// Only whole physical zones certified by ZoneAggregateCoverage may be selected.
    /// Never reinterpret a pruning array (e.g. widened signed zero) as state.
    #[must_use]
    pub fn partials(&self, req: &AggRequest, whole: &ZoneSelection) -> Vec<Option<Scalar>> {
        self.selected(req.input(), whole, |stats, rows| {
            req.try_satisfy_from_zone_stats(stats, rows, None)
        })
    }

    /// Bounds describe the physical zones even when only some rows survive.
    #[must_use]
    pub fn value_bounds(&self, req: &ValueBound, whole: &ZoneSelection) -> Vec<Option<Scalar>> {
        self.selected(Some(&req.input), whole, |stats, rows| {
            req.from_zone_stats(stats?, rows)
        })
    }

    fn selected(
        &self,
        input: Option<&BoundExpression>,
        whole: &ZoneSelection,
        answer: impl Fn(Option<&ZoneStats>, u64) -> Option<Scalar>,
    ) -> Vec<Option<Scalar>> {
        let n = whole.selected_count();
        if self.bounds.len() != whole.zone_count() {
            return vec![None; n];
        }
        let stats = match (&self.column, input) {
            (None, None) => None,
            (Some((key, zones)), Some(input)) if key == input => Some(zones),
            _ => return vec![None; n],
        };
        whole
            .ordinals()
            .map(|z| {
                let range = self.bounds.zone_row_range(z)?;
                let rows = range.end.checked_sub(range.start)?;
                answer(stats.and_then(|s| s[z].as_ref()), rows)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::aggregate_fn::fns::null_count::NullCount;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::scalar::Scalar;
    use vortex_error::VortexResult;

    use super::{MetadataRequest, ZoneFacts};
    use crate::compile::ZoneStats;
    use crate::plan::{AggRequest, BoundExpression, ValueBound, ZoneBounds};

    #[test]
    fn ranking_compares_only_surviving_bounds_and_distinguishes_unknowns() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let bound = ValueBound {
            input: BoundExpression::new_root(dtype.clone()),
            upper: false,
        };
        let minimum = |value: i64| {
            Some(ZoneStats::from_raw_bounds(
                Some(Scalar::from(value)),
                None,
                Some(0),
                None,
                false,
                &dtype,
            ))
        };
        let nulls = ZoneStats {
            min: None,
            max: None,
            null_count: Some(4),
            nan_count: None,
            is_exact: false,
        };
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: 4,
            row_count: 24,
        };
        let facts = ZoneFacts::column(
            bounds.clone(),
            bound.input.clone(),
            vec![minimum(1), minimum(2), minimum(1), None, None, Some(nulls)],
        )?;
        assert!(!facts.has_distinct_ranking_bounds(&[1..3, 9..11], &bound));
        assert!(facts.has_distinct_ranking_bounds(&[1..3, 7..9], &bound));
        assert!(!facts.has_distinct_ranking_bounds(&[12..14, 16..20], &bound));
        assert!(facts.has_distinct_ranking_bounds(&[9..11, 12..14], &bound));
        assert!(facts.has_distinct_ranking_bounds(&[16..20, 20..24], &bound));
        assert!(!ZoneFacts::rows(bounds).has_distinct_ranking_bounds(&[0..4, 4..8], &bound));
        Ok(())
    }

    #[test]
    fn sparse_hints_require_the_requested_physical_coordinates() -> VortexResult<()> {
        let input = BoundExpression::new_root(DType::Primitive(PType::I64, Nullability::Nullable));
        let req = AggRequest::expr(input.clone(), NullCount.bind(EmptyOptions));
        let facts = ZoneFacts::column(
            ZoneBounds::Ragged(Arc::from([0..4, 4..8, 8..12])),
            input,
            vec![
                Some(ZoneStats {
                    min: None,
                    max: None,
                    null_count: Some(1),
                    nan_count: None,
                    is_exact: false,
                });
                3
            ],
        )?;
        // The first cut moved. Only the last zone still maps to the same rows.
        let moved = ZoneBounds::Ragged(Arc::from([0..5, 5..8, 8..12]));
        assert_eq!(
            facts.zone_ranking_hints(&MetadataRequest::Exact(req), &moved, &[2, 1, 0]),
            Some(vec![Some(Scalar::from(1_u64)), None, None])
        );
        Ok(())
    }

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
