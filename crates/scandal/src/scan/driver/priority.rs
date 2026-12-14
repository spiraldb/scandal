//! Rank a bounded set of eligible visits. Missing estimates never block a claim.

use std::cmp::Ordering;

use vortex_array::aggregate_fn::fns::{max::Max, min::Min, null_count::NullCount};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;

use crate::format::ZoneRankingHint;
use crate::plan::combinators::is_float_nan;
use crate::plan::{
    AggRequest, BoundExpression, EvidenceView, MetadataRequest, NumericalAggregateOpts,
    PartitionSequence, Plan, ValueBound,
};

/// Advisory traversal of unordered input. Bound estimates have no effect
/// on the coordinates or eligibility of a visit.
#[derive(Clone, Debug)]
pub struct SubtreeRanking {
    /// Bound sort-key expression evaluated against file/zone `min`/`max` stats.
    pub expr: BoundExpression,
    /// `true` for `DESC` (visit highest `max` first), `false` for `ASC` (visit lowest `min` first).
    pub descending: bool,
    /// Minimum average zone span (in rows) before intra-file zone reordering activates,
    /// preserving contiguous read coalescing on fine-grained object-store layouts.
    pub min_zone_rows: u64,
    nulls_first: bool,
    pub(in crate::scan) external_feedback: bool,
}

impl SubtreeRanking {
    pub(in crate::scan) const WINDOW: usize = 64;

    /// Default minimum zone span (64K rows) for intra-file zone reordering.
    pub const DEFAULT_MIN_ZONE_ROWS: u64 = 65_536;

    /// Constructs an ascending (`min`-first) priority scheduling hint.
    #[must_use]
    pub const fn ascending(expr: BoundExpression) -> Self {
        Self {
            expr,
            descending: false,
            min_zone_rows: Self::DEFAULT_MIN_ZONE_ROWS,
            nulls_first: false,
            external_feedback: false,
        }
    }

    /// Constructs a descending (`max`-first) priority scheduling hint.
    #[must_use]
    pub const fn descending(expr: BoundExpression) -> Self {
        Self {
            expr,
            descending: true,
            min_zone_rows: Self::DEFAULT_MIN_ZONE_ROWS,
            nulls_first: false,
            external_feedback: false,
        }
    }

    /// Overrides the minimum average zone span (in rows) for intra-file zone reordering.
    #[must_use]
    pub const fn with_min_zone_rows(mut self, min_zone_rows: u64) -> Self {
        self.min_zone_rows = min_zone_rows;
        self
    }

    /// Returns the extreme-value [`AggRequest`] (`Max` for descending, `Min` for ascending).
    #[must_use]
    pub(crate) fn agg_request(&self) -> MetadataRequest {
        let func = if self.descending {
            Max.bind(NumericalAggregateOpts::default())
        } else {
            Min.bind(NumericalAggregateOpts::default())
        };
        MetadataRequest::Exact(AggRequest::expr(self.expr.clone(), func))
    }

    pub(crate) fn bound_request(&self) -> MetadataRequest {
        MetadataRequest::Bound(ValueBound {
            input: self.expr.clone(),
            upper: self.descending,
        })
    }

    /// Earlier results can prune later partitions through an execution-specific
    /// consumer outside the compiled request, such as a file pruner.
    #[must_use]
    pub const fn with_external_feedback(mut self) -> Self {
        self.external_feedback = true;
        self
    }

    #[must_use]
    pub const fn with_nulls_first(mut self, enabled: bool) -> Self {
        self.nulls_first = enabled;
        self
    }

    pub(super) fn bind(dtype: &DType, hint: ZoneRankingHint) -> Option<Self> {
        let expr = hint.column.bind_input(dtype).ok()?;
        let order = if hint.descending {
            Self::descending(expr)
        } else {
            Self::ascending(expr)
        };
        Some(
            order
                .with_nulls_first(hint.nulls_first)
                .with_min_zone_rows(1),
        )
    }

    pub(in crate::scan) fn null_request(&self) -> Option<MetadataRequest> {
        (self.nulls_first && self.expr.dtype().is_nullable()).then(|| {
            MetadataRequest::Exact(AggRequest::expr(
                self.expr.clone(),
                NullCount.bind(EmptyOptions),
            ))
        })
    }

    // Treating NaN as equal to every value breaks transitivity.
    pub(in crate::scan) fn key(
        &self,
        bound: Option<Scalar>,
        nulls: Option<&Scalar>,
    ) -> SubtreeRank {
        if nulls
            .and_then(|count| u64::try_from(count).ok())
            .is_some_and(|n| n > 0)
        {
            return SubtreeRank::Null;
        }
        match bound {
            Some(v)
                if !v.is_null()
                    && v.dtype().eq_ignore_nullability(self.expr.dtype())
                    && !is_float_nan(&v) =>
            {
                SubtreeRank::Value(v.into_nullable())
            }
            _ => SubtreeRank::Unknown,
        }
    }

    pub(in crate::scan) fn compare(&self, a: &SubtreeRank, b: &SubtreeRank) -> Ordering {
        match (a, b) {
            (SubtreeRank::Value(a), SubtreeRank::Value(b)) => {
                let order = a.partial_cmp(b).unwrap_or(Ordering::Equal);
                if self.descending {
                    order.reverse()
                } else {
                    order
                }
            }
            (SubtreeRank::Null, SubtreeRank::Null)
            | (SubtreeRank::Unknown, SubtreeRank::Unknown) => Ordering::Equal,
            (SubtreeRank::Null, _) | (_, SubtreeRank::Unknown) => Ordering::Less,
            _ => Ordering::Greater,
        }
    }

    pub(in crate::scan) fn rank(&self, plan: &Plan) -> SubtreeRank {
        let mut view = plan.evidence();
        while let EvidenceView::Restricted(data) | EvidenceView::Indexed { data, .. } = view {
            view = data.evidence();
        }
        // A single child might itself be a whole table. Do not reduce
        // unrelated partitions just to decide what to visit next.
        let ask = |request: &MetadataRequest| match view {
            EvidenceView::Lazy(node) => node.ranking_hint(request, Self::WINDOW),
            // Estimate an unopened partition from its leading zone. Asking
            // even for the zone count can force page-index construction.
            // The estimate never participates in pruning or early termination.
            EvidenceView::Zoned { zones: source, .. } => {
                source.zone_ranking_hints(request, &[0])?.pop().flatten()
            }
            _ => None,
        };
        let bound = ask(&self.bound_request()).or_else(|| match view {
            EvidenceView::Lazy(_) => ask(&self.agg_request()),
            _ => None,
        });
        let nulls = self.null_request().as_ref().and_then(ask);
        self.key(bound, nulls.as_ref())
    }

    pub(in crate::scan) fn order_partitions(
        &self,
        sequence: &PartitionSequence,
        indices: Vec<usize>,
    ) -> Option<Vec<usize>> {
        match sequence {
            PartitionSequence::Stored(children) => Some(
                self.ordered(
                    indices
                        .iter()
                        .copied()
                        .map(|i| (i, self.rank(&children[i]))),
                )
                .unwrap_or(indices),
            ),
            PartitionSequence::OnDemand(source) => {
                let ask = |req: &MetadataRequest| {
                    source
                        .partition_ranking_hints(req, &indices)
                        .filter(|v| v.len() == indices.len())
                };
                let bounds = ask(&self.bound_request()).or_else(|| ask(&self.agg_request()));
                let nulls = self.null_request().as_ref().and_then(ask);
                if bounds.is_none() && nulls.is_none() {
                    return None;
                }
                Some(
                    self.order_values(&indices, bounds.unwrap_or_default(), nulls.as_deref())
                        .unwrap_or(indices),
                )
            }
        }
    }

    pub(in crate::scan) fn order_values(
        &self,
        indices: &[usize],
        values: Vec<Option<Scalar>>,
        nulls: Option<&[Option<Scalar>]>,
    ) -> Option<Vec<usize>> {
        let mut values = values.into_iter();
        self.ordered(indices.iter().copied().enumerate().map(|(slot, i)| {
            let count = nulls.and_then(|v| v.get(slot)).and_then(Option::as_ref);
            (i, self.key(values.next().flatten(), count))
        }))
    }

    pub(in crate::scan) fn ordered(
        &self,
        candidates: impl Iterator<Item = (usize, SubtreeRank)>,
    ) -> Option<Vec<usize>> {
        let mut scored: Vec<_> = candidates.collect();
        // Equal hints carry no preference. In particular they cannot
        // justify cutting a dense, single-owner decode into separate spans.
        let (_, first) = scored.first()?;
        if scored
            .iter()
            .skip(1)
            .all(|(_, k)| self.compare(first, k).is_eq())
        {
            return None;
        }
        scored.sort_unstable_by(|(i, a), (j, b)| self.compare(a, b).then(i.cmp(j)));
        Some(scored.into_iter().map(|(i, _)| i).collect())
    }
}

#[derive(Clone, Debug)]
pub(in crate::scan) enum SubtreeRank {
    Null,
    Value(Scalar),
    Unknown,
}
