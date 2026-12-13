//! Conservative overflow proofs for mixing checked sums with decoded rows.

mod domain;

use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;

use crate::plan::{AggRequest, LazyNode, ZoneBounds, ZoneSelection};

pub(crate) struct SumBounds {
    pub(crate) requests: [AggRequest; 2],
}

impl SumBounds {
    /// Even an exact partial can hide an intermediate overflow when
    /// appended to an earlier input. A row-count estimate cannot bound it.
    pub(crate) fn permits_summary(&self, node: &dyn LazyNode) -> bool {
        let rows = if node.has_exact_physical_rows() {
            node.estimated_physical_rows()
        } else if let Some(rows) = node
            .exact_summary(&AggRequest::row_count())
            .and_then(|count| count.as_primitive_opt()?.as_::<u64>())
        {
            rows
        } else {
            return false;
        };
        let [min, max] = &self.requests;
        self.permits_span(
            node.exact_summary(min).as_ref(),
            node.exact_summary(max).as_ref(),
            rows,
        )
    }

    pub(crate) fn for_request(req: &AggRequest) -> Option<Self> {
        let input = req.input.as_ref()?;
        if !(req.func.is::<Sum>() || req.func.is::<SumV2>())
            || !matches!(input.dtype(), DType::Primitive(PType::I64, _))
        {
            return None;
        }
        let opts = NumericalAggregateOpts::default();
        Some(Self {
            requests: [
                AggRequest::expr(input.clone(), Min.bind(opts)),
                AggRequest::expr(input.clone(), Max.bind(opts)),
            ],
        })
    }

    /// Bound both extremes of any prefix, including subsets and arbitrary
    /// permutations. Positive rows cannot offset a potential negative overflow.
    pub(crate) fn permits_reordering(
        &self,
        columns: &[Vec<Option<Scalar>>],
        bounds: &ZoneBounds,
        live: &ZoneSelection,
    ) -> bool {
        let (mut lower, mut upper) = (0_i128, 0_i128);
        Self::check_zones(columns, bounds, live, |min, max, rows| {
            lower += i128::from(min.min(0)) * i128::from(rows);
            upper += i128::from(max.max(0)) * i128::from(rows);
            lower >= i128::from(i64::MIN) && upper <= i128::from(i64::MAX)
        })
    }

    /// Each selected zone must be merged separately in physical order.
    /// Adjacent zones may have opposite signs.
    pub(crate) fn permits_concatenation(
        &self,
        columns: &[Vec<Option<Scalar>>],
        bounds: &ZoneBounds,
        selected: &ZoneSelection,
    ) -> bool {
        Self::check_zones(columns, bounds, selected, Self::monotone)
    }

    pub(crate) fn permits_span(
        &self,
        min: Option<&Scalar>,
        max: Option<&Scalar>,
        row_count: u64,
    ) -> bool {
        Self::extrema(min, max).is_some_and(|(lo, hi)| Self::monotone(lo, hi, row_count))
    }

    /// The partial must fit in isolation. With no cancellation inside the
    /// span, adding it to any prefix overflows iff adding rows in order does.
    fn monotone(min: i64, max: i64, rows: u64) -> bool {
        // i64 * u64 always fits in i128, including i64::MIN * u64::MAX.
        rows != 0
            && ((min >= 0 && i128::from(max) * i128::from(rows) <= i128::from(i64::MAX))
                || (max <= 0 && i128::from(min) * i128::from(rows) >= i128::from(i64::MIN)))
    }

    fn extrema(min: Option<&Scalar>, max: Option<&Scalar>) -> Option<(i64, i64)> {
        let read = |value: &Scalar| {
            if !matches!(value.dtype(), DType::Primitive(PType::I64, _)) {
                return None;
            }
            value.as_primitive_opt()?.as_::<i64>()
        };
        let (lo, hi) = (read(min?)?, read(max?)?);
        (lo <= hi).then_some((lo, hi))
    }

    fn check_zones(
        columns: &[Vec<Option<Scalar>>],
        bounds: &ZoneBounds,
        selected: &ZoneSelection,
        mut check: impl FnMut(i64, i64, u64) -> bool,
    ) -> bool {
        let [minima, maxima] = columns else {
            return false;
        };
        if bounds.len() != selected.zone_count()
            || minima.len() != selected.selected_count()
            || maxima.len() != minima.len()
        {
            return false;
        }
        selected.ordinals().enumerate().all(|(offset, zone)| {
            let Some(span) = bounds.zone_row_range(zone).filter(|span| !span.is_empty()) else {
                return false;
            };
            Self::extrema(minima[offset].as_ref(), maxima[offset].as_ref())
                .is_some_and(|(lo, hi)| check(lo, hi, span.end - span.start))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::dtype::Nullability;

    fn proof() -> SumBounds {
        SumBounds::for_request(&AggRequest::root(
            DType::Primitive(PType::I64, Nullability::Nullable),
            SumV2.bind(NumericalAggregateOpts::default()),
        ))
        .unwrap()
    }

    #[test]
    fn adjacency_requires_a_monotone_representable_partial() {
        let proof = proof();
        let permits = |min: i64, max: i64, rows| {
            proof.permits_span(Some(&min.into()), Some(&max.into()), rows)
        };
        assert!(permits(i64::MIN, 0, 1));
        assert!(permits(i64::MIN / 2, -1, 2));
        assert!(!permits(i64::MIN / 2 - 1, -1, 2));
        assert!(!permits(0, i64::MAX, 2));
        assert!(!permits(-1, 1, 2));
        assert!(!permits(2, 1, 2));
        assert!(permits(0, 0, u64::MAX));
        assert!(!permits(i64::MIN, -1, u64::MAX));
        assert!(!proof.permits_span(None, Some(&0_i64.into()), 1));
        assert!(!proof.permits_span(Some(&0_i32.into()), Some(&0_i64.into()), 1));
    }

    #[test]
    fn compact_extrema_follow_selected_zones_and_share_only_the_reordering_budget() {
        let proof = proof();
        let selected = ZoneSelection::from_iter([true, false, true]);
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count: 5,
        };
        let mut columns = [
            vec![Some(0_i64.into()), Some(i64::MIN.into())],
            vec![Some(1_i64.into()), Some(0_i64.into())],
        ];
        assert!(proof.permits_concatenation(&columns, &bounds, &selected));
        assert!(proof.permits_reordering(&columns, &bounds, &selected));
        columns[0][0] = Some((-1_i64).into());
        assert!(!proof.permits_reordering(&columns, &bounds, &selected));
        columns[0][0] = Some(0_i64.into());
        columns[0][1] = Some(0_i64.into());
        columns[1][1] = Some(i64::MAX.into());
        assert!(proof.permits_concatenation(&columns, &bounds, &selected));
        assert!(!proof.permits_reordering(&columns, &bounds, &selected));
        columns[1][1] = Some((i64::MAX - 2).into());
        assert!(proof.permits_reordering(&columns, &bounds, &selected));
        columns[0].clear();
        assert!(!proof.permits_concatenation(&columns, &bounds, &selected));
    }
}
