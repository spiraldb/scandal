//! Conservative overflow proof for mixing checked sums with decoded rows.

use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;

use crate::plan::{AggRequest, ZoneBounds, ZoneMask};

pub(in crate::scan) struct SumBounds {
    pub(in crate::scan) requests: Vec<AggRequest>,
}

impl SumBounds {
    pub(in crate::scan) fn for_requests(aggregates: &[AggRequest]) -> Option<Self> {
        let mut requests = Vec::new();
        for req in aggregates {
            if req.permits_reordered_partials() {
                continue;
            }
            let input = req.input.as_ref()?;
            if !(req.func.is::<Sum>() || req.func.is::<SumV2>())
                || !matches!(input.dtype(), DType::Primitive(PType::I64, _))
            {
                return None;
            }
            let opts = NumericalAggregateOpts::default();
            requests.push(AggRequest::expr(input.clone(), Min.bind(opts)));
            requests.push(AggRequest::expr(input.clone(), Max.bind(opts)));
        }
        (!requests.is_empty()).then_some(Self { requests })
    }

    /// If every contribution is nonnegative and even the upper bound fits,
    /// no subset can overflow. Adding to an existing accumulator is monotone.
    pub(in crate::scan) fn permits_reordering(
        &self,
        columns: &[Vec<Option<Scalar>>],
        bounds: &ZoneBounds,
        live: &ZoneMask,
    ) -> bool {
        if columns.len() != self.requests.len() || bounds.len() != live.live.len() {
            return false;
        }
        let read = |value: &Option<Scalar>| {
            let value = value.as_ref()?;
            if !matches!(value.dtype(), DType::Primitive(PType::I64, _)) {
                return None;
            }
            value.as_primitive_opt()?.as_::<i64>()
        };
        for [minima, maxima] in columns.as_chunks::<2>().0 {
            let mut budget = i64::MAX as u64;
            for (zone, &selected) in live.live.iter().enumerate() {
                if !selected {
                    continue;
                }
                let (Some(min), Some(max), Some(span)) = (
                    minima.get(zone).and_then(read),
                    maxima.get(zone).and_then(read),
                    bounds.range(zone),
                ) else {
                    return false;
                };
                if min < 0 || min > max {
                    return false;
                }
                let rows = span.end - span.start;
                let Some(remaining) = (max as u64)
                    .checked_mul(rows)
                    .and_then(|n| budget.checked_sub(n))
                else {
                    return false;
                };
                budget = remaining;
            }
        }
        true
    }
}
