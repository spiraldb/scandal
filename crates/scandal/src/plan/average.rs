use super::AggRequest;
use vortex_array::aggregate_fn::fns::{count::Count, sum_v2::SumV2};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::{ScalarFnVTableExt, builtin::cast::Cast};
use vortex_error::VortexResult;

impl AggRequest {
    /// Returns the host's AVG states in [count, sum] order. `sum_dtype` is
    /// the input type for SUM, before the accumulator widens it.
    pub fn average(
        input: BoundExpression,
        non_null: bool,
        sum_dtype: DType,
        opts: NumericalAggregateOpts,
    ) -> VortexResult<[Self; 2]> {
        // Numeric promotion to f64 preserves validity and NaNs. Counting
        // the source lets a separate COUNT use the same state.
        let source = Self::numeric_f64_source(&input).unwrap_or(&input);
        let count = if non_null && !(opts.skip_nans && source.dtype().is_float()) {
            Self::row_count()
        } else {
            Self::expr(source.clone(), Count.bind(opts))
        };
        let target = sum_dtype.with_nullability(input.dtype().nullability());
        let sum = if input.dtype() == &target {
            input
        } else {
            BoundExpression::try_new(Cast.bind(target), [input])?.optimize_recursive()?
        };
        Ok([count, Self::expr(sum, SumV2.bind(opts))])
    }
}
