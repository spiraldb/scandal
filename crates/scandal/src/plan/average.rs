use super::AggRequest;
use crate::condition::may_fail;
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
        sum_dtype: DType,
        opts: NumericalAggregateOpts,
    ) -> VortexResult<[Self; 2]> {
        // Numeric promotion to f64 preserves validity and NaNs. Counting
        // the source lets a separate COUNT use the same state.
        let source = Self::numeric_f64_source(&input).unwrap_or(&input);
        let count = if source.dtype().is_nullable()
            || (opts.skip_nans && source.dtype().is_float())
            || may_fail(source)
        {
            Self::expr(source.clone(), Count.bind(opts))
        } else {
            Self::row_count()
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

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::dtype::{Nullability, PType};

    #[test]
    fn count_preserves_nullable_inputs_and_fallible_casts() -> VortexResult<()> {
        let input = BoundExpression::new_root(DType::Primitive(PType::I32, Nullability::Nullable));
        let opts = NumericalAggregateOpts { skip_nans: false };
        for nullability in [Nullability::Nullable, Nullability::NonNullable] {
            let target = DType::Primitive(PType::F64, nullability);
            let cast = BoundExpression::try_new(Cast.bind(target.clone()), [input.clone()])?;
            let [count, sum] = AggRequest::average(cast.clone(), target, opts)?;
            let expected = if nullability == Nullability::Nullable {
                &input
            } else {
                &cast
            };
            assert_eq!(count.input(), Some(expected));
            assert_eq!(sum.input(), Some(&cast));
        }
        Ok(())
    }
}
