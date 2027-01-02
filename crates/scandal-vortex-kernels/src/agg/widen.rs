//! Direct widening `int -> f64` scalar aggregate fast paths (zero `PrimitiveArray<f64>`
//! materialization for `SUM(Cast(int, f64))` / `COUNT(Cast(int, f64))`).

use vortex_array::arrays::{Constant, Primitive, PrimitiveArray};
use vortex_array::dtype::{DType, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_buffer::Buffer;
use vortex_error::VortexResult;

use crate::integer;
use crate::{AggRequest, Reduction, SumKind};
use vortex_array::aggregate_fn::AccumulatorRef;

/// Returns the inner integer expression when `expr` is an infallible widening
/// `Cast(int_expr, Float64)` whose validity is identical to `int_expr`.
pub(crate) fn unwrap_int_to_f64_cast(expr: &BoundExpression) -> Option<&BoundExpression> {
    AggRequest::numeric_f64_source(expr).filter(|inner| inner.dtype().is_int())
}

impl AggRequest {
    /// Peeling a numeric promotion for COUNT must preserve validity and cast errors.
    pub(crate) fn numeric_f64_source(expr: &BoundExpression) -> Option<&BoundExpression> {
        if !matches!(expr.dtype(), DType::Primitive(PType::F64, _)) {
            return None;
        }
        if !expr.is::<Cast>() || expr.children().len() != 1 {
            return None;
        }
        let inner = &expr.children()[0];
        if inner.dtype().is_nullable() && !expr.dtype().is_nullable() {
            return None;
        }
        (inner.dtype().is_int() || inner.dtype().is_float()).then_some(inner)
    }

    pub(super) fn widened_input(&self) -> Option<&BoundExpression> {
        match self.reduction() {
            Reduction::Count { .. } | Reduction::Nulls => {}
            Reduction::Sum(SumKind::Legacy { .. } | SumKind::SumV2 { .. })
                if self.allows_float_reassociation() => {}
            _ => return None,
        }
        unwrap_int_to_f64_cast(self.input()?)
    }
}

/// Accumulates `COUNT` / `NULL_COUNT` / `SUM` / `SUM_V2` over a `Cast(int_expr, f64)` directly
/// from the evaluated integer `inner` array without materializing a `PrimitiveArray<f64>`.
pub(super) fn accumulate_widened(
    reduction: Reduction,
    acc: &mut AccumulatorRef,
    inner: &ArrayRef,
    target_dtype: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<()> {
    let n = inner.len();
    if n == 0 {
        return Ok(());
    }
    if matches!(reduction, Reduction::Count { .. } | Reduction::Nulls) {
        let valid_count = match inner.validity()? {
            Validity::NonNullable | Validity::AllValid => n as u64,
            Validity::AllInvalid => 0,
            Validity::Array(_) => inner.validity()?.execute_mask(n, ctx)?.true_count() as u64,
        };
        let count = if matches!(reduction, Reduction::Count { .. }) {
            valid_count
        } else {
            (n as u64) - valid_count
        };
        return acc.combine_partials(&Scalar::from(count));
    }

    if let Some(constant) = inner.as_opt::<Constant>() {
        if constant.scalar().is_null() {
            return Ok(());
        }
        let Some(p) = constant.scalar().as_primitive_opt() else {
            return Ok(());
        };
        let v_f64 = match_each_integer_ptype!(p.ptype(), |T| {
            p.as_::<T>().map(|v| v as f64).unwrap_or(0.0)
        });
        let total = v_f64 * n as f64;
        return feed_f64_sum(acc, total, target_dtype, ctx);
    }

    let prim = if let Some(p) = inner.as_opt::<Primitive>() {
        p.into_owned()
    } else {
        inner.clone().execute::<PrimitiveArray>(ctx)?
    };
    let valid = prim.validity()?.execute_mask(n, ctx)?;
    // The host lets us add in any order. Integer sums are exact and
    // vectorize, so round only the total.
    #[allow(clippy::unnecessary_cast)]
    let maybe_total = match_each_integer_ptype!(prim.ptype(), |T| {
        let data = prim.as_slice::<T>();
        if size_of::<T>() <= size_of::<i32>() && i32::try_from(n).is_ok() {
            integer::reduce(data, &valid, |v| v as i64, |a, b| a + b).map(|sum| sum as f64)
        } else {
            integer::reduce(data, &valid, |v| v as i128, |a, b| a + b).map(|sum| sum as f64)
        }
    });
    if let Some(total) = maybe_total {
        feed_f64_sum(acc, total, target_dtype, ctx)?;
    }
    Ok(())
}

fn feed_f64_sum(
    acc: &mut AccumulatorRef,
    total: f64,
    target_dtype: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<()> {
    let validity = if target_dtype.is_nullable() {
        Validity::AllValid
    } else {
        Validity::NonNullable
    };
    let single = PrimitiveArray::new(Buffer::from_iter([total]), validity).into_array();
    acc.accumulate(&single, ctx)
}

#[cfg(test)]
mod tests {
    use vortex_array::aggregate_fn::fns::count::Count;
    use vortex_array::aggregate_fn::fns::null_count::NullCount;
    use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts};
    use vortex_array::arrays::{ConstantArray, PrimitiveArray, StructArray};
    use vortex_array::builtins::ArrayBuiltins;
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
    use vortex_array::expr::BoundExpression;
    use vortex_array::scalar::Scalar;
    use vortex_array::scalar_fn::ScalarFnVTableExt;
    use vortex_array::scalar_fn::builtin::cast::Cast;
    use vortex_array::validity::Validity;
    use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
    use vortex_error::VortexResult;
    use vortex_expr::{get_item, root};
    use vortex_session::VortexSession;

    use crate::AccumulatorSet;
    use crate::AggRequest;

    fn check_widened_oracle(col: ArrayRef) -> VortexResult<()> {
        check_cast_oracle(col, true)
    }

    fn check_cast_oracle(col: ArrayRef, reassociate: bool) -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let n = col.len();
        let batch = StructArray::try_new(
            FieldNames::from(["x"]),
            vec![col.clone()],
            n,
            Validity::NonNullable,
        )?
        .into_array();
        let x_expr = get_item("x", root()).bind(batch.dtype())?;
        let f64_dt = DType::Primitive(PType::F64, x_expr.dtype().nullability());
        let cast_expr = BoundExpression::try_new(Cast.bind(f64_dt.clone()), [x_expr])?;
        let opts = NumericalAggregateOpts::default();
        let sum = AggRequest::expr(cast_expr.clone(), SumV2.bind(opts));
        let reqs = [
            AggRequest::expr(cast_expr.clone(), Count.bind(opts)),
            AggRequest::expr(cast_expr, NullCount.bind(EmptyOptions)),
            if reassociate {
                sum.with_float_reassociation()
            } else {
                sum
            },
        ];
        let mut actual = AccumulatorSet::try_new(&reqs)?;
        actual.accumulate_batch(&reqs, &batch, &mut ctx)?;
        let actual_out = actual.finish()?;

        // Oracle: explicitly materialize `Cast(col, f64)` and feed directly into Vortex accumulators.
        let expected_f64 = col.cast(f64_dt.clone())?;
        let mut c_acc = Count.bind(opts).accumulator(&f64_dt)?;
        let mut nc_acc = NullCount.bind(EmptyOptions).accumulator(&f64_dt)?;
        let mut s_acc = SumV2.bind(opts).accumulator(&f64_dt)?;
        c_acc.accumulate(&expected_f64, &mut ctx)?;
        nc_acc.accumulate(&expected_f64, &mut ctx)?;
        if reassociate {
            s_acc.accumulate(&expected_f64, &mut ctx)?;
        } else {
            // A whole primitive batch can use independent summation lanes.
            for row in 0..n {
                s_acc.accumulate(&expected_f64.slice(row..row + 1)?, &mut ctx)?;
            }
        }
        assert_eq!(actual_out[0], c_acc.finish()?);
        assert_eq!(actual_out[1], nc_acc.finish()?);
        assert_eq!(actual_out[2], s_acc.finish()?);
        Ok(())
    }

    #[test]
    fn strict_widening_preserves_row_order() -> VortexResult<()> {
        let mut values = [1_i64; 32];
        values[0] = 1 << 60;
        values[2] = -values[0];
        check_cast_oracle(PrimitiveArray::from_iter(values).into_array(), false)
    }

    #[test]
    fn widened_int_to_f64_sum_and_count_match_cast_oracle_across_types_and_nulls()
    -> VortexResult<()> {
        check_widened_oracle(PrimitiveArray::from_iter(Vec::<i64>::new()).into_array())?;
        check_widened_oracle(PrimitiveArray::from_option_iter([None::<i64>; 32]).into_array())?;
        check_widened_oracle(ConstantArray::new(Scalar::from(42_i64), 73).into_array())?;
        check_widened_oracle(
            ConstantArray::new(
                Scalar::null(DType::Primitive(PType::I32, Nullability::Nullable)),
                19,
            )
            .into_array(),
        )?;
        check_widened_oracle(PrimitiveArray::from_iter(-100_i8..100).into_array())?;
        check_widened_oracle(PrimitiveArray::from_iter(-500_i16..500).into_array())?;
        check_widened_oracle(
            PrimitiveArray::from_option_iter((0_i32..75).map(|i| (i % 3 != 0).then_some(i * 17)))
                .into_array(),
        )?;
        check_widened_oracle(
            PrimitiveArray::from_option_iter(
                (0_i64..131)
                    .map(|i| (i % 5 != 0).then_some(i * 1_000_000_000_007 - 50_000_000_000)),
            )
            .into_array(),
        )?;
        check_widened_oracle(PrimitiveArray::from_iter(0_u8..200).into_array())?;
        check_widened_oracle(PrimitiveArray::from_iter(0_u16..1000).into_array())?;
        check_widened_oracle(PrimitiveArray::from_iter(0_u32..80).into_array())?;
        check_widened_oracle(
            PrimitiveArray::from_option_iter(
                (0_u64..67).map(|i| (i % 2 == 0).then_some(i * 9_000_000_000_001)),
            )
            .into_array(),
        )?;
        Ok(())
    }

    #[test]
    fn nullable_int_to_non_nullable_f64_cast_is_not_unwrapped_and_errors_on_nulls()
    -> VortexResult<()> {
        let col = PrimitiveArray::from_option_iter([Some(1_i32), None, Some(3_i32)]).into_array();
        let batch =
            StructArray::try_new(FieldNames::from(["x"]), vec![col], 3, Validity::NonNullable)?
                .into_array();
        let x_expr = get_item("x", root()).bind(batch.dtype())?;
        let non_nullable_f64 = DType::Primitive(PType::F64, Nullability::NonNullable);
        let cast_expr = BoundExpression::try_new(Cast.bind(non_nullable_f64), [x_expr])?;
        assert!(super::unwrap_int_to_f64_cast(&cast_expr).is_none());

        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let reqs = vec![AggRequest::expr(
            cast_expr,
            SumV2.bind(NumericalAggregateOpts::default()),
        )];
        let mut accs = AccumulatorSet::try_new(&reqs)?;
        assert!(accs.accumulate_batch(&reqs, &batch, &mut ctx).is_err());
        Ok(())
    }
}
