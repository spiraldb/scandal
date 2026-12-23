//! Direct widening `int -> f64` scalar aggregate fast paths (zero `PrimitiveArray<f64>`
//! materialization for `SUM(Cast(int, f64))` / `COUNT(Cast(int, f64))`).

use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::arrays::{Constant, Primitive, PrimitiveArray};
use vortex_array::dtype::{DType, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_buffer::Buffer;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::plan::{AccumulatorRef, AggregateFnRef};

/// Returns the inner integer expression when `expr` is an infallible widening
/// `Cast(int_expr, Float64)` whose validity is identical to `int_expr`.
pub(in crate::scan) fn unwrap_int_to_f64_cast(expr: &BoundExpression) -> Option<&BoundExpression> {
    if !matches!(expr.dtype(), DType::Primitive(PType::F64, _)) {
        return None;
    }
    if !expr.is::<Cast>() || expr.children().len() != 1 {
        return None;
    }
    let inner = &expr.children()[0];
    // Casting nullable ints to non-nullable f64 fails when nulls are present;
    // only unwrap when nullability cannot introduce a runtime cast error.
    if inner.dtype().is_nullable() && !expr.dtype().is_nullable() {
        return None;
    }
    inner.dtype().is_int().then_some(inner)
}

#[inline]
pub(super) fn supports_widened_cast(func: &AggregateFnRef) -> bool {
    func.is::<Sum>() || func.is::<SumV2>() || func.is::<Count>() || func.is::<NullCount>()
}

/// Accumulates `COUNT` / `NULL_COUNT` / `SUM` / `SUM_V2` over a `Cast(int_expr, f64)` directly
/// from the evaluated integer `inner` array without materializing a `PrimitiveArray<f64>`.
pub(super) fn accumulate_widened(
    func: &AggregateFnRef,
    acc: &mut AccumulatorRef,
    inner: &ArrayRef,
    target_dtype: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<()> {
    let n = inner.len();
    if n == 0 {
        return Ok(());
    }
    if func.is::<Count>() || func.is::<NullCount>() {
        let valid_count = match inner.validity()? {
            Validity::NonNullable | Validity::AllValid => n as u64,
            Validity::AllInvalid => 0,
            Validity::Array(_) => inner.validity()?.execute_mask(n, ctx)?.true_count() as u64,
        };
        let count = if func.is::<Count>() {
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
        let total = sum_constant_f64(v_f64, n);
        return feed_f64_sum(acc, total, target_dtype, ctx);
    }

    let prim = if let Some(p) = inner.as_opt::<Primitive>() {
        p.into_owned()
    } else {
        inner.clone().execute::<PrimitiveArray>(ctx)?
    };
    let validity = prim.validity()?;
    let maybe_total = match validity {
        Validity::AllInvalid => None,
        Validity::NonNullable | Validity::AllValid => {
            let total = match_each_integer_ptype!(prim.ptype(), |T| {
                sum_slice_as_f64(prim.as_slice::<T>(), |v| v as f64)
            });
            Some(total)
        }
        Validity::Array(_) => match validity.execute_mask(n, ctx)? {
            Mask::AllFalse(_) => None,
            Mask::AllTrue(_) => {
                let total = match_each_integer_ptype!(prim.ptype(), |T| {
                    sum_slice_as_f64(prim.as_slice::<T>(), |v| v as f64)
                });
                Some(total)
            }
            Mask::Values(vals) => {
                let slices = vals.slices();
                if slices.is_empty() {
                    None
                } else {
                    let total = match_each_integer_ptype!(prim.ptype(), |T| {
                        let data = prim.as_slice::<T>();
                        let mut acc_sum = 0.0_f64;
                        for &(start, end) in slices {
                            acc_sum += sum_slice_as_f64(&data[start..end], |v| v as f64);
                        }
                        acc_sum
                    });
                    Some(total)
                }
            }
        },
    };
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

/// Matches Vortex `sum_float_all` 16-lane interleaved reduction so `SumV2` on
/// `Cast(int, f64)` preserves lane-reduction accuracy and auto-vectorizes in registers
/// with zero intermediate `PrimitiveArray<f64>` allocation.
#[inline]
fn sum_slice_as_f64<T: Copy>(values: &[T], to_f64: impl Fn(T) -> f64) -> f64 {
    const LANES: usize = 16;
    if values.len() < LANES {
        let mut sum = 0.0_f64;
        for &v in values {
            sum += to_f64(v);
        }
        return sum;
    }
    let mut lanes = [0.0_f64; LANES];
    let (chunks, remainder) = values.as_chunks::<LANES>();
    for chunk in chunks {
        for (lane, &v) in lanes.iter_mut().zip(chunk.iter()) {
            *lane += to_f64(v);
        }
    }
    for (lane, &v) in lanes.iter_mut().zip(remainder.iter()) {
        *lane += to_f64(v);
    }
    let mut width = LANES;
    while width > 1 {
        width /= 2;
        for i in 0..width {
            lanes[i] += lanes[i + width];
        }
    }
    lanes[0]
}

#[inline]
fn sum_constant_f64(v: f64, len: usize) -> f64 {
    // Fast O(1) constant fold; `len` fits losslessly in f64 for any realistic batch size.
    v * (len as f64)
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

    use crate::plan::AggRequest;
    use crate::scan::AccumulatorSet;

    fn check_widened_oracle(col: ArrayRef) -> VortexResult<()> {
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
        let reqs = [
            AggRequest::expr(cast_expr.clone(), Count.bind(opts)),
            AggRequest::expr(cast_expr.clone(), NullCount.bind(EmptyOptions)),
            AggRequest::expr(cast_expr, SumV2.bind(opts)),
        ];
        let mut actual = AccumulatorSet::try_new(&reqs)?;
        actual.accumulate_batch(&batch, &mut ctx)?;
        let actual_out = actual.finish()?;

        // Oracle: explicitly materialize `Cast(col, f64)` and feed directly into Vortex accumulators.
        let expected_f64 = col.cast(f64_dt.clone())?;
        let mut c_acc = Count.bind(opts).accumulator(&f64_dt)?;
        let mut nc_acc = NullCount.bind(EmptyOptions).accumulator(&f64_dt)?;
        let mut s_acc = SumV2.bind(opts).accumulator(&f64_dt)?;
        c_acc.accumulate(&expected_f64, &mut ctx)?;
        nc_acc.accumulate(&expected_f64, &mut ctx)?;
        s_acc.accumulate(&expected_f64, &mut ctx)?;
        assert_eq!(actual_out[0], c_acc.finish()?);
        assert_eq!(actual_out[1], nc_acc.finish()?);
        assert_eq!(actual_out[2], s_acc.finish()?);
        Ok(())
    }

    #[test]
    fn widened_int_to_f64_sum_and_count_match_cast_oracle_across_types_and_nulls()
    -> VortexResult<()> {
        // Cover <16, 16, >16 lane boundaries, signed/unsigned, nullable, all-null, empty, constant.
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
        assert!(accs.accumulate_batch(&batch, &mut ctx).is_err());
        Ok(())
    }
}
