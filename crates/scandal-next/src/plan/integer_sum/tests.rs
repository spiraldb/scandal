use vortex_array::aggregate_fn::{Accumulator, AggregateArgs, AggregateFnVTable, DynAccumulator};
use vortex_array::arrays::{ConstantArray, PrimitiveArray, RunEnd};
use vortex_array::dtype::{DType, NativePType, Nullability::Nullable, PType};
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use super::{IntegerSum, SumWidth};

fn check<T: NativePType + Into<i128>>(pattern: [T; 3], output: PType) -> VortexResult<()> {
    let mut ctx = VortexSession::empty().create_execution_ctx();
    let dtype = DType::Primitive(output, Nullable);
    let values: Vec<T> = pattern.into_iter().cycle().take(2051).collect();
    for per_mille in [0, 1, 500, 999, 1000] {
        // Deliberately leave nonzero data under null bits.
        let valid = |i: usize| (i * 617) % 1000 < per_mille;
        let validity = (0..values.len()).map(valid).collect();
        let batch = PrimitiveArray::new(Buffer::from(values.clone()), validity).into_array();
        let total = values
            .iter()
            .enumerate()
            .filter_map(|(i, &v)| valid(i).then_some(v.into()))
            .reduce(|a: i128, b| a + b);
        let expected = match total {
            None => Scalar::null(dtype.clone()),
            Some(n) => {
                let bits = u64::try_from(n.rem_euclid(1i128 << 64))
                    .map_err(|e| vortex_err!("invalid oracle remainder: {e}"))?;
                if output == PType::I64 {
                    Scalar::primitive(bits.cast_signed(), Nullable)
                } else {
                    Scalar::primitive(bits, Nullable)
                }
            }
        };

        let mut acc = Accumulator::try_new(IntegerSum, SumWidth::Wrapping, batch.dtype().clone())?;
        acc.accumulate(&batch, &mut ctx)?;
        assert_eq!(acc.finish()?, expected);

        // Include empty batches, unaligned bit offsets and word boundaries.
        let mut merged =
            Accumulator::try_new(IntegerSum, SumWidth::Wrapping, batch.dtype().clone())?;
        for range in [0..0, 0..5, 5..69, 69..198, 198..values.len()] {
            acc.accumulate(&batch.slice(range)?, &mut ctx)?;
            let partial = acc.flush()?;
            assert_eq!(partial.dtype(), &dtype);
            merged.combine_partials(&partial)?;
        }
        assert_eq!(merged.finish()?, expected);
    }
    Ok(())
}

#[test]
fn all_widths_match_wide_sum_before_and_after_merging() -> VortexResult<()> {
    check([i8::MAX, i8::MIN, -3], PType::I64)?;
    check([i16::MAX, i16::MIN, -3], PType::I64)?;
    check([i32::MAX, i32::MIN, -3], PType::I64)?;
    check([i64::MAX, i64::MAX, i64::MIN], PType::I64)?;
    check([u8::MAX, 0, 3], PType::U64)?;
    check([u16::MAX, 0, 3], PType::U64)?;
    check([u32::MAX, 0, 3], PType::U64)?;
    check([u64::MAX, 0, 3], PType::U64)
}

#[test]
fn legacy_zero_does_not_turn_empty_into_nonempty() -> VortexResult<()> {
    let mut ctx = VortexSession::empty().create_execution_ctx();
    let empty = PrimitiveArray::from_option_iter([None::<i64>; 3]).into_array();
    let mut acc = Accumulator::try_new(IntegerSum, SumWidth::Wrapping, empty.dtype().clone())?;
    empty.statistics().set(Stat::Sum, Precision::exact(0i64));
    empty.statistics().clear(Stat::NullCount);
    acc.accumulate(&empty, &mut ctx)?;
    assert!(acc.final_scalar()?.is_null());
    empty
        .statistics()
        .set(Stat::NullCount, Precision::exact(3u64));
    acc.accumulate(&empty, &mut ctx)?;
    assert!(acc.final_scalar()?.is_null());

    let actual = PrimitiveArray::from_option_iter([Some(i64::MAX), Some(1)]).into_array();
    actual.statistics().set(Stat::Sum, Precision::inexact(0i64));
    actual
        .statistics()
        .set(Stat::NullCount, Precision::exact(0u64));
    acc.accumulate(&actual, &mut ctx)?;
    assert_eq!(acc.finish()?, Scalar::primitive(i64::MIN, Nullable));
    Ok(())
}

#[test]
fn constant_product_and_merge_can_both_wrap() -> VortexResult<()> {
    let mut ctx = VortexSession::empty().create_execution_ctx();
    let value = Scalar::primitive(i64::MAX, Nullable);
    let batch = ConstantArray::new(value.clone(), 3).into_array();
    let mut acc = Accumulator::try_new(IntegerSum, SumWidth::Wrapping, batch.dtype().clone())?;
    acc.accumulate(&batch, &mut ctx)?;
    assert_eq!(
        acc.final_scalar()?,
        Scalar::primitive(i64::MAX - 2, Nullable)
    );
    assert_eq!(SumWidth::Wrapping.repeated(&value, 3), Some(acc.flush()?));
    acc.accumulate(&batch, &mut ctx)?;
    acc.accumulate(&batch, &mut ctx)?;
    assert_eq!(acc.finish()?, Scalar::primitive(-6i64, Nullable));
    Ok(())
}

#[test]
fn wide_merges_preserve_extremes_across_different_batch_widths() -> VortexResult<()> {
    let mut ctx = VortexSession::empty().create_execution_ctx();
    for (first, offset) in [(i64::MAX, 1_i64), (i64::MIN, -1)] {
        let mut state = Accumulator::try_new(
            IntegerSum,
            SumWidth::Wide,
            DType::Primitive(PType::I64, Nullable),
        )?;
        let mut merged = Accumulator::try_new(
            IntegerSum,
            SumWidth::Wide,
            DType::Primitive(PType::I64, Nullable),
        )?;
        for values in [
            [None, None],
            [Some(offset), Some(offset)],
            [Some(first), Some(first)],
        ] {
            let array = PrimitiveArray::from_option_iter(values).into_array();
            if let Some(value) = values[0] {
                array.statistics().set(Stat::Min, Precision::exact(value));
                array.statistics().set(Stat::Max, Precision::exact(value));
            }
            state.accumulate(&array, &mut ctx)?;
            merged.combine_partials(&state.flush()?)?;
        }
        let expected = (i128::from(first) + i128::from(offset)) * 2;
        assert_eq!(IntegerSum::wide_value(&merged.finish()?)?, Some(expected));
    }
    Ok(())
}

#[test]
fn run_end_reduction_retries_overflow_in_the_requested_width() -> VortexResult<()> {
    let mut ctx = VortexSession::empty().create_execution_ctx();
    for x in [7_i64, i64::MAX] {
        let runs = RunEnd::try_new_offset_length(
            PrimitiveArray::from_iter([4_u32, 7, 10]).into_array(),
            PrimitiveArray::from_option_iter([Some(x), None, Some(-1)]).into_array(),
            2,
            6,
            &mut ctx,
        )?
        .into_array();
        let dtype = IntegerSum
            .return_dtype(&SumWidth::Wide, runs.dtype())
            .unwrap();
        let args = AggregateArgs {
            options: &SumWidth::Wide,
            dtype: runs.dtype(),
            return_dtype: &dtype,
            partial_dtype: &dtype,
        };
        let mut prefix = Some(1);
        // A successful probe must consume the sliced runs without a
        // canonical retry. A checked overflow leaves the prefix untouched.
        assert_eq!(
            IntegerSum.try_accumulate(args, &mut prefix, &runs, &mut ctx)?,
            x == 7
        );
        assert_eq!(prefix, Some(if x == 7 { 14 } else { 1 }));

        let mut wide = Accumulator::try_new(IntegerSum, SumWidth::Wide, runs.dtype().clone())?;
        wide.accumulate(&runs, &mut ctx)?;
        let expected = 2 * i128::from(x) - 1;
        assert_eq!(IntegerSum::wide_value(&wide.finish()?)?, Some(expected));
        let mut wrapping =
            Accumulator::try_new(IntegerSum, SumWidth::Wrapping, runs.dtype().clone())?;
        wrapping.accumulate(&runs, &mut ctx)?;
        assert_eq!(
            wrapping.finish()?,
            Scalar::primitive(expected as i64, Nullable)
        );
    }
    Ok(())
}
