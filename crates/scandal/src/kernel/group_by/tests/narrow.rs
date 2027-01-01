use super::*;
use crate::kernel::decimal::{WIDE_CALLS, arithmetic};
use crate::plan::{IntegerSum, SumWidth};
use std::time::Instant;
use vortex_array::aggregate_fn::combined::PairOptions;
use vortex_array::aggregate_fn::fns::{mean::Mean, sum::Sum};
use vortex_array::arrays::DecimalArray;
use vortex_array::dtype::DecimalDType;
use vortex_array::dtype::i256;
use vortex_array::scalar::DecimalValue;
use vortex_array::scalar::NumericOperator;
use vortex_array::stats::{Precision, Stat};
use vortex_expr::col;

#[test]
fn reused_group_storage_survives_key_changes_and_releases_outliers() -> VortexResult<()> {
    let mut scratch = GroupScratch::default();
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut run = |scratch: &mut GroupScratch, n: usize, stride: i64| -> VortexResult<_> {
        let keys = PrimitiveArray::from_iter((0..n).map(|i| (i % 17) as i64 * stride)).into_array();
        let values = PrimitiveArray::from_iter((0..n).map(|i| i as i32)).into_array();
        let batch = StructArray::try_new(
            group_by_field_names(1, 1),
            [keys, values],
            n,
            Validity::NonNullable,
        )?
        .into_array();
        let key = get_item("k0", root()).bind(batch.dtype())?;
        let v = get_item("a0", root()).bind(batch.dtype())?;
        let req = AggRequest::expr(v, Sum.bind(Default::default()));
        let out = eval_grouped_partials(&batch, &[key], &[req], scratch, &mut ctx)?;
        let a = out.execute::<StructArray>(&mut ctx)?;
        assert_eq!(a.len(), 17);
        for i in 0..17 {
            let sum = (i..n).step_by(17).sum::<usize>() as i64;
            assert_eq!(
                a.unmasked_field(1)
                    .execute_scalar(i, &mut ctx)?
                    .as_primitive()
                    .as_::<i64>(),
                Some(sum)
            );
        }
        Ok(a)
    };
    let previous = run(&mut scratch, 65536, 100000)?;
    assert!(scratch.groups.rows.capacity() >= 65536);
    assert!(!scratch.table.is_empty());
    let allocations = (scratch.groups.rows.as_ptr(), scratch.table.as_ptr());
    run(&mut scratch, 16384, 1)?;
    run(&mut scratch, 32768, 100000)?;
    assert_eq!(
        allocations,
        (scratch.groups.rows.as_ptr(), scratch.table.as_ptr())
    );
    scratch.groups.rows.reserve(5 << 20);
    run(&mut scratch, 500, 1)?;
    assert!(scratch.groups.rows.capacity() <= 4 << 20);
    assert_eq!(
        previous.unmasked_field(0).execute_scalar(1, &mut ctx)?,
        100000i64.into()
    );
    Ok(())
}

#[test]
fn batch_sum_width_preserves_types_prefix_overflow_and_counts() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let opts = NumericalAggregateOpts::default();
    let mut scratch = GroupScratch::default();
    for (values, fits) in [
        ([10, -20, 30], true),
        ([i64::MIN / 3, 1, -2], true),
        ([i64::MAX, 0, 1], false),
        ([i64::MAX, 1, -1], false),
        ([i64::MIN, -1, 1], false),
        ([0, 0, 0], true),
    ] {
        let input = PrimitiveArray::from_iter(values).into_array();
        input
            .statistics()
            .set(Stat::Min, Precision::exact(*values.iter().min().unwrap()));
        input
            .statistics()
            .set(Stat::Max, Precision::exact(*values.iter().max().unwrap()));
        assert_eq!(SumWidth::Wide.narrow(&input), fits);
        let v = get_item("a0", root()).bind(one_key(&input)?.dtype())?;
        let reqs = [
            AggRequest::expr(v.clone(), IntegerSum.bind(SumWidth::Wide)),
            AggRequest::expr(v.clone(), Mean::combined().bind(PairOptions(opts, opts))),
            AggRequest::expr(v.clone(), SumV2.bind(opts)),
            AggRequest::expr(v, Sum.bind(opts)),
        ];
        let out = by_one_key(&input, &reqs, &mut scratch, &mut ctx)?;
        let wide = out.unmasked_field(1).execute_scalar(0, &mut ctx)?;
        assert_eq!(
            IntegerSum::wide_value(&wide)?,
            Some(values.into_iter().map(i128::from).sum())
        );
        assert_eq!(
            scratch.groups.sums == [values.into_iter().fold(0i64, i64::wrapping_add)],
            fits
        );
    }
    Ok(())
}

#[test]
fn decimal_product_and_mean_widen_only_at_export_when_bounded() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let opts = NumericalAggregateOpts::default();
    for x in [1234567i128, i128::from(i64::MAX), i128::from(i64::MAX) + 1] {
        let input = DecimalArray::from_iter([x, 1, -1], DecimalDType::new(32, 6)).into_array();
        let v = get_item("a0", root()).bind(one_key(&input)?.dtype())?;
        let reqs = [
            AggRequest::expr(v.clone(), SumV2.bind(opts)),
            AggRequest::expr(v, Mean::combined().bind(PairOptions(opts, opts))),
        ];
        let mut scratch = GroupScratch::default();
        // The checked attempt and the resident-bounds path have the same contract.
        by_one_key(&input, &reqs, &mut scratch, &mut ctx)?;
        input
            .statistics()
            .set(Stat::Min, Precision::exact(DecimalValue::I128(-1)));
        input
            .statistics()
            .set(Stat::Max, Precision::exact(DecimalValue::I128(x)));
        assert_eq!(SumWidth::Wide.narrow(&input), x == 1234567);
        by_one_key(&input, &reqs, &mut scratch, &mut ctx)?;
        if x == 1234567 {
            assert_eq!(scratch.groups.sums, [1234567]);
        }
    }
    Ok(())
}

fn one_key(input: &ArrayRef) -> VortexResult<ArrayRef> {
    let key = PrimitiveArray::from_iter([1i32; 3]).into_array();
    Ok(StructArray::try_new(
        group_by_field_names(1, 1),
        [key, input.clone()],
        3,
        Validity::NonNullable,
    )?
    .into_array())
}

fn by_one_key(
    input: &ArrayRef,
    reqs: &[AggRequest],
    scratch: &mut GroupScratch,
    ctx: &mut ExecutionCtx,
) -> VortexResult<StructArray> {
    let batch = one_key(input)?;
    // Exercise the accumulator for one complete run starting at zero.
    let key = batch.as_::<Struct>().unmasked_field(0).clone();
    let out = adaptive::emit_runs(&batch, &[key], reqs, scratch, vec![0], ctx)?
        .execute::<StructArray>(ctx)?;
    for (i, req) in reqs.iter().enumerate() {
        let mut oracle = req.func().accumulator(input.dtype())?;
        oracle.accumulate(input, ctx)?;
        assert_eq!(
            out.unmasked_field(i + 1).dtype(),
            &req.partial_dtype().unwrap()
        );
        assert_eq!(
            out.unmasked_field(i + 1).execute_scalar(0, ctx)?,
            oracle.flush()?
        );
    }
    Ok(out)
}

#[test]
fn run_products_promote_only_after_proving_each_operation_and_prefix() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let d = DecimalDType::new(38, 0);
    let wide = DecimalDType::new(39, 0);
    for (x, y) in [
        (i128::from(i32::MAX), 2i128),
        (i128::from(i64::MAX), 1),
        (i128::from(i64::MIN), -1),
        (10i128.pow(19), 10i128.pow(19)),
        (10i128.pow(20), 10i128.pow(19)),
    ] {
        let values = |v| DecimalArray::from_iter([v, v], d).into_array();
        let batch = StructArray::from_fields(&[("x", values(x)), ("y", values(y))])?.into_array();
        let expr = arithmetic(NumericOperator::Mul, d, d, wide, [col("x"), col("y")]).unwrap();
        let req = AggRequest::expr(expr.bind(batch.dtype())?, SumV2.bind(Default::default()));
        let mut scratch = GroupScratch::default();
        WIDE_CALLS.set(0);
        let key = PrimitiveArray::from_iter([0i32, 0]).into_array();
        let out = adaptive::emit_runs(
            &batch,
            &[key],
            std::slice::from_ref(&req),
            &mut scratch,
            vec![0],
            &mut ctx,
        );
        let Some(product) = x.checked_mul(y) else {
            assert!(
                out.is_err(),
                "i128 overflow must not be hidden by a wide partial"
            );
            continue;
        };
        // A result wider than i64 still needs no canonical product
        // array when both the expression and the batch fit in i128.
        assert_eq!(WIDE_CALLS.get() == 0, product.checked_mul(2).is_some());
        let result = out?
            .execute::<StructArray>(&mut ctx)?
            .unmasked_field(1)
            .execute_scalar(0, &mut ctx)?;
        let mut acc = req.func().accumulator(&req.input_dtype())?;
        acc.combine_partials(&result)?;
        let sum = acc
            .finish()?
            .as_decimal()
            .decimal_value()
            .unwrap()
            .cast::<i256>()
            .unwrap();
        let v = i256::from_i128(product);
        assert_eq!(sum, v.wrapping_add(v));
        assert_eq!(
            !scratch.groups.sums.is_empty(),
            product
                .checked_mul(2)
                .is_some_and(|s| i64::try_from(s).is_ok())
        );
    }
    Ok(())
}

#[test]
fn nullable_sum_keeps_zero_and_rejects_prefix_overflow() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut scratch = GroupScratch::default();
    let opts = NumericalAggregateOpts::include_nans();
    for (values, expected) in [
        ([None, None, None], Ok(None)),
        ([Some(7), None, Some(-7)], Ok(Some(0))),
        ([Some(i64::MAX), Some(1), Some(-1)], Err(())),
    ] {
        let input = PrimitiveArray::from_option_iter(values).into_array();
        let v = get_item("a0", root()).bind(one_key(&input)?.dtype())?;
        let sum = AggRequest::expr(v, crate::plan::NullableSum.bind(opts));
        let result = by_one_key(&input, std::slice::from_ref(&sum), &mut scratch, &mut ctx);
        let Ok(expected) = expected else {
            assert!(result.is_err());
            continue;
        };
        let field = result?.unmasked_field(1).clone();
        assert_eq!(Some(field.dtype()), sum.partial_dtype().as_ref());
        let mut acc = AccumulatorSet::try_new(&[sum])?;
        acc.merge_planned_partial(0, &field.execute_scalar(0, &mut ctx)?)?;
        assert_eq!(
            acc.finish()?.remove(0).as_primitive().typed_value::<i64>(),
            expected
        );
    }
    Ok(())
}

#[test]
#[ignore = "local kernel timings, run in release mode"]
fn dictionary_group_cost() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut scratch = GroupScratch::default();
    let n = 1 << 18;
    for width in [64u32, 8192, 65536] {
        let codes =
            PrimitiveArray::from_iter((0..n).map(|i| (i as u32).wrapping_mul(0x9e37_79b9) % width));
        let keys = DictArray::try_new(
            codes.into_array(),
            PrimitiveArray::from_iter(0..width).into_array(),
        )?;
        let codes = PrimitiveArray::from_iter((0..n).map(|i| (i % 251) as u8));
        let vals = PrimitiveArray::from_iter(-125i16..=125);
        let dict = DictArray::try_new(codes.into_array(), vals.into_array())?.into_array();
        let flat = dict
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .into_array();
        let mut reference = None;
        for (layout, values) in [("flat", flat), ("dict", dict)] {
            let batch = StructArray::try_new(
                group_by_field_names(1, 1),
                [keys.clone().into_array(), values],
                n,
                Validity::NonNullable,
            )?
            .into_array();
            let key = [get_item("k0", root()).bind(batch.dtype())?];
            let value = get_item("a0", root()).bind(batch.dtype())?;
            let requests = [
                AggRequest::row_count(),
                AggRequest::expr(value, Sum.bind(Default::default())),
            ];
            for columns in 1..=2 {
                let mut run = || {
                    eval_grouped_partials(
                        &batch,
                        &key,
                        &requests[..columns],
                        &mut scratch,
                        &mut ctx,
                    )
                };
                let result = run()?;
                let start = Instant::now();
                for _ in 0..32 {
                    std::hint::black_box(run()?);
                }
                let ns = start.elapsed().as_nanos() as f64 / (32 * n) as f64;
                println!("{layout} groups={width} measures={columns} {ns:.2} ns/row");
                assert_eq!(result.len(), width as usize);
                if columns == 2 {
                    let result = result.execute::<StructArray>(&mut ctx)?;
                    let sums = result
                        .unmasked_field(2)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    let sums = sums.as_slice::<i64>();
                    assert_eq!(
                        reference.get_or_insert_with(|| sums.to_vec()).as_slice(),
                        sums
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn widened_means_are_exact_on_plain_and_encoded_input() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut scratch = GroupScratch::default();
    let opts = NumericalAggregateOpts::default();
    let n = 8192usize;
    let keys = PrimitiveArray::from_iter((0..n).map(|i| (i % 7) as i32)).into_array();
    let codes = PrimitiveArray::from_iter((0..n).map(|i| (i % 3) as u8));
    let vals = PrimitiveArray::from_iter([i32::MIN, -1, i32::MAX]);
    let dict = DictArray::try_new(codes.into_array(), vals.into_array())?.into_array();
    let flat = dict
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?
        .into_array();
    for input in [dict, flat] {
        let batch = StructArray::from_fields(&[("k", keys.clone()), ("v", input)])?.into_array();
        let key = get_item("k", root()).bind(batch.dtype())?;
        let dtype = DType::Primitive(PType::F64, Nullability::NonNullable);
        let value = vortex_expr::cast(col("v"), dtype).bind(batch.dtype())?;
        let req = AggRequest::expr(value, Mean::combined().bind(PairOptions(opts, opts)))
            .with_float_reassociation();
        let out = eval_grouped_partials(&batch, &[key], &[req], &mut scratch, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        let avg = out
            .unmasked_field(1)
            .clone()
            .execute::<StructArray>(&mut ctx)?;
        for k in 0..7 {
            let group = (k..n).step_by(7);
            let count = group.len();
            let sum = group
                .map(|i| [i32::MIN, -1, i32::MAX][i % 3] as f64)
                .sum::<f64>();
            let actual = avg.unmasked_field(0).execute_scalar(k, &mut ctx)?;
            assert_eq!(actual.as_primitive().as_::<f64>(), Some(sum));
            assert_eq!(
                avg.unmasked_field(1).execute_scalar(k, &mut ctx)?,
                Scalar::from(count as u64)
            );
        }
    }
    Ok(())
}

#[cfg(target_pointer_width = "64")]
#[test]
fn exact_decimal_partials_cover_the_full_row_domain() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let dtype = DecimalDType::new(18, 2);
    let amount = 10i128.pow(18) - 1;
    let scalar = Scalar::decimal(DecimalValue::I128(amount), dtype, Nullability::Nullable);
    let req = AggRequest::root(
        scalar.dtype().clone(),
        crate::plan::NullableSum.bind(Default::default()),
    );
    let mut merged = AccumulatorSet::try_new(std::slice::from_ref(&req))?;
    for len in [usize::MAX / 2, usize::MAX / 2 + 1] {
        let mut acc = req.func().accumulator(scalar.dtype())?;
        acc.accumulate(
            &ConstantArray::new(scalar.clone(), len).into_array(),
            &mut ctx,
        )?;
        merged.merge_partial(0, &acc.flush()?)?;
    }
    let total = merged.finish()?.remove(0);
    assert_eq!(
        total.as_decimal().decimal_value().unwrap().cast::<i128>(),
        Some(amount * i128::from(u64::MAX))
    );
    Ok(())
}
