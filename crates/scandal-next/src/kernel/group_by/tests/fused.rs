use super::*;
use crate::kernel::decimal::{WIDE_CALLS, arithmetic};
use crate::kernel::minute::{CALLS, Minute, MinuteOp};
use crate::plan::{lit, numeric};
use crate::kernel::agg::ExprUseCounts;
use vortex_array::aggregate_fn::combined::PairOptions;
use vortex_array::aggregate_fn::fns::mean::Mean;
use vortex_array::arrays::DecimalArray;
use vortex_array::dtype::DecimalDType;
use vortex_array::scalar::NumericOperator;
use vortex_expr::{ScalarFnExprExt, col};
use vortex_temporal::datetime::{TimeUnit, Timestamp};

fn decimals() -> VortexResult<ArrayRef> {
    let a = DecimalDType::new(15, 2);
    let x = DecimalArray::from_iter([100, -50, 20, 40, 90, 10], a);
    let dict = DecimalArray::from_iter([-3, 4], a);
    let codes = PrimitiveArray::from_iter([0u32, 0, 1, 1, 1, 0]);
    let y = DictArray::try_new(codes.into_array(), dict.into_array())?;
    let keys = PrimitiveArray::from_iter([0i32, 1, 0, 1, 0, 1]);
    Ok(StructArray::try_new(
        FieldNames::from(["k", "x", "y"]),
        [keys.into_array(), x.into_array(), y.into_array()],
        6,
        Validity::NonNullable,
    )?
    .into_array())
}

fn measures(batch: &ArrayRef) -> VortexResult<Vec<AggRequest>> {
    let d = DecimalDType::new(15, 2);
    let p = DecimalDType::new(32, 4);
    let prod = arithmetic(NumericOperator::Mul, d, d, p, [col("x"), col("y")]).unwrap();
    let diff = arithmetic(NumericOperator::Sub, p, p, p, [prod.clone(), prod.clone()]).unwrap();
    let opts = NumericalAggregateOpts::default();
    Ok(vec![
        AggRequest::expr(prod.bind(batch.dtype())?, SumV2.bind(opts)),
        AggRequest::expr(diff.bind(batch.dtype())?, SumV2.bind(opts)),
        AggRequest::expr(col("y").bind(batch.dtype())?, Count.bind(opts)),
        AggRequest::expr(col("y").bind(batch.dtype())?, SumV2.bind(opts)),
        AggRequest::expr(
            col("y").bind(batch.dtype())?,
            Mean::combined().bind(PairOptions(opts, opts)),
        ),
        AggRequest::row_count(),
    ])
}

#[test]
fn repeated_checked_child_is_shared_even_in_one_measure() -> VortexResult<()> {
    let reqs = measures(&decimals()?)?;
    let product = reqs[0].input().unwrap();
    for requests in [&reqs[1..2], &reqs[..]] {
        assert!(ExprUseCounts::from_requests(requests, |_| None).is_shared(product));
    }
    Ok(())
}

fn grouped(batch: &ArrayRef, reqs: &[AggRequest]) -> VortexResult<GroupScratch> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut scratch = GroupScratch::default();
    let key = col("k").bind(batch.dtype())?;
    let out = eval_grouped_partials(batch, &[key], reqs, &mut scratch, &mut ctx)?
        .execute::<StructArray>(&mut ctx)?;
    for (i, req) in reqs.iter().enumerate() {
        let mut oracle = req.func().accumulator(&req.input_dtype())?;
        for group in 0..2 {
            if let Some(expr) = req.input() {
                let input = apply_bound_rebound(batch.clone(), expr)?;
                let indices = PrimitiveArray::from_iter((group as u32..6).step_by(2));
                oracle.accumulate(&input.take(indices.into_array())?, &mut ctx)?;
                assert_eq!(
                    out.unmasked_field(i + 1).execute_scalar(group, &mut ctx)?,
                    oracle.flush()?
                );
            }
        }
    }
    Ok(scratch)
}

#[test]
fn bounded_products_keep_native_storage_through_sum() -> VortexResult<()> {
    let batch = decimals()?;
    let reqs = measures(&batch)?;
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    WIDE_CALLS.set(0);
    let out = eval_grouped_partials(
        &batch,
        &[col("k").bind(batch.dtype())?],
        &reqs,
        &mut GroupScratch::default(),
        &mut ctx,
    )?;
    assert_eq!(out.len(), 2);
    assert_eq!(WIDE_CALLS.get(), 0);
    Ok(())
}

#[test]
fn one_accumulator_per_distinct_input_including_dictionary_mean() -> VortexResult<()> {
    let batch = decimals()?;
    let scratch = grouped(&batch, &measures(&batch)?)?;
    assert_eq!(scratch.groups.sums.len(), 2 * 3);
    Ok(())
}

#[test]
fn dictionary_tuple_uses_direct_slots_and_gathers_original_values() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut scratch = GroupScratch::default();
    let codes = PrimitiveArray::from_iter((0..600u32).map(|i| i % 2));
    let dict = DictArray::try_new(
        codes.into_array(),
        VarBinViewArray::from_iter_str(["blue", "orange"]).into_array(),
    )?;
    let b = VarBinViewArray::from_iter_str(["a", "b", "c"].into_iter().cycle().take(600));
    let batch = StructArray::try_new(
        FieldNames::from(["a", "b", "v"]),
        [
            dict.into_array(),
            b.into_array(),
            PrimitiveArray::from_iter(0..600i32).into_array(),
        ],
        600,
        Validity::NonNullable,
    )?
    .into_array();
    let keys = [col("a").bind(batch.dtype())?, col("b").bind(batch.dtype())?];
    let sum = AggRequest::expr(
        col("v").bind(batch.dtype())?,
        SumV2.bind(Default::default()),
    );
    let out = eval_grouped_partials(&batch, &keys, &[sum], &mut scratch, &mut ctx)?
        .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 6);
    assert_eq!(
        out.unmasked_field(0).execute_scalar(1, &mut ctx)?,
        Scalar::from("orange")
    );
    assert!(scratch.table.is_empty());
    Ok(())
}

#[test]
fn minute_groups_use_dense_ordinals_across_epoch() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for op in [MinuteOp::Extract, MinuteOp::Truncate] {
        let mut scratch = GroupScratch::default();
        let dtype = Timestamp::new(TimeUnit::Microseconds, Nullability::NonNullable).erased();
        let values =
            PrimitiveArray::from_iter([-1i64, 1, 60_000_001].into_iter().cycle().take(600));
        let batch = ExtensionArray::try_new(dtype, values.into_array())?.into_array();
        let key = Minute.new_expr(op, [root()]).bind(batch.dtype())?;
        let out = eval_grouped_partials(
            &batch,
            &[key],
            &[AggRequest::row_count()],
            &mut scratch,
            &mut ctx,
        )?
        .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), 3);
        assert_eq!(
            out.unmasked_field(1).execute_scalar(0, &mut ctx)?,
            Scalar::from(200u64)
        );
        assert!(scratch.table.is_empty());
        assert!(scratch.starts.is_empty());
    }
    Ok(())
}

#[test]
fn single_product_needs_no_wide_array_either() -> VortexResult<()> {
    let batch = decimals()?;
    let reqs = measures(&batch)?;
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    WIDE_CALLS.set(0);
    eval_grouped_partials(
        &batch,
        &[col("k").bind(batch.dtype())?],
        &reqs[..1],
        &mut GroupScratch::default(),
        &mut ctx,
    )?;
    assert_eq!(WIDE_CALLS.get(), 0);
    Ok(())
}

#[test]
fn wide_product_and_partial_nulls_match_independent_reductions() -> VortexResult<()> {
    let d = DecimalDType::new(15, 2);
    for x in [Some(100_000_000_000i64), None] {
        let a = DecimalArray::from_option_iter([x, Some(13), x, None, Some(-12), Some(22)], d);
        let b = DecimalArray::from_iter([100_000_000_000i64, 1, -8, 7, 4, 3], d);
        let k = PrimitiveArray::from_iter([0i32, 1, 0, 1, 0, 1]);
        let batch = StructArray::try_new(
            FieldNames::from(["k", "x", "y"]),
            [k.into_array(), a.into_array(), b.into_array()],
            6,
            Validity::NonNullable,
        )?
        .into_array();
        grouped(&batch, &measures(&batch)?)?;
    }
    Ok(())
}

#[test]
fn runs_reuse_narrow_dictionary_sums_across_block_boundaries() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut scratch = GroupScratch::default();
    let dt = DecimalDType::new(15, 2);
    let values = DecimalArray::from_iter([-11i64, 17], dt);
    let n = 2053;
    let codes = PrimitiveArray::from_iter((0..n as u32).map(|i| i % 2));
    let dict = DictArray::try_new(codes.into_array(), values.into_array())?;
    let k = PrimitiveArray::from_iter((0..n as u32).map(|i| i / 513));
    let batch = StructArray::try_new(
        FieldNames::from(["k", "v"]),
        [k.into_array(), dict.into_array()],
        n,
        Validity::NonNullable,
    )?
    .into_array();
    let sum = AggRequest::expr(
        col("v").bind(batch.dtype())?,
        SumV2.bind(Default::default()),
    );
    let out = eval_grouped_partials(
        &batch,
        &[col("k").bind(batch.dtype())?],
        &[sum],
        &mut scratch,
        &mut ctx,
    )?;
    assert_eq!(out.len(), 5);
    assert_eq!(scratch.groups.sums, [1525, 1553, 1525, 1553, -11]);
    assert!(
        scratch.groups.rows.is_empty(),
        "a run already determines its slot"
    );
    Ok(())
}

#[test]
fn aligned_timestamp_storage_groups_without_hashing_and_rejects_off_grid_values() -> VortexResult<()>
{
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for extra in [0, 1] {
        let mut scratch = GroupScratch::default();
        let dtype = Timestamp::new(TimeUnit::Microseconds, Nullability::NonNullable).erased();
        let values = PrimitiveArray::from_iter(
            [-60_000_000i64, 0, 60_000_000, extra]
                .into_iter()
                .cycle()
                .take(600),
        );
        let batch = ExtensionArray::try_new(dtype, values.into_array())?.into_array();
        let key = root().bind(batch.dtype())?;
        let out = eval_grouped_partials(
            &batch,
            &[key],
            &[AggRequest::row_count()],
            &mut scratch,
            &mut ctx,
        )?
        .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), 3 + extra as usize);
        if extra == 0 {
            assert_eq!(
                out.unmasked_field(1).execute_scalar(1, &mut ctx)?,
                Scalar::from(300u64)
            );
            assert!(scratch.table.is_empty());
        }
    }
    Ok(())
}

#[test]
fn computed_integer_key_runs_once_across_grouping_attempts_and_export() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let dtype = Timestamp::new(TimeUnit::Microseconds, Nullability::NonNullable).erased();
    let values = PrimitiveArray::from_iter(
        [0i64, 60_000_000, 120_000_000]
            .into_iter()
            .cycle()
            .take(600),
    );
    let batch = ExtensionArray::try_new(dtype, values.into_array())?.into_array();
    let minutes = Minute.new_expr(MinuteOp::Extract, [root()]);
    let key = numeric(NumericOperator::Add, minutes, lit(1i64)).bind(batch.dtype())?;
    CALLS.set(0);
    let out = eval_grouped_partials(
        &batch,
        &[key],
        &[AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?
    .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 3);
    assert_eq!(
        out.unmasked_field(0)
            .execute_scalar(2, &mut ctx)?
            .as_primitive()
            .as_::<i64>(),
        Some(3)
    );
    assert_eq!(CALLS.get(), 1);
    Ok(())
}

#[test]
fn direct_integer_index_cheaper_than_minimum_hash_table() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut scratch = GroupScratch::default();
    let n = 2500;
    let k = PrimitiveArray::from_iter((0..n as u32).map(|i| (i % 1500) * 9));
    let values = PrimitiveArray::from_iter(0..n as i32);
    let batch = StructArray::try_new(
        FieldNames::from(["k", "v"]),
        [k.into_array(), values.into_array()],
        n,
        Validity::NonNullable,
    )?
    .into_array();
    let sum = AggRequest::expr(
        col("v").bind(batch.dtype())?,
        SumV2.bind(Default::default()),
    );
    let out = eval_grouped_partials(
        &batch,
        &[col("k").bind(batch.dtype())?],
        &[sum],
        &mut scratch,
        &mut ctx,
    )?
    .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 1500);
    assert_eq!(
        out.unmasked_field(0).execute_scalar(123, &mut ctx)?,
        Scalar::from(1107u32)
    );
    assert!(scratch.table.is_empty());
    Ok(())
}

#[test]
fn singleton_product_keeps_the_narrow_proof_without_a_reduction() -> VortexResult<()> {
    let batch = decimals()?;
    let reqs = measures(&batch)?;
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    WIDE_CALLS.set(0);
    let out = singleton_groups(
        &batch,
        vec![PrimitiveArray::from_iter(0..6i32).into_array()],
        &reqs[..1],
        &mut ctx,
    )?
    .execute::<StructArray>(&mut ctx)?;
    let sums = out
        .unmasked_field(1)
        .clone()
        .execute::<StructArray>(&mut ctx)?;
    let values = sums
        .unmasked_field(0)
        .clone()
        .execute::<DecimalArray>(&mut ctx)?;
    for (row, expected) in [-300, 150, 80, 160, 360, -30].into_iter().enumerate() {
        let value = values.execute_scalar(row, &mut ctx)?;
        assert_eq!(
            value.as_decimal().decimal_value().unwrap().cast::<i64>(),
            Some(expected)
        );
    }
    assert_eq!(WIDE_CALLS.get(), 0);
    Ok(())
}
