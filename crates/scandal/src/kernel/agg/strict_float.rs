//! Compare final bits, including after exporting and merging the scan's partials.
use super::*;
use crate::kernel::group_by::{eval_group_by_chunk, group_by_field_names};
use crate::plan::NullableSum;
use vortex_array::aggregate_fn::combined::PairOptions;
use vortex_array::aggregate_fn::fns::{mean::Mean, sum::Sum, sum_v2::SumV2};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::{ChunkedArray, DictArray, MaskedArray, PrimitiveArray, RunEnd};
use vortex_array::dtype::{Nullability::NonNullable, PType, half::f16};
use vortex_array::stats::{Precision, Stat};
use vortex_expr::{cast, col, root};
use vortex_fastlanes::RLEData;
use vortex_sequence::Sequence;
use vortex_sparse::Sparse;

fn requests(input: BoundExpression, skip_nans: bool) -> [AggRequest; 4] {
    let opts = NumericalAggregateOpts { skip_nans };
    [
        Sum.bind(opts),
        SumV2.bind(opts),
        NullableSum.bind(opts),
        Mean::combined().bind(PairOptions(opts, opts)),
    ]
    .map(|func| AggRequest::expr(input.clone(), func))
}

fn bits(x: &Scalar) -> Option<u64> {
    x.as_primitive().as_::<f64>().map(f64::to_bits)
}

fn check(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<()> {
    let rows = (0..array.len())
        .map(|i| Ok(array.execute_scalar(i, ctx)?.as_primitive().as_::<f64>()))
        .collect::<VortexResult<Vec<_>>>()?;
    let mut inputs = vec![root().bind(array.dtype())?];
    if !matches!(array.dtype(), DType::Primitive(PType::F64, _)) {
        inputs.push(
            cast(
                root(),
                DType::Primitive(PType::F64, array.dtype().nullability()),
            )
            .bind(array.dtype())?,
        );
    }
    for input in inputs {
        for skip in [true, false] {
            let reqs = requests(input.clone(), skip);
            let values = rows
                .iter()
                .flatten()
                .copied()
                .filter(|x| !skip || !x.is_nan());
            let count = values.clone().count();
            let sum = values.fold(0.0, |s, x| s + x);
            let nonempty = rows.iter().any(Option::is_some).then_some(sum);
            let expected = [
                Some(sum),
                nonempty,
                nonempty,
                (count > 0).then(|| sum / count as f64),
            ]
            .map(|x| x.map(f64::to_bits));
            for split in [0, 1, array.len() / 2] {
                let mut state = AccumulatorSet::try_new(&reqs)?;
                if split == 0 {
                    state.accumulate_batch(&reqs, &array, ctx)?;
                } else {
                    state.accumulate_batch(&reqs, &array.slice(0..split)?, ctx)?;
                    state.accumulate_batch(&reqs, &array.slice(split..array.len())?, ctx)?;
                }
                let mut merger = AccumulatorSet::new(&reqs, |_| true)?;
                merger.merge(
                    &state.flush_partials(group_by_field_names(0, reqs.len()))?,
                    ctx,
                )?;
                let actual = merger.finish()?.iter().map(bits).collect::<Vec<_>>();
                assert_eq!(
                    actual,
                    expected,
                    "{} {input} split={split} skip={skip}",
                    array.encoding_id()
                );
            }
        }
    }
    Ok(())
}

#[test]
fn encodings() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let primitive = PrimitiveArray::from_iter([0.1_f64; 40]);
    let rle = RLEData::encode(primitive.as_view(), &mut ctx)?;
    let plain = primitive.into_array();
    let runs = RunEnd::try_new(
        PrimitiveArray::from_iter([10u32, 40]).into_array(),
        PrimitiveArray::from_iter([0.1, 0.2]).into_array(),
        &mut ctx,
    )?;
    let sparse = Sparse::try_new(
        PrimitiveArray::from_iter([8u32]).into_array(),
        PrimitiveArray::from_iter([0.2]).into_array(),
        40,
        0.1.into(),
        &mut ctx,
    )?;
    let masked = MaskedArray::try_new(
        plain.clone(),
        (0..40).map(|i| i % 3 != 0).collect(),
        &mut ctx,
    )?;
    let dict = DictArray::try_new(
        PrimitiveArray::from_iter((0..40u8).map(|i| i % 3)).into_array(),
        PrimitiveArray::from_option_iter([Some(0.1), None, Some(0.2)]).into_array(),
    )?;
    let chunks = ChunkedArray::try_new(
        vec![plain.slice(0..10)?, plain.slice(10..40)?],
        plain.dtype().clone(),
    )?;
    let cached = PrimitiveArray::from_iter([0.1f64; 10]).into_array();
    cached.statistics().set(Stat::Sum, Precision::exact(1.0f64));
    for a in [
        ConstantArray::new(0.1f64, 10).into_array(),
        plain,
        cached,
        runs.into_array(),
        dict.into_array(),
        rle.into_array(),
        sparse.into_array(),
        chunks.into_array(),
        masked.into_array(),
    ] {
        check(a, &mut ctx)?;
    }
    Ok(())
}

#[test]
fn incoming_prefix() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let seq = Sequence::try_new_typed(1i64, 0, NonNullable, 32)?
        .into_array()
        .cast(DType::Primitive(PType::F64, NonNullable))?;
    let chunks = ChunkedArray::try_new(
        vec![ConstantArray::new(1e16, 1).into_array(), seq.clone()],
        seq.dtype().clone(),
    )?;
    check(chunks.into_array(), &mut ctx)?;
    check(
        PrimitiveArray::from_iter(std::iter::once(1e16f32).chain([1.; 32])).into_array(),
        &mut ctx,
    )?;
    check(
        PrimitiveArray::from_iter(std::iter::once(f16::MAX).chain([f16::from_bits(1); 32]))
            .into_array(),
        &mut ctx,
    )
}

#[test]
fn validity_and_nan_policy() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    for rows in [
        vec![None, None],
        vec![Some(-0.), None, Some(0.)],
        vec![Some(f64::NAN), None],
        vec![Some(f64::from_bits(0x7ff8000000001234)), None, Some(1.)],
        vec![Some(f64::INFINITY), Some(f64::NEG_INFINITY)],
        vec![Some(1e16), Some(1.), None, Some(1.)],
    ] {
        check(
            PrimitiveArray::from_option_iter(rows).into_array(),
            &mut ctx,
        )?;
    }
    Ok(())
}

#[test]
fn grouped_across_batches() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    for groups in [1, 2] {
        let keys = if groups == 1 {
            ConstantArray::new(0u32, 33).into_array()
        } else {
            PrimitiveArray::from_iter((0..33u32).map(|i| i % 2)).into_array()
        };
        let values =
            PrimitiveArray::from_iter(std::iter::once(1e16).chain([1f64; 32])).into_array();
        let batch = StructArray::from_fields(&[("k", keys), ("v", values)])?.into_array();
        let reqs = requests(col("v").bind(batch.dtype())?, false);
        let key = col("k").bind(batch.dtype())?;
        let mut states = (0..groups)
            .map(|_| AccumulatorSet::try_new(&reqs))
            .collect::<VortexResult<Vec<_>>>()?;
        for batch in [batch.slice(0..1)?, batch.slice(1..33)?] {
            let grouped = eval_group_by_chunk(&batch, std::slice::from_ref(&key), &reqs, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            for i in 0..grouped.len() {
                let k = grouped
                    .unmasked_field(0)
                    .execute_scalar(i, &mut ctx)?
                    .as_primitive()
                    .as_::<usize>()
                    .unwrap();
                for slot in 0..reqs.len() {
                    states[k].merge_planned_partial(
                        slot,
                        &grouped
                            .unmasked_field(slot + 1)
                            .execute_scalar(i, &mut ctx)?,
                    )?;
                }
            }
        }
        for (k, state) in states.into_iter().enumerate() {
            let values = (0..33)
                .filter(|i| i % groups == k)
                .map(|i| if i == 0 { 1e16 } else { 1. });
            let count = values.clone().count();
            let sum = values.fold(0., |s, x| s + x);
            assert_eq!(
                state.finish()?.iter().map(bits).collect::<Vec<_>>(),
                [sum, sum, sum, sum / count as f64].map(|x: f64| Some(x.to_bits()))
            );
        }
    }
    Ok(())
}

#[test]
fn grouped_half_precision_keeps_independent_nan_policies() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let batch =
        PrimitiveArray::from_option_iter([None, Some(f16::NAN), Some(f16::ONE)]).into_array();
    let key = vortex_expr::lit(1u32).bind(batch.dtype())?;
    let input = root().bind(batch.dtype())?;
    let mut reqs = requests(input.clone(), true).to_vec();
    let opts = PairOptions(
        NumericalAggregateOpts::skip_nans(),
        NumericalAggregateOpts::include_nans(),
    );
    reqs.push(AggRequest::expr(input, Mean::combined().bind(opts)));
    let grouped =
        eval_group_by_chunk(&batch, &[key], &reqs, &mut ctx)?.execute::<StructArray>(&mut ctx)?;
    let mut state = AccumulatorSet::try_new(&reqs)?;
    for i in 0..grouped.len() {
        for slot in 0..reqs.len() {
            state.merge_planned_partial(
                slot,
                &grouped
                    .unmasked_field(slot + 1)
                    .execute_scalar(i, &mut ctx)?,
            )?;
        }
        if i < 2 {
            let sums = state.export_partials()?;
            assert_eq!(sums[2].is_null(), i == 0);
            assert_eq!(sums[1].as_struct().field("is_empty"), Some((i == 0).into()));
        }
    }
    assert_eq!(
        state.finish()?.iter().map(bits).collect::<Vec<_>>(),
        [1., 1., 1., 1., 0.5].map(|x: f64| Some(x.to_bits()))
    );
    Ok(())
}
