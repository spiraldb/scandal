// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use super::*;
use vortex_array::aggregate_fn::combined::PairOptions;
use vortex_array::aggregate_fn::fns::mean::Mean;
use vortex_array::arrays::RunEnd;
use vortex_array::stats::{Precision, Stat};
use vortex_temporal::datetime::{Date, TimeUnit};

#[test]
fn joint_ranges_and_sliced_runs_preserve_fused_partials() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let left = PrimitiveArray::from_iter([i64::MIN, i64::MIN + 1, i64::MIN, i64::MIN]).into_array();
    left.statistics().set(Stat::Min, Precision::exact(i64::MIN));
    left.statistics()
        .set(Stat::Max, Precision::exact(i64::MIN + 1));
    let right = PrimitiveArray::from_iter([-8i64, -8, -7, -8]).into_array();
    let runs = RunEnd::try_new(
        PrimitiveArray::from_iter([3u32, 4, 6]).into_array(),
        VarBinViewArray::from_iter_str(["common prefix a", "common prefix b", "common prefix a"])
            .into_array(),
        &mut ctx,
    )?
    .into_array()
    .slice(1..5)?;
    for key in [right, runs] {
        for last in [42, i64::MAX] {
            let values = PrimitiveArray::from_iter([1i64, 3, -2, last]).into_array();
            let batch = StructArray::try_new(
                group_by_field_names(2, 1),
                [left.clone(), key.clone(), values.clone()],
                4,
                Validity::NonNullable,
            )?
            .into_array();
            let keys = [
                get_item("k0", root()).bind(batch.dtype())?,
                get_item("k1", root()).bind(batch.dtype())?,
            ];
            let v = get_item("a0", root()).bind(batch.dtype())?;
            let opts = NumericalAggregateOpts::default();
            let reqs = [
                AggRequest::row_count(),
                AggRequest::expr(v.clone(), SumV2.bind(opts)),
                AggRequest::expr(v.clone(), Min.bind(opts)),
                AggRequest::expr(v, Mean::combined().bind(PairOptions(opts, opts))),
            ];
            let out = eval_group_by_chunk(&batch, &keys, &reqs, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            assert_eq!(out.len(), 3);
            assert_eq!(
                out.unmasked_field(2).execute_scalar(0, &mut ctx)?,
                2u64.into()
            );
            for (i, req) in reqs.iter().enumerate().skip(1) {
                let mut oracle = req.func().accumulator(values.dtype())?;
                for row in [0, 3] {
                    oracle.accumulate(&values.slice(row..row + 1)?, &mut ctx)?;
                }
                assert_eq!(
                    out.unmasked_field(2 + i).execute_scalar(0, &mut ctx)?,
                    oracle.flush()?
                );
            }
        }
    }
    Ok(())
}

#[test]
fn nullable_tuple_extrema_match_per_group_accumulators() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let a = PrimitiveArray::from_iter([u64::MAX; 4]).into_array();
    let b = PrimitiveArray::from_option_iter([Some(-1i8), None, Some(-1), None]).into_array();
    let c = PrimitiveArray::from_iter([1u32, 1, 1, 1]).into_array();
    let days = PrimitiveArray::from_option_iter([Some(5i32), None, Some(-1), None]).into_array();
    for values in [
        BoolArray::from_iter([Some(true), None, Some(false), None]).into_array(),
        ExtensionArray::try_new(
            Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
            days,
        )?
        .into_array(),
    ] {
        let batch = StructArray::try_new(
            group_by_field_names(3, 1),
            [a.clone(), b.clone(), c.clone(), values.clone()],
            4,
            Validity::NonNullable,
        )?
        .into_array();
        let keys = (0..3)
            .map(|i| get_item(format!("k{i}"), root()).bind(batch.dtype()))
            .collect::<VortexResult<Vec<_>>>()?;
        let v = get_item("a0", root()).bind(batch.dtype())?;
        let req = AggRequest::expr(v, Min.bind(NumericalAggregateOpts::default()));
        let out = eval_group_by_chunk(&batch, &keys, std::slice::from_ref(&req), &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), 2);
        for i in 0..2 {
            let mut oracle = req.func().accumulator(values.dtype())?;
            for row in [i, i + 2] {
                oracle.accumulate(&values.slice(row..row + 1)?, &mut ctx)?;
            }
            assert_eq!(
                out.unmasked_field(3).execute_scalar(i, &mut ctx)?,
                oracle.flush()?
            );
        }
    }
    Ok(())
}

#[test]
fn inline_length_boundary_preserves_masked_mean_order() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let keys = [
        "abcdefg",
        "abcdefg\0",
        "same long prefix a",
        "same long prefix b",
    ];
    let input = [Some(1e30f64), Some(1.0), Some(-1e30), None, Some(2.0)];
    let strings = VarBinViewArray::from_iter_str(input.iter().flat_map(|_| keys)).into_array();
    let values = PrimitiveArray::from_option_iter(input.iter().flat_map(|&x| [x; 4])).into_array();
    let batch = StructArray::try_new(
        group_by_field_names(1, 1),
        [strings, values],
        20,
        Validity::NonNullable,
    )?
    .into_array();
    let key = get_item("k0", root()).bind(batch.dtype())?;
    let value = get_item("a0", root()).bind(batch.dtype())?;
    let opts = NumericalAggregateOpts::default();
    let req = AggRequest::expr(value, Mean::combined().bind(PairOptions(opts, opts)));
    let out = eval_group_by_chunk(&batch, &[key], std::slice::from_ref(&req), &mut ctx)?
        .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), batch.len());
    for (i, key) in keys.iter().enumerate() {
        let mut state = req.func().accumulator(&req.input_dtype())?;
        for row in (i..out.len()).step_by(keys.len()) {
            assert_eq!(
                out.unmasked_field(0).execute_scalar(row, &mut ctx)?,
                Scalar::from(*key)
            );
            state.combine_partials(&out.unmasked_field(1).execute_scalar(row, &mut ctx)?)?;
        }
        assert_eq!(state.finish()?.as_primitive().as_::<f64>(), Some(0.5));
    }
    Ok(())
}
