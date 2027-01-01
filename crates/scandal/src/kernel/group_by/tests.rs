// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use crate::kernel::AccumulatorSet;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::Nullability;

use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::{BoolArray, DictArray, VarBinViewArray};
use vortex_expr::{get_item, root};
use vortex_session::VortexSession;

use super::*;

mod boolean;
mod fused;
mod narrow;
mod packed;
mod stream;

/// Merge through the same typed partial contract used by downstream consumers.
fn finish_sum(input: DType, partial: Scalar) -> VortexResult<Scalar> {
    let req = AggRequest::root(input, SumV2.bind(NumericalAggregateOpts::default()));
    assert_eq!(Some(partial.dtype()), req.partial_dtype().as_ref());
    let mut state = AccumulatorSet::try_new(&[req])?;
    state.merge_planned_partial(0, &partial)?;
    Ok(state.finish()?.remove(0))
}

#[test]
fn dict_group_by_and_distinct_match_exact_results() -> VortexResult<()> {
    let session = VortexSession::empty();
    let mut ctx = ExecutionCtx::new(session);

    // Dictionary: ["alpha", "beta", "gamma"] with codes [0, 2, 0, NULL, 2]
    let values = VarBinViewArray::from_iter_str(["alpha", "beta", "gamma"]).into_array();
    let codes = PrimitiveArray::from_option_iter([Some(0u16), Some(2), Some(0), None, Some(2)])
        .into_array();
    let dict_col = DictArray::try_new(codes, values)?.into_array();
    let vals_col = PrimitiveArray::from_iter([10i16, 20, 30, 5, 40]).into_array();
    let batch = StructArray::try_new(
        FieldNames::from(["k", "v"]),
        vec![dict_col, vals_col],
        5,
        Validity::NonNullable,
    )?
    .into_array();
    let dt = batch.dtype().clone();
    let k_expr = get_item("k", root()).bind(&dt)?;
    let v_expr = get_item("v", root()).bind(&dt)?;

    // 1. DISTINCT (aggs = []) -> ["alpha", "gamma", NULL] (3 rows, skips unused "beta")
    let distinct_out = eval_group_by_chunk(&batch, std::slice::from_ref(&k_expr), &[], &mut ctx)?;
    assert_eq!(distinct_out.len(), 3);

    // 2. GROUP BY k: COUNT(*), SUM(v)
    let aggs = vec![
        AggRequest::row_count(),
        AggRequest::expr(v_expr, SumV2.bind(NumericalAggregateOpts::default())),
    ];
    let gb_out = eval_group_by_chunk(&batch, &[k_expr], &aggs, &mut ctx)?;
    assert_eq!(gb_out.len(), 3);
    let st = gb_out.execute::<StructArray>(&mut ctx)?;
    let counts = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let sums = st.unmasked_field(2);
    // Hit order: code 0 ("alpha"): count=2, sum=40; code 2 ("gamma"): count=2, sum=60; NULL: count=1, sum=5.
    assert_eq!(counts.as_slice::<u64>(), &[2, 2, 1]);
    for (row, expected) in [40i64, 60, 5].into_iter().enumerate() {
        let value = finish_sum(
            DType::Primitive(PType::I16, Nullability::NonNullable),
            sums.execute_scalar(row, &mut ctx)?,
        )?;
        assert_eq!(value, Scalar::primitive(expected, Nullability::Nullable));
    }
    Ok(())
}

#[test]
fn sum_i64_and_u64_overflow_returns_err() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());

    // 1. Signed i64 overflow on Dict group key
    {
        let values = VarBinViewArray::from_iter_str(["g0"]).into_array();
        let codes = PrimitiveArray::from_iter([0u16, 0]).into_array();
        let dict_col = DictArray::try_new(codes, values)?.into_array();
        let vals_col = PrimitiveArray::from_iter([i64::MAX, 1i64]).into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["k", "v"]),
            vec![dict_col, vals_col],
            2,
            Validity::NonNullable,
        )?
        .into_array();
        let dt = batch.dtype().clone();
        let k_expr = get_item("k", root()).bind(&dt)?;
        let v_expr = get_item("v", root()).bind(&dt)?;
        let aggs = vec![AggRequest::expr(
            v_expr,
            SumV2.bind(NumericalAggregateOpts::default()),
        )];
        let groups = eval_group_by_chunk(&batch, &[k_expr], &aggs, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        let mut state = AccumulatorSet::try_new(&aggs)?;
        for row in 0..groups.len() {
            state.merge_planned_partial(
                0,
                &groups.unmasked_field(1).execute_scalar(row, &mut ctx)?,
            )?;
        }
        let err = state.finish().unwrap_err();
        assert!(
            err.to_string()
                .contains("Arithmetic overflow in SUM aggregate"),
            "unexpected error: {err}"
        );
    }

    // 2. Unsigned u64 overflow on Primitive group key
    {
        let keys_col = PrimitiveArray::from_iter([7u32, 7]).into_array();
        let vals_col = PrimitiveArray::from_iter([u64::MAX, 1u64]).into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["k", "v"]),
            vec![keys_col, vals_col],
            2,
            Validity::NonNullable,
        )?
        .into_array();
        let dt = batch.dtype().clone();
        let k_expr = get_item("k", root()).bind(&dt)?;
        let v_expr = get_item("v", root()).bind(&dt)?;
        let aggs = vec![AggRequest::expr(
            v_expr,
            SumV2.bind(NumericalAggregateOpts::default()),
        )];
        let groups = eval_group_by_chunk(&batch, &[k_expr], &aggs, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        let mut state = AccumulatorSet::try_new(&aggs)?;
        for row in 0..groups.len() {
            state.merge_planned_partial(
                0,
                &groups.unmasked_field(1).execute_scalar(row, &mut ctx)?,
            )?;
        }
        let err = state.finish().unwrap_err();
        assert!(
            err.to_string()
                .contains("Arithmetic overflow in SUM aggregate"),
            "unexpected error: {err}"
        );
    }
    Ok(())
}

#[test]
fn float_min_max_sum_nan_and_skip_nans_are_order_independent() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());

    for vals in [[1.0f64, f64::NAN], [f64::NAN, 1.0f64]] {
        let keys_col = PrimitiveArray::from_iter([1i32, 1]).into_array();
        let vals_col = PrimitiveArray::from_iter(vals).into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["k", "v"]),
            vec![keys_col, vals_col],
            2,
            Validity::NonNullable,
        )?
        .into_array();
        let dt = batch.dtype().clone();
        let k_expr = get_item("k", root()).bind(&dt)?;
        let v_expr = get_item("v", root()).bind(&dt)?;

        // 1. skip_nans = false -> NaN propagates deterministically regardless of row order.
        let aggs_nan = vec![
            AggRequest::expr(
                v_expr.clone(),
                Min.bind(NumericalAggregateOpts { skip_nans: false }),
            ),
            AggRequest::expr(
                v_expr.clone(),
                Max.bind(NumericalAggregateOpts { skip_nans: false }),
            ),
            AggRequest::expr(
                v_expr.clone(),
                SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
            )
            .with_float_reassociation(),
        ];
        let out_nan =
            eval_group_by_chunk(&batch, std::slice::from_ref(&k_expr), &aggs_nan, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out_nan.len(), 1);
        for col_idx in [1usize, 2, 3] {
            let sc = out_nan
                .unmasked_field(col_idx)
                .execute_scalar(0, &mut ctx)?;
            let mut state = AccumulatorSet::try_new(&aggs_nan[col_idx - 1..col_idx])?;
            state.merge_planned_partial(0, &sc)?;
            let sc = state.finish()?.remove(0);
            assert!(
                sc.as_primitive().typed_value::<f64>().unwrap().is_nan(),
                "expected NaN at col {col_idx} for order {vals:?}, got {sc}"
            );
        }

        // 2. skip_nans = true -> ignores NaN and returns 1.0 in both orders.
        let aggs_skip = vec![
            AggRequest::expr(
                v_expr.clone(),
                Min.bind(NumericalAggregateOpts { skip_nans: true }),
            ),
            AggRequest::expr(
                v_expr.clone(),
                Max.bind(NumericalAggregateOpts { skip_nans: true }),
            ),
            AggRequest::expr(
                v_expr,
                SumV2.bind(NumericalAggregateOpts { skip_nans: true }),
            )
            .with_float_reassociation(),
        ];
        let out_skip = eval_group_by_chunk(&batch, &[k_expr], &aggs_skip, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out_skip.len(), 1);
        for col_idx in [1usize, 2, 3] {
            let sc = out_skip
                .unmasked_field(col_idx)
                .execute_scalar(0, &mut ctx)?;
            let mut state = AccumulatorSet::try_new(&aggs_skip[col_idx - 1..col_idx])?;
            state.merge_planned_partial(0, &sc)?;
            let sc = state.finish()?.remove(0);
            assert_eq!(sc.as_primitive().typed_value::<f64>(), Some(1.0));
        }
    }
    Ok(())
}

#[test]
fn peeled_constant_key_hits_dict_fast_path_and_all_constant_folds_to_one_group() -> VortexResult<()>
{
    let values = VarBinViewArray::from_iter_str(["a", "b", "c"]).into_array();
    let codes = PrimitiveArray::from_iter([0u16, 2, 0, 1, 2, 0]).into_array();
    let dict = DictArray::try_new(codes, values)?.into_array();
    let batch = StructArray::try_new(
        FieldNames::from(["url"]),
        vec![dict],
        6,
        Validity::NonNullable,
    )?
    .into_array();

    let session = VortexSession::empty();
    let mut ctx = ExecutionCtx::new(session);
    let k_const = vortex_expr::lit(1i32).bind(batch.dtype())?;
    let k_url = get_item("url", root()).bind(batch.dtype())?;
    let aggs = vec![AggRequest::row_count()];

    // GROUP BY 1, url -> 3 rows (one per distinct dict value), k0 = 1, exact counts.
    let out = eval_group_by_chunk(&batch, &[k_const.clone(), k_url], &aggs, &mut ctx)?
        .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 3);
    let mut pairs = Vec::new();
    for row in 0..out.len() {
        let k0 = out.unmasked_field(0).execute_scalar(row, &mut ctx)?;
        assert_eq!(k0.as_primitive().typed_value::<i32>(), Some(1));
        let k1 = out
            .unmasked_field(1)
            .execute_scalar(row, &mut ctx)?
            .as_utf8()
            .value()
            .unwrap()
            .to_string();
        let cnt = out
            .unmasked_field(2)
            .execute_scalar(row, &mut ctx)?
            .as_primitive()
            .typed_value::<u64>()
            .unwrap();
        pairs.push((k1, cnt));
    }
    pairs.sort();
    assert_eq!(
        pairs,
        vec![
            ("a".to_string(), 3),
            ("b".to_string(), 1),
            ("c".to_string(), 2),
        ]
    );

    // All-constant keys: GROUP BY 1, 'x' -> single group with count = 6.
    let k_const2 = vortex_expr::lit("x").bind(batch.dtype())?;
    let out_all_const = eval_group_by_chunk(&batch, &[k_const, k_const2], &aggs, &mut ctx)?
        .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out_all_const.len(), 1);
    assert_eq!(
        out_all_const
            .unmasked_field(0)
            .execute_scalar(0, &mut ctx)?
            .as_primitive()
            .typed_value::<i32>(),
        Some(1)
    );
    assert_eq!(
        out_all_const
            .unmasked_field(1)
            .execute_scalar(0, &mut ctx)?
            .as_utf8()
            .value()
            .unwrap()
            .as_str(),
        "x"
    );
    assert_eq!(
        out_all_const
            .unmasked_field(2)
            .execute_scalar(0, &mut ctx)?
            .as_primitive()
            .typed_value::<u64>(),
        Some(6)
    );
    Ok(())
}

#[test]
fn sparse_views_release_unselected_strings() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let strings = VarBinViewArray::from_iter_str((0..4096).map(|i| format!("outlined string {i}")))
        .into_array()
        .slice(0..64)?;
    let batch = StructArray::try_new(
        FieldNames::from(["key"]),
        vec![strings],
        64,
        Validity::NonNullable,
    )?
    .into_array();
    let key = get_item("key", root()).bind(batch.dtype())?;
    let out = eval_grouped_partials(
        &batch,
        &[key],
        &[AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?;
    assert_eq!(out.len(), 64);
    assert!(out.nbytes() < 4096, "retained {} bytes", out.nbytes());
    Ok(())
}

#[test]
fn sparse_dictionary_groups_only_referenced_codes() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let values = VarBinViewArray::from_iter_str((0..4096).map(|i| format!("outlined string {i}")))
        .into_array();
    let key = DictArray::try_new(
        PrimitiveArray::from_iter([2u32, 1, 2, 1]).into_array(),
        values,
    )?
    .into_array();
    let batch = StructArray::try_new(
        FieldNames::from(["key"]),
        vec![key],
        4,
        Validity::NonNullable,
    )?
    .into_array();
    let key = get_item("key", root()).bind(batch.dtype())?;
    let out = eval_grouped_partials(
        &batch,
        &[key],
        &[AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?;
    assert_eq!(out.len(), 2);
    assert!(out.nbytes() < 1024);
    Ok(())
}

#[test]
fn short_scattered_tuple_reduces_wide_partial_states() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let n = 8192;
    let a = VarBinViewArray::from_iter_str(["N", "R", "A"].into_iter().cycle().take(n));
    let b = VarBinViewArray::from_iter_str(["F", "O"].into_iter().cycle().take(n));
    let batch = StructArray::try_new(
        FieldNames::from(["a", "b", "price"]),
        vec![
            a.into_array(),
            b.into_array(),
            PrimitiveArray::from_iter(0..n as i32).into_array(),
        ],
        n,
        Validity::NonNullable,
    )?
    .into_array();
    let keys = ["a", "b"].map(|name| get_item(name, root()).bind(batch.dtype()).unwrap());
    let sum = AggRequest::expr(
        get_item("price", root()).bind(batch.dtype())?,
        SumV2.bind(NumericalAggregateOpts::default()),
    );
    let out = eval_grouped_partials(
        &batch,
        &keys,
        &[sum, AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?;
    assert_eq!(out.len(), 6);
    assert!(out.nbytes() < 1024);
    Ok(())
}

#[test]
fn dense_dictionary_counts_share_views_payload_and_bins() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let urls = ["https://example.org/a", "https://example.org/longer"];
    let values = VarBinViewArray::from_iter_str(urls);
    let codes = PrimitiveArray::from_option_iter([Some(1u16), Some(0), Some(1)]);
    let dict = DictArray::try_new(codes.into_array(), values.clone().into_array())?;
    let batch = StructArray::try_new(
        FieldNames::from(["url"]),
        vec![dict.into_array()],
        3,
        Validity::NonNullable,
    )?
    .into_array();
    let key = get_item("url", root()).bind(batch.dtype())?;
    let bins = ctx.allocator().copy_from([1u64, 2, 0]).freeze();
    let partial = count_partial(
        &batch,
        &key,
        &[AggRequest::row_count()],
        &bins,
        None,
        &mut ctx,
    )?
    .ok_or_else(|| vortex_err!("expected dictionary partial"))?
    .execute::<StructArray>(&mut ctx)?;
    let keys = partial
        .unmasked_field(0)
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)?;
    assert_eq!(keys.dtype(), key.dtype());
    assert_eq!(keys.views().as_ptr(), values.views().as_ptr());
    assert_eq!(keys.buffer(0).as_ptr(), values.buffer(0).as_ptr());
    for (i, url) in urls.iter().enumerate() {
        assert_eq!(keys.bytes_at(i).as_slice(), url.as_bytes());
    }
    let counts = partial
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(counts.as_slice::<u64>(), &[1, 2]);
    assert_eq!(counts.as_slice::<u64>().as_ptr(), bins.as_ptr());
    Ok(())
}

#[test]
fn filtered_dictionary_counts_share_payload_across_an_empty_key() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let urls = ["https://example.org/a", "", "https://example.org/longer"];
    let values = VarBinViewArray::from_iter_str(urls);
    let codes = [1u32, 2, 0, 2, 1, 1];
    let dict = DictArray::try_new(
        PrimitiveArray::from_iter(codes).into_array(),
        values.clone().into_array(),
    )?;
    let batch = StructArray::try_new(
        FieldNames::from(["url"]),
        vec![dict.into_array()],
        codes.len(),
        Validity::NonNullable,
    )?
    .into_array();
    let key = get_item("url", root()).bind(batch.dtype())?;
    let bins = ctx.allocator().copy_from([1u64, 3, 2, 0]).freeze();
    let filter = crate::kernel::histogram::BinFilter {
        entries: vortex_mask::Mask::from_iter([true, false, true]).into(),
        null: false,
        rows: 3,
    };
    let partial = count_partial(
        &batch,
        &key,
        &[AggRequest::row_count()],
        &bins,
        Some(&filter),
        &mut ctx,
    )?
    .ok_or_else(|| vortex_err!("expected dictionary partial"))?
    .execute::<StructArray>(&mut ctx)?;
    let keys = partial
        .unmasked_field(0)
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)?;
    let counts = partial
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(keys.buffer(0).as_ptr(), values.buffer(0).as_ptr());
    let mut expected = std::collections::BTreeMap::new();
    for code in codes {
        let url = urls[code as usize];
        if !url.is_empty() {
            *expected.entry(url.as_bytes()).or_insert(0u64) += 1;
        }
    }
    assert_eq!(keys.len(), expected.len());
    for (i, &count) in counts.as_slice::<u64>().iter().enumerate() {
        assert_eq!(expected.remove(keys.bytes_at(i).as_slice()), Some(count));
    }
    assert!(expected.is_empty());
    Ok(())
}
