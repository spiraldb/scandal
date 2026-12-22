// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use vortex_array::aggregate_fn::combined::PairOptions;
use vortex_array::aggregate_fn::fns::all_null::AllNull;
use vortex_array::aggregate_fn::fns::first::First;
use vortex_array::aggregate_fn::fns::mean::Mean;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts};
use vortex_array::arrays::{BoolArray, DictArray, VarBinViewArray};
use vortex_array::dtype::Nullability;
use vortex_array::stats::{Precision, Stat};
use vortex_expr::{get_item, root};
use vortex_session::VortexSession;
use vortex_temporal::datetime::{Date, TimeUnit};

use super::*;
use crate::plan::{IntegerSum, SumWidth, TotalOrderFloatOpts};

/// Compare the typed partial itself with an independent accumulator over the
/// original rows, so loss of state during premature finalization is visible.
fn check_groups(key: ArrayRef, values: ArrayRef, rows: &[&[u32]]) -> VortexResult<()> {
    check_keys(&[key], values, rows)
}

fn check_keys(keys: &[ArrayRef], values: ArrayRef, rows: &[&[u32]]) -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let len = values.len();
    let batch = StructArray::try_new(
        group_by_field_names(keys.len(), 1),
        keys.iter().cloned().chain([values.clone()]),
        len,
        Validity::NonNullable,
    )?
    .into_array();
    let bound = (0..keys.len())
        .map(|i| get_item(format!("k{i}"), root()).bind(batch.dtype()))
        .collect::<VortexResult<Vec<_>>>()?;
    let v = get_item("a0", root()).bind(batch.dtype())?;
    let skip = NumericalAggregateOpts { skip_nans: true };
    let mut aggs = vec![
        AggRequest::expr(v.clone(), NullCount.bind(EmptyOptions)),
        AggRequest::expr(v.clone(), Count.bind(skip)),
        AggRequest::expr(v.clone(), AllNull.bind(EmptyOptions)),
        AggRequest::expr(v.clone(), First.bind(EmptyOptions)),
        AggRequest::expr(v.clone(), SumV2.bind(skip)),
        AggRequest::expr(v.clone(), Mean::combined().bind(PairOptions(skip, skip))),
        AggRequest::expr(
            v.clone(),
            Mean::combined().bind(PairOptions(skip, NumericalAggregateOpts::include_nans())),
        ),
    ];
    if values.dtype().is_signed_int() {
        aggs.push(AggRequest::expr(v.clone(), IntegerSum.bind(SumWidth::Wide)));
    }
    if values.dtype().is_int() {
        aggs.push(AggRequest::expr(v, IntegerSum.bind(SumWidth::Wrapping)));
    }
    let groups =
        eval_group_by_chunk(&batch, &bound, &aggs, &mut ctx)?.execute::<StructArray>(&mut ctx)?;
    assert_eq!(groups.len(), rows.len());
    for (i, key) in keys.iter().enumerate() {
        for (group, indices) in rows.iter().enumerate() {
            assert_eq!(
                groups.unmasked_field(i).execute_scalar(group, &mut ctx)?,
                key.execute_scalar(indices[0] as usize, &mut ctx)?
            );
        }
    }
    for (slot, req) in aggs.iter().enumerate() {
        let column = groups.unmasked_field(slot + keys.len());
        assert_eq!(Some(column.dtype()), req.partial_dtype().as_ref());
        for (group, &indices) in rows.iter().enumerate() {
            let mut acc = req.func().accumulator(values.dtype())?;
            for &i in indices {
                let row = i as usize;
                acc.accumulate(&values.slice(row..row + 1)?, &mut ctx)?;
            }
            assert_eq!(
                column.execute_scalar(group, &mut ctx)?,
                acc.flush()?,
                "group {group}, {req:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn typed_partials_across_key_encodings() -> VortexResult<()> {
    let values =
        PrimitiveArray::from_option_iter([Some(7u64), None, Some(11), None, Some(5)]).into_array();
    let codes = PrimitiveArray::from_option_iter([Some(2u16), Some(0), Some(2), None, Some(0)])
        .into_array();
    let dictionary = VarBinViewArray::from_iter_str(["a", "unused", "b"]).into_array();
    let dict = DictArray::try_new(codes.clone(), dictionary)?.into_array();
    check_groups(dict, values.clone(), &[&[1, 4], &[0, 2], &[3]])?;
    check_groups(codes, values.clone(), &[&[0, 2], &[1, 4], &[3]])?;
    check_groups(
        ConstantArray::new(Scalar::from(1u32), 5).into_array(),
        values,
        &[&[0, 1, 2, 3, 4]],
    )?;
    // Returning the input itself for a singleton NullCount would return seven.
    check_groups(
        VarBinViewArray::from_iter_str(["x"]).into_array(),
        PrimitiveArray::from_iter([7u64]).into_array(),
        &[&[0]],
    )
}

#[test]
fn skipped_nan_is_a_valid_input_but_not_a_counted_value() -> VortexResult<()> {
    let values =
        PrimitiveArray::from_option_iter([Some(f64::NAN), None, Some(3.0), Some(f64::NAN)])
            .into_array();
    check_groups(
        PrimitiveArray::from_iter([0u32, 1, 2, 2]).into_array(),
        values.clone(),
        &[&[0], &[1], &[2, 3]],
    )?;
    check_groups(
        VarBinViewArray::from_iter_str(["a", "b", "c", "c"]).into_array(),
        values,
        &[&[0], &[1], &[2, 3]],
    )
}

#[test]
fn first_preserves_order_when_dictionary_codes_alias() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for (codes, values) in [
        (
            PrimitiveArray::from_option_iter([None, Some(0u8)]).into_array(),
            VarBinViewArray::from_iter_nullable_str([None::<&str>]).into_array(),
        ),
        (
            PrimitiveArray::from_iter([1u8, 0]).into_array(),
            VarBinViewArray::from_iter_str(["same", "same"]).into_array(),
        ),
    ] {
        let key = DictArray::try_new(codes, values)?.into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["k", "v"]),
            vec![key, PrimitiveArray::from_iter([11u64, 22]).into_array()],
            2,
            Validity::NonNullable,
        )?
        .into_array();
        let k = get_item("k", root()).bind(batch.dtype())?;
        let v = get_item("v", root()).bind(batch.dtype())?;
        let req = AggRequest::expr(v, First.bind(EmptyOptions));
        let groups = eval_group_by_chunk(&batch, &[k], std::slice::from_ref(&req), &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        let mut acc = req.func().accumulator(&req.input_dtype())?;
        for row in 0..groups.len() {
            acc.combine_partials(&groups.unmasked_field(1).execute_scalar(row, &mut ctx)?)?;
        }
        assert_eq!(acc.finish()?, Scalar::from(11u64));
    }
    Ok(())
}

#[test]
fn distinct_reuses_proven_dictionary_values() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let codes = PrimitiveArray::from_iter([1u8, 0, 1]).into_array();
    codes.statistics().set(Stat::Max, Precision::exact(1u8));
    let values = VarBinViewArray::from_iter_str(["a", "b"]).into_array();
    let dict = DictArray::try_new(codes, values.clone())?;
    // SAFETY: both values are referenced.
    let dict = unsafe { dict.set_all_values_referenced(true) }.into_array();
    let k = root().bind(dict.dtype())?;
    let groups =
        eval_group_by_chunk(&dict, &[k], &[], &mut ctx)?.execute::<StructArray>(&mut ctx)?;
    assert!(ArrayRef::ptr_eq(groups.unmasked_field(0), &values));
    Ok(())
}

#[test]
fn referenced_values_do_not_prove_code_bounds() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let codes = PrimitiveArray::from_iter([0u8, 1]).into_array();
    let values = VarBinViewArray::from_iter_str(["only"]).into_array();
    let dict = DictArray::try_new(codes, values)?;
    // SAFETY: the only value is referenced by row zero.
    let dict = unsafe { dict.set_all_values_referenced(true) }.into_array();
    let k = root().bind(dict.dtype())?;
    assert!(eval_group_by_chunk(&dict, &[k], &[], &mut ctx).is_err());
    Ok(())
}

#[test]
fn invalid_dictionary_codes_fail_distinct_and_aggregation() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for codes in [
        PrimitiveArray::from_iter([-1i32]).into_array(),
        PrimitiveArray::from_option_iter([Some(1u64), None]).into_array(),
    ] {
        let dict =
            DictArray::try_new(codes, VarBinViewArray::from_iter_str(["only"]).into_array())?
                .into_array();
        let k = root().bind(dict.dtype())?;
        for aggs in [vec![], vec![AggRequest::row_count()]] {
            let err =
                eval_group_by_chunk(&dict, std::slice::from_ref(&k), &aggs, &mut ctx).unwrap_err();
            assert!(err.to_string().contains("dictionary code"), "{err}");
        }
    }
    Ok(())
}

#[test]
fn total_order_keeps_signaling_nan_payloads() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let signaling = f32::from_bits(0x7f80_0002);
    let quiet = f32::from_bits(0x7fc0_0001);
    let batch = StructArray::try_new(
        FieldNames::from(["k", "v"]),
        vec![
            PrimitiveArray::from_iter([1u32, 1]).into_array(),
            PrimitiveArray::from_iter([quiet, signaling]).into_array(),
        ],
        2,
        Validity::NonNullable,
    )?
    .into_array();
    let k = get_item("k", root()).bind(batch.dtype())?;
    let v = get_item("v", root()).bind(batch.dtype())?;
    let aggs = [false, true].map(|is_max| {
        AggRequest::expr(
            v.clone(),
            TotalOrderFloatExtremum.bind(TotalOrderFloatOpts {
                is_f32: true,
                is_max,
            }),
        )
    });
    let groups =
        eval_group_by_chunk(&batch, &[k], &aggs, &mut ctx)?.execute::<StructArray>(&mut ctx)?;
    assert_eq!(groups.len(), 1);
    for (slot, expected) in [signaling, quiet].into_iter().enumerate() {
        let value = groups
            .unmasked_field(slot + 1)
            .execute_scalar(0, &mut ctx)?;
        assert_eq!(
            value.as_primitive().typed_value::<f32>().unwrap().to_bits(),
            expected.to_bits()
        );
    }
    Ok(())
}

#[test]
fn temporal_groups_preserve_checked_and_wide_partials() -> VortexResult<()> {
    let values =
        PrimitiveArray::from_option_iter([Some(i64::MAX), None, Some(1), Some(-1)]).into_array();
    let date = Date::new(TimeUnit::Days, Nullability::NonNullable).erased();
    let days = PrimitiveArray::from_iter([7i32, -1, 7, 7]).into_array();
    let codes = PrimitiveArray::from_iter([0u8, 1, 0, 0]).into_array();
    let dictionary = PrimitiveArray::from_iter([7i32, -1]).into_array();
    for key in [
        ExtensionArray::try_new(date.clone(), days)?.into_array(),
        ExtensionArray::try_new(
            date.clone(),
            DictArray::try_new(codes.clone(), dictionary.clone())?.into_array(),
        )?
        .into_array(),
        DictArray::try_new(
            codes,
            ExtensionArray::try_new(date, dictionary)?.into_array(),
        )?
        .into_array(),
    ] {
        check_groups(key, values.clone(), &[&[0, 2, 3], &[1]])?;
    }
    Ok(())
}

#[test]
fn packed_keys_group_logical_dictionary_values_and_nulls() -> VortexResult<()> {
    let codes =
        PrimitiveArray::from_option_iter([Some(1u8), None, Some(0), Some(2), Some(1), Some(2)])
            .into_array();
    let dictionary =
        PrimitiveArray::from_option_iter([Some(u64::MAX), Some(u64::MAX), None]).into_array();
    let key = DictArray::try_new(codes, dictionary)?.into_array();
    let other =
        PrimitiveArray::from_option_iter([Some(-1i16), None, Some(-1), None, Some(0), Some(-1)])
            .into_array();
    let values = PrimitiveArray::from_iter([9i32, 3, 4, 8, 1, 5]).into_array();
    check_keys(&[key, other], values, &[&[0, 2], &[1, 3], &[4], &[5]])
}

#[test]
fn integer_grouping_handles_wide_ranges_and_declines_float_packing() -> VortexResult<()> {
    let values = PrimitiveArray::from_iter([1i32, 2, 3, 4]).into_array();
    let wide = PrimitiveArray::from_iter([i64::MIN, i64::MAX, i64::MIN, i64::MAX]).into_array();
    check_groups(wide, values.clone(), &[&[0, 2], &[1, 3]])?;
    let narrow = PrimitiveArray::from_iter([1u8; 4]).into_array();
    let floats = PrimitiveArray::from_iter([0.0f64; 4]).into_array();
    check_keys(&[narrow, floats], values, &[&[0], &[1], &[2], &[3]])
}

#[test]
fn packed_string_and_wide_dictionary_keys_preserve_typed_partials() -> VortexResult<()> {
    let labels = DictArray::try_new(
        PrimitiveArray::from_option_iter([Some(1u8), None, Some(0), Some(1), None, Some(1)])
            .into_array(),
        VarBinViewArray::from_iter_str(["alpha", "beta"]).into_array(),
    )?
    .into_array();
    let numbers = DictArray::try_new(
        PrimitiveArray::from_iter([0u8, 1, 0, 1, 1, 0]).into_array(),
        PrimitiveArray::from_iter([i64::MIN, i64::MAX]).into_array(),
    )?
    .into_array();
    let values = PrimitiveArray::from_iter([7i32, 9, 1, 5, 4, 6]).into_array();
    check_keys(&[labels, numbers], values, &[&[0, 5], &[1, 4], &[2], &[3]])
}

#[test]
fn boolean_keys_preserve_typed_partials() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut check = |key: ArrayRef, rows: &[&[u32]]| -> VortexResult<()> {
        let values = PrimitiveArray::from_option_iter(
            (0..key.len()).map(|i| (i != 1).then_some(i as u64 + 1)),
        );
        check_groups(key.clone(), values.into_array(), rows)?;
        let keys = [root().bind(key.dtype())?];
        let count = AggRequest::row_count();
        for aggs in [&[][..], std::slice::from_ref(&count)] {
            let result = eval_group_by_chunk(&key, &keys, aggs, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            assert_eq!(result.len(), rows.len());
            assert_eq!(result.unmasked_field(0).dtype(), key.dtype());
            for (group, indices) in rows.iter().enumerate() {
                assert_eq!(
                    result.unmasked_field(0).execute_scalar(group, &mut ctx)?,
                    key.execute_scalar(indices[0] as usize, &mut ctx)?
                );
                if !aggs.is_empty() {
                    let partial = result.unmasked_field(1);
                    assert_eq!(Some(partial.dtype()), count.partial_dtype().as_ref());
                    assert_eq!(
                        partial.execute_scalar(group, &mut ctx)?,
                        Scalar::from(indices.len() as u64)
                    );
                }
            }
        }
        Ok(())
    };
    // The stored bit under a null may be set. It must not increase the true count.
    let masked = BoolArray::new(
        [true, true, false, true].into_iter().collect(),
        Validity::Array(BoolArray::from_iter([false, true, true, false]).into_array()),
    );
    check(masked.into_array(), &[&[2], &[1], &[0, 3]])?;
    // Both the value and validity bitmaps start partway through a byte.
    let mixed = BoolArray::from_iter([
        None,
        Some(false),
        Some(true),
        None,
        Some(true),
        None,
        Some(false),
        Some(true),
        None,
    ])
    .into_array();
    check(mixed.slice(1..8)?, &[&[0, 5], &[1, 3, 6], &[2, 4]])?;
    check(
        BoolArray::from_iter([None::<bool>; 3]).into_array(),
        &[&[0, 1, 2]],
    )?;
    check(
        BoolArray::from_iter([false, true, false]).into_array(),
        &[&[0, 2], &[1]],
    )?;
    let valid = BoolArray::from_iter([Some(false), Some(true), Some(true)]).into_array();
    assert!(valid.dtype().is_nullable());
    check(valid.clone(), &[&[0], &[1, 2]])?;
    check(valid.slice(0..0)?, &[])
}

#[test]
fn non_dict_string_binary_and_multikey_hash_grouping_reduce_and_match_oracle() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    // 1. Non-dictionary Utf8 with ClickBench-style skew (empty string, short inline, long >12B, nulls).
    let strings = VarBinViewArray::from_iter_nullable_str([
        Some(""),
        Some("https://example.com/very/long/search/url?q=1"),
        Some(""),
        None,
        Some("short"),
        Some(""),
        Some("https://example.com/very/long/search/url?q=1"),
        None,
        Some(""),
    ])
    .into_array();
    let values = PrimitiveArray::from_option_iter([
        Some(10_i64),
        Some(20),
        Some(30),
        Some(40),
        None,
        Some(50),
        Some(60),
        Some(70),
        Some(80),
    ])
    .into_array();
    check_groups(
        strings.clone(),
        values.clone(),
        &[&[0, 2, 5, 8], &[1, 6], &[3, 7], &[4]],
    )?;

    // DISTINCT (`aggs = []`) on non-dict Utf8 must reduce 9 rows down to 4 unique groups.
    let key_expr = root().bind(strings.dtype())?;
    let distinct = eval_group_by_chunk(&strings, &[key_expr], &[], &mut ctx)?
        .execute::<StructArray>(&mut ctx)?;
    assert_eq!(distinct.len(), 4);

    // 2. Non-dictionary Binary key.
    let bins = VarBinViewArray::from_iter_bin([
        b"".as_slice(),
        b"0123456789abcdef_long",
        b"",
        b"0123456789abcdef_long",
    ])
    .into_array();
    check_groups(
        bins,
        PrimitiveArray::from_iter([1_i32, 2, 3, 4]).into_array(),
        &[&[0, 2], &[1, 3]],
    )?;

    // 3. Multi-key: wide i64 UserID + non-dict Utf8 SearchPhrase + aliased Dict Utf8 with null code.
    let user_ids =
        PrimitiveArray::from_iter([i64::MIN, i64::MAX, i64::MIN, i64::MAX, i64::MIN, i64::MIN])
            .into_array();
    let phrases = VarBinViewArray::from_iter_nullable_str([
        Some(""),
        Some("very_long_search_phrase_value"),
        Some(""),
        Some("very_long_search_phrase_value"),
        None,
        None,
    ])
    .into_array();
    let dict_codes =
        PrimitiveArray::from_option_iter([Some(0u8), Some(2), Some(1), None, None, Some(2)])
            .into_array();
    let dict_vals =
        VarBinViewArray::from_iter_nullable_str([Some("ref"), Some("ref"), None]).into_array();
    let referers = DictArray::try_new(dict_codes, dict_vals)?.into_array();
    check_keys(
        &[user_ids, phrases, referers],
        PrimitiveArray::from_iter([1_i32, 2, 3, 4, 5, 6]).into_array(),
        &[&[0, 2], &[1, 3], &[4, 5]],
    )
}

#[test]
fn hashed_group_by_bails_out_above_75_pct_distinct_and_reduces_at_or_below() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let n = 2048usize;

    // 769 distinct keys in the first 1024 rows (>75%) -> must bail out to 2048-row passthrough
    // on both single-key Utf8 and wide multi-key (both DISTINCT and GROUP BY COUNT).
    let hi_strs: Vec<String> = (0..n).map(|i| format!("k{:05}", i % 769)).collect();
    let hi_str_arr =
        VarBinViewArray::from_iter_str(hi_strs.iter().map(String::as_str)).into_array();
    let hi_str_key = root().bind(hi_str_arr.dtype())?;
    for aggs in [vec![], vec![AggRequest::row_count()]] {
        assert!(
            hashed::try_hash_groups(
                &hi_str_arr,
                std::slice::from_ref(&hi_str_arr),
                &aggs,
                &mut ctx
            )?
            .is_none()
        );
        let out = eval_group_by_chunk(
            &hi_str_arr,
            std::slice::from_ref(&hi_str_key),
            &aggs,
            &mut ctx,
        )?
        .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), n);
    }

    let hi_k0 =
        PrimitiveArray::from_iter((0..n).map(|i| (i % 769) as i64 * 1_000_000_000)).into_array();
    let hi_k1 = PrimitiveArray::from_iter((0..n).map(|i| ((i % 769) as i64) ^ 0x55AA_55AA_i64))
        .into_array();
    let hi_batch = StructArray::try_new(
        FieldNames::from(["k0", "k1"]),
        vec![hi_k0.clone(), hi_k1.clone()],
        n,
        Validity::NonNullable,
    )?
    .into_array();
    let hi_exprs = [
        get_item("k0", root()).bind(hi_batch.dtype())?,
        get_item("k1", root()).bind(hi_batch.dtype())?,
    ];
    for aggs in [vec![], vec![AggRequest::row_count()]] {
        assert!(
            hashed::try_hash_groups(&hi_batch, &[hi_k0.clone(), hi_k1.clone()], &aggs, &mut ctx)?
                .is_none()
        );
        let out = eval_group_by_chunk(&hi_batch, &hi_exprs, &aggs, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), n);
    }

    // Exactly 768 distinct keys in the first 1024 rows (<=75%) -> must reduce 2048 -> 768!
    let lo_strs: Vec<String> = (0..n).map(|i| format!("k{:05}", i % 768)).collect();
    let lo_str_arr =
        VarBinViewArray::from_iter_str(lo_strs.iter().map(String::as_str)).into_array();
    let lo_str_key = root().bind(lo_str_arr.dtype())?;
    for aggs in [vec![], vec![AggRequest::row_count()]] {
        let out = eval_group_by_chunk(
            &lo_str_arr,
            std::slice::from_ref(&lo_str_key),
            &aggs,
            &mut ctx,
        )?
        .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), 768);
    }

    let lo_k0 =
        PrimitiveArray::from_iter((0..n).map(|i| (i % 768) as i64 * 1_000_000_000)).into_array();
    let lo_k1 = PrimitiveArray::from_iter((0..n).map(|i| ((i % 768) as i64) ^ 0x55AA_55AA_i64))
        .into_array();
    let lo_batch = StructArray::try_new(
        FieldNames::from(["k0", "k1"]),
        vec![lo_k0, lo_k1],
        n,
        Validity::NonNullable,
    )?
    .into_array();
    let lo_exprs = [
        get_item("k0", root()).bind(lo_batch.dtype())?,
        get_item("k1", root()).bind(lo_batch.dtype())?,
    ];
    for aggs in [vec![], vec![AggRequest::row_count()]] {
        let out = eval_group_by_chunk(&lo_batch, &lo_exprs, &aggs, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), 768);
    }
    Ok(())
}
