use super::super::stream::{SAMPLE, Shape, shape};
use super::*;
use crate::plan::{IntegerSum, NullableSum, SumWidth};
use vortex_array::arrays::{DecimalArray, VarBinArray};
use vortex_array::dtype::DecimalDType;
use vortex_array::stats::{Precision, Stat};
use vortex_buffer::Buffer;
use vortex_expr::{cast, col, gt, lit};

fn reduce(keys: ArrayRef, scratch: &mut GroupScratch) -> VortexResult<StructArray> {
    let n = keys.len();
    let values = DecimalArray::from_iter((0..n).map(|i| i as i64 - 10), DecimalDType::new(15, 2));
    let batch = StructArray::from_fields(&[("k", keys), ("v", values.into_array())])?.into_array();
    let key = get_item("k", root()).bind(batch.dtype())?;
    let value = get_item("v", root()).bind(batch.dtype())?;
    let sum = AggRequest::expr(value, SumV2.bind(Default::default()));
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    eval_grouped_partials(&batch, &[key], &[sum], scratch, &mut ctx)?
        .execute::<StructArray>(&mut ctx)
}

#[test]
fn sparse_integer_keys_skip_slots_even_with_scattered_repeats() -> VortexResult<()> {
    for stride in [1i64, 100003] {
        let keys = PrimitiveArray::from_iter((0..4096i64).map(|i| (i * 1789 % 3691) * stride))
            .into_array();
        let mut scratch = GroupScratch::default();
        let out = reduce(keys, &mut scratch)?;
        assert_eq!(out.len(), 4096);
        assert!(scratch.table.is_empty() && scratch.groups.ids.is_empty());
        assert!(scratch.groups.rows.is_empty() && scratch.groups.sums.is_empty());
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let sums = out
            .unmasked_field(1)
            .clone()
            .execute::<StructArray>(&mut ctx)?;
        for row in [0, 3691, 4095] {
            let sum = sums.unmasked_field(0).execute_scalar(row, &mut ctx)?;
            assert_eq!(
                sum.as_decimal().decimal_value().unwrap().cast::<i64>(),
                Some(row as i64 - 10)
            );
        }
    }
    Ok(())
}

#[test]
fn checked_sum_uses_the_scan_bound_even_on_one_short_run() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let policy = AtomicGroupByCardinalityPolicy::new();
    let batch = StructArray::from_fields(&[
        ("k", ConstantArray::new(7i32, 4).into_array()),
        (
            "x",
            PrimitiveArray::from_iter([1i32, -1, 1, -1]).into_array(),
        ),
    ])?
    .into_array();
    let keys = [col("k").bind(batch.dtype())?];
    let sum = [AggRequest::expr(
        col("x").bind(batch.dtype())?,
        SumV2.bind(Default::default()),
    )];
    // Exactly 2^32 copies of i32::MIN fit in i64.
    for (bound, groups) in [(1u64 << 32, 1), ((1u64 << 32) + 1, 4)] {
        let out = policy.partials_with(
            &batch,
            &keys,
            (&sum, bound),
            &mut GroupScratch::default(),
            &mut ctx,
            &mut Evaluated::new,
        )?;
        assert_eq!(out.len(), groups);
    }
    assert_eq!(policy.group(&batch, &keys, &sum, &mut ctx)?.len(), 4);
    Ok(())
}

#[test]
fn bounded_ordered_keys_need_only_run_boundaries() -> VortexResult<()> {
    let keys = PrimitiveArray::from_iter((0..8192i64).map(|i| i / 4)).into_array();
    keys.statistics()
        .set(Stat::Min, Precision::Inexact(0i64.into()));
    keys.statistics()
        .set(Stat::Max, Precision::Inexact(8191i64.into()));
    let mut scratch = GroupScratch::default();
    let out = reduce(keys, &mut scratch)?;
    assert_eq!(out.len(), 2048);
    assert!(scratch.table.is_empty() && scratch.groups.ids.is_empty());
    assert!(scratch.groups.rows.is_empty() && scratch.groups.active.is_empty());
    assert_eq!(scratch.starts.capacity(), 0);
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let sums = out
        .unmasked_field(1)
        .clone()
        .execute::<StructArray>(&mut ctx)?;
    for row in [0, 127, 2047] {
        let sum = sums.unmasked_field(0).execute_scalar(row, &mut ctx)?;
        assert_eq!(
            sum.as_decimal().decimal_value().unwrap().cast::<i64>(),
            Some(16 * row as i64 - 34)
        );
    }
    Ok(())
}

#[test]
fn tuple_runs_keep_small_string_dictionaries_and_skip_scattered_work() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for width in [1, 8] {
        let keys = PrimitiveArray::from_iter((0..8192).map(|i| i / width));
        let codes = PrimitiveArray::from_iter((0..8192).map(|i| (i / width % 2) as u16));
        let values =
            VarBinViewArray::from_iter_str(["long repeated phrase", "another long phrase"]);
        let labels = DictArray::try_new(codes.into_array(), values.into_array())?;
        let batch =
            StructArray::from_fields(&[("k", keys.into_array()), ("s", labels.into_array())])?
                .into_array();
        let keys = ["k", "s"].map(|name| get_item(name, root()).bind(batch.dtype()).unwrap());
        let mut scratch = GroupScratch::default();
        let out = eval_grouped_partials(
            &batch,
            &keys,
            &[AggRequest::row_count()],
            &mut scratch,
            &mut ctx,
        )?
        .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), 8192 / width as usize);
        assert!(out.unmasked_field(1).is::<Dict>());
        assert_eq!(
            out.unmasked_field(1).execute_scalar(1, &mut ctx)?,
            Scalar::from("another long phrase")
        );
        assert_eq!(
            out.unmasked_field(2).execute_scalar(1, &mut ctx)?,
            Scalar::from(width as u64)
        );
        if width == 1 {
            assert_eq!(scratch.starts.capacity(), 0);
        }
    }
    Ok(())
}

#[test]
fn separated_tuple_runs_require_permission_for_float_subtotals() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let keys = PrimitiveArray::from_iter([0, 0, 0, 1, 1, 1, 0, 0, 0]);
    let ids = PrimitiveArray::from_iter([7i64; 9]);
    let values = PrimitiveArray::from_iter([i32::MIN, -1, 0, 1, 2, 3, i32::MAX, 1, 0]);
    let batch = StructArray::from_fields(&[
        ("k", keys.into_array()),
        ("id", ids.into_array()),
        ("v", values.into_array()),
    ])?
    .into_array();
    let keys = [
        col("k").bind(batch.dtype())?,
        col("id").bind(batch.dtype())?,
    ];
    let double = DType::Primitive(PType::F64, Nullability::NonNullable);
    let sum = AggRequest::expr(
        col("v").bind(batch.dtype())?,
        NullableSum.bind(Default::default()),
    );
    let widened = |name| {
        AggRequest::expr(
            cast(col(name), double.clone()).bind(batch.dtype()).unwrap(),
            SumV2.bind(Default::default()),
        )
    };
    let mut scratch = GroupScratch::default();
    let out = eval_grouped_partials(
        &batch,
        &keys,
        &[sum, widened("v").with_float_reassociation()],
        &mut scratch,
        &mut ctx,
    )?
    .execute::<StructArray>(&mut ctx)?;
    assert!(scratch.table.is_empty());
    assert_eq!(out.len(), 3);
    for (row, expected) in [i64::from(i32::MIN) - 1, 6, i64::from(i32::MAX) + 1]
        .into_iter()
        .enumerate()
    {
        let integer = out.unmasked_field(2).execute_scalar(row, &mut ctx)?;
        let float = finish_sum(
            double.clone(),
            out.unmasked_field(3).execute_scalar(row, &mut ctx)?,
        )?;
        assert_eq!(integer.as_primitive().as_::<i64>(), Some(expected));
        assert_eq!(float.as_primitive().as_::<f64>(), Some(expected as f64));
    }
    // Even exact subtotals can round differently when added to a prefix.
    for field in ["v", "id"] {
        let out = eval_grouped_partials(&batch, &keys, &[widened(field)], &mut scratch, &mut ctx)?;
        assert_eq!(out.len(), batch.len());
    }
    Ok(())
}

#[test]
fn ordered_mixture_of_one_and_two_row_runs_skips_the_table() -> VortexResult<()> {
    let keys = PrimitiveArray::from_iter((0..240i64).map(|i| (i * 2 / 3) * 100003));
    let mut scratch = GroupScratch::default();
    let out = reduce(keys.into_array(), &mut scratch)?;
    assert_eq!(out.len(), 160);
    assert!(scratch.table.is_empty() && scratch.groups.rows.is_empty());
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let sums = out
        .unmasked_field(1)
        .clone()
        .execute::<StructArray>(&mut ctx)?;
    for (row, expected) in [(0, -19), (1, -8), (158, 455), (159, 229)] {
        let sum = sums.unmasked_field(0).execute_scalar(row, &mut ctx)?;
        assert_eq!(
            sum.as_decimal().decimal_value().unwrap().cast::<i64>(),
            Some(expected)
        );
    }
    Ok(())
}

#[test]
fn sparse_dictionary_keeps_input_codes_for_singleton_states() -> VortexResult<()> {
    let codes = PrimitiveArray::from_iter((0..4096u32).map(|i| i * 819 % 4096));
    let values = VarBinViewArray::from_iter_str((0..4096).map(|i| format!("label {i}")));
    let keys = DictArray::try_new(codes.into_array(), values.into_array())?;
    let mut scratch = GroupScratch::default();
    let out = reduce(keys.into_array(), &mut scratch)?;
    assert_eq!(out.len(), 4096);
    assert!(scratch.groups.counts.is_empty());
    assert!(out.unmasked_field(0).is::<Dict>());
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    assert_eq!(
        out.unmasked_field(0).execute_scalar(1, &mut ctx)?,
        Scalar::from("label 819")
    );
    Ok(())
}

#[test]
fn run_sums_replay_wide_prefixes_and_preserve_empty_groups() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut scratch = GroupScratch::default();
    let n = 32768;
    for masked in [false, true] {
        // The first run exceeds i64 before cancellation. The second
        // either exceeds i64 at export or contains only nulls.
        let keys = PrimitiveArray::from_iter((0..n).map(|i| (i / (n / 2)) as i32));
        let values = DecimalArray::from_option_iter(
            (0..n).map(|i| {
                let large = 999_999_999_999_999i64;
                match i {
                    12000..16384 => Some(-large),
                    16384.. if masked => None,
                    _ => Some(large),
                }
            }),
            DecimalDType::new(15, 2),
        );
        let batch = StructArray::from_fields(&[
            ("k", keys.into_array()),
            ("v", values.clone().into_array()),
        ])?
        .into_array();
        let key = get_item("k", root()).bind(batch.dtype())?;
        let value = get_item("v", root()).bind(batch.dtype())?;
        let sum = AggRequest::expr(value, SumV2.bind(Default::default()));
        let out = eval_grouped_partials(
            &batch,
            &[key],
            std::slice::from_ref(&sum),
            &mut scratch,
            &mut ctx,
        )?
        .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), 2);
        for row in 0..2 {
            let mut oracle = sum.func().accumulator(&sum.input_dtype())?;
            let input = values
                .clone()
                .into_array()
                .slice(row * (n / 2)..(row + 1) * (n / 2))?;
            oracle.accumulate(&input, &mut ctx)?;
            assert_eq!(
                out.unmasked_field(1).execute_scalar(row, &mut ctx)?,
                oracle.flush()?
            );
        }
    }
    Ok(())
}

#[test]
fn repeated_integer_runs_share_one_slot_per_key() -> VortexResult<()> {
    let values = (0..8192i64).map(|i| (i / 5 % 31) * 100003 - 17);
    let keys = PrimitiveArray::from_iter(values.clone()).into_array();
    let mut scratch = GroupScratch::default();
    let out = reduce(keys, &mut scratch)?;
    assert_eq!(out.len(), 31);
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let sums = out
        .unmasked_field(1)
        .clone()
        .execute::<StructArray>(&mut ctx)?;
    for row in 0..31 {
        let key = row as i64 * 100003 - 17;
        assert_eq!(
            out.unmasked_field(0).execute_scalar(row, &mut ctx)?,
            key.into()
        );
        let expected = values
            .clone()
            .enumerate()
            .filter(|(_, k)| *k == key)
            .map(|(i, _)| i as i64 - 10)
            .sum::<i64>();
        let sum = sums.unmasked_field(0).execute_scalar(row, &mut ctx)?;
        assert_eq!(
            sum.as_decimal().decimal_value().unwrap().cast::<i64>(),
            Some(expected)
        );
    }
    Ok(())
}

#[test]
fn scattered_strings_reuse_views_for_indexing() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let values = VarBinViewArray::from_iter_str(["first", "second"]).into_array();
    let labels = VarBinArray::from_iter_nonnull(
        ["first", "second"].into_iter().cycle().take(128),
        DType::Utf8(Nullability::NonNullable),
    )
    .into_array();
    let batch = StructArray::from_fields(&[("s", labels)])?.into_array();
    let key = col("s").bind(batch.dtype())?;
    let out = eval_grouped_partials(
        &batch,
        &[key],
        &[AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?
    .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 2);
    let key = out.unmasked_field(0);
    assert!(key.is_canonical());
    for i in 0..2 {
        assert_eq!(
            out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
            64u64.into()
        );
        assert_eq!(
            key.execute_scalar(i, &mut ctx)?,
            values.execute_scalar(i % 2, &mut ctx)?
        );
    }
    Ok(())
}

#[test]
fn local_slots_keep_equal_codes_from_distinct_domains_apart() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let dtype = DType::Utf8(Nullability::Nullable);
    let mut parts = vec![];
    for labels in [[Some("a"), Some("b"), None], [Some("b"), Some("a"), None]] {
        let values = VarBinViewArray::from_iter(labels, dtype.clone());
        let codes = PrimitiveArray::from_iter([0u32, 1, 2, 1]);
        parts.push(DictArray::try_new(codes.into_array(), values.into_array())?.into_array());
    }
    let key = ChunkedArray::try_new(parts, dtype)?.into_array();
    let batch = StructArray::from_fields(&[("s", key.clone())])?.into_array();
    let mut scratch = GroupScratch::default();
    let out = chunks::indexed(
        &batch,
        std::slice::from_ref(&key),
        &[AggRequest::row_count()],
        &mut scratch,
        &mut ctx,
    )?
    .unwrap()
    .execute::<StructArray>(&mut ctx)?;
    assert!(scratch.table.is_empty());
    assert_eq!(out.len(), 6);
    for (i, row) in [0, 1, 2, 4, 5, 6].into_iter().enumerate() {
        assert_eq!(
            out.unmasked_field(0).execute_scalar(i, &mut ctx)?,
            key.execute_scalar(row, &mut ctx)?
        );
        assert_eq!(
            out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
            Scalar::from(if i % 3 == 1 { 2u64 } else { 1 })
        );
    }
    Ok(())
}

#[test]
fn unreduced_runs_teach_other_workers_to_stream() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let policy = AtomicGroupByCardinalityPolicy::default();
    let batch = |step: i32| {
        let keys = PrimitiveArray::from_iter((0..32768i32).map(|i| i / step));
        StructArray::from_fields(&[("a", keys.into_array())]).map(IntoArray::into_array)
    };
    let first = batch(1)?;
    let keys = [get_item("a", root()).bind(first.dtype())?];
    let counts = [AggRequest::row_count()];
    let mut worker = GroupScratch::default();
    // An unfunded attempt may be retried without teaching the policy.
    policy.partials_with(
        &first,
        &keys,
        (&counts, first.len() as u64),
        &mut worker,
        &mut ctx,
        &mut Evaluated::new,
    )?;
    assert!(policy.should_group());
    let out = policy.partials(&first, &keys, &counts, &mut worker, &mut ctx)?;
    assert_eq!(out.len(), first.len());
    assert!(!policy.should_group());

    let second = batch(32)?;
    let mut other = GroupScratch::default();
    let out = policy.partials(&second, &keys, &counts, &mut other, &mut ctx)?;
    assert_eq!(out.len(), second.len());
    let fresh = AtomicGroupByCardinalityPolicy::default();
    let out = fresh.partials(&second, &keys, &counts, &mut other, &mut ctx)?;
    assert_eq!(out.len(), second.len() / 32);
    Ok(())
}

#[test]
fn parking_on_the_first_dictionary_stops_key_evaluation() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let policy = AtomicGroupByCardinalityPolicy::default();
    let values = PrimitiveArray::from_iter([1i32, 2]).into_array();
    let compare = gt(root(), lit(1i32)).bind(values.dtype())?;
    let dict = DictArray::try_new(
        PrimitiveArray::from_iter([0u32, 1, 1, 0]).into_array(),
        apply_bound_rebound(values, &compare)?,
    )?
    .into_array();
    let batch = StructArray::from_fields(&[("a", dict.clone()), ("b", dict)])?.into_array();
    let keys = ["a", "b"].map(|name| col(name).bind(batch.dtype()).unwrap());
    let mut calls = 0;
    let result = policy.partials_with(
        &batch,
        &keys,
        (&[AggRequest::row_count()], batch.len() as u64),
        &mut GroupScratch::default(),
        &mut ctx,
        &mut |_, _| {
            calls += 1;
            Err(None::<vortex_error::VortexError>)
        },
    );
    assert!(matches!(result, Err(None)));
    assert_eq!(calls, 1);
    Ok(())
}

#[test]
fn key_only_runs_match_sliced_nullable_tuples() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let rows = (0..1030i64)
        .map(|i| (i / 32, ((i / 9) % 3 != 0).then_some((i / 9) as i8)))
        .collect::<Vec<_>>();
    let a = PrimitiveArray::from_iter(rows.iter().map(|r| r.0))
        .into_array()
        .slice(3..1028)?;
    let b = PrimitiveArray::from_option_iter(rows.iter().map(|r| r.1))
        .into_array()
        .slice(3..1028)?;
    let batch = StructArray::from_fields(&[("a", a.clone()), ("b", b.clone())])?.into_array();
    for mut keys in [vec![a.clone()], vec![a, b]] {
        let mut expected = rows[3..1028].to_vec();
        expected.dedup_by_key(|r| (r.0, (keys.len() == 2).then_some(r.1)));
        let out = adaptive::runs(
            &batch,
            &mut keys,
            &[],
            &mut GroupScratch::default(),
            &mut ctx,
        )?
        .unwrap()
        .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), expected.len());
        for (col, key) in keys.iter().enumerate() {
            assert_eq!(out.unmasked_field(col).dtype(), key.dtype());
        }
        for (i, (a, b)) in expected.into_iter().enumerate() {
            assert_eq!(
                out.unmasked_field(0).execute_scalar(i, &mut ctx)?,
                Scalar::from(a)
            );
            if keys.len() == 2 {
                assert_eq!(
                    out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
                    Scalar::from(b)
                );
            }
        }
    }
    Ok(())
}

/// Parquet writes the rest of a column chunk plain once its dictionary is full.
#[test]
fn every_encoding_of_a_key_is_priced_before_hashing() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let n = 200_000u64;
    for (domain, hashes) in [(n, false), (50, true)] {
        let row = |i: u64| (i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 20) % domain;
        let rows = |r: std::ops::Range<u64>| r.map(row);
        let plain = PrimitiveArray::from_iter(rows(0..n)).into_array();
        let nullable = PrimitiveArray::from_option_iter(rows(0..n).map(|v| (v != 7).then_some(v)))
            .into_array();
        let entries = PrimitiveArray::from_iter(0..domain).into_array();
        let codes = PrimitiveArray::from_iter(rows(0..n / 2)).into_array();
        let chunked = ChunkedArray::try_new(
            vec![
                DictArray::try_new(codes, entries)?.into_array(),
                PrimitiveArray::from_iter(rows(n / 2..n)).into_array(),
            ],
            plain.dtype().clone(),
        )?
        .into_array();
        for key in [plain, nullable, chunked] {
            let batch = StructArray::from_fields(&[("k", key)])?.into_array();
            let out = eval_grouped_partials(
                &batch,
                &[col("k").bind(batch.dtype())?],
                &[AggRequest::row_count()],
                &mut GroupScratch::default(),
                &mut ctx,
            )?;
            assert_eq!(out.len() as u64, if hashes { domain } else { n });
        }
    }
    Ok(())
}

#[test]
fn hashing_runs_requires_enough_recurring_keys() -> VortexResult<()> {
    // Each long run occupies one sample stratum.
    let rows = SAMPLE * 64;
    let rare = |i: usize| (i / 64) % (SAMPLE - 1);
    let frequent = shape(rows, 1, 0, true, |i| (i / 64) % 4)?;
    assert!(matches!(shape(rows, 1, 0, true, rare)?, Shape::Runs));
    assert!(matches!(shape(rows, 1, 1, true, rare)?, Shape::Runs));
    assert!(matches!(
        shape(rows, 1, 1, true, |i| (i / 64) % 4)?,
        Shape::Indexed { by_run: true }
    ));
    assert!(matches!(frequent, Shape::Indexed { by_run: true }));

    // The sample sees few repeats, but the batch has 16,384 runs of 500 keys.
    let scattered = shape(65_536, 1, 0, true, |i| (i / 4) % 500)?;
    assert!(matches!(scattered, Shape::Indexed { by_run: true }));
    Ok(())
}

/// A few sampled rows cannot tell a long tail of keys from a small domain.
#[test]
fn a_long_tail_is_sampled_again_before_hashing() -> VortexResult<()> {
    let rows = 100_000;
    let random = |i: usize| (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 20;
    // Eight popular keys share some of the rows. The others never repeat.
    let skewed = |popular: u64| {
        move |i: usize| match random(i) % 64 {
            key if key < popular => key as usize % 8,
            _ => i + 8,
        }
    };
    assert!(matches!(
        shape(rows, 1, 1, true, skewed(16))?,
        Shape::Singles
    ));
    assert!(matches!(
        shape(rows, 1, 1, true, skewed(48))?,
        Shape::Indexed { .. }
    ));
    for domain in [100, 1_000, 10_000] {
        let even = |i: usize| random(i) % domain;
        assert!(
            matches!(shape(rows, 1, 1, true, even)?, Shape::Indexed { .. }),
            "{domain} equally frequent keys"
        );
    }
    Ok(())
}

#[test]
fn distinct_tuple_run_ends_cross_a_bitmap_word() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let rows = (0..70i64)
        .map(|i| (i / 11, (i / 7) as u8))
        .collect::<Vec<_>>();
    let a = PrimitiveArray::from_iter(rows.iter().map(|r| r.0))
        .into_array()
        .slice(3..68)?
        .execute::<PrimitiveArray>(&mut ctx)?
        .into_array();
    let b = PrimitiveArray::from_iter(rows.iter().map(|r| r.1))
        .into_array()
        .slice(3..68)?
        .execute::<PrimitiveArray>(&mut ctx)?
        .into_array();
    let batch = StructArray::from_fields(&[("a", a.clone()), ("b", b.clone())])?.into_array();
    let out = adaptive::bitmap_runs(&batch, &[a, b], &[], &mut ctx)?
        .unwrap()
        .execute::<StructArray>(&mut ctx)?;
    let mut expected = rows[3..68].to_vec();
    expected.dedup();
    assert_eq!(out.len(), expected.len());
    for (i, (a, b)) in expected.into_iter().enumerate() {
        assert_eq!(
            out.unmasked_field(0).execute_scalar(i, &mut ctx)?,
            Scalar::from(a)
        );
        assert_eq!(
            out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
            Scalar::from(b)
        );
    }
    Ok(())
}

#[test]
fn two_recurrences_of_a_hot_key_do_not_imply_a_small_domain() {
    // Three separated strata share one key. All other four-row runs are unique.
    let width = 480;
    let decision = shape(SAMPLE * width, 1, 0, true, |i| match i / width {
        0 | 64 | 128 => 0,
        _ => i / 4,
    });
    assert!(matches!(decision, Ok(Shape::Runs)));
}

#[test]
fn distinct_suffix_releases_nullable_input_storage() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let values = Buffer::from_iter((0..4098i64).map(|i| (i - 4094).max(0)));
    let valid = BoolArray::from_iter((0..4098).map(|i| i != 0 && i != 4097));
    let key = PrimitiveArray::new(values, Validity::Array(valid.into_array()))
        .into_array()
        .slice(1..4097)?
        .execute::<PrimitiveArray>(&mut ctx)?
        .into_array();
    assert!(matches!(key.validity()?, Validity::Array(_)));
    let batch = StructArray::from_fields(&[("k", key.clone())])?.into_array();
    let out = adaptive::bitmap_runs(&batch, std::slice::from_ref(&key), &[], &mut ctx)?
        .unwrap()
        .execute::<StructArray>(&mut ctx)?;
    let field = out.unmasked_field(0);
    assert_eq!(field.dtype(), key.dtype());
    assert!(matches!(field.validity()?, Validity::AllValid));
    let result = field.clone().execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(result.as_slice::<i64>(), &[0, 1, 2]);
    assert!(result.buffer_handle().as_host().backing_capacity() < key.len() * size_of::<i64>());
    Ok(())
}

#[test]
fn bitmap_counts_match_recurring_sliced_tuple_runs() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let rows = (0..135i64)
        .map(|i| ((i / 11) % 2, (i / 7 % 3) as u8))
        .collect::<Vec<_>>();
    let a = PrimitiveArray::from_option_iter(rows.iter().map(|r| Some(r.0)))
        .into_array()
        .slice(3..132)?
        .execute::<PrimitiveArray>(&mut ctx)?
        .into_array();
    let b = PrimitiveArray::from_iter(rows.iter().map(|r| r.1))
        .into_array()
        .slice(3..132)?
        .execute::<PrimitiveArray>(&mut ctx)?
        .into_array();
    let batch = StructArray::from_fields(&[("a", a.clone()), ("b", b.clone())])?.into_array();
    let counts = [AggRequest::row_count(), AggRequest::row_count()];
    let out = adaptive::bitmap_runs(&batch, &[a.clone(), b], &counts, &mut ctx)?
        .unwrap()
        .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.unmasked_field(0).dtype(), a.dtype());
    let first = out
        .unmasked_field(2)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let second = out
        .unmasked_field(3)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(
        first.as_slice::<u64>().as_ptr(),
        second.as_slice::<u64>().as_ptr()
    );
    let expected = rows[3..132].chunk_by(|a, b| a == b).collect::<Vec<_>>();
    assert_eq!(out.len(), expected.len());
    for (i, run) in expected.into_iter().enumerate() {
        assert_eq!(
            out.unmasked_field(0).execute_scalar(i, &mut ctx)?,
            Scalar::from(Some(run[0].0))
        );
        assert_eq!(
            out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
            Scalar::from(run[0].1)
        );
        assert_eq!(first.as_slice::<u64>()[i], run.len() as u64);
    }
    Ok(())
}

#[test]
fn recurring_counts_match_rows_in_first_occurrence_order() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let rows = (0..8192i64)
        .map(|i| [i64::MAX, -7, i64::MIN, -7, 0][(i / 5 % 5) as usize])
        .collect::<Vec<_>>();
    let key = PrimitiveArray::from_option_iter(rows.iter().copied().map(Some))
        .into_array()
        .slice(3..8190)?
        .execute::<PrimitiveArray>(&mut ctx)?
        .into_array();
    let batch = StructArray::from_fields(&[("k", key.clone())])?.into_array();
    let rows = &rows[3..8190];
    let counts = [AggRequest::row_count(), AggRequest::row_count()];
    for aggs in [&counts[..0], &counts[..]] {
        let out = adaptive::runs(
            &batch,
            &mut [key.clone()],
            aggs,
            &mut GroupScratch::default(),
            &mut ctx,
        )?
        .unwrap()
        .execute::<StructArray>(&mut ctx)?;
        let expected = [i64::MAX, -7, i64::MIN, 0];
        assert_eq!(out.len(), expected.len());
        assert_eq!(out.unmasked_field(0).dtype(), key.dtype());
        for (i, value) in expected.into_iter().enumerate() {
            assert_eq!(
                out.unmasked_field(0).execute_scalar(i, &mut ctx)?,
                Scalar::from(Some(value))
            );
            let count = rows.iter().filter(|&&v| v == value).count() as u64;
            for field in 1..=aggs.len() {
                assert_eq!(
                    out.unmasked_field(field).execute_scalar(i, &mut ctx)?,
                    Scalar::from(count)
                );
            }
        }
    }
    Ok(())
}

#[test]
fn unsorted_short_runs_pay_below_half_adjacent_matches() -> VortexResult<()> {
    // Two pairs and a singleton per five rows. The full sample observes
    // 100 adjacent matches, with no recurrence across the 150 runs.
    let rows = (0..150i32)
        .flat_map(|i| std::iter::repeat_n((i * 7) % 151, if i % 3 == 2 { 1 } else { 2 }))
        .collect::<Vec<_>>();
    let key = PrimitiveArray::from_iter(rows.iter().copied()).into_array();
    let batch = StructArray::from_fields(&[("k", key.clone())])?.into_array();
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let counts = [AggRequest::row_count()];
    for aggs in [&counts[..0], &counts[..]] {
        assert!(matches!(
            shape(1, 1, aggs.len(), true, |_| 0),
            Ok(Shape::Singles)
        ));
        assert!(matches!(
            shape(rows.len(), 1, aggs.len(), true, |i| rows[i]),
            Ok(Shape::Runs)
        ));
        let out = adaptive::runs(
            &batch,
            &mut [key.clone()],
            aggs,
            &mut GroupScratch::default(),
            &mut ctx,
        )?
        .unwrap()
        .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out.len(), 150);
        for (i, run) in rows.chunk_by(|a, b| a == b).enumerate() {
            assert_eq!(
                out.unmasked_field(0).execute_scalar(i, &mut ctx)?,
                Scalar::from(run[0])
            );
            if !aggs.is_empty() {
                assert_eq!(
                    out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
                    Scalar::from(run.len() as u64)
                );
            }
        }
    }
    Ok(())
}

#[test]
fn scattered_pair_prefix_keeps_the_full_sample_decision() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for recurring in [false, true] {
        let rows = (0..4096i32)
            .map(|i| {
                let id = if i <= 256 { i } else { 257 + i / 8 };
                if recurring {
                    (id % 3 - 1, id % 2)
                } else {
                    (-id, id % 7)
                }
            })
            .collect::<Vec<_>>();
        let a = PrimitiveArray::from_iter(rows.iter().map(|r| r.0)).into_array();
        let b = PrimitiveArray::from_iter(rows.iter().map(|r| r.1)).into_array();
        let v = PrimitiveArray::from_iter(0..rows.len() as u64).into_array();
        let batch = StructArray::from_fields(&[("a", a), ("b", b), ("v", v)])?.into_array();
        let sum = AggRequest::expr(
            col("v").bind(batch.dtype())?,
            IntegerSum.bind(SumWidth::Wrapping),
        );
        let keys = ["a", "b"].map(|name| get_item(name, root()).bind(batch.dtype()).unwrap());
        let out = eval_grouped_partials(
            &batch,
            &keys,
            &[AggRequest::row_count(), sum],
            &mut GroupScratch::default(),
            &mut ctx,
        )?
        .execute::<StructArray>(&mut ctx)?;
        let mut expected = std::collections::BTreeMap::new();
        for (row, pair) in rows.into_iter().enumerate() {
            let (count, total) = expected.entry(pair).or_insert((0u64, 0u64));
            *count += 1;
            *total += row as u64;
        }
        assert_eq!(out.len(), expected.len());
        for i in 0..out.len() {
            let mut value = |j| out.unmasked_field(j).execute_scalar(i, &mut ctx);
            let pair = (
                value(0)?.as_primitive().as_::<i32>().unwrap(),
                value(1)?.as_primitive().as_::<i32>().unwrap(),
            );
            let (count, total) = expected.remove(&pair).unwrap();
            assert_eq!(value(2)?, Scalar::from(count));
            assert_eq!(value(3)?.as_primitive().as_::<u64>(), Some(total));
        }
    }
    Ok(())
}

#[test]
fn sparse_dictionary_indexes_recurring_short_runs() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let rows = (0..4096u32)
        .map(|i| (i * 3 / 5 % 3) * 2000)
        .collect::<Vec<_>>();
    let codes = PrimitiveArray::from_iter(rows.iter().copied());
    let values = VarBinViewArray::from_iter_str((0..4096).map(|i| format!("label {i}")));
    let key = DictArray::try_new(codes.into_array(), values.into_array())?.into_array();
    let batch = StructArray::from_fields(&[("k", key)])?.into_array();
    let expr = get_item("k", root()).bind(batch.dtype())?;
    let out = eval_grouped_partials(
        &batch,
        &[expr],
        &[AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?
    .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 3);
    for (i, code) in [0, 2000, 4000].into_iter().enumerate() {
        let count = rows.iter().filter(|&&r| r == code).count() as u64;
        assert_eq!(
            out.unmasked_field(0).execute_scalar(i, &mut ctx)?,
            Scalar::from(["label 0", "label 2000", "label 4000"][i])
        );
        assert_eq!(
            out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
            Scalar::from(count)
        );
    }
    Ok(())
}

#[test]
fn short_runs_use_dense_slots_or_only_referenced_dictionary_entries() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let codes = (0..4096u32).map(|i| i * 3 / 5 % 3).collect::<Vec<_>>();
    let logical = |code: u32| i8::from(code == 1);
    let plain = PrimitiveArray::from_iter(codes.iter().copied().map(logical)).into_array();
    // Two distant codes alias the same key. Ordered sums must combine their
    // rows in input order even when the dictionary is larger than the batch.
    let entries = PrimitiveArray::from_iter((0..8193).map(|i| i8::from(i == 4096)));
    let indices = PrimitiveArray::from_iter(codes.iter().map(|&code| code * 4096));
    let dict = DictArray::try_new(indices.into_array(), entries.into_array())?.into_array();
    for key in [plain, dict] {
        let mut scratch = GroupScratch::default();
        let dense = !key.is::<Dict>();
        let out = reduce(key, &mut scratch)?;
        assert_eq!(out.len(), 2);
        if dense {
            assert!(!scratch.groups.ids.is_empty());
        } else {
            assert!(scratch.groups.counts.len() <= 3);
        }
        let sums = out
            .unmasked_field(1)
            .clone()
            .execute::<StructArray>(&mut ctx)?;
        for row in 0..2 {
            let key = out
                .unmasked_field(0)
                .execute_scalar(row, &mut ctx)?
                .as_primitive()
                .as_::<i8>()
                .unwrap();
            let expected = codes
                .iter()
                .enumerate()
                .filter(|&(_, &code)| logical(code) == key)
                .map(|(i, _)| i as i64 - 10)
                .sum::<i64>();
            let sum = sums.unmasked_field(0).execute_scalar(row, &mut ctx)?;
            assert_eq!(
                sum.as_decimal().decimal_value().unwrap().cast::<i64>(),
                Some(expected)
            );
        }
    }
    Ok(())
}

#[test]
fn dictionary_tuple_runs_preserve_aliases_and_validate_codes() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let ids = PrimitiveArray::from_iter((0..65i64).map(|i| i / 17)).into_array();
    let batch = StructArray::from_fields(&[("id", ids.clone())])?.into_array();
    let entries = VarBinViewArray::from_iter_str(["a", "b", "a"]).into_array();
    let counts = [AggRequest::row_count()];
    let labels = |last| {
        let codes = PrimitiveArray::from_option_iter(
            (0..65i32).map(|i| if i == 64 { last } else { Some((i / 9 * 2) % 3) }),
        );
        DictArray::try_new(codes.into_array(), entries.clone()).map(|d| d.into_array())
    };
    let key = labels(Some(0))?;
    let out = adaptive::bitmap_runs(&batch, &[ids.clone(), key.clone()], &counts, &mut ctx)?
        .unwrap()
        .execute::<StructArray>(&mut ctx)?;
    assert!(out.unmasked_field(1).is::<Dict>());
    assert_eq!(out.unmasked_field(1).dtype(), key.dtype());
    let mut row = 0;
    for i in 0..out.len() {
        let count = out
            .unmasked_field(2)
            .execute_scalar(i, &mut ctx)?
            .as_primitive()
            .as_::<u64>()
            .unwrap();
        assert!(count > 0);
        for input in row..row + count as usize {
            for (col, source) in [&ids, &key].into_iter().enumerate() {
                assert_eq!(
                    out.unmasked_field(col).execute_scalar(i, &mut ctx)?,
                    source.execute_scalar(input, &mut ctx)?
                );
            }
        }
        row += count as usize;
    }
    assert_eq!(row, batch.len());
    for bad in [-1, 3] {
        assert!(
            adaptive::bitmap_runs(
                &batch,
                &[ids.clone(), labels(Some(bad))?],
                &counts,
                &mut ctx
            )
            .is_err()
        );
    }
    assert!(
        adaptive::bitmap_runs(&batch, &[ids.clone(), labels(None)?], &counts, &mut ctx)?.is_none()
    );
    // A large dictionary and a short slice of it must both release the
    // unused outlined strings. Only the inline first entry is selected.
    let entries = VarBinViewArray::from_iter_str(
        std::iter::once("a").chain(std::iter::repeat_n("unused outlined value", 1023)),
    )
    .into_array();
    let slice = entries
        .slice(0..2)?
        .execute::<VarBinViewArray>(&mut ctx)?
        .into_array();
    for values in [entries, slice] {
        let codes = PrimitiveArray::from_option_iter([Some(0u8); 65]).into_array();
        let large = DictArray::try_new(codes, values)?.into_array();
        let out = adaptive::bitmap_runs(&batch, &[ids.clone(), large.clone()], &counts, &mut ctx)?
            .unwrap()
            .execute::<StructArray>(&mut ctx)?;
        let labels = out.unmasked_field(1);
        assert_eq!(labels.dtype(), large.dtype());
        assert!(!labels.is::<Dict>());
        let labels = labels.clone().execute::<VarBinViewArray>(&mut ctx)?;
        assert!(labels.data_buffers().is_empty());
        assert_eq!(out.len(), 4);
        for (i, count) in [17u64, 17, 17, 14].into_iter().enumerate() {
            assert_eq!(labels.bytes_at(i).as_slice(), b"a");
            assert_eq!(
                out.unmasked_field(0).execute_scalar(i, &mut ctx)?,
                Scalar::from(i as i64)
            );
            assert_eq!(
                out.unmasked_field(2).execute_scalar(i, &mut ctx)?,
                Scalar::from(count)
            );
        }
    }
    Ok(())
}

#[test]
fn nullable_run_codes_are_checked_before_gathering_strings() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let entries = VarBinViewArray::from_iter_str(std::iter::repeat_n("label", 128)).into_array();
    let slice = entries
        .slice(0..1)?
        .execute::<VarBinViewArray>(&mut ctx)?
        .into_array();
    for values in [entries, slice] {
        for code in [-1, values.len() as i32, 0] {
            // Two runs. The first has arbitrary payloads under nulls, while
            // the second has a live code that must be checked before take.
            let raw = Buffer::from_iter((0..64).map(|i| if i < 32 { -1 } else { code }));
            let valid = BoolArray::from_iter((0..64).map(|i| i >= 32));
            let codes = PrimitiveArray::new(raw, Validity::Array(valid.into_array()));
            let key = DictArray::try_new(codes.into_array(), values.clone())?.into_array();
            let batch = StructArray::from_fields(&[("x", key.clone())])?.into_array();
            let result = adaptive::runs(
                &batch,
                &mut [key.clone()],
                &[AggRequest::row_count()],
                &mut GroupScratch::default(),
                &mut ctx,
            );
            if code != 0 {
                assert!(result.is_err());
                continue;
            }
            let out = result?.unwrap().execute::<StructArray>(&mut ctx)?;
            assert_eq!(out.len(), 2);
            let labels = out.unmasked_field(0);
            assert_eq!(labels.dtype(), key.dtype());
            assert!(labels.execute_scalar(0, &mut ctx)?.is_null());
            assert_eq!(
                labels.execute_scalar(1, &mut ctx)?,
                key.execute_scalar(32, &mut ctx)?
            );
            for i in 0..2 {
                assert_eq!(
                    out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
                    Scalar::from(32u64)
                );
            }
        }
    }
    Ok(())
}

#[test]
fn chunked_representatives_reject_invalid_local_codes() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let values = VarBinViewArray::from_iter_str(["label"]).into_array();
    let chunk = |codes: [i32; 2]| {
        DictArray::try_new(
            PrimitiveArray::from_iter(codes).into_array(),
            values.clone(),
        )
        .map(|dict| dict.into_array())
    };
    for code in [-1, 1] {
        let key = ChunkedArray::try_new(
            vec![chunk([0, 0])?, chunk([0, code])?],
            values.dtype().clone(),
        )?
        .into_array();
        assert!(chunks::representatives(&key, &[0, 3], &mut ctx).is_err());
    }
    Ok(())
}
