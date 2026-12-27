//! Partial handoff can change at every batch boundary.

use super::*;
use scandal::kernel::group_by::{GroupScratch, eval_grouped_partials};
use scandal::plan::{AggRequest, IntegerSum, SumWidth};
use std::collections::BTreeMap;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::arrays::ChunkedArray;
use vortex_array::arrays::{Dict, DictArray, VarBinViewArray};
use vortex_array::validity::Validity;

fn partials(key: ArrayRef, counts: usize) -> VortexResult<ArrayRef> {
    let n = key.len();
    let batch = StructArray::try_new(FieldNames::from(["k"]), vec![key], n, Validity::NonNullable)?
        .into_array();
    eval_grouped_partials(
        &batch,
        &[col("k").bind(batch.dtype())?],
        &vec![AggRequest::row_count(); counts],
        &mut GroupScratch::default(),
        &mut ExecutionCtx::new(session()),
    )
}

#[test]
fn groups_release_source_buffers() -> VortexResult<()> {
    let numbers = PrimitiveArray::from_iter((0..16384).map(|i| i % 4)).into_array();
    let strings =
        VarBinViewArray::from_iter_str(std::iter::repeat_n("a long outlined string", 16384))
            .into_array();
    for key in [strings, numbers] {
        let out = partials(key, 1)?;
        assert!(
            out.nbytes() < 256,
            "{} bytes for {} keys",
            out.nbytes(),
            out.len()
        );
    }
    Ok(())
}

#[test]
fn sliced_dictionary_groups_only_the_codes_it_uses() -> VortexResult<()> {
    for (entries, expected) in [(16385, 4), (4, 4)] {
        let values = PrimitiveArray::from_iter(0..entries).into_array();
        let codes = PrimitiveArray::from_iter((0..16384u32).map(|i| i % 4)).into_array();
        let out = partials(DictArray::try_new(codes, values)?.into_array(), 1)?;
        assert_eq!(out.len(), expected);
    }
    Ok(())
}

#[test]
fn scattered_counts_can_skip_indexing_before_pricing_representatives() -> VortexResult<()> {
    let keys = PrimitiveArray::from_iter((0..16384i64).map(|i| i % 4096 * 100003)).into_array();
    assert_eq!(partials(keys, 3)?.len(), 16384);
    Ok(())
}

#[test]
fn expanded_counts_pay_for_themselves_when_they_save_host_merges() -> VortexResult<()> {
    for (groups, counts, rows) in [(4096, 3, 4096), (12000, 1, 16384)] {
        let keys = PrimitiveArray::from_iter((0..16384i64).map(|i| i / (16384 / groups) * 100003))
            .into_array();
        let out = partials(keys, counts)?;
        assert_eq!(out.len(), rows);
        let mut ctx = ExecutionCtx::new(session());
        let out = out.execute::<StructArray>(&mut ctx)?;
        for i in 1..=counts {
            assert_eq!(
                out.unmasked_field(i).execute_scalar(0, &mut ctx)?,
                (16384u64 / rows as u64).into()
            );
        }
    }
    Ok(())
}

#[test]
fn clustered_keys_reduce_without_a_second_hash_table() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(session());
    let ids = PrimitiveArray::from_iter((0..16384i64).map(|i| (i / 16 % 2) * 100003)).into_array();
    let labels = VarBinViewArray::from_iter_str(
        (0..16384).map(|i| if i % 16 < 8 { "first" } else { "last" }),
    )
    .into_array();
    let batch = StructArray::from_fields(&[("id", ids), ("label", labels)])?.into_array();
    let keys = [
        col("id").bind(batch.dtype())?,
        col("label").bind(batch.dtype())?,
    ];
    let out = eval_grouped_partials(
        &batch,
        &keys,
        &[AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?
    .execute::<StructArray>(&mut ctx)?;
    // Repeated runs can be merged in the host just like runs split at batch ends.
    assert_eq!(out.len(), 2048);
    let source = batch.execute::<StructArray>(&mut ctx)?;
    for row in 0..out.len() {
        for i in 0..2 {
            assert_eq!(
                out.unmasked_field(i).execute_scalar(row, &mut ctx)?,
                source.unmasked_field(i).execute_scalar(row * 8, &mut ctx)?
            );
        }
        assert_eq!(
            out.unmasked_field(2).execute_scalar(row, &mut ctx)?,
            8u64.into()
        );
    }
    Ok(())
}

#[test]
fn merged_counts_ignore_policy_and_batch_order() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(session());
    let rows = 1024;
    let batches = [
        (0..rows).map(Some).collect::<Vec<_>>(),
        (0..rows).map(|i| Some(i / 64)).collect(),
        (0..rows).map(|i| (i % 7 != 0).then_some(i % 3)).collect(),
    ];
    let mut expected = std::collections::BTreeMap::new();
    for &key in batches.iter().flatten() {
        *expected.entry(key).or_insert(0u64) += 1;
    }
    for order in [[0, 1, 2], [2, 1, 0], [1, 2, 0]] {
        let mut actual = std::collections::BTreeMap::new();
        for i in order {
            let keys = PrimitiveArray::from_option_iter(batches[i].iter().copied()).into_array();
            let groups = partials(keys, 1)?.execute::<StructArray>(&mut ctx)?;
            for row in 0..groups.len() {
                let key = groups
                    .unmasked_field(0)
                    .execute_scalar(row, &mut ctx)?
                    .as_primitive()
                    .as_::<i32>();
                let count = groups
                    .unmasked_field(1)
                    .execute_scalar(row, &mut ctx)?
                    .as_primitive()
                    .as_::<u64>()
                    .unwrap();
                *actual.entry(key).or_insert(0u64) += count;
            }
        }
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[test]
fn counting_pairs_saves_host_probes_even_when_the_table_expands() -> VortexResult<()> {
    let keys = PrimitiveArray::from_iter((0..16384i32).map(|i| (i / 2) * 100003)).into_array();
    let bytes = keys.nbytes();
    let out = partials(keys, 1)?;
    assert_eq!(out.len(), 8192);
    assert!(out.nbytes() > bytes);
    Ok(())
}

#[test]
fn scattered_mixed_keys_skip_a_second_pass() -> VortexResult<()> {
    let ids = PrimitiveArray::from_iter((0..4096).map(|i| i % 3000)).into_array();
    let labels = VarBinViewArray::from_iter_str(std::iter::repeat_n("x", 4096)).into_array();
    let batch = StructArray::from_fields(&[("id", ids), ("label", labels)])?.into_array();
    let keys = [
        col("id").bind(batch.dtype())?,
        col("label").bind(batch.dtype())?,
    ];
    let out = eval_grouped_partials(
        &batch,
        &keys,
        &[],
        &mut GroupScratch::default(),
        &mut ExecutionCtx::new(session()),
    )?;
    assert_eq!(out.len(), batch.len());
    Ok(())
}

#[test]
fn repeated_runs_feed_measure_slots_in_row_order() -> VortexResult<()> {
    let keys = PrimitiveArray::from_iter((0..96).map(|i| i / 32 % 2)).into_array();
    let values = PrimitiveArray::from_iter(0..96i64).into_array();
    let batch = StructArray::from_fields(&[("id", keys), ("v", values)])?.into_array();
    let measures = [
        AggRequest::row_count(),
        AggRequest::expr(
            col("v").bind(batch.dtype())?,
            IntegerSum.bind(SumWidth::Wide),
        ),
    ];
    let mut ctx = ExecutionCtx::new(session());
    let out = eval_grouped_partials(
        &batch,
        &[col("id").bind(batch.dtype())?],
        &measures,
        &mut GroupScratch::default(),
        &mut ctx,
    )?;
    let out = out.execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 3);
    for i in 0..3 {
        let start = i as i128 * 32;
        assert_eq!(
            out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
            32u64.into()
        );
        let sum = out.unmasked_field(2).execute_scalar(i, &mut ctx)?;
        assert_eq!(
            IntegerSum::wide_value(&sum)?,
            Some((start..start + 32).sum())
        );
    }
    Ok(())
}

#[test]
fn plain_string_runs_compare_payloads_and_skip_scattered_hashing() -> VortexResult<()> {
    let labels = ["same prefix first", "same prefix other"];
    for width in [1, 32] {
        let strings =
            VarBinViewArray::from_iter_str((0..1024).map(|i| labels[i / width % 2])).into_array();
        let out = partials(strings, 1)?;
        assert_eq!(out.len(), 1024 / width);
        let mut ctx = ExecutionCtx::new(session());
        let out = out.execute::<StructArray>(&mut ctx)?;
        for i in 0..out.len() {
            assert_eq!(
                out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
                (width as u64).into()
            );
        }
    }
    Ok(())
}

#[test]
fn repeated_views_group_without_reading_their_payloads_again() -> VortexResult<()> {
    let labels = ["same prefix first", "same prefix other", "different"];
    let values = VarBinViewArray::from_iter_str(labels).into_array();
    let take = PrimitiveArray::from_iter((0..16384u32).map(|i| i % 3)).into_array();
    let mut ctx = ExecutionCtx::new(session());
    let views = values
        .clone()
        .take(take)?
        .execute::<VarBinViewArray>(&mut ctx)?
        .into_array();
    let out = partials(views, 1)?.execute::<StructArray>(&mut ctx)?;
    assert!(out.len() < 8192);
    let mut counts = [0u64; 3];
    for i in 0..out.len() {
        let key = out.unmasked_field(0).execute_scalar(i, &mut ctx)?;
        let slot = (0..3)
            .find(|&j| values.execute_scalar(j, &mut ctx).unwrap() == key)
            .unwrap();
        counts[slot] += out
            .unmasked_field(1)
            .execute_scalar(i, &mut ctx)?
            .as_primitive()
            .as_::<u64>()
            .unwrap();
    }
    assert_eq!(counts, [5462, 5461, 5461]);
    Ok(())
}

#[test]
fn unshared_distinct_removes_nonconsecutive_duplicates() -> VortexResult<()> {
    let labels = ["same prefix first", "same prefix other"];
    let keys = VarBinViewArray::from_iter_str((0..1024).map(|i| labels[i % 2])).into_array();
    let out = partials(keys, 0)?;
    assert_eq!(out.len(), 2);
    Ok(())
}

#[test]
fn sliced_dictionary_runs_cross_domains_by_value() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(session());
    let mut chunks = vec![];
    for (labels, code) in [
        (["left", "right"], 0u8),
        (["right", "left"], 1),
        (["left", "right"], 1),
    ] {
        let values = VarBinViewArray::from_iter_str(labels).into_array();
        let codes = PrimitiveArray::from_iter(std::iter::repeat_n(code, 12)).into_array();
        chunks.push(DictArray::try_new(codes, values)?.into_array());
    }
    let tail = VarBinViewArray::from_iter_str(["right", "third", "third", "unused"]).into_array();
    chunks.push(tail);
    let dtype = chunks[0].dtype().clone();
    let key = ChunkedArray::try_new(chunks, dtype)?
        .into_array()
        .slice(3..39)?;
    let id = PrimitiveArray::from_iter((0..36).map(|i| i / 24)).into_array();
    let batch = StructArray::from_fields(&[("id", id), ("k", key)])?.into_array();
    let keys = [
        col("id").bind(batch.dtype())?,
        col("k").bind(batch.dtype())?,
    ];
    let out = eval_grouped_partials(
        &batch,
        &keys,
        &[AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?
    .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 4);
    for (i, n) in [21u64, 3, 10, 2].into_iter().enumerate() {
        assert_eq!(out.unmasked_field(2).execute_scalar(i, &mut ctx)?, n.into());
    }
    Ok(())
}

#[test]
fn tuple_heads_keep_their_dictionary_across_code_domains() -> VortexResult<()> {
    let mut chunks = vec![];
    for labels in [["left", "right"], ["right", "left"]] {
        let values = VarBinViewArray::from_iter_str(labels).into_array();
        let codes = PrimitiveArray::from_iter((0..128u32).map(|i| i / 8 % 2)).into_array();
        chunks.push(DictArray::try_new(codes, values)?.into_array());
    }
    let dtype = chunks[0].dtype().clone();
    let key = ChunkedArray::try_new(chunks, dtype)?.into_array();
    let id = PrimitiveArray::from_iter((0..256).map(|i| i / 8)).into_array();
    let batch = StructArray::from_fields(&[("id", id), ("k", key)])?.into_array();
    let keys = [
        col("id").bind(batch.dtype())?,
        col("k").bind(batch.dtype())?,
    ];
    let mut ctx = ExecutionCtx::new(session());
    let out = eval_grouped_partials(
        &batch,
        &keys,
        &[AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?
    .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 32);
    assert!(out.unmasked_field(1).is::<Dict>());
    for i in 0..32 {
        let label = ["left", "right"][(i % 2) ^ (i / 16)];
        assert_eq!(
            out.unmasked_field(1).execute_scalar(i, &mut ctx)?,
            label.into()
        );
        assert_eq!(
            out.unmasked_field(2).execute_scalar(i, &mut ctx)?,
            8u64.into()
        );
    }
    Ok(())
}

#[test]
fn random_chunk_dictionaries_match_plain_grouping() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(session());
    let mut seed = 12345u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed as usize
    };
    let mut scratch = GroupScratch::default();
    for trial in 0..48 {
        let n = 640 + next() % 512;
        let width = 1 + trial % 3;
        let mut columns = vec![];
        let mut rows = vec![vec![]; n];
        for _ in 0..width {
            let mut parts = vec![];
            let mut at = 0;
            while at < n {
                let size = (1 + next() % 150).min(n - at);
                let values = (0..9)
                    .map(|_| (next() % 6 != 0).then(|| (next() % 5) as i32))
                    .collect::<Vec<_>>();
                let codes = (0..size)
                    .map(|_| (next() % 8 != 0).then(|| (next() % 9) as u16))
                    .collect::<Vec<_>>();
                for (row, code) in rows[at..at + size].iter_mut().zip(&codes) {
                    row.push(code.and_then(|i| values[i as usize]));
                }
                let values = PrimitiveArray::from_option_iter(values).into_array();
                let codes = PrimitiveArray::from_option_iter(codes).into_array();
                parts.push(DictArray::try_new(codes, values)?.into_array());
                at += size;
            }
            let dtype = parts[0].dtype().clone();
            columns.push(ChunkedArray::try_new(parts, dtype)?.into_array());
        }
        let mut expected = BTreeMap::new();
        for row in rows {
            *expected.entry(row).or_insert(0u64) += 1;
        }
        let names = &["a", "b", "c"][..width];
        let batch = StructArray::try_new(
            FieldNames::from(names.to_vec()),
            columns,
            n,
            Validity::NonNullable,
        )?
        .into_array();
        let keys = names
            .iter()
            .map(|&name| col(name).bind(batch.dtype()))
            .collect::<VortexResult<Vec<_>>>()?;
        let out = eval_grouped_partials(
            &batch,
            &keys,
            &[AggRequest::row_count()],
            &mut scratch,
            &mut ctx,
        )?
        .execute::<StructArray>(&mut ctx)?;
        let mut actual = BTreeMap::new();
        for row in 0..out.len() {
            let key = (0..width)
                .map(|i| {
                    Ok(out
                        .unmasked_field(i)
                        .execute_scalar(row, &mut ctx)?
                        .as_primitive()
                        .as_::<i32>())
                })
                .collect::<VortexResult<Vec<_>>>()?;
            let count = out
                .unmasked_field(width)
                .execute_scalar(row, &mut ctx)?
                .as_primitive()
                .as_::<u64>()
                .unwrap();
            assert!(
                actual.insert(key, count).is_none(),
                "split group in trial {trial}"
            );
        }
        assert_eq!(actual, expected, "trial {trial}");
    }
    Ok(())
}
