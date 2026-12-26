//! Partial handoff can change at every batch boundary.

use super::*;
use scandal::kernel::group_by::{GroupScratch, eval_grouped_partials};
use scandal::plan::{AggRequest, IntegerSum, SumWidth};
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::arrays::{DictArray, VarBinViewArray};
use vortex_array::validity::Validity;

fn partials(key: ArrayRef, counts: usize) -> VortexResult<ArrayRef> {
    let n = key.len();
    let batch = StructArray::try_new(FieldNames::from(["k"]), vec![key], n, Validity::NonNullable)?.into_array();
    eval_grouped_partials(&batch, &[col("k").bind(batch.dtype())?], &vec![AggRequest::row_count(); counts], &mut GroupScratch::default(), &mut ExecutionCtx::new(session()))
}

#[test]
fn groups_release_source_buffers() -> VortexResult<()> {
    let numbers = PrimitiveArray::from_iter((0..16384).map(|i| i % 4)).into_array();
    let strings = VarBinViewArray::from_iter_str(std::iter::repeat_n("a long outlined string", 16384)).into_array();
    for key in [strings, numbers] {
        let out = partials(key, 1)?;
        assert!(out.nbytes() < 256, "{} bytes for {} keys", out.nbytes(), out.len());
    }
    Ok(())
}

#[test]
fn oversize_dictionary_streams_then_dense_codes_group() -> VortexResult<()> {
    for (entries, expected) in [(16385, 16384), (4, 4)] {
        let values = PrimitiveArray::from_iter(0..entries).into_array();
        let codes = PrimitiveArray::from_iter((0..16384u32).map(|i| i % 4)).into_array();
        let out = partials(DictArray::try_new(codes, values)?.into_array(), 1)?;
        assert_eq!(out.len(), expected);
    }
    Ok(())
}

#[test]
fn expanded_counts_pay_for_themselves_when_they_save_host_merges() -> VortexResult<()> {
    for (groups, counts, rows) in [(4096, 3, 4096), (12000, 1, 16384)] {
        let keys = PrimitiveArray::from_iter((0..16384i64).map(|i| i % groups * 100003)).into_array();
        let out = partials(keys, counts)?;
        assert_eq!(out.len(), rows);
        let mut ctx = ExecutionCtx::new(session());
        let out = out.execute::<StructArray>(&mut ctx)?;
        for i in 1..=counts {
            assert_eq!(out.unmasked_field(i).execute_scalar(0, &mut ctx)?, (16384u64 / rows as u64).into());
        }
    }
    Ok(())
}

#[test]
fn clustered_keys_reduce_without_a_second_hash_table() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(session());
    let ids = PrimitiveArray::from_iter((0..16384i64).map(|i| (i / 16 % 2) * 100003)).into_array();
    let labels = VarBinViewArray::from_iter_str((0..16384).map(|i| if i % 16 < 8 { "first" } else { "last" })).into_array();
    let batch = StructArray::from_fields(&[("id", ids), ("label", labels)])?.into_array();
    let keys = [col("id").bind(batch.dtype())?, col("label").bind(batch.dtype())?];
    let out = eval_grouped_partials(&batch, &keys, &[AggRequest::row_count()], &mut GroupScratch::default(), &mut ctx)?.execute::<StructArray>(&mut ctx)?;
    // Repeated runs can be merged in the host just like runs split at batch ends.
    assert_eq!(out.len(), 2048);
    let source = batch.execute::<StructArray>(&mut ctx)?;
    for row in 0..out.len() {
        for i in 0..2 {
            assert_eq!(out.unmasked_field(i).execute_scalar(row, &mut ctx)?, source.unmasked_field(i).execute_scalar(row * 8, &mut ctx)?);
        }
        assert_eq!(out.unmasked_field(2).execute_scalar(row, &mut ctx)?, 8u64.into());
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
                let key = groups.unmasked_field(0).execute_scalar(row, &mut ctx)?.as_primitive().as_::<i32>();
                let count = groups.unmasked_field(1).execute_scalar(row, &mut ctx)?.as_primitive().as_::<u64>().unwrap();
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
    let keys = [col("id").bind(batch.dtype())?, col("label").bind(batch.dtype())?];
    let out = eval_grouped_partials(&batch, &keys, &[], &mut GroupScratch::default(), &mut ExecutionCtx::new(session()))?;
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
        AggRequest::expr(col("v").bind(batch.dtype())?, IntegerSum.bind(SumWidth::Wide)),
    ];
    let mut ctx = ExecutionCtx::new(session());
    let out = eval_grouped_partials(&batch, &[col("id").bind(batch.dtype())?], &measures, &mut GroupScratch::default(), &mut ctx)?;
    let out = out.execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 3);
    for i in 0..3 {
        let start = i as i128 * 32;
        assert_eq!(out.unmasked_field(1).execute_scalar(i, &mut ctx)?, 32u64.into());
        let sum = out.unmasked_field(2).execute_scalar(i, &mut ctx)?;
        assert_eq!(IntegerSum::wide_value(&sum)?, Some((start..start + 32).sum()));
    }
    Ok(())
}

#[test]
fn plain_string_runs_compare_payloads_and_skip_scattered_hashing() -> VortexResult<()> {
    let labels = ["same prefix first", "same prefix other"];
    for width in [1, 32] {
        let strings = VarBinViewArray::from_iter_str((0..1024).map(|i| labels[i / width % 2])).into_array();
        let out = partials(strings, 1)?;
        assert_eq!(out.len(), 1024 / width);
        let mut ctx = ExecutionCtx::new(session());
        let out = out.execute::<StructArray>(&mut ctx)?;
        for i in 0..out.len() {
            assert_eq!(out.unmasked_field(1).execute_scalar(i, &mut ctx)?, (width as u64).into());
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
    let views = values.clone().take(take)?.execute::<VarBinViewArray>(&mut ctx)?.into_array();
    let out = partials(views, 1)?.execute::<StructArray>(&mut ctx)?;
    assert!(out.len() < 8192);
    let mut counts = [0u64; 3];
    for i in 0..out.len() {
        let key = out.unmasked_field(0).execute_scalar(i, &mut ctx)?;
        let slot = (0..3).find(|&j| values.execute_scalar(j, &mut ctx).unwrap() == key).unwrap();
        counts[slot] += out.unmasked_field(1).execute_scalar(i, &mut ctx)?.as_primitive().as_::<u64>().unwrap();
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
