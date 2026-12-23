// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Zero-copy hash grouping for non-dictionary `Utf8`/`Binary`, wide-domain primitives,
//! and arbitrary multi-key combinations (`Int`, `Temporal`, `Bool`, `Decimal`, `Utf8`,
//! `Binary`, `Dict`).

mod key;

use hashbrown::HashTable;
use vortex_array::arrays::VarBinViewArray;
use vortex_mask::Mask;

use self::key::{HashedKey, NULL_HASH, hash_bytes, mix_hash, vbv_bytes};
use super::*;

/// Probe sample size after which we check whether local partial hashing is reducing rows.
const HIGH_CARD_PROBE_ROW: usize = 1024;
/// Bail out to zero-overhead passthrough when >75% of sampled rows are distinct
/// (matching DataFusion's `skip_partial_aggregation_probe_ratio_threshold`).
const HIGH_CARD_MAX_DISTINCT: usize = 768;

/// Fast specialized hash grouping for a single non-dictionary `Utf8` or `Binary` key column.
fn eval_single_bytes_group_by(
    batch: &ArrayRef,
    key_arr: &ArrayRef,
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = batch.len();
    let views = key_arr.clone().execute::<VarBinViewArray>(ctx)?;
    let valid = views.validity()?.execute_mask(n, ctx)?;
    let all_valid = valid.all_true();

    let mut table: HashTable<u32> = HashTable::new();
    let mut slot_hashes: Vec<u64> = Vec::new();
    let mut first: Vec<u32> = Vec::new();

    #[inline]
    fn row_bytes<'a>(
        views: &'a VarBinViewArray,
        all_valid: bool,
        valid: &Mask,
        row: usize,
    ) -> Option<&'a [u8]> {
        if all_valid || valid.value(row) {
            Some(vbv_bytes(views, row))
        } else {
            None
        }
    }

    if aggs.is_empty() {
        // DISTINCT fast path: skip `rows` and `counts` allocations completely.
        for row in 0..n {
            if row == HIGH_CARD_PROBE_ROW && first.len() > HIGH_CARD_MAX_DISTINCT {
                return Ok(None);
            }
            let key = row_bytes(&views, all_valid, &valid, row);
            let h = key.map_or(NULL_HASH, hash_bytes);
            if table
                .find(h, |&slot| {
                    row_bytes(&views, all_valid, &valid, first[slot as usize] as usize) == key
                })
                .is_none()
            {
                let slot = first.len() as u32;
                first.push(row as u32);
                slot_hashes.push(h);
                table.insert_unique(h, slot, |&s| slot_hashes[s as usize]);
            }
        }
        let out_len = first.len();
        let take = PrimitiveArray::from_iter(first).into_array();
        let key_col = views.into_array().take(take)?;
        return Ok(Some(
            StructArray::try_new(
                group_by_field_names(1, 0),
                vec![key_col],
                out_len,
                Validity::NonNullable,
            )?
            .into_array(),
        ));
    }

    let mut rows: Vec<u32> = Vec::with_capacity(n.min(HIGH_CARD_PROBE_ROW));
    let mut counts: Vec<u64> = Vec::new();
    for row in 0..n {
        if row == HIGH_CARD_PROBE_ROW {
            if first.len() > HIGH_CARD_MAX_DISTINCT {
                return Ok(None);
            }
            rows.reserve(n - row);
        }
        let key = row_bytes(&views, all_valid, &valid, row);
        let h = key.map_or(NULL_HASH, hash_bytes);
        let slot = match table.find(h, |&slot| {
            row_bytes(&views, all_valid, &valid, first[slot as usize] as usize) == key
        }) {
            Some(&slot) => slot,
            None => {
                let slot = first.len() as u32;
                first.push(row as u32);
                counts.push(0);
                slot_hashes.push(h);
                table.insert_unique(h, slot, |&s| slot_hashes[s as usize]);
                slot
            }
        };
        counts[slot as usize] += 1;
        rows.push(slot);
    }

    let take = PrimitiveArray::from_iter(first).into_array();
    let key_col = views.into_array().take(take)?;
    let active: Vec<usize> = (0..counts.len()).collect();
    Slots {
        rows: &rows,
        counts: &counts,
        active: &active,
    }
    .aggregate(batch, vec![key_col], aggs, ctx)
    .map(Some)
}

#[inline]
fn hash_tuple(cols: &[HashedKey], row: usize) -> u64 {
    let mut h = cols[0].hash_row(row);
    for col in &cols[1..] {
        h = mix_hash(h, col.hash_row(row));
    }
    h
}

#[inline]
fn eq_tuple(cols: &[HashedKey], a: usize, b: usize) -> bool {
    cols.iter().all(|col| col.eq_rows(a, b))
}

pub(super) fn try_hash_groups(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = batch.len();
    if n > u32::MAX as usize {
        return Ok(None);
    }

    if let [key] = keys
        && key.as_opt::<Dict>().is_none()
        && matches!(key.dtype(), DType::Utf8(_) | DType::Binary(_))
    {
        return eval_single_bytes_group_by(batch, key, aggs, ctx);
    }

    let mut hashed_keys = Vec::with_capacity(keys.len());
    for key in keys {
        if key.as_opt::<Constant>().is_some() {
            continue;
        }
        let Some(hk) = HashedKey::try_from_array(key, ctx)? else {
            return Ok(None);
        };
        hashed_keys.push(hk);
    }
    if hashed_keys.is_empty() {
        return Ok(None);
    }

    let mut table: HashTable<u32> = HashTable::new();
    let mut slot_hashes: Vec<u64> = Vec::new();
    let mut first: Vec<u32> = Vec::new();

    if aggs.is_empty() {
        for row in 0..n {
            if row == HIGH_CARD_PROBE_ROW && first.len() > HIGH_CARD_MAX_DISTINCT {
                return Ok(None);
            }
            let h = hash_tuple(&hashed_keys, row);
            if table
                .find(h, |&slot| {
                    eq_tuple(&hashed_keys, first[slot as usize] as usize, row)
                })
                .is_none()
            {
                let slot = first.len() as u32;
                first.push(row as u32);
                slot_hashes.push(h);
                table.insert_unique(h, slot, |&s| slot_hashes[s as usize]);
            }
        }
        let out_len = first.len();
        let take = PrimitiveArray::from_iter(first).into_array();
        let mut cols = Vec::with_capacity(keys.len());
        for key in keys {
            cols.push(key.take(take.clone())?);
        }
        return Ok(Some(
            StructArray::try_new(
                group_by_field_names(keys.len(), 0),
                cols,
                out_len,
                Validity::NonNullable,
            )?
            .into_array(),
        ));
    }

    let mut rows: Vec<u32> = Vec::with_capacity(n.min(HIGH_CARD_PROBE_ROW));
    let mut counts: Vec<u64> = Vec::new();
    for row in 0..n {
        if row == HIGH_CARD_PROBE_ROW {
            if first.len() > HIGH_CARD_MAX_DISTINCT {
                return Ok(None);
            }
            rows.reserve(n - row);
        }
        let h = hash_tuple(&hashed_keys, row);
        let slot = match table.find(h, |&slot| {
            eq_tuple(&hashed_keys, first[slot as usize] as usize, row)
        }) {
            Some(&slot) => slot,
            None => {
                let slot = first.len() as u32;
                first.push(row as u32);
                counts.push(0);
                slot_hashes.push(h);
                table.insert_unique(h, slot, |&s| slot_hashes[s as usize]);
                slot
            }
        };
        counts[slot as usize] += 1;
        rows.push(slot);
    }

    let take = PrimitiveArray::from_iter(first).into_array();
    let mut cols = Vec::with_capacity(keys.len() + aggs.len());
    for key in keys {
        cols.push(key.take(take.clone())?);
    }
    let active: Vec<usize> = (0..counts.len()).collect();
    Slots {
        rows: &rows,
        counts: &counts,
        active: &active,
    }
    .aggregate(batch, cols, aggs, ctx)
    .map(Some)
}
