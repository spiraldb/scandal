// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Direct-array narrow-integer `GROUP BY` and packed-`u64` low-cardinality multi-key `GROUP BY`.

use super::groups::Slots;
use super::{integer_storage, wrap_storage};
use rustc_hash::FxHashMap;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::arrays::{Constant, Dict, PrimitiveArray};
use vortex_array::dtype::{DType, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::VortexResult;
use vortex_temporal::datetime::AnyTemporal;

use crate::plan::AggRequest;

const MAX_DIRECT_RANGE: i128 = 65_536;

/// Direct array-indexed `GROUP BY` for narrow-domain integer keys (`max - min <= 65_536`)
/// with zero hashing. Returns `Ok(None)` if the key range exceeds `MAX_DIRECT_RANGE`.
pub(super) fn try_eval_direct_array_group_by(
    batch: &ArrayRef,
    prim: &PrimitiveArray,
    key_dtype: &DType,
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = prim.len();
    if n == 0 || n > u32::MAX as usize {
        return Ok(None);
    }
    let ptype = prim.ptype();
    let valid = prim.validity()?.execute_mask(n, ctx)?;
    let all_valid = valid.all_true();

    let mut min_val = i128::MAX;
    let mut max_val = i128::MIN;
    match_each_integer_ptype!(ptype, |K| {
        let slice = prim.as_slice::<K>();
        for (row, &val) in slice.iter().enumerate() {
            if all_valid || valid.value(row) {
                let v = i128::from(val);
                if v < min_val {
                    min_val = v;
                }
                if v > max_val {
                    max_val = v;
                }
            }
        }
    });

    // All-null column: 1 group.
    if min_val > max_val {
        let row_slots = vec![0u32; n];
        let group_counts = vec![n as u64];
        let active_slots = vec![0usize];
        let take_idx = PrimitiveArray::from_iter([0u32]).into_array();
        let key_col = wrap_storage(prim.clone().into_array().take(take_idx)?, key_dtype)?;
        return Slots {
            rows: &row_slots,
            counts: &group_counts,
            active: &active_slots,
        }
        .aggregate(batch, key_col, aggs, ctx)
        .map(Some);
    }

    let span = max_val - min_val;
    if span > MAX_DIRECT_RANGE {
        return Ok(None);
    }
    let Ok(domain_size) = usize::try_from(span + 1) else {
        return Ok(None);
    };
    let mut dense_to_slot = vec![u32::MAX; domain_size];
    let mut key_first_row: Vec<u32> = Vec::new();
    let mut group_counts: Vec<u64> = Vec::new();
    let mut null_slot: Option<u32> = None;
    let mut row_slots: Vec<u32> = Vec::with_capacity(n);

    match_each_integer_ptype!(ptype, |K| {
        let slice = prim.as_slice::<K>();
        for (row, &val) in slice.iter().enumerate() {
            let row_u32 = u32::try_from(row)
                .map_err(|_| vortex_error::vortex_err!("row index exceeds u32::MAX"))?;
            let slot = if !all_valid && !valid.value(row) {
                if let Some(s) = null_slot {
                    group_counts[s as usize] += 1;
                    s
                } else {
                    let s = u32::try_from(group_counts.len())
                        .map_err(|_| vortex_error::vortex_err!("group count exceeds u32::MAX"))?;
                    null_slot = Some(s);
                    key_first_row.push(row_u32);
                    group_counts.push(1);
                    s
                }
            } else {
                let idx = usize::try_from(i128::from(val) - min_val)
                    .map_err(|_| vortex_error::vortex_err!("direct index out of bounds"))?;
                let existing = dense_to_slot[idx];
                if existing != u32::MAX {
                    group_counts[existing as usize] += 1;
                    existing
                } else {
                    let s = u32::try_from(group_counts.len())
                        .map_err(|_| vortex_error::vortex_err!("group count exceeds u32::MAX"))?;
                    dense_to_slot[idx] = s;
                    key_first_row.push(row_u32);
                    group_counts.push(1);
                    s
                }
            };
            row_slots.push(slot);
        }
    });

    let num_groups = group_counts.len();
    let active_slots: Vec<usize> = (0..num_groups).collect();
    let take_idx = PrimitiveArray::from_iter(key_first_row).into_array();
    let key_col = wrap_storage(prim.clone().into_array().take(take_idx)?, key_dtype)?;

    Slots {
        rows: &row_slots,
        counts: &group_counts,
        active: &active_slots,
    }
    .aggregate(batch, key_col, aggs, ctx)
    .map(Some)
}

enum KeyCodes {
    Constant { is_null: bool },
    Dense { codes: Vec<u64>, bits: u32 },
}

fn bits_needed(max_code: u64) -> u32 {
    if max_code == 0 {
        1
    } else {
        64 - max_code.leading_zeros()
    }
}

fn extract_key_codes(key_arr: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Option<KeyCodes>> {
    let n = key_arr.len();
    if let Some(const_key) = key_arr.as_opt::<Constant>() {
        return Ok(Some(KeyCodes::Constant {
            is_null: const_key.scalar().is_null(),
        }));
    }

    let temporal = matches!(key_arr.dtype(), DType::Extension(ext)
        if ext.metadata_opt::<AnyTemporal>().is_some());
    let extension = key_arr.as_opt::<Extension>();
    let storage = if temporal && let Some(ext) = extension.as_ref() {
        ext.storage_array()
    } else {
        key_arr
    };

    if let Some(dict_key) = storage.as_opt::<Dict>() {
        let codes_arr = dict_key.codes();
        let prim = integer_storage(codes_arr, ctx)?;
        if !matches!(
            prim.ptype(),
            PType::I8
                | PType::I16
                | PType::I32
                | PType::I64
                | PType::U8
                | PType::U16
                | PType::U32
                | PType::U64
        ) {
            return Ok(None);
        }
        let valid = prim.validity()?.execute_mask(n, ctx)?;
        let all_valid = valid.all_true();
        let mut out = Vec::with_capacity(n);
        let mut max_code = 0u64;
        let mut ok = true;
        match_each_integer_ptype!(prim.ptype(), |K| {
            let slice = prim.as_slice::<K>();
            for (row, &val) in slice.iter().enumerate() {
                if !all_valid && !valid.value(row) {
                    out.push(0);
                } else {
                    let v = i128::from(val);
                    if v < 0 || v > i128::from(u16::MAX) {
                        ok = false;
                        break;
                    }
                    let Ok(v_u64) = u64::try_from(v) else {
                        ok = false;
                        break;
                    };
                    let code = v_u64 + 1;
                    if code > max_code {
                        max_code = code;
                    }
                    out.push(code);
                }
            }
        });
        if !ok {
            return Ok(None);
        }
        return Ok(Some(KeyCodes::Dense {
            codes: out,
            bits: bits_needed(max_code),
        }));
    }

    if matches!(key_arr.dtype(), DType::Primitive(..)) || temporal {
        let prim = integer_storage(key_arr, ctx)?;
        if !matches!(
            prim.ptype(),
            PType::I8
                | PType::I16
                | PType::I32
                | PType::I64
                | PType::U8
                | PType::U16
                | PType::U32
                | PType::U64
        ) {
            return Ok(None);
        }
        let valid = prim.validity()?.execute_mask(n, ctx)?;
        let all_valid = valid.all_true();
        let mut min_val = i128::MAX;
        let mut max_val = i128::MIN;
        match_each_integer_ptype!(prim.ptype(), |K| {
            let slice = prim.as_slice::<K>();
            for (row, &val) in slice.iter().enumerate() {
                if all_valid || valid.value(row) {
                    let v = i128::from(val);
                    if v < min_val {
                        min_val = v;
                    }
                    if v > max_val {
                        max_val = v;
                    }
                }
            }
        });
        if min_val > max_val {
            return Ok(Some(KeyCodes::Constant { is_null: true }));
        }
        if max_val - min_val > MAX_DIRECT_RANGE {
            return Ok(None);
        }
        let mut out = Vec::with_capacity(n);
        let mut max_code = 0u64;
        match_each_integer_ptype!(prim.ptype(), |K| {
            let slice = prim.as_slice::<K>();
            for (row, &val) in slice.iter().enumerate() {
                if !all_valid && !valid.value(row) {
                    out.push(0);
                } else {
                    let code = u64::try_from(i128::from(val) - min_val).map_err(|_| {
                        vortex_error::vortex_err!("primitive key code out of u64 range")
                    })? + 1;
                    if code > max_code {
                        max_code = code;
                    }
                    out.push(code);
                }
            }
        });
        return Ok(Some(KeyCodes::Dense {
            codes: out,
            bits: bits_needed(max_code),
        }));
    }

    Ok(None)
}

/// Low-cardinality multi-key `GROUP BY` (2-4 dictionary or narrow integer keys)
/// packed into a single `u64` composite key.
pub(super) fn try_eval_multikey_group_by(
    batch: &ArrayRef,
    key_arrays: &[ArrayRef],
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = batch.len();
    if n == 0 || n > u32::MAX as usize || key_arrays.len() < 2 || key_arrays.len() > 4 {
        return Ok(None);
    }

    let mut extracted = Vec::with_capacity(key_arrays.len());
    let mut total_bits = 0u32;
    for k in key_arrays {
        let Some(kc) = extract_key_codes(k, ctx)? else {
            return Ok(None);
        };
        let b = match &kc {
            KeyCodes::Constant { .. } => 1,
            KeyCodes::Dense { bits, .. } => *bits,
        };
        total_bits += b;
        if total_bits > 64 {
            return Ok(None);
        }
        extracted.push((kc, b));
    }

    let mut packed = vec![0u64; n];
    let mut shift = 0u32;
    for (kc, b) in &extracted {
        match kc {
            KeyCodes::Constant { is_null } => {
                let bit = u64::from(!*is_null) << shift;
                if bit != 0 {
                    for p in &mut packed {
                        *p |= bit;
                    }
                }
            }
            KeyCodes::Dense { codes, .. } => {
                for (p, &c) in packed.iter_mut().zip(codes.iter()) {
                    *p |= c << shift;
                }
            }
        }
        shift += *b;
    }

    let mut map: FxHashMap<u64, u32> = FxHashMap::default();
    let mut key_first_row: Vec<u32> = Vec::new();
    let mut group_counts: Vec<u64> = Vec::new();
    let mut row_slots: Vec<u32> = Vec::with_capacity(n);

    let bailout_check = 1024usize;
    let mut bailed = false;

    for (row, &pk) in packed.iter().enumerate() {
        if row == bailout_check && map.len() > (bailout_check * 3 / 4) {
            bailed = true;
            break;
        }
        let slot = if let Some(&s) = map.get(&pk) {
            group_counts[s as usize] += 1;
            s
        } else {
            let s = u32::try_from(group_counts.len())
                .map_err(|_| vortex_error::vortex_err!("group count exceeds u32::MAX"))?;
            let row_u32 = u32::try_from(row)
                .map_err(|_| vortex_error::vortex_err!("row index exceeds u32::MAX"))?;
            map.insert(pk, s);
            key_first_row.push(row_u32);
            group_counts.push(1);
            s
        };
        row_slots.push(slot);
    }

    if bailed {
        return Ok(None);
    }

    let num_groups = group_counts.len();
    let active_slots: Vec<usize> = (0..num_groups).collect();
    let take_idx = PrimitiveArray::from_iter(key_first_row).into_array();
    let mut key_cols = Vec::with_capacity(key_arrays.len());
    for k in key_arrays {
        key_cols.push(k.take(take_idx.clone())?);
    }

    Slots {
        rows: &row_slots,
        counts: &group_counts,
        active: &active_slots,
    }
    .aggregate_multi(batch, key_cols, aggs, ctx)
    .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::arrays::StructArray;
    use vortex_array::dtype::FieldNames;
    use vortex_array::validity::Validity;

    fn test_ctx() -> ExecutionCtx {
        ExecutionCtx::new(crate::compile::EvidenceEvaluator::default_session().clone())
    }

    #[test]
    fn test_direct_array_narrow_int_group_by() -> VortexResult<()> {
        let mut ctx = test_ctx();
        let keys = PrimitiveArray::from_iter([10i16, 20, 10, 30, 20, 10]).into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["k"]),
            vec![keys.clone()],
            6,
            Validity::NonNullable,
        )?
        .into_array();
        let aggs = vec![AggRequest::row_count()];
        let prim = keys.execute::<PrimitiveArray>(&mut ctx)?;
        let out = try_eval_direct_array_group_by(&batch, &prim, prim.dtype(), &aggs, &mut ctx)?
            .ok_or_else(|| vortex_error::vortex_err!("direct array group_by should succeed"))?;
        assert_eq!(out.len(), 3);
        Ok(())
    }

    #[test]
    fn test_multikey_packed_group_by() -> VortexResult<()> {
        let mut ctx = test_ctx();
        let k0 = PrimitiveArray::from_iter([1u8, 1, 2, 1, 2]).into_array();
        let k1 = PrimitiveArray::from_iter([10i16, 20, 10, 10, 10]).into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["k0", "k1"]),
            vec![k0.clone(), k1.clone()],
            5,
            Validity::NonNullable,
        )?
        .into_array();
        let aggs = vec![AggRequest::row_count()];
        let out = try_eval_multikey_group_by(&batch, &[k0, k1], &aggs, &mut ctx)?
            .ok_or_else(|| vortex_error::vortex_err!("multikey group_by should succeed"))?;
        // Distinct pairs: (1,10), (1,20), (2,10) -> 3 groups
        assert_eq!(out.len(), 3);
        Ok(())
    }
}
