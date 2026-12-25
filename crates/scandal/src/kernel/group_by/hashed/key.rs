// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Per-column hashing and row equality for hash-based grouped aggregation.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHasher};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{BoolArray, DecimalArray, VarBinViewArray};
use vortex_array::match_each_decimal_value_type;
use vortex_buffer::BitBuffer;
use vortex_mask::Mask;

use super::super::*;
use crate::morsel::CanonicalSlots;

pub(super) const NULL_HASH: u64 = 0x9e37_79b9_7f4a_7c15;

#[inline]
pub(super) fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut hasher = FxHasher::default();
    bytes.hash(&mut hasher);
    hasher.finish()
}

#[inline]
fn hash_u64(v: u64) -> u64 {
    let mut hasher = FxHasher::default();
    v.hash(&mut hasher);
    hasher.finish()
}

#[inline]
pub(super) fn mix_hash(seed: u64, h: u64) -> u64 {
    (seed.rotate_left(5) ^ h).wrapping_mul(0x517c_c1b7_2722_0a95)
}

/// Borrow inline bytes or the referenced buffer without cloning a `ByteBuffer`.
#[inline]
pub(super) fn vbv_bytes(vbv: &VarBinViewArray, idx: usize) -> &[u8] {
    let v = &vbv.views()[idx];
    if v.is_inlined() {
        v.as_inlined().value()
    } else {
        let view = v.as_view();
        let off = view.offset as usize;
        &vbv.buffer(view.buffer_index as usize).as_slice()[off..off + view.size as usize]
    }
}

#[inline]
fn checked_slot(
    code: impl TryInto<usize> + Copy + std::fmt::Display,
    dict_len: usize,
) -> VortexResult<u32> {
    let slot = code
        .try_into()
        .ok()
        .filter(|&s| s < dict_len)
        .ok_or_else(|| vortex_err!("dictionary code {code} out of bounds for {dict_len} values"))?;
    Ok(slot as u32)
}

pub(super) enum DictValueHashes {
    /// Cached full-dictionary value hashes (`Arc<[u64]>`), indexed directly by dictionary code.
    Full(Arc<[u64]>),
    /// Lazy per-morsel row hashes computed strictly for referenced codes (`O(n)`).
    PerRow(Vec<u64>),
}

pub(super) enum HashedKey {
    Bool {
        bits: BitBuffer,
        valid: Mask,
        all_valid: bool,
    },
    Primitive {
        values: PrimitiveArray,
        valid: Mask,
        all_valid: bool,
    },
    Decimal {
        values: DecimalArray,
        valid: Mask,
        all_valid: bool,
    },
    Bytes {
        views: VarBinViewArray,
        valid: Mask,
        all_valid: bool,
    },
    /// Dictionary key with lazy/cached value hashes and zero expansion.
    Dict {
        codes: Vec<u32>,
        codes_valid: Mask,
        all_valid: bool,
        value_hashes: DictValueHashes,
        values: Box<HashedKey>,
    },
}

impl HashedKey {
    pub(super) fn try_from_array(
        arr: &ArrayRef,
        slots: Option<&CanonicalSlots>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Self>> {
        let n = arr.len();
        let temporal = matches!(arr.dtype(), DType::Extension(ext)
            if ext.metadata_opt::<AnyTemporal>().is_some());
        let extension = temporal.then(|| arr.as_opt::<Extension>()).flatten();
        let storage = extension.as_ref().map_or(arr, |ext| ext.storage_array());
        if let Some(dict) = storage.as_opt::<Dict>() {
            let raw_values = dict.values();
            let Some(values) = Self::try_from_array(raw_values, slots, ctx)? else {
                return Ok(None);
            };
            let dict_len = raw_values.len();
            let codes_prim = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
            let codes_valid = codes_prim.validity()?.execute_mask(n, ctx)?;
            let all_valid = codes_valid.all_true();
            let mut codes = Vec::with_capacity(n);
            match_each_integer_ptype!(codes_prim.ptype(), |C| {
                for (row, &code) in codes_prim.as_slice::<C>().iter().enumerate() {
                    if !all_valid && !codes_valid.value(row) {
                        codes.push(u32::MAX);
                        continue;
                    }
                    codes.push(checked_slot(code, dict_len)?);
                }
            });
            let value_hashes =
                if let Some(cached) = slots.and_then(|s| s.get_dict_hashes(raw_values)) {
                    DictValueHashes::Full(cached)
                } else if dict_len <= n
                    && let Some(cache) = slots
                {
                    let cached = cache.get_or_insert_dict_hashes(raw_values, || {
                        let hashes: Vec<u64> = (0..dict_len).map(|i| values.hash_row(i)).collect();
                        Ok::<_, vortex_error::VortexError>(Arc::from(hashes))
                    })?;
                    DictValueHashes::Full(cached)
                } else if dict_len <= n {
                    let mut computed: Vec<Option<u64>> = vec![None; dict_len];
                    let mut row_hashes = Vec::with_capacity(n);
                    for (row, &code) in codes.iter().enumerate() {
                        if !all_valid && !codes_valid.value(row) {
                            row_hashes.push(NULL_HASH);
                        } else {
                            let h = *computed[code as usize]
                                .get_or_insert_with(|| values.hash_row(code as usize));
                            row_hashes.push(h);
                        }
                    }
                    DictValueHashes::PerRow(row_hashes)
                } else {
                    // Sparse dictionary (`dict_len > n`): hash ONLY codes referenced in this morsel.
                    let mut seen: FxHashMap<u32, u64> = FxHashMap::default();
                    let mut row_hashes = Vec::with_capacity(n);
                    for (row, &code) in codes.iter().enumerate() {
                        if !all_valid && !codes_valid.value(row) {
                            row_hashes.push(NULL_HASH);
                        } else {
                            let h = *seen
                                .entry(code)
                                .or_insert_with(|| values.hash_row(code as usize));
                            row_hashes.push(h);
                        }
                    }
                    DictValueHashes::PerRow(row_hashes)
                };
            return Ok(Some(Self::Dict {
                codes,
                codes_valid,
                all_valid,
                value_hashes,
                values: Box::new(values),
            }));
        }

        match arr.dtype() {
            DType::Bool(_) => {
                let values = arr.clone().execute::<BoolArray>(ctx)?;
                let valid = values.validity()?.execute_mask(n, ctx)?;
                let all_valid = valid.all_true();
                let bits = values.to_bit_buffer();
                Ok(Some(Self::Bool {
                    bits,
                    valid,
                    all_valid,
                }))
            }
            DType::Primitive(ptype, _) if ptype.is_int() => {
                let values = arr.clone().execute::<PrimitiveArray>(ctx)?;
                let valid = values.validity()?.execute_mask(n, ctx)?;
                let all_valid = valid.all_true();
                Ok(Some(Self::Primitive {
                    values,
                    valid,
                    all_valid,
                }))
            }
            DType::Extension(_) if temporal => {
                let values = integer_storage(arr, ctx)?;
                let valid = values.validity()?.execute_mask(n, ctx)?;
                let all_valid = valid.all_true();
                Ok(Some(Self::Primitive {
                    values,
                    valid,
                    all_valid,
                }))
            }
            DType::Decimal(..) => {
                let values = arr.clone().execute::<DecimalArray>(ctx)?;
                let valid = values.validity()?.execute_mask(n, ctx)?;
                let all_valid = valid.all_true();
                Ok(Some(Self::Decimal {
                    values,
                    valid,
                    all_valid,
                }))
            }
            DType::Utf8(_) | DType::Binary(_) => {
                let views = arr.clone().execute::<VarBinViewArray>(ctx)?;
                let valid = views.validity()?.execute_mask(n, ctx)?;
                let all_valid = valid.all_true();
                Ok(Some(Self::Bytes {
                    views,
                    valid,
                    all_valid,
                }))
            }
            _ => Ok(None),
        }
    }

    #[inline]
    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Bool {
                all_valid, valid, ..
            }
            | Self::Primitive {
                all_valid, valid, ..
            }
            | Self::Decimal {
                all_valid, valid, ..
            }
            | Self::Bytes {
                all_valid, valid, ..
            } => !*all_valid && !valid.value(row),
            Self::Dict {
                codes,
                codes_valid,
                all_valid,
                values,
                ..
            } => (!*all_valid && !codes_valid.value(row)) || values.is_null(codes[row] as usize),
        }
    }

    #[inline]
    pub(super) fn hash_row(&self, row: usize) -> u64 {
        match self {
            Self::Bool {
                bits,
                valid,
                all_valid,
            } => {
                if !*all_valid && !valid.value(row) {
                    NULL_HASH
                } else {
                    hash_u64(u64::from(bits.value(row)))
                }
            }
            Self::Primitive {
                values,
                valid,
                all_valid,
            } => {
                if !*all_valid && !valid.value(row) {
                    return NULL_HASH;
                }
                match values.ptype() {
                    PType::I8 => hash_u64(values.as_slice::<i8>()[row] as u64),
                    PType::I16 => hash_u64(values.as_slice::<i16>()[row] as u64),
                    PType::I32 => hash_u64(values.as_slice::<i32>()[row] as u64),
                    PType::I64 => hash_u64(values.as_slice::<i64>()[row] as u64),
                    PType::U8 => hash_u64(u64::from(values.as_slice::<u8>()[row])),
                    PType::U16 => hash_u64(u64::from(values.as_slice::<u16>()[row])),
                    PType::U32 => hash_u64(u64::from(values.as_slice::<u32>()[row])),
                    PType::U64 => hash_u64(values.as_slice::<u64>()[row]),
                    PType::F16 | PType::F32 | PType::F64 => {
                        unreachable!("float keys are declined in HashedKey::try_from_array")
                    }
                }
            }
            Self::Decimal {
                values,
                valid,
                all_valid,
            } => {
                if !*all_valid && !valid.value(row) {
                    return NULL_HASH;
                }
                match_each_decimal_value_type!(values.values_type(), |D| {
                    let mut hasher = FxHasher::default();
                    values.buffer::<D>()[row].hash(&mut hasher);
                    hasher.finish()
                })
            }
            Self::Bytes {
                views,
                valid,
                all_valid,
            } => {
                if !*all_valid && !valid.value(row) {
                    NULL_HASH
                } else {
                    hash_bytes(vbv_bytes(views, row))
                }
            }
            Self::Dict {
                codes,
                codes_valid,
                all_valid,
                value_hashes,
                ..
            } => match value_hashes {
                DictValueHashes::Full(hashes) => {
                    if !*all_valid && !codes_valid.value(row) {
                        NULL_HASH
                    } else {
                        hashes[codes[row] as usize]
                    }
                }
                DictValueHashes::PerRow(hashes) => hashes[row],
            },
        }
    }

    #[inline]
    pub(super) fn eq_rows(&self, a: usize, b: usize) -> bool {
        match self {
            Self::Bool {
                bits,
                valid,
                all_valid,
            } => {
                let va = *all_valid || valid.value(a);
                let vb = *all_valid || valid.value(b);
                match (va, vb) {
                    (false, false) => true,
                    (true, true) => bits.value(a) == bits.value(b),
                    _ => false,
                }
            }
            Self::Primitive {
                values,
                valid,
                all_valid,
            } => {
                let va = *all_valid || valid.value(a);
                let vb = *all_valid || valid.value(b);
                if va != vb {
                    return false;
                }
                if !va {
                    return true;
                }
                match values.ptype() {
                    PType::I8 => values.as_slice::<i8>()[a] == values.as_slice::<i8>()[b],
                    PType::I16 => values.as_slice::<i16>()[a] == values.as_slice::<i16>()[b],
                    PType::I32 => values.as_slice::<i32>()[a] == values.as_slice::<i32>()[b],
                    PType::I64 => values.as_slice::<i64>()[a] == values.as_slice::<i64>()[b],
                    PType::U8 => values.as_slice::<u8>()[a] == values.as_slice::<u8>()[b],
                    PType::U16 => values.as_slice::<u16>()[a] == values.as_slice::<u16>()[b],
                    PType::U32 => values.as_slice::<u32>()[a] == values.as_slice::<u32>()[b],
                    PType::U64 => values.as_slice::<u64>()[a] == values.as_slice::<u64>()[b],
                    PType::F16 | PType::F32 | PType::F64 => {
                        unreachable!("float keys are declined in HashedKey::try_from_array")
                    }
                }
            }
            Self::Decimal {
                values,
                valid,
                all_valid,
            } => {
                let va = *all_valid || valid.value(a);
                let vb = *all_valid || valid.value(b);
                if va != vb {
                    return false;
                }
                if !va {
                    return true;
                }
                match_each_decimal_value_type!(values.values_type(), |D| {
                    let buf = values.buffer::<D>();
                    buf[a] == buf[b]
                })
            }
            Self::Bytes {
                views,
                valid,
                all_valid,
            } => {
                let va = *all_valid || valid.value(a);
                let vb = *all_valid || valid.value(b);
                match (va, vb) {
                    (false, false) => true,
                    (true, true) => vbv_bytes(views, a) == vbv_bytes(views, b),
                    _ => false,
                }
            }
            Self::Dict {
                codes,
                codes_valid,
                all_valid,
                values,
                ..
            } => {
                let va = *all_valid || codes_valid.value(a);
                let vb = *all_valid || codes_valid.value(b);
                match (va, vb) {
                    (false, false) => true,
                    (false, true) => values.is_null(codes[b] as usize),
                    (true, false) => values.is_null(codes[a] as usize),
                    (true, true) => {
                        let ca = codes[a] as usize;
                        let cb = codes[b] as usize;
                        ca == cb || values.eq_rows(ca, cb)
                    }
                }
            }
        }
    }
}
