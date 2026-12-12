//! Search the logical key order after a format has exhausted its encoded
//! shortcuts. Column casts and dictionaries share this path with plain leaves.

use std::cmp::Ordering;

use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, PType};
use vortex_array::{Canonical, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::{VortexResult, vortex_bail};
use vortex_temporal::datetime::AnyTemporal;

use super::{CompressedProbe, RowSet, SortOrder, SortedNullSpan, ZoneGallop};
use crate::plan::KeySlice;

/// Temporal extensions order signed integers in their declared unit. Do
/// not assume an arbitrary extension shares its storage order.
pub(super) fn is_temporal(dtype: &DType) -> bool {
    matches!(dtype, DType::Extension(ext) if ext.metadata_opt::<AnyTemporal>().is_some())
}

impl CompressedProbe {
    /// Search a canonical sorted key array, including temporal storage.
    pub fn probe_array(
        array: &Canonical,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowSet> {
        if let Canonical::Extension(ext) = array
            && is_temporal(ext.dtype())
        {
            let storage = ext.storage_array().clone().execute::<Canonical>(ctx)?;
            return Self::probe_canonical(&storage, nulls, keys, order);
        }
        Self::probe_canonical(array, nulls, keys, order)
    }

    /// Probe canonical sorted values. The null span describes the same
    /// logical rows as the array, before matching any keys.
    fn probe_canonical(
        array: &Canonical,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
    ) -> VortexResult<RowSet> {
        if nulls.row_count != array.len() || nulls.null_count > nulls.row_count {
            vortex_bail!("invalid probe null span {nulls:?} for {} rows", array.len());
        }
        match array {
            Canonical::Primitive(prim) => probe_primitive(prim, nulls, keys, order),
            Canonical::VarBinView(vbv) => probe_varbinview(vbv, nulls, keys, order),
            other => vortex_bail!(
                "unsupported sorted probe type {}",
                other.clone().into_array().dtype()
            ),
        }
    }
}

fn probe_primitive(
    prim: &PrimitiveArray,
    nulls: SortedNullSpan,
    keys: &KeySlice<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    match prim.ptype() {
        ptype if ptype.is_int() => match_each_integer_ptype!(ptype, |T| {
            let targets = keys.decode_fixed(T::from_le_bytes)?;
            Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<T>(),
                nulls,
                &targets,
                false,
                order,
            ))
        }),
        PType::F32 => {
            let k = keys.decode_fixed(|b| f64::from(f32::from_le_bytes(b)))?;
            let vals = prim.as_slice::<f32>();
            Ok(CompressedProbe::probe_float_slice(
                |idx| f64::from(vals[idx]),
                nulls,
                &k,
                order,
            ))
        }
        PType::F64 => {
            let k = keys.decode_fixed(f64::from_le_bytes)?;
            let vals = prim.as_slice::<f64>();
            Ok(CompressedProbe::probe_float_slice(
                |idx| vals[idx],
                nulls,
                &k,
                order,
            ))
        }
        other => vortex_bail!("unsupported float/half PType {other:?} in probe_sorted"),
    }
}

impl CompressedProbe {
    /// Gallop over plain or indirectly addressed floats with the same equality rules.
    pub fn probe_float_slice<F>(
        val_at: F,
        nulls: SortedNullSpan,
        keys: &[f64],
        order: SortOrder,
    ) -> RowSet
    where
        F: Fn(usize) -> f64,
    {
        let (_, valid_range) = nulls.split_ranges(order.nulls);
        if valid_range.is_empty() || keys.is_empty() {
            return RowSet::empty();
        }
        let mut runs = Vec::with_capacity(keys.len());
        let mut cursor = valid_range.start;
        for &key in keys {
            if cursor >= valid_range.end {
                break;
            }
            if key.is_nan() && !order.nan_eq {
                continue;
            }
            let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                order.cmp_f64_order(val_at(idx), key) == Ordering::Less
            });
            cursor = lo;
            if lo < valid_range.end && order.float_eq(val_at(lo), key) {
                let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                    order.float_eq(val_at(idx), key)
                });
                runs.push(lo as u64..hi as u64);
                cursor = hi;
            }
        }
        RowSet::from_ranges(runs)
    }
}

fn probe_varbinview(
    vbv: &VarBinViewArray,
    nulls: SortedNullSpan,
    keys: &KeySlice<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    let utf8_keys = keys.decode_bytes()?;
    let (_, valid_range) = nulls.split_ranges(order.nulls);
    if valid_range.is_empty() || utf8_keys.is_empty() {
        return Ok(RowSet::empty());
    }
    let views = vbv.views();
    let slice_at = |idx: usize| -> &[u8] {
        let v = &views[idx];
        if v.is_inlined() {
            v.as_inlined().value()
        } else {
            let view = v.as_view();
            let off = view.offset as usize;
            let len = view.size as usize;
            &vbv.buffer(view.buffer_index as usize).as_slice()[off..off + len]
        }
    };
    let mut runs = Vec::with_capacity(utf8_keys.len());
    let mut cursor = valid_range.start;
    for &key in &utf8_keys {
        if cursor >= valid_range.end {
            break;
        }
        let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
            order.cmp_ord(&slice_at(idx), &key) == Ordering::Less
        });
        cursor = lo;
        if lo < valid_range.end && slice_at(lo) == key {
            let hi =
                ZoneGallop::partition_point_from(lo, valid_range.end, |idx| slice_at(idx) == key);
            runs.push(lo as u64..hi as u64);
            cursor = hi;
        }
    }
    Ok(RowSet::from_ranges(runs))
}

impl<'a> KeySlice<'a> {
    /// Decode fixed-width little-endian keys with the given parser.
    pub fn decode_fixed<const WIDTH: usize, T>(
        &self,
        parse: impl Fn([u8; WIDTH]) -> T,
    ) -> VortexResult<Vec<T>> {
        if WIDTH == 0 || self.len.checked_mul(WIDTH) != Some(self.data.len()) {
            vortex_bail!(
                "KeySlice byte length {} does not match {} keys * {WIDTH}B",
                self.data.len(),
                self.len
            );
        }
        let (keys, _) = self.data.as_chunks::<WIDTH>();
        Ok(keys.iter().copied().map(parse).collect())
    }

    /// Borrow length-prefixed byte keys without copying payloads.
    pub fn decode_bytes(&self) -> VortexResult<Vec<&'a [u8]>> {
        if self.len > self.data.len() / 4 {
            vortex_bail!("missing length prefixes for {} probe keys", self.len);
        }
        let mut out = Vec::with_capacity(self.len);
        let mut pos = 0usize;
        let data = self.data;
        for _ in 0..self.len {
            let Some(len_bytes) = data.get(pos..pos + 4) else {
                vortex_bail!("truncated length-prefixed KeySlice at byte {pos}");
            };
            let slen = u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]])
                as usize;
            pos += 4;
            let Some(slice) = data.get(pos..pos + slen) else {
                vortex_bail!("truncated KeySlice payload of {slen}B at byte {pos}");
            };
            out.push(slice);
            pos += slen;
        }
        if pos != data.len() {
            vortex_bail!("trailing bytes after length-prefixed keys");
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests;
