//! Search the logical key order after a format has exhausted its encoded
//! shortcuts. Column casts and dictionaries share this path with plain leaves.

mod gallop;
mod indexed;
mod parsed;
mod segment;
pub use parsed::ParsedProbeKeys;
pub use segment::{ProbeAccess, ProbeBounds, SegmentProbe};

use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::varbinview::VarBinViewData;
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, PType};
use vortex_array::{Canonical, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::{VortexResult, vortex_bail};
use vortex_temporal::datetime::AnyTemporal;

use super::{CompressedProbe, RowSet, SortOrder, SortedNullSpan};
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
        RowSet::from_ranges(Self::gallop_float(valid_range, val_at, keys, order))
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
    Ok(RowSet::from_ranges(CompressedProbe::gallop_ord(
        valid_range,
        |i| view_bytes(vbv, i),
        &utf8_keys,
        order,
    )))
}

/// Borrow inline bytes or the referenced buffer without cloning a ByteBuffer.
#[inline]
fn view_bytes(vbv: &VarBinViewData, idx: usize) -> &[u8] {
    let v = &vbv.views()[idx];
    if v.is_inlined() {
        v.as_inlined().value()
    } else {
        let view = v.as_view();
        let off = view.offset as usize;
        &vbv.buffer(view.buffer_index as usize).as_slice()[off..off + view.size as usize]
    }
}

impl<'a> KeySlice<'a> {
    /// Decode fixed-width little-endian keys with the given parser.
    pub fn decode_fixed<const WIDTH: usize, T>(
        &self,
        parse: impl Fn([u8; WIDTH]) -> T,
    ) -> VortexResult<Vec<T>> {
        Ok(self.fixed_chunks()?.iter().copied().map(parse).collect())
    }

    fn fixed_chunks<const WIDTH: usize>(&self) -> VortexResult<&[[u8; WIDTH]]> {
        self.validate_width(WIDTH)?;
        Ok(self.data.as_chunks::<WIDTH>().0)
    }

    fn validate_width(&self, width: usize) -> VortexResult<()> {
        if width == 0 || self.len.checked_mul(width) != Some(self.data.len()) {
            vortex_bail!(
                "KeySlice byte length {} does not match {} keys * {width}B",
                self.data.len(),
                self.len
            );
        }
        Ok(())
    }

    /// Validate a canonical key batch without allocating or reading a value.
    /// Empty and all-null blocks can use this before returning no matches.
    pub fn validate_exact(&self, dtype: &DType) -> VortexResult<()> {
        match dtype {
            DType::Extension(ext) if is_temporal(dtype) => self.validate_exact(ext.storage_dtype()),
            DType::Primitive(p, _) => self.validate_width(p.byte_width()),
            DType::Utf8(_) | DType::Binary(_) => self.visit_bytes(None),
            _ => Ok(()),
        }
    }

    /// Borrow length-prefixed byte keys without copying payloads.
    pub fn decode_bytes(&self) -> VortexResult<Vec<&'a [u8]>> {
        let mut out = Vec::new();
        self.visit_bytes(Some(&mut out))?;
        Ok(out)
    }

    fn visit_bytes(&self, mut out: Option<&mut Vec<&'a [u8]>>) -> VortexResult<()> {
        if self.len > self.data.len() / 4 {
            vortex_bail!("missing length prefixes for {} probe keys", self.len);
        }
        if let Some(keys) = &mut out {
            keys.reserve_exact(self.len);
        }
        let mut pos = 0usize;
        let data = self.data;
        for _ in 0..self.len {
            let Some(len_bytes) = data.get(pos..pos + 4) else {
                vortex_bail!("truncated length-prefixed KeySlice at byte {pos}");
            };
            let slen = u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]])
                as usize;
            pos += 4;
            let Some(slice) = data[pos..].get(..slen) else {
                vortex_bail!("truncated KeySlice payload of {slen}B at byte {pos}");
            };
            if let Some(keys) = &mut out {
                keys.push(slice);
            }
            pos += slen;
        }
        if pos != data.len() {
            vortex_bail!("trailing bytes after length-prefixed keys");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
