//! Element-level fused RLE_DICTIONARY page decoders for [`super::decode`].

use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, DecimalType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Buffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::decode::PageSelection;
use super::decode_dict_views::decode_dict_views;
use super::dict::{ParquetPageDict, ParquetPageDictInner};
use crate::pages::hybrid_codes::SelectedCodes;
use crate::pages::{HybridRleDecoder, PlainDecoder};

#[inline]
pub(super) fn is_weakly_increasing(indices: &[usize]) -> bool {
    indices.windows(2).all(|w| w[0] <= w[1])
}

#[expect(clippy::too_many_arguments)]
pub(super) fn decode_dict_page(
    payload: &[u8],
    page_rows: usize,
    dict: &ParquetPageDict,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    sel: PageSelection<'_>,
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    if page_rows == 0 || slice_len == 0 {
        return Ok(super::decode::empty_canonical(dtype));
    }
    match (&dict.0, dtype) {
        (ParquetPageDictInner::I32(d), DType::Primitive(PType::I32, _)) => {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d,
                slice_offset,
                slice_len,
                sel,
                allocator,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (ParquetPageDictInner::U32(d), DType::Primitive(PType::U32, _)) => {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d,
                slice_offset,
                slice_len,
                sel,
                allocator,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (ParquetPageDictInner::F32(d), DType::Primitive(PType::F32, _)) => {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d,
                slice_offset,
                slice_len,
                sel,
                allocator,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (ParquetPageDictInner::I64(d), DType::Primitive(PType::I64, _)) => {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d,
                slice_offset,
                slice_len,
                sel,
                allocator,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (ParquetPageDictInner::U64(d), DType::Primitive(PType::U64, _)) => {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d,
                slice_offset,
                slice_len,
                sel,
                allocator,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (ParquetPageDictInner::F64(d), DType::Primitive(PType::F64, _)) => {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d,
                slice_offset,
                slice_len,
                sel,
                allocator,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (ParquetPageDictInner::I32(d), DType::Decimal(dec_dt, _))
            if dec_dt.canonical_values_type() == DecimalType::I32 =>
        {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d,
                slice_offset,
                slice_len,
                sel,
                allocator,
            )?;
            PlainDecoder::checked_decimal(buf, *dec_dt, validity)
        }
        (ParquetPageDictInner::I64(d), DType::Decimal(dec_dt, _))
            if dec_dt.canonical_values_type() == DecimalType::I64 =>
        {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d,
                slice_offset,
                slice_len,
                sel,
                allocator,
            )?;
            PlainDecoder::checked_decimal(buf, *dec_dt, validity)
        }
        (ParquetPageDictInner::I128(d), DType::Decimal(dec_dt, _))
            if dec_dt.canonical_values_type() == DecimalType::I128 =>
        {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d,
                slice_offset,
                slice_len,
                sel,
                allocator,
            )?;
            PlainDecoder::checked_decimal(buf, *dec_dt, validity)
        }
        (
            ParquetPageDictInner::ByteArray {
                views: dict_views,
                backing,
                validated,
            },
            DType::Utf8(_) | DType::Binary(_),
        ) => {
            vortex_ensure!(
                !dtype.is_utf8() || validated.is_some(),
                "Utf8 dictionary ParquetPage requires UTF-8 validation bitmap"
            );
            decode_dict_views(
                payload,
                page_rows,
                dict_views.as_slice(),
                backing,
                validated.as_deref(),
                dtype,
                slice_offset,
                slice_len,
                sel,
                validity,
                allocator,
            )
        }
        _ => vortex_bail!("Mismatched ParquetPageDict and DType {dtype}"),
    }
}

fn decode_dict_fixed<T: Copy + Default + 'static>(
    payload: &[u8],
    page_rows: usize,
    dict: &[T],
    slice_offset: usize,
    slice_len: usize,
    sel: PageSelection<'_>,
    allocator: &BufferAllocatorRef,
) -> VortexResult<Buffer<T>> {
    let (&width, stream) = payload
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
    let lookup = |c: usize| {
        dict.get(c).copied().ok_or_else(|| {
            vortex_err!(
                "Dictionary index {c} out of bounds (dict_len = {})",
                dict.len()
            )
        })
    };
    match sel {
        PageSelection::All if slice_offset == 0 && slice_len == page_rows => {
            let mut out = allocator.with_capacity::<T>(page_rows);
            HybridRleDecoder::expand_fixed(stream, width, dict, page_rows, &mut out)?;
            Ok(out.freeze())
        }
        PageSelection::All => {
            let mut out = allocator.with_capacity::<T>(slice_len);
            if slice_len.saturating_mul(8) <= page_rows {
                let mut codes = SelectedCodes::new(payload, page_rows)?;
                for i in slice_offset..slice_offset + slice_len {
                    out.push(lookup(codes.code(i)? as usize)?);
                }
            } else {
                let all = HybridRleDecoder::decode_u32_checked(
                    stream,
                    width,
                    page_rows,
                    Some(dict.len()),
                )?;
                for &c in &all.as_slice()[slice_offset..slice_offset + slice_len] {
                    out.push(dict[c as usize]);
                }
            }
            Ok(out.freeze())
        }
        PageSelection::Mask(mask) => {
            let count = mask.true_count();
            let mut out = allocator.with_capacity::<T>(count);
            let bits = mask.to_bit_buffer();
            if count.saturating_mul(8) <= page_rows {
                let mut codes = SelectedCodes::new(payload, page_rows)?;
                for i in bits.set_indices() {
                    out.push(lookup(codes.code(slice_offset + i)? as usize)?);
                }
            } else {
                let all = HybridRleDecoder::decode_u32_checked(
                    stream,
                    width,
                    page_rows,
                    Some(dict.len()),
                )?;
                let slice = all.as_slice();
                for i in bits.set_indices() {
                    out.push(dict[slice[slice_offset + i] as usize]);
                }
            }
            Ok(out.freeze())
        }
        PageSelection::Indices { indices, valid } => {
            let mut out = allocator.with_capacity::<T>(indices.len());
            let use_sparse = valid.is_none()
                && indices.len().saturating_mul(8) <= page_rows
                && is_weakly_increasing(indices);
            if use_sparse {
                let mut codes = SelectedCodes::new(payload, page_rows)?;
                for &i in indices {
                    vortex_ensure!(
                        i < slice_len,
                        "Take index {i} out of bounds for ParquetPage length {slice_len}"
                    );
                    out.push(lookup(codes.code(slice_offset + i)? as usize)?);
                }
            } else {
                let all = HybridRleDecoder::decode_u32_checked(
                    stream,
                    width,
                    page_rows,
                    Some(dict.len()),
                )?;
                let slice = all.as_slice();
                for (pos, &i) in indices.iter().enumerate() {
                    if valid.is_some_and(|v| !v.value(pos)) {
                        out.push(T::default());
                        continue;
                    }
                    vortex_ensure!(
                        i < slice_len,
                        "Take index {i} out of bounds for ParquetPage length {slice_len}"
                    );
                    out.push(dict[slice[slice_offset + i] as usize]);
                }
            }
            Ok(out.freeze())
        }
    }
}
