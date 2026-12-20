//! Element-level fused RLE_DICTIONARY page decoders for [`super::decode`].

use std::sync::atomic::{AtomicU64, Ordering};

use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Buffer, BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::ParquetPageDict;
use super::decode::PageSelection;
use crate::pages::hybrid_codes::SelectedCodes;
use crate::pages::{HybridRleDecoder, PlainDecoder};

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
    match (dict, dtype) {
        (ParquetPageDict::I32(d), DType::Primitive(..)) => {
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
        (ParquetPageDict::U32(d), DType::Primitive(..)) => {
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
        (ParquetPageDict::F32(d), DType::Primitive(..)) => {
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
        (ParquetPageDict::I64(d), DType::Primitive(..)) => {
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
        (ParquetPageDict::U64(d), DType::Primitive(..)) => {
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
        (ParquetPageDict::F64(d), DType::Primitive(..)) => {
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
        (ParquetPageDict::I32(d), DType::Decimal(dec_dt, _)) => {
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
        (ParquetPageDict::I64(d), DType::Decimal(dec_dt, _)) => {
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
        (ParquetPageDict::I128(d), DType::Decimal(dec_dt, _)) => {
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
            ParquetPageDict::ByteArray {
                views: dict_views,
                backing,
                validated,
            },
            DType::Utf8(_) | DType::Binary(_),
        ) => decode_dict_views(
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
        ),
        _ => vortex_bail!("Mismatched ParquetPageDict and DType {dtype}"),
    }
}

fn decode_dict_fixed<T: Copy + 'static>(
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
                    let c = codes.code(i)? as usize;
                    out.push(*dict.get(c).ok_or_else(|| {
                        vortex_err!(
                            "Dictionary index {c} out of bounds (dict_len = {})",
                            dict.len()
                        )
                    })?);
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
                    let c = codes.code(slice_offset + i)? as usize;
                    out.push(*dict.get(c).ok_or_else(|| {
                        vortex_err!(
                            "Dictionary index {c} out of bounds (dict_len = {})",
                            dict.len()
                        )
                    })?);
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
        PageSelection::Indices(indices) => {
            let mut out = allocator.with_capacity::<T>(indices.len());
            if indices.len().saturating_mul(8) <= page_rows {
                let mut codes = SelectedCodes::new(payload, page_rows)?;
                for &i in indices {
                    vortex_ensure!(
                        i < slice_len,
                        "Take index {i} out of bounds for ParquetPage length {slice_len}"
                    );
                    let c = codes.code(slice_offset + i)? as usize;
                    out.push(*dict.get(c).ok_or_else(|| {
                        vortex_err!(
                            "Dictionary index {c} out of bounds (dict_len = {})",
                            dict.len()
                        )
                    })?);
                }
            } else {
                let all = HybridRleDecoder::decode_u32_checked(
                    stream,
                    width,
                    page_rows,
                    Some(dict.len()),
                )?;
                let slice = all.as_slice();
                for &i in indices {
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

#[expect(clippy::too_many_arguments)]
fn decode_dict_views(
    payload: &[u8],
    page_rows: usize,
    dict_views: &[BinaryView],
    backing: &ByteBuffer,
    validated: Option<&[AtomicU64]>,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    sel: PageSelection<'_>,
    validity: Validity,
) -> VortexResult<ArrayRef> {
    let (&width, stream) = payload
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
    let push_view = |code: usize, views: &mut BufferMut<BinaryView>| -> VortexResult<()> {
        let view = dict_views
            .get(code)
            .ok_or_else(|| vortex_err!("Dictionary index {code} out of bounds"))?;
        if let Some(bits) = validated {
            let word = code >> 6;
            let bit = 1u64 << (code & 63);
            if (bits[word].load(Ordering::Relaxed) & bit) == 0 {
                let slice = if view.is_inlined() {
                    view.as_inlined().value()
                } else {
                    let v = view.as_view();
                    let s = v.offset as usize;
                    &backing[s..s + v.size as usize]
                };
                vortex_ensure!(
                    PlainDecoder::is_valid_utf8_slice(slice),
                    "Invalid UTF-8 at dictionary index {code}"
                );
                bits[word].fetch_or(bit, Ordering::Relaxed);
            }
        }
        views.push(*view);
        Ok(())
    };

    let mut views = match &sel {
        PageSelection::All => BufferMut::<BinaryView>::with_capacity(slice_len),
        PageSelection::Mask(mask) => BufferMut::<BinaryView>::with_capacity(mask.true_count()),
        PageSelection::Indices(indices) => BufferMut::<BinaryView>::with_capacity(indices.len()),
    };

    match sel {
        PageSelection::All => {
            let all = HybridRleDecoder::decode_u32_checked(
                stream,
                width,
                page_rows,
                Some(dict_views.len()),
            )?;
            for &c in &all.as_slice()[slice_offset..slice_offset + slice_len] {
                push_view(c as usize, &mut views)?;
            }
        }
        PageSelection::Mask(mask) => {
            let count = mask.true_count();
            let bits = mask.to_bit_buffer();
            if count.saturating_mul(8) <= page_rows {
                let mut codes = SelectedCodes::new(payload, page_rows)?;
                for i in bits.set_indices() {
                    push_view(codes.code(slice_offset + i)? as usize, &mut views)?;
                }
            } else {
                let all = HybridRleDecoder::decode_u32_checked(
                    stream,
                    width,
                    page_rows,
                    Some(dict_views.len()),
                )?;
                let slice = all.as_slice();
                for i in bits.set_indices() {
                    push_view(slice[slice_offset + i] as usize, &mut views)?;
                }
            }
        }
        PageSelection::Indices(indices) => {
            if indices.len().saturating_mul(8) <= page_rows {
                let mut codes = SelectedCodes::new(payload, page_rows)?;
                for &i in indices {
                    vortex_ensure!(
                        i < slice_len,
                        "Take index {i} out of bounds for ParquetPage length {slice_len}"
                    );
                    push_view(codes.code(slice_offset + i)? as usize, &mut views)?;
                }
            } else {
                let all = HybridRleDecoder::decode_u32_checked(
                    stream,
                    width,
                    page_rows,
                    Some(dict_views.len()),
                )?;
                let slice = all.as_slice();
                for &i in indices {
                    vortex_ensure!(
                        i < slice_len,
                        "Take index {i} out of bounds for ParquetPage length {slice_len}"
                    );
                    push_view(slice[slice_offset + i] as usize, &mut views)?;
                }
            }
        }
    }

    // SAFETY: Dictionary view offsets were validated during dictionary construction, UTF-8 was
    // lazily validated for every referenced entry, and `backing` is retained.
    Ok(unsafe {
        VarBinViewArray::new_unchecked(
            views.freeze(),
            [backing.clone()].into(),
            dtype.clone(),
            validity,
        )
    }
    .into_array())
}
