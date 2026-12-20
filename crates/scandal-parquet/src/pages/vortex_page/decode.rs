//! Single-pass fused decoders for [`super::ParquetPageData`].

use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{ExtensionArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, DecimalType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_buffer::{Alignment, Buffer, BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::{ParquetPageData, ParquetPageDict, ParquetPageDictInner};
use crate::pages::hybrid_codes::SelectedCodes;
use crate::pages::{HybridRleDecoder, PageValidity, PlainDecoder};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PageLayout {
    Fixed4,
    Fixed8,
    FlbaI128(usize),
    ByteArray { utf8: bool },
}

impl PageLayout {
    pub(super) fn classify(phys: PhysicalType, type_length: i32, dtype: &DType) -> Option<Self> {
        if let DType::Extension(ext) = dtype {
            return Self::classify(phys, type_length, ext.storage_dtype());
        }
        match (phys, dtype) {
            (PhysicalType::INT32, DType::Primitive(PType::I32 | PType::U32, _))
            | (PhysicalType::FLOAT, DType::Primitive(PType::F32, _)) => Some(Self::Fixed4),
            (PhysicalType::INT64, DType::Primitive(PType::I64 | PType::U64, _))
            | (PhysicalType::DOUBLE, DType::Primitive(PType::F64, _)) => Some(Self::Fixed8),
            (PhysicalType::INT32, DType::Decimal(d, _))
                if d.canonical_values_type() == DecimalType::I32 =>
            {
                Some(Self::Fixed4)
            }
            (PhysicalType::INT64, DType::Decimal(d, _))
                if d.canonical_values_type() == DecimalType::I64 =>
            {
                Some(Self::Fixed8)
            }
            (PhysicalType::FIXED_LEN_BYTE_ARRAY, DType::Decimal(d, _))
                if d.canonical_values_type() == DecimalType::I128
                    && (1..=16).contains(&type_length) =>
            {
                usize::try_from(type_length).ok().map(Self::FlbaI128)
            }
            (PhysicalType::BYTE_ARRAY, DType::Utf8(_)) => Some(Self::ByteArray { utf8: true }),
            (PhysicalType::BYTE_ARRAY, DType::Binary(_)) => Some(Self::ByteArray { utf8: false }),
            _ => None,
        }
    }
}

#[inline]
pub(super) fn is_supported_page(
    phys: PhysicalType,
    type_length: i32,
    dtype: &DType,
    encoding: Encoding,
) -> bool {
    matches!(
        encoding,
        Encoding::PLAIN | Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
    ) && PageLayout::classify(phys, type_length, dtype).is_some()
}

pub(super) fn empty_canonical(dtype: &DType) -> ArrayRef {
    Canonical::empty(dtype).into_array()
}

pub(super) fn decode_page(
    data: &ParquetPageData,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    out_validity: Validity,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    if let DType::Extension(ext) = dtype {
        let storage = decode_storage(
            data,
            ext.storage_dtype(),
            slice_offset,
            slice_len,
            mask,
            out_validity,
            allocator,
        )?;
        return Ok(ExtensionArray::try_new(ext.clone(), storage)?.into_array());
    }
    decode_storage(
        data,
        dtype,
        slice_offset,
        slice_len,
        mask,
        out_validity,
        allocator,
    )
}

fn decode_storage(
    data: &ParquetPageData,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    let n = data.page_rows;
    let payload = &data.payload;

    if matches!(
        data.encoding,
        Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
    ) {
        if n == 0 || slice_len == 0 {
            return Ok(empty_canonical(dtype));
        }
        let dict = data
            .dict
            .as_ref()
            .ok_or_else(|| vortex_err!("Missing dictionary for dictionary-encoded ParquetPage"))?;
        return decode_dict_page(
            payload,
            n,
            dict,
            dtype,
            slice_offset,
            slice_len,
            mask,
            validity,
            allocator,
        );
    }

    match PageLayout::classify(data.physical_type, data.type_length, dtype) {
        Some(PageLayout::Fixed4) => {
            let buf = decode_plain_fixed(
                payload,
                n,
                slice_offset,
                slice_len,
                mask,
                allocator,
                u32::from_le_bytes,
            )?;
            wrap_fixed_buffer(buf.into_byte_buffer(), dtype, validity)
        }
        Some(PageLayout::Fixed8) => {
            let buf = decode_plain_fixed(
                payload,
                n,
                slice_offset,
                slice_len,
                mask,
                allocator,
                u64::from_le_bytes,
            )?;
            wrap_fixed_buffer(buf.into_byte_buffer(), dtype, validity)
        }
        Some(PageLayout::FlbaI128(width)) => {
            let buf = decode_plain_flba_i128(
                payload,
                n,
                width,
                slice_offset,
                slice_len,
                mask,
                allocator,
            )?;
            wrap_fixed_buffer(buf.into_byte_buffer(), dtype, validity)
        }
        Some(PageLayout::ByteArray { .. }) => decode_plain_byte_array(
            payload,
            n,
            dtype,
            slice_offset,
            slice_len,
            mask,
            validity,
            allocator,
        ),
        None => vortex_bail!(
            "Unsupported PLAIN ParquetPage ({:?}, {dtype})",
            data.physical_type
        ),
    }
}

fn wrap_fixed_buffer(
    bytes: ByteBuffer,
    dtype: &DType,
    validity: Validity,
) -> VortexResult<ArrayRef> {
    match dtype {
        DType::Primitive(PType::I32, _) => {
            Ok(PrimitiveArray::new(Buffer::<i32>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::U32, _) => {
            Ok(PrimitiveArray::new(Buffer::<u32>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::F32, _) => {
            Ok(PrimitiveArray::new(Buffer::<f32>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::I64, _) => {
            Ok(PrimitiveArray::new(Buffer::<i64>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::U64, _) => {
            Ok(PrimitiveArray::new(Buffer::<u64>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::F64, _) => {
            Ok(PrimitiveArray::new(Buffer::<f64>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Decimal(dec_dt, _) => match dec_dt.canonical_values_type() {
            DecimalType::I32 => PlainDecoder::checked_decimal(
                Buffer::<i32>::from_byte_buffer(bytes),
                *dec_dt,
                validity,
            ),
            DecimalType::I64 => PlainDecoder::checked_decimal(
                Buffer::<i64>::from_byte_buffer(bytes),
                *dec_dt,
                validity,
            ),
            DecimalType::I128 => PlainDecoder::checked_decimal(
                Buffer::<i128>::from_byte_buffer(bytes),
                *dec_dt,
                validity,
            ),
            other => vortex_bail!("Unsupported ParquetPage decimal type {other:?}"),
        },
        other => vortex_bail!("Unsupported ParquetPage fixed dtype {other}"),
    }
}

fn decode_plain_fixed<T: Copy + 'static, const N: usize>(
    payload: &Bytes,
    page_rows: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    allocator: &BufferAllocatorRef,
    from_le: fn([u8; N]) -> T,
) -> VortexResult<Buffer<T>> {
    let expected = page_rows
        .checked_mul(N)
        .ok_or_else(|| vortex_err!("PLAIN page byte size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "PLAIN page byte size mismatch: expected {expected}, got {}",
        payload.len()
    );
    let (chunks, tail) = payload.as_chunks::<N>();
    vortex_ensure!(tail.is_empty(), "Unaligned PLAIN page tail bytes");

    match mask {
        None => {
            if cfg!(target_endian = "little") {
                let byte_buf = ByteBuffer::from(
                    payload.slice(slice_offset * N..(slice_offset + slice_len) * N),
                );
                if byte_buf.is_aligned(Alignment::of::<T>()) {
                    return Ok(Buffer::<T>::from_byte_buffer(byte_buf));
                }
            }
            let mut out = allocator.with_capacity::<T>(slice_len);
            for &chunk in &chunks[slice_offset..slice_offset + slice_len] {
                out.push(from_le(chunk));
            }
            Ok(out.freeze())
        }
        Some(mask) => {
            let mut out = allocator.with_capacity::<T>(mask.true_count());
            for i in mask.to_bit_buffer().set_indices() {
                out.push(from_le(chunks[slice_offset + i]));
            }
            Ok(out.freeze())
        }
    }
}

fn decode_plain_flba_i128(
    payload: &Bytes,
    page_rows: usize,
    width: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    allocator: &BufferAllocatorRef,
) -> VortexResult<Buffer<i128>> {
    let expected = page_rows
        .checked_mul(width)
        .ok_or_else(|| vortex_err!("FLBA PLAIN page size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "FLBA PLAIN page size mismatch: expected {expected}, got {}",
        payload.len()
    );
    match mask {
        None => {
            let mut out = allocator.with_capacity::<i128>(slice_len);
            for row in slice_offset..slice_offset + slice_len {
                out.push(PlainDecoder::be_twos_complement_to_i128(
                    &payload[row * width..(row + 1) * width],
                ));
            }
            Ok(out.freeze())
        }
        Some(mask) => {
            let mut out = allocator.with_capacity::<i128>(mask.true_count());
            for i in mask.to_bit_buffer().set_indices() {
                let start = (slice_offset + i) * width;
                out.push(PlainDecoder::be_twos_complement_to_i128(
                    &payload[start..start + width],
                ));
            }
            Ok(out.freeze())
        }
    }
}

#[expect(clippy::too_many_arguments)]
fn decode_plain_byte_array(
    payload: &Bytes,
    page_rows: usize,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    let is_utf8 = dtype.is_utf8();
    let cap = mask.map_or(slice_len, Mask::true_count);
    let mut views: BufferMut<BinaryView> = allocator.with_capacity(cap);
    match mask {
        None if slice_offset == 0 && slice_len == page_rows => {
            PlainDecoder::append_plain_views_fused(
                payload,
                &PageValidity::NonNullable(page_rows),
                0,
                is_utf8,
                &mut views,
            )?;
        }
        None => {
            PlainDecoder::append_selected_views(
                payload,
                slice_offset..slice_offset + slice_len,
                0,
                is_utf8,
                &mut views,
            )?;
        }
        Some(mask) => {
            PlainDecoder::append_selected_views(
                payload,
                mask.to_bit_buffer()
                    .set_indices()
                    .map(|i| slice_offset + i),
                0,
                is_utf8,
                &mut views,
            )?;
        }
    }
    let backing = ByteBuffer::from(payload.clone());
    // SAFETY: `PlainDecoder::append_{plain,selected}_views*` validated offsets and UTF-8
    // against `payload`, which is retained in `backing`.
    Ok(unsafe {
        VarBinViewArray::new_unchecked(views.freeze(), [backing].into(), dtype.clone(), validity)
    }
    .into_array())
}

#[expect(clippy::too_many_arguments)]
fn decode_dict_page(
    payload: &[u8],
    page_rows: usize,
    dict: &ParquetPageDict,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    match &dict.0 {
        ParquetPageDictInner::Fixed4(d) => {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d.as_slice(),
                slice_offset,
                slice_len,
                mask,
                allocator,
            )?;
            wrap_fixed_buffer(buf.into_byte_buffer(), dtype, validity)
        }
        ParquetPageDictInner::Fixed8(d) => {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d.as_slice(),
                slice_offset,
                slice_len,
                mask,
                allocator,
            )?;
            wrap_fixed_buffer(buf.into_byte_buffer(), dtype, validity)
        }
        ParquetPageDictInner::FlbaI128(d) => {
            let buf = decode_dict_fixed(
                payload,
                page_rows,
                d.as_slice(),
                slice_offset,
                slice_len,
                mask,
                allocator,
            )?;
            wrap_fixed_buffer(buf.into_byte_buffer(), dtype, validity)
        }
        ParquetPageDictInner::ByteArray {
            views,
            backing,
            validated,
        } => {
            vortex_ensure!(
                !dtype.is_utf8() || validated.is_some(),
                "Utf8 dictionary ParquetPage requires UTF-8 validation bitmap"
            );
            decode_dict_views(
                payload,
                page_rows,
                views.as_slice(),
                backing,
                validated.as_deref(),
                dtype,
                slice_offset,
                slice_len,
                mask,
                validity,
                allocator,
            )
        }
    }
}

fn for_each_selected_code(
    payload: &[u8],
    page_rows: usize,
    dict_len: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    mut f: impl FnMut(usize) -> VortexResult<()>,
) -> VortexResult<()> {
    let (&width, stream) = payload
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
    let check = |c: u32| {
        let idx = c as usize;
        vortex_ensure!(
            idx < dict_len,
            "Dictionary index {idx} out of bounds (dict_len = {dict_len})"
        );
        Ok(idx)
    };
    match mask {
        None => {
            if slice_len.saturating_mul(8) <= page_rows {
                let mut codes = SelectedCodes::new(payload, page_rows)?;
                for i in slice_offset..slice_offset + slice_len {
                    f(check(codes.code(i)?)?)?;
                }
            } else {
                let all =
                    HybridRleDecoder::decode_u32_checked(stream, width, page_rows, Some(dict_len))?;
                for &c in &all.as_slice()[slice_offset..slice_offset + slice_len] {
                    f(c as usize)?;
                }
            }
        }
        Some(mask) => {
            let bits = mask.to_bit_buffer();
            if mask.true_count().saturating_mul(8) <= page_rows {
                let mut codes = SelectedCodes::new(payload, page_rows)?;
                for i in bits.set_indices() {
                    f(check(codes.code(slice_offset + i)?)?)?;
                }
            } else {
                let all =
                    HybridRleDecoder::decode_u32_checked(stream, width, page_rows, Some(dict_len))?;
                let slice = all.as_slice();
                for i in bits.set_indices() {
                    f(slice[slice_offset + i] as usize)?;
                }
            }
        }
    }
    Ok(())
}

fn decode_dict_fixed<T: Copy + 'static>(
    payload: &[u8],
    page_rows: usize,
    dict: &[T],
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    allocator: &BufferAllocatorRef,
) -> VortexResult<Buffer<T>> {
    if mask.is_none() && slice_offset == 0 && slice_len == page_rows {
        let (&width, stream) = payload
            .split_first()
            .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
        let mut out = allocator.with_capacity::<T>(page_rows);
        HybridRleDecoder::expand_fixed(stream, width, dict, page_rows, &mut out)?;
        return Ok(out.freeze());
    }
    let cap = mask.map_or(slice_len, Mask::true_count);
    let mut out = allocator.with_capacity::<T>(cap);
    for_each_selected_code(
        payload,
        page_rows,
        dict.len(),
        slice_offset,
        slice_len,
        mask,
        |code| {
            out.push(dict[code]);
            Ok(())
        },
    )?;
    Ok(out.freeze())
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
    mask: Option<&Mask>,
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    let cap = mask.map_or(slice_len, Mask::true_count);
    let mut views: BufferMut<BinaryView> = allocator.with_capacity(cap);
    for_each_selected_code(
        payload,
        page_rows,
        dict_views.len(),
        slice_offset,
        slice_len,
        mask,
        |code| {
            let view = dict_views[code];
            if let Some(bits) = validated {
                let (word, bit) = (code >> 6, 1u64 << (code & 63));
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
            views.push(view);
            Ok(())
        },
    )?;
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
