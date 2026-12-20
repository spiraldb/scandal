//! Single-pass fused decoders for [`super::ParquetPageData`].

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{ExtensionArray, PrimitiveArray};
use vortex_array::dtype::{DType, DecimalDType, DecimalType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_buffer::{Buffer, BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::decode_dict::decode_dict_page;
use super::decode_plain::{decode_plain_byte_array, decode_plain_flba_i128, decode_plain_le};
use super::{ParquetPageData, ParquetPageDict};
use crate::pages::{PageValidity, PlainDecoder};

pub(super) enum PageSelection<'a> {
    All,
    Mask(&'a Mask),
    Indices(&'a [usize]),
}

/// Decodes a [`ParquetPageDict`] payload (raw dictionary page bytes + entry count)
/// into a reusable typed dictionary shared across all data pages in a RowGroup.
pub(super) fn decode_dict_payload(
    payload: Bytes,
    dict_len: usize,
    phys: PhysicalType,
    type_length: i32,
    dtype: &DType,
) -> VortexResult<ParquetPageDict> {
    vortex_ensure!(dict_len > 0, "Empty Parquet dictionary page");
    if let DType::Extension(ext) = dtype {
        return decode_dict_payload(payload, dict_len, phys, type_length, ext.storage_dtype());
    }
    match (phys, dtype) {
        (PhysicalType::INT32, DType::Primitive(PType::I32, _))
        | (PhysicalType::INT32, DType::Decimal(..)) => {
            Ok(ParquetPageDict::I32(decode_dict_4::<i32>(
                &payload,
                dict_len,
                i32::from_le_bytes,
            )?))
        }
        (PhysicalType::INT32, DType::Primitive(PType::U32, _)) => Ok(ParquetPageDict::U32(
            decode_dict_4::<u32>(&payload, dict_len, u32::from_le_bytes)?,
        )),
        (PhysicalType::FLOAT, DType::Primitive(PType::F32, _)) => Ok(ParquetPageDict::F32(
            decode_dict_4::<f32>(&payload, dict_len, f32::from_le_bytes)?,
        )),
        (PhysicalType::INT64, DType::Primitive(PType::I64, _))
        | (PhysicalType::INT64, DType::Decimal(..)) => {
            Ok(ParquetPageDict::I64(decode_dict_8::<i64>(
                &payload,
                dict_len,
                i64::from_le_bytes,
            )?))
        }
        (PhysicalType::INT64, DType::Primitive(PType::U64, _)) => Ok(ParquetPageDict::U64(
            decode_dict_8::<u64>(&payload, dict_len, u64::from_le_bytes)?,
        )),
        (PhysicalType::DOUBLE, DType::Primitive(PType::F64, _)) => Ok(ParquetPageDict::F64(
            decode_dict_8::<f64>(&payload, dict_len, f64::from_le_bytes)?,
        )),
        (PhysicalType::FIXED_LEN_BYTE_ARRAY, DType::Decimal(dec_dt, _))
            if dec_dt.canonical_values_type() == DecimalType::I128
                && (1..=16).contains(&type_length) =>
        {
            let width = usize::try_from(type_length)?;
            let expected = dict_len
                .checked_mul(width)
                .ok_or_else(|| vortex_err!("FLBA dictionary size overflow"))?;
            vortex_ensure!(
                payload.len() == expected,
                "Invalid FLBA dictionary length: expected {expected}, got {}",
                payload.len()
            );
            let mut out = Vec::with_capacity(dict_len);
            for chunk in payload.chunks_exact(width) {
                out.push(decode_be_i128(chunk));
            }
            Ok(ParquetPageDict::I128(out.into()))
        }
        (PhysicalType::BYTE_ARRAY, DType::Utf8(_) | DType::Binary(_)) => {
            vortex_ensure!(
                dict_len <= payload.len() / 4,
                "Truncated dictionary lengths"
            );
            let mut views = BufferMut::<BinaryView>::with_capacity(dict_len);
            // Defer UTF-8 validation until a dictionary entry is actually referenced.
            PlainDecoder::append_plain_views_fused(
                &payload,
                &PageValidity::NonNullable(dict_len),
                0,
                false,
                &mut views,
            )?;
            let backing = ByteBuffer::from(payload);
            Ok(ParquetPageDict::ByteArray {
                views: views.freeze(),
                backing,
                validated: if dtype.is_utf8() {
                    Some(
                        (0..dict_len.div_ceil(64))
                            .map(|_| std::sync::atomic::AtomicU64::new(0))
                            .collect(),
                    )
                } else {
                    None
                },
            })
        }
        _ => vortex_bail!("Unsupported ParquetPageDict ({phys:?}, {dtype})"),
    }
}

fn decode_dict_4<T: Copy>(
    payload: &[u8],
    dict_len: usize,
    from_le: fn([u8; 4]) -> T,
) -> VortexResult<Box<[T]>> {
    let (chunks, tail) = payload.as_chunks::<4>();
    vortex_ensure!(
        tail.is_empty() && chunks.len() == dict_len,
        "Invalid 4-byte Parquet dictionary length: expected {dict_len}, got {}",
        chunks.len()
    );
    Ok(chunks.iter().map(|&c| from_le(c)).collect())
}

fn decode_dict_8<T: Copy>(
    payload: &[u8],
    dict_len: usize,
    from_le: fn([u8; 8]) -> T,
) -> VortexResult<Box<[T]>> {
    let (chunks, tail) = payload.as_chunks::<8>();
    vortex_ensure!(
        tail.is_empty() && chunks.len() == dict_len,
        "Invalid 8-byte Parquet dictionary length: expected {dict_len}, got {}",
        chunks.len()
    );
    Ok(chunks.iter().map(|&c| from_le(c)).collect())
}

#[inline]
pub(super) fn decode_be_i128(bytes: &[u8]) -> i128 {
    let mut buf = [if (bytes[0] & 0x80) != 0 { 0xFF } else { 0 }; 16];
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    i128::from_be_bytes(buf)
}

#[inline]
pub(super) fn is_supported_page(
    phys: PhysicalType,
    type_length: i32,
    dtype: &DType,
    encoding: Encoding,
) -> bool {
    if !matches!(
        encoding,
        Encoding::PLAIN | Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
    ) {
        return false;
    }
    if let DType::Extension(ext) = dtype {
        return is_supported_page(phys, type_length, ext.storage_dtype(), encoding);
    }
    match (phys, dtype) {
        (PhysicalType::INT32, DType::Primitive(PType::I32 | PType::U32, _))
        | (PhysicalType::FLOAT, DType::Primitive(PType::F32, _))
        | (PhysicalType::INT64, DType::Primitive(PType::I64 | PType::U64, _))
        | (PhysicalType::DOUBLE, DType::Primitive(PType::F64, _))
        | (PhysicalType::BYTE_ARRAY, DType::Utf8(_) | DType::Binary(_)) => true,
        (PhysicalType::INT32, DType::Decimal(dec_dt, _)) => {
            matches!(dec_dt.canonical_values_type(), DecimalType::I32)
        }
        (PhysicalType::INT64, DType::Decimal(dec_dt, _)) => {
            matches!(dec_dt.canonical_values_type(), DecimalType::I64)
        }
        (PhysicalType::FIXED_LEN_BYTE_ARRAY, DType::Decimal(dec_dt, _)) => {
            dec_dt.canonical_values_type() == DecimalType::I128 && (1..=16).contains(&type_length)
        }
        _ => false,
    }
}

pub(super) fn empty_canonical(dtype: &DType) -> ArrayRef {
    Canonical::empty(dtype).into_array()
}

pub(super) fn decode_page(
    data: &ParquetPageData,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    sel: PageSelection<'_>,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    let validity_out = PageValidity::NonNullable(match &sel {
        PageSelection::All => slice_len,
        PageSelection::Mask(mask) => mask.true_count(),
        PageSelection::Indices(idx) => idx.len(),
    })
    .to_vortex_validity(dtype.is_nullable());

    if let DType::Extension(ext) = dtype {
        let storage_dt = ext.storage_dtype();
        let storage_arr = decode_storage(
            data,
            storage_dt,
            slice_offset,
            slice_len,
            sel,
            validity_out,
            allocator,
        )?;
        return Ok(ExtensionArray::try_new(ext.clone(), storage_arr)?.into_array());
    }

    decode_storage(
        data,
        dtype,
        slice_offset,
        slice_len,
        sel,
        validity_out,
        allocator,
    )
}

fn decode_storage(
    data: &ParquetPageData,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    sel: PageSelection<'_>,
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    let enc = data.encoding;
    let n = data.page_rows;

    if matches!(enc, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY) {
        let dict = data
            .dict
            .as_ref()
            .ok_or_else(|| vortex_err!("Missing dictionary for dictionary-encoded ParquetPage"))?;
        return decode_dict_page(
            &data.payload,
            n,
            dict,
            dtype,
            slice_offset,
            slice_len,
            sel,
            validity,
            allocator,
        );
    }

    let n = data.page_rows;
    let payload = &data.payload;
    match (data.physical_type, dtype) {
        (PhysicalType::INT32, DType::Primitive(PType::I32, _)) => {
            let buf = decode_plain_le(
                payload,
                n,
                slice_offset,
                slice_len,
                sel,
                allocator,
                i32::from_le_bytes,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (PhysicalType::INT32, DType::Primitive(PType::U32, _)) => {
            let buf = decode_plain_le(
                payload,
                n,
                slice_offset,
                slice_len,
                sel,
                allocator,
                u32::from_le_bytes,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (PhysicalType::FLOAT, DType::Primitive(PType::F32, _)) => {
            let buf = decode_plain_le(
                payload,
                n,
                slice_offset,
                slice_len,
                sel,
                allocator,
                f32::from_le_bytes,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (PhysicalType::INT64, DType::Primitive(PType::I64, _)) => {
            let buf = decode_plain_le(
                payload,
                n,
                slice_offset,
                slice_len,
                sel,
                allocator,
                i64::from_le_bytes,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (PhysicalType::INT64, DType::Primitive(PType::U64, _)) => {
            let buf = decode_plain_le(
                payload,
                n,
                slice_offset,
                slice_len,
                sel,
                allocator,
                u64::from_le_bytes,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (PhysicalType::DOUBLE, DType::Primitive(PType::F64, _)) => {
            let buf = decode_plain_le(
                payload,
                n,
                slice_offset,
                slice_len,
                sel,
                allocator,
                f64::from_le_bytes,
            )?;
            Ok(PrimitiveArray::new(buf, validity).into_array())
        }
        (PhysicalType::INT32, DType::Decimal(dec_dt, _)) => {
            let buf = decode_plain_le(
                payload,
                n,
                slice_offset,
                slice_len,
                sel,
                allocator,
                i32::from_le_bytes,
            )?;
            checked_decimal_array(buf, *dec_dt, validity)
        }
        (PhysicalType::INT64, DType::Decimal(dec_dt, _)) => {
            let buf = decode_plain_le(
                payload,
                n,
                slice_offset,
                slice_len,
                sel,
                allocator,
                i64::from_le_bytes,
            )?;
            checked_decimal_array(buf, *dec_dt, validity)
        }
        (PhysicalType::FIXED_LEN_BYTE_ARRAY, DType::Decimal(dec_dt, _)) => {
            let width = usize::try_from(data.type_length)?;
            let buf =
                decode_plain_flba_i128(payload, n, width, slice_offset, slice_len, sel, allocator)?;
            checked_decimal_array(buf, *dec_dt, validity)
        }
        (PhysicalType::BYTE_ARRAY, DType::Utf8(_) | DType::Binary(_)) => {
            decode_plain_byte_array(payload, n, dtype, slice_offset, slice_len, sel, validity)
        }
        (phys, dt) => vortex_bail!("Unsupported PLAIN ParquetPage ({phys:?}, {dt})"),
    }
}

fn checked_decimal_array<T: vortex_array::dtype::NativeDecimalType>(
    buf: Buffer<T>,
    dec_dt: DecimalDType,
    validity: Validity,
) -> VortexResult<ArrayRef> {
    PlainDecoder::checked_decimal(buf, dec_dt, validity)
}
