//! Single-pass fused decoders for [`super::ParquetPageData`].

use parquet::basic::{Encoding, Type as PhysicalType};
use vortex_array::arrays::{ExtensionArray, PrimitiveArray};
use vortex_array::dtype::{DType, DecimalDType, DecimalType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_buffer::{BitBuffer, Buffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use super::ParquetPageData;
use super::decode_dict::decode_dict_page;
use super::decode_plain::{decode_plain_byte_array, decode_plain_flba_i128, decode_plain_le};
use crate::pages::PlainDecoder;

pub(super) enum PageSelection<'a> {
    All,
    Mask(&'a Mask),
    Indices {
        indices: &'a [usize],
        valid: Option<&'a BitBuffer>,
    },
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
            dec_dt.canonical_values_type() == DecimalType::I32
        }
        (PhysicalType::INT64, DType::Decimal(dec_dt, _)) => {
            dec_dt.canonical_values_type() == DecimalType::I64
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
    out_validity: Validity,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    if let DType::Extension(ext) = dtype {
        let storage_arr = decode_storage(
            data,
            ext.storage_dtype(),
            slice_offset,
            slice_len,
            sel,
            out_validity,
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
        out_validity,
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
    let n = data.page_rows;
    let payload = &data.payload;

    if matches!(
        data.encoding,
        Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
    ) {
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
            sel,
            validity,
            allocator,
        );
    }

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
        (PhysicalType::BYTE_ARRAY, DType::Utf8(_) | DType::Binary(_)) => decode_plain_byte_array(
            payload,
            n,
            dtype,
            slice_offset,
            slice_len,
            sel,
            validity,
            allocator,
        ),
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
