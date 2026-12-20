//! Validated opaque dictionary container for [`super::ParquetPageData`].

use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use parquet::basic::Type as PhysicalType;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::dtype::{DType, DecimalType, PType};
use vortex_buffer::{Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::decode::decode_be_i128;
use crate::pages::{PageValidity, PlainDecoder};

/// Opaque shared decoded dictionary for a single Parquet RowGroup column chunk.
///
/// Construct exclusively via [`ParquetPageDict::try_decode`], which validates payload lengths,
/// view offsets, and physical/logical type pairing so downstream decoders cannot observe forged
/// invariants.
#[derive(Debug)]
pub struct ParquetPageDict(pub(super) ParquetPageDictInner);

#[derive(Debug)]
pub(super) enum ParquetPageDictInner {
    I32(Box<[i32]>),
    U32(Box<[u32]>),
    F32(Box<[f32]>),
    I64(Box<[i64]>),
    U64(Box<[u64]>),
    F64(Box<[f64]>),
    I128(Box<[i128]>),
    ByteArray {
        views: Buffer<BinaryView>,
        backing: ByteBuffer,
        /// Per-entry lazy UTF-8 validation bitmap (64 entries per word) for `DType::Utf8`.
        validated: Option<Box<[AtomicU64]>>,
    },
}

impl ParquetPageDict {
    /// Decodes a raw Parquet dictionary page payload into a reusable, validated dictionary.
    pub fn try_decode(
        payload: Bytes,
        dict_len: usize,
        phys: PhysicalType,
        type_length: i32,
        dtype: &DType,
    ) -> VortexResult<Self> {
        decode_dict_payload(payload, dict_len, phys, type_length, dtype)
    }

    pub(super) fn validate_for(&self, phys: PhysicalType, dtype: &DType) -> VortexResult<()> {
        if let DType::Extension(ext) = dtype {
            return self.validate_for(phys, ext.storage_dtype());
        }
        let ok = match (&self.0, phys, dtype) {
            (
                ParquetPageDictInner::I32(_),
                PhysicalType::INT32,
                DType::Primitive(PType::I32, _),
            )
            | (
                ParquetPageDictInner::U32(_),
                PhysicalType::INT32,
                DType::Primitive(PType::U32, _),
            )
            | (
                ParquetPageDictInner::F32(_),
                PhysicalType::FLOAT,
                DType::Primitive(PType::F32, _),
            )
            | (
                ParquetPageDictInner::I64(_),
                PhysicalType::INT64,
                DType::Primitive(PType::I64, _),
            )
            | (
                ParquetPageDictInner::U64(_),
                PhysicalType::INT64,
                DType::Primitive(PType::U64, _),
            )
            | (
                ParquetPageDictInner::F64(_),
                PhysicalType::DOUBLE,
                DType::Primitive(PType::F64, _),
            ) => true,
            (ParquetPageDictInner::I32(_), PhysicalType::INT32, DType::Decimal(dec_dt, _)) => {
                dec_dt.canonical_values_type() == DecimalType::I32
            }
            (ParquetPageDictInner::I64(_), PhysicalType::INT64, DType::Decimal(dec_dt, _)) => {
                dec_dt.canonical_values_type() == DecimalType::I64
            }
            (
                ParquetPageDictInner::I128(_),
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                DType::Decimal(dec_dt, _),
            ) => dec_dt.canonical_values_type() == DecimalType::I128,
            (
                ParquetPageDictInner::ByteArray { validated, .. },
                PhysicalType::BYTE_ARRAY,
                DType::Utf8(_),
            ) => validated.is_some(),
            (
                ParquetPageDictInner::ByteArray { .. },
                PhysicalType::BYTE_ARRAY,
                DType::Binary(_),
            ) => true,
            _ => false,
        };
        vortex_ensure!(
            ok,
            "ParquetPageDict variant does not match ({phys:?}, {dtype})"
        );
        Ok(())
    }
}

fn decode_dict_payload(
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
    let inner = match (phys, dtype) {
        (PhysicalType::INT32, DType::Primitive(PType::I32, _)) => {
            ParquetPageDictInner::I32(decode_dict_4(&payload, dict_len, i32::from_le_bytes)?)
        }
        (PhysicalType::INT32, DType::Decimal(dec_dt, _))
            if dec_dt.canonical_values_type() == DecimalType::I32 =>
        {
            ParquetPageDictInner::I32(decode_dict_4(&payload, dict_len, i32::from_le_bytes)?)
        }
        (PhysicalType::INT32, DType::Primitive(PType::U32, _)) => {
            ParquetPageDictInner::U32(decode_dict_4(&payload, dict_len, u32::from_le_bytes)?)
        }
        (PhysicalType::FLOAT, DType::Primitive(PType::F32, _)) => {
            ParquetPageDictInner::F32(decode_dict_4(&payload, dict_len, f32::from_le_bytes)?)
        }
        (PhysicalType::INT64, DType::Primitive(PType::I64, _)) => {
            ParquetPageDictInner::I64(decode_dict_8(&payload, dict_len, i64::from_le_bytes)?)
        }
        (PhysicalType::INT64, DType::Decimal(dec_dt, _))
            if dec_dt.canonical_values_type() == DecimalType::I64 =>
        {
            ParquetPageDictInner::I64(decode_dict_8(&payload, dict_len, i64::from_le_bytes)?)
        }
        (PhysicalType::INT64, DType::Primitive(PType::U64, _)) => {
            ParquetPageDictInner::U64(decode_dict_8(&payload, dict_len, u64::from_le_bytes)?)
        }
        (PhysicalType::DOUBLE, DType::Primitive(PType::F64, _)) => {
            ParquetPageDictInner::F64(decode_dict_8(&payload, dict_len, f64::from_le_bytes)?)
        }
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
            ParquetPageDictInner::I128(out.into())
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
            ParquetPageDictInner::ByteArray {
                views: views.freeze(),
                backing,
                validated: dtype.is_utf8().then(|| {
                    (0..dict_len.div_ceil(64))
                        .map(|_| AtomicU64::new(0))
                        .collect()
                }),
            }
        }
        _ => vortex_bail!("Unsupported ParquetPageDict ({phys:?}, {dtype})"),
    };
    Ok(ParquetPageDict(inner))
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
