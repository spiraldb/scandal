//! Fixed-width DuckDB segment decoders (`Constant`, `Uncompressed`, `RLE`, `BitPacking`, `Roaring`, `ALP`, `ALPRD`)
//! producing Vortex `BoolArray`, `PrimitiveArray`, `DecimalArray`, and `ExtensionArray`.

use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::builders::{ArrayBuilder, DecimalBuilder};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BitBufferMut, Buffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::kernel::RowSet;

use super::BlockPayloadMap;
use super::bitpack::BitPackingDecoder;
use super::validity::{DecodedValidity, ValidityDecoder};
use crate::catalog::{DuckDbColumnDef, DuckDbSegmentDesc};
use crate::types::{DuckDbCompression, DuckDbStatValue, DuckDbType};

mod collect;

pub(crate) use self::collect::overlapping_segments;
use self::collect::{decode_rle, wrap_extension_if_needed};

/// Decoder for all fixed-size DuckDB physical column types (`BOOL`, integers, floats, temporals, `DECIMAL`, `HUGEINT`).
pub struct PrimitiveDecoder;

impl PrimitiveDecoder {
    /// Decodes a fixed-width column across `data_segs` over `rows` with precomputed `validity`.
    pub fn decode_fixed_column(
        col: &DuckDbColumnDef,
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
        validity: &DecodedValidity,
    ) -> VortexResult<ArrayRef> {
        let sel_len = usize::try_from(rows.len())
            .map_err(|_| vortex_err!("Selected fixed-column row count overflow"))?;
        let vx_val = validity.to_vortex();

        match &col.duckdb_type {
            DuckDbType::Boolean => {
                let mut bits = BitBufferMut::with_capacity(sel_len);
                for (seg, local) in overlapping_segments(data_segs, rows) {
                    Self::append_bool_segment(seg, blocks, &local, &mut bits)?;
                }
                Ok(BoolArray::new(bits.freeze(), vx_val).into_array())
            }
            DuckDbType::TinyInt => {
                let raw = Self::collect_u8(data_segs, blocks, rows, false)?;
                let signed: Vec<i8> = raw.into_iter().map(|b| i8::from_ne_bytes([b])).collect();
                Ok(PrimitiveArray::new(Buffer::from(signed), vx_val).into_array())
            }
            DuckDbType::UTinyInt => {
                let raw = Self::collect_u8(data_segs, blocks, rows, false)?;
                Ok(PrimitiveArray::new(Buffer::from(raw), vx_val).into_array())
            }
            DuckDbType::SmallInt => {
                let raw = Self::collect_u16(data_segs, blocks, rows)?;
                let signed: Vec<i16> = raw
                    .into_iter()
                    .map(|v| i16::from_ne_bytes(v.to_ne_bytes()))
                    .collect();
                Ok(PrimitiveArray::new(Buffer::from(signed), vx_val).into_array())
            }
            DuckDbType::USmallInt => {
                let raw = Self::collect_u16(data_segs, blocks, rows)?;
                Ok(PrimitiveArray::new(Buffer::from(raw), vx_val).into_array())
            }
            DuckDbType::Integer | DuckDbType::Date => {
                let raw = Self::collect_u32(data_segs, blocks, rows)?;
                let signed: Vec<i32> = raw
                    .into_iter()
                    .map(|v| i32::from_ne_bytes(v.to_ne_bytes()))
                    .collect();
                let prim = PrimitiveArray::new(Buffer::from(signed), vx_val).into_array();
                wrap_extension_if_needed(&col.vortex_dtype, prim)
            }
            DuckDbType::UInteger => {
                let raw = Self::collect_u32(data_segs, blocks, rows)?;
                Ok(PrimitiveArray::new(Buffer::from(raw), vx_val).into_array())
            }
            DuckDbType::BigInt
            | DuckDbType::Time
            | DuckDbType::TimeNs
            | DuckDbType::TimestampSec
            | DuckDbType::TimestampMs
            | DuckDbType::TimestampUs
            | DuckDbType::TimestampNs
            | DuckDbType::TimestampTz => {
                let raw = Self::collect_u64(data_segs, blocks, rows)?;
                let signed: Vec<i64> = raw
                    .into_iter()
                    .map(|v| i64::from_ne_bytes(v.to_ne_bytes()))
                    .collect();
                let prim = PrimitiveArray::new(Buffer::from(signed), vx_val).into_array();
                wrap_extension_if_needed(&col.vortex_dtype, prim)
            }
            DuckDbType::UBigInt => {
                let raw = Self::collect_u64(data_segs, blocks, rows)?;
                Ok(PrimitiveArray::new(Buffer::from(raw), vx_val).into_array())
            }
            DuckDbType::Float => {
                let vals = Self::collect_f32(data_segs, blocks, rows)?;
                Ok(PrimitiveArray::new(Buffer::from(vals), vx_val).into_array())
            }
            DuckDbType::Double => {
                let vals = Self::collect_f64(data_segs, blocks, rows)?;
                Ok(PrimitiveArray::new(Buffer::from(vals), vx_val).into_array())
            }
            DuckDbType::Decimal { width, .. } => {
                let DType::Decimal(dec_dt, nullability) = col.vortex_dtype else {
                    vortex_bail!(
                        "Expected DType::Decimal for DuckDB DECIMAL, got {}",
                        col.vortex_dtype
                    );
                };
                Self::decode_decimal_column(
                    *width,
                    dec_dt,
                    nullability,
                    data_segs,
                    blocks,
                    rows,
                    validity,
                )
            }
            DuckDbType::HugeInt => {
                let DType::Decimal(dec_dt, nullability) = col.vortex_dtype else {
                    vortex_bail!(
                        "Expected DType::Decimal(38,0) for HUGEINT, got {}",
                        col.vortex_dtype
                    );
                };
                let raw = Self::collect_u128(data_segs, blocks, rows)?;
                let mut builder = DecimalBuilder::with_capacity_in(
                    raw.len(),
                    dec_dt,
                    nullability,
                    BufferAllocatorRef::static_ref(),
                );
                for (i, u) in raw.into_iter().enumerate() {
                    if validity.is_valid(i) {
                        builder.append_value(i128::from_ne_bytes(u.to_ne_bytes()));
                    } else {
                        builder.append_null();
                    }
                }
                Ok(builder.finish_into_decimal().into_array())
            }
            other => vortex_bail!("PrimitiveDecoder called on non-fixed type {other:?}"),
        }
    }

    fn append_bool_segment(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        local_rows: &RowSet,
        out: &mut BitBufferMut,
    ) -> VortexResult<()> {
        let sel_len = usize::try_from(local_rows.len())
            .map_err(|_| vortex_err!("BOOL row count overflow"))?;
        let seg_count = usize::try_from(seg.tuple_count)
            .map_err(|_| vortex_err!("BOOL tuple_count overflow"))?;

        match seg.compression {
            DuckDbCompression::Empty | DuckDbCompression::Constant => {
                let b = match seg.stats.min_val {
                    Some(DuckDbStatValue::Bool(v)) => v,
                    _ => false,
                };
                out.append_n(b, sel_len);
            }
            DuckDbCompression::Roaring => {
                ValidityDecoder::append_segment_bits(seg, blocks, local_rows, out)?;
            }
            DuckDbCompression::Uncompressed => {
                // Note: DuckDB `FixedSizeUncompressed` stores BOOL as 1 byte per row (`0` or `1`),
                // UNLESS legacy bitpacked validity; check byte size vs tuple_count!
                let seg_bytes = blocks.segment_slice(seg)?;
                vortex_ensure!(
                    seg_bytes.len() >= seg_count,
                    "Truncated Uncompressed BOOL segment"
                );
                for r in local_rows.to_runs_vec() {
                    #[expect(clippy::cast_possible_truncation)]
                    let s = r.start as usize;
                    #[expect(clippy::cast_possible_truncation)]
                    let e = r.end as usize;
                    for &byte in &seg_bytes[s..e] {
                        out.append(byte != 0);
                    }
                }
            }
            DuckDbCompression::BitPacking => {
                let seg_bytes = blocks.segment_slice(seg)?;
                let mut tmp = Vec::with_capacity(sel_len);
                BitPackingDecoder::decode_u8(seg_bytes, seg_count, local_rows, true, &mut tmp)?;
                for b in tmp {
                    out.append(b != 0);
                }
            }
            DuckDbCompression::Rle => {
                let seg_bytes = blocks.segment_slice(seg)?;
                let mut tmp = Vec::with_capacity(sel_len);
                decode_rle(seg_bytes, seg_count, local_rows, 1, |b| b[0], &mut tmp)?;
                for b in tmp {
                    out.append(b != 0);
                }
            }
            other => vortex_bail!("Unsupported BOOL compression {other:?}"),
        }
        Ok(())
    }
}
