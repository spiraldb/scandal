//! Fixed-width DuckDB segment decoders (`Constant`, `Uncompressed`, `RLE`, `BitPacking`, `Roaring`, `ALP`, `ALPRD`)
//! producing Vortex `BoolArray`, `PrimitiveArray`, `DecimalArray`, and `ExtensionArray`.

use vortex_array::arrays::{BoolArray, DecimalArray, PrimitiveArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, DecimalType};
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BitBufferMut, Buffer};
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
                let signed = Buffer::<i8>::from_byte_buffer(Buffer::from(raw).into_byte_buffer());
                Ok(PrimitiveArray::new(signed, vx_val).into_array())
            }
            DuckDbType::UTinyInt => {
                let raw = Self::collect_u8(data_segs, blocks, rows, false)?;
                Ok(PrimitiveArray::new(Buffer::from(raw), vx_val).into_array())
            }
            DuckDbType::SmallInt => {
                let raw = Self::collect_u16(data_segs, blocks, rows)?;
                let signed = Buffer::<i16>::from_byte_buffer(Buffer::from(raw).into_byte_buffer());
                Ok(PrimitiveArray::new(signed, vx_val).into_array())
            }
            DuckDbType::USmallInt => {
                let raw = Self::collect_u16(data_segs, blocks, rows)?;
                Ok(PrimitiveArray::new(Buffer::from(raw), vx_val).into_array())
            }
            DuckDbType::Integer | DuckDbType::Date => {
                let raw = Self::collect_u32(data_segs, blocks, rows)?;
                let signed = Buffer::<i32>::from_byte_buffer(Buffer::from(raw).into_byte_buffer());
                let prim = PrimitiveArray::new(signed, vx_val).into_array();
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
                let signed = Buffer::<i64>::from_byte_buffer(Buffer::from(raw).into_byte_buffer());
                let prim = PrimitiveArray::new(signed, vx_val).into_array();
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
                vortex_ensure!(
                    vx_val.nullability() == nullability,
                    "HUGEINT validity nullability {:?} does not match dtype {nullability:?}",
                    vx_val.nullability()
                );
                let raw = Self::collect_u128(data_segs, blocks, rows)?;
                let handle = BufferHandle::new_host(Buffer::from(raw).into_byte_buffer());
                Ok(DecimalArray::try_new_handle_from_trusted_values(
                    handle,
                    DecimalType::I128,
                    dec_dt,
                    vx_val,
                )?
                .into_array())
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

#[cfg(test)]
mod tests {
    use vortex_array::VortexSessionExecute;
    use vortex_array::arrays::decimal::DecimalArrayExt;
    use vortex_array::dtype::Nullability;
    use vortex_buffer::{BitBuffer, ByteBuffer};

    use super::*;
    use crate::DuckDbSession;
    use crate::deser::DataBlockPointer;
    use crate::types::DuckDbStats;

    fn make_uncomp_seg(
        block_id: i64,
        offset: u32,
        tuple_count: u64,
        byte_size: u32,
    ) -> DuckDbSegmentDesc {
        DuckDbSegmentDesc {
            row_start: 0,
            tuple_count,
            block: DataBlockPointer { block_id, offset },
            compression: DuckDbCompression::Uncompressed,
            stats: DuckDbStats {
                has_null: true,
                has_no_null: true,
                distinct_count: 0,
                min_val: None,
                max_val: None,
                min_is_exact: false,
                max_is_exact: false,
                max_string_length: None,
            },
            overflow_blocks: vec![],
            byte_size: Some(byte_size),
        }
    }

    #[test]
    fn zero_copy_decimal_and_unaligned_le_primitive_decode() -> VortexResult<()> {
        let mut ctx = DuckDbSession::new().create_execution_ctx();
        let rows = RowSet::from_ranges([0..2, 3..5]);
        let validity = DecodedValidity::Bitmap(BitBuffer::from_iter([true, false, true, true]));

        // Precision 2 (i16 -> i8 narrowing) at unaligned block offset 3.
        let p2_vals: [i16; 5] = [-99, 999, 12, 0, 42]; // row 1 is null (999 ignored)
        let mut p2_bytes = vec![0xFFu8; 3];
        for v in p2_vals {
            p2_bytes.extend_from_slice(&v.to_le_bytes());
        }
        let mut blocks = BlockPayloadMap::default();
        blocks.insert(1, ByteBuffer::from(p2_bytes));
        let col_p2 = DuckDbColumnDef {
            name: "d2".into(),
            duckdb_type: DuckDbType::Decimal { width: 2, scale: 1 },
            nullable: true,
            vortex_dtype: DuckDbType::Decimal { width: 2, scale: 1 }
                .to_vortex_dtype(Nullability::Nullable)?,
        };
        let arr_p2 = PrimitiveDecoder::decode_fixed_column(
            &col_p2,
            &[make_uncomp_seg(1, 3, 5, 10)],
            &blocks,
            &rows,
            &validity,
        )?
        .execute::<DecimalArray>(&mut ctx)?;
        assert_eq!(arr_p2.buffer::<i8>().as_slice(), &[-99i8, 0, 0, 42]);

        // Precision 4 (i16), 9 (i32), 18 (i64), 38 (i128) zero-copy paths at unaligned offset 3.
        let p4_vals: [i16; 5] = [-1234, 0, 77, 4567, -9999];
        let mut p4_bytes = vec![0u8; 3];
        p4_vals
            .iter()
            .for_each(|v| p4_bytes.extend_from_slice(&v.to_le_bytes()));
        blocks.insert(2, ByteBuffer::from(p4_bytes));
        let col_p4 = DuckDbColumnDef {
            name: "d4".into(),
            duckdb_type: DuckDbType::Decimal { width: 4, scale: 2 },
            nullable: true,
            vortex_dtype: DuckDbType::Decimal { width: 4, scale: 2 }
                .to_vortex_dtype(Nullability::Nullable)?,
        };
        let arr_p4 = PrimitiveDecoder::decode_fixed_column(
            &col_p4,
            &[make_uncomp_seg(2, 3, 5, 10)],
            &blocks,
            &rows,
            &validity,
        )?
        .execute::<DecimalArray>(&mut ctx)?;
        assert_eq!(
            arr_p4.buffer::<i16>().as_slice(),
            &[-1234i16, 0, 4567, -9999]
        );

        let p9_vals: [i32; 5] = [-123_456_789, 0, 1, 987_654_321, -42];
        let mut p9_bytes = vec![0u8; 3];
        p9_vals
            .iter()
            .for_each(|v| p9_bytes.extend_from_slice(&v.to_le_bytes()));
        blocks.insert(3, ByteBuffer::from(p9_bytes));
        let col_p9 = DuckDbColumnDef {
            name: "d9".into(),
            duckdb_type: DuckDbType::Decimal { width: 9, scale: 2 },
            nullable: false,
            vortex_dtype: DuckDbType::Decimal { width: 9, scale: 2 }
                .to_vortex_dtype(Nullability::NonNullable)?,
        };
        let arr_p9 = PrimitiveDecoder::decode_fixed_column(
            &col_p9,
            &[make_uncomp_seg(3, 3, 5, 20)],
            &blocks,
            &rows,
            &DecodedValidity::NonNullable,
        )?
        .execute::<DecimalArray>(&mut ctx)?;
        assert_eq!(
            arr_p9.buffer::<i32>().as_slice(),
            &[-123_456_789i32, 0, 987_654_321, -42]
        );

        let p18_vals: [i64; 5] = [-1_000_000_000_000, 0, 7, 999_999_999_999_999, -1];
        let mut p18_bytes = vec![0u8; 3];
        p18_vals
            .iter()
            .for_each(|v| p18_bytes.extend_from_slice(&v.to_le_bytes()));
        blocks.insert(4, ByteBuffer::from(p18_bytes));
        let col_p18 = DuckDbColumnDef {
            name: "d18".into(),
            duckdb_type: DuckDbType::Decimal {
                width: 18,
                scale: 4,
            },
            nullable: false,
            vortex_dtype: DuckDbType::Decimal {
                width: 18,
                scale: 4,
            }
            .to_vortex_dtype(Nullability::NonNullable)?,
        };
        let arr_p18 = PrimitiveDecoder::decode_fixed_column(
            &col_p18,
            &[make_uncomp_seg(4, 3, 5, 40)],
            &blocks,
            &rows,
            &DecodedValidity::NonNullable,
        )?
        .execute::<DecimalArray>(&mut ctx)?;
        assert_eq!(
            arr_p18.buffer::<i64>().as_slice(),
            &[-1_000_000_000_000i64, 0, 999_999_999_999_999, -1]
        );

        let p38_vals: [i128; 5] = [-10i128.pow(30), 0, 5, 10i128.pow(35), -9];
        let mut p38_bytes = vec![0u8; 3];
        p38_vals
            .iter()
            .for_each(|v| p38_bytes.extend_from_slice(&v.to_le_bytes()));
        blocks.insert(5, ByteBuffer::from(p38_bytes));
        let col_p38 = DuckDbColumnDef {
            name: "d38".into(),
            duckdb_type: DuckDbType::Decimal {
                width: 38,
                scale: 6,
            },
            nullable: false,
            vortex_dtype: DuckDbType::Decimal {
                width: 38,
                scale: 6,
            }
            .to_vortex_dtype(Nullability::NonNullable)?,
        };
        let arr_p38 = PrimitiveDecoder::decode_fixed_column(
            &col_p38,
            &[make_uncomp_seg(5, 3, 5, 80)],
            &blocks,
            &rows,
            &DecodedValidity::NonNullable,
        )?
        .execute::<DecimalArray>(&mut ctx)?;
        assert_eq!(
            arr_p38.buffer::<i128>().as_slice(),
            &[-10i128.pow(30), 0, 10i128.pow(35), -9]
        );

        // Unaligned f64 uncompressed bulk copy.
        let f64_vals: [f64; 5] = [-1.5, 2.25, 3.0, 4.75, -0.125];
        let mut f64_bytes = vec![0u8; 3];
        f64_vals
            .iter()
            .for_each(|v| f64_bytes.extend_from_slice(&v.to_le_bytes()));
        blocks.insert(6, ByteBuffer::from(f64_bytes));
        let col_f64 = DuckDbColumnDef {
            name: "f".into(),
            duckdb_type: DuckDbType::Double,
            nullable: false,
            vortex_dtype: DuckDbType::Double.to_vortex_dtype(Nullability::NonNullable)?,
        };
        let arr_f64 = PrimitiveDecoder::decode_fixed_column(
            &col_f64,
            &[make_uncomp_seg(6, 3, 5, 40)],
            &blocks,
            &rows,
            &DecodedValidity::NonNullable,
        )?
        .execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(arr_f64.as_slice::<f64>(), &[-1.5, 2.25, 4.75, -0.125]);
        Ok(())
    }
}
