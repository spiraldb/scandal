//! Per-width segment collectors (`u8`/`u16`/`u32`/`u64`/`u128`/`f32`/`f64`/`DECIMAL`).

use scandal::kernel::RowSet;
use vortex_array::ArrayRef;
use vortex_array::IntoArray;
use vortex_array::arrays::ExtensionArray;
use vortex_array::builders::{ArrayBuilder, DecimalBuilder};
use vortex_array::dtype::{DType, DecimalDType, DecimalType};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::super::BlockPayloadMap;
use super::super::alp::AlpDecoder;
use super::super::bitpack::{
    BitPackingDecoder, read_u16_le_infallible, read_u32_le_infallible, read_u64_le_infallible,
    read_u128_le_infallible,
};
use super::super::validity::{DecodedValidity, shift_row_set_left};
use super::PrimitiveDecoder;
use crate::catalog::DuckDbSegmentDesc;
use crate::types::{DuckDbCompression, DuckDbStatValue, DuckDbType};

impl PrimitiveDecoder {
    pub(super) fn collect_u8(
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
        is_bool: bool,
    ) -> VortexResult<Vec<u8>> {
        let cap = usize::try_from(rows.len()).unwrap_or(0);
        let mut out = Vec::with_capacity(cap);
        for (seg, local) in overlapping_segments(data_segs, rows) {
            let n = usize::try_from(local.len()).unwrap_or(0);
            let seg_count = usize::try_from(seg.tuple_count)
                .map_err(|_| vortex_err!("u8 tuple_count overflow"))?;
            match seg.compression {
                DuckDbCompression::Empty | DuckDbCompression::Constant => {
                    let c = match seg.stats.min_val {
                        Some(DuckDbStatValue::U8(v)) => v,
                        Some(DuckDbStatValue::I8(v)) => v.to_ne_bytes()[0],
                        _ => 0,
                    };
                    out.resize(out.len() + n, c);
                }
                DuckDbCompression::Uncompressed => {
                    let b = blocks.segment_slice(seg)?;
                    vortex_ensure!(b.len() >= seg_count, "Truncated Uncompressed u8 segment");
                    for r in local.to_runs_vec() {
                        #[expect(clippy::cast_possible_truncation)]
                        out.extend_from_slice(&b[r.start as usize..r.end as usize]);
                    }
                }
                DuckDbCompression::BitPacking => {
                    let b = blocks.segment_slice(seg)?;
                    BitPackingDecoder::decode_u8(b, seg_count, &local, is_bool, &mut out)?;
                }
                DuckDbCompression::Rle => {
                    let b = blocks.segment_slice(seg)?;
                    decode_rle(b, seg_count, &local, 1, |s| s[0], &mut out)?;
                }
                other => vortex_bail!("Unsupported 1-byte compression {other:?}"),
            }
        }
        Ok(out)
    }

    pub(super) fn collect_u16(
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
    ) -> VortexResult<Vec<u16>> {
        let cap = usize::try_from(rows.len()).unwrap_or(0);
        let mut out = Vec::with_capacity(cap);
        for (seg, local) in overlapping_segments(data_segs, rows) {
            let n = usize::try_from(local.len()).unwrap_or(0);
            let seg_count = usize::try_from(seg.tuple_count)
                .map_err(|_| vortex_err!("u16 tuple_count overflow"))?;
            match seg.compression {
                DuckDbCompression::Empty | DuckDbCompression::Constant => {
                    let c = match seg.stats.min_val {
                        Some(DuckDbStatValue::U16(v)) => v,
                        Some(DuckDbStatValue::I16(v)) => u16::from_ne_bytes(v.to_ne_bytes()),
                        _ => 0,
                    };
                    out.resize(out.len() + n, c);
                }
                DuckDbCompression::Uncompressed => {
                    let b = blocks.segment_slice(seg)?;
                    vortex_ensure!(
                        b.len() >= seg_count * 2,
                        "Truncated Uncompressed u16 segment"
                    );
                    for r in local.to_runs_vec() {
                        #[expect(clippy::cast_possible_truncation)]
                        for idx in (r.start as usize)..(r.end as usize) {
                            out.push(read_u16_le_infallible(b, idx * 2));
                        }
                    }
                }
                DuckDbCompression::BitPacking => {
                    let b = blocks.segment_slice(seg)?;
                    BitPackingDecoder::decode_u16(b, seg_count, &local, &mut out)?;
                }
                DuckDbCompression::Rle => {
                    let b = blocks.segment_slice(seg)?;
                    decode_rle(
                        b,
                        seg_count,
                        &local,
                        2,
                        |s| read_u16_le_infallible(s, 0),
                        &mut out,
                    )?;
                }
                other => vortex_bail!("Unsupported 2-byte compression {other:?}"),
            }
        }
        Ok(out)
    }

    pub(super) fn collect_u32(
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
    ) -> VortexResult<Vec<u32>> {
        let cap = usize::try_from(rows.len()).unwrap_or(0);
        let mut out = Vec::with_capacity(cap);
        for (seg, local) in overlapping_segments(data_segs, rows) {
            let n = usize::try_from(local.len()).unwrap_or(0);
            let seg_count = usize::try_from(seg.tuple_count)
                .map_err(|_| vortex_err!("u32 tuple_count overflow"))?;
            match seg.compression {
                DuckDbCompression::Empty | DuckDbCompression::Constant => {
                    let c = match seg.stats.min_val {
                        Some(DuckDbStatValue::U32(v)) => v,
                        Some(DuckDbStatValue::I32(v)) => u32::from_ne_bytes(v.to_ne_bytes()),
                        _ => 0,
                    };
                    out.resize(out.len() + n, c);
                }
                DuckDbCompression::Uncompressed => {
                    let b = blocks.segment_slice(seg)?;
                    vortex_ensure!(
                        b.len() >= seg_count * 4,
                        "Truncated Uncompressed u32 segment"
                    );
                    for r in local.to_runs_vec() {
                        #[expect(clippy::cast_possible_truncation)]
                        for idx in (r.start as usize)..(r.end as usize) {
                            out.push(read_u32_le_infallible(b, idx * 4));
                        }
                    }
                }
                DuckDbCompression::BitPacking => {
                    let b = blocks.segment_slice(seg)?;
                    BitPackingDecoder::decode_u32(b, seg_count, &local, &mut out)?;
                }
                DuckDbCompression::Rle => {
                    let b = blocks.segment_slice(seg)?;
                    decode_rle(
                        b,
                        seg_count,
                        &local,
                        4,
                        |s| read_u32_le_infallible(s, 0),
                        &mut out,
                    )?;
                }
                other => vortex_bail!("Unsupported 4-byte integer compression {other:?}"),
            }
        }
        Ok(out)
    }

    pub(super) fn collect_u64(
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
    ) -> VortexResult<Vec<u64>> {
        let cap = usize::try_from(rows.len()).unwrap_or(0);
        let mut out = Vec::with_capacity(cap);
        for (seg, local) in overlapping_segments(data_segs, rows) {
            let n = usize::try_from(local.len()).unwrap_or(0);
            let seg_count = usize::try_from(seg.tuple_count)
                .map_err(|_| vortex_err!("u64 tuple_count overflow"))?;
            match seg.compression {
                DuckDbCompression::Empty | DuckDbCompression::Constant => {
                    let c = match seg.stats.min_val {
                        Some(DuckDbStatValue::U64(v)) => v,
                        Some(DuckDbStatValue::I64(v)) => u64::from_ne_bytes(v.to_ne_bytes()),
                        _ => 0,
                    };
                    out.resize(out.len() + n, c);
                }
                DuckDbCompression::Uncompressed => {
                    let b = blocks.segment_slice(seg)?;
                    vortex_ensure!(
                        b.len() >= seg_count * 8,
                        "Truncated Uncompressed u64 segment"
                    );
                    for r in local.to_runs_vec() {
                        #[expect(clippy::cast_possible_truncation)]
                        for idx in (r.start as usize)..(r.end as usize) {
                            out.push(read_u64_le_infallible(b, idx * 8));
                        }
                    }
                }
                DuckDbCompression::BitPacking => {
                    let b = blocks.segment_slice(seg)?;
                    BitPackingDecoder::decode_u64(b, seg_count, &local, &mut out)?;
                }
                DuckDbCompression::Rle => {
                    let b = blocks.segment_slice(seg)?;
                    decode_rle(
                        b,
                        seg_count,
                        &local,
                        8,
                        |s| read_u64_le_infallible(s, 0),
                        &mut out,
                    )?;
                }
                other => vortex_bail!("Unsupported 8-byte integer compression {other:?}"),
            }
        }
        Ok(out)
    }

    pub(crate) fn collect_u128(
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
    ) -> VortexResult<Vec<u128>> {
        let cap = usize::try_from(rows.len()).unwrap_or(0);
        let mut out = Vec::with_capacity(cap);
        for (seg, local) in overlapping_segments(data_segs, rows) {
            let n = usize::try_from(local.len()).unwrap_or(0);
            let seg_count = usize::try_from(seg.tuple_count)
                .map_err(|_| vortex_err!("u128 tuple_count overflow"))?;
            match seg.compression {
                DuckDbCompression::Empty | DuckDbCompression::Constant => {
                    let c = match seg.stats.min_val {
                        Some(DuckDbStatValue::U128(v)) => v,
                        Some(DuckDbStatValue::I128(v)) => u128::from_ne_bytes(v.to_ne_bytes()),
                        _ => 0,
                    };
                    out.resize(out.len() + n, c);
                }
                DuckDbCompression::Uncompressed => {
                    let b = blocks.segment_slice(seg)?;
                    vortex_ensure!(
                        b.len() >= seg_count * 16,
                        "Truncated Uncompressed u128 segment"
                    );
                    for r in local.to_runs_vec() {
                        #[expect(clippy::cast_possible_truncation)]
                        for idx in (r.start as usize)..(r.end as usize) {
                            out.push(read_u128_le_infallible(b, idx * 16));
                        }
                    }
                }
                DuckDbCompression::BitPacking => {
                    let b = blocks.segment_slice(seg)?;
                    BitPackingDecoder::decode_u128(b, seg_count, &local, &mut out)?;
                }
                DuckDbCompression::Rle => {
                    let b = blocks.segment_slice(seg)?;
                    decode_rle(
                        b,
                        seg_count,
                        &local,
                        16,
                        |s| read_u128_le_infallible(s, 0),
                        &mut out,
                    )?;
                }
                other => vortex_bail!("Unsupported 16-byte integer compression {other:?}"),
            }
        }
        Ok(out)
    }

    pub(super) fn collect_f32(
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
    ) -> VortexResult<Vec<f32>> {
        let cap = usize::try_from(rows.len()).unwrap_or(0);
        let mut out = Vec::with_capacity(cap);
        for (seg, local) in overlapping_segments(data_segs, rows) {
            let n = usize::try_from(local.len()).unwrap_or(0);
            let seg_count = usize::try_from(seg.tuple_count)
                .map_err(|_| vortex_err!("f32 tuple_count overflow"))?;
            match seg.compression {
                DuckDbCompression::Empty | DuckDbCompression::Constant => {
                    let c = match seg.stats.min_val {
                        Some(DuckDbStatValue::F32(v)) => v,
                        _ => 0.0,
                    };
                    out.resize(out.len() + n, c);
                }
                DuckDbCompression::Uncompressed => {
                    let b = blocks.segment_slice(seg)?;
                    vortex_ensure!(
                        b.len() >= seg_count * 4,
                        "Truncated Uncompressed f32 segment"
                    );
                    for r in local.to_runs_vec() {
                        #[expect(clippy::cast_possible_truncation)]
                        for idx in (r.start as usize)..(r.end as usize) {
                            out.push(f32::from_bits(read_u32_le_infallible(b, idx * 4)));
                        }
                    }
                }
                DuckDbCompression::Rle => {
                    let b = blocks.segment_slice(seg)?;
                    decode_rle(
                        b,
                        seg_count,
                        &local,
                        4,
                        |s| f32::from_bits(read_u32_le_infallible(s, 0)),
                        &mut out,
                    )?;
                }
                DuckDbCompression::Alp => {
                    let b = blocks.segment_slice(seg)?;
                    AlpDecoder::decode_alp_f32(b, seg_count, &local, &mut out)?;
                }
                DuckDbCompression::AlpRd => {
                    let b = blocks.segment_slice(seg)?;
                    AlpDecoder::decode_alprd_f32(b, seg_count, &local, &mut out)?;
                }
                other => vortex_bail!("Unsupported FLOAT compression {other:?}"),
            }
        }
        Ok(out)
    }

    pub(super) fn collect_f64(
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
    ) -> VortexResult<Vec<f64>> {
        let cap = usize::try_from(rows.len()).unwrap_or(0);
        let mut out = Vec::with_capacity(cap);
        for (seg, local) in overlapping_segments(data_segs, rows) {
            let n = usize::try_from(local.len()).unwrap_or(0);
            let seg_count = usize::try_from(seg.tuple_count)
                .map_err(|_| vortex_err!("f64 tuple_count overflow"))?;
            match seg.compression {
                DuckDbCompression::Empty | DuckDbCompression::Constant => {
                    let c = match seg.stats.min_val {
                        Some(DuckDbStatValue::F64(v)) => v,
                        _ => 0.0,
                    };
                    out.resize(out.len() + n, c);
                }
                DuckDbCompression::Uncompressed => {
                    let b = blocks.segment_slice(seg)?;
                    vortex_ensure!(
                        b.len() >= seg_count * 8,
                        "Truncated Uncompressed f64 segment"
                    );
                    for r in local.to_runs_vec() {
                        #[expect(clippy::cast_possible_truncation)]
                        for idx in (r.start as usize)..(r.end as usize) {
                            out.push(f64::from_bits(read_u64_le_infallible(b, idx * 8)));
                        }
                    }
                }
                DuckDbCompression::Rle => {
                    let b = blocks.segment_slice(seg)?;
                    decode_rle(
                        b,
                        seg_count,
                        &local,
                        8,
                        |s| f64::from_bits(read_u64_le_infallible(s, 0)),
                        &mut out,
                    )?;
                }
                DuckDbCompression::Alp => {
                    let b = blocks.segment_slice(seg)?;
                    AlpDecoder::decode_alp_f64(b, seg_count, &local, &mut out)?;
                }
                DuckDbCompression::AlpRd => {
                    let b = blocks.segment_slice(seg)?;
                    AlpDecoder::decode_alprd_f64(b, seg_count, &local, &mut out)?;
                }
                other => vortex_bail!("Unsupported DOUBLE compression {other:?}"),
            }
        }
        Ok(out)
    }

    pub(super) fn decode_decimal_column(
        duck_width: u8,
        dec_dt: DecimalDType,
        nullability: vortex_array::dtype::Nullability,
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
        validity: &DecodedValidity,
    ) -> VortexResult<ArrayRef> {
        let phys_bytes = DuckDbType::decimal_physical_bytes(duck_width);
        let vals_i128: Vec<i128> = match phys_bytes {
            2 => Self::collect_u16(data_segs, blocks, rows)?
                .into_iter()
                .map(|v| i128::from(i16::from_ne_bytes(v.to_ne_bytes())))
                .collect(),
            4 => Self::collect_u32(data_segs, blocks, rows)?
                .into_iter()
                .map(|v| i128::from(i32::from_ne_bytes(v.to_ne_bytes())))
                .collect(),
            8 => Self::collect_u64(data_segs, blocks, rows)?
                .into_iter()
                .map(|v| i128::from(i64::from_ne_bytes(v.to_ne_bytes())))
                .collect(),
            _ => Self::collect_u128(data_segs, blocks, rows)?
                .into_iter()
                .map(|v| i128::from_ne_bytes(v.to_ne_bytes()))
                .collect(),
        };

        let mut builder = DecimalBuilder::with_capacity_in(
            vals_i128.len(),
            dec_dt,
            nullability,
            BufferAllocatorRef::static_ref(),
        );
        match dec_dt.canonical_values_type() {
            DecimalType::I8 => {
                for (i, v) in vals_i128.into_iter().enumerate() {
                    if validity.is_valid(i) {
                        builder.append_value(
                            i8::try_from(v)
                                .map_err(|_| vortex_err!("DECIMAL value {v} overflows i8"))?,
                        );
                    } else {
                        builder.append_null();
                    }
                }
            }
            DecimalType::I16 => {
                for (i, v) in vals_i128.into_iter().enumerate() {
                    if validity.is_valid(i) {
                        builder.append_value(
                            i16::try_from(v)
                                .map_err(|_| vortex_err!("DECIMAL value {v} overflows i16"))?,
                        );
                    } else {
                        builder.append_null();
                    }
                }
            }
            DecimalType::I32 => {
                for (i, v) in vals_i128.into_iter().enumerate() {
                    if validity.is_valid(i) {
                        builder.append_value(
                            i32::try_from(v)
                                .map_err(|_| vortex_err!("DECIMAL value {v} overflows i32"))?,
                        );
                    } else {
                        builder.append_null();
                    }
                }
            }
            DecimalType::I64 => {
                for (i, v) in vals_i128.into_iter().enumerate() {
                    if validity.is_valid(i) {
                        builder.append_value(
                            i64::try_from(v)
                                .map_err(|_| vortex_err!("DECIMAL value {v} overflows i64"))?,
                        );
                    } else {
                        builder.append_null();
                    }
                }
            }
            DecimalType::I128 => {
                for (i, v) in vals_i128.into_iter().enumerate() {
                    if validity.is_valid(i) {
                        builder.append_value(v);
                    } else {
                        builder.append_null();
                    }
                }
            }
            DecimalType::I256 => {
                vortex_bail!("DuckDB DECIMAL precision > 38 is not supported")
            }
        }
        Ok(builder.finish_into_decimal().into_array())
    }
}

pub(crate) fn overlapping_segments<'a>(
    segs: &'a [DuckDbSegmentDesc],
    rows: &RowSet,
) -> Vec<(&'a DuckDbSegmentDesc, RowSet)> {
    let mut out = Vec::new();
    for seg in segs {
        let end = seg.row_start.saturating_add(seg.tuple_count);
        let overlap = rows.intersect(&RowSet::from_range(seg.row_start..end));
        if !overlap.is_empty() {
            out.push((seg, shift_row_set_left(&overlap, seg.row_start)));
        }
    }
    out
}

pub(super) fn wrap_extension_if_needed(
    target_dtype: &DType,
    storage: ArrayRef,
) -> VortexResult<ArrayRef> {
    match target_dtype {
        DType::Extension(ext) => Ok(ExtensionArray::try_new(ext.clone(), storage)?.into_array()),
        _ => Ok(storage),
    }
}

pub(super) fn decode_rle<T: Copy>(
    seg_bytes: &[u8],
    seg_count: usize,
    local_rows: &RowSet,
    elem_bytes: usize,
    read_elem: impl Fn(&[u8]) -> T,
    out: &mut Vec<T>,
) -> VortexResult<()> {
    vortex_ensure!(seg_bytes.len() >= 8, "Truncated RLE segment header");
    let count_offset = usize::try_from(read_u64_le_infallible(seg_bytes, 0))
        .map_err(|_| vortex_err!("RLE count_offset overflow"))?;
    vortex_ensure!(
        (8..=seg_bytes.len()).contains(&count_offset),
        "RLE count_offset {count_offset} out of bounds {}",
        seg_bytes.len()
    );
    let values_area = &seg_bytes[8..count_offset];
    let counts_area = &seg_bytes[count_offset..];
    let max_runs = (values_area.len() / elem_bytes).min(counts_area.len() / 2);

    let target_runs = local_rows.to_runs_vec();
    if target_runs.is_empty() {
        return Ok(());
    }
    let mut t_idx = 0usize;
    let mut rle_idx = 0usize;
    let mut cur_row = 0u64;

    while rle_idx < max_runs && t_idx < target_runs.len() && cur_row < (seg_count as u64) {
        let run_len = u64::from(read_u16_le_infallible(counts_area, rle_idx * 2));
        let run_end = cur_row.saturating_add(run_len).min(seg_count as u64);
        let val = read_elem(&values_area[rle_idx * elem_bytes..(rle_idx + 1) * elem_bytes]);

        while t_idx < target_runs.len() && target_runs[t_idx].start < run_end {
            let ov_s = target_runs[t_idx].start.max(cur_row);
            let ov_e = target_runs[t_idx].end.min(run_end);
            if ov_s < ov_e {
                #[expect(clippy::cast_possible_truncation)]
                let repeat = (ov_e - ov_s) as usize;
                out.resize(out.len() + repeat, val);
            }
            if target_runs[t_idx].end <= run_end {
                t_idx += 1;
            } else {
                break;
            }
        }

        cur_row = run_end;
        rle_idx += 1;
    }

    vortex_ensure!(
        t_idx >= target_runs.len(),
        "RLE segment ended at row {cur_row} before satisfying requested rows"
    );
    Ok(())
}
