//! DuckDB `COMPRESSION_ALP` (`10`) and `COMPRESSION_ALPRD` (`11`) 1024-row vector decoders (`f32` & `f64`).

use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use scandal::kernel::RowSet;

use super::bitpack::{
    DuckDbFastPFor, emit_selected_from_group, read_u16_le_infallible, read_u32_le_infallible,
    read_u64_le_infallible,
};

const ALP_VECTOR_SIZE: usize = 1024;
const ALP_UNCOMPRESSED_SENTINEL: u8 = u8::MAX;
const ALPRD_UNCOMPRESSED_SENTINEL: u16 = u16::MAX;
const ALPRD_MAX_DICT_SIZE: usize = 8;

const FACT_ARR: [i64; 19] = [
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    1_000_000_000,
    10_000_000_000,
    100_000_000_000,
    1_000_000_000_000,
    10_000_000_000_000,
    100_000_000_000_000,
    1_000_000_000_000_000,
    10_000_000_000_000_000,
    100_000_000_000_000_000,
    1_000_000_000_000_000_000,
];

const FRAC_F32: [f32; 11] = [
    1.0,
    0.1,
    0.01,
    0.001,
    0.000_1,
    0.000_01,
    0.000_001,
    0.000_000_1,
    0.000_000_01,
    0.000_000_001,
    0.000_000_000_1,
];

const FRAC_F64: [f64; 21] = [
    1.0,
    0.1,
    0.01,
    0.001,
    0.000_1,
    0.000_01,
    0.000_001,
    0.000_000_1,
    0.000_000_01,
    0.000_000_001,
    0.000_000_000_1,
    0.000_000_000_01,
    0.000_000_000_001,
    0.000_000_000_000_1,
    0.000_000_000_000_01,
    0.000_000_000_000_001,
    0.000_000_000_000_000_1,
    0.000_000_000_000_000_01,
    0.000_000_000_000_000_001,
    0.000_000_000_000_000_000_1,
    0.000_000_000_000_000_000_01,
];

/// Decoder for DuckDB `COMPRESSION_ALP` and `COMPRESSION_ALPRD` segments (`f32` and `f64`).
pub struct AlpDecoder;

impl AlpDecoder {
    fn parse_reverse_offsets(
        seg_bytes: &[u8],
        data_start: usize,
        seg_count: usize,
    ) -> VortexResult<Vec<(usize, usize)>> {
        vortex_ensure!(seg_bytes.len() >= 4, "Truncated ALP/ALPRD header");
        let metadata_end = read_u32_le_infallible(seg_bytes, 0) as usize;
        vortex_ensure!(
            metadata_end >= data_start && metadata_end <= seg_bytes.len(),
            "ALP/ALPRD metadata_end {metadata_end} out of bounds (data_start={data_start}, len={})",
            seg_bytes.len()
        );
        let vec_count = seg_count.div_ceil(ALP_VECTOR_SIZE);
        let meta_bytes = vec_count
            .checked_mul(4)
            .ok_or_else(|| vortex_err!("ALP vector table byte overflow"))?;
        vortex_ensure!(
            metadata_end - data_start >= meta_bytes,
            "ALP/ALPRD metadata table overlaps header"
        );
        let meta_start = metadata_end - meta_bytes;
        let table = &seg_bytes[meta_start..metadata_end];

        let mut spans = Vec::with_capacity(vec_count);
        for v in 0..vec_count {
            let start = read_u32_le_infallible(table, (vec_count - 1 - v) * 4) as usize;
            let end = if v + 1 < vec_count {
                read_u32_le_infallible(table, (vec_count - 2 - v) * 4) as usize
            } else {
                meta_start
            };
            vortex_ensure!(
                start >= data_start && start <= end && end <= meta_start,
                "Invalid ALP/ALPRD vector span [{start}..{end})"
            );
            spans.push((start, end));
        }
        Ok(spans)
    }

    /// Decodes selected `f32` values from a `COMPRESSION_ALP` segment.
    pub fn decode_alp_f32(
        seg_bytes: &[u8],
        seg_count: usize,
        local_rows: &RowSet,
        out: &mut BufferMut<f32>,
    ) -> VortexResult<()> {
        let spans = Self::parse_reverse_offsets(seg_bytes, 4, seg_count)?;
        let mut unpacked = [0u64; ALP_VECTOR_SIZE];
        let mut decoded = [0.0f32; ALP_VECTOR_SIZE];

        for (v_idx, &(v_start, v_end)) in spans.iter().enumerate() {
            let row_base = v_idx * ALP_VECTOR_SIZE;
            let v_len = (seg_count - row_base).min(ALP_VECTOR_SIZE);
            let span = (row_base as u64)..((row_base + v_len) as u64);
            if !local_rows.overlaps_range(span.clone()) {
                continue;
            }
            let sub = local_rows.intersect(&RowSet::from_range(span));
            let buf = &seg_bytes[v_start..v_end];
            vortex_ensure!(!buf.is_empty(), "Empty ALP(f32) vector");
            let exp = buf[0];
            if exp == ALP_UNCOMPRESSED_SENTINEL {
                vortex_ensure!(buf.len() > v_len * 4, "Truncated uncompressed ALP(f32)");
                let (chunks, _) = buf[1..1 + v_len * 4].as_chunks::<4>();
                for (slot, &c) in decoded[..v_len].iter_mut().zip(chunks) {
                    *slot = f32::from_le_bytes(c);
                }
            } else {
                vortex_ensure!(
                    usize::from(exp) < FRAC_F32.len() && buf.len() >= 13,
                    "Invalid ALP(f32) vector header (exp={exp})"
                );
                let factor = usize::from(buf[1]);
                let exc_cnt = usize::from(read_u16_le_infallible(buf, 2));
                let frame = read_u64_le_infallible(buf, 4);
                let bw = buf[12];
                vortex_ensure!(
                    factor <= usize::from(exp) && exc_cnt <= v_len && bw <= 64,
                    "Corrupt ALP(f32) parameters"
                );
                let mut cursor = 13usize;
                if bw > 0 {
                    let bp_bytes = DuckDbFastPFor::required_size(v_len, bw)?;
                    vortex_ensure!(buf.len() >= cursor + bp_bytes, "Truncated ALP(f32) bitpack");
                    DuckDbFastPFor::unpack_u64(
                        &buf[cursor..cursor + bp_bytes],
                        v_len,
                        bw,
                        &mut unpacked[..v_len],
                    )?;
                    cursor += bp_bytes;
                } else {
                    unpacked[..v_len].fill(0);
                }
                #[expect(clippy::cast_precision_loss)]
                let fac_f32 = FACT_ARR[factor] as f32;
                let frac_f32 = FRAC_F32[usize::from(exp)];
                for i in 0..v_len {
                    let enc = i64::from_ne_bytes(unpacked[i].wrapping_add(frame).to_ne_bytes());
                    #[expect(clippy::cast_precision_loss)]
                    {
                        decoded[i] = (enc as f32) * fac_f32 * frac_f32;
                    }
                }
                if exc_cnt > 0 {
                    let need = exc_cnt * 4 + exc_cnt * 2;
                    vortex_ensure!(buf.len() >= cursor + need, "Truncated ALP(f32) exceptions");
                    let pos_base = cursor + exc_cnt * 4;
                    for i in 0..exc_cnt {
                        let exc_bits = read_u32_le_infallible(buf, cursor + i * 4);
                        let pos = usize::from(read_u16_le_infallible(buf, pos_base + i * 2));
                        vortex_ensure!(pos < v_len, "ALP(f32) exception position out of range");
                        decoded[pos] = f32::from_bits(exc_bits);
                    }
                }
            }
            emit_selected_from_group(&decoded[..v_len], row_base as u64, &sub, out);
        }
        Ok(())
    }

    /// Decodes selected `f64` values from a `COMPRESSION_ALP` segment.
    pub fn decode_alp_f64(
        seg_bytes: &[u8],
        seg_count: usize,
        local_rows: &RowSet,
        out: &mut BufferMut<f64>,
    ) -> VortexResult<()> {
        let spans = Self::parse_reverse_offsets(seg_bytes, 4, seg_count)?;
        let mut unpacked = [0u64; ALP_VECTOR_SIZE];
        let mut decoded = [0.0f64; ALP_VECTOR_SIZE];

        for (v_idx, &(v_start, v_end)) in spans.iter().enumerate() {
            let row_base = v_idx * ALP_VECTOR_SIZE;
            let v_len = (seg_count - row_base).min(ALP_VECTOR_SIZE);
            let span = (row_base as u64)..((row_base + v_len) as u64);
            if !local_rows.overlaps_range(span.clone()) {
                continue;
            }
            let sub = local_rows.intersect(&RowSet::from_range(span));
            let buf = &seg_bytes[v_start..v_end];
            vortex_ensure!(!buf.is_empty(), "Empty ALP(f64) vector");
            let exp = buf[0];
            if exp == ALP_UNCOMPRESSED_SENTINEL {
                vortex_ensure!(buf.len() > v_len * 8, "Truncated uncompressed ALP(f64)");
                let (chunks, _) = buf[1..1 + v_len * 8].as_chunks::<8>();
                for (slot, &c) in decoded[..v_len].iter_mut().zip(chunks) {
                    *slot = f64::from_le_bytes(c);
                }
            } else {
                vortex_ensure!(
                    usize::from(exp) <= 18 && buf.len() >= 13,
                    "Invalid ALP(f64) vector header (exp={exp})"
                );
                let factor = usize::from(buf[1]);
                let exc_cnt = usize::from(read_u16_le_infallible(buf, 2));
                let frame = read_u64_le_infallible(buf, 4);
                let bw = buf[12];
                vortex_ensure!(
                    factor <= usize::from(exp) && exc_cnt <= v_len && bw <= 64,
                    "Corrupt ALP(f64) parameters"
                );
                let mut cursor = 13usize;
                if bw > 0 {
                    let bp_bytes = DuckDbFastPFor::required_size(v_len, bw)?;
                    vortex_ensure!(buf.len() >= cursor + bp_bytes, "Truncated ALP(f64) bitpack");
                    DuckDbFastPFor::unpack_u64(
                        &buf[cursor..cursor + bp_bytes],
                        v_len,
                        bw,
                        &mut unpacked[..v_len],
                    )?;
                    cursor += bp_bytes;
                } else {
                    unpacked[..v_len].fill(0);
                }
                #[expect(clippy::cast_precision_loss)]
                let fac_f64 = FACT_ARR[factor] as f64;
                let frac_f64 = FRAC_F64[usize::from(exp)];
                for i in 0..v_len {
                    let enc = i64::from_ne_bytes(unpacked[i].wrapping_add(frame).to_ne_bytes());
                    #[expect(clippy::cast_precision_loss)]
                    {
                        decoded[i] = (enc as f64) * fac_f64 * frac_f64;
                    }
                }
                if exc_cnt > 0 {
                    let need = exc_cnt * 8 + exc_cnt * 2;
                    vortex_ensure!(buf.len() >= cursor + need, "Truncated ALP(f64) exceptions");
                    let pos_base = cursor + exc_cnt * 8;
                    for i in 0..exc_cnt {
                        let exc_bits = read_u64_le_infallible(buf, cursor + i * 8);
                        let pos = usize::from(read_u16_le_infallible(buf, pos_base + i * 2));
                        vortex_ensure!(pos < v_len, "ALP(f64) exception position out of range");
                        decoded[pos] = f64::from_bits(exc_bits);
                    }
                }
            }
            emit_selected_from_group(&decoded[..v_len], row_base as u64, &sub, out);
        }
        Ok(())
    }

    /// Decodes selected `f32` values from a `COMPRESSION_ALPRD` segment.
    pub fn decode_alprd_f32(
        seg_bytes: &[u8],
        seg_count: usize,
        local_rows: &RowSet,
        out: &mut BufferMut<f32>,
    ) -> VortexResult<()> {
        vortex_ensure!(seg_bytes.len() >= 7, "Truncated ALPRD(f32) header");
        let right_bw = seg_bytes[4];
        let left_bw = seg_bytes[5];
        let dict_cnt = usize::from(seg_bytes[6]);
        vortex_ensure!(
            right_bw < 32 && left_bw <= 3 && dict_cnt <= ALPRD_MAX_DICT_SIZE,
            "Invalid ALPRD(f32) header widths"
        );
        let data_start = 7 + dict_cnt * 2;
        vortex_ensure!(seg_bytes.len() >= data_start, "Truncated ALPRD(f32) dict");
        let mut left_dict = [0u16; ALPRD_MAX_DICT_SIZE];
        for (i, slot) in left_dict[..dict_cnt].iter_mut().enumerate() {
            *slot = read_u16_le_infallible(seg_bytes, 7 + i * 2);
        }
        let spans = Self::parse_reverse_offsets(seg_bytes, data_start, seg_count)?;

        let mut left_codes = [0u16; ALP_VECTOR_SIZE];
        let mut right_parts = [0u32; ALP_VECTOR_SIZE];
        let mut decoded = [0.0f32; ALP_VECTOR_SIZE];

        for (v_idx, &(v_start, v_end)) in spans.iter().enumerate() {
            let row_base = v_idx * ALP_VECTOR_SIZE;
            let v_len = (seg_count - row_base).min(ALP_VECTOR_SIZE);
            let span = (row_base as u64)..((row_base + v_len) as u64);
            if !local_rows.overlaps_range(span.clone()) {
                continue;
            }
            let sub = local_rows.intersect(&RowSet::from_range(span));
            let buf = &seg_bytes[v_start..v_end];
            vortex_ensure!(buf.len() >= 2, "Short ALPRD(f32) vector");
            let exc_raw = read_u16_le_infallible(buf, 0);
            if exc_raw == ALPRD_UNCOMPRESSED_SENTINEL {
                vortex_ensure!(buf.len() >= 2 + v_len * 4, "Truncated raw ALPRD(f32)");
                let (chunks, _) = buf[2..2 + v_len * 4].as_chunks::<4>();
                for (slot, &c) in decoded[..v_len].iter_mut().zip(chunks) {
                    *slot = f32::from_le_bytes(c);
                }
            } else {
                let exc_cnt = usize::from(exc_raw);
                vortex_ensure!(exc_cnt <= v_len, "ALPRD(f32) exc_cnt out of bounds");
                let left_bytes = DuckDbFastPFor::required_size(v_len, left_bw)?;
                let right_bytes = DuckDbFastPFor::required_size(v_len, right_bw)?;
                let mut cur = 2usize;
                vortex_ensure!(
                    buf.len() >= cur + left_bytes + right_bytes + exc_cnt * 4,
                    "Truncated ALPRD(f32) compressed vector"
                );
                DuckDbFastPFor::unpack_u16(
                    &buf[cur..cur + left_bytes],
                    v_len,
                    left_bw,
                    &mut left_codes[..v_len],
                )?;
                cur += left_bytes;
                DuckDbFastPFor::unpack_u32(
                    &buf[cur..cur + right_bytes],
                    v_len,
                    right_bw,
                    &mut right_parts[..v_len],
                )?;
                cur += right_bytes;
                for i in 0..v_len {
                    let l_idx = usize::from(left_codes[i]) & (ALPRD_MAX_DICT_SIZE - 1);
                    let bits = (u32::from(left_dict[l_idx]) << right_bw) | right_parts[i];
                    decoded[i] = f32::from_bits(bits);
                }
                if exc_cnt > 0 {
                    let pos_base = cur + exc_cnt * 2;
                    for i in 0..exc_cnt {
                        let exc = u32::from(read_u16_le_infallible(buf, cur + i * 2));
                        let pos = usize::from(read_u16_le_infallible(buf, pos_base + i * 2));
                        vortex_ensure!(pos < v_len, "ALPRD(f32) exception pos out of bounds");
                        decoded[pos] = f32::from_bits((exc << right_bw) | right_parts[pos]);
                    }
                }
            }
            emit_selected_from_group(&decoded[..v_len], row_base as u64, &sub, out);
        }
        Ok(())
    }

    /// Decodes selected `f64` values from a `COMPRESSION_ALPRD` segment.
    pub fn decode_alprd_f64(
        seg_bytes: &[u8],
        seg_count: usize,
        local_rows: &RowSet,
        out: &mut BufferMut<f64>,
    ) -> VortexResult<()> {
        vortex_ensure!(seg_bytes.len() >= 7, "Truncated ALPRD(f64) header");
        let right_bw = seg_bytes[4];
        let left_bw = seg_bytes[5];
        let dict_cnt = usize::from(seg_bytes[6]);
        vortex_ensure!(
            right_bw < 64 && left_bw <= 3 && dict_cnt <= ALPRD_MAX_DICT_SIZE,
            "Invalid ALPRD(f64) header widths"
        );
        let data_start = 7 + dict_cnt * 2;
        vortex_ensure!(seg_bytes.len() >= data_start, "Truncated ALPRD(f64) dict");
        let mut left_dict = [0u16; ALPRD_MAX_DICT_SIZE];
        for (i, slot) in left_dict[..dict_cnt].iter_mut().enumerate() {
            *slot = read_u16_le_infallible(seg_bytes, 7 + i * 2);
        }
        let spans = Self::parse_reverse_offsets(seg_bytes, data_start, seg_count)?;

        let mut left_codes = [0u16; ALP_VECTOR_SIZE];
        let mut right_parts = [0u64; ALP_VECTOR_SIZE];
        let mut decoded = [0.0f64; ALP_VECTOR_SIZE];

        for (v_idx, &(v_start, v_end)) in spans.iter().enumerate() {
            let row_base = v_idx * ALP_VECTOR_SIZE;
            let v_len = (seg_count - row_base).min(ALP_VECTOR_SIZE);
            let span = (row_base as u64)..((row_base + v_len) as u64);
            if !local_rows.overlaps_range(span.clone()) {
                continue;
            }
            let sub = local_rows.intersect(&RowSet::from_range(span));
            let buf = &seg_bytes[v_start..v_end];
            vortex_ensure!(buf.len() >= 2, "Short ALPRD(f64) vector");
            let exc_raw = read_u16_le_infallible(buf, 0);
            if exc_raw == ALPRD_UNCOMPRESSED_SENTINEL {
                vortex_ensure!(buf.len() >= 2 + v_len * 8, "Truncated raw ALPRD(f64)");
                let (chunks, _) = buf[2..2 + v_len * 8].as_chunks::<8>();
                for (slot, &c) in decoded[..v_len].iter_mut().zip(chunks) {
                    *slot = f64::from_le_bytes(c);
                }
            } else {
                let exc_cnt = usize::from(exc_raw);
                vortex_ensure!(exc_cnt <= v_len, "ALPRD(f64) exc_cnt out of bounds");
                let left_bytes = DuckDbFastPFor::required_size(v_len, left_bw)?;
                let right_bytes = DuckDbFastPFor::required_size(v_len, right_bw)?;
                let mut cur = 2usize;
                vortex_ensure!(
                    buf.len() >= cur + left_bytes + right_bytes + exc_cnt * 4,
                    "Truncated ALPRD(f64) compressed vector"
                );
                DuckDbFastPFor::unpack_u16(
                    &buf[cur..cur + left_bytes],
                    v_len,
                    left_bw,
                    &mut left_codes[..v_len],
                )?;
                cur += left_bytes;
                DuckDbFastPFor::unpack_u64(
                    &buf[cur..cur + right_bytes],
                    v_len,
                    right_bw,
                    &mut right_parts[..v_len],
                )?;
                cur += right_bytes;
                for i in 0..v_len {
                    let l_idx = usize::from(left_codes[i]) & (ALPRD_MAX_DICT_SIZE - 1);
                    let bits = (u64::from(left_dict[l_idx]) << right_bw) | right_parts[i];
                    decoded[i] = f64::from_bits(bits);
                }
                if exc_cnt > 0 {
                    let pos_base = cur + exc_cnt * 2;
                    for i in 0..exc_cnt {
                        let exc = u64::from(read_u16_le_infallible(buf, cur + i * 2));
                        let pos = usize::from(read_u16_le_infallible(buf, pos_base + i * 2));
                        vortex_ensure!(pos < v_len, "ALPRD(f64) exception pos out of bounds");
                        decoded[pos] = f64::from_bits((exc << right_bw) | right_parts[pos]);
                    }
                }
            }
            emit_selected_from_group(&decoded[..v_len], row_base as u64, &sub, out);
        }
        Ok(())
    }
}
