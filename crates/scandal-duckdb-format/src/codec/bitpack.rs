//! DuckDB `FastPFor` (`BitpackingPrimitives`) 32-value unpackers and `COMPRESSION_BITPACKING` (`6`) segment decoder.

use std::ops::Range;

use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::kernel::RowSet;

const GROUP_SIZE: usize = 32;
const METADATA_GROUP_SIZE: usize = 2048;

/// DuckDB `BitPackingMode` (`duckdb/storage/compression/bitpacking.hpp`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum BitPackingMode {
    Constant,
    ConstantDelta,
    DeltaFor,
    For,
}

impl BitPackingMode {
    fn from_u8(raw: u8) -> VortexResult<Self> {
        Ok(match raw {
            2 => Self::Constant,
            3 => Self::ConstantDelta,
            4 => Self::DeltaFor,
            5 => Self::For,
            other => vortex_bail!("Unknown DuckDB BitPackingMode {other}"),
        })
    }
}

/// Pure-Rust implementation of DuckDB's `BitpackingPrimitives` (`fastpforlib` + `HugeIntPacker`).
pub struct DuckDbFastPFor;

impl DuckDbFastPFor {
    /// Rounds `count` up to a multiple of `32` (`BITPACKING_ALGORITHM_GROUP_SIZE`).
    #[inline]
    #[must_use]
    pub const fn round_up_group(count: usize) -> usize {
        let rem = count % GROUP_SIZE;
        if rem == 0 {
            count
        } else {
            count + (GROUP_SIZE - rem)
        }
    }

    /// Computes `BitpackingPrimitives::GetRequiredSize(count, width)`.
    #[inline]
    pub fn required_size(count: usize, width: u8) -> VortexResult<usize> {
        let rounded = Self::round_up_group(count);
        rounded
            .checked_mul(usize::from(width))
            .map(|bits| bits / 8)
            .ok_or_else(|| vortex_err!("Bitpacking required_size overflow"))
    }

    /// Computes `BitpackingPrimitives::MinimumBitWidth<u32, false>(max_val)`.
    #[inline]
    #[must_use]
    #[expect(clippy::cast_possible_truncation)]
    pub const fn minimum_bit_width_u32(max_val: u32) -> u8 {
        if max_val == 0 {
            return 0;
        }
        let raw = (32 - max_val.leading_zeros()) as u8;
        if raw + 4 > 32 { 32 } else { raw }
    }

    /// Unpacks `count` `u8` values (`4 x 8` quarters per 32-value group) into `out[..count]`.
    pub fn unpack_u8(src: &[u8], count: usize, width: u8, out: &mut [u8]) -> VortexResult<()> {
        vortex_ensure!(width <= 8, "Invalid u8 bitpacking width {width}");
        vortex_ensure!(out.len() >= count, "unpack_u8 output buffer too small");
        if count == 0 {
            return Ok(());
        }
        if width == 0 {
            out[..count].fill(0);
            return Ok(());
        }
        let req = Self::required_size(count, width)?;
        vortex_ensure!(
            src.len() >= req,
            "Truncated u8 bitpack buffer: need {req}, have {}",
            src.len()
        );

        let w = usize::from(width);
        let mask: u16 = (1u16 << width) - 1;
        let groups = Self::round_up_group(count) / GROUP_SIZE;
        let mut tmp = [0u8; GROUP_SIZE];

        for g in 0..groups {
            let group_src = &src[g * (w * 4)..(g + 1) * (w * 4)];
            for q in 0..4 {
                let q_src = &group_src[q * w..(q + 1) * w];
                let mut bit_pos = 0usize;
                for k in 0..8 {
                    let byte_idx = bit_pos / 8;
                    let shift = bit_pos % 8;
                    let lo = u16::from(q_src[byte_idx]);
                    let hi = if byte_idx + 1 < w {
                        u16::from(q_src[byte_idx + 1]) << 8
                    } else {
                        0
                    };
                    #[expect(clippy::cast_possible_truncation)]
                    {
                        tmp[q * 8 + k] = (((lo | hi) >> shift) & mask) as u8;
                    }
                    bit_pos += w;
                }
            }
            let dst_start = g * GROUP_SIZE;
            let copy_n = (count - dst_start).min(GROUP_SIZE);
            out[dst_start..dst_start + copy_n].copy_from_slice(&tmp[..copy_n]);
        }
        Ok(())
    }

    /// Unpacks `count` `u16` values (`2 x 16` halves over `u16` LE words per 32-value group) into `out[..count]`.
    pub fn unpack_u16(src: &[u8], count: usize, width: u8, out: &mut [u16]) -> VortexResult<()> {
        vortex_ensure!(width <= 16, "Invalid u16 bitpacking width {width}");
        vortex_ensure!(out.len() >= count, "unpack_u16 output buffer too small");
        if count == 0 {
            return Ok(());
        }
        if width == 0 {
            out[..count].fill(0);
            return Ok(());
        }
        let req = Self::required_size(count, width)?;
        vortex_ensure!(
            src.len() >= req,
            "Truncated u16 bitpack buffer: need {req}, have {}",
            src.len()
        );

        let w = usize::from(width);
        let mask: u32 = (1u32 << width) - 1;
        let groups = Self::round_up_group(count) / GROUP_SIZE;
        let mut tmp = [0u16; GROUP_SIZE];

        for g in 0..groups {
            let group_src = &src[g * (w * 4)..(g + 1) * (w * 4)];
            for h in 0..2 {
                let h_src = &group_src[h * (w * 2)..(h + 1) * (w * 2)];
                let mut bit_pos = 0usize;
                for k in 0..16 {
                    let word_idx = bit_pos / 16;
                    let shift = bit_pos % 16;
                    let lo = u32::from(read_u16_le_infallible(h_src, word_idx * 2));
                    let hi = if shift + w > 16 && word_idx + 1 < w {
                        u32::from(read_u16_le_infallible(h_src, (word_idx + 1) * 2)) << 16
                    } else {
                        0
                    };
                    #[expect(clippy::cast_possible_truncation)]
                    {
                        tmp[h * 16 + k] = (((lo | hi) >> shift) & mask) as u16;
                    }
                    bit_pos += w;
                }
            }
            let dst_start = g * GROUP_SIZE;
            let copy_n = (count - dst_start).min(GROUP_SIZE);
            out[dst_start..dst_start + copy_n].copy_from_slice(&tmp[..copy_n]);
        }
        Ok(())
    }

    /// Unpacks `count` `u32` values (`32` values over `u32` LE words per group) into `out[..count]`.
    pub fn unpack_u32(src: &[u8], count: usize, width: u8, out: &mut [u32]) -> VortexResult<()> {
        vortex_ensure!(width <= 32, "Invalid u32 bitpacking width {width}");
        vortex_ensure!(out.len() >= count, "unpack_u32 output buffer too small");
        if count == 0 {
            return Ok(());
        }
        if width == 0 {
            out[..count].fill(0);
            return Ok(());
        }
        let req = Self::required_size(count, width)?;
        vortex_ensure!(
            src.len() >= req,
            "Truncated u32 bitpack buffer: need {req}, have {}",
            src.len()
        );

        let w = usize::from(width);
        let mask: u64 = (1u64 << width) - 1;
        let groups = Self::round_up_group(count) / GROUP_SIZE;
        let mut tmp = [0u32; GROUP_SIZE];

        for g in 0..groups {
            let g_src = &src[g * (w * 4)..(g + 1) * (w * 4)];
            let mut bit_pos = 0usize;
            for slot in &mut tmp {
                let word_idx = bit_pos / 32;
                let shift = bit_pos % 32;
                let lo = u64::from(read_u32_le_infallible(g_src, word_idx * 4));
                let hi = if shift + w > 32 && word_idx + 1 < w {
                    u64::from(read_u32_le_infallible(g_src, (word_idx + 1) * 4)) << 32
                } else {
                    0
                };
                #[expect(clippy::cast_possible_truncation)]
                {
                    *slot = (((lo | hi) >> shift) & mask) as u32;
                }
                bit_pos += w;
            }
            let dst_start = g * GROUP_SIZE;
            let copy_n = (count - dst_start).min(GROUP_SIZE);
            out[dst_start..dst_start + copy_n].copy_from_slice(&tmp[..copy_n]);
        }
        Ok(())
    }

    /// Unpacks `count` `u64` values (`32` values over `u32` LE words per group) into `out[..count]`.
    pub fn unpack_u64(src: &[u8], count: usize, width: u8, out: &mut [u64]) -> VortexResult<()> {
        vortex_ensure!(width <= 64, "Invalid u64 bitpacking width {width}");
        vortex_ensure!(out.len() >= count, "unpack_u64 output buffer too small");
        if count == 0 {
            return Ok(());
        }
        if width == 0 {
            out[..count].fill(0);
            return Ok(());
        }
        let req = Self::required_size(count, width)?;
        vortex_ensure!(
            src.len() >= req,
            "Truncated u64 bitpack buffer: need {req}, have {}",
            src.len()
        );

        let w = usize::from(width);
        let mask: u128 = (1u128 << width) - 1;
        let groups = Self::round_up_group(count) / GROUP_SIZE;
        let mut tmp = [0u64; GROUP_SIZE];

        for g in 0..groups {
            let g_src = &src[g * (w * 4)..(g + 1) * (w * 4)];
            let mut bit_pos = 0usize;
            for slot in &mut tmp {
                let word_idx = bit_pos / 32;
                let shift = bit_pos % 32;
                let w0 = u128::from(read_u32_le_infallible(g_src, word_idx * 4));
                let w1 = if shift + w > 32 && word_idx + 1 < w {
                    u128::from(read_u32_le_infallible(g_src, (word_idx + 1) * 4)) << 32
                } else {
                    0
                };
                let w2 = if shift + w > 64 && word_idx + 2 < w {
                    u128::from(read_u32_le_infallible(g_src, (word_idx + 2) * 4)) << 64
                } else {
                    0
                };
                #[expect(clippy::cast_possible_truncation)]
                {
                    *slot = (((w0 | w1 | w2) >> shift) & mask) as u64;
                }
                bit_pos += w;
            }
            let dst_start = g * GROUP_SIZE;
            let copy_n = (count - dst_start).min(GROUP_SIZE);
            out[dst_start..dst_start + copy_n].copy_from_slice(&tmp[..copy_n]);
        }
        Ok(())
    }

    /// Unpacks `count` `u128` values (`HugeIntPacker::Unpack` over `u32` LE words) into `out[..count]`.
    pub fn unpack_u128(src: &[u8], count: usize, width: u8, out: &mut [u128]) -> VortexResult<()> {
        vortex_ensure!(width <= 128, "Invalid u128 bitpacking width {width}");
        vortex_ensure!(out.len() >= count, "unpack_u128 output buffer too small");
        if count == 0 {
            return Ok(());
        }
        if width == 0 {
            out[..count].fill(0);
            return Ok(());
        }
        let req = Self::required_size(count, width)?;
        vortex_ensure!(
            src.len() >= req,
            "Truncated u128 bitpack buffer: need {req}, have {}",
            src.len()
        );

        let w = usize::from(width);
        let mask: u128 = if width == 128 {
            u128::MAX
        } else {
            (1u128 << width) - 1
        };
        let groups = Self::round_up_group(count) / GROUP_SIZE;
        let mut tmp = [0u128; GROUP_SIZE];

        for g in 0..groups {
            let g_src = &src[g * (w * 4)..(g + 1) * (w * 4)];
            let mut bit_pos = 0usize;
            for slot in &mut tmp {
                let word_idx = bit_pos / 32;
                let shift = bit_pos % 32;
                let mut acc = u128::from(read_u32_le_infallible(g_src, word_idx * 4)) >> shift;
                let mut filled = 32 - shift;
                let mut next_word = word_idx + 1;
                while filled < w && next_word < w {
                    let word_val = u128::from(read_u32_le_infallible(g_src, next_word * 4));
                    acc |= word_val << filled;
                    filled += 32;
                    next_word += 1;
                }
                *slot = acc & mask;
                bit_pos += w;
            }
            let dst_start = g * GROUP_SIZE;
            let copy_n = (count - dst_start).min(GROUP_SIZE);
            out[dst_start..dst_start + copy_n].copy_from_slice(&tmp[..copy_n]);
        }
        Ok(())
    }
}

type GroupSpan = (BitPackingMode, usize, usize);

/// Decoder for DuckDB `COMPRESSION_BITPACKING` (`6`) column segments (`bitpacking.cpp`).
pub struct BitPackingDecoder;

impl BitPackingDecoder {
    fn parse_group_table(
        seg_bytes: &[u8],
        seg_count: usize,
    ) -> VortexResult<(usize, Vec<GroupSpan>)> {
        vortex_ensure!(
            seg_bytes.len() >= 8,
            "Truncated BitPacking segment header ({} bytes)",
            seg_bytes.len()
        );
        let metadata_end = usize::try_from(read_u64_le_infallible(seg_bytes, 0))
            .map_err(|_| vortex_err!("BitPacking metadata_end overflow"))?;
        vortex_ensure!(
            (8..=seg_bytes.len()).contains(&metadata_end),
            "BitPacking metadata_end {metadata_end} out of segment bounds {}",
            seg_bytes.len()
        );

        let group_count = seg_count.div_ceil(METADATA_GROUP_SIZE);
        let table_bytes = group_count
            .checked_mul(4)
            .ok_or_else(|| vortex_err!("BitPacking group table byte overflow"))?;
        vortex_ensure!(
            metadata_end >= 8 + table_bytes,
            "BitPacking metadata table underflow"
        );
        let table_start = metadata_end - table_bytes;
        let table_slice = &seg_bytes[table_start..metadata_end];

        let mut groups = Vec::with_capacity(group_count);
        for g in 0..group_count {
            let raw = read_u32_le_infallible(table_slice, (group_count - 1 - g) * 4);
            let mode = BitPackingMode::from_u8(((raw >> 24) & 0xFF) as u8)?;
            let start = (raw & 0x00FF_FFFF) as usize;
            let end = if g + 1 < group_count {
                let next_raw = read_u32_le_infallible(table_slice, (group_count - 2 - g) * 4);
                (next_raw & 0x00FF_FFFF) as usize
            } else {
                table_start
            };
            vortex_ensure!(
                start >= 8 && start <= end && end <= table_start,
                "Invalid BitPacking group bounds [{start}..{end}) vs table_start {table_start}"
            );
            groups.push((mode, start, end));
        }
        Ok((table_start, groups))
    }

    /// Decodes selected rows `local_rows` (`0..seg_count`) from a `COMPRESSION_BITPACKING` segment of `u8`/`i8`/`bool`.
    pub fn decode_u8(
        seg_bytes: &[u8],
        seg_count: usize,
        local_rows: &RowSet,
        is_bool: bool,
        out: &mut Vec<u8>,
    ) -> VortexResult<()> {
        let (_, groups) = Self::parse_group_table(seg_bytes, seg_count)?;
        let mut grp_buf = [0u8; METADATA_GROUP_SIZE];
        for (g, &(mode, start, end)) in groups.iter().enumerate() {
            let g_row_start = g * METADATA_GROUP_SIZE;
            let g_len = (seg_count - g_row_start).min(METADATA_GROUP_SIZE);
            let g_range = (g_row_start as u64)..((g_row_start + g_len) as u64);
            let sub = local_rows.intersect(&RowSet::from_range(g_range.clone()));
            if sub.is_empty() {
                continue;
            }
            let data = &seg_bytes[start..end];
            match mode {
                BitPackingMode::Constant => {
                    vortex_ensure!(!data.is_empty(), "Empty BitPacking CONSTANT(u8)");
                    let mut c = data[0];
                    if is_bool && c == i8::MIN.to_le_bytes()[0] {
                        c = 0;
                    }
                    grp_buf[..g_len].fill(c);
                }
                BitPackingMode::ConstantDelta => {
                    vortex_ensure!(data.len() >= 2, "Short BitPacking CONSTANT_DELTA(u8)");
                    let f = data[0];
                    let c = data[1];
                    for (i, slot) in grp_buf[..g_len].iter_mut().enumerate() {
                        #[expect(clippy::cast_possible_truncation)]
                        let idx = i as u8;
                        *slot = f.wrapping_add(c.wrapping_mul(idx));
                    }
                }
                BitPackingMode::For => {
                    vortex_ensure!(data.len() >= 2, "Short BitPacking FOR(u8)");
                    let f = data[0];
                    let w = data[1];
                    DuckDbFastPFor::unpack_u8(&data[2..], g_len, w, &mut grp_buf[..g_len])?;
                    for slot in &mut grp_buf[..g_len] {
                        *slot = slot.wrapping_add(f);
                    }
                }
                BitPackingMode::DeltaFor => {
                    vortex_ensure!(data.len() >= 3, "Short BitPacking DELTA_FOR(u8)");
                    let f = data[0];
                    let w = data[1];
                    let d_off = data[2];
                    DuckDbFastPFor::unpack_u8(&data[3..], g_len, w, &mut grp_buf[..g_len])?;
                    let mut prev = d_off;
                    for slot in &mut grp_buf[..g_len] {
                        prev = prev.wrapping_add(slot.wrapping_add(f));
                        *slot = prev;
                    }
                }
            }
            emit_selected_from_group(&grp_buf[..g_len], g_row_start as u64, &sub, out);
        }
        Ok(())
    }

    /// Decodes selected rows from a `COMPRESSION_BITPACKING` segment of `u16`/`i16`.
    pub fn decode_u16(
        seg_bytes: &[u8],
        seg_count: usize,
        local_rows: &RowSet,
        out: &mut Vec<u16>,
    ) -> VortexResult<()> {
        let (_, groups) = Self::parse_group_table(seg_bytes, seg_count)?;
        let mut grp_buf = [0u16; METADATA_GROUP_SIZE];
        for (g, &(mode, start, end)) in groups.iter().enumerate() {
            let g_row_start = g * METADATA_GROUP_SIZE;
            let g_len = (seg_count - g_row_start).min(METADATA_GROUP_SIZE);
            let sub = local_rows.intersect(&RowSet::from_range(
                (g_row_start as u64)..((g_row_start + g_len) as u64),
            ));
            if sub.is_empty() {
                continue;
            }
            let data = &seg_bytes[start..end];
            match mode {
                BitPackingMode::Constant => {
                    vortex_ensure!(data.len() >= 2, "Short BitPacking CONSTANT(u16)");
                    grp_buf[..g_len].fill(read_u16_le_infallible(data, 0));
                }
                BitPackingMode::ConstantDelta => {
                    vortex_ensure!(data.len() >= 4, "Short BitPacking CONSTANT_DELTA(u16)");
                    let f = read_u16_le_infallible(data, 0);
                    let c = read_u16_le_infallible(data, 2);
                    for (i, slot) in grp_buf[..g_len].iter_mut().enumerate() {
                        #[expect(clippy::cast_possible_truncation)]
                        let idx = i as u16;
                        *slot = f.wrapping_add(c.wrapping_mul(idx));
                    }
                }
                BitPackingMode::For => {
                    vortex_ensure!(data.len() >= 4, "Short BitPacking FOR(u16)");
                    let f = read_u16_le_infallible(data, 0);
                    #[expect(clippy::cast_possible_truncation)]
                    let w = read_u16_le_infallible(data, 2) as u8;
                    DuckDbFastPFor::unpack_u16(&data[4..], g_len, w, &mut grp_buf[..g_len])?;
                    for slot in &mut grp_buf[..g_len] {
                        *slot = slot.wrapping_add(f);
                    }
                }
                BitPackingMode::DeltaFor => {
                    vortex_ensure!(data.len() >= 6, "Short BitPacking DELTA_FOR(u16)");
                    let f = read_u16_le_infallible(data, 0);
                    #[expect(clippy::cast_possible_truncation)]
                    let w = read_u16_le_infallible(data, 2) as u8;
                    let d_off = read_u16_le_infallible(data, 4);
                    DuckDbFastPFor::unpack_u16(&data[6..], g_len, w, &mut grp_buf[..g_len])?;
                    let mut prev = d_off;
                    for slot in &mut grp_buf[..g_len] {
                        prev = prev.wrapping_add(slot.wrapping_add(f));
                        *slot = prev;
                    }
                }
            }
            emit_selected_from_group(&grp_buf[..g_len], g_row_start as u64, &sub, out);
        }
        Ok(())
    }

    /// Decodes selected rows from a `COMPRESSION_BITPACKING` segment of `u32`/`i32`.
    pub fn decode_u32(
        seg_bytes: &[u8],
        seg_count: usize,
        local_rows: &RowSet,
        out: &mut Vec<u32>,
    ) -> VortexResult<()> {
        let (_, groups) = Self::parse_group_table(seg_bytes, seg_count)?;
        let mut grp_buf = [0u32; METADATA_GROUP_SIZE];
        for (g, &(mode, start, end)) in groups.iter().enumerate() {
            let g_row_start = g * METADATA_GROUP_SIZE;
            let g_len = (seg_count - g_row_start).min(METADATA_GROUP_SIZE);
            let sub = local_rows.intersect(&RowSet::from_range(
                (g_row_start as u64)..((g_row_start + g_len) as u64),
            ));
            if sub.is_empty() {
                continue;
            }
            let data = &seg_bytes[start..end];
            match mode {
                BitPackingMode::Constant => {
                    vortex_ensure!(data.len() >= 4, "Short BitPacking CONSTANT(u32)");
                    grp_buf[..g_len].fill(read_u32_le_infallible(data, 0));
                }
                BitPackingMode::ConstantDelta => {
                    vortex_ensure!(data.len() >= 8, "Short BitPacking CONSTANT_DELTA(u32)");
                    let f = read_u32_le_infallible(data, 0);
                    let c = read_u32_le_infallible(data, 4);
                    for (i, slot) in grp_buf[..g_len].iter_mut().enumerate() {
                        #[expect(clippy::cast_possible_truncation)]
                        let idx = i as u32;
                        *slot = f.wrapping_add(c.wrapping_mul(idx));
                    }
                }
                BitPackingMode::For => {
                    vortex_ensure!(data.len() >= 8, "Short BitPacking FOR(u32)");
                    let f = read_u32_le_infallible(data, 0);
                    #[expect(clippy::cast_possible_truncation)]
                    let w = read_u32_le_infallible(data, 4) as u8;
                    DuckDbFastPFor::unpack_u32(&data[8..], g_len, w, &mut grp_buf[..g_len])?;
                    for slot in &mut grp_buf[..g_len] {
                        *slot = slot.wrapping_add(f);
                    }
                }
                BitPackingMode::DeltaFor => {
                    vortex_ensure!(data.len() >= 12, "Short BitPacking DELTA_FOR(u32)");
                    let f = read_u32_le_infallible(data, 0);
                    #[expect(clippy::cast_possible_truncation)]
                    let w = read_u32_le_infallible(data, 4) as u8;
                    let d_off = read_u32_le_infallible(data, 8);
                    DuckDbFastPFor::unpack_u32(&data[12..], g_len, w, &mut grp_buf[..g_len])?;
                    let mut prev = d_off;
                    for slot in &mut grp_buf[..g_len] {
                        prev = prev.wrapping_add(slot.wrapping_add(f));
                        *slot = prev;
                    }
                }
            }
            emit_selected_from_group(&grp_buf[..g_len], g_row_start as u64, &sub, out);
        }
        Ok(())
    }

    /// Decodes selected rows from a `COMPRESSION_BITPACKING` segment of `u64`/`i64`.
    pub fn decode_u64(
        seg_bytes: &[u8],
        seg_count: usize,
        local_rows: &RowSet,
        out: &mut Vec<u64>,
    ) -> VortexResult<()> {
        let (_, groups) = Self::parse_group_table(seg_bytes, seg_count)?;
        let mut grp_buf = [0u64; METADATA_GROUP_SIZE];
        for (g, &(mode, start, end)) in groups.iter().enumerate() {
            let g_row_start = g * METADATA_GROUP_SIZE;
            let g_len = (seg_count - g_row_start).min(METADATA_GROUP_SIZE);
            let sub = local_rows.intersect(&RowSet::from_range(
                (g_row_start as u64)..((g_row_start + g_len) as u64),
            ));
            if sub.is_empty() {
                continue;
            }
            let data = &seg_bytes[start..end];
            match mode {
                BitPackingMode::Constant => {
                    vortex_ensure!(data.len() >= 8, "Short BitPacking CONSTANT(u64)");
                    grp_buf[..g_len].fill(read_u64_le_infallible(data, 0));
                }
                BitPackingMode::ConstantDelta => {
                    vortex_ensure!(data.len() >= 16, "Short BitPacking CONSTANT_DELTA(u64)");
                    let f = read_u64_le_infallible(data, 0);
                    let c = read_u64_le_infallible(data, 8);
                    for (i, slot) in grp_buf[..g_len].iter_mut().enumerate() {
                        *slot = f.wrapping_add(c.wrapping_mul(i as u64));
                    }
                }
                BitPackingMode::For => {
                    vortex_ensure!(data.len() >= 16, "Short BitPacking FOR(u64)");
                    let f = read_u64_le_infallible(data, 0);
                    #[expect(clippy::cast_possible_truncation)]
                    let w = read_u64_le_infallible(data, 8) as u8;
                    DuckDbFastPFor::unpack_u64(&data[16..], g_len, w, &mut grp_buf[..g_len])?;
                    for slot in &mut grp_buf[..g_len] {
                        *slot = slot.wrapping_add(f);
                    }
                }
                BitPackingMode::DeltaFor => {
                    vortex_ensure!(data.len() >= 24, "Short BitPacking DELTA_FOR(u64)");
                    let f = read_u64_le_infallible(data, 0);
                    #[expect(clippy::cast_possible_truncation)]
                    let w = read_u64_le_infallible(data, 8) as u8;
                    let d_off = read_u64_le_infallible(data, 16);
                    DuckDbFastPFor::unpack_u64(&data[24..], g_len, w, &mut grp_buf[..g_len])?;
                    let mut prev = d_off;
                    for slot in &mut grp_buf[..g_len] {
                        prev = prev.wrapping_add(slot.wrapping_add(f));
                        *slot = prev;
                    }
                }
            }
            emit_selected_from_group(&grp_buf[..g_len], g_row_start as u64, &sub, out);
        }
        Ok(())
    }

    /// Decodes selected rows from a `COMPRESSION_BITPACKING` segment of `u128`/`i128` (`HugeIntPacker`).
    pub fn decode_u128(
        seg_bytes: &[u8],
        seg_count: usize,
        local_rows: &RowSet,
        out: &mut Vec<u128>,
    ) -> VortexResult<()> {
        let (_, groups) = Self::parse_group_table(seg_bytes, seg_count)?;
        let mut grp_buf = [0u128; METADATA_GROUP_SIZE];
        for (g, &(mode, start, end)) in groups.iter().enumerate() {
            let g_row_start = g * METADATA_GROUP_SIZE;
            let g_len = (seg_count - g_row_start).min(METADATA_GROUP_SIZE);
            let sub = local_rows.intersect(&RowSet::from_range(
                (g_row_start as u64)..((g_row_start + g_len) as u64),
            ));
            if sub.is_empty() {
                continue;
            }
            let data = &seg_bytes[start..end];
            match mode {
                BitPackingMode::Constant => {
                    vortex_ensure!(data.len() >= 16, "Short BitPacking CONSTANT(u128)");
                    grp_buf[..g_len].fill(read_u128_le_infallible(data, 0));
                }
                BitPackingMode::ConstantDelta => {
                    vortex_ensure!(data.len() >= 32, "Short BitPacking CONSTANT_DELTA(u128)");
                    let f = read_u128_le_infallible(data, 0);
                    let c = read_u128_le_infallible(data, 16);
                    for (i, slot) in grp_buf[..g_len].iter_mut().enumerate() {
                        *slot = f.wrapping_add(c.wrapping_mul(i as u128));
                    }
                }
                BitPackingMode::For => {
                    vortex_ensure!(data.len() >= 32, "Short BitPacking FOR(u128)");
                    let f = read_u128_le_infallible(data, 0);
                    #[expect(clippy::cast_possible_truncation)]
                    let w = read_u128_le_infallible(data, 16) as u8;
                    DuckDbFastPFor::unpack_u128(&data[32..], g_len, w, &mut grp_buf[..g_len])?;
                    for slot in &mut grp_buf[..g_len] {
                        *slot = slot.wrapping_add(f);
                    }
                }
                BitPackingMode::DeltaFor => {
                    vortex_ensure!(data.len() >= 48, "Short BitPacking DELTA_FOR(u128)");
                    let f = read_u128_le_infallible(data, 0);
                    #[expect(clippy::cast_possible_truncation)]
                    let w = read_u128_le_infallible(data, 16) as u8;
                    let d_off = read_u128_le_infallible(data, 32);
                    DuckDbFastPFor::unpack_u128(&data[48..], g_len, w, &mut grp_buf[..g_len])?;
                    let mut prev = d_off;
                    for slot in &mut grp_buf[..g_len] {
                        prev = prev.wrapping_add(slot.wrapping_add(f));
                        *slot = prev;
                    }
                }
            }
            emit_selected_from_group(&grp_buf[..g_len], g_row_start as u64, &sub, out);
        }
        Ok(())
    }
}

#[inline]
pub(crate) fn emit_selected_from_group<T: Copy>(
    group_vals: &[T],
    group_base_row: u64,
    sub_rows: &RowSet,
    out: &mut Vec<T>,
) {
    for r in sub_rows.to_runs_vec() {
        let Range { start, end } = r;
        #[expect(clippy::cast_possible_truncation)]
        let s = (start - group_base_row) as usize;
        #[expect(clippy::cast_possible_truncation)]
        let e = (end - group_base_row) as usize;
        out.extend_from_slice(&group_vals[s..e]);
    }
}

#[inline]
pub(crate) fn read_u16_le_infallible(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

#[inline]
pub(crate) fn read_u32_le_infallible(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

#[inline]
pub(crate) fn read_u64_le_infallible(buf: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        buf[off],
        buf[off + 1],
        buf[off + 2],
        buf[off + 3],
        buf[off + 4],
        buf[off + 5],
        buf[off + 6],
        buf[off + 7],
    ])
}

#[inline]
pub(crate) fn read_u128_le_infallible(buf: &[u8], off: usize) -> u128 {
    let lo = u128::from(read_u64_le_infallible(buf, off));
    let hi = u128::from(read_u64_le_infallible(buf, off + 8));
    lo | (hi << 64)
}
