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
}

// DuckDB packs consecutive little-endian bits even when the C++ routines
// split a block into quarters or halves. A widened load covers any byte
// alignment. Pad only the final block, never read past the packed slice.
macro_rules! packed_word {
    (@flag) => { false };
    (@flag $flag:ident) => { $flag };
    ($t:ty, $window:ty, $unpack:ident, $decode:ident $(, $flag:ident)?) => {
        impl DuckDbFastPFor {
            pub fn $unpack(src: &[u8], count: usize, width: u8, out: &mut [$t]) -> VortexResult<()> {
                vortex_ensure!(out.len() >= count, "short unpack output");
                check_packed::<$t>(src, count, width)?;
                <$t as Packed>::unpack(src, width, 0, &mut out[..count]);
                Ok(())
            }
        }

        impl Packed for $t {
            fn unpack(src: &[u8], width: u8, start: usize, out: &mut [Self]) {
                if width == 0 {
                    out.fill(0);
                    return;
                }
                let w = usize::from(width);
                let mask = Self::MAX >> (Self::BITS - u32::from(width));
                const LOAD: usize = size_of::<$window>();
                let mut bit = start * w;
                // The final window may overlap the end of the input. Copy
                // only the suffix needed by the remaining selected rows.
                let stop = src.len().saturating_sub(LOAD) * 8;
                let direct = stop.saturating_sub(bit).div_ceil(w).min(out.len());
                let (head, tail) = out.split_at_mut(direct);
                let extract = |bytes: &[u8], bit: usize| {
                    let pos = bit >> 3;
                    let shift = bit & 7;
                    let mut lane = [0; LOAD];
                    lane.copy_from_slice(&bytes[pos..pos+LOAD]);
                    let word = <$window>::from_le_bytes(lane);
                    #[allow(clippy::cast_possible_truncation)]
                    let value = (word >> shift) as Self;
                    // HugeInt has no wider native load. At most seven high
                    // bits come from the next byte for unaligned widths.
                    if Self::BITS == 128 && w > 121 {
                        let high = (u128::from(bytes[pos+LOAD]) << (127-shift)) << 1;
                        #[allow(clippy::cast_possible_truncation, reason = "only reached for u128")]
                        let result = ((value as u128 | high) & mask as u128) as Self;
                        return result;
                    }
                    value & mask
                };
                for slot in head {
                    *slot = extract(src, bit);
                    bit += w;
                }
                if !tail.is_empty() {
                    let mut padded = [0u8; 2*LOAD+1];
                    let suffix = &src[bit >> 3..];
                    padded[..suffix.len()].copy_from_slice(suffix);
                    bit &= 7;
                    for slot in tail {
                        *slot = extract(&padded, bit);
                        bit += w;
                    }
                }
            }

            fn read(src: &[u8]) -> Self {
                let mut lane = [0; size_of::<Self>()];
                lane.copy_from_slice(&src[..size_of::<Self>()]);
                Self::from_le_bytes(lane)
            }

            fn add(self, other: Self) -> Self {
                self.wrapping_add(other)
            }

            #[allow(clippy::cast_possible_truncation)]
            fn scaled(self, i: usize) -> Self {
                self.wrapping_mul(i as Self)
            }
        }

        impl BitPackingDecoder {
            pub fn $decode(bytes: &[u8], count: usize, rows: &RowSet, $($flag: bool,)? out: &mut Vec<$t>) -> VortexResult<()> {
                Self::decode(bytes, count, rows, packed_word!(@flag $($flag)?), out)
            }
        }
    }
}

trait Packed: Copy + Default + Into<u128> {
    fn unpack(src: &[u8], width: u8, start: usize, out: &mut [Self]);
    fn read(src: &[u8]) -> Self;
    fn add(self, other: Self) -> Self;
    fn scaled(self, i: usize) -> Self;
}

packed_word!(u8, u16, unpack_u8, decode_u8, is_bool);
packed_word!(u16, u32, unpack_u16, decode_u16);
packed_word!(u32, u64, unpack_u32, decode_u32);
packed_word!(u64, u128, unpack_u64, decode_u64);
packed_word!(u128, u128, unpack_u128, decode_u128);

fn check_packed<T>(src: &[u8], count: usize, width: u8) -> VortexResult<()> {
    vortex_ensure!(
        usize::from(width) <= size_of::<T>() * 8,
        "invalid bit width {width}"
    );
    vortex_ensure!(
        src.len() >= DuckDbFastPFor::required_size(count, width)?,
        "truncated packed values"
    );
    Ok(())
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

    #[expect(
        clippy::cast_possible_truncation,
        reason = "rows intersect a usize-sized group"
    )]
    fn decode<T: Packed>(
        bytes: &[u8],
        count: usize,
        rows: &RowSet,
        is_bool: bool,
        out: &mut Vec<T>,
    ) -> VortexResult<()> {
        let (_, groups) = Self::parse_group_table(bytes, count)?;
        let size = size_of::<T>();
        for (g, (mode, start, end)) in groups.into_iter().enumerate() {
            let base = g * METADATA_GROUP_SIZE;
            let len = (count - base).min(METADATA_GROUP_SIZE);
            let span = base as u64..(base + len) as u64;
            if !rows.overlaps_range(span.clone()) {
                continue;
            }
            let sub = rows.intersect(&RowSet::from_range(span));
            let data = &bytes[start..end];
            let header = size
                * match mode {
                    BitPackingMode::Constant => 1,
                    BitPackingMode::ConstantDelta | BitPackingMode::For => 2,
                    BitPackingMode::DeltaFor => 3,
                };
            vortex_ensure!(data.len() >= header, "short {mode:?} header");
            let frame = T::read(data);
            if mode == BitPackingMode::Constant {
                let value = if is_bool && frame.into() == 128 {
                    T::default()
                } else {
                    frame
                };
                out.resize(out.len() + sub.len() as usize, value);
                continue;
            }
            let second = T::read(&data[size..]);
            let runs = sub.to_runs_vec();
            if mode == BitPackingMode::ConstantDelta {
                for run in runs {
                    out.extend(run.map(|row| frame.add(second.scaled(row as usize - base))));
                }
                continue;
            }
            let width =
                u8::try_from(second.into()).map_err(|_| vortex_err!("invalid packed width"))?;
            let packed = &data[header..];
            check_packed::<T>(packed, len, width)?;
            if mode == BitPackingMode::DeltaFor {
                // Only deltas before the last selected row participate.
                let Some(last) = runs.last() else { continue };
                let prefix = last.end as usize - base;
                let mut deltas = [T::default(); METADATA_GROUP_SIZE];
                let mut prev = T::read(&data[2 * size..]);
                T::unpack(packed, width, 0, &mut deltas[..prefix]);
                for value in &mut deltas[..prefix] {
                    prev = prev.add(value.add(frame));
                    *value = prev;
                }
                for r in runs {
                    out.extend_from_slice(&deltas[r.start as usize - base..r.end as usize - base]);
                }
            } else {
                for run in runs {
                    let start = out.len();
                    out.resize(start + (run.end - run.start) as usize, T::default());
                    T::unpack(packed, width, run.start as usize - base, &mut out[start..]);
                    for value in &mut out[start..] {
                        *value = value.add(frame);
                    }
                }
            }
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

#[cfg(test)]
mod tests;
