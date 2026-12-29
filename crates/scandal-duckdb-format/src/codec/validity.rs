//! DuckDB `VALIDITY` and `COMPRESSION_ROARING` (`13`) 2048-bit container decoders.

use vortex_array::validity::Validity;
use vortex_buffer::{BitBuffer, BitBufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::kernel::RowSet;

use super::BlockPayloadMap;
use super::bitpack::{DuckDbFastPFor, read_u16_le_infallible, read_u64_le_infallible};
use crate::catalog::DuckDbSegmentDesc;
use crate::types::DuckDbCompression;

const ROARING_CONTAINER_SIZE: usize = 2048;
const COMPRESSED_SEGMENT_SIZE: u16 = 256;
const COMPRESSED_SEGMENT_COUNT: usize = 8;
const UNCOMPRESSED_BYTES: usize = ROARING_CONTAINER_SIZE / 8; // 256
const MAX_ARRAY_IDX: u8 = 248; // UNCOMPRESSED_BYTES (256) - COMPRESSED_SEGMENT_COUNT (8)
const BITSET_SENTINEL: u8 = MAX_ARRAY_IDX + 1; // 249
const COMPRESSED_ARRAY_THRESHOLD: usize = 8;
const COMPRESSED_RUN_THRESHOLD: usize = 4;

#[derive(Copy, Clone, Debug)]
enum RoaringContainerMeta {
    Bitset,
    Array { cardinality: usize, nulls: bool },
    Run { num_runs: usize },
}

impl RoaringContainerMeta {
    fn data_size_bytes(self) -> usize {
        match self {
            Self::Bitset => UNCOMPRESSED_BYTES,
            Self::Run { num_runs } => {
                if num_runs >= COMPRESSED_RUN_THRESHOLD {
                    COMPRESSED_SEGMENT_COUNT + num_runs * 2
                } else {
                    num_runs * 4
                }
            }
            Self::Array { cardinality, .. } => {
                if cardinality >= COMPRESSED_ARRAY_THRESHOLD {
                    COMPRESSED_SEGMENT_COUNT + cardinality
                } else {
                    cardinality * 2
                }
            }
        }
    }

    fn align_position(self, pos: usize) -> usize {
        match self {
            Self::Bitset => align_up(pos, 8),
            Self::Array { cardinality, .. } if cardinality < COMPRESSED_ARRAY_THRESHOLD => {
                align_up(pos, 2)
            }
            Self::Run { num_runs } if num_runs < COMPRESSED_RUN_THRESHOLD => align_up(pos, 4),
            _ => pos,
        }
    }
}

#[inline]
const fn align_up(val: usize, align: usize) -> usize {
    let rem = val % align;
    if rem == 0 { val } else { val + (align - rem) }
}

/// Host-side decoded column validity (`O(1)` per-row bit check + zero-copy conversion to Vortex [`Validity`]).
#[derive(Clone, Debug)]
pub enum DecodedValidity {
    NonNullable,
    AllValid,
    AllInvalid,
    Bitmap(BitBuffer),
}

impl DecodedValidity {
    /// Returns `true` iff row `idx` in the selected slice is valid.
    #[inline]
    #[must_use]
    pub fn is_valid(&self, idx: usize) -> bool {
        match self {
            Self::NonNullable | Self::AllValid => true,
            Self::AllInvalid => false,
            Self::Bitmap(bits) => bits.value(idx),
        }
    }

    /// Converts into a Vortex [`Validity`].
    #[must_use]
    pub fn to_vortex(&self) -> Validity {
        match self {
            Self::NonNullable => Validity::NonNullable,
            Self::AllValid => Validity::AllValid,
            Self::AllInvalid => Validity::AllInvalid,
            Self::Bitmap(bits) => Validity::from(bits.clone()),
        }
    }
}

/// Decoder for DuckDB `VALIDITY` (`Constant`, `Empty`, `Uncompressed`, `Roaring`) and `BOOL` `Roaring` segments.
pub struct ValidityDecoder;

impl ValidityDecoder {
    /// Decodes column-level [`DecodedValidity`] across `validity_segs` over row-group-local `rows`.
    pub fn decode_column_validity(
        validity_segs: &[DuckDbSegmentDesc],
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
        nullable: bool,
    ) -> VortexResult<DecodedValidity> {
        if !nullable {
            return Ok(DecodedValidity::NonNullable);
        }
        let total_selected = usize::try_from(rows.len())
            .map_err(|_| vortex_err!("Selected validity row count overflow"))?;
        if total_selected == 0 {
            return Ok(DecodedValidity::AllValid);
        }
        if validity_segs.is_empty() {
            let any_null = data_segs.iter().any(|s| {
                let seg_end = s.row_start.saturating_add(s.tuple_count);
                s.stats.has_null && rows.overlaps_range(s.row_start..seg_end)
            });
            return if any_null {
                vortex_bail!(
                    "Nullable DuckDB segment has_null=true without child VALIDITY segments"
                )
            } else {
                Ok(DecodedValidity::AllValid)
            };
        }

        // Fast 0-decode path when every overlapping validity segment is Empty (`NO_VALIDITY_REQUIRED`)
        // or has `has_null == false` / `has_no_null == false`!
        let mut any_encoded_null = false;
        let mut any_valid = false;
        for seg in validity_segs {
            let seg_end = seg.row_start.saturating_add(seg.tuple_count);
            if !rows.overlaps_range(seg.row_start..seg_end) {
                continue;
            }
            if seg.compression == DuckDbCompression::Empty {
                // `EmptyValidityCompression` leaves validity bits untouched (`1 = valid`), delegating
                // null tracking to the parent `DictFsst` segment (`dict_idx == 0`).
                any_valid = true;
            } else {
                any_encoded_null |= seg.stats.has_null;
                any_valid |= seg.stats.has_no_null;
            }
        }
        if !any_encoded_null {
            return Ok(DecodedValidity::AllValid);
        }
        if !any_valid {
            return Ok(DecodedValidity::AllInvalid);
        }

        let mut out_bits = BitBufferMut::with_capacity_in(total_selected, blocks.allocator.clone());
        for seg in validity_segs {
            let seg_end = seg.row_start.saturating_add(seg.tuple_count);
            let span = seg.row_start..seg_end;
            if !rows.overlaps_range(span.clone()) {
                continue;
            }
            let overlap = rows.intersect(&RowSet::from_range(span));
            let local_rows = shift_row_set_left(&overlap, seg.row_start);
            Self::append_segment_bits(seg, blocks, &local_rows, &mut out_bits)?;
        }
        Ok(DecodedValidity::Bitmap(out_bits.freeze()))
    }

    /// Appends selected bits (`1 = valid / true`, `0 = invalid / false`) from a `VALIDITY` or `Roaring` `BOOL` segment.
    pub fn append_segment_bits(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        local_rows: &RowSet,
        out: &mut BitBufferMut,
    ) -> VortexResult<()> {
        let sel_len = usize::try_from(local_rows.len())
            .map_err(|_| vortex_err!("Segment bit count overflow"))?;
        if sel_len == 0 {
            return Ok(());
        }
        let seg_count = usize::try_from(seg.tuple_count)
            .map_err(|_| vortex_err!("Segment tuple_count overflow"))?;

        match seg.compression {
            DuckDbCompression::Empty => {
                out.append_n(true, sel_len);
                Ok(())
            }
            DuckDbCompression::Constant => {
                let bit_val =
                    if let Some(crate::types::DuckDbStatValue::Bool(b)) = seg.stats.min_val {
                        b
                    } else {
                        !seg.stats.has_null
                    };
                out.append_n(bit_val, sel_len);
                Ok(())
            }
            DuckDbCompression::Uncompressed => {
                let seg_buf = blocks.segment_buffer(seg)?;
                let needed_bytes = seg_count.div_ceil(8);
                vortex_ensure!(
                    seg_buf.len() >= needed_bytes,
                    "Truncated Uncompressed VALIDITY segment: need {needed_bytes}, have {}",
                    seg_buf.len()
                );
                let seg_bits = BitBuffer::new(seg_buf, seg_count);
                for r in local_rows.to_runs_vec() {
                    #[expect(clippy::cast_possible_truncation)]
                    let s = r.start as usize;
                    #[expect(clippy::cast_possible_truncation)]
                    let e = r.end as usize;
                    vortex_ensure!(
                        e <= seg_count,
                        "Uncompressed VALIDITY run [{s}..{e}) exceeds tuple_count {seg_count}"
                    );
                    out.append_buffer(&seg_bits.slice(s..e));
                }
                Ok(())
            }
            DuckDbCompression::Roaring => {
                let seg_buf = blocks.segment_buffer(seg)?;
                Self::decode_roaring_segment(
                    seg_buf.as_slice(),
                    Some(&seg_buf),
                    seg_count,
                    local_rows,
                    out,
                )
            }
            other => vortex_bail!("Unsupported VALIDITY/Roaring compression {other:?}"),
        }
    }

    /// Decodes a `COMPRESSION_ROARING` segment into a fresh [`BitBuffer`] for `local_rows`.
    #[cfg(test)]
    pub fn decode_roaring_to_bit_buffer(
        seg_bytes: &[u8],
        seg_count: usize,
        local_rows: &RowSet,
    ) -> VortexResult<BitBuffer> {
        let cap = usize::try_from(local_rows.len())
            .map_err(|_| vortex_err!("Roaring bit count overflow"))?;
        let mut out = BitBufferMut::with_capacity(cap);
        Self::decode_roaring_segment(seg_bytes, None, seg_count, local_rows, &mut out)?;
        Ok(out.freeze())
    }

    fn decode_roaring_segment(
        seg_bytes: &[u8],
        seg_buf: Option<&ByteBuffer>,
        seg_count: usize,
        local_rows: &RowSet,
        out: &mut BitBufferMut,
    ) -> VortexResult<()> {
        vortex_ensure!(seg_bytes.len() >= 8, "Truncated Roaring segment header");
        let metadata_offset = usize::try_from(read_u64_le_infallible(seg_bytes, 0))
            .map_err(|_| vortex_err!("Roaring metadata_offset overflow"))?;
        let data_slice = &seg_bytes[8..];
        vortex_ensure!(
            metadata_offset <= data_slice.len(),
            "Roaring metadata_offset {metadata_offset} exceeds data_slice {}",
            data_slice.len()
        );
        let meta_slice = &data_slice[metadata_offset..];

        let container_count = seg_count.div_ceil(ROARING_CONTAINER_SIZE);
        let aligned_c = DuckDbFastPFor::round_up_group(container_count);
        let mut c_types = vec![0u8; aligned_c];
        let types_bytes = DuckDbFastPFor::required_size(container_count, 2)?;
        vortex_ensure!(
            meta_slice.len() >= types_bytes,
            "Truncated Roaring container types metadata"
        );
        DuckDbFastPFor::unpack_u8(&meta_slice[..types_bytes], container_count, 2, &mut c_types)?;

        let runs_count = c_types[..container_count]
            .iter()
            .filter(|&&t| ((t >> 1) & 1) == 1)
            .count();
        let arrays_count = container_count - runs_count;

        let mut meta_cursor = types_bytes;
        let mut run_sizes = vec![0u8; DuckDbFastPFor::round_up_group(runs_count)];
        if runs_count > 0 {
            let runs_bytes = DuckDbFastPFor::required_size(runs_count, 7)?;
            vortex_ensure!(
                meta_slice.len() >= meta_cursor + runs_bytes,
                "Truncated Roaring run sizes metadata"
            );
            DuckDbFastPFor::unpack_u8(
                &meta_slice[meta_cursor..meta_cursor + runs_bytes],
                runs_count,
                7,
                &mut run_sizes,
            )?;
            meta_cursor += runs_bytes;
        }

        vortex_ensure!(
            meta_slice.len() >= meta_cursor + arrays_count,
            "Truncated Roaring array cardinalities metadata"
        );
        let cardinalities = &meta_slice[meta_cursor..meta_cursor + arrays_count];

        let mut containers = Vec::with_capacity(container_count);
        let mut data_positions = Vec::with_capacity(container_count);
        let mut run_idx = 0usize;
        let mut arr_idx = 0usize;
        let mut pos = 0usize;

        for &t in &c_types[..container_count] {
            let is_inverted = (t & 1) == 1;
            let is_run = ((t >> 1) & 1) == 1;
            let meta = if is_run {
                let n = usize::from(run_sizes[run_idx]);
                run_idx += 1;
                RoaringContainerMeta::Run { num_runs: n }
            } else {
                let c = cardinalities[arr_idx];
                arr_idx += 1;
                if c == BITSET_SENTINEL {
                    RoaringContainerMeta::Bitset
                } else {
                    RoaringContainerMeta::Array {
                        cardinality: usize::from(c),
                        nulls: is_inverted,
                    }
                }
            };
            pos = meta.align_position(pos);
            data_positions.push(pos);
            pos = pos.saturating_add(meta.data_size_bytes());
            containers.push(meta);
        }

        let mut c_bits = [true; ROARING_CONTAINER_SIZE];
        for c_idx in 0..container_count {
            let c_row_start = c_idx * ROARING_CONTAINER_SIZE;
            let c_size = (seg_count - c_row_start).min(ROARING_CONTAINER_SIZE);
            let span = (c_row_start as u64)..((c_row_start + c_size) as u64);
            if !local_rows.overlaps_range(span.clone()) {
                continue;
            }
            let sub = local_rows.intersect(&RowSet::from_range(span));
            let c_pos = data_positions[c_idx];
            vortex_ensure!(
                c_pos <= metadata_offset,
                "Roaring container {c_idx} offset {c_pos} exceeds metadata_offset {metadata_offset}"
            );
            let meta = containers[c_idx];
            let src = &data_slice[c_pos..metadata_offset];
            if matches!(meta, RoaringContainerMeta::Bitset) {
                let need = c_size.div_ceil(8);
                vortex_ensure!(src.len() >= need, "Truncated Roaring Bitset container");
                let c_bytes = match seg_buf {
                    Some(buf) => buf.slice((8 + c_pos)..(8 + c_pos + need)),
                    None => ByteBuffer::copy_from(&src[..need]),
                };
                let c_bitset = BitBuffer::new(c_bytes, c_size);
                for r in sub.to_runs_vec() {
                    #[expect(clippy::cast_possible_truncation)]
                    let s = (r.start as usize) - c_row_start;
                    #[expect(clippy::cast_possible_truncation)]
                    let e = (r.end as usize) - c_row_start;
                    out.append_buffer(&c_bitset.slice(s..e));
                }
                continue;
            }
            decode_single_roaring_container(src, meta, c_size, &mut c_bits[..c_size])?;
            for r in sub.to_runs_vec() {
                #[expect(clippy::cast_possible_truncation)]
                let s = (r.start as usize) - c_row_start;
                #[expect(clippy::cast_possible_truncation)]
                let e = (r.end as usize) - c_row_start;
                for &b in &c_bits[s..e] {
                    out.append(b);
                }
            }
        }
        Ok(())
    }
}

fn decode_single_roaring_container(
    src: &[u8],
    meta: RoaringContainerMeta,
    c_size: usize,
    out: &mut [bool],
) -> VortexResult<()> {
    match meta {
        RoaringContainerMeta::Bitset => {
            let need = c_size.div_ceil(8);
            vortex_ensure!(src.len() >= need, "Truncated Roaring Bitset container");
            for (i, slot) in out.iter_mut().enumerate() {
                *slot = ((src[i / 8] >> (i % 8)) & 1) != 0;
            }
        }
        RoaringContainerMeta::Array { cardinality, nulls } => {
            out.fill(nulls);
            let target_val = !nulls;
            if cardinality < COMPRESSED_ARRAY_THRESHOLD {
                vortex_ensure!(
                    src.len() >= cardinality * 2,
                    "Truncated Roaring uncompressed Array container"
                );
                for i in 0..cardinality {
                    let idx = usize::from(read_u16_le_infallible(src, i * 2));
                    if idx < c_size {
                        out[idx] = target_val;
                    }
                }
            } else {
                vortex_ensure!(
                    src.len() >= COMPRESSED_SEGMENT_COUNT + cardinality,
                    "Truncated Roaring compressed Array container"
                );
                let mut seg_scan = CompressedSegmentScanner::new(&src[..COMPRESSED_SEGMENT_COUNT]);
                let vals = &src[COMPRESSED_SEGMENT_COUNT..COMPRESSED_SEGMENT_COUNT + cardinality];
                for &low in vals {
                    let idx = usize::from(seg_scan.next_base() + u16::from(low));
                    if idx < c_size {
                        out[idx] = target_val;
                    }
                }
            }
        }
        RoaringContainerMeta::Run { num_runs } => {
            out.fill(true);
            if num_runs < COMPRESSED_RUN_THRESHOLD {
                vortex_ensure!(
                    src.len() >= num_runs * 4,
                    "Truncated Roaring uncompressed Run container"
                );
                for i in 0..num_runs {
                    let start = usize::from(read_u16_le_infallible(src, i * 4));
                    let len = usize::from(read_u16_le_infallible(src, i * 4 + 2));
                    let end = (start + 1 + len).min(c_size);
                    if start < end {
                        out[start..end].fill(false);
                    }
                }
            } else {
                vortex_ensure!(
                    src.len() >= COMPRESSED_SEGMENT_COUNT + num_runs * 2,
                    "Truncated Roaring compressed Run container"
                );
                let mut seg_scan = CompressedSegmentScanner::new(&src[..COMPRESSED_SEGMENT_COUNT]);
                let pairs = &src[COMPRESSED_SEGMENT_COUNT..COMPRESSED_SEGMENT_COUNT + num_runs * 2];
                for i in 0..num_runs {
                    let start = usize::from(seg_scan.next_base() + u16::from(pairs[i * 2]));
                    let end_excl =
                        usize::from(seg_scan.next_base() + u16::from(pairs[i * 2 + 1])).min(c_size);
                    if start < end_excl {
                        out[start..end_excl].fill(false);
                    }
                }
            }
        }
    }
    Ok(())
}

struct CompressedSegmentScanner<'a> {
    counts: &'a [u8],
    index: usize,
    used: u8,
}

impl<'a> CompressedSegmentScanner<'a> {
    const fn new(counts: &'a [u8]) -> Self {
        Self {
            counts,
            index: 0,
            used: 0,
        }
    }

    #[expect(clippy::cast_possible_truncation)]
    fn next_base(&mut self) -> u16 {
        while self.index < COMPRESSED_SEGMENT_COUNT && self.used >= self.counts[self.index] {
            self.used = 0;
            self.index += 1;
        }
        self.used = self.used.saturating_add(1);
        (self.index as u16).wrapping_mul(COMPRESSED_SEGMENT_SIZE)
    }
}

pub(crate) fn shift_row_set_left(rows: &RowSet, offset: u64) -> RowSet {
    if offset == 0 {
        return rows.clone();
    }
    let shifted: Vec<_> = rows
        .to_runs_vec()
        .into_iter()
        .map(|r| (r.start - offset)..(r.end - offset))
        .collect();
    RowSet::from_ranges(shifted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deser::DataBlockPointer;
    use crate::types::DuckDbStats;

    #[test]
    fn bulk_bitset_copy_matches_oracle_uncompressed_and_roaring() -> VortexResult<()> {
        let total_rows = 2100usize;
        let bit_at = |i: usize| ((i.wrapping_mul(37) ^ (i >> 3)) & 3) != 0;
        let mut raw_bits = vec![0u8; total_rows.div_ceil(8)];
        for i in 0..total_rows {
            if bit_at(i) {
                raw_bits[i / 8] |= 1u8 << (i % 8);
            }
        }

        // Prefix with odd byte offset (3) to exercise unaligned segment starts.
        let mut uncomp_payload = vec![0xAAu8; 3];
        uncomp_payload.extend_from_slice(&raw_bits);
        let mut blocks = BlockPayloadMap::default();
        blocks.insert(1, ByteBuffer::from(uncomp_payload));
        let uncomp_seg = DuckDbSegmentDesc {
            row_start: 0,
            tuple_count: total_rows as u64,
            block: DataBlockPointer {
                block_id: 1,
                offset: 3,
            },
            compression: DuckDbCompression::Uncompressed,
            stats: DuckDbStats {
                has_null: true,
                has_no_null: true,
                distinct_count: 2,
                min_val: None,
                max_val: None,
                min_is_exact: false,
                max_is_exact: false,
                max_string_length: None,
            },
            overflow_blocks: vec![],
            byte_size: Some(u32::try_from(raw_bits.len()).map_err(|e| vortex_err!("{e}"))?),
        };

        // Construct a 2-container Roaring segment where both containers are Bitset (sentinel 249).
        // Container 0: 256 bytes (2048 bits), Container 1: 256 bytes (aligned to 8).
        let mut roaring_data = Vec::with_capacity(512);
        roaring_data.extend_from_slice(&raw_bits[..UNCOMPRESSED_BYTES]);
        let mut c1_bytes = [0u8; UNCOMPRESSED_BYTES];
        c1_bytes[..raw_bits.len() - UNCOMPRESSED_BYTES]
            .copy_from_slice(&raw_bits[UNCOMPRESSED_BYTES..]);
        roaring_data.extend_from_slice(&c1_bytes);
        let metadata_offset = roaring_data.len() as u64;

        // Metadata: 2 containers, both type=0 (Array/Bitset, not run) packed in 2 bits (32-group = 8 bytes),
        // followed by 2 cardinalities = [BITSET_SENTINEL, BITSET_SENTINEL].
        let mut roaring_seg_bytes = Vec::new();
        roaring_seg_bytes.extend_from_slice(&metadata_offset.to_le_bytes());
        roaring_seg_bytes.extend_from_slice(&roaring_data);
        roaring_seg_bytes.extend_from_slice(&[0u8; 8]); // 32 * 2 bits = 8 bytes of container types (all 0)
        roaring_seg_bytes.push(BITSET_SENTINEL);
        roaring_seg_bytes.push(BITSET_SENTINEL);

        let mut roaring_payload = vec![0x55u8; 5];
        roaring_payload.extend_from_slice(&roaring_seg_bytes);
        blocks.insert(2, ByteBuffer::from(roaring_payload));
        let roaring_seg = DuckDbSegmentDesc {
            row_start: 0,
            tuple_count: total_rows as u64,
            block: DataBlockPointer {
                block_id: 2,
                offset: 5,
            },
            compression: DuckDbCompression::Roaring,
            stats: uncomp_seg.stats.clone(),
            overflow_blocks: vec![],
            byte_size: Some(
                u32::try_from(roaring_seg_bytes.len()).map_err(|e| vortex_err!("{e}"))?,
            ),
        };

        // Mix of unaligned, partial-byte, cross-word, and cross-container runs.
        let rows = RowSet::from_ranges([0..1, 1..7, 7..16, 63..131, 2040..2055, 2090..2100]);
        let expected: Vec<bool> = rows
            .to_runs_vec()
            .into_iter()
            .flatten()
            .map(|r| bit_at(usize::try_from(r).unwrap_or(0)))
            .collect();

        let mut uncomp_out = BitBufferMut::with_capacity(expected.len());
        ValidityDecoder::append_segment_bits(&uncomp_seg, &blocks, &rows, &mut uncomp_out)?;
        let uncomp_actual: Vec<bool> = uncomp_out.freeze().iter().collect();
        assert_eq!(uncomp_actual, expected);

        let mut roaring_out = BitBufferMut::with_capacity(expected.len());
        ValidityDecoder::append_segment_bits(&roaring_seg, &blocks, &rows, &mut roaring_out)?;
        let roaring_actual: Vec<bool> = roaring_out.freeze().iter().collect();
        assert_eq!(roaring_actual, expected);

        let roaring_slice_out =
            ValidityDecoder::decode_roaring_to_bit_buffer(&roaring_seg_bytes, total_rows, &rows)?;
        let roaring_slice_actual: Vec<bool> = roaring_slice_out.iter().collect();
        assert_eq!(roaring_slice_actual, expected);
        Ok(())
    }
}
