//! `DictFsst` header parsing, overflow-chain string reads, and selection helpers.

use scandal_next::kernel::RowSet;
use vortex_array::builders::VarBinViewBuilder;
use vortex_array::dtype::DType;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::super::BlockPayloadMap;
use super::super::bitpack::{DuckDbFastPFor, read_u32_le_infallible, read_u64_le_infallible};
use super::super::validity::DecodedValidity;
use super::fsst::{FsstImport, FsstSymbolTable, align8};

pub(super) struct DictFsstHeader<'a> {
    pub(super) mode: u8,
    pub(super) dict_count: usize,
    pub(super) str_len_width: u8,
    pub(super) indices_width: u8,
    pub(super) dict_bytes: &'a [u8],
    pub(super) sym_bytes: &'a [u8],
    pub(super) str_len_bytes: &'a [u8],
    pub(super) indices_bytes: &'a [u8],
}

pub(super) struct ParsedDictFsstDict {
    pub(super) string_lengths: Vec<u32>,
    pub(super) fsst: Option<Box<FsstSymbolTable>>,
}

impl<'a> DictFsstHeader<'a> {
    pub(super) fn parse(seg_bytes: &'a [u8], seg_count: usize) -> VortexResult<Self> {
        vortex_ensure!(seg_bytes.len() >= 16, "Truncated DictFsst segment header");
        let dict_size = read_u32_le_infallible(seg_bytes, 0) as usize;
        let dict_count = read_u32_le_infallible(seg_bytes, 4) as usize;
        let mode = seg_bytes[8];
        let str_len_w = seg_bytes[9];
        let indices_w = seg_bytes[10];
        let sym_size = read_u32_le_infallible(seg_bytes, 12) as usize;
        vortex_ensure!(
            mode <= 2 && str_len_w <= 32 && indices_w <= 32 && dict_count >= 1,
            "Invalid DictFsst header fields (mode={mode}, dict_count={dict_count})"
        );

        let str_len_space = DuckDbFastPFor::required_size(dict_count, str_len_w)?;
        let indices_space = if mode == 2 {
            0
        } else {
            DuckDbFastPFor::required_size(seg_count, indices_w)?
        };
        let dict_dest = align8(16);
        let sym_dest = align8(dict_dest + dict_size);
        let str_len_dest = align8(sym_dest + sym_size);
        let indices_dest = align8(str_len_dest + str_len_space);
        vortex_ensure!(
            indices_dest + indices_space <= seg_bytes.len(),
            "DictFsst segment layout exceeds available bytes"
        );

        Ok(Self {
            mode,
            dict_count,
            str_len_width: str_len_w,
            indices_width: indices_w,
            dict_bytes: &seg_bytes[dict_dest..dict_dest + dict_size],
            sym_bytes: &seg_bytes[sym_dest..sym_dest + sym_size],
            str_len_bytes: &seg_bytes[str_len_dest..str_len_dest + str_len_space],
            indices_bytes: &seg_bytes[indices_dest..indices_dest + indices_space],
        })
    }

    pub(super) fn parse_dictionary(&self) -> VortexResult<ParsedDictFsstDict> {
        let fsst = if self.mode == 1 || self.mode == 2 {
            match FsstSymbolTable::import(self.sym_bytes)? {
                FsstImport::Loaded { table, .. } => Some(table),
                FsstImport::VersionMismatch => {
                    vortex_bail!("DictFsst segment in FSST mode has invalid symbol table")
                }
            }
        } else {
            None
        };

        let mut string_lengths = vec![0u32; DuckDbFastPFor::round_up_group(self.dict_count)];
        DuckDbFastPFor::unpack_u32(
            self.str_len_bytes,
            self.dict_count,
            self.str_len_width,
            &mut string_lengths,
        )?;

        Ok(ParsedDictFsstDict {
            string_lengths,
            fsst,
        })
    }
}

pub(super) fn unpack_selected_u32_codes(
    src: &[u8],
    seg_count: usize,
    width: u8,
    local_rows: &RowSet,
    sel_len: usize,
) -> VortexResult<Vec<u32>> {
    if sel_len == 0 {
        return Ok(Vec::new());
    }
    if width == 0 {
        return Ok(vec![0u32; sel_len]);
    }
    let bytes_per_group = 4 * usize::from(width);
    let mut group_vals = [0u32; 32];
    let mut cached_group = usize::MAX;
    let mut out = Vec::with_capacity(sel_len);

    for r in local_rows.to_runs_vec() {
        #[expect(clippy::cast_possible_truncation)]
        let mut cur = r.start as usize;
        #[expect(clippy::cast_possible_truncation)]
        let end = (r.end as usize).min(seg_count);
        while cur < end {
            let g = cur / 32;
            if g != cached_group {
                let g_off = g * bytes_per_group;
                vortex_ensure!(
                    g_off + bytes_per_group <= src.len(),
                    "Truncated selection bitpack group"
                );
                DuckDbFastPFor::unpack_u32(
                    &src[g_off..g_off + bytes_per_group],
                    32,
                    width,
                    &mut group_vals,
                )?;
                cached_group = g;
            }
            let in_g = cur % 32;
            let take = (32 - in_g).min(end - cur);
            out.extend_from_slice(&group_vals[in_g..in_g + take]);
            cur += take;
        }
    }
    Ok(out)
}

pub(super) fn read_overflow_string(
    blocks: &BlockPayloadMap,
    first_block: i64,
    first_offset: i32,
    out: &mut Vec<u8>,
) -> VortexResult<()> {
    vortex_ensure!(
        first_block >= 0 && first_offset >= 0,
        "Invalid overflow string pointer ({first_block}, {first_offset})"
    );
    let first_payload = blocks.block_payload(first_block)?;
    vortex_ensure!(first_payload.len() > 8, "Overflow block payload too small");
    let string_space = first_payload.len() - 8;
    #[expect(clippy::cast_sign_loss)]
    let pos = first_offset as usize;
    vortex_ensure!(
        pos + 4 <= string_space,
        "Overflow string header outside block"
    );
    let total_len = read_u32_le_infallible(first_payload, pos) as usize;
    out.clear();
    out.reserve(total_len);

    let mut remaining = total_len;
    let mut cur_payload = first_payload;
    let mut cur_pos = pos + 4;
    let mut hops = 0usize;

    while remaining > 0 {
        let cur_space = cur_payload.len().saturating_sub(8);
        let avail = cur_space.saturating_sub(cur_pos);
        let take = remaining.min(avail);
        vortex_ensure!(take > 0, "Zero progress reading overflow string block");
        out.extend_from_slice(&cur_payload[cur_pos..cur_pos + take]);
        remaining -= take;
        if remaining > 0 {
            hops += 1;
            vortex_ensure!(hops <= 65_536, "Overflow string block chain cycle");
            let next_block =
                i64::from_ne_bytes(read_u64_le_infallible(cur_payload, cur_space).to_ne_bytes());
            cur_payload = blocks.block_payload(next_block)?;
            cur_pos = 0;
        }
    }
    Ok(())
}

/// Follows the chain of a long string to the first block that is not among `blocks`.
pub(super) fn overflow_missing_block(
    blocks: &BlockPayloadMap,
    first_block: i64,
    first_offset: i32,
) -> VortexResult<Option<i64>> {
    let mut block = first_block;
    let mut pos = usize::try_from(first_offset)
        .map_err(|_| vortex_err!("Invalid overflow string offset {first_offset}"))?;
    let mut remaining = None;
    for _ in 0..=65_536 {
        if !blocks.contains(block) {
            return Ok(Some(block));
        }
        let payload = blocks.block_payload(block)?;
        let space = payload.len().saturating_sub(8);
        let left = if let Some(left) = remaining {
            left
        } else {
            vortex_ensure!(pos + 4 <= space, "Overflow string header outside block");
            pos += 4;
            read_u32_le_infallible(payload, pos - 4) as usize
        };
        if left <= space - pos {
            return Ok(None);
        }
        remaining = Some(left - (space - pos));
        pos = 0;
        block = i64::from_ne_bytes(read_u64_le_infallible(payload, space).to_ne_bytes());
    }
    vortex_bail!("Overflow string block chain cycle")
}

#[inline]
pub(super) fn new_vbv_builder(dtype: DType, capacity: usize) -> VarBinViewBuilder {
    VarBinViewBuilder::with_capacity_in(dtype, capacity, BufferAllocatorRef::statically_allocated())
}

pub(super) fn apply_validity_to_zero_code(codes: &mut [u32], validity: &DecodedValidity) {
    match validity {
        DecodedValidity::NonNullable | DecodedValidity::AllValid => {}
        DecodedValidity::AllInvalid => codes.fill(0),
        DecodedValidity::Bitmap(bits) => {
            for (i, slot) in codes.iter_mut().enumerate() {
                if !bits.value(i) {
                    *slot = 0;
                }
            }
        }
    }
}
