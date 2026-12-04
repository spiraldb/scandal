//! Zero-Arrow multi-leaf `OffsetIndex` range planning, pooled page decompression, and nested
//! v1/v2 `Page` level/value stream splitting for `ShreddedPack`.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use parquet::basic::Encoding;
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::serialized_reader::SerializedPageReader;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::plan::RowSet;

use super::super::metadata::pq_err;
use super::super::pages::decompress::{
    DecompressedPageCache, FastPageDecompressor, PageRangePlanner, PageStream, SparseChunkReader,
};
use super::super::pages::dict::{DecodedDictValues, ParquetDictDecoder};
use super::super::pages::hybrid_codes::HybridRleDecoder;

/// Decompressed nested data page split into `(rep_bytes, def_bytes, val_bytes)` slices.
#[derive(Clone, Debug)]
pub(crate) struct SplitNestedPage {
    pub rep_bytes: Bytes,
    pub rep_encoding: Encoding,
    pub def_bytes: Bytes,
    pub def_encoding: Encoding,
    pub val_bytes: Bytes,
    pub val_encoding: Encoding,
    pub num_values: usize,
}

/// Loaded nested data page paired with optional `OffsetIndex` parent-row selection metadata.
#[derive(Clone, Debug)]
pub(crate) struct LoadedNestedPage {
    pub split: SplitNestedPage,
    /// When `Some((page_parent_rows, local_runs))`, `OffsetIndex` proved this page spans exact
    /// complete parent records `0..page_parent_rows` and `local_runs` selects within `0..page_parent_rows`.
    /// When `None`, `OffsetIndex` was absent so parent-row filtering tracks `rep == 0` boundaries
    /// across the whole RowGroup from row `0`.
    pub indexed_selection: Option<(usize, Vec<Range<usize>>)>,
}

impl LoadedNestedPage {
    /// Returns `Some(page_parent_rows)` iff `OffsetIndex` proved 100% of parent rows in this page
    /// are selected!
    #[inline]
    #[must_use]
    pub(crate) fn full_indexed_parent_rows(&self) -> Option<usize> {
        let (page_rows, runs) = self.indexed_selection.as_ref()?;
        if runs.len() == 1 && runs[0] == (0..*page_rows) {
            Some(*page_rows)
        } else {
            None
        }
    }
}

/// Plans minimal sorted, non-overlapping byte ranges across `leaves` for parent `rows` (`0..N_parent`)
/// using `PageRangePlanner::plan_ranges` (zero `ParquetPushDecoder`!).
pub(crate) fn plan_multi_leaf_ranges(
    metadata: &ParquetMetaData,
    row_group_idx: usize,
    file_len: u64,
    rg_rows: u64,
    window_range: &Range<u64>,
    rows: &RowSet,
    leaves: &[usize],
) -> VortexResult<Vec<Range<u64>>> {
    if rows.is_empty() || window_range.is_empty() || leaves.is_empty() {
        return Ok(Vec::new());
    }
    let page_index = metadata.page_index();
    let mut raw: Vec<Range<u64>> = Vec::with_capacity(leaves.len() * 2);

    for &leaf_idx in leaves {
        let col_meta = metadata.column_chunk(row_group_idx, leaf_idx).map_err(pq_err)?;
        let locs = page_index
            .and_then(|pi| pi.offset_index(row_group_idx, leaf_idx))
            .map(|oi| oi.page_locations().as_slice());
        let has_dict = col_meta.dictionary_page_offset().is_some();
        let leaf_ranges = PageRangePlanner::plan_ranges(
            col_meta,
            locs,
            file_len,
            rg_rows,
            window_range,
            rows,
            has_dict,
        )?;
        raw.extend(leaf_ranges);
    }

    if raw.len() <= 1 {
        return Ok(raw);
    }
    raw.sort_unstable_by_key(|r| (r.start, r.end));
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(raw.len());
    for r in raw {
        if r.is_empty() {
            continue;
        }
        if let Some(last) = merged.last_mut()
            && r.start <= last.end
        {
            last.end = last.end.max(r.end);
            continue;
        }
        merged.push(r);
    }
    Ok(merged)
}

/// Loads all overlapping nested data pages (and optional dictionary) for a single physical `leaf_idx`.
#[expect(clippy::too_many_arguments)]
pub(crate) fn load_leaf_pages(
    metadata: &ParquetMetaData,
    row_group_idx: usize,
    leaf_idx: usize,
    leaf_dtype: &DType,
    file_len: u64,
    rg_rows: u64,
    rg_runs: &[Range<u64>],
    reader: &Arc<SparseChunkReader>,
    shared_dict_slot: Option<&OnceLock<Arc<DecodedDictValues>>>,
) -> VortexResult<(Vec<LoadedNestedPage>, Option<Arc<DecodedDictValues>>)> {
    let col_meta = metadata.column_chunk(row_group_idx, leaf_idx).map_err(pq_err)?;
    let descr = metadata.file_metadata().schema_descr().column(leaf_idx);
    let max_rep = u16::try_from(descr.max_rep_level())
        .map_err(|e| vortex_err!("Negative max_rep_level: {e}"))?;
    let max_def = u16::try_from(descr.max_def_level())
        .map_err(|e| vortex_err!("Negative max_def_level: {e}"))?;
    let chunk_range = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;

    let sound_locs = metadata
        .page_index()
        .and_then(|pi| pi.offset_index(row_group_idx, leaf_idx))
        .map(|oi| oi.page_locations())
        .filter(|locs| PageRangePlanner::offset_index_is_sound(locs, &chunk_range, rg_rows));

    let mut dict: Option<Arc<DecodedDictValues>> =
        shared_dict_slot.and_then(|slot| slot.get().cloned());

    if let Some(locs) = sound_locs {
        let mut out_pages = Vec::new();
        let mut run_cursor = 0usize;
        let compression = col_meta.compression();
        let phys = col_meta.column_type();

        for (p_idx, loc) in locs.iter().enumerate() {
            let p_start = u64::try_from(loc.first_row_index).unwrap_or(0);
            let p_end = locs
                .get(p_idx + 1)
                .and_then(|next| u64::try_from(next.first_row_index).ok())
                .unwrap_or(rg_rows);

            while run_cursor < rg_runs.len() && rg_runs[run_cursor].end <= p_start {
                run_cursor += 1;
            }
            if run_cursor >= rg_runs.len() {
                break;
            }
            if rg_runs[run_cursor].start >= p_end {
                continue;
            }

            let page_rows = usize::try_from(p_end.saturating_sub(p_start))
                .map_err(|e| vortex_err!("Nested page row count overflow: {e}"))?;
            let local_runs = clip_runs_to_page(rg_runs, run_cursor, p_start, p_end, page_rows);
            if local_runs.is_empty() {
                continue;
            }

            let page = decode_indexed_page(
                reader,
                col_meta,
                file_len,
                rg_rows,
                compression,
                phys,
                loc,
            )?;

            if dict.is_none() && is_dict_encoding(page.encoding()) {
                if let Some(dict_page) = PageStream::decode_dictionary_only(
                    Arc::clone(reader),
                    col_meta,
                    rg_rows,
                    locs[0].clone(),
                )? {
                    let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                        &dict_page, &descr, leaf_dtype,
                    )?);
                    if let Some(slot) = shared_dict_slot {
                        let _ = slot.set(Arc::clone(&decoded));
                    }
                    dict = Some(decoded);
                }
            }

            let split = split_nested_page(&page, max_rep, max_def)?;
            out_pages.push(LoadedNestedPage {
                split,
                indexed_selection: Some((page_rows, local_runs)),
            });
        }
        return Ok((out_pages, dict));
    }

    // Fallback when `OffsetIndex` is absent (`SeekGranularity::RowGroup`): stream sequentially.
    let total_vals = usize::try_from(col_meta.num_values().max(0))
        .map_err(|e| vortex_err!("Column num_values overflow: {e}"))?;
    let mut page_reader = SerializedPageReader::new(Arc::clone(reader), col_meta, total_vals, None)
        .map_err(|e| vortex_err!("Failed to open nested SerializedPageReader: {e}"))?;
    let mut out_pages = Vec::new();
    while let Some(page) = page_reader
        .get_next_page()
        .map_err(|e| vortex_err!("Failed to read nested Parquet page: {e}"))?
    {
        if page.is_dictionary_page() {
            if dict.is_none() {
                let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                    &page, &descr, leaf_dtype,
                )?);
                if let Some(slot) = shared_dict_slot {
                    let _ = slot.set(Arc::clone(&decoded));
                }
                dict = Some(decoded);
            }
            continue;
        }
        let split = split_nested_page(&page, max_rep, max_def)?;
        out_pages.push(LoadedNestedPage {
            split,
            indexed_selection: None,
        });
    }
    Ok((out_pages, dict))
}

#[inline]
#[allow(deprecated)]
pub(crate) const fn is_dict_encoding(enc: Encoding) -> bool {
    matches!(enc, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY)
}

#[inline]
pub(crate) const fn level_bit_width(max_level: u16) -> u8 {
    if max_level == 0 {
        0
    } else {
        #[allow(clippy::cast_possible_truncation)]
        {
            (u16::BITS - max_level.leading_zeros()) as u8
        }
    }
}

/// Splits a decompressed `DataPage` (v1) or `DataPageV2` (v2) into `(rep_bytes, def_bytes, val_bytes)`.
pub(crate) fn split_nested_page(
    page: &Page,
    max_rep: u16,
    max_def: u16,
) -> VortexResult<SplitNestedPage> {
    match page {
        Page::DataPage {
            buf,
            num_values,
            encoding,
            def_level_encoding,
            rep_level_encoding,
            ..
        } => {
            let count = usize::try_from(*num_values)
                .map_err(|e| vortex_err!("Nested DataPage num_values overflow: {e}"))?;
            let mut cursor = 0usize;
            let rep_bytes = if max_rep > 0 {
                let slice = slice_v1_level_stream(
                    buf,
                    &mut cursor,
                    *rep_level_encoding,
                    level_bit_width(max_rep),
                    count,
                )?;
                slice
            } else {
                Bytes::new()
            };
            let def_bytes = if max_def > 0 {
                slice_v1_level_stream(
                    buf,
                    &mut cursor,
                    *def_level_encoding,
                    level_bit_width(max_def),
                    count,
                )?
            } else {
                Bytes::new()
            };
            Ok(SplitNestedPage {
                rep_bytes,
                rep_encoding: *rep_level_encoding,
                def_bytes,
                def_encoding: *def_level_encoding,
                val_bytes: buf.slice(cursor..),
                val_encoding: *encoding,
                num_values: count,
            })
        }
        Page::DataPageV2 {
            buf,
            num_values,
            encoding,
            def_levels_byte_len,
            rep_levels_byte_len,
            ..
        } => {
            let count = usize::try_from(*num_values)
                .map_err(|e| vortex_err!("Nested DataPageV2 num_values overflow: {e}"))?;
            let rep_len = usize::try_from(*rep_levels_byte_len)
                .map_err(|e| vortex_err!("DataPageV2 rep_levels_byte_len overflow: {e}"))?;
            let def_len = usize::try_from(*def_levels_byte_len)
                .map_err(|e| vortex_err!("DataPageV2 def_levels_byte_len overflow: {e}"))?;
            let val_off = rep_len
                .checked_add(def_len)
                .ok_or_else(|| vortex_err!("DataPageV2 level byte_len overflow"))?;
            vortex_ensure!(
                val_off <= buf.len(),
                "DataPageV2 level bytes ({val_off}) exceed page buffer ({})",
                buf.len()
            );
            Ok(SplitNestedPage {
                rep_bytes: buf.slice(..rep_len),
                rep_encoding: Encoding::RLE,
                def_bytes: buf.slice(rep_len..val_off),
                def_encoding: Encoding::RLE,
                val_bytes: buf.slice(val_off..),
                val_encoding: *encoding,
                num_values: count,
            })
        }
        Page::DictionaryPage { .. } => {
            vortex_bail!("Unexpected DictionaryPage in split_nested_page")
        }
    }
}

/// $O(\text{runs})$ fast-path check returning `true` iff `rle_bytes` (`Encoding::RLE`) consists
/// solely of repeated runs equal to `target_level` covering all `count` items (`def == max_def`!).
#[must_use]
pub(crate) fn is_single_rle_level_run(
    mut rle_bytes: &[u8],
    count: usize,
    max_level: u16,
    target_level: u16,
) -> bool {
    if count == 0 {
        return true;
    }
    let val_bytes = usize::from(level_bit_width(max_level)).div_ceil(8);
    let target_le = target_level.to_le_bytes();
    let expected_val: &[u8] = match val_bytes {
        0 => {
            if target_level != 0 {
                return false;
            }
            &[]
        }
        1 => {
            if target_level > u16::from(u8::MAX) {
                return false;
            }
            &target_le[..1]
        }
        2 => &target_le[..2],
        _ => return false,
    };

    let mut rem = count;
    while rem > 0 {
        let mut hdr: u64 = 0;
        let mut shift = 0u32;
        loop {
            let Some((&b, rest)) = rle_bytes.split_first() else {
                return false;
            };
            rle_bytes = rest;
            hdr |= u64::from(b & 0x7f) << shift;
            if (b & 0x80) == 0 {
                break;
            }
            shift += 7;
            if shift >= 35 {
                return false;
            }
        }
        if (hdr & 1) != 0 {
            return false;
        }
        let Ok(run) = usize::try_from(hdr >> 1) else {
            return false;
        };
        if run == 0 {
            return false;
        }
        let Some(val_slice) = rle_bytes.get(..val_bytes) else {
            return false;
        };
        if val_slice != expected_val {
            return false;
        }
        rle_bytes = &rle_bytes[val_bytes..];
        rem = rem.saturating_sub(run);
    }
    true
}

/// Decodes `count` repetition or definition levels (`0..=max_level`) into `Vec<u16>`.
pub(crate) fn decode_levels_u16(
    bytes: &[u8],
    encoding: Encoding,
    max_level: u16,
    count: usize,
) -> VortexResult<Vec<u16>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    if max_level == 0 {
        return Ok(vec![0u16; count]);
    }
    let bw = level_bit_width(max_level);
    match encoding {
        Encoding::RLE => {
            if is_single_rle_level_run(bytes, count, max_level, max_level) {
                return Ok(vec![max_level; count]);
            }
            let buf = HybridRleDecoder::decode_u32(bytes, bw, count)?;
            let mut out = Vec::with_capacity(count);
            for &v in buf.as_slice() {
                let lv = u16::try_from(v)
                    .map_err(|_| vortex_err!("Decoded Parquet level {v} overflows u16"))?;
                vortex_ensure!(
                    lv <= max_level,
                    "Decoded Parquet level {lv} exceeds max_level {max_level}"
                );
                out.push(lv);
            }
            Ok(out)
        }
        #[allow(deprecated)]
        Encoding::BIT_PACKED => {
            let width = usize::from(bw);
            let min_bytes = (count * width).div_ceil(8);
            vortex_ensure!(
                bytes.len() >= min_bytes,
                "Truncated legacy BIT_PACKED levels: need {min_bytes}, have {}",
                bytes.len()
            );
            let mask: u32 = if width == 32 {
                u32::MAX
            } else {
                (1u32 << width) - 1
            };
            let mut out = Vec::with_capacity(count);
            let mut bit_pos = 0usize;
            for _ in 0..count {
                let byte_idx = bit_pos / 8;
                let bit_off = bit_pos % 8;
                let mut acc = u32::from(bytes[byte_idx]) >> bit_off;
                let mut bits_read = 8 - bit_off;
                let mut b_cur = byte_idx + 1;
                while bits_read < width {
                    acc |= u32::from(bytes[b_cur]) << bits_read;
                    bits_read += 8;
                    b_cur += 1;
                }
                let lv = u16::try_from(acc & mask).unwrap_or(u16::MAX);
                vortex_ensure!(
                    lv <= max_level,
                    "Legacy BIT_PACKED level {lv} exceeds max_level {max_level}"
                );
                out.push(lv);
                bit_pos += width;
            }
            Ok(out)
        }
        other => vortex_bail!("Unsupported Parquet level encoding {other:?}"),
    }
}

fn slice_v1_level_stream(
    buf: &Bytes,
    cursor: &mut usize,
    encoding: Encoding,
    bit_width: u8,
    count: usize,
) -> VortexResult<Bytes> {
    match encoding {
        Encoding::RLE => {
            let len_end = cursor
                .checked_add(4)
                .ok_or_else(|| vortex_err!("v1 RLE length offset overflow"))?;
            let Some(len_bytes) = buf.get(*cursor..len_end) else {
                vortex_bail!("Truncated v1 RLE level byte-length header");
            };
            let byte_len = usize::try_from(u32::from_le_bytes([
                len_bytes[0],
                len_bytes[1],
                len_bytes[2],
                len_bytes[3],
            ]))
            .map_err(|e| vortex_err!("v1 RLE level byte-length overflow: {e}"))?;
            let end = len_end
                .checked_add(byte_len)
                .ok_or_else(|| vortex_err!("v1 RLE level end overflow"))?;
            vortex_ensure!(
                end <= buf.len(),
                "v1 RLE level stream ({end}) exceeds page buffer ({})",
                buf.len()
            );
            *cursor = end;
            Ok(buf.slice(len_end..end))
        }
        #[allow(deprecated)]
        Encoding::BIT_PACKED => {
            let byte_len = count
                .checked_mul(usize::from(bit_width))
                .ok_or_else(|| vortex_err!("BIT_PACKED level bit count overflow"))?
                .div_ceil(8);
            let end = cursor
                .checked_add(byte_len)
                .ok_or_else(|| vortex_err!("BIT_PACKED level end overflow"))?;
            vortex_ensure!(
                end <= buf.len(),
                "Legacy BIT_PACKED level stream ({end}) exceeds page buffer ({})",
                buf.len()
            );
            let start = *cursor;
            *cursor = end;
            Ok(buf.slice(start..end))
        }
        other => vortex_bail!("Unsupported v1 Parquet level encoding {other:?}"),
    }
}

fn decode_indexed_page(
    reader: &Arc<SparseChunkReader>,
    col_meta: &ColumnChunkMetaData,
    file_len: u64,
    rg_rows: u64,
    compression: parquet::basic::Compression,
    phys: parquet::basic::Type,
    loc: &PageLocation,
) -> VortexResult<Page> {
    let off = u64::try_from(loc.offset)
        .map_err(|e| vortex_err!("Negative PageLocation offset: {e}"))?;
    let sz = usize::try_from(loc.compressed_page_size)
        .map_err(|e| vortex_err!("Negative PageLocation size: {e}"))?;
    if let Ok(raw) = reader.slice_range(off, sz) {
        if let Some(cached) = DecompressedPageCache::get(file_len, off, compression, phys, &raw) {
            return Ok(cached);
        }
        if let Some(page) = FastPageDecompressor::try_decode_page(&raw, col_meta)? {
            DecompressedPageCache::insert(file_len, off, compression, phys, raw, &page);
            return Ok(page);
        }
    }
    // Fallback for CRC-protected or non-standard page headers:
    let mut stream = PageStream::try_new(
        Arc::clone(reader),
        col_meta,
        rg_rows,
        Some(vec![loc.clone()]),
    )?;
    while let Some(page) = stream.next_page()? {
        if !page.is_dictionary_page() {
            return Ok(page);
        }
    }
    vortex_bail!("Missing indexed Parquet data page at offset {off}")
}

fn clip_runs_to_page(
    rg_runs: &[Range<u64>],
    start_idx: usize,
    page_start: u64,
    page_end: u64,
    page_rows: usize,
) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    for run in &rg_runs[start_idx..] {
        if run.start >= page_end {
            break;
        }
        let lo_u64 = run.start.max(page_start) - page_start;
        let hi_u64 = run.end.min(page_end) - page_start;
        let lo = usize::try_from(lo_u64).unwrap_or(page_rows).min(page_rows);
        let hi = usize::try_from(hi_u64).unwrap_or(page_rows).min(page_rows);
        if lo < hi {
            out.push(lo..hi);
        }
    }
    out
}
