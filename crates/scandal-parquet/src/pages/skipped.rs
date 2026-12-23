//! `RowSet`-driven Parquet dictionary-codes decoding (`#152`).
//!
//! Flat materialized column decoding delegates directly to `parquet::arrow::array_reader`
//! ([`super::array_reader`]), while [`SkippedPageDecoder`] handles **`ParquetDictCodesLeaf`
//! (`Plan::Dict::codes`)**: decoding **only** `u32` dictionary codes with zero dictionary page
//! I/O and zero Arrow intermediates (`decode_dict_codes_column`).

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::Encoding;
use parquet::column::page::Page;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::arrays::PrimitiveArray;
#[allow(deprecated)]
use vortex_array::builders::builder_with_capacity;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::filter::append_filtered;
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use scandal::cache::BoundaryPageCache;
use scandal::plan::RowSet;

use super::decompress::{
    PageRangePlanner, PageStream, SequentialPageStream, SharedBoundaryPageCache, SparseChunkReader,
};
use super::hybrid_codes::{
    DefLevelSplitter, HybridRleDecoder, PageValidity, SelectedCodes, scatter_slice_into,
};

/// Compatibility name for the unified flat column decoder.
pub use super::ParquetPageDecoder as SkippedPageDecoder;

struct PlannedPageWork<'a> {
    loc: &'a PageLocation,
    page_start: u64,
    page_end: u64,
    page_rows: usize,
    local_runs: Vec<Range<usize>>,
}

impl super::ParquetPageDecoder {
    /// Decodes **only** `u32` dictionary codes (`PrimitiveArray`) for `rows` inside `window_range`,
    /// skipping the dictionary page completely (`0` dict I/O & `0` dict decode!).
    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    pub fn decode_dict_codes_column(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dict_len: Option<usize>,
        nullable_codes: bool,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&[PageLocation]>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
    ) -> VortexResult<ArrayRef> {
        let bounds = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;
        let locations =
            locations.filter(|l| PageRangePlanner::offset_index_is_sound(l, &bounds, rg_rows));
        Self::decode_dict_codes_column_with_cache_id(
            col_meta,
            descr,
            dict_len,
            nullable_codes,
            file_len,
            rg_rows,
            locations,
            window_range,
            rows,
            slices,
            None,
        )
    }

    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn decode_dict_codes_column_with_cache_id(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dict_len: Option<usize>,
        nullable_codes: bool,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&[PageLocation]>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
        boundary_page_cache: Option<&SharedBoundaryPageCache>,
    ) -> VortexResult<ArrayRef> {
        let codes_dtype = DType::Primitive(
            PType::U32,
            if nullable_codes {
                Nullability::Nullable
            } else {
                Nullability::NonNullable
            },
        );
        let sound_locs = locations;
        let reader = Arc::new(SparseChunkReader::from_slices(file_len, slices)?);

        if rows.is_bitmap() {
            let win_len = window_range.end.saturating_sub(window_range.start);
            if rows.is_empty() || win_len == 0 || window_range.start >= rg_rows {
                return Ok(builder_with_capacity(&codes_dtype, 0).finish());
            }
            let effective_win_len = win_len.min(rg_rows - window_range.start);
            let Some(local_mask) = rows.slice_to_mask(0..effective_win_len) else {
                return Ok(builder_with_capacity(&codes_dtype, 0).finish());
            };
            let total_sel_rows = local_mask.true_count();
            if total_sel_rows == 0 {
                return Ok(builder_with_capacity(&codes_dtype, 0).finish());
            }
            let last_rel = u64::try_from(local_mask.last().unwrap_or(0))
                .unwrap_or(0)
                .saturating_add(1);
            let win_end = window_range
                .start
                .saturating_add(effective_win_len)
                .min(window_range.start.saturating_add(last_rel));
            let mut fused_codes =
                BufferMut::<u32>::with_capacity(total_sel_rows.saturating_add(16));
            let mut validity_buf: Option<BitBufferMut> = None;
            let mut scratch = BufferMut::<u32>::empty();

            let mut append_masked_page =
                |page: &Page, page_rows: usize, offset: usize, mask: Mask| -> VortexResult<()> {
                    vortex_ensure!(
                        page.is_data_page() && usize::try_from(page.num_values())? == page_rows,
                        "Parquet dictionary page row count disagrees with planned rows"
                    );
                    let (encoded, validity) =
                        DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                    if validity.is_all_present() && mask.true_count() == page_rows {
                        Self::append_present_codes(
                            page,
                            &encoded,
                            page_rows,
                            dict_len,
                            &mut fused_codes,
                        )?;
                        if let Some(bits) = &mut validity_buf {
                            bits.append_n(true, page_rows);
                        }
                        return Ok(());
                    }
                    let unpack_end = offset + mask.len();
                    // The unpacker works in blocks of 32. Once the selected
                    // positions can touch every block in `0..unpack_end`, compact its
                    // output in bulk into the reusable `scratch` buffer.
                    if validity.is_all_present() && mask.true_count() >= unpack_end.div_ceil(32) {
                        scratch.clear();
                        Self::append_present_codes(page, &encoded, unpack_end, None, &mut scratch)?;
                        let span = &scratch.as_slice()[offset..unpack_end];
                        let start = fused_codes.len();
                        match &mask {
                            Mask::Values(values) => {
                                append_filtered(span, values.selection(), &mut fused_codes)
                            }
                            Mask::AllTrue(_) => fused_codes.extend_from_slice(span),
                            Mask::AllFalse(_) => return Ok(()),
                        }
                        if let Some(len) = dict_len {
                            vortex_ensure!(
                                fused_codes.as_slice()[start..]
                                    .iter()
                                    .all(|&code| (code as usize) < len),
                                "Selected dictionary code out of bounds"
                            );
                        }
                        if let Some(bits) = &mut validity_buf {
                            bits.append_n(true, mask.true_count());
                        }
                        return Ok(());
                    }
                    if let PageValidity::Nullable { valid, .. } = &validity
                        && matches!(mask, Mask::AllTrue(_))
                        && offset == 0
                        && mask.len() == page_rows
                    {
                        append_nullable_full_page(
                            page,
                            &encoded,
                            valid,
                            dict_len,
                            total_sel_rows,
                            &mut fused_codes,
                            &mut validity_buf,
                            &mut scratch,
                        )?;
                        return Ok(());
                    }
                    let bits = mask.to_bit_buffer();
                    Self::append_selection(
                        page,
                        &encoded,
                        &validity,
                        bits.set_indices().map(|i| i + offset),
                        dict_len,
                        &mut fused_codes,
                        &mut validity_buf,
                    )
                };

            if let Some(locs) = sound_locs {
                let first = locs
                    .partition_point(|loc| {
                        loc.first_row_index.cast_unsigned() <= window_range.start
                    })
                    .saturating_sub(1);
                for (page_idx, loc) in locs.iter().enumerate().skip(first) {
                    let page_start = u64::try_from(loc.first_row_index).unwrap_or(0);
                    if page_start >= win_end {
                        break;
                    }
                    let page_end = locs
                        .get(page_idx + 1)
                        .and_then(|n| u64::try_from(n.first_row_index).ok())
                        .unwrap_or(rg_rows);
                    let abs_lo = page_start.max(window_range.start);
                    let abs_hi = page_end.min(win_end);
                    if abs_lo >= abs_hi {
                        continue;
                    }
                    let local_span = (abs_lo - window_range.start)..(abs_hi - window_range.start);
                    let Some(mask) = rows.slice_to_mask(local_span) else {
                        continue;
                    };
                    if mask.all_false() {
                        continue;
                    }
                    let offset = usize::try_from(abs_lo - page_start)?;
                    let item = PlannedPageWork {
                        loc,
                        page_start,
                        page_end,
                        page_rows: usize::try_from(page_end - page_start)?,
                        local_runs: Vec::new(),
                    };
                    let page = Self::load_indexed_page(
                        &reader,
                        col_meta,
                        rg_rows,
                        window_range,
                        &item,
                        boundary_page_cache,
                    )?;
                    append_masked_page(&page, item.page_rows, offset, mask)?;
                }
            } else {
                let mut stream =
                    SequentialPageStream::try_new_data_only(reader, col_meta, rg_rows)?;
                let mut page_row_cursor = 0u64;
                while let Some(peek) = stream.peek_next()? {
                    if peek.is_dictionary {
                        stream.skip_next()?;
                        continue;
                    }
                    if page_row_cursor >= win_end {
                        break;
                    }
                    let page_start = page_row_cursor;
                    let page_end = page_start.saturating_add(peek.num_rows);
                    page_row_cursor = page_end;
                    let abs_lo = page_start.max(window_range.start);
                    let abs_hi = page_end.min(win_end);
                    if abs_lo >= abs_hi {
                        stream.skip_next()?;
                        continue;
                    }
                    let local_span = (abs_lo - window_range.start)..(abs_hi - window_range.start);
                    let Some(mask) = rows.slice_to_mask(local_span) else {
                        stream.skip_next()?;
                        continue;
                    };
                    if mask.all_false() {
                        stream.skip_next()?;
                        continue;
                    }
                    let Some(page) = stream.next_page()? else {
                        break;
                    };
                    if page.is_dictionary_page() {
                        continue;
                    }
                    let page_rows = usize::try_from(peek.num_rows)
                        .map_err(|e| vortex_err!("Page row count overflow: {e}"))?;
                    let offset = usize::try_from(abs_lo - page_start)?;
                    append_masked_page(&page, page_rows, offset, mask)?;
                }
            }
            debug_assert_eq!(fused_codes.len(), total_sel_rows);
            debug_assert!(
                validity_buf
                    .as_ref()
                    .is_none_or(|bits| bits.len() == fused_codes.len())
            );
            let final_val = match validity_buf {
                Some(b) => Validity::from(b.freeze()),
                None if nullable_codes => Validity::AllValid,
                None => Validity::NonNullable,
            };
            return Ok(PrimitiveArray::new(fused_codes.freeze(), final_val).into_array());
        }

        let rg_runs = PageRangePlanner::to_rg_row_runs(rows, window_range, rg_rows);
        if rg_runs.is_empty() {
            return Ok(builder_with_capacity(&codes_dtype, 0).finish());
        }

        let total_sel_rows: usize = rg_runs
            .iter()
            .map(|r| usize::try_from(r.end.saturating_sub(r.start)).unwrap_or(0))
            .sum();
        let mut fused_codes = BufferMut::<u32>::with_capacity(total_sel_rows);
        let mut validity_buf: Option<BitBufferMut> = None;
        let mut scratch = BufferMut::<u32>::empty();

        // Indexed reads and streaming reads differ only in how they find the page.
        let mut append_page =
            |page: &Page, page_rows: usize, runs: &[Range<usize>]| -> VortexResult<()> {
                vortex_ensure!(
                    page.is_data_page() && usize::try_from(page.num_values())? == page_rows,
                    "Parquet dictionary page row count disagrees with planned rows"
                );
                let prior = fused_codes.len();
                if runs.len() == 1 && runs[0] == (0..page_rows) {
                    let (encoded, levels) =
                        DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                    if let PageValidity::Nullable { valid, .. } = &levels {
                        append_nullable_full_page(
                            page,
                            &encoded,
                            valid,
                            dict_len,
                            total_sel_rows,
                            &mut fused_codes,
                            &mut validity_buf,
                            &mut scratch,
                        )?;
                        return Ok(());
                    }
                    Self::append_present_codes(
                        page,
                        &encoded,
                        levels.present_count(),
                        dict_len,
                        &mut fused_codes,
                    )?;
                } else {
                    return Self::append_selected_dict_codes(
                        page,
                        descr,
                        runs,
                        dict_len,
                        &mut scratch,
                        &mut fused_codes,
                        &mut validity_buf,
                    );
                }
                if let Some(bits) = &mut validity_buf {
                    bits.append_n(true, fused_codes.len() - prior);
                }
                Ok(())
            };

        if let Some(locs) = sound_locs {
            let work = Self::collect_indexed_work(locs, rg_rows, &rg_runs)?;
            if work.is_empty() {
                return Ok(builder_with_capacity(&codes_dtype, 0).finish());
            }
            for item in &work {
                let page = &Self::load_indexed_page(
                    &reader,
                    col_meta,
                    rg_rows,
                    window_range,
                    item,
                    boundary_page_cache,
                )?;
                append_page(page, item.page_rows, &item.local_runs)?;
            }
        } else {
            let mut stream = SequentialPageStream::try_new_data_only(reader, col_meta, rg_rows)?;
            let mut page_row_cursor = 0u64;
            let mut run_idx = 0usize;
            let last_needed_row = rg_runs.last().map_or(0, |r| r.end);

            while let Some(peek) = stream.peek_next()? {
                if peek.is_dictionary {
                    stream.skip_next()?;
                    continue;
                }
                if page_row_cursor >= last_needed_row {
                    break;
                }
                let page_start = page_row_cursor;
                let page_end = page_start.saturating_add(peek.num_rows);
                page_row_cursor = page_end;

                while run_idx < rg_runs.len() && rg_runs[run_idx].end <= page_start {
                    run_idx += 1;
                }
                if run_idx >= rg_runs.len() {
                    break;
                }

                let page_rows = usize::try_from(peek.num_rows)
                    .map_err(|e| vortex_err!("Page row count overflow: {e}"))?;
                let local_runs =
                    Self::clip_runs_to_page(&rg_runs, run_idx, page_start, page_end, page_rows);

                if local_runs.is_empty() {
                    stream.skip_next()?;
                    continue;
                }
                let Some(page) = stream.next_page()? else {
                    break;
                };
                if page.is_dictionary_page() {
                    continue;
                }

                append_page(&page, page_rows, &local_runs)?;
            }
        }
        vortex_ensure!(
            fused_codes.len() == total_sel_rows,
            "Incomplete Parquet dictionary code selection"
        );
        debug_assert!(
            validity_buf
                .as_ref()
                .is_none_or(|bits| bits.len() == fused_codes.len())
        );
        let validity = match validity_buf {
            Some(b) => Validity::from(b.freeze()),
            None if nullable_codes => Validity::AllValid,
            None => Validity::NonNullable,
        };
        Ok(PrimitiveArray::new(fused_codes.freeze(), validity).into_array())
    }

    #[inline]
    fn clip_runs_to_page(
        rg_runs: &[Range<u64>],
        start_run_idx: usize,
        page_start: u64,
        page_end: u64,
        page_rows: usize,
    ) -> Vec<Range<usize>> {
        let mut local_runs: Vec<Range<usize>> = Vec::new();
        let mut probe = start_run_idx;
        while probe < rg_runs.len() && rg_runs[probe].start < page_end {
            let ov_lo = rg_runs[probe].start.max(page_start) - page_start;
            let ov_hi = rg_runs[probe].end.min(page_end) - page_start;
            if ov_lo < ov_hi {
                local_runs.push(
                    usize::try_from(ov_lo).unwrap_or(0)
                        ..usize::try_from(ov_hi).unwrap_or(page_rows),
                );
            }
            if rg_runs[probe].end <= page_end {
                probe += 1;
            } else {
                break;
            }
        }
        local_runs
    }

    fn collect_indexed_work<'a>(
        locs: &'a [PageLocation],
        rg_rows: u64,
        rg_runs: &[Range<u64>],
    ) -> VortexResult<Vec<PlannedPageWork<'a>>> {
        if locs.is_empty() || rg_runs.is_empty() {
            return Ok(Vec::new());
        }
        let first_needed = rg_runs[0].start;
        let last_needed = rg_runs.last().map_or(0, |r| r.end);
        let start_p = locs
            .partition_point(|l| u64::try_from(l.first_row_index).unwrap_or(0) <= first_needed)
            .saturating_sub(1);

        let mut work = Vec::new();
        let mut run_idx = 0usize;
        for (offset_i, loc) in locs[start_p..].iter().enumerate() {
            let p_idx = start_p + offset_i;
            let page_start = u64::try_from(loc.first_row_index).unwrap_or(0);
            if page_start >= last_needed {
                break;
            }
            let page_end = locs
                .get(p_idx + 1)
                .and_then(|n| u64::try_from(n.first_row_index).ok())
                .unwrap_or(rg_rows);
            while run_idx < rg_runs.len() && rg_runs[run_idx].end <= page_start {
                run_idx += 1;
            }
            if run_idx >= rg_runs.len() {
                break;
            }
            let page_rows = usize::try_from(page_end.saturating_sub(page_start))
                .map_err(|e| vortex_err!("Page row count overflow: {e}"))?;
            let local_runs =
                Self::clip_runs_to_page(rg_runs, run_idx, page_start, page_end, page_rows);
            if !local_runs.is_empty() {
                work.push(PlannedPageWork {
                    loc,
                    page_start,
                    page_end,
                    page_rows,
                    local_runs,
                });
            }
        }
        Ok(work)
    }

    fn load_indexed_page(
        reader: &Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        rg_rows: u64,
        window_range: &Range<u64>,
        item: &PlannedPageWork<'_>,
        boundary_page_cache: Option<&SharedBoundaryPageCache>,
    ) -> VortexResult<Page> {
        let cache = boundary_page_cache.filter(|_| {
            BoundaryPageCache::<Page>::should_cache(
                item.page_start..item.page_end,
                rg_rows,
                window_range,
                None,
            )
        });
        PageStream::indexed_page(reader, col_meta, rg_rows, item.loc, cache)
    }

    #[allow(deprecated)]
    pub(super) fn append_present_codes(
        page: &Page,
        encoded: &[u8],
        count: usize,
        dict_len: Option<usize>,
        out: &mut BufferMut<u32>,
    ) -> VortexResult<()> {
        if count == 0 {
            return Ok(());
        }
        vortex_ensure!(
            matches!(
                page.encoding(),
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
            ),
            "Expected dictionary-encoded Parquet data page"
        );
        let (&width, stream) = encoded
            .split_first()
            .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
        HybridRleDecoder::decode_u32_append(stream, width, count, dict_len, out)
    }

    #[allow(deprecated)]
    fn append_selection(
        page: &Page,
        encoded: &[u8],
        levels: &PageValidity,
        rows: impl Iterator<Item = usize>,
        dict_len: Option<usize>,
        out: &mut BufferMut<u32>,
        validity: &mut Option<BitBufferMut>,
    ) -> VortexResult<()> {
        vortex_ensure!(
            matches!(
                page.encoding(),
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
            ),
            "Expected dictionary-encoded Parquet data page"
        );
        let count = levels.present_count();
        let mut codes = SelectedCodes::new(if count == 0 { &[0] } else { encoded }, count)?;
        let mut prior = 0;
        let mut position = 0;
        for row in rows {
            vortex_ensure!(
                row >= prior && row < levels.logical_len(),
                "Invalid selected dictionary row"
            );
            if let PageValidity::Nullable { valid, .. } = levels {
                position += valid.count_range(prior, row);
                prior = row + 1;
                if !valid.value(row) {
                    validity
                        .get_or_insert_with(|| {
                            let mut bits = BitBufferMut::with_capacity(out.len() + 1);
                            bits.append_n(true, out.len());
                            bits
                        })
                        .append(false);
                    out.push(0);
                    continue;
                }
            } else {
                position = row;
                prior = row + 1;
            }
            let code = codes.code(position)?;
            position += 1;
            vortex_ensure!(
                dict_len.is_none_or(|len| (code as usize) < len),
                "Dictionary code {code} out of bounds"
            );
            if let Some(bits) = validity.as_mut() {
                bits.append(true);
            }
            out.push(code);
        }
        Ok(())
    }

    fn append_selected_dict_codes(
        page: &Page,
        descr: &ColumnDescPtr,
        local_runs: &[Range<usize>],
        dict_len: Option<usize>,
        scratch: &mut BufferMut<u32>,
        out_codes: &mut BufferMut<u32>,
        validity_buf: &mut Option<BitBufferMut>,
    ) -> VortexResult<()> {
        let (encoded_codes, page_valid) =
            DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
        let sel_len: usize = local_runs.iter().map(Range::len).sum();
        let unpack_end = local_runs.last().map_or(0, |r| r.end);
        if page_valid.is_all_present() && sel_len >= unpack_end.div_ceil(32) {
            scratch.clear();
            Self::append_present_codes(page, &encoded_codes, unpack_end, None, scratch)?;
            let all = scratch.as_slice();
            let start = out_codes.len();
            for run in local_runs {
                out_codes.extend_from_slice(&all[run.clone()]);
            }
            if let Some(len) = dict_len {
                vortex_ensure!(
                    out_codes.as_slice()[start..]
                        .iter()
                        .all(|&code| (code as usize) < len),
                    "Selected dictionary code out of bounds"
                );
            }
            if let Some(bits) = validity_buf {
                bits.append_n(true, sel_len);
            }
            return Ok(());
        }
        Self::append_selection(
            page,
            &encoded_codes,
            &page_valid,
            local_runs.iter().cloned().flatten(),
            dict_len,
            out_codes,
            validity_buf,
        )
    }
}

#[expect(clippy::too_many_arguments)]
fn append_nullable_full_page(
    page: &Page,
    encoded: &Bytes,
    valid: &BitBuffer,
    dict_len: Option<usize>,
    total_sel_rows: usize,
    fused_codes: &mut BufferMut<u32>,
    validity_buf: &mut Option<BitBufferMut>,
    scratch: &mut BufferMut<u32>,
) -> VortexResult<()> {
    scratch.clear();
    super::ParquetPageDecoder::append_present_codes(
        page,
        encoded,
        valid.true_count(),
        dict_len,
        scratch,
    )?;
    let present = scratch.as_slice();
    let vbits = validity_buf.get_or_insert_with(|| {
        let mut bits = BitBufferMut::with_capacity(total_sel_rows);
        bits.append_n(true, fused_codes.len());
        bits
    });
    vbits.append_buffer(valid);
    scatter_slice_into(valid, present, fused_codes);
    Ok(())
}
