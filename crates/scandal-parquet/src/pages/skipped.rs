//! `RowSet`-driven Parquet dictionary-codes & deferred-UTF8 dictionary decoding (`#152`).
//!
//! Flat materialized column decoding delegates directly to `parquet::arrow::array_reader`
//! ([`super::array_reader`]), while [`SkippedPageDecoder`] handles:
//! 1. **`ParquetDictCodesLeaf` (`Plan::Dict::codes`)**: decoding **only** `u32` dictionary codes
//!    with zero dictionary page I/O and zero Arrow intermediates (`decode_dict_codes_column`).
//! 2. **Deferred-UTF8 `DictArray` (`eager_dict = false` on dictionary `Utf8` columns)**: preserving
//!    Vortex `DictArray` representation while validating UTF-8 strictly on referenced dictionary entries.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use parquet::basic::Encoding;
use parquet::column::page::Page;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::arrays::{ChunkedArray, DictArray, PrimitiveArray};
#[allow(deprecated)]
use vortex_array::builders::builder_with_capacity;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::filter::append_filtered;
use vortex_buffer::{BitBuffer, BitBufferMut, Buffer, BufferAllocatorRef, BufferMut};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use scandal::plan::RowSet;

use super::decompress::{
    PageRangePlanner, PageStream, SharedBoundaryPageCache, SparseChunkReader,
    should_cache_boundary_page,
};
use super::dict::{DecodedDictValues, ParquetDictDecoder};
use super::hybrid_codes::{DefLevelSplitter, HybridRleDecoder, PageValidity, SelectedCodes};
use super::plain::PlainDecoder;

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
    /// Decodes `rows` (`0..window_len` inside `window_range` of `0..rg_rows`) from `slices`
    /// into a Vortex [`ArrayRef`] of `dtype`, preserving `DictArray` with deferred UTF-8 validation.
    #[expect(clippy::too_many_arguments)]
    pub fn decode_column(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dtype: &DType,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&[PageLocation]>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
        shared_dict: Option<&OnceLock<Arc<DecodedDictValues>>>,
    ) -> VortexResult<ArrayRef> {
        Self::decode_column_with_options(
            col_meta,
            descr,
            dtype,
            file_len,
            rg_rows,
            locations,
            window_range,
            rows,
            slices,
            shared_dict,
            false,
        )
    }

    /// Decodes `rows` (`0..window_len` inside `window_range` of `0..rg_rows`) from `slices`.
    ///
    /// Materialized flat columns and `eager_dict = true` columns delegate directly to
    /// `try_decode_flat_column_via_array_reader`; this path handles
    /// deferred-UTF8 `DictArray` columns (`eager_dict = false` with a dictionary page) and empty windows.
    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    pub fn decode_column_with_options(
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dtype: &DType,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&[PageLocation]>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
        shared_dict: Option<&OnceLock<Arc<DecodedDictValues>>>,
        eager_dict: bool,
    ) -> VortexResult<ArrayRef> {
        let bounds = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;
        let locations = locations
            .filter(|l| PageRangePlanner::offset_index_is_sound(l, &bounds, rg_rows))
            .map(Arc::from);
        Self::decode_column_with_cache(
            BufferAllocatorRef::static_ref(),
            col_meta,
            descr,
            dtype,
            file_len,
            rg_rows,
            locations.as_ref(),
            window_range,
            rows,
            slices,
            shared_dict,
            eager_dict,
            None,
            None,
            None,
        )
    }

    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn decode_column_with_cache(
        allocator: &BufferAllocatorRef,
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dtype: &DType,
        file_len: u64,
        rg_rows: u64,
        locations: Option<&Arc<[PageLocation]>>,
        window_range: &Range<u64>,
        rows: &RowSet,
        slices: &[(Range<u64>, Bytes)],
        shared_dict: Option<&OnceLock<Arc<DecodedDictValues>>>,
        eager_dict: bool,
        shared_dict_page: Option<Arc<OnceLock<Page>>>,
        cached_meta: Option<&OnceLock<Arc<ParquetMetaData>>>,
        boundary_page_cache: Option<&Arc<SharedBoundaryPageCache>>,
    ) -> VortexResult<ArrayRef> {
        vortex_ensure!(
            descr.max_rep_level() == 0 && descr.max_def_level() <= 1,
            "ParquetPageDecoder handles flat columns (max_rep_level=0, max_def_level<=1); got rep={}, def={}",
            descr.max_rep_level(),
            descr.max_def_level()
        );

        if let Some(arr) = super::array_reader::try_decode_flat_column_via_array_reader(
            allocator,
            col_meta,
            descr,
            dtype,
            file_len,
            rg_rows,
            locations,
            window_range,
            rows,
            slices,
            eager_dict,
            shared_dict_page.as_ref().map(Arc::clone),
            cached_meta,
            boundary_page_cache.map(Arc::clone),
        )? {
            return Ok(arr);
        }

        let rg_runs = PageRangePlanner::to_rg_row_runs(rows, window_range, rg_rows);
        if rg_runs.is_empty() {
            return Self::empty_column_array(descr, dtype);
        }

        let sound_locs = locations.map(AsRef::as_ref);
        let reader = Arc::new(SparseChunkReader::from_slices(file_len, slices)?);

        let mut local_dict: Option<Arc<DecodedDictValues>> =
            shared_dict.and_then(|cell| cell.get().cloned());
        let mut out_chunks: Vec<ArrayRef> = Vec::new();

        if let Some(locs) = sound_locs {
            let work = Self::collect_indexed_work(locs, rg_rows, &rg_runs)?;
            if work.is_empty() {
                return Self::empty_column_array(descr, dtype);
            }
            let req_bounds = rg_runs
                .first()
                .map(|r| r.start)
                .zip(rg_runs.last().map(|r| r.end));
            for item in &work {
                let page = &Self::load_indexed_page(
                    &reader,
                    col_meta,
                    rg_rows,
                    window_range,
                    req_bounds,
                    item,
                    boundary_page_cache.map(Arc::as_ref),
                )?;
                let chunk = Self::decode_deferred_page(
                    page,
                    item.page_rows,
                    &item.local_runs,
                    col_meta,
                    descr,
                    dtype,
                    rg_rows,
                    &reader,
                    Some(&locs[0]),
                    None,
                    shared_dict,
                    shared_dict_page.as_deref(),
                    &mut local_dict,
                )?;
                out_chunks.push(chunk);
            }
        } else {
            let mut stream = PageStream::try_new(Arc::clone(&reader), col_meta, rg_rows, None)?;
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
                    let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                        &page, descr, dtype,
                    )?);
                    if let Some(cell) = shared_dict {
                        let _ = cell.set(Arc::clone(&decoded));
                    }
                    local_dict = Some(decoded);
                    continue;
                }

                let chunk = Self::decode_deferred_page(
                    &page,
                    page_rows,
                    &local_runs,
                    col_meta,
                    descr,
                    dtype,
                    rg_rows,
                    &reader,
                    None,
                    Some(&mut stream),
                    shared_dict,
                    shared_dict_page.as_deref(),
                    &mut local_dict,
                )?;
                out_chunks.push(chunk);
            }
        }

        match out_chunks.len() {
            0 => Self::empty_column_array(descr, dtype),
            1 => Ok(out_chunks.swap_remove(0)),
            _ => Ok(ChunkedArray::try_new(out_chunks, dtype.clone())?.into_array()),
        }
    }

    #[allow(deprecated)]
    fn empty_column_array(descr: &ColumnDescPtr, dtype: &DType) -> VortexResult<ArrayRef> {
        if descr.physical_type() == parquet::basic::Type::FIXED_LEN_BYTE_ARRAY
            && matches!(dtype, DType::Binary(_))
        {
            let width = usize::try_from(descr.type_length())
                .map_err(|e| vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY length: {e}"))?;
            let pv = if dtype.is_nullable() {
                PageValidity::AllValid(0)
            } else {
                PageValidity::NonNullable(0)
            };
            return PlainDecoder::build_fixed_len_varbin_array(
                Bytes::new(),
                width,
                &pv,
                dtype.is_nullable(),
            );
        }
        Ok(builder_with_capacity(dtype, 0).finish())
    }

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

        if rows.is_bitmap()
            && let Some(locs) = sound_locs
        {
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
            let win_end = window_range.start.saturating_add(effective_win_len);
            let mut fused_codes =
                BufferMut::<u32>::with_capacity(total_sel_rows.saturating_add(16));
            let mut validity_buf: Option<BitBufferMut> = None;
            let mut scratch = BufferMut::<u32>::empty();
            let first = locs
                .partition_point(|loc| loc.first_row_index.cast_unsigned() <= window_range.start)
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
                    None,
                    &item,
                    boundary_page_cache,
                )?;
                vortex_ensure!(
                    page.is_data_page() && usize::try_from(page.num_values())? == item.page_rows,
                    "Parquet dictionary page row count disagrees with offset index"
                );
                let (encoded, validity) =
                    DefLevelSplitter::split_flat_page(&page, descr.max_def_level())?;
                if validity.is_all_present() && mask.true_count() == item.page_rows {
                    Self::append_present_codes(
                        &page,
                        &encoded,
                        item.page_rows,
                        dict_len,
                        &mut fused_codes,
                    )?;
                    if let Some(bits) = &mut validity_buf {
                        bits.append_n(true, item.page_rows);
                    }
                    continue;
                }
                // The unpacker works in blocks of 32. Once the selected
                // positions can touch every block, compact its output in
                // bulk. Null levels still require mapping rows to codes.
                if validity.is_all_present() && mask.true_count() >= item.page_rows.div_ceil(32) {
                    scratch.clear();
                    Self::append_present_codes(
                        &page,
                        &encoded,
                        item.page_rows,
                        None,
                        &mut scratch,
                    )?;
                    let span = &scratch.as_slice()[offset..offset + mask.len()];
                    let start = fused_codes.len();
                    match &mask {
                        Mask::Values(values) => {
                            append_filtered(span, values.selection(), &mut fused_codes)
                        }
                        Mask::AllTrue(_) => fused_codes.extend_from_slice(span),
                        Mask::AllFalse(_) => continue,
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
                    continue;
                }
                if let PageValidity::Nullable {
                    valid,
                    present_count,
                } = &validity
                    && matches!(mask, Mask::AllTrue(_))
                    && offset == 0
                    && mask.len() == item.page_rows
                {
                    scratch.clear();
                    Self::append_present_codes(
                        &page,
                        &encoded,
                        *present_count,
                        dict_len,
                        &mut scratch,
                    )?;
                    let present = scratch.as_slice();
                    let vbits = validity_buf.get_or_insert_with(|| {
                        let mut bits = BitBufferMut::with_capacity(total_sel_rows);
                        bits.append_n(true, fused_codes.len());
                        bits
                    });
                    vbits.append_buffer(valid);
                    let mut p_idx = 0usize;
                    for live in valid.iter() {
                        if live {
                            fused_codes.push(present[p_idx]);
                            p_idx += 1;
                        } else {
                            fused_codes.push(0);
                        }
                    }
                    continue;
                }
                let bits = mask.to_bit_buffer();
                Self::append_selection(
                    &page,
                    &encoded,
                    &validity,
                    bits.set_indices().map(|i| i + offset),
                    dict_len,
                    &mut fused_codes,
                    &mut validity_buf,
                    None,
                )?;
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
                let new_validity = || {
                    let mut bits = BitBufferMut::with_capacity(total_sel_rows);
                    bits.append_n(true, prior);
                    bits
                };
                if runs.len() == 1 && runs[0] == (0..page_rows) {
                    let (encoded, levels) =
                        DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                    scratch.clear();
                    Self::append_present_codes(
                        page,
                        &encoded,
                        levels.present_count(),
                        dict_len,
                        if levels.is_all_present() {
                            &mut fused_codes
                        } else {
                            &mut scratch
                        },
                    )?;
                    if let PageValidity::Nullable { valid, .. } = levels {
                        let bits = validity_buf.get_or_insert_with(new_validity);
                        let mut present = scratch.as_slice().iter();
                        for live in valid.iter() {
                            bits.append(live);
                            fused_codes.push(if live {
                                *present.next().ok_or_else(|| {
                                    vortex_err!("Missing non-null dictionary code")
                                })?
                            } else {
                                0
                            });
                        }
                        debug_assert!(present.next().is_none());
                        return Ok(());
                    }
                } else {
                    let (codes, bits, _) =
                        Self::decode_selected_dict_codes(page, descr, runs, dict_len, false)?;
                    fused_codes.extend_from_slice(codes.as_slice());
                    if let Some(bits) = bits {
                        validity_buf
                            .get_or_insert_with(new_validity)
                            .append_buffer(&bits);
                        return Ok(());
                    }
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
                    None,
                    item,
                    boundary_page_cache,
                )?;
                append_page(page, item.page_rows, &item.local_runs)?;
            }
        } else {
            let mut stream = PageStream::try_new(reader, col_meta, rg_rows, None)?;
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
        req_bounds: Option<(u64, u64)>,
        item: &PlannedPageWork<'_>,
        boundary_page_cache: Option<&SharedBoundaryPageCache>,
    ) -> VortexResult<Page> {
        let cache = boundary_page_cache.filter(|_| {
            should_cache_boundary_page(
                item.page_start,
                item.page_end,
                rg_rows,
                window_range,
                req_bounds,
            )
        });
        PageStream::indexed_page(reader, col_meta, rg_rows, item.loc, cache)
    }

    #[expect(clippy::too_many_arguments)]
    fn decode_deferred_page(
        page: &Page,
        page_rows: usize,
        local_runs: &[Range<usize>],
        col_meta: &ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        dtype: &DType,
        rg_rows: u64,
        reader: &Arc<SparseChunkReader>,
        first_data_loc: Option<&PageLocation>,
        stream_opt: Option<&mut PageStream>,
        shared_dict: Option<&OnceLock<Arc<DecodedDictValues>>>,
        shared_dict_page: Option<&OnceLock<Page>>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
    ) -> VortexResult<ArrayRef> {
        let is_full_page = local_runs.len() == 1 && local_runs[0] == (0..page_rows);
        let uses_dict = matches!(
            page.encoding(),
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        );

        let dict_ref: Option<&DecodedDictValues> = if uses_dict {
            if local_dict.is_none() {
                let decoded = if let Some(cached_page) = shared_dict_page.and_then(|c| c.get()) {
                    Arc::new(ParquetDictDecoder::decode_dictionary_page(
                        cached_page,
                        descr,
                        dtype,
                    )?)
                } else {
                    let def_page = if let Some(stream) = stream_opt {
                        stream.take_deferred_dictionary()?
                    } else if let Some(loc0) = first_data_loc {
                        PageStream::decode_dictionary_only(
                            Arc::clone(reader),
                            col_meta,
                            rg_rows,
                            loc0.clone(),
                        )?
                    } else {
                        None
                    }
                    .ok_or_else(|| {
                        vortex_err!("Dictionary-encoded Parquet data page has no dictionary page")
                    })?;
                    if let Some(cell) = shared_dict_page {
                        let _ = cell.set(def_page.clone());
                    }
                    Arc::new(ParquetDictDecoder::decode_dictionary_page(
                        &def_page, descr, dtype,
                    )?)
                };
                if let Some(cell) = shared_dict {
                    let _ = cell.set(Arc::clone(&decoded));
                }
                *local_dict = Some(decoded);
            }
            local_dict.as_deref()
        } else {
            None
        };

        if let Some(dict) = dict_ref {
            if is_full_page {
                return ParquetDictDecoder::decode_data_page(page, descr, dict, dtype);
            }
            let collect_present_sel = dict.needs_present_codes_for_validation();
            let (sel_codes, sel_validity, present_sel_codes) = Self::decode_selected_dict_codes(
                page,
                descr,
                local_runs,
                Some(dict.len()),
                collect_present_sel,
            )?;
            let values = dict.resolve_values_for_codes(&present_sel_codes)?;
            let validity = match sel_validity {
                Some(bits) => Validity::from(bits),
                None if dtype.is_nullable() => Validity::AllValid,
                None => Validity::NonNullable,
            };
            let codes_arr = PrimitiveArray::new(sel_codes, validity).into_array();
            return Ok(DictArray::try_new(codes_arr, values)?.into_array());
        }

        // Plain/fallback page inside a mixed-dictionary `Utf8` column chunk (`eager_dict = false`).
        let full_page = PlainDecoder::decode_data_page(page, descr, dtype)?;
        if is_full_page {
            return Ok(full_page);
        }
        if local_runs.len() == 1 {
            return full_page.slice(local_runs[0].clone());
        }
        let mut parts = Vec::with_capacity(local_runs.len());
        for r in local_runs {
            parts.push(full_page.slice(r.clone())?);
        }
        Ok(ChunkedArray::try_new(parts, dtype.clone())?.into_array())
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
    #[expect(clippy::too_many_arguments)]
    fn append_selection(
        page: &Page,
        encoded: &[u8],
        levels: &PageValidity,
        rows: impl Iterator<Item = usize>,
        dict_len: Option<usize>,
        out: &mut BufferMut<u32>,
        validity: &mut Option<BitBufferMut>,
        mut selected: Option<&mut Vec<u32>>,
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
            if let Some(sel) = selected.as_mut() {
                sel.push(code);
            }
            out.push(code);
        }
        Ok(())
    }

    fn decode_selected_dict_codes(
        page: &Page,
        descr: &ColumnDescPtr,
        local_runs: &[Range<usize>],
        dict_len: Option<usize>,
        collect_present_sel: bool,
    ) -> VortexResult<(Buffer<u32>, Option<BitBuffer>, Vec<u32>)> {
        let (encoded_codes, page_valid) =
            DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
        if page_valid.is_all_present()
            && local_runs.len() == 1
            && local_runs[0].len() * 4 >= page_valid.logical_len()
        {
            let run = &local_runs[0];
            let mut all_codes = BufferMut::<u32>::with_capacity(page_valid.logical_len());
            Self::append_present_codes(
                page,
                &encoded_codes,
                page_valid.present_count(),
                None,
                &mut all_codes,
            )?;
            let sliced = all_codes.freeze().slice(run.clone());
            if let Some(len) = dict_len {
                vortex_ensure!(
                    sliced.as_slice().iter().all(|&code| (code as usize) < len),
                    "Selected dictionary code out of bounds"
                );
            }
            let present_sel = if collect_present_sel {
                sliced.as_slice().to_vec()
            } else {
                Vec::new()
            };
            return Ok((sliced, None, present_sel));
        }
        let sel_len: usize = local_runs.iter().map(Range::len).sum();
        let mut out_codes = BufferMut::with_capacity(sel_len);
        let mut validity = None;
        let mut present_sel = Vec::new();
        Self::append_selection(
            page,
            &encoded_codes,
            &page_valid,
            local_runs.iter().cloned().flatten(),
            dict_len,
            &mut out_codes,
            &mut validity,
            collect_present_sel.then_some(&mut present_sel),
        )?;
        let validity = validity.map(BitBufferMut::freeze);
        Ok((out_codes.freeze(), validity, present_sel))
    }
}
