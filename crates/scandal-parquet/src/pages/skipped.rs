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
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{Bool, ChunkedArray, DictArray, Primitive, PrimitiveArray};
#[allow(deprecated)]
use vortex_array::builders::builder_with_capacity;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BitBufferMut, Buffer, BufferMut};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use scandal::plan::RowSet;

use super::decompress::{
    FastPageDecompressor, PageRangePlanner, PageStream, SharedBoundaryPageCache, SparseChunkReader,
    row_set_overlaps_range, should_cache_boundary_page,
};
use super::dict::{DecodedDictValues, ParquetDictDecoder};
use super::hybrid_codes::{DefLevelSplitter, HybridRleDecoder, PageValidity};
use super::plain::PlainDecoder;

struct PlannedPageWork {
    loc: PageLocation,
    page_start: u64,
    page_end: u64,
    page_rows: usize,
    local_runs: Vec<Range<usize>>,
}

/// Stateless `RowSet`-driven skipped Parquet dictionary-codes and deferred-UTF8 `DictArray` decoder.
#[derive(Debug, Default)]
pub struct SkippedPageDecoder;

impl SkippedPageDecoder {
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
        Self::decode_column_with_cache(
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
            eager_dict,
            None,
        )
    }

    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn decode_column_with_cache(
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
        boundary_page_cache: Option<&Arc<SharedBoundaryPageCache>>,
    ) -> VortexResult<ArrayRef> {
        vortex_ensure!(
            descr.max_rep_level() == 0 && descr.max_def_level() <= 1,
            "SkippedPageDecoder handles flat columns (max_rep_level=0, max_def_level<=1); got rep={}, def={}",
            descr.max_rep_level(),
            descr.max_def_level()
        );

        if let Some(arr) = super::array_reader::try_decode_flat_column_via_array_reader(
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
            None,
            None,
            None,
            boundary_page_cache.map(Arc::clone),
        )? {
            return Ok(arr);
        }

        let chunk_range = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;
        let rg_runs = PageRangePlanner::to_rg_row_runs(rows, window_range, rg_rows);
        if rg_runs.is_empty() {
            return Self::empty_column_array(descr, dtype);
        }

        let sound_locs =
            locations.filter(|l| PageRangePlanner::offset_index_is_sound(l, &chunk_range, rg_rows));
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
            let pages = Self::load_indexed_pages(
                &reader,
                col_meta,
                rg_rows,
                window_range,
                req_bounds,
                &work,
                boundary_page_cache.map(Arc::as_ref),
            )?;
            for (item, page) in work.iter().zip(pages.iter()) {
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
        let chunk_range = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;
        let sound_locs =
            locations.filter(|l| PageRangePlanner::offset_index_is_sound(l, &chunk_range, rg_rows));
        let reader = Arc::new(SparseChunkReader::from_slices(file_len, slices)?);

        if matches!(rows, RowSet::Bitmap { .. })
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
            let mut work: Vec<PlannedPageWork> = Vec::new();
            let mut page_spans: Vec<(Range<u64>, usize, usize)> = Vec::new();
            for (page_idx, loc) in locs.iter().enumerate() {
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
                if row_set_overlaps_range(rows, local_span.clone()) {
                    let page_rows = usize::try_from(page_end.saturating_sub(page_start))
                        .map_err(|e| vortex_err!("Page row count overflow: {e}"))?;
                    let page_offset = usize::try_from(abs_lo - page_start)
                        .map_err(|e| vortex_err!("Page offset overflow: {e}"))?;
                    let span_len = usize::try_from(abs_hi - abs_lo)
                        .map_err(|e| vortex_err!("Page span length overflow: {e}"))?;
                    work.push(PlannedPageWork {
                        loc: loc.clone(),
                        page_start,
                        page_end,
                        page_rows,
                        local_runs: Vec::new(),
                    });
                    page_spans.push((local_span, page_offset, span_len));
                }
            }
            if work.is_empty() {
                return Ok(builder_with_capacity(&codes_dtype, 0).finish());
            }
            let pages = Self::load_indexed_pages(
                &reader,
                col_meta,
                rg_rows,
                window_range,
                None,
                &work,
                boundary_page_cache,
            )?;
            let mut fused_codes = BufferMut::<u32>::with_capacity(total_sel_rows);
            let mut validity_buf: Option<vortex_buffer::BitBufferMut> = None;
            let mut page_codes_scratch = BufferMut::<u32>::empty();
            for ((item, page), (local_span, page_offset, span_len)) in
                work.iter().zip(pages.iter()).zip(page_spans.iter())
            {
                let page_offset = *page_offset;
                let span_len = *span_len;
                let Some(mask) = rows.slice_to_mask(local_span.clone()) else {
                    continue;
                };
                match &mask {
                    vortex_mask::Mask::AllFalse(_) => continue,
                    vortex_mask::Mask::AllTrue(_) => {
                        let (enc_codes, pv) =
                            DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                        if pv.is_all_present() && page_offset == 0 && span_len == item.page_rows {
                            let present = pv.present_count();
                            if present > 0 {
                                let prior_len = fused_codes.len();
                                let (&bw, stream) = enc_codes
                                    .split_first()
                                    .ok_or_else(|| vortex_err!("Empty Parquet dict code stream"))?;
                                HybridRleDecoder::decode_u32_append(
                                    stream,
                                    bw,
                                    present,
                                    dict_len,
                                    &mut fused_codes,
                                )?;
                                if let Some(b) = validity_buf.as_mut() {
                                    b.append_n(true, fused_codes.len() - prior_len);
                                }
                            }
                            continue;
                        }
                        let prior_len = fused_codes.len();
                        let decoded = ParquetDictDecoder::decode_codes_only(
                            page,
                            descr,
                            dict_len,
                            nullable_codes,
                        )?;
                        let prim = decoded.as_opt::<Primitive>().ok_or_else(|| {
                            vortex_err!("Expected PrimitiveArray from decode_codes_only")
                        })?;
                        let codes_slice = prim.as_slice::<u32>();
                        let end = (page_offset + span_len).min(codes_slice.len());
                        let slice_range = page_offset.min(end)..end;
                        let slice_len = slice_range.len();
                        fused_codes.extend_from_slice(&codes_slice[slice_range.clone()]);
                        let prim_val = prim.validity()?;
                        match &prim_val {
                            Validity::NonNullable | Validity::AllValid => {
                                if let Some(b) = validity_buf.as_mut() {
                                    b.append_n(true, slice_len);
                                }
                            }
                            Validity::AllInvalid => {
                                let b = validity_buf.get_or_insert_with(|| {
                                    let mut nb =
                                        vortex_buffer::BitBufferMut::with_capacity(total_sel_rows);
                                    nb.append_n(true, prior_len);
                                    nb
                                });
                                b.append_n(false, slice_len);
                            }
                            Validity::Array(arr) => {
                                let b = validity_buf.get_or_insert_with(|| {
                                    let mut nb =
                                        vortex_buffer::BitBufferMut::with_capacity(total_sel_rows);
                                    nb.append_n(true, prior_len);
                                    nb
                                });
                                let bool_arr = arr
                                    .as_opt::<Bool>()
                                    .ok_or_else(|| vortex_err!("Expected Bool validity array"))?;
                                let v_bits = bool_arr.to_bit_buffer();
                                for i in slice_range {
                                    b.append(v_bits.value(i));
                                }
                            }
                        }
                    }
                    vortex_mask::Mask::Values(vals) => {
                        let prior_len = fused_codes.len();
                        let (encoded_codes, page_valid) =
                            DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                        let present = page_valid.present_count();
                        page_codes_scratch.clear();
                        if present > 0 {
                            let (&bit_width, code_stream) =
                                encoded_codes.split_first().ok_or_else(|| {
                                    vortex_err!("Empty Parquet dictionary code stream")
                                })?;
                            HybridRleDecoder::decode_u32_append(
                                code_stream,
                                bit_width,
                                present,
                                dict_len,
                                &mut page_codes_scratch,
                            )?;
                        }
                        let bit_buf = vals.bit_buffer();
                        if page_valid.is_all_present() {
                            let codes_slice = page_codes_scratch.as_slice();
                            for idx in bit_buf.set_indices() {
                                if let Some(&code) = codes_slice.get(page_offset + idx) {
                                    fused_codes.push(code);
                                }
                            }
                            let sel_len = fused_codes.len() - prior_len;
                            if let Some(b) = validity_buf.as_mut() {
                                b.append_n(true, sel_len);
                            }
                        } else {
                            let prim_val = page_valid.to_vortex_validity(nullable_codes);
                            let scattered = PlainDecoder::scatter_slice(
                                page_codes_scratch.as_slice(),
                                &page_valid,
                            );
                            let codes_slice = scattered.as_slice();
                            for idx in bit_buf.set_indices() {
                                if let Some(&code) = codes_slice.get(page_offset + idx) {
                                    fused_codes.push(code);
                                }
                            }
                            let sel_len = fused_codes.len() - prior_len;
                            match &prim_val {
                                Validity::NonNullable | Validity::AllValid => {
                                    if let Some(b) = validity_buf.as_mut() {
                                        b.append_n(true, sel_len);
                                    }
                                }
                                Validity::AllInvalid => {
                                    let b = validity_buf.get_or_insert_with(|| {
                                        let mut nb = vortex_buffer::BitBufferMut::with_capacity(
                                            total_sel_rows,
                                        );
                                        nb.append_n(true, prior_len);
                                        nb
                                    });
                                    b.append_n(false, sel_len);
                                }
                                Validity::Array(arr) => {
                                    let b = validity_buf.get_or_insert_with(|| {
                                        let mut nb = vortex_buffer::BitBufferMut::with_capacity(
                                            total_sel_rows,
                                        );
                                        nb.append_n(true, prior_len);
                                        nb
                                    });
                                    let bool_arr = arr.as_opt::<Bool>().ok_or_else(|| {
                                        vortex_err!("Expected Bool validity array")
                                    })?;
                                    let v_bits = bool_arr.to_bit_buffer();
                                    for idx in bit_buf.set_indices() {
                                        let page_idx = page_offset + idx;
                                        if page_idx < codes_slice.len() {
                                            b.append(v_bits.value(page_idx));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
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
        let sound_locs =
            locations.filter(|l| PageRangePlanner::offset_index_is_sound(l, &chunk_range, rg_rows));
        let reader = Arc::new(SparseChunkReader::from_slices(file_len, slices)?);

        let mut fused_codes = BufferMut::<u32>::with_capacity(total_sel_rows);
        let mut validity_buf: Option<vortex_buffer::BitBufferMut> = None;
        let append_validity = |vbuf: &mut Option<vortex_buffer::BitBufferMut>,
                               prior_len: usize,
                               page_val: &Validity,
                               page_len: usize,
                               total_cap: usize|
         -> VortexResult<()> {
            match page_val {
                Validity::NonNullable | Validity::AllValid => {
                    if let Some(b) = vbuf {
                        b.append_n(true, page_len);
                    }
                }
                Validity::AllInvalid => {
                    let b = vbuf.get_or_insert_with(|| {
                        let mut nb = vortex_buffer::BitBufferMut::with_capacity(total_cap);
                        nb.append_n(true, prior_len);
                        nb
                    });
                    b.append_n(false, page_len);
                }
                Validity::Array(arr) => {
                    let b = vbuf.get_or_insert_with(|| {
                        let mut nb = vortex_buffer::BitBufferMut::with_capacity(total_cap);
                        nb.append_n(true, prior_len);
                        nb
                    });
                    let bool_arr = arr
                        .as_opt::<Bool>()
                        .ok_or_else(|| vortex_err!("Expected Bool validity array"))?;
                    b.append_buffer(&bool_arr.to_bit_buffer());
                }
            }
            Ok(())
        };

        if let Some(locs) = sound_locs {
            let work = Self::collect_indexed_work(locs, rg_rows, &rg_runs)?;
            if work.is_empty() {
                return Ok(builder_with_capacity(&codes_dtype, 0).finish());
            }
            let pages = Self::load_indexed_pages(
                &reader,
                col_meta,
                rg_rows,
                window_range,
                None,
                &work,
                boundary_page_cache,
            )?;
            for (item, page) in work.iter().zip(pages.iter()) {
                let is_full =
                    item.local_runs.len() == 1 && item.local_runs[0] == (0..item.page_rows);
                if is_full {
                    let (enc_codes, pv) =
                        DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
                    if pv.is_all_present() {
                        let present = pv.present_count();
                        if present > 0 {
                            let prior_len = fused_codes.len();
                            let (&bw, stream) = enc_codes
                                .split_first()
                                .ok_or_else(|| vortex_err!("Empty Parquet dict code stream"))?;
                            HybridRleDecoder::decode_u32_append(
                                stream,
                                bw,
                                present,
                                dict_len,
                                &mut fused_codes,
                            )?;
                            if let Some(b) = validity_buf.as_mut() {
                                b.append_n(true, fused_codes.len() - prior_len);
                            }
                        }
                        continue;
                    }
                    let prior_len = fused_codes.len();
                    let decoded = ParquetDictDecoder::decode_codes_only(
                        page,
                        descr,
                        dict_len,
                        nullable_codes,
                    )?;
                    let prim = decoded.as_opt::<Primitive>().ok_or_else(|| {
                        vortex_err!("Expected PrimitiveArray from decode_codes_only")
                    })?;
                    fused_codes.extend_from_slice(prim.as_slice::<u32>());
                    let prim_val = prim.validity()?;
                    append_validity(
                        &mut validity_buf,
                        prior_len,
                        &prim_val,
                        prim.len(),
                        total_sel_rows,
                    )?;
                } else {
                    let prior_len = fused_codes.len();
                    let (sel_codes, sel_validity, _) = Self::decode_selected_dict_codes(
                        page,
                        descr,
                        &item.local_runs,
                        dict_len,
                        nullable_codes,
                        false,
                    )?;
                    let sel_len = sel_codes.len();
                    fused_codes.extend_from_slice(sel_codes.as_slice());
                    append_validity(
                        &mut validity_buf,
                        prior_len,
                        &sel_validity,
                        sel_len,
                        total_sel_rows,
                    )?;
                }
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

                let is_full = local_runs.len() == 1 && local_runs[0] == (0..page_rows);
                if is_full {
                    let (enc_codes, pv) =
                        DefLevelSplitter::split_flat_page(&page, descr.max_def_level())?;
                    if pv.is_all_present() {
                        let present = pv.present_count();
                        if present > 0 {
                            let prior_len = fused_codes.len();
                            let (&bw, cstream) = enc_codes
                                .split_first()
                                .ok_or_else(|| vortex_err!("Empty Parquet dict code stream"))?;
                            HybridRleDecoder::decode_u32_append(
                                cstream,
                                bw,
                                present,
                                dict_len,
                                &mut fused_codes,
                            )?;
                            if let Some(b) = validity_buf.as_mut() {
                                b.append_n(true, fused_codes.len() - prior_len);
                            }
                        }
                        continue;
                    }
                    let prior_len = fused_codes.len();
                    let decoded = ParquetDictDecoder::decode_codes_only(
                        &page,
                        descr,
                        dict_len,
                        nullable_codes,
                    )?;
                    let prim = decoded.as_opt::<Primitive>().ok_or_else(|| {
                        vortex_err!("Expected PrimitiveArray from decode_codes_only")
                    })?;
                    fused_codes.extend_from_slice(prim.as_slice::<u32>());
                    let prim_val = prim.validity()?;
                    append_validity(
                        &mut validity_buf,
                        prior_len,
                        &prim_val,
                        prim.len(),
                        total_sel_rows,
                    )?;
                } else {
                    let prior_len = fused_codes.len();
                    let (sel_codes, sel_validity, _) = Self::decode_selected_dict_codes(
                        &page,
                        descr,
                        &local_runs,
                        dict_len,
                        nullable_codes,
                        false,
                    )?;
                    let sel_len = sel_codes.len();
                    fused_codes.extend_from_slice(sel_codes.as_slice());
                    append_validity(
                        &mut validity_buf,
                        prior_len,
                        &sel_validity,
                        sel_len,
                        total_sel_rows,
                    )?;
                }
            }
        }
        if fused_codes.is_empty() {
            return Ok(builder_with_capacity(&codes_dtype, 0).finish());
        }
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

    fn collect_indexed_work(
        locs: &[PageLocation],
        rg_rows: u64,
        rg_runs: &[Range<u64>],
    ) -> VortexResult<Vec<PlannedPageWork>> {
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
                    loc: loc.clone(),
                    page_start,
                    page_end,
                    page_rows,
                    local_runs,
                });
            }
        }
        Ok(work)
    }

    fn load_indexed_pages(
        reader: &Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        rg_rows: u64,
        window_range: &Range<u64>,
        req_bounds: Option<(u64, u64)>,
        work: &[PlannedPageWork],
        boundary_page_cache: Option<&SharedBoundaryPageCache>,
    ) -> VortexResult<Vec<Page>> {
        let uncomp = matches!(
            col_meta.compression(),
            parquet::basic::Compression::UNCOMPRESSED
        );
        let mut resolved: Vec<Option<Page>> = Vec::with_capacity(work.len());
        let mut fallback_misses: Vec<(usize, u64, usize, bool)> = Vec::new();
        let mut fallback_locs: Vec<PageLocation> = Vec::new();

        for (i, item) in work.iter().enumerate() {
            let off = u64::try_from(item.loc.offset)
                .map_err(|e| vortex_err!("Invalid page offset: {e}"))?;
            let len = usize::try_from(item.loc.compressed_page_size)
                .map_err(|e| vortex_err!("Invalid compressed_page_size: {e}"))?;
            let straddles_window = !uncomp
                && should_cache_boundary_page(
                    item.page_start,
                    item.page_end,
                    rg_rows,
                    window_range,
                    req_bounds,
                );
            let raw = reader.slice_range(off, len)?;
            if straddles_window
                && let Some(cache) = boundary_page_cache
                && let Some(cached) = cache.get(off, len)
            {
                resolved.push(Some(cached));
            } else if let Some(page) = FastPageDecompressor::try_decode_page(&raw, off, col_meta)? {
                if straddles_window && let Some(cache) = boundary_page_cache {
                    cache.insert(off, len, &page);
                }
                resolved.push(Some(page));
            } else {
                resolved.push(None);
                fallback_locs.push(item.loc.clone());
                fallback_misses.push((i, off, len, straddles_window));
            }
        }

        if !fallback_locs.is_empty() {
            let mut stream =
                PageStream::try_new(Arc::clone(reader), col_meta, rg_rows, Some(fallback_locs))?;
            if let Some(peek) = stream.peek_next()?
                && peek.is_dictionary
            {
                stream.skip_next()?;
            }
            for (slot_idx, off, len, is_partial) in fallback_misses {
                let page = stream.next_page()?.ok_or_else(|| {
                    vortex_err!("Unexpected EOF reading indexed Parquet page at offset {off}")
                })?;
                if is_partial && let Some(cache) = boundary_page_cache {
                    cache.insert(off, len, &page);
                }
                resolved[slot_idx] = Some(page);
            }
        }

        resolved
            .into_iter()
            .map(|opt| opt.ok_or_else(|| vortex_err!("Missing resolved Parquet page")))
            .collect()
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
        local_dict: &mut Option<Arc<DecodedDictValues>>,
    ) -> VortexResult<ArrayRef> {
        let is_full_page = local_runs.len() == 1 && local_runs[0] == (0..page_rows);
        let uses_dict = matches!(
            page.encoding(),
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        );

        let dict_ref: Option<&DecodedDictValues> = if uses_dict {
            if local_dict.is_none() {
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
                let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                    &def_page, descr, dtype,
                )?);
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
                dtype.is_nullable(),
                collect_present_sel,
            )?;
            let values = dict.resolve_values_for_codes(&present_sel_codes)?;
            let codes_arr = PrimitiveArray::new(sel_codes, sel_validity).into_array();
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

    fn decode_selected_dict_codes(
        page: &Page,
        descr: &ColumnDescPtr,
        local_runs: &[Range<usize>],
        dict_len: Option<usize>,
        nullable_codes: bool,
        collect_present_sel: bool,
    ) -> VortexResult<(Buffer<u32>, Validity, Vec<u32>)> {
        let (encoded_codes, page_valid) =
            DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
        let present = page_valid.present_count();
        let all_present_codes: Buffer<u32> = if present == 0 {
            Buffer::empty()
        } else {
            let (&bit_width, code_stream) = encoded_codes
                .split_first()
                .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
            HybridRleDecoder::decode_u32(code_stream, bit_width, present)?
        };

        let sel_len: usize = local_runs.iter().map(Range::len).sum();
        let code_slice = all_present_codes.as_slice();

        if matches!(
            &page_valid,
            PageValidity::NonNullable(_) | PageValidity::AllValid(_)
        ) && local_runs.len() == 1
        {
            let r = local_runs[0].clone();
            let sub = &code_slice[r.clone()];
            if let Some(d_len) = dict_len {
                for &c in sub {
                    vortex_ensure!((c as usize) < d_len, "Dictionary code {c} >= {d_len}");
                }
            }
            let validity = if nullable_codes {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            let present_sel = if collect_present_sel {
                sub.to_vec()
            } else {
                Vec::new()
            };
            return Ok((all_present_codes.slice(r), validity, present_sel));
        }

        let mut out_codes = BufferMut::<u32>::with_capacity(sel_len);
        let mut present_sel: Vec<u32> = if collect_present_sel {
            Vec::with_capacity(sel_len)
        } else {
            Vec::new()
        };

        let validity = match &page_valid {
            PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
                for r in local_runs {
                    for &c in &code_slice[r.clone()] {
                        if let Some(d_len) = dict_len {
                            vortex_ensure!((c as usize) < d_len, "Dictionary code {c} >= {d_len}");
                        }
                        out_codes.push(c);
                        if collect_present_sel {
                            present_sel.push(c);
                        }
                    }
                }
                if nullable_codes {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                }
            }
            PageValidity::Nullable { valid, .. } => {
                let mut bits = BitBufferMut::with_capacity(sel_len);
                let mut valid_cursor = 0usize;
                let mut p_idx = 0usize;
                let mut any_null = false;
                for r in local_runs {
                    for &is_v in &valid[valid_cursor..r.start] {
                        p_idx += usize::from(is_v);
                    }
                    for &is_v in &valid[r.clone()] {
                        bits.append(is_v);
                        if is_v {
                            let c = code_slice[p_idx];
                            if let Some(d_len) = dict_len {
                                vortex_ensure!(
                                    (c as usize) < d_len,
                                    "Dictionary code {c} >= {d_len}"
                                );
                            }
                            out_codes.push(c);
                            if collect_present_sel {
                                present_sel.push(c);
                            }
                            p_idx += 1;
                        } else {
                            any_null = true;
                            out_codes.push(0);
                        }
                    }
                    valid_cursor = r.end;
                }
                if !any_null {
                    if nullable_codes {
                        Validity::AllValid
                    } else {
                        Validity::NonNullable
                    }
                } else {
                    Validity::from(bits.freeze())
                }
            }
        };

        Ok((out_codes.freeze(), validity, present_sel))
    }
}
