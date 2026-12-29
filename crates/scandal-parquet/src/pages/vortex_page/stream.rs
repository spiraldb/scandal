//! Single-pass flat page-assembly driver (`decode_vortex_pages`) and shared page selection
//! helpers for flat Parquet columns (`max_def_level <= 1`).

use std::sync::Arc;

use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::ColumnChunkMetaData;
use scandal::plan::RowSet;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::ParquetPageDict;
use super::decode::{
    PageAccumulator, PageLayout, empty_canonical, is_supported_encoding,
    try_decode_single_plain_zero_copy,
};
use crate::chunk::{data_page_encodings, uses_dictionary};
use crate::pages::array_reader::{PooledColumnPageReader, SingleColumnRowGroup};
use crate::pages::{DefLevelSplitter, ParquetDictDecoder};

/// Upfront metadata check avoiding wasted decompression on `DELTA_*` / `BYTE_STREAM_SPLIT` / `ALP`
/// columns before entering [`SingleColumnRowGroup::decode_vortex_pages`].
#[allow(deprecated)]
fn col_meta_supports_vortex_pages(col_meta: &ColumnChunkMetaData) -> bool {
    let mut stats = data_page_encodings(col_meta).peekable();
    if stats.peek().is_some() {
        return stats.all(is_supported_encoding);
    }
    col_meta.encodings().all(|enc| {
        is_supported_encoding(enc) || matches!(enc, Encoding::RLE | Encoding::BIT_PACKED)
    })
}

impl SingleColumnRowGroup<'_> {
    /// Single-pass direct page decoder for flat (`max_def_level <= 1`) Parquet columns supporting
    /// `PLAIN`, `RLE_DICTIONARY`, and `PLAIN_DICTIONARY` pages.
    ///
    /// - Zero-copy slices single-page aligned `PLAIN` fixed-width columns (including
    ///   `max_def_level == 1` single-present-run zero-null pages via `buf.slice(8..)`).
    /// - Multi-page columns decode directly into a single pre-sized [`PageAccumulator`] with zero
    ///   `ChunkedArray` double-copy, zero duplicate dictionary backing handles, and at most one
    ///   live `PageBuffer` per iteration.
    /// - Returns `Ok(None)` when the column uses an unsupported type or encoding (`DELTA_*`,
    ///   `BYTE_STREAM_SPLIT`, `ALP`) so callers fall back cleanly to `ArrayReader`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn decode_vortex_pages(
        &self,
        allocator: &BufferAllocatorRef,
        dtype: &DType,
        phys: PhysicalType,
        type_length: i32,
        max_def_level: i16,
        rows: &RowSet,
        mut page_start: u64,
        expected_count: usize,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some(layout) = PageLayout::classify(phys, type_length, dtype) else {
            return Ok(None);
        };
        if !col_meta_supports_vortex_pages(self.col_meta) {
            return Ok(None);
        }
        if expected_count == 0 {
            return Ok(Some(empty_canonical(dtype)));
        }

        let mut reader = self
            .page_reader_borrowed()
            .map_err(|e| vortex_err!("{e}"))?;
        let mut dict: Option<Arc<ParquetPageDict>> = None;
        let mut saved_dict_page: Option<Page> = None;
        let mut acc: Option<PageAccumulator> = None;

        while page_start < self.last_needed_row {
            let Some(meta) = reader.peek_next_page().map_err(|e| vortex_err!("{e}"))? else {
                break;
            };
            if meta.is_dict {
                if reader.supports_deferred_dictionary() {
                    reader.skip_next_page().map_err(|e| vortex_err!("{e}"))?;
                } else {
                    saved_dict_page = reader.get_next_page().map_err(|e| vortex_err!("{e}"))?;
                }
                continue;
            }
            let Some(n) = meta.num_rows.or(meta.num_levels) else {
                return Ok(None);
            };
            vortex_ensure!(
                n as u64 <= self.rg_rows.saturating_sub(page_start),
                "Invalid flat Parquet page row count {n}"
            );
            if n == 0 {
                reader.skip_next_page().map_err(|e| vortex_err!("{e}"))?;
                continue;
            }
            let page_end = page_start + n as u64;
            let start = page_start.max(self.first_needed_row);
            let end = page_end.min(self.last_needed_row);
            let slice_offset = usize::try_from(start - page_start)?;
            page_start = page_end;
            let base = self.window_range.start;
            let Some(selection) = (start < end)
                .then(|| rows.slice_to_mask(start - base..end - base))
                .flatten()
            else {
                reader.skip_next_page().map_err(|e| vortex_err!("{e}"))?;
                continue;
            };

            if let Some(enc) = reader.peek_next_encoding()
                && !is_supported_encoding(enc)
            {
                return Ok(None);
            }

            let page = reader
                .get_next_page()
                .map_err(|e| vortex_err!("{e}"))?
                .ok_or_else(|| vortex_err!("Missing selected Parquet data page"))?;
            vortex_ensure!(
                page.is_data_page() && page.num_values() as usize == n,
                "Parquet page row count mismatch"
            );
            let encoding = page.encoding();
            if !is_supported_encoding(encoding)
                || (layout == PageLayout::Bool && encoding != Encoding::PLAIN)
            {
                return Ok(None);
            }

            let (bytes, page_valid) = DefLevelSplitter::split_flat_page(&page, max_def_level)?;
            let slice_len = selection.len();
            let selected = selection.true_count();
            let mask = (!selection.all_true()).then_some(&selection);

            // Zero-copy fast path for a single contiguous aligned `PLAIN` fixed-width page
            // covering the entire selection (including `max_def_level == 1` zero-null pages!).
            if acc.is_none()
                && selected == expected_count
                && encoding == Encoding::PLAIN
                && let Some(zero_copy) = try_decode_single_plain_zero_copy(
                    allocator,
                    layout,
                    &bytes,
                    n,
                    &page_valid,
                    dtype,
                    slice_offset,
                    slice_len,
                    mask,
                )?
            {
                return Ok(Some(zero_copy));
            }

            let page_dict = if uses_dictionary(encoding) && page_valid.present_count() > 0 {
                if dict.is_none() {
                    let dict_page = self
                        .resolve_raw_dict_page(&mut reader, &mut saved_dict_page)?
                        .ok_or_else(|| vortex_err!("Missing Parquet dictionary page"))?;
                    let (payload, dict_len) = ParquetDictDecoder::dictionary_payload(&dict_page)?;
                    let decoded = Arc::new(ParquetPageDict::try_decode(
                        payload.clone(),
                        dict_len,
                        phys,
                        type_length,
                        dtype,
                    )?);
                    dict = Some(decoded);
                }
                dict.as_deref()
            } else {
                None
            };

            let accumulator =
                acc.get_or_insert_with(|| PageAccumulator::new(layout, expected_count, allocator));
            accumulator.append_page(
                &bytes,
                encoding,
                n,
                &page_valid,
                page_dict,
                slice_offset,
                slice_len,
                mask,
            )?;
        }

        let Some(accumulator) = acc else {
            vortex_ensure!(
                expected_count == 0,
                "ParquetPage decoded 0 rows, expected {expected_count}"
            );
            return Ok(Some(empty_canonical(dtype)));
        };
        vortex_ensure!(
            accumulator.len() == expected_count,
            "ParquetPage decoded {} rows, expected {expected_count}",
            accumulator.len()
        );
        Ok(Some(accumulator.finish(dtype, None)?))
    }

    pub(super) fn resolve_raw_dict_page(
        &self,
        reader: &mut PooledColumnPageReader<&ColumnChunkMetaData>,
        saved_dict_page: &mut Option<Page>,
    ) -> VortexResult<Option<Page>> {
        if let Some(page) = saved_dict_page.take() {
            return Ok(Some(page));
        }
        let page = reader
            .take_deferred_dictionary()
            .map_err(|e| vortex_err!("{e}"))?;
        Ok(page)
    }
}
