//! Single-pass flat page-assembly driver (`decode_vortex_pages`) and shared page selection
//! helpers for flat Parquet columns (`max_def_level <= 1`).

use std::ops::Range;
use std::sync::Arc;

use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::ColumnChunkMetaData;
use scandal::plan::RowSet;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::ParquetPageDict;
use super::decode::{
    PageAccumulator, PageLayout, empty_canonical, is_supported_encoding,
    try_decode_single_plain_zero_copy,
};
use crate::chunk::{data_page_encodings, uses_dictionary};
use crate::pages::array_reader::{PooledColumnPageReader, SingleColumnRowGroup};
use crate::pages::decompress::row_set_overlaps_range;
use crate::pages::{DefLevelSplitter, ParquetDictDecoder};

pub(super) enum PageSelectionPlan {
    Skip,
    All,
    Slice(Range<usize>),
    Filter(Mask),
}

impl PageSelectionPlan {
    #[inline]
    pub(super) fn selected_count(&self, page_rows: usize) -> usize {
        match self {
            Self::Skip => 0,
            Self::All => page_rows,
            Self::Slice(r) => r.len(),
            Self::Filter(m) => m.true_count(),
        }
    }

    #[inline]
    pub(super) fn as_slice_and_mask(&self, page_rows: usize) -> (usize, usize, Option<&Mask>) {
        match self {
            Self::Skip => (0, 0, None),
            Self::All => (0, page_rows, None),
            Self::Slice(r) => (r.start, r.len(), None),
            Self::Filter(m) => (0, page_rows, Some(m)),
        }
    }
}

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
        runs: Option<&[Range<u64>]>,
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
        let mut dict: Option<Arc<ParquetPageDict>> = self
            .shared_vortex_dict
            .as_ref()
            .and_then(|c| c.get().map(Arc::clone));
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
            let plan = page_selection(
                rows,
                runs,
                self.window_range.start,
                self.first_needed_row,
                self.last_needed_row,
                page_start,
                page_end,
            );
            page_start = page_end;

            if matches!(plan, PageSelectionPlan::Skip) {
                reader.skip_next_page().map_err(|e| vortex_err!("{e}"))?;
                continue;
            }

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
            if !is_supported_encoding(encoding) {
                return Ok(None);
            }

            let (bytes, page_valid) = DefLevelSplitter::split_flat_page(&page, max_def_level)?;
            let (slice_offset, slice_len, mask) = plan.as_slice_and_mask(n);
            let selected = plan.selected_count(n);

            // Zero-copy fast path for a single contiguous aligned `PLAIN` fixed-width page
            // covering the entire selection (including `max_def_level == 1` zero-null pages!).
            if acc.is_none()
                && selected == expected_count
                && encoding == Encoding::PLAIN
                && let Some(zero_copy) = try_decode_single_plain_zero_copy(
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
                    if let Some(slot) = &self.shared_vortex_dict {
                        let _ = slot.set(Arc::clone(&decoded));
                    }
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
            if let Some(slot) = &self.shared_dict_page {
                let _ = slot.set(page.clone());
            }
            return Ok(Some(page));
        }
        if let Some(slot) = &self.shared_dict_page
            && let Some(cached) = slot.get()
        {
            return Ok(Some(cached.clone()));
        }
        let page = reader
            .take_deferred_dictionary()
            .map_err(|e| vortex_err!("{e}"))?;
        if let Some(ref p) = page
            && let Some(slot) = &self.shared_dict_page
        {
            let _ = slot.set(p.clone());
        }
        Ok(page)
    }
}

/// Fast O(1)/O(log R) check for whether `[page_start .. page_end)` overlaps the requested rows.
pub(super) fn page_overlaps_selection(
    rows: &RowSet,
    runs: Option<&[Range<u64>]>,
    window_start: u64,
    first_needed_row: u64,
    last_needed_row: u64,
    page_start: u64,
    page_end: u64,
) -> bool {
    let lo = page_start.max(first_needed_row);
    let hi = page_end.min(last_needed_row);
    if lo >= hi {
        return false;
    }
    if let Some(runs) = runs {
        let idx = runs.partition_point(|r| r.end <= lo);
        return runs.get(idx).is_some_and(|r| r.start < hi);
    }
    row_set_overlaps_range(rows, (lo - window_start)..(hi - window_start))
}

/// Computes the page-local selection plan over `[page_start .. page_end)`, emitting
/// `Slice(s..e)` for single contiguous sub-page ranges without allocating a `BitBuffer`.
pub(super) fn page_selection(
    rows: &RowSet,
    runs: Option<&[Range<u64>]>,
    window_start: u64,
    first_needed_row: u64,
    last_needed_row: u64,
    page_start: u64,
    page_end: u64,
) -> PageSelectionPlan {
    let lo = page_start.max(first_needed_row);
    let hi = page_end.min(last_needed_row);
    if lo >= hi {
        return PageSelectionPlan::Skip;
    }
    let Ok(page_len) = usize::try_from(page_end - page_start) else {
        return PageSelectionPlan::Skip;
    };
    if let Some(runs) = runs {
        let mut first_span: Option<(usize, usize)> = None;
        let mut bits: Option<vortex_buffer::BitBufferMut> = None;
        for r in runs {
            if r.end <= lo {
                continue;
            }
            if r.start >= hi {
                break;
            }
            let Ok(s) = usize::try_from(r.start.max(lo) - page_start) else {
                return PageSelectionPlan::Skip;
            };
            let Ok(e) = usize::try_from(r.end.min(hi) - page_start) else {
                return PageSelectionPlan::Skip;
            };
            if s == 0 && e == page_len {
                return PageSelectionPlan::All;
            }
            if let Some((fs, fe)) = first_span {
                let buf = bits.get_or_insert_with(|| {
                    let mut b = vortex_buffer::BitBufferMut::new_unset(page_len);
                    for i in fs..fe {
                        b.set(i);
                    }
                    b
                });
                for i in s..e {
                    buf.set(i);
                }
            } else {
                first_span = Some((s, e));
            }
        }
        if let Some(b) = bits {
            return PageSelectionPlan::Filter(Mask::from_buffer(b.freeze()));
        }
        return match first_span {
            Some((s, e)) => PageSelectionPlan::Slice(s..e),
            None => PageSelectionPlan::Skip,
        };
    }

    let local = (lo - window_start)..(hi - window_start);
    let Some(sub) = rows.slice_to_mask(local) else {
        return PageSelectionPlan::Skip;
    };
    if sub.all_false() {
        return PageSelectionPlan::Skip;
    }
    if lo == page_start && hi == page_end {
        return if sub.all_true() {
            PageSelectionPlan::All
        } else {
            PageSelectionPlan::Filter(sub)
        };
    }
    let Ok(offset) = usize::try_from(lo - page_start) else {
        return PageSelectionPlan::Skip;
    };
    match sub.bit_buffer() {
        vortex_mask::AllOr::All => PageSelectionPlan::Slice(offset..offset + sub.len()),
        vortex_mask::AllOr::None => PageSelectionPlan::Skip,
        vortex_mask::AllOr::Some(b) => {
            let mut buf = vortex_buffer::BitBufferMut::new_unset(page_len);
            for i in b.set_indices() {
                buf.set(offset + i);
            }
            PageSelectionPlan::Filter(Mask::from_buffer(buf.freeze()))
        }
    }
}
