//! Unified page-assembly driver that wraps flat required Parquet data pages in [`ParquetPage`]
//! and executes them via standard Vortex `Filter` / `Slice` / `execute::<Canonical>`.

use std::ops::Range;
use std::sync::{Arc, LazyLock};

use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::{Page, PageReader};
use scandal::plan::RowSet;
use vortex_array::arrays::ExtensionArray;
use vortex_array::arrays::chunked::ChunkedArray;
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::arrays::filter::FilterArray;
use vortex_array::arrays::slice::SliceArray;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use super::decode::is_supported_page;
use super::{ParquetPage, ParquetPageData, ParquetPageDict, register_parquet_page_kernels};
use crate::pages::array_reader::SingleColumnRowGroup;
use crate::pages::{DefLevelSplitter, ParquetDictDecoder};

/// Shared session with [`ParquetPage`] parent execution kernels registered.
fn parquet_page_session() -> &'static VortexSession {
    static SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
        let session = VortexSession::empty();
        register_parquet_page_kernels(&session);
        session
    });
    &SESSION
}

enum PageSelectionPlan {
    Skip,
    All,
    Slice(Range<usize>),
    Filter(Mask),
}

impl SingleColumnRowGroup<'_> {
    /// Decodes a flat required (`max_def_level == 0`) Parquet column chunk by skipping untouched
    /// pages before decompression, wrapping each touched supported page as a [`ParquetPage`], and
    /// executing standard Vortex `Filter` / `Slice` / `execute::<Canonical>`.
    ///
    /// Returns `Ok(None)` when the column encounters an unsupported encoding (e.g. `DELTA_*`,
    /// `BYTE_STREAM_SPLIT`) or lacks page row counts so callers fall back to `ArrayReader`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn decode_vortex_pages(
        &self,
        allocator: &BufferAllocatorRef,
        dtype: &DType,
        phys: PhysicalType,
        type_length: i32,
        rows: &RowSet,
        runs: Option<&[Range<u64>]>,
        mut page_start: u64,
        expected_count: usize,
    ) -> VortexResult<Option<ArrayRef>> {
        if !is_supported_page(phys, type_length, dtype, Encoding::PLAIN) {
            return Ok(None);
        }
        let mut reader = self.page_reader().map_err(|e| vortex_err!("{e}"))?;
        let mut dict: Option<Arc<ParquetPageDict>> = None;
        let mut saved_dict_page: Option<Page> = None;
        let mut chunks: Vec<ArrayRef> = Vec::new();
        let mut decoded_rows = 0usize;
        let mut ctx =
            ExecutionCtx::new(parquet_page_session().clone()).with_allocator(allocator.clone());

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
                "Invalid required Parquet page row count {n}"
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

            let page = reader
                .get_next_page()
                .map_err(|e| vortex_err!("{e}"))?
                .ok_or_else(|| vortex_err!("Missing selected Parquet data page"))?;
            vortex_ensure!(
                page.is_data_page() && page.num_values() as usize == n,
                "Parquet page row count mismatch"
            );
            let encoding = page.encoding();
            if !is_supported_page(phys, type_length, dtype, encoding) {
                return Ok(None);
            }

            let page_dict = if matches!(
                encoding,
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
            ) {
                if dict.is_none() {
                    let dict_page = match saved_dict_page.take() {
                        Some(p) => p,
                        None => reader
                            .take_deferred_dictionary()
                            .map_err(|e| vortex_err!("{e}"))?
                            .ok_or_else(|| vortex_err!("Missing Parquet dictionary page"))?,
                    };
                    let (payload, dict_len) = ParquetDictDecoder::dictionary_payload(&dict_page)?;
                    let decoded = ParquetPageDict::try_decode(
                        payload.clone(),
                        dict_len,
                        phys,
                        type_length,
                        dtype,
                    )?;
                    dict = Some(Arc::new(decoded));
                }
                dict.clone()
            } else {
                None
            };

            let (bytes, _) = DefLevelSplitter::split_flat_page(&page, 0)?;
            let data = ParquetPageData::new(bytes, encoding, phys, type_length, n, page_dict);
            let page_arr = ParquetPage::try_new(data, dtype.clone(), n)?;
            let chunk = match plan {
                PageSelectionPlan::Skip => continue,
                PageSelectionPlan::All => page_arr.execute::<Canonical>(&mut ctx)?.into_array(),
                PageSelectionPlan::Slice(range) => SliceArray::new(page_arr, range)
                    .into_array()
                    .execute::<Canonical>(&mut ctx)?
                    .into_array(),
                PageSelectionPlan::Filter(mask) => FilterArray::try_new(page_arr, mask)?
                    .into_array()
                    .execute::<Canonical>(&mut ctx)?
                    .into_array(),
            };
            decoded_rows += chunk.len();
            chunks.push(chunk);
        }

        vortex_ensure!(
            decoded_rows == expected_count,
            "ParquetPage decoded {decoded_rows} rows, expected {expected_count}"
        );
        if chunks.is_empty() {
            return Ok(Some(Canonical::empty(dtype).into_array()));
        }
        if chunks.len() == 1 {
            return Ok(Some(
                chunks
                    .pop()
                    .unwrap_or_else(|| Canonical::empty(dtype).into_array()),
            ));
        }
        if let DType::Extension(ext) = dtype {
            let mut storage_chunks = Vec::with_capacity(chunks.len());
            for chunk in chunks {
                let ext_arr = chunk
                    .as_opt::<Extension>()
                    .ok_or_else(|| vortex_err!("Expected ExtensionArray chunk for {dtype}"))?;
                storage_chunks.push(ext_arr.storage_array().clone());
            }
            let flat_storage = ChunkedArray::try_new(storage_chunks, ext.storage_dtype().clone())?
                .into_array()
                .execute::<Canonical>(&mut ctx)?
                .into_array();
            return Ok(Some(
                ExtensionArray::try_new(ext.clone(), flat_storage)?.into_array(),
            ));
        }
        let chunked = ChunkedArray::try_new(chunks, dtype.clone())?.into_array();
        Ok(Some(chunked.execute::<Canonical>(&mut ctx)?.into_array()))
    }
}

/// Computes the page-local selection plan over `[page_start .. page_end)`, emitting
/// `Slice(s..e)` for single contiguous sub-page ranges without allocating a `BitBuffer`.
fn page_selection(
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
