//! Sparse sans-IO `RowGroups`, `PageIterator`, and `PageReader` backed by `SparseChunkReader`,
//! `FastPageDecompressor` (`ThreadCodecPool` + `PageBufferPool`), and `SerializedPageReader`
//! fallback for `parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new_with_row_groups`.

use std::ops::Range;
use std::sync::Arc;

use parquet::arrow::array_reader::RowGroups;
use parquet::column::page::PageIterator;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::page_index::PageIndexProvider;
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::file::page_index::offset_index::PageLocation;
use vortex_error::VortexResult;

use scandal::plan::RowSet;

use super::super::chunk::SharedRowGroupDictCache;
use super::super::metadata::pq_err;
use super::super::pages::array_reader::{PooledColumnPageReader, SingleChunkPageIterator};
use super::super::pages::decompress::ColMetaHandle;
use super::super::pages::decompress::{PageRangePlanner, SparseChunkReader};

/// Resolves validated `Arc<[PageLocation]>` for `(row_group_idx, leaf_idx)`, caching the result
/// in `shared_dicts` when present so `offset_index_is_sound` and `Arc<[PageLocation]>` run once.
pub(crate) fn cached_sound_locations(
    metadata: &ParquetMetaData,
    page_index: Option<&Arc<dyn PageIndexProvider>>,
    row_group_idx: usize,
    leaf_idx: usize,
    chunk_range: &Range<u64>,
    rg_rows: u64,
    shared_dicts: Option<&SharedRowGroupDictCache>,
) -> Option<Arc<[PageLocation]>> {
    let pi = page_index.or_else(|| metadata.page_index());
    if let Some(dicts) = shared_dicts {
        let state = dicts.column(leaf_idx);
        return state
            .locations
            .get_or_init(|| {
                let oi = pi?.offset_index(row_group_idx, leaf_idx)?;
                let locs = oi.page_locations();
                PageRangePlanner::offset_index_is_sound(locs, chunk_range, rg_rows)
                    .then(|| Arc::from(locs.as_slice()))
            })
            .clone();
    }
    let oi = pi?.offset_index(row_group_idx, leaf_idx)?;
    let locs = oi.page_locations();
    PageRangePlanner::offset_index_is_sound(locs, chunk_range, rg_rows)
        .then(|| Arc::from(locs.as_slice()))
}

/// Plans minimal sorted, non-overlapping byte ranges across `leaves` for parent `rows` (`0..N_parent`)
/// using `PageRangePlanner::plan_validated` and cached `Arc<[PageLocation]>`.
#[expect(clippy::too_many_arguments)]
pub(crate) fn plan_multi_leaf_ranges(
    metadata: &ParquetMetaData,
    page_index: Option<&Arc<dyn PageIndexProvider>>,
    row_group_idx: usize,
    file_len: u64,
    rg_rows: u64,
    window_range: &Range<u64>,
    rows: &RowSet,
    leaves: &[usize],
    shared_dicts: Option<&SharedRowGroupDictCache>,
    force_include_dictionary: bool,
) -> VortexResult<Vec<Range<u64>>> {
    if rows.is_empty() || window_range.is_empty() || leaves.is_empty() {
        return Ok(Vec::new());
    }
    let mut raw: Vec<Range<u64>> = Vec::with_capacity(leaves.len() * 2);

    for &leaf_idx in leaves {
        let col_meta = metadata
            .column_chunk(row_group_idx, leaf_idx)
            .map_err(pq_err)?;
        let bounds = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;
        let data_page_offset = u64::try_from(col_meta.data_page_offset()).unwrap_or(bounds.start);
        let locs = cached_sound_locations(
            metadata,
            page_index,
            row_group_idx,
            leaf_idx,
            &bounds,
            rg_rows,
            shared_dicts,
        );
        let has_dict = col_meta.dictionary_page_offset().is_some();
        let include_dictionary = if has_dict {
            if force_include_dictionary {
                true
            } else if let Some(dicts) = shared_dicts {
                dicts.column(leaf_idx).page.get().is_none() || locs.is_none()
            } else {
                true
            }
        } else {
            false
        };
        let leaf_ranges = PageRangePlanner::plan_validated(
            bounds,
            data_page_offset,
            locs.as_deref(),
            rg_rows,
            window_range,
            rows,
            include_dictionary,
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

/// Sans-IO `RowGroups` adapter over a single Parquet RowGroup backed by `SparseChunkReader`
/// with RowGroup-shared dictionary page and boundary page caches.
pub(crate) struct SparseRowGroup<'a> {
    pub metadata: &'a Arc<ParquetMetaData>,
    pub page_index: Option<&'a Arc<dyn PageIndexProvider>>,
    pub row_group_idx: usize,
    pub rg_rows: usize,
    pub file_len: u64,
    pub window_range: Range<u64>,
    pub reader: Arc<SparseChunkReader>,
    pub shared_dicts: Option<&'a Arc<SharedRowGroupDictCache>>,
}

impl RowGroups for SparseRowGroup<'_> {
    fn num_rows(&self) -> usize {
        self.rg_rows
    }

    fn column_chunks(&self, col_idx: usize) -> ParquetResult<Box<dyn PageIterator>> {
        let col_meta = self.metadata.column_chunk(self.row_group_idx, col_idx)?;
        let chunk_range = PageRangePlanner::validate_chunk_bounds(col_meta, self.file_len)
            .map_err(|e| ParquetError::General(e.to_string()))?;

        let rg_rows_u64 = self.rg_rows as u64;
        let sound_locs = cached_sound_locations(
            self.metadata,
            self.page_index,
            self.row_group_idx,
            col_idx,
            &chunk_range,
            rg_rows_u64,
            self.shared_dicts.map(Arc::as_ref),
        );
        let shared_dict_page = self
            .shared_dicts
            .map(|dicts| Arc::clone(&dicts.column(col_idx).page));
        let boundary_page_cache = self.shared_dicts.map(|dicts| dicts.boundary_page_cache());

        let page_reader = PooledColumnPageReader::try_new_with_window(
            Arc::clone(&self.reader),
            ColMetaHandle::File {
                metadata: Arc::clone(self.metadata),
                row_group_idx: self.row_group_idx,
                col_idx,
            },
            self.file_len,
            rg_rows_u64,
            sound_locs.as_ref(),
            0,
            0,
            rg_rows_u64,
            self.window_range.clone(),
            shared_dict_page,
            false,
            boundary_page_cache,
        )?;

        Ok(Box::new(SingleChunkPageIterator {
            reader: Some(Box::new(page_reader)),
        }))
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(std::iter::once(self.metadata.row_group(self.row_group_idx)))
    }

    fn metadata(&self) -> &ParquetMetaData {
        self.metadata
    }
}

/// Decode an already resident column over a parent window. With no locations the
/// caller supplies the entire chunk. Otherwise both ends must be page boundaries
/// and the locations must have passed `PageRangePlanner::offset_index_is_sound`.
pub fn nested_pages(
    reader: Arc<SparseChunkReader>,
    metadata: Arc<ParquetMetaData>,
    row_group_idx: usize,
    col_idx: usize,
    locations: Option<&Arc<[PageLocation]>>,
    window: Range<u64>,
) -> ParquetResult<Box<dyn PageIterator>> {
    let rows = u64::try_from(metadata.row_group(row_group_idx).num_rows())
        .map_err(|e| ParquetError::General(e.to_string()))?;
    let first = locations.map_or(0, |pages| {
        pages.partition_point(|p| (p.first_row_index as u64) < window.start)
    });
    let len = parquet::file::reader::Length::len(reader.as_ref());
    let pages = PooledColumnPageReader::try_new_with_window(
        reader,
        ColMetaHandle::File {
            metadata,
            row_group_idx,
            col_idx,
        },
        len,
        rows,
        locations,
        first,
        window.start,
        window.end,
        window,
        None,
        false,
        None,
    )?;
    Ok(Box::new(SingleChunkPageIterator {
        reader: Some(Box::new(pages)),
    }))
}
