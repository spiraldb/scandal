//! Sparse sans-IO `RowGroups`, `PageIterator`, and `PageReader` backed by `SparseChunkReader`,
//! `FastPageDecompressor` (`ThreadCodecPool` + `DecompressedPageCache`), and `SerializedPageReader`
//! fallback for `parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new_with_row_groups`.

use std::ops::Range;
use std::sync::Arc;

use parquet::arrow::array_reader::RowGroups;
use parquet::column::page::PageIterator;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use vortex_error::VortexResult;

use scandal::plan::RowSet;

use super::super::metadata::pq_err;
use super::super::pages::array_reader::{PooledColumnPageReader, SingleChunkPageIterator};
use super::super::pages::decompress::{PageRangePlanner, SparseChunkReader};

/// Plans minimal sorted, non-overlapping byte ranges across `leaves` for parent `rows` (`0..N_parent`)
/// using `PageRangePlanner::plan_ranges`.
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
        let col_meta = metadata
            .row_groups()
            .get(row_group_idx)
            .and_then(|rg| rg.columns().get(leaf_idx))
            .ok_or_else(|| {
                pq_err(ParquetError::IndexOutOfBound(
                    leaf_idx,
                    metadata.num_row_groups(),
                ))
            })?;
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

/// Sans-IO `RowGroups` adapter over a single Parquet RowGroup backed by `SparseChunkReader`.
pub(crate) struct SparseRowGroup<'a> {
    pub metadata: &'a ParquetMetaData,
    pub row_group_idx: usize,
    pub rg_rows: usize,
    pub file_len: u64,
    pub reader: Arc<SparseChunkReader>,
}

impl RowGroups for SparseRowGroup<'_> {
    fn num_rows(&self) -> usize {
        self.rg_rows
    }

    fn column_chunks(&self, col_idx: usize) -> ParquetResult<Box<dyn PageIterator>> {
        let col_meta = self
            .metadata
            .row_groups()
            .get(self.row_group_idx)
            .and_then(|rg| rg.columns().get(col_idx))
            .ok_or_else(|| ParquetError::IndexOutOfBound(col_idx, self.metadata.num_row_groups()))?;
        let chunk_range = PageRangePlanner::validate_chunk_bounds(col_meta, self.file_len)
            .map_err(|e| ParquetError::General(e.to_string()))?;

        let rg_rows_u64 = self.rg_rows as u64;
        let sound_locs = self
            .metadata
            .page_index()
            .and_then(|pi| pi.offset_index(self.row_group_idx, col_idx))
            .map(|oi| oi.page_locations().as_slice())
            .filter(|locs| {
                PageRangePlanner::offset_index_is_sound(locs, &chunk_range, rg_rows_u64)
            });

        let page_reader = PooledColumnPageReader::try_new(
            Arc::clone(&self.reader),
            col_meta,
            self.file_len,
            rg_rows_u64,
            sound_locs,
            0,
            rg_rows_u64,
            None,
            None,
            false,
            true,
            0,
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
