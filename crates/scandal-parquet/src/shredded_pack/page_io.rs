//! Sparse sans-IO `RowGroups`, `PageIterator`, and `PageReader` backed by `SparseChunkReader`,
//! `FastPageDecompressor` (`ThreadCodecPool` + `DecompressedPageCache`), and `SerializedPageReader`
//! fallback for `parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new_with_row_groups`.

use std::ops::Range;
use std::sync::Arc;

use parquet::arrow::array_reader::RowGroups;
use parquet::basic::{Compression, Type as PhysicalType};
use parquet::column::page::{Page, PageIterator, PageMetadata, PageReader};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, RowGroupMetaData};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::serialized_reader::SerializedPageReader;
use vortex_error::VortexResult;

use scandal::plan::RowSet;

use super::super::metadata::pq_err;
use super::super::pages::decompress::{
    DecompressedPageCache, FastPageDecompressor, PageRangePlanner, PageStream, SparseChunkReader,
};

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
            .column_chunk(row_group_idx, leaf_idx)
            .map_err(pq_err)?;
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
        let col_meta = self.metadata.column_chunk(self.row_group_idx, col_idx)?;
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

        let page_reader: Box<dyn PageReader> = if let Some(locs) = sound_locs {
            Box::new(IndexedFastPageReader::new(
                Arc::clone(&self.reader),
                col_meta.clone(),
                chunk_range,
                self.file_len,
                self.rg_rows,
                locs.to_vec(),
            ))
        } else {
            Box::new(SerializedPageReader::new(
                Arc::clone(&self.reader),
                col_meta,
                self.rg_rows,
                None,
            )?)
        };

        Ok(Box::new(SingleChunkPageIterator {
            reader: Some(Ok(page_reader)),
        }))
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(std::iter::once(self.metadata.row_group(self.row_group_idx)))
    }

    fn metadata(&self) -> &ParquetMetaData {
        self.metadata
    }
}

struct SingleChunkPageIterator {
    reader: Option<ParquetResult<Box<dyn PageReader>>>,
}

impl Iterator for SingleChunkPageIterator {
    type Item = ParquetResult<Box<dyn PageReader>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.reader.take()
    }
}

impl PageIterator for SingleChunkPageIterator {}

/// `OffsetIndex`-driven `PageReader` that:
/// - Skips unfetched data pages in $O(1)$ (`peek_next_page` + `skip_next_page` read zero page bytes!)
/// - Defers dictionary page decompression until a dictionary-encoded data page is actually decoded
/// - Uses `DecompressedPageCache` + `FastPageDecompressor` (`ThreadCodecPool` + `PageBufferPool`)
///   with `SerializedPageReader` fallback for CRC-checked or non-standard headers.
struct IndexedFastPageReader {
    reader: Arc<SparseChunkReader>,
    col_meta: ColumnChunkMetaData,
    file_len: u64,
    total_rows: usize,
    compression: Compression,
    phys: PhysicalType,
    locations: Vec<PageLocation>,
    next_page_idx: usize,
    dict_loc: Option<PageLocation>,
    deferred_dict: Option<PageLocation>,
    fallback_values: Option<SerializedPageReader<SparseChunkReader>>,
}

impl IndexedFastPageReader {
    fn new(
        reader: Arc<SparseChunkReader>,
        col_meta: ColumnChunkMetaData,
        chunk_range: Range<u64>,
        file_len: u64,
        total_rows: usize,
        locations: Vec<PageLocation>,
    ) -> Self {
        let dict_loc = locations.first().and_then(|first| {
            let first_off = u64::try_from(first.offset).ok()?;
            if chunk_range.start < first_off {
                let dict_len = i32::try_from(first_off - chunk_range.start).ok()?;
                let dict_off = i64::try_from(chunk_range.start).ok()?;
                Some(PageLocation {
                    offset: dict_off,
                    compressed_page_size: dict_len,
                    first_row_index: 0,
                })
            } else {
                None
            }
        });
        let compression = col_meta.compression();
        let phys = col_meta.column_type();
        Self {
            reader,
            col_meta,
            file_len,
            total_rows,
            compression,
            phys,
            locations,
            next_page_idx: 0,
            dict_loc,
            deferred_dict: None,
            fallback_values: None,
        }
    }

    fn decode_dict_page(&self, first_data_loc: &PageLocation) -> ParquetResult<Page> {
        if let Some(page) = PageStream::decode_dictionary_only(
            Arc::clone(&self.reader),
            &self.col_meta,
            self.total_rows as u64,
            first_data_loc.clone(),
        )
        .map_err(|e| ParquetError::General(e.to_string()))?
        {
            return Ok(page);
        }
        Err(ParquetError::General(
            "Missing expected Parquet dictionary page".to_string(),
        ))
    }

    fn decode_data_page(&self, loc: &PageLocation) -> ParquetResult<Page> {
        let off = u64::try_from(loc.offset)
            .map_err(|e| ParquetError::General(format!("Negative PageLocation offset: {e}")))?;
        let sz = usize::try_from(loc.compressed_page_size)
            .map_err(|e| ParquetError::General(format!("Negative PageLocation size: {e}")))?;
        if let Ok(raw) = self.reader.slice_range(off, sz) {
            if let Some(cached) =
                DecompressedPageCache::get(self.file_len, off, self.compression, self.phys, &raw)
            {
                return Ok(cached);
            }
            if let Some(page) = FastPageDecompressor::try_decode_page(&raw, &self.col_meta)
                .map_err(|e| ParquetError::General(e.to_string()))?
            {
                DecompressedPageCache::insert(
                    self.file_len,
                    off,
                    self.compression,
                    self.phys,
                    raw,
                    &page,
                );
                return Ok(page);
            }
        }

        // Fallback for CRC-protected or non-standard page headers:
        let mut fallback = SerializedPageReader::new(
            Arc::clone(&self.reader),
            &self.col_meta,
            self.total_rows,
            Some(vec![loc.clone()]),
        )?;
        while let Some(page) = fallback.get_next_page()? {
            if !page.is_dictionary_page() {
                return Ok(page);
            }
        }
        Err(ParquetError::EOF(format!(
            "Missing indexed Parquet data page at offset {off}"
        )))
    }
}

impl Iterator for IndexedFastPageReader {
    type Item = ParquetResult<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        self.get_next_page().transpose()
    }
}

impl PageReader for IndexedFastPageReader {
    fn get_next_page(&mut self) -> ParquetResult<Option<Page>> {
        if let Some(fallback) = self.fallback_values.as_mut() {
            return fallback.get_next_page();
        }
        if self.dict_loc.take().is_some() {
            let first_data = self.locations.first().ok_or_else(|| {
                ParquetError::General("Empty OffsetIndex with dictionary page".to_string())
            })?;
            return match self.decode_dict_page(first_data) {
                Ok(page) => Ok(Some(page)),
                Err(_) if self.col_meta.dictionary_page_offset().is_none() => {
                    // `chunk_range.start < first.offset` came from a non-dictionary header gap
                    // rather than a dictionary page; fall back to `SerializedPageReader::Values`.
                    let mut fallback = SerializedPageReader::new(
                        Arc::clone(&self.reader),
                        &self.col_meta,
                        self.total_rows,
                        None,
                    )?;
                    let first = fallback.get_next_page()?;
                    self.fallback_values = Some(fallback);
                    Ok(first)
                }
                Err(err) => Err(err),
            };
        }
        let Some(loc) = self.locations.get(self.next_page_idx) else {
            return Ok(None);
        };
        self.next_page_idx += 1;
        self.decode_data_page(loc).map(Some)
    }

    fn peek_next_page(&mut self) -> ParquetResult<Option<PageMetadata>> {
        if let Some(fallback) = self.fallback_values.as_mut() {
            return fallback.peek_next_page();
        }
        if self.dict_loc.is_some() {
            return Ok(Some(PageMetadata {
                num_rows: None,
                num_levels: None,
                is_dict: true,
            }));
        }
        let Some(loc) = self.locations.get(self.next_page_idx) else {
            return Ok(None);
        };
        let cur_start = usize::try_from(loc.first_row_index).unwrap_or(0);
        let next_start = self
            .locations
            .get(self.next_page_idx + 1)
            .and_then(|n| usize::try_from(n.first_row_index).ok())
            .unwrap_or(self.total_rows);
        Ok(Some(PageMetadata {
            num_rows: Some(next_start.saturating_sub(cur_start)),
            num_levels: None,
            is_dict: false,
        }))
    }

    fn skip_next_page(&mut self) -> ParquetResult<()> {
        if let Some(fallback) = self.fallback_values.as_mut() {
            return fallback.skip_next_page();
        }
        if let Some(d_loc) = self.dict_loc.take() {
            self.deferred_dict = Some(d_loc);
        } else if self.next_page_idx < self.locations.len() {
            self.next_page_idx += 1;
        }
        Ok(())
    }

    fn supports_deferred_dictionary(&self) -> bool {
        if let Some(fallback) = self.fallback_values.as_ref() {
            return fallback.supports_deferred_dictionary();
        }
        self.dict_loc.is_some() || self.deferred_dict.is_some()
    }

    fn take_deferred_dictionary(&mut self) -> ParquetResult<Option<Page>> {
        if let Some(fallback) = self.fallback_values.as_mut() {
            return fallback.take_deferred_dictionary();
        }
        let Some(_d_loc) = self.deferred_dict.take() else {
            return Ok(None);
        };
        let Some(first_data) = self.locations.first() else {
            return Ok(None);
        };
        self.decode_dict_page(first_data).map(Some)
    }

    fn at_record_boundary(&mut self) -> ParquetResult<bool> {
        if let Some(fallback) = self.fallback_values.as_mut() {
            return fallback.at_record_boundary();
        }
        Ok(true)
    }
}
