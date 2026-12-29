use super::super::pages::array_reader::{PooledColumnPageReader, SingleChunkPageIterator};
use super::super::pages::decompress::ColMetaHandle;
use super::super::pages::decompress::SparseChunkReader;
use parquet::column::page::PageIterator;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use std::ops::Range;
use std::sync::Arc;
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
