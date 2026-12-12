//! Reading chosen column chunks' page indexes entry by entry.
//!
//! Writers lay page indexes out row-group-major (every column's `ColumnIndex` of row group 0, then
//! row group 1, and so on, then the same for `OffsetIndex`), so one leaf's indexes are spread
//! over the whole index region. Reading the region's covering range, as parquet's metadata
//! decoder does, makes one column's indexes cost as much as every column's; this reads each
//! entry's own range and lets the scheduler coalesce the ones close enough to share a request.

use std::any::Any;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::page_index::{PageIndex, PageIndexBuilder, PageIndexProvider};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::index_reader::{decode_column_index, decode_offset_index};
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use scandal::io::{ObjectId, Priority};
use scandal::plan::IoCx;
use vortex_error::{VortexResult, vortex_err};

use crate::ParquetRangeSlicer;

/// The page indexes to read: `ColumnIndex` of `column_index_leaves` and `OffsetIndex` of
/// `offset_index_leaves`, in each of `row_groups`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ChunkIndexes<'a> {
    pub row_groups: &'a [usize],
    pub column_index_leaves: &'a [usize],
    pub offset_index_leaves: &'a [usize],
}

/// One serialized index of one column chunk.
#[derive(Clone, Debug)]
struct Entry {
    row_group: usize,
    leaf: usize,
    column_index: bool,
    range: Range<u64>,
}

impl ChunkIndexes<'_> {
    /// Reads these indexes of `metadata`'s file, registered as `object`, and returns `metadata`
    /// carrying them over the page indexes it already had; `metadata` itself when the footer
    /// locates none of them. Entries inside `tail`, bytes already read from the end of the file,
    /// cost no request.
    pub(crate) async fn read(
        self,
        object: ObjectId,
        metadata: &Arc<ParquetMetaData>,
        tail: Option<&(Range<u64>, Bytes)>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<ParquetMetaData>> {
        let entries = self.entries(metadata);
        if entries.is_empty() {
            return Ok(Arc::clone(metadata));
        }
        let in_tail = |entry: &Entry| {
            tail.is_some_and(|(range, _)| {
                range.start <= entry.range.start && entry.range.end <= range.end
            })
        };
        let missing: Vec<Range<u64>> = entries
            .iter()
            .filter(|entry| !in_tail(entry))
            .map(|entry| entry.range.clone())
            .collect();
        let mut fetched = if missing.is_empty() {
            Vec::new()
        } else {
            let scheduler = Arc::clone(io.scheduler());
            ParquetRangeSlicer::fetch_ranges(
                object,
                &missing,
                Priority::Pioneer,
                &scheduler,
                io.session_mut(),
                None,
            )
            .await?
        }
        .into_iter();

        let num_leaves = metadata.file_metadata().schema_descr().num_columns();
        let mut builder = PageIndexBuilder::try_new(metadata.num_row_groups(), num_leaves)
            .map_err(|e| vortex_err!("{e}"))?;
        for entry in &entries {
            let bytes = match tail {
                Some((range, bytes)) if in_tail(entry) => {
                    let start = usize::try_from(entry.range.start - range.start)?;
                    let end = usize::try_from(entry.range.end - range.start)?;
                    bytes.slice(start..end)
                }
                _ => fetched
                    .next()
                    .ok_or_else(|| vortex_err!("page index read returned too few ranges"))?,
            };
            entry.decode_into(metadata, &bytes, &mut builder)?;
        }
        let read = builder.try_build().map_err(|e| vortex_err!("{e}"))?;
        let page_index: Arc<dyn PageIndexProvider> = match metadata.page_index() {
            Some(base) => Arc::new(LayeredPageIndex {
                top: read,
                base: Arc::clone(base),
            }),
            None => Arc::new(read),
        };
        Ok(Arc::new(
            ParquetMetaData::clone(metadata)
                .into_builder()
                .set_page_index(Some(page_index))
                .build(),
        ))
    }

    /// Every chosen index the footer locates, in file order.
    fn entries(&self, metadata: &ParquetMetaData) -> Vec<Entry> {
        let mut entries = Vec::new();
        for &row_group in self.row_groups {
            let Some(rg) = metadata.row_groups().get(row_group) else {
                continue;
            };
            for (leaves, column_index) in [
                (self.column_index_leaves, true),
                (self.offset_index_leaves, false),
            ] {
                for &leaf in leaves.iter().filter(|&&leaf| leaf < rg.num_columns()) {
                    let chunk = rg.column(leaf);
                    let range = if column_index {
                        chunk.column_index_range()
                    } else {
                        chunk.offset_index_range()
                    };
                    entries.extend(range.map(|range| Entry {
                        row_group,
                        leaf,
                        column_index,
                        range,
                    }));
                }
            }
        }
        entries.sort_by_key(|entry| entry.range.start);
        entries
    }
}

impl Entry {
    fn decode_into(
        &self,
        metadata: &ParquetMetaData,
        bytes: &[u8],
        builder: &mut PageIndexBuilder,
    ) -> VortexResult<()> {
        let put = if self.column_index {
            let column_type = metadata
                .row_group(self.row_group)
                .column(self.leaf)
                .column_type();
            let index = decode_column_index(bytes, column_type).map_err(|e| vortex_err!("{e}"))?;
            builder.try_put_column_index(index, self.row_group, self.leaf)
        } else {
            let index = decode_offset_index(bytes).map_err(|e| vortex_err!("{e}"))?;
            builder.try_put_offset_index(index, self.row_group, self.leaf)
        };
        put.map_err(|e| vortex_err!("{e}"))
    }
}

/// Page indexes read for one plan, over those an opened file keeps resident.
#[derive(Debug)]
struct LayeredPageIndex {
    top: PageIndex,
    base: Arc<dyn PageIndexProvider>,
}

impl PageIndexProvider for LayeredPageIndex {
    fn has_offset_indexes(&self) -> bool {
        self.top.has_offset_indexes() || self.base.has_offset_indexes()
    }

    fn has_column_indexes(&self) -> bool {
        self.top.has_column_indexes() || self.base.has_column_indexes()
    }

    fn column_index(&self, row_group: usize, leaf: usize) -> Option<&ColumnIndexMetaData> {
        self.top
            .column_index(row_group, leaf)
            .or_else(|| self.base.column_index(row_group, leaf))
    }

    fn offset_index(&self, row_group: usize, leaf: usize) -> Option<&OffsetIndexMetaData> {
        self.top
            .offset_index(row_group, leaf)
            .or_else(|| self.base.offset_index(row_group, leaf))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
