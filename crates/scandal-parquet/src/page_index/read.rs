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
use scandal::io::{ByteRead, FetchPriority, IoScheduler, ObjectId, ReadTarget};
use scandal::plan::IoContext;
use vortex_error::{VortexResult, vortex_err};

use crate::ParquetRangeSlicer;

/// The page indexes to read: `ColumnIndex` of `column_index_leaves` and `OffsetIndex` of
/// `offset_index_leaves`, in each of `row_groups`.
#[derive(Debug)]
pub(crate) struct ChunkIndexes {
    pub row_groups: Vec<usize>,
    pub column_index_leaves: Arc<[usize]>,
    pub offset_index_leaves: Arc<[usize]>,
    pub optional_offsets: Option<Arc<[usize]>>,
}

/// One serialized index of one column chunk.
#[derive(Clone, Debug)]
struct Entry {
    row_group: usize,
    leaf: usize,
    column_index: bool,
    range: Range<u64>,
}

struct IndexRead {
    entries: Vec<Entry>,
    metadata: Arc<ParquetMetaData>,
    tail: Option<(Range<u64>, Bytes)>,
}

enum IndexStep {
    Ready(Arc<ParquetMetaData>),
    Fetch(IndexRead, Vec<Range<u64>>),
}

enum ProviderStep {
    Ready(Option<Arc<dyn PageIndexProvider>>),
    Fetch(IndexRead, Vec<Range<u64>>),
}

impl ChunkIndexes {
    /// Reads these indexes of `metadata`'s file, registered as `object`, and returns the layered
    /// [`PageIndexProvider`] directly with zero `ParquetMetaData::clone`. Returns `Ok(None)` when
    /// the footer locates none of them.
    pub(crate) async fn read_provider(
        self,
        object: ObjectId,
        metadata: &Arc<ParquetMetaData>,
        base_page_index: Option<&Arc<dyn PageIndexProvider>>,
        tail: Option<&(Range<u64>, Bytes)>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<Arc<dyn PageIndexProvider>>> {
        let metadata = Arc::clone(metadata);
        let base_pi = base_page_index.cloned();
        let base_pi_tail = base_pi.clone();
        let tail = tail.cloned();
        let optional = self.optional_offsets.clone();
        let step = io
            .compute(move |_| {
                let entries = self.entries(&metadata);
                if entries.is_empty() {
                    return Ok(ProviderStep::Ready(None));
                }
                let read = IndexRead {
                    entries,
                    metadata,
                    tail,
                };
                let missing: Vec<_> = read
                    .entries
                    .iter()
                    .filter(|entry| !read.in_tail(entry))
                    .map(|entry| entry.range.clone())
                    .collect();
                if missing.is_empty() {
                    return read
                        .decode_provider(Vec::new(), None, base_pi_tail.as_ref())
                        .map(|pi| ProviderStep::Ready(Some(pi)));
                }
                Ok(ProviderStep::Fetch(read, missing))
            })
            .await?;
        match step {
            ProviderStep::Ready(pi) => Ok(pi),
            ProviderStep::Fetch(read, missing) => {
                let fetched =
                    ParquetRangeSlicer::fetch_ranges(object, &missing, FetchPriority::Pioneer, io)
                        .await?;
                let scheduler = Arc::clone(io.scheduler());
                io.compute(move |_| {
                    let carried =
                        optional.and_then(|offsets| read.carried(&scheduler, object, &offsets));
                    read.decode_provider(fetched, carried, base_pi.as_ref())
                        .map(Some)
                })
                .await
            }
        }
    }
    /// Reads these indexes of `metadata`'s file, registered as `object`, and returns `metadata`
    /// carrying them over the page indexes it already had; `metadata` itself when the footer
    /// locates none of them. Entries inside `tail`, bytes already read from the end of the file,
    /// cost no request.
    pub(crate) async fn read(
        self,
        object: ObjectId,
        metadata: &Arc<ParquetMetaData>,
        tail: Option<&(Range<u64>, Bytes)>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<ParquetMetaData>> {
        let metadata = Arc::clone(metadata);
        let tail = tail.cloned();
        let optional = self.optional_offsets.clone();
        let step = io
            .compute(move |_| {
                let entries = self.entries(&metadata);
                if entries.is_empty() {
                    return Ok(IndexStep::Ready(metadata));
                }
                let read = IndexRead {
                    entries,
                    metadata,
                    tail,
                };
                let missing: Vec<_> = read
                    .entries
                    .iter()
                    .filter(|entry| !read.in_tail(entry))
                    .map(|entry| entry.range.clone())
                    .collect();
                if missing.is_empty() {
                    return read.decode(Vec::new(), None).map(IndexStep::Ready);
                }
                Ok(IndexStep::Fetch(read, missing))
            })
            .await?;
        match step {
            IndexStep::Ready(metadata) => Ok(metadata),
            IndexStep::Fetch(read, missing) => {
                let fetched =
                    ParquetRangeSlicer::fetch_ranges(object, &missing, FetchPriority::Pioneer, io)
                        .await?;
                let scheduler = Arc::clone(io.scheduler());
                io.compute(move |_| {
                    let carried =
                        optional.and_then(|offsets| read.carried(&scheduler, object, &offsets));
                    read.decode(fetched, carried)
                })
                .await
            }
        }
    }
}

impl IndexRead {
    // A miss or an invalid optional offset leaves the ordinary demand
    // path intact. Only that path may report an error to a surviving group.
    fn carried(
        &self,
        scheduler: &IoScheduler,
        object: ObjectId,
        offsets: &[usize],
    ) -> Option<Vec<(usize, OffsetIndexMetaData)>> {
        let group = self.metadata.row_group(self.entries.first()?.row_group);
        let mut result = Vec::with_capacity(offsets.len());
        for &leaf in offsets {
            let Some(range) = group.column(leaf).offset_index_range() else {
                continue;
            };
            let bytes = match &self.tail {
                Some((tail, bytes)) if tail.start <= range.start && range.end <= tail.end => {
                    let start = usize::try_from(range.start - tail.start).ok()?;
                    let end = usize::try_from(range.end - tail.start).ok()?;
                    bytes.slice(start..end)
                }
                _ => Self::resident(scheduler, object, &range)?,
            };
            result.push((leaf, decode_offset_index(&bytes).ok()?));
        }
        Some(result)
    }

    fn resident(scheduler: &IoScheduler, object: ObjectId, range: &Range<u64>) -> Option<Bytes> {
        let len = u32::try_from(range.end.checked_sub(range.start)?).ok()?;
        let target = ReadTarget::new(object, ByteRead::range(range.start, len));
        let handle = scheduler.resident_metadata(target)?;
        ParquetRangeSlicer::slice_exact(range, &[(target, handle)]).ok()
    }

    fn in_tail(&self, entry: &Entry) -> bool {
        self.tail.as_ref().is_some_and(|(range, _)| {
            range.start <= entry.range.start && entry.range.end <= range.end
        })
    }

    fn decode_provider(
        self,
        fetched: Vec<Bytes>,
        carried: Option<Vec<(usize, OffsetIndexMetaData)>>,
        base_page_index: Option<&Arc<dyn PageIndexProvider>>,
    ) -> VortexResult<Arc<dyn PageIndexProvider>> {
        let mut fetched = fetched.into_iter();
        let metadata = &self.metadata;

        // parquet-rs stores the dimensions as bounds only. Its sparse
        // builder freezes the entries supplied for this refinement.
        let num_leaves = metadata.file_metadata().schema_descr().num_columns();
        let mut builder = PageIndexBuilder::try_new(metadata.num_row_groups(), num_leaves)
            .map_err(|e| vortex_err!("{e}"))?;
        for entry in &self.entries {
            let bytes = match &self.tail {
                Some((range, bytes)) if self.in_tail(entry) => {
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
        if let Some(carried) = carried {
            let group = self.entries[0].row_group;
            for (leaf, index) in carried {
                builder
                    .try_put_offset_index(index, group, leaf)
                    .map_err(|e| vortex_err!("{e}"))?;
            }
        }
        let read = builder.try_build().map_err(|e| vortex_err!("{e}"))?;
        let page_index: Arc<dyn PageIndexProvider> =
            match base_page_index.or_else(|| metadata.page_index()) {
                Some(base) => Arc::new(LayeredPageIndex {
                    top: read,
                    base: Arc::clone(base),
                }),
                None => Arc::new(read),
            };
        Ok(page_index)
    }

    fn decode(
        self,
        fetched: Vec<Bytes>,
        carried: Option<Vec<(usize, OffsetIndexMetaData)>>,
    ) -> VortexResult<Arc<ParquetMetaData>> {
        let metadata = Arc::clone(&self.metadata);
        let page_index = self.decode_provider(fetched, carried, None)?;
        Ok(Arc::new(
            ParquetMetaData::clone(&metadata)
                .into_builder()
                .set_page_index(Some(page_index))
                .build(),
        ))
    }
}

impl ChunkIndexes {
    /// Every chosen index the footer locates, in file order.
    fn entries(&self, metadata: &ParquetMetaData) -> Vec<Entry> {
        let mut entries = Vec::new();
        for &row_group in &self.row_groups {
            let Some(rg) = metadata.row_groups().get(row_group) else {
                continue;
            };
            for (leaves, column_index) in [
                (&self.column_index_leaves, true),
                (&self.offset_index_leaves, false),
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
