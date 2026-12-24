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
use scandal::format::{FetchDecode, ResidentBytes, RetainedTail};
use scandal::io::{ObjectId, ReadTarget};
use vortex_array::ExecutionCtx;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::ParquetRangeSlicer;

/// The page indexes to read: `ColumnIndex` of `column_index_leaves` and `OffsetIndex` of
/// `offset_index_leaves`, in each of `row_groups`.
#[derive(Debug)]
pub(crate) struct ChunkIndexes {
    pub row_groups: Vec<usize>,
    pub column_index_leaves: Arc<[usize]>,
    pub offset_index_leaves: Arc<[usize]>,
}

/// One serialized index of one column chunk.
#[derive(Clone, Debug)]
struct Entry {
    row_group: usize,
    leaf: usize,
    column_index: bool,
    range: Range<u64>,
}

/// One file-ordered batch. Entries in the footer suffix need no targets.
pub(crate) struct IndexRead {
    object: ObjectId,
    extent: Option<u64>,
    entries: Vec<Entry>,
    metadata: Arc<ParquetMetaData>,
    tail: RetainedTail,
    provider: Option<Arc<dyn PageIndexProvider>>,
    optional_offsets: Option<Arc<[usize]>>,
    missing: Vec<Range<u64>>,
    targets: Vec<ReadTarget>,
}

/// Opening a reusable file also updates the footer. Group refinement
/// instead keeps a sparse provider alongside the original footer.
pub(crate) struct FooterIndexes(IndexRead);

impl FetchDecode for FooterIndexes {
    type Output = Arc<ParquetMetaData>;

    fn targets(&self) -> &[ReadTarget] {
        self.0.targets()
    }

    fn extent(&self) -> Option<(ObjectId, u64)> {
        self.0.extent()
    }

    fn decode(
        self,
        buffers: Vec<BufferHandle>,
        resident: &ResidentBytes<'_>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Self::Output> {
        let metadata = Arc::clone(&self.0.metadata);
        let Some(index) = self.0.indexes(buffers, resident)? else {
            return Ok(metadata);
        };
        Ok(Arc::new(
            ParquetMetaData::clone(&metadata)
                .into_builder()
                .set_page_index(Some(index))
                .build(),
        ))
    }
}

impl FetchDecode for IndexRead {
    type Output = Option<Arc<dyn PageIndexProvider>>;

    fn targets(&self) -> &[ReadTarget] {
        &self.targets
    }

    fn extent(&self) -> Option<(ObjectId, u64)> {
        Some((self.object, self.extent?))
    }

    fn decode(
        self,
        buffers: Vec<BufferHandle>,
        resident: &ResidentBytes<'_>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Self::Output> {
        self.indexes(buffers, resident)
    }
}

impl IndexRead {
    pub(crate) fn is_local(&self) -> bool {
        self.targets.is_empty()
    }

    pub(crate) fn indexes(
        mut self,
        buffers: Vec<BufferHandle>,
        resident: &ResidentBytes<'_>,
    ) -> VortexResult<Option<Arc<dyn PageIndexProvider>>> {
        if self.entries.is_empty() {
            return Ok(self.provider);
        }
        let carried = if self.missing.is_empty() {
            None
        } else {
            self.optional_offsets
                .as_deref()
                .and_then(|offsets| self.carried(resident, offsets))
        };
        let fetched = ParquetRangeSlicer::slice_ranges(
            &self.missing,
            std::mem::take(&mut self.targets),
            buffers,
        )?;
        self.decode_provider(fetched, carried).map(Some)
    }
}

impl ChunkIndexes {
    pub(crate) fn footer(
        self,
        object: ObjectId,
        extent: Option<u64>,
        metadata: Arc<ParquetMetaData>,
        tail: Option<(Range<u64>, Bytes)>,
    ) -> VortexResult<FooterIndexes> {
        self.describe(object, extent, metadata, tail, None, None)
            .map(FooterIndexes)
    }

    pub(crate) fn describe(
        self,
        object: ObjectId,
        extent: Option<u64>,
        metadata: Arc<ParquetMetaData>,
        tail: Option<(Range<u64>, Bytes)>,
        provider: Option<Arc<dyn PageIndexProvider>>,
        optional_offsets: Option<Arc<[usize]>>,
    ) -> VortexResult<IndexRead> {
        let entries = self.entries(&metadata);
        let tail = match tail {
            Some((range, bytes)) => RetainedTail::new(object, range.start, bytes),
            // Without a suffix even optional entries beyond the last
            // required range are eligible for a coalesced transfer.
            None => RetainedTail::new(object, u64::MAX, Bytes::new()),
        };
        // Keep the ordinary chunk size cap even for a very large index.
        let mut missing = Vec::new();
        for entry in &entries {
            if let Some(range) = tail.missing_range(entry.range.clone())? {
                missing.push(range);
            }
        }
        let targets = ParquetRangeSlicer::build_targets(object, &missing)?;
        Ok(IndexRead {
            object,
            extent,
            entries,
            metadata,
            tail,
            provider,
            optional_offsets,
            missing,
            targets,
        })
    }
}

impl IndexRead {
    // A miss or an invalid optional offset leaves the ordinary demand
    // path intact, while preserving every valid resident optional offset
    // that arrived with the transfer or lives in the retained tail.
    fn carried(
        &self,
        resident: &ResidentBytes<'_>,
        offsets: &[usize],
    ) -> Option<Vec<(usize, OffsetIndexMetaData)>> {
        let group = self.metadata.row_group(self.entries.first()?.row_group);
        let mut result = Vec::with_capacity(offsets.len());
        for &leaf in offsets {
            let Some(range) = group.column(leaf).offset_index_range() else {
                continue;
            };
            let Ok(missing) = self.tail.missing(range.clone()) else {
                continue;
            };
            let prefix = match missing {
                Some(target) => {
                    let Some(buffer) = resident.get(target) else {
                        continue;
                    };
                    Some(buffer)
                }
                None => None,
            };
            let Ok(bytes) = self.tail.resolve(range, &mut prefix.into_iter()) else {
                continue;
            };
            let Ok(index) = decode_offset_index(&bytes) else {
                continue;
            };
            result.push((leaf, index));
        }
        (!result.is_empty()).then_some(result)
    }

    fn decode_provider(
        self,
        fetched: Vec<Bytes>,
        carried: Option<Vec<(usize, OffsetIndexMetaData)>>,
    ) -> VortexResult<Arc<dyn PageIndexProvider>> {
        let mut fetched = fetched
            .into_iter()
            .map(|bytes| BufferHandle::new_host(ByteBuffer::from(bytes)));
        let metadata = &self.metadata;

        // parquet-rs stores the dimensions as bounds only. Its sparse
        // builder freezes the entries supplied for this refinement.
        let num_leaves = metadata.file_metadata().schema_descr().num_columns();
        let mut builder = PageIndexBuilder::try_new(metadata.num_row_groups(), num_leaves)
            .map_err(|e| vortex_err!("{e}"))?;
        for entry in &self.entries {
            let bytes = self.tail.resolve(entry.range.clone(), &mut fetched)?;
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
            match self.provider.as_ref().or_else(|| metadata.page_index()) {
                Some(base) => Arc::new(LayeredPageIndex {
                    top: read,
                    base: Arc::clone(base),
                }),
                None => Arc::new(read),
            };
        Ok(page_index)
    }
}

impl ChunkIndexes {
    /// Page statistics describe physical rows only for a non-repeated
    /// column with a coordinate map. Offsets alone remain useful for cuts.
    pub(crate) fn statistics_range(
        metadata: &ParquetMetaData,
        group: usize,
        leaf: usize,
    ) -> Option<Range<u64>> {
        let chunk = metadata.row_groups().get(group)?.columns().get(leaf)?;
        if chunk.column_descr().max_rep_level() != 0
            || (chunk.offset_index_range().is_none()
                && metadata
                    .page_index()
                    .and_then(|p| p.offset_index(group, leaf))
                    .is_none())
        {
            return None;
        }
        chunk.column_index_range()
    }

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
                        Self::statistics_range(metadata, row_group, leaf)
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

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectSpec, PhysicalReadResult};
    use std::sync::Arc;

    #[test]
    fn carried_retains_partial_resident_offsets_when_sibling_misses() -> VortexResult<()> {
        use arrow_array::{Int64Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v1", DataType::Int64, false),
            Field::new("v2", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..128)),
                Arc::new(Int64Array::from_iter_values(1000..1128)),
                Arc::new(Int64Array::from_iter_values(2000..2128)),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))
                .map_err(|e| vortex_err!("{e}"))?;
            writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
            writer.close().map_err(|e| vortex_err!("{e}"))?;
        }
        let file_bytes = Bytes::from(buf);
        let file_len = file_bytes.len() as u64;
        let metadata = Arc::new(
            parquet::file::metadata::ParquetMetaDataReader::new()
                .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Skip)
                .parse_and_finish(&file_bytes)
                .map_err(|e| vortex_err!("{e}"))?,
        );
        let rg = metadata.row_group(0);
        let v1_off = rg
            .column(1)
            .offset_index_range()
            .ok_or_else(|| vortex_err!("v1 offset index"))?;
        let v2_off = rg
            .column(2)
            .offset_index_range()
            .ok_or_else(|| vortex_err!("v2 offset index"))?;
        assert!(v1_off.start < v2_off.start);

        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let object =
            scheduler.register(ObjectSpec::nvme("partial-carried.parquet", Some(file_len)));
        let scope = scheduler.scope();
        let mut session = scope.session();
        // Make ONLY v1's offset index resident via an announced + completed read; leave v2 cold!
        let v1_len = u32::try_from(v1_off.end - v1_off.start)?;
        let target = ReadTarget::new(object, ByteRead::range(v1_off.start, v1_len));
        let mut builder = scandal::io::ReadBatchBuilder::with_capacity(1);
        builder.add_fetch_retained(target, true);
        let _batch = scope.submit_batch(&mut session, builder, scandal::io::FetchPriority::Pioneer);
        let (_, ack) = scheduler
            .issue_reads(None, 1)
            .next()
            .ok_or_else(|| vortex_err!("read"))?;
        let v1_start = usize::try_from(v1_off.start)?;
        let v1_end = usize::try_from(v1_off.end)?;
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::from(file_bytes.slice(v1_start..v1_end))),
            None,
        )));

        let read = ChunkIndexes {
            row_groups: vec![0],
            column_index_leaves: Arc::from([0]),
            offset_index_leaves: Arc::from([0]),
        }
        .describe(
            object,
            Some(file_len),
            Arc::clone(&metadata),
            None,
            None,
            Some(Arc::from([1, 2])),
        )?;

        let resident = ResidentBytes::new(&scheduler);
        let carried = read
            .carried(&resident, &[1, 2])
            .ok_or_else(|| vortex_err!("partial carried offsets must be retained"))?;
        assert_eq!(carried.len(), 1);
        assert_eq!(carried[0].0, 1);
        Ok(())
    }
}
