//! Deferred per-group page-index reads and residual leaf selection.

use std::ops::Range;
use std::slice;
use std::sync::Arc;

use bytes::Bytes;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::page_index::PageIndexProvider;
use scandal::format::{ExpansionRequest, PageIndexBatch, PageIndexResidency};
use scandal::io::ObjectId;
use scandal::kernel::morsel::PageMorsels;
use scandal::plan::IoContext;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

use super::PageIndexed;
use crate::{ChunkIndexes, PageIndexLeaves, PageIndexScan, ParquetSchemaMap};

#[derive(Debug)]
pub(crate) struct PageRefinement {
    pub(crate) offered: Arc<[BoundExpression]>,
    batch: PageIndexBatch,
    tail: Option<(Range<u64>, Bytes)>,
}

struct GroupIndexes<'a> {
    pages: &'a PageRefinement,
    metadata: &'a ParquetMetaData,
    provider: Option<&'a Arc<dyn PageIndexProvider>>,
    id: usize,
}

impl PageIndexResidency for GroupIndexes<'_> {
    fn all_resident(&self) -> bool {
        self.pages.resident(self.metadata, &[self.id])
    }

    fn decoded(&self, leaf: usize) -> bool {
        self.provider.is_some_and(|index| {
            index.column_index(self.id, leaf).is_some()
                && index.offset_index(self.id, leaf).is_some()
        })
    }

    fn local_pair(&self, leaf: usize) -> bool {
        let column = self.metadata.row_group(self.id).column(leaf);
        column
            .column_index_range()
            .is_some_and(|r| self.pages.in_tail(&r))
            && column
                .offset_index_range()
                .is_some_and(|r| self.pages.in_tail(&r))
    }

    fn cold_offset(&self, leaf: usize) -> bool {
        self.metadata
            .row_group(self.id)
            .column(leaf)
            .offset_index_range()
            .is_some_and(|r| !self.pages.in_tail(&r))
    }
}

impl PageRefinement {
    pub(super) fn new(
        column_index_leaves: Arc<[usize]>,
        offset_index_leaves: Arc<[usize]>,
        offered: Arc<[BoundExpression]>,
        tail: Option<(Range<u64>, Bytes)>,
    ) -> Self {
        Self {
            offered,
            batch: PageIndexBatch::new(column_index_leaves, offset_index_leaves),
            tail,
        }
    }

    /// Reuse the scan's physical selection rules after group evidence has
    /// narrowed demand. Intersect with the original unread sets so neither
    /// resident indexes nor fields outside this file binding are fetched.
    pub(crate) fn residual(
        &self,
        metadata: &ParquetMetaData,
        schema: &ParquetSchemaMap,
        request: &ExpansionRequest,
        group: usize,
        group_count: usize,
        morsels: PageMorsels,
    ) -> (Self, PageIndexLeaves) {
        let scan = PageIndexScan {
            cols: &request.physical_columns(),
            conjuncts: request.open_conjuncts(),
            extra_indexed_cols: &request.index_columns(),
            load_offset_index: true,
            surviving_row_groups: group_count,
            morsels,
        };
        let (leaves, needed) = PageIndexLeaves::for_groups(
            metadata,
            schema,
            scan,
            slice::from_ref(metadata.row_group(group)),
        );
        // Already resident leaves still contribute to the window cost and
        // may supply the anchor even when no further reads are needed.
        let batch = if needed {
            self.batch.residual(&leaves.filter, &leaves.offset)
        } else {
            self.batch.residual(&[], &[])
        };
        (self.with_batch(batch), leaves)
    }

    fn with_batch(&self, batch: PageIndexBatch) -> Self {
        Self {
            batch,
            offered: Arc::clone(&self.offered),
            tail: self.tail.clone(),
        }
    }

    pub(crate) fn defer(
        &mut self,
        request: &ExpansionRequest,
        metadata: &ParquetMetaData,
        page_index: Option<&Arc<dyn PageIndexProvider>>,
        id: usize,
        filter: &[usize],
    ) -> Option<Self> {
        let group = GroupIndexes {
            pages: self,
            metadata,
            provider: page_index.or_else(|| metadata.page_index()),
            id,
        };
        let (now, later) = self.batch.split(request, filter, &group)?;
        self.batch = now;
        Some(self.with_batch(later))
    }

    fn in_tail(&self, r: &Range<u64>) -> bool {
        self.tail
            .as_ref()
            .is_some_and(|(tail, _)| tail.start <= r.start && r.end <= tail.end)
    }

    pub(crate) fn describe_neighbors(
        &self,
        object: ObjectId,
        metadata: &ParquetMetaData,
        groups: &[(usize, u64)],
        id: usize,
        deferred: Option<&Self>,
        io: &mut IoContext<'_>,
    ) {
        if (groups.len() > 1 || deferred.is_some()) && !self.resident(metadata, &[id]) {
            // Include deferred offsets in the same bounded offer as the other
            // groups. Only the scheduler can tell which will ride a key read.
            let later = |group| {
                deferred
                    .into_iter()
                    .flat_map(move |o| o.ranges(metadata, group))
            };
            let siblings = groups
                .iter()
                .filter(|(group, _)| *group != id)
                .flat_map(|&(group, _)| self.ranges(metadata, group).chain(later(group)));
            let ranges = later(id).chain(siblings).filter(|r| !self.in_tail(r));
            io.announce_metadata(object, ranges);
        }
    }

    /// The opening suffix can already cover the entire refinement. In that
    /// case a single decode preserves pre-window pruning without issuing I/O.
    pub(crate) fn resident(&self, metadata: &ParquetMetaData, groups: &[usize]) -> bool {
        let Some((tail, _)) = &self.tail else {
            return false;
        };
        groups.iter().all(|&group| {
            self.ranges(metadata, group)
                .all(|r| tail.start <= r.start && r.end <= tail.end)
        })
    }

    fn ranges<'a>(
        &'a self,
        metadata: &'a ParquetMetaData,
        group: usize,
    ) -> impl Iterator<Item = Range<u64>> + 'a {
        let cols = metadata.row_group(group).columns();
        self.batch
            .statistics
            .iter()
            .filter_map(|&i| cols.get(i)?.column_index_range())
            .chain(
                self.batch
                    .offsets
                    .iter()
                    .filter_map(|&i| cols.get(i)?.offset_index_range()),
            )
    }

    /// A group with no page locations should never need a refinement task.
    pub(crate) fn has_entries(&self, metadata: &ParquetMetaData, group: usize) -> bool {
        self.ranges(metadata, group).next().is_some()
    }

    pub(crate) async fn read_provider(
        &self,
        object: ObjectId,
        metadata: &Arc<ParquetMetaData>,
        base_page_index: Option<&Arc<dyn PageIndexProvider>>,
        row_groups: &[usize],
        deferred: Option<&Self>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<Arc<dyn PageIndexProvider>>> {
        if self.batch.statistics.is_empty() && self.batch.offsets.is_empty() {
            return Ok(base_page_index.cloned());
        }
        let loaded = ChunkIndexes {
            row_groups: row_groups.to_vec(),
            column_index_leaves: Arc::clone(&self.batch.statistics),
            offset_index_leaves: Arc::clone(&self.batch.offsets),
            optional_offsets: deferred
                .filter(|p| p.batch.statistics.is_empty())
                .map(|p| Arc::clone(&p.batch.offsets)),
        }
        .read_provider(object, metadata, base_page_index, self.tail.as_ref(), io)
        .await?;
        Ok(loaded.or_else(|| base_page_index.cloned()))
    }

    pub(crate) async fn read(
        &self,
        object: ObjectId,
        metadata: &Arc<ParquetMetaData>,
        row_groups: &[usize],
        deferred: Option<&Self>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<ParquetMetaData>> {
        if self.batch.statistics.is_empty() && self.batch.offsets.is_empty() {
            return Ok(Arc::clone(metadata));
        }
        ChunkIndexes {
            row_groups: row_groups.to_vec(),
            column_index_leaves: Arc::clone(&self.batch.statistics),
            offset_index_leaves: Arc::clone(&self.batch.offsets),
            optional_offsets: deferred
                .filter(|p| p.batch.statistics.is_empty())
                .map(|p| Arc::clone(&p.batch.offsets)),
        }
        .read(object, metadata, self.tail.as_ref(), io)
        .await
    }

    /// A transfer seeded by a key may have supplied the whole directory.
    pub(crate) fn satisfied_provider(
        &self,
        metadata: &ParquetMetaData,
        page_index: Option<&Arc<dyn PageIndexProvider>>,
        id: usize,
    ) -> bool {
        self.batch.statistics.is_empty()
            && page_index
                .or_else(|| metadata.page_index())
                .is_some_and(|index| {
                    self.batch.offsets.iter().all(|&i| {
                        metadata
                            .row_group(id)
                            .column(i)
                            .offset_index_range()
                            .is_none()
                            || index.offset_index(id, i).is_some()
                    })
                })
    }

    /// Refresh Arrow's schema on the same compute turn that consumes the indexes.
    pub(crate) fn indexed(
        &self,
        schema: &ParquetSchemaMap,
        metadata: Arc<ParquetMetaData>,
    ) -> VortexResult<PageIndexed> {
        let mut schema_map = schema.clone();
        if !Arc::ptr_eq(&metadata, schema.arrow_metadata().metadata()) {
            schema_map.refresh_metadata(&metadata)?;
        }
        Ok(PageIndexed {
            metadata,
            schema_map,
        })
    }
}
