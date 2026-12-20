//! Which page indexes an opened Parquet file keeps, how opening reads them, and how a plan reads
//! the rest it needs without keeping them.

use std::ops::Range;
use std::slice;
use std::sync::Arc;

use bytes::Bytes;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use scandal::format::ExpansionRequest;
use scandal::io::{ObjectId, ObjectSpec};
use scandal::kernel::morsel::PageMorsels;
use scandal::plan::{FieldOrdinal, IoContext};
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use super::ParquetFile;
use crate::{
    ChunkIndexes, PageIndexLeaves, PageIndexScan, ParquetMetadataLoader, ParquetSchemaMap,
};

/// The footer and column mapping one plan reads its file with.
pub(crate) struct PageIndexed {
    pub(crate) metadata: Arc<ParquetMetaData>,
    pub(crate) schema_map: ParquetSchemaMap,
}

/// The page indexes an opened file keeps in memory.
#[derive(Clone, Debug)]
pub(super) enum PageIndexes {
    /// Every row group's and leaf's, read at open.
    All,
    /// Those of the `resident` leaves (sorted) in every row group, read at open. Each plan reads
    /// the others it needs, starting from `tail`: the bytes the footer read already fetched in
    /// front of the footer, where writers usually put page indexes.
    Leaves {
        resident: Vec<usize>,
        tail: Option<(Range<u64>, Bytes)>,
    },
}

impl ParquetFile {
    fn single_leaf(&self, col: scandal::plan::FieldOrdinal) -> Option<usize> {
        let range = self.schema_map.leaf_range(col)?;
        (range.end == range.start + 1).then_some(range.start)
    }

    /// Open an already bound file for one expansion. Only this path can
    /// omit unused types because its schema is specific to the request.
    pub(crate) async fn open_for_scan(
        loader: &ParquetMetadataLoader,
        preloaded: Option<&Arc<ParquetMetaData>>,
        request: &ExpansionRequest,
        session: VortexSession,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        let object = io
            .scheduler()
            .registration(loader.object_id())
            .ok_or_else(|| vortex_err!("unregistered Parquet object {:?}", loader.object_id()))?;
        let (metadata, tail) = match preloaded {
            Some(footer) => (Arc::clone(footer), None),
            None => loader.load_footer_with_tail(io).await?,
        };
        let file_len = loader.file_len();
        let request = request.clone();
        io.compute(move |_| {
            // Field-table consumers resolve a physical schema before they
            // select columns. Null placeholders would change that schema when
            // the table reorders fields or inserts missing columns.
            let schema = if request.requires_field_sources() {
                ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?
            } else {
                let mut extra = Self::indexed_hint_cols(&request);
                if let Some(order) = request.requirements().ordered.filter(|o| o.fine_zones) {
                    extra.push(order.column);
                }
                extra.extend_from_slice(&request.hints().dict_cols);
                ParquetSchemaMap::for_scan(
                    &metadata,
                    &request.physical_columns(),
                    request.open_conjuncts(),
                    &extra,
                    &session,
                )?
            };
            Ok(Self::from_schema(
                object,
                schema,
                file_len,
                session,
                PageIndexes::Leaves {
                    resident: Vec::new(),
                    tail: tail.and_then(|tail| Self::before_footer(tail, file_len)),
                },
            ))
        })
        .await
    }

    /// Reads the footer of the file `object`, registering it on `io`'s scheduler: one read when
    /// the footer fits the speculative tail, which also resolves an unknown length.
    pub async fn open(
        object: &ObjectSpec,
        session: VortexSession,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        Self::open_with_column_page_indexes(object, &[], session, io).await
    }

    /// Reads the footer of the file `object` and, in every row group, the page indexes of `cols`,
    /// so those columns' zone answers are per page. Only single-leaf columns' indexes are read,
    /// entry by entry, so the cost follows `cols` rather than the file's width.
    pub async fn open_with_column_page_indexes(
        object: &ObjectSpec,
        cols: &[FieldOrdinal],
        session: VortexSession,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        let spec = object.clone();
        let object = io.bind_object(&spec)?;
        let loader = ParquetMetadataLoader::resolve(object, io).await?;
        let (metadata, tail) = loader.load_footer_with_tail(io).await?;
        let file_len = loader.file_len();
        let tail = tail.and_then(|tail| Self::before_footer(tail, file_len));
        let cols = cols.to_vec();
        // A reusable file must not pin a transfer charged to the opening
        // execution. Keep the tail only when the host allows retention.
        let retain = !io
            .scheduler()
            .budget()
            .is_some_and(|b| b.accountant().is_some());
        let footer_tail = if retain { tail.clone() } else { None };
        let (mut footer, indexes) = io
            .compute(move |_| {
                let footer = Self::new(
                    spec,
                    metadata,
                    file_len,
                    session,
                    PageIndexes::Leaves {
                        resident: Vec::new(),
                        tail: footer_tail,
                    },
                )?;
                let mut leaves: Vec<usize> = cols
                    .iter()
                    .filter_map(|&col| footer.single_leaf(col))
                    .collect();
                leaves.sort_unstable();
                leaves.dedup();
                if leaves.is_empty() || footer.metadata.num_row_groups() == 0 {
                    return Ok((footer, None));
                }
                let row_groups: Vec<usize> = (0..footer.metadata.num_row_groups()).collect();
                let leaves: Arc<[usize]> = leaves.into();
                let indexes = ChunkIndexes {
                    row_groups,
                    column_index_leaves: Arc::clone(&leaves),
                    offset_index_leaves: Arc::clone(&leaves),
                    optional_offsets: None,
                };
                Ok((footer, Some((indexes, leaves))))
            })
            .await?;
        let Some((indexes, leaves)) = indexes else {
            return Ok(footer);
        };
        let metadata = indexes
            .read(object, &footer.metadata, tail.as_ref(), io)
            .await?;
        io.compute(move |_| {
            if !Arc::ptr_eq(&metadata, &footer.metadata) {
                footer.schema_map.refresh_metadata(&metadata)?;
                footer.metadata = metadata;
            }
            footer.page_indexes = PageIndexes::Leaves {
                resident: leaves.to_vec(),
                tail: if retain { tail } else { None },
            };
            Ok(footer)
        })
        .await
    }

    /// Reads the footer and every row group's page indexes of the file `object`, so zone answers
    /// are per page and planning reads no metadata.
    pub async fn open_with_page_indexes(
        object: &ObjectSpec,
        session: VortexSession,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        let spec = object.clone();
        let object = io.bind_object(&spec)?;
        let loader = ParquetMetadataLoader::resolve(object, io).await?;
        let (mut metadata, tail) = loader.load_footer_with_tail(io).await?;
        if metadata.num_row_groups() > 0 {
            // Every index is wanted, so the region's covering range is exactly what to read.
            metadata = loader.load_all_page_indexes(metadata, tail, io).await?;
        }
        io.compute(move |_| Self::new(spec, metadata, loader.file_len(), session, PageIndexes::All))
            .await
    }

    /// The part of a footer tail read that precedes the footer itself, where page indexes live;
    /// `None` when the read held nothing else.
    fn before_footer(
        (range, bytes): (Range<u64>, Bytes),
        file_len: u64,
    ) -> Option<(Range<u64>, Bytes)> {
        const FOOTER_TRAILER: usize = 8;
        let len = bytes.len();
        if range.end != file_len || len < FOOTER_TRAILER {
            return None;
        }
        let footer_len = bytes
            .get(len - FOOTER_TRAILER..len - 4)
            .and_then(|b| <[u8; 4]>::try_from(b).ok())
            .map(u32::from_le_bytes)?;
        let keep = len.checked_sub(FOOTER_TRAILER + usize::try_from(footer_len).ok()?)?;
        (keep > 0).then(|| (range.start..range.start + keep as u64, bytes.slice(..keep)))
    }

    /// Bound the unread leaves for this scan. The group may later discharge
    /// predicates before it requests its own indexes.
    pub(super) fn page_refinement(
        &self,
        request: &ExpansionRequest,
        group_count: usize,
        morsels: PageMorsels,
    ) -> Option<PageRefinement> {
        let PageIndexes::Leaves { resident, tail } = &self.page_indexes else {
            return None;
        };
        let unread = |leaves: Vec<usize>| -> Vec<usize> {
            leaves
                .into_iter()
                .filter(|leaf| resident.binary_search(leaf).is_err())
                .collect()
        };
        let finest: Vec<usize> = request
            .requirements()
            .ordered
            .filter(|o| o.fine_zones)
            .and_then(|o| self.single_leaf(o.column))
            .into_iter()
            .collect();
        let finest = unread(finest);
        if !request.may_read_page_indexes() {
            // Schema remapping and row addresses need concrete fields, not
            // page statistics. Only fine ordering requires the key's cuts.
            return (!finest.is_empty()).then(|| PageRefinement {
                column_index_leaves: Arc::from([]),
                offset_index_leaves: finest.into(),
                offered: Arc::from([]),
                tail: tail.clone(),
            });
        }
        let cols = self.open_cols(request);
        let extra = Self::indexed_hint_cols(request);
        let conjuncts = request.open_conjuncts();
        let scan = PageIndexScan {
            cols: &cols,
            conjuncts,
            extra_indexed_cols: &extra,
            load_offset_index: true,
            surviving_row_groups: group_count,
            morsels,
        };
        let (mut column_index_leaves, mut offset_index_leaves) =
            match PageIndexLeaves::for_scan(&self.metadata, &self.schema_map, scan) {
                Some(leaves) => (unread(leaves.filter), unread(leaves.offset)),
                None => (Vec::new(), Vec::new()),
            };
        for leaves in [&mut column_index_leaves, &mut offset_index_leaves] {
            leaves.extend_from_slice(&finest);
            leaves.sort_unstable();
            leaves.dedup();
        }
        if column_index_leaves.is_empty() && offset_index_leaves.is_empty() {
            return None;
        }
        Some(PageRefinement {
            column_index_leaves: column_index_leaves.into(),
            offset_index_leaves: offset_index_leaves.into(),
            offered: conjuncts.iter().map(|c| c.eval.clone()).collect(),
            tail: tail.clone(),
        })
    }

    /// Columns the needs keep per-page evidence on though no conjunct filters them: those
    /// dynamic filters tighten on, and the columns zones are ordered or reordered by.
    fn indexed_hint_cols(request: &ExpansionRequest) -> Vec<FieldOrdinal> {
        let requirements = request.requirements();
        let mut cols = requirements.dynamic_zone_cols.clone();
        cols.extend(requirements.ordered.map(|ordered| ordered.column));
        cols.sort_unstable();
        cols.dedup();
        cols
    }
}

#[derive(Debug)]
pub(crate) struct PageRefinement {
    pub(crate) offered: Arc<[BoundExpression]>,
    column_index_leaves: Arc<[usize]>,
    offset_index_leaves: Arc<[usize]>,
    tail: Option<(Range<u64>, Bytes)>,
}

impl PageRefinement {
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
            extra_indexed_cols: &ParquetFile::indexed_hint_cols(request),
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
        let unread = |initial: &[usize], remaining: &[usize]| {
            remaining
                .iter()
                .copied()
                .filter(|leaf| needed && initial.binary_search(leaf).is_ok())
                .collect()
        };
        let pages = Self {
            column_index_leaves: unread(&self.column_index_leaves, &leaves.filter),
            offset_index_leaves: unread(&self.offset_index_leaves, &leaves.offset),
            offered: Arc::clone(&self.offered),
            tail: self.tail.clone(),
        };
        (pages, leaves)
    }

    /// Resident evidence precedes any cold dependency. A predicate needs
    /// statistics and locations together, a projection only locations.
    pub(crate) fn defer(
        &mut self,
        metadata: &ParquetMetaData,
        page_index: Option<&Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
        id: usize,
        filter: &[usize],
        initial: bool,
    ) -> Option<Self> {
        if filter.is_empty() || self.offset_index_leaves.is_empty() {
            return None;
        }
        let group = metadata.row_group(id);
        let local = |&leaf: &usize| {
            let col = group.column(leaf);
            col.column_index_range().is_some_and(|r| self.in_tail(&r))
                && col.offset_index_range().is_some_and(|r| self.in_tail(&r))
        };
        let pi = page_index.or_else(|| metadata.page_index());
        if initial
            && !self.resident(metadata, &[id])
            && (pi.is_some_and(|index| {
                filter.iter().any(|&i| {
                    index.column_index(id, i).is_some() && index.offset_index(id, i).is_some()
                })
            }) || self.column_index_leaves.iter().any(local))
        {
            let (now, later): (Vec<_>, Vec<_>) =
                self.column_index_leaves.iter().copied().partition(local);
            let (locations, pending): (Vec<_>, Vec<_>) = self
                .offset_index_leaves
                .iter()
                .copied()
                .partition(|leaf| now.binary_search(leaf).is_ok());
            self.column_index_leaves = now.into();
            self.offset_index_leaves = locations.into();
            return Some(Self {
                column_index_leaves: later.into(),
                offset_index_leaves: pending.into(),
                offered: Arc::clone(&self.offered),
                tail: self.tail.clone(),
            });
        }
        if self.column_index_leaves.is_empty() {
            return None;
        }
        let (keys, payload): (Vec<_>, Vec<_>) = self
            .offset_index_leaves
            .iter()
            .copied()
            .partition(|c| filter.binary_search(c).is_ok());
        if payload.is_empty() {
            return None;
        }
        let offsets = Self {
            column_index_leaves: Arc::from([]),
            offset_index_leaves: payload.into(),
            offered: Arc::clone(&self.offered),
            tail: self.tail.clone(),
        };
        if !offsets.ranges(metadata, id).any(|r| !offsets.in_tail(&r)) {
            return None;
        }
        self.offset_index_leaves = keys.into();
        Some(offsets)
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
    pub(super) fn resident(&self, metadata: &ParquetMetaData, groups: &[usize]) -> bool {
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
        self.column_index_leaves
            .iter()
            .filter_map(|&i| cols.get(i)?.column_index_range())
            .chain(
                self.offset_index_leaves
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
        base_page_index: Option<&Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
        row_groups: &[usize],
        deferred: Option<&Self>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>> {
        if self.column_index_leaves.is_empty() && self.offset_index_leaves.is_empty() {
            return Ok(base_page_index.cloned());
        }
        let loaded = ChunkIndexes {
            row_groups: row_groups.to_vec(),
            column_index_leaves: Arc::clone(&self.column_index_leaves),
            offset_index_leaves: Arc::clone(&self.offset_index_leaves),
            optional_offsets: deferred
                .filter(|p| p.column_index_leaves.is_empty())
                .map(|p| Arc::clone(&p.offset_index_leaves)),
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
        if self.column_index_leaves.is_empty() && self.offset_index_leaves.is_empty() {
            return Ok(Arc::clone(metadata));
        }
        ChunkIndexes {
            row_groups: row_groups.to_vec(),
            column_index_leaves: Arc::clone(&self.column_index_leaves),
            offset_index_leaves: Arc::clone(&self.offset_index_leaves),
            optional_offsets: deferred
                .filter(|p| p.column_index_leaves.is_empty())
                .map(|p| Arc::clone(&p.offset_index_leaves)),
        }
        .read(object, metadata, self.tail.as_ref(), io)
        .await
    }

    /// A transfer seeded by a key may have supplied the whole directory.
    pub(crate) fn satisfied_provider(
        &self,
        metadata: &ParquetMetaData,
        page_index: Option<&Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
        id: usize,
    ) -> bool {
        self.column_index_leaves.is_empty()
            && page_index
                .or_else(|| metadata.page_index())
                .is_some_and(|index| {
                    self.offset_index_leaves.iter().all(|&i| {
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
