//! Which page indexes an opened Parquet file keeps, how opening reads them, and how a plan reads
//! the rest it needs without keeping them.

mod refinement;
pub(crate) use refinement::PageRefinement;

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use scandal::format::{ExpansionRequest, PageIndexPlan};
use scandal::io::ObjectSpec;
use scandal::kernel::morsel::PageMorsels;
use scandal::plan::{FieldOrdinal, IoContext};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use super::ParquetFile;
use crate::{
    ChunkIndexes, PageIndexLeaves, PageIndexScan, ParquetMetadataLoader, ParquetSchemaMap,
};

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
    fn single_leaf(&self, col: FieldOrdinal) -> Option<usize> {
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
            // Field-table and schema-projected consumers resolve a physical schema
            // before selecting columns. Null placeholders would change that schema
            // when the table reorders fields or inserts missing columns.
            let schema = if request.requires_exact_schema() || request.requires_field_sources() {
                ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?
            } else {
                ParquetSchemaMap::for_scan(
                    &metadata,
                    &request.physical_columns(),
                    request.open_conjuncts(),
                    &request.schema_hint_columns(),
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
        // execution. Keep the tail only when the host allows retention, and
        // detach bytes if a host-reserving budget owns the opening grant.
        let retain = io
            .scheduler()
            .budget()
            .is_none_or(|b| b.allows_file_retention());
        let detach = io
            .scheduler()
            .budget()
            .is_some_and(|b| b.reserves_host_io() && b.allows_file_retention());
        // Resolve single-leaf columns directly from `ParquetMetaData` before constructing
        // `ParquetSchemaMap` so `ArrowReaderMetadata::try_new` runs ONCE instead of twice!
        let mut leaves: Vec<usize> = cols
            .iter()
            .filter_map(|&col| ParquetSchemaMap::single_leaf_in_metadata(&metadata, col))
            .collect();
        leaves.sort_unstable();
        leaves.dedup();
        let metadata = if !leaves.is_empty() && metadata.num_row_groups() > 0 {
            let row_groups: Vec<usize> = (0..metadata.num_row_groups()).collect();
            let leaves_arc: Arc<[usize]> = leaves.clone().into();
            let indexes = ChunkIndexes {
                row_groups,
                column_index_leaves: Arc::clone(&leaves_arc),
                offset_index_leaves: leaves_arc,
            };
            let suffix = tail.clone();
            io.resolve_decode(move |_| indexes.footer(object, Some(file_len), metadata, suffix))
                .await?
        } else {
            leaves.clear();
            metadata
        };
        let footer_tail = if retain {
            tail.map(|(range, bytes)| {
                let bytes = if detach {
                    Bytes::copy_from_slice(&bytes)
                } else {
                    bytes
                };
                (range, bytes)
            })
        } else {
            None
        };
        let expected_leaves = leaves.clone();
        io.compute(move |_| {
            let file = Self::new(
                spec,
                metadata,
                file_len,
                session,
                PageIndexes::Leaves {
                    resident: leaves,
                    tail: footer_tail,
                },
            )?;
            #[cfg(debug_assertions)]
            if file.metadata.num_row_groups() > 0 {
                let mut schema_leaves: Vec<usize> = cols
                    .iter()
                    .filter_map(|&col| file.single_leaf(col))
                    .collect();
                schema_leaves.sort_unstable();
                schema_leaves.dedup();
                debug_assert_eq!(
                    expected_leaves, schema_leaves,
                    "single_leaf_in_metadata must match ParquetFile::single_leaf 1:1"
                );
            }
            let _ = expected_leaves;
            Ok(file)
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
        indexes: PageIndexPlan,
        group_count: usize,
        morsels: PageMorsels,
    ) -> Option<PageRefinement> {
        let PageIndexes::Leaves { resident, tail } = &self.page_indexes else {
            return None;
        };
        let unread = |leaf: &usize| resident.binary_search(leaf).is_err();
        match indexes {
            PageIndexPlan::Skip => return None,
            PageIndexPlan::KeyOffsets(key) => {
                let leaf = self.single_leaf(key).filter(unread)?;
                return Some(PageRefinement::new(
                    Arc::from([]),
                    Arc::from([leaf]),
                    Arc::from([]),
                    tail.clone(),
                ));
            }
            PageIndexPlan::AtOpen | PageIndexPlan::OnDemand => {}
        }
        let conjuncts = request.open_conjuncts();
        let scan = PageIndexScan {
            cols: &request.physical_columns(),
            conjuncts,
            extra_indexed_cols: &request.index_columns(),
            load_offset_index: true,
            surviving_row_groups: group_count,
            morsels,
        };
        let mut leaves = PageIndexLeaves::for_scan(&self.metadata, &self.schema_map, scan)?;
        leaves.filter.retain(unread);
        leaves.offset.retain(unread);
        if leaves.filter.is_empty() && leaves.offset.is_empty() {
            return None;
        }
        Some(PageRefinement::new(
            leaves.filter.into(),
            leaves.offset.into(),
            conjuncts.iter().map(|c| c.eval.clone()).collect(),
            tail.clone(),
        ))
    }
}
