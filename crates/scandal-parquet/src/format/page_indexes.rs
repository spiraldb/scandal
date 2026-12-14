//! Which page indexes an opened Parquet file keeps, how opening reads them, and how a plan reads
//! the rest it needs without keeping them.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use scandal::format::ExpansionRequest;
use scandal::io::{ObjectId, ObjectSpec};
use scandal::plan::{FieldId, IoCx};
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
    /// Leaves whose page indexes the plan read for [`ScanRequirements::finest_zones`], beyond those
    /// resident.
    ///
    /// [`ScanRequirements::finest_zones`]: scandal::format::ScanRequirements::finest_zones
    finest_read: Vec<usize>,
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
    /// Open an already bound file for one expansion. Only this path can
    /// omit unused types because its schema is specific to the request.
    pub(crate) async fn open_for_scan(
        loader: &ParquetMetadataLoader,
        preloaded: Option<&Arc<ParquetMetaData>>,
        request: &ExpansionRequest,
        session: VortexSession,
        io: &mut IoCx<'_>,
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
                extra.extend_from_slice(&request.requirements().finest_zones);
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
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        Self::open_with_column_page_indexes(object, &[], session, io).await
    }

    /// Reads the footer of the file `object` and, in every row group, the page indexes of `cols`,
    /// so those columns' zone answers are per page. Only single-leaf columns' indexes are read,
    /// entry by entry, so the cost follows `cols` rather than the file's width.
    pub async fn open_with_column_page_indexes(
        object: &ObjectSpec,
        cols: &[FieldId],
        session: VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        let spec = object.clone();
        let object = io.bind_object(&spec)?;
        let loader = ParquetMetadataLoader::resolve(object, io).await?;
        let (metadata, tail) = loader.load_footer_with_tail(io).await?;
        let file_len = loader.file_len();
        let tail = tail.and_then(|tail| Self::before_footer(tail, file_len));
        let cols = cols.to_vec();
        let footer_tail = tail.clone();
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
                tail,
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
        io: &mut IoCx<'_>,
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

    /// Keep the original page indexes available for file-wide zone answers
    /// even when the scan lowers whole row groups from the footer alone.
    pub(super) fn resident_pages(&self, footer_only: bool) -> VortexResult<PageIndexed> {
        let mut schema_map = self.schema_map.clone();
        let metadata = if footer_only && self.metadata.page_index().is_some() {
            let footer = Arc::new(
                self.metadata
                    .as_ref()
                    .clone()
                    .into_builder()
                    .set_page_index(None)
                    .build(),
            );
            schema_map.refresh_metadata(&footer)?;
            footer
        } else {
            Arc::clone(&self.metadata)
        };
        Ok(PageIndexed {
            metadata,
            schema_map,
            finest_read: Vec::new(),
        })
    }

    /// Select leaves once for a scan. Workers can acquire them independently
    /// for each group that still has live rows after testing the footer.
    pub(super) fn page_refinement(
        &self,
        request: &ExpansionRequest,
        group_count: usize,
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
        let mut finest: Vec<usize> = request
            .requirements()
            .finest_zones
            .iter()
            .filter_map(|&col| self.single_leaf(col))
            .collect();
        finest.sort_unstable();
        finest.dedup();
        let finest = unread(finest);
        let cols = self.open_cols(request);
        let extra = Self::indexed_hint_cols(request);
        let conjuncts = request.open_conjuncts();
        let scan = PageIndexScan {
            cols: &cols,
            conjuncts,
            extra_indexed_cols: &extra,
            load_offset_index: true,
            surviving_row_groups: group_count,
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
            finest,
            tail: tail.clone(),
        })
    }

    /// This file as planning saw it, when planning read the finest zones of `planned` for every
    /// row group: it answers zone questions from those page indexes too. A fresh answer cache,
    /// because the cached answers were computed without them.
    pub(super) fn with_planned_zones(&self, planned: PageIndexed) -> Option<Self> {
        let PageIndexes::Leaves { resident, tail } = &self.page_indexes else {
            return None;
        };
        if planned.finest_read.is_empty() {
            return None;
        }
        let mut resident = resident.clone();
        resident.extend(planned.finest_read);
        resident.sort_unstable();
        resident.dedup();
        Some(Self {
            metadata: planned.metadata,
            schema_map: planned.schema_map,
            page_indexes: PageIndexes::Leaves {
                resident,
                tail: tail.clone(),
            },
            zone_answers: Arc::default(),
            ..self.clone()
        })
    }

    /// Columns the needs keep per-page evidence on though no conjunct filters them: those
    /// dynamic filters tighten on, and the columns zones are ordered or reordered by.
    fn indexed_hint_cols(request: &ExpansionRequest) -> Vec<FieldId> {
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
    finest: Vec<usize>,
    tail: Option<(Range<u64>, Bytes)>,
}

impl PageRefinement {
    /// A group with no page locations should never need a refinement task.
    pub(crate) fn has_entries(&self, metadata: &ParquetMetaData, group: usize) -> bool {
        let cols = metadata.row_group(group).columns();
        self.column_index_leaves.iter().any(|&i| {
            cols.get(i)
                .is_some_and(|c| c.column_index_range().is_some())
        }) || self.offset_index_leaves.iter().any(|&i| {
            cols.get(i)
                .is_some_and(|c| c.offset_index_range().is_some())
        })
    }

    pub(crate) async fn read(
        &self,
        object: ObjectId,
        metadata: &Arc<ParquetMetaData>,
        row_groups: &[usize],
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<ParquetMetaData>> {
        ChunkIndexes {
            row_groups: row_groups.to_vec(),
            column_index_leaves: Arc::clone(&self.column_index_leaves),
            offset_index_leaves: Arc::clone(&self.offset_index_leaves),
        }
        .read(object, metadata, self.tail.as_ref(), io)
        .await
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
            finest_read: self.finest.clone(),
        })
    }
}
