//! Which page indexes an opened Parquet file keeps, how opening reads them, and how a plan reads
//! the rest it needs without keeping them.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::file::metadata::ParquetMetaData;
use scandal::compile::CompiledConjunct;
use scandal::format::FileScanRequest;
use scandal::io::{ObjectId, ObjectSpec};
use scandal::plan::{FieldId, IoCx};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use super::ParquetFileMetadata;
use crate::{
    ChunkIndexes, PageIndexLeaves, PageIndexScan, ParquetMetadataLoader, ParquetSchemaMap,
};

/// The footer and column mapping one plan reads its file with.
pub(super) struct PageIndexed {
    pub(super) metadata: Arc<ParquetMetaData>,
    pub(super) schema_map: ParquetSchemaMap,
    /// Leaves whose page indexes the plan read for [`ScanHints::finest_zones`], beyond those
    /// resident.
    ///
    /// [`ScanHints::finest_zones`]: scandal::format::ScanHints::finest_zones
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

impl ParquetFileMetadata {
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
        let object = io.scheduler().register(spec.clone());
        let loader = ParquetMetadataLoader::resolve(object, io).await?;
        let (metadata, tail) = loader.load_footer_with_tail(io).await?;
        let file_len = loader.file_len();
        let tail = tail.and_then(|tail| Self::before_footer(tail, file_len));
        let footer = Self::new(
            spec,
            metadata,
            file_len,
            session,
            PageIndexes::Leaves {
                resident: Vec::new(),
                tail: tail.clone(),
            },
        )?;
        let mut leaves: Vec<usize> = cols
            .iter()
            .filter_map(|&col| footer.single_leaf(col))
            .collect();
        leaves.sort_unstable();
        leaves.dedup();
        if leaves.is_empty() || footer.metadata.num_row_groups() == 0 {
            return Ok(footer);
        }
        let row_groups: Vec<usize> = (0..footer.metadata.num_row_groups()).collect();
        let metadata = ChunkIndexes {
            row_groups: &row_groups,
            column_index_leaves: &leaves,
            offset_index_leaves: &leaves,
        }
        .read(object, &footer.metadata, tail.as_ref(), io)
        .await?;
        Self::new(
            footer.object,
            metadata,
            file_len,
            footer.session,
            PageIndexes::Leaves {
                resident: leaves,
                tail,
            },
        )
    }

    /// Reads the footer and every row group's page indexes of the file `object`, so zone answers
    /// are per page and planning reads no metadata.
    pub async fn open_with_page_indexes(
        object: &ObjectSpec,
        session: VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        let spec = object.clone();
        let object = io.scheduler().register(spec.clone());
        let loader = ParquetMetadataLoader::resolve(object, io).await?;
        let (mut metadata, tail) = loader.load_footer_with_tail(io).await?;
        if metadata.num_row_groups() > 0 {
            // Every index is wanted, so the region's covering range is exactly what to read.
            let row_groups: Vec<usize> = (0..metadata.num_row_groups()).collect();
            let leaves: Vec<usize> =
                (0..metadata.file_metadata().schema_descr().num_columns()).collect();
            metadata = loader
                .load_page_indexes_with_tail(
                    metadata,
                    &row_groups,
                    &leaves,
                    &leaves,
                    tail.as_ref(),
                    io,
                )
                .await?;
        }
        Self::new(spec, metadata, loader.file_len(), session, PageIndexes::All)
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

    /// The footer and column mapping to plan `row_groups` with: as opened, plus the page indexes
    /// the scan needs that are not resident, read for just those row groups, and those of the
    /// columns [`ScanHints::finest_zones`](scandal::format::ScanHints::finest_zones) names. The
    /// read indexes are not kept, so this file's zone answers stay what it answered when opened.
    pub(super) async fn page_indexed(
        &self,
        object: ObjectId,
        request: &FileScanRequest,
        conjuncts: &[CompiledConjunct],
        row_groups: &[usize],
        io: &mut IoCx<'_>,
    ) -> VortexResult<PageIndexed> {
        let opened = || PageIndexed {
            metadata: Arc::clone(&self.metadata),
            schema_map: self.schema_map.clone(),
            finest_read: Vec::new(),
        };
        let PageIndexes::Leaves { resident, tail } = &self.page_indexes else {
            return Ok(opened());
        };
        let unread = |leaves: Vec<usize>| -> Vec<usize> {
            leaves
                .into_iter()
                .filter(|leaf| resident.binary_search(leaf).is_err())
                .collect()
        };
        let mut finest: Vec<usize> = request
            .hints
            .finest_zones
            .iter()
            .filter_map(|&col| self.single_leaf(col))
            .collect();
        finest.sort_unstable();
        finest.dedup();
        let finest = unread(finest);
        let cols = self.open_cols(request);
        let extra = Self::indexed_hint_cols(request);
        let scan = PageIndexScan {
            cols: &cols,
            conjuncts,
            extra_indexed_cols: &extra,
            load_offset_index: true,
            surviving_row_groups: row_groups.len(),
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
            return Ok(opened());
        }
        let metadata = ChunkIndexes {
            row_groups,
            column_index_leaves: &column_index_leaves,
            offset_index_leaves: &offset_index_leaves,
        }
        .read(object, &self.metadata, tail.as_ref(), io)
        .await?;
        let mut schema_map = self.schema_map.clone();
        schema_map.refresh_metadata(&metadata)?;
        Ok(PageIndexed {
            metadata,
            schema_map,
            finest_read: finest,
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

    /// Columns the hints keep per-page evidence on though no conjunct filters them: those
    /// dynamic filters tighten on, and the columns zones are ordered or reordered by.
    fn indexed_hint_cols(request: &FileScanRequest) -> Vec<FieldId> {
        let hints = &request.hints;
        let mut cols = hints.dynamic_zone_cols.clone();
        cols.extend(hints.ordered.map(|ordered| ordered.column));
        cols.extend(hints.zone_order.map(|order| order.column));
        cols.sort_unstable();
        cols.dedup();
        cols
    }
}
