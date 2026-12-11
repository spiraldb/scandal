//! Parquet as a [`FileFormat`]: opens footers (and, when asked, page indexes), and plans scans
//! from them.

mod plan;
mod summary;
#[cfg(test)]
mod tests;
mod zones;

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use scandal::compile::{CompiledConjunct, DictPushdownEligibility};
use scandal::format::{
    FileFormat, FileMetadata, FileOpenOptions, FilePlan, FileScanRequest, ZoneAnswerCache,
    ZoneAnswers, ZoneGrain,
};
use scandal::io::ObjectId;
use scandal::plan::{AggRequest, ColMask, FieldId, IoCx};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::{ParquetBloomIndex, ParquetMetadataLoader, ParquetSchemaMap};

/// Apache Parquet files.
#[derive(Clone, Debug)]
pub struct ParquetFormat {
    session: VortexSession,
}

impl ParquetFormat {
    /// Parquet read with `session`'s Vortex types and functions.
    #[must_use]
    pub const fn new(session: VortexSession) -> Self {
        Self { session }
    }
}

impl FileFormat for ParquetFormat {
    fn name(&self) -> &'static str {
        "parquet"
    }

    fn extension(&self) -> &'static str {
        "parquet"
    }

    fn open<'a>(
        &'a self,
        object: ObjectId,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn FileMetadata>>> {
        async move {
            let file = ParquetFileMetadata::open(object, self.session.clone(), io).await?;
            Ok(Arc::new(file) as Arc<dyn FileMetadata>)
        }
        .boxed()
    }

    fn open_with<'a>(
        &'a self,
        object: ObjectId,
        options: FileOpenOptions,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn FileMetadata>>> {
        async move {
            let session = self.session.clone();
            let file = if options.finest_zones {
                ParquetFileMetadata::open_with_page_indexes(object, session, io).await?
            } else {
                ParquetFileMetadata::open(object, session, io).await?
            };
            Ok(Arc::new(file) as Arc<dyn FileMetadata>)
        }
        .boxed()
    }
}

/// A Parquet file's footer, its column mapping, and its page indexes when they are resident.
///
/// Opened with [`Self::open`], only the footer is in memory: zone answers come from row-group
/// statistics, and each [`FileMetadata::plan`] reads the page indexes of the row groups and
/// columns it keeps, without keeping them here. Opened with [`Self::open_with_page_indexes`],
/// every page index is resident: zone answers come from pages and planning reads no metadata.
#[derive(Clone, Debug)]
pub struct ParquetFileMetadata {
    metadata: Arc<ParquetMetaData>,
    schema_map: ParquetSchemaMap,
    file_len: u64,
    row_count: u64,
    session: VortexSession,
    page_indexes: PageIndexes,
    /// Zone answers already computed, shared by clones.
    zone_answers: Arc<ZoneAnswerCache>,
}

/// Whether a file's page indexes are in memory.
#[derive(Clone, Debug)]
enum PageIndexes {
    /// Loaded for every row group and leaf, at open.
    Resident,
    /// Read by each plan for what it keeps, starting from the bytes the footer read already
    /// fetched in front of the footer, where writers usually put page indexes.
    Unread { tail: Option<(Range<u64>, Bytes)> },
}

impl ParquetFileMetadata {
    /// Reads the footer of the file registered as `object`: one read when the footer fits the
    /// speculative tail, which also resolves an unknown length.
    pub async fn open(
        object: ObjectId,
        session: VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        let loader = ParquetMetadataLoader::resolve(object, io).await?;
        let (metadata, tail) = loader.load_footer_with_tail(io).await?;
        let tail = tail.and_then(|tail| Self::before_footer(tail, loader.file_len()));
        Self::new(
            metadata,
            loader.file_len(),
            session,
            PageIndexes::Unread { tail },
        )
    }

    /// Reads the footer and every row group's page indexes of the file registered as `object`,
    /// so zone answers are per page and planning reads no metadata.
    pub async fn open_with_page_indexes(
        object: ObjectId,
        session: VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        let loader = ParquetMetadataLoader::resolve(object, io).await?;
        let (mut metadata, tail) = loader.load_footer_with_tail(io).await?;
        if metadata.num_row_groups() > 0 {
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
        Self::new(metadata, loader.file_len(), session, PageIndexes::Resident)
    }

    fn new(
        metadata: Arc<ParquetMetaData>,
        file_len: u64,
        session: VortexSession,
        page_indexes: PageIndexes,
    ) -> VortexResult<Self> {
        let mut schema_map =
            ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
        // Without refreshed page-index offsets the map still resolves every column; planning then
        // reads page locations from the footer instead.
        let _ = schema_map.refresh_metadata(&metadata);
        let row_count = (0..metadata.num_row_groups())
            .map(|rg| u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0))
            .sum();
        Ok(Self {
            metadata,
            schema_map,
            file_len,
            row_count,
            session,
            page_indexes,
            zone_answers: Arc::default(),
        })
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

    /// The parsed footer, including page indexes when they are resident.
    #[must_use]
    pub const fn metadata(&self) -> &Arc<ParquetMetaData> {
        &self.metadata
    }

    /// The root-to-leaf column mapping.
    #[must_use]
    pub const fn schema_map(&self) -> &ParquetSchemaMap {
        &self.schema_map
    }

    /// The file's length in bytes, or 0 when the scheduler did not know it.
    #[must_use]
    pub const fn file_len(&self) -> u64 {
        self.file_len
    }
}

impl FileMetadata for ParquetFileMetadata {
    fn dtype(&self) -> &DType {
        self.schema_map.vortex_dtype()
    }

    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn summarize(&self, request: &AggRequest) -> Option<Scalar> {
        self.summarize_from_footer(request)
    }

    fn zone_aggregates(&self, requests: &[AggRequest], grain: ZoneGrain) -> Option<ZoneAnswers> {
        let col = AggRequest::shared_top_field(requests)?;
        self.zone_answers
            .get_or_answer(requests, grain, || self.answer_zones(col, requests, grain))
    }

    fn plan<'a>(
        &'a self,
        object: ObjectId,
        request: &'a FileScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<FilePlan>> {
        self.plan_file(object, request, io).boxed()
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        let Some(leaves) = self.schema_map.leaf_range(column) else {
            return false;
        };
        leaves.len() == 1
            && self
                .metadata
                .row_groups()
                .iter()
                .any(|rg| rg.column(leaves.start).bloom_filter_offset().is_some())
    }
}

impl ParquetFileMetadata {
    /// The file's bloom filters, loaded on first probe.
    #[must_use]
    pub fn bloom_index(&self, object: ObjectId) -> ParquetBloomIndex {
        ParquetBloomIndex::loaded(
            object,
            self.session.clone(),
            Arc::clone(&self.metadata),
            self.schema_map.clone(),
        )
    }
}

/// Columns whose conjuncts can be evaluated on dictionary values, plus `extra`.
#[must_use]
pub fn dict_pushdown_cols(conjuncts: &[CompiledConjunct], extra: &[FieldId]) -> ColMask {
    let mut cols: Vec<FieldId> = conjuncts
        .iter()
        .filter_map(|c| match c.dict_pushdown() {
            DictPushdownEligibility::Eligible(col) => Some(col),
            DictPushdownEligibility::Ineligible(_) => None,
        })
        .collect();
    for &col in extra {
        if !cols.contains(&col) {
            cols.push(col);
        }
    }
    ColMask::from_indices(cols)
}
