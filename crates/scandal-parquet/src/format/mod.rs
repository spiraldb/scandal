//! Parquet as a [`FileFormat`]: opens footers (and, when asked, page indexes), and plans scans
//! from them.

mod page_indexes;
mod plan;
mod summary;
#[cfg(test)]
mod tests;
mod zones;

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use scandal::compile::{CompiledConjunct, DictPushdownEligibility};
use scandal::format::{
    FileFormat, FileOpenOptions, FileScanRequest, ZoneAnswerCache, ZoneAnswers, ZoneGrain,
};
use scandal::io::ObjectId;
use scandal::plan::{AggRequest, ColMask, FieldId, IoCx};
use scandal::source::{FilePlan, ScanSource};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use self::page_indexes::PageIndexes;
use crate::{ParquetBloomIndex, ParquetSchemaMap};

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
    ) -> BoxFuture<'a, VortexResult<Arc<dyn ScanSource>>> {
        async move {
            let file = ParquetFileMetadata::open(object, self.session.clone(), io).await?;
            Ok(Arc::new(file) as Arc<dyn ScanSource>)
        }
        .boxed()
    }

    fn open_with<'a>(
        &'a self,
        object: ObjectId,
        options: FileOpenOptions,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn ScanSource>>> {
        async move {
            let session = self.session.clone();
            if options.all_finest_zones {
                let file = ParquetFileMetadata::open_with_page_indexes(object, session, io).await?;
                return Ok(Arc::new(file) as Arc<dyn ScanSource>);
            }
            let file = ParquetFileMetadata::open_with_column_page_indexes(
                object,
                &options.finest_zones,
                session,
                io,
            )
            .await?;
            Ok(Arc::new(file) as Arc<dyn ScanSource>)
        }
        .boxed()
    }
}

/// A Parquet file's footer, its column mapping, and its page indexes when they are resident.
///
/// Opened with [`Self::open`], only the footer is in memory: zone answers come from row-group
/// statistics, and each [`ScanSource::plan`] reads the page indexes of the row groups and
/// columns it keeps, without keeping them here. [`Self::open_with_column_page_indexes`] also
/// keeps the named columns' page indexes, so their zone answers come from pages; and
/// [`Self::open_with_page_indexes`] keeps every page index, so planning reads no metadata.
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

impl ParquetFileMetadata {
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

impl ScanSource for ParquetFileMetadata {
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
    /// The file's bloom filters, each read on its first probe.
    #[must_use]
    pub fn bloom_index(&self, object: ObjectId) -> ParquetBloomIndex {
        ParquetBloomIndex::new(object, Arc::clone(&self.metadata), self.schema_map.clone())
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
