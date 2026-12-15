//! Parquet as a [`FileFormat`]: opens footers (and, when asked, page indexes), and plans scans
//! from them.

mod page_indexes;
pub(crate) use page_indexes::PageRefinement;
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
use scandal::format::{ExpansionRequest, FileFormat, ZoneAnswerCache, ZoneAnswers, ZoneGrain};
use scandal::io::ObjectSpec;
use scandal::plan::{
    AggRequest, ColMask, FieldId, IoCx, LazyNode, MetadataRequest, Plan, ValueBound,
};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use self::page_indexes::PageIndexes;
use crate::{ParquetBloomStore, ParquetSchemaMap};

/// Apache Parquet files.
#[derive(Clone, Debug)]
pub struct ParquetFormat {
    session: VortexSession,
    eager_page_indexes: bool,
}

impl ParquetFormat {
    /// Parquet read with `session`'s Vortex types and functions, opening each file's footer
    /// alone: each scan reads the page indexes its plan needs.
    #[must_use]
    pub const fn new(session: VortexSession) -> Self {
        Self {
            session,
            eager_page_indexes: false,
        }
    }

    /// Whether to read every page index when a file opens ([`ParquetFile::open_with_page_indexes`]),
    /// so the opened file answers zone questions per page and its scans plan without reading
    /// metadata. A host that keeps opened files across queries wants this; one that opens a file
    /// per scan does not.
    #[must_use]
    pub const fn with_eager_page_indexes(mut self, eager: bool) -> Self {
        self.eager_page_indexes = eager;
        self
    }
}

impl FileFormat for ParquetFormat {
    fn name(&self) -> &'static str {
        "parquet"
    }

    fn extension(&self) -> &'static str {
        "parquet"
    }

    fn opening_tail_bytes(&self, size: Option<u64>, recommended: u32) -> Option<u32> {
        match size {
            Some(len) => {
                u32::try_from(crate::metadata::ParquetMetadataLoader::tail_bytes(len)).ok()
            }
            None => Some(recommended),
        }
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        async move {
            let session = self.session.clone();
            let file = if self.eager_page_indexes {
                ParquetFile::open_with_page_indexes(object, session, io).await?
            } else {
                ParquetFile::open(object, session, io).await?
            };
            Ok(Arc::new(file) as Arc<dyn LazyNode>)
        }
        .boxed()
    }
}

/// A Parquet file's footer, its column mapping, and its page indexes when they are resident.
///
/// [`Self::open`] keeps only the footer, so zone answers come from row-group statistics.
/// Each scan can acquire page indexes for the surviving groups and columns, deferring
/// those reads when a Bloom probe could rule out a group. [`Self::open_with_column_page_indexes`]
/// keeps the named columns' page indexes for page-level answers across scans.
/// [`Self::open_with_page_indexes`] keeps every page index.
#[derive(Clone, Debug)]
pub struct ParquetFile {
    /// The file, registered on each plan's scheduler.
    object: ObjectSpec,
    metadata: Arc<ParquetMetaData>,
    schema_map: ParquetSchemaMap,
    file_len: u64,
    row_count: u64,
    session: VortexSession,
    page_indexes: PageIndexes,
    /// Zone answers already computed, shared by clones.
    zone_answers: Arc<ZoneAnswerCache>,
}

impl ParquetFile {
    fn new(
        object: ObjectSpec,
        metadata: Arc<ParquetMetaData>,
        file_len: u64,
        session: VortexSession,
        page_indexes: PageIndexes,
    ) -> VortexResult<Self> {
        let schema_map = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
        Ok(Self::from_schema(
            object,
            schema_map,
            file_len,
            session,
            page_indexes,
        ))
    }

    fn from_schema(
        object: ObjectSpec,
        schema_map: ParquetSchemaMap,
        file_len: u64,
        session: VortexSession,
        page_indexes: PageIndexes,
    ) -> Self {
        let metadata = Arc::clone(schema_map.arrow_metadata().metadata());
        let row_count = (0..metadata.num_row_groups())
            .map(|rg| u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0))
            .sum();
        Self {
            object,
            metadata,
            schema_map,
            file_len,
            row_count,
            session,
            page_indexes,
            zone_answers: Arc::default(),
        }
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

impl LazyNode for ParquetFile {
    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn dtype(&self) -> &DType {
        self.schema_map.vortex_dtype()
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.row_count)
    }

    fn exact_summary_with_budget(
        &self,
        request: &AggRequest,
        max_summaries: usize,
    ) -> Option<Scalar> {
        if self.metadata.num_row_groups() > max_summaries {
            return None;
        }
        self.exact_summary(request)
    }

    fn value_bound_with_budget(
        &self,
        request: &ValueBound,
        max_summaries: usize,
    ) -> Option<Scalar> {
        if self.metadata.num_row_groups() > max_summaries {
            return None;
        }
        self.value_bound(request)
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        self.metadata_partial(&MetadataRequest::Exact(request.clone()))
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        self.metadata_partial(&MetadataRequest::Bound(request.clone()))
    }

    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        let col = MetadataRequest::shared_physical_field(requests, self.dtype())?;
        self.zone_answers
            .get_or_answer(requests, grain, || self.answer_zones(col, requests, grain))
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        async move { Ok(self.plan_file(request, io).await?.into_plan(request)) }.boxed()
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        ParquetBloomStore::leaf(&self.schema_map, column).is_some_and(|leaf| {
            self.metadata.row_groups().iter().any(|rg| {
                rg.columns()
                    .get(leaf)
                    .and_then(ParquetBloomStore::filter_bytes)
                    .is_some()
            })
        })
    }
}

/// Columns whose conjuncts can be evaluated on dictionary values, plus `extra`.
#[must_use]
pub fn dict_pushdown_cols(conjuncts: &[CompiledConjunct], extra: &[FieldId]) -> ColMask {
    ColMask::from_indices(
        dictionary_filters(conjuncts)
            .chain(extra.iter().copied())
            .collect(),
    )
}

pub(crate) fn dictionary_filters(conjuncts: &[CompiledConjunct]) -> impl Iterator<Item = FieldId> {
    conjuncts.iter().filter_map(|c| match c.dict_pushdown() {
        DictPushdownEligibility::Eligible(col) => Some(col),
        DictPushdownEligibility::Ineligible(_) => None,
    })
}
