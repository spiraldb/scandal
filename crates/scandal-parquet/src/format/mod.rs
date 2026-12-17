//! Parquet as a [`FileFormat`]: opens footers and plans page-index reads per scan.

mod page_indexes;
pub(crate) use page_indexes::PageRefinement;
mod plan;
mod summary;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use scandal::compile::{CompiledConjunct, DictPushdownEligibility};
use scandal::format::{ExpansionRequest, FileFormat, FooterLayout};
use scandal::io::ObjectSpec;
use scandal::plan::{
    AggRequest, ColumnOrdering, ColumnSelection, FieldOrdinal, IoContext, LazyNode,
    MetadataRequest, Plan, SortOrder, ValueBound,
};
use scandal::{NullsOrder, SortDirection};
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
    target_schema: Option<scandal::plan::SchemaEvolution>,
}

impl ParquetFormat {
    /// Parquet read with `session`'s Vortex types and functions, opening each file's footer
    /// alone: each scan reads the page indexes its plan needs.
    #[must_use]
    pub const fn new(session: VortexSession) -> Self {
        Self {
            session,
            target_schema: None,
        }
    }

    /// Configures a target logical [`scandal::plan::SchemaEvolution`] for opened files.
    #[must_use]
    pub fn with_target_schema(mut self, schema: scandal::plan::SchemaEvolution) -> Self {
        self.target_schema = Some(schema);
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

    fn footer_layout(&self) -> Option<FooterLayout> {
        Some(crate::metadata::ParquetMetadataLoader::FOOTER_LAYOUT)
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        async move {
            let mut file = ParquetFile::open(object, self.session.clone(), io).await?;
            if let Some(schema) = &self.target_schema {
                file = file.with_target_schema(schema.clone());
            }
            Ok(Arc::new(file) as Arc<dyn LazyNode>)
        }
        .boxed()
    }
}

/// A Parquet file's footer, its column mapping, and its page indexes when they are resident.
///
/// [`Self::open`] keeps only the footer, so zone answers come from row-group statistics.
/// Each scan can acquire page indexes for the surviving groups and columns, deferring
/// cold reads until the scan reaches the group. [`Self::open_with_column_page_indexes`]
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
    target_schema: Option<scandal::plan::SchemaEvolution>,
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
            target_schema: None,
        }
    }

    /// Configures a target logical [`scandal::plan::SchemaEvolution`] on this file.
    #[must_use]
    pub fn with_target_schema(mut self, schema: scandal::plan::SchemaEvolution) -> Self {
        self.target_schema = Some(schema);
        self
    }

    /// Extracts top-level Parquet field IDs from the file's schema descriptor.
    #[must_use]
    pub fn field_ids(&self) -> Vec<Option<i32>> {
        self.metadata
            .file_metadata()
            .schema_descr()
            .root_schema()
            .get_fields()
            .iter()
            .map(|t| {
                let info = t.get_basic_info();
                info.has_id().then(|| info.id())
            })
            .collect()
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
        self.target_schema
            .as_ref()
            .map_or_else(|| self.schema_map.vortex_dtype(), |s| s.table_dtype())
    }

    fn physical_ordering(&self) -> Option<Vec<ColumnOrdering>> {
        let row_groups = self.metadata.row_groups();
        if row_groups.len() != 1 {
            return None;
        }
        let first = row_groups.first()?.sorting_columns()?;
        if first.is_empty() {
            return None;
        }
        let schema_descr = self.metadata.file_metadata().schema_descr();
        let mut out = Vec::with_capacity(first.len());
        for sc in first {
            let Ok(col_idx) = usize::try_from(sc.column_idx) else {
                break;
            };
            if col_idx >= schema_descr.num_columns() {
                break;
            }
            let col_descr = schema_descr.column(col_idx);
            if col_descr.path().parts().len() != 1 || col_descr.max_rep_level() != 0 {
                break;
            }
            out.push(ColumnOrdering {
                column: col_descr.name().to_string(),
                order: SortOrder {
                    direction: if sc.descending {
                        SortDirection::Descending
                    } else {
                        SortDirection::Ascending
                    },
                    nulls: if sc.nulls_first {
                        NullsOrder::First
                    } else {
                        NullsOrder::Last
                    },
                    null_eq: true,
                    nan_eq: true,
                },
            });
        }
        (!out.is_empty()).then_some(out)
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.row_count)
    }

    fn split_descriptor(&self) -> Option<scandal::SplitDescriptor> {
        Some(scandal::SplitDescriptor::new(
            0..self.row_count,
            self.row_count,
            vec![scandal::SplitObjectDescriptor {
                format: "parquet".to_owned(),
                uri: self.object.identity.location.as_ref().to_owned(),
                size_bytes: self.object.object_len_bytes.or(Some(self.file_len)),
                row_count: Some(self.row_count),
                metadata: std::collections::BTreeMap::new(),
            }],
            Vec::new(),
        ))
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
        if self.target_schema.is_some() {
            return None;
        }
        self.metadata_partial(&MetadataRequest::Exact(request.clone()))
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        if self.target_schema.is_some() {
            return None;
        }
        self.metadata_partial(&MetadataRequest::Bound(request.clone()))
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        async move {
            if let Some(evol) = &self.target_schema {
                let mut scan_req = scandal::operator::scan::ScanRequest::new(
                    None,
                    scandal::plan::Emit::project_all(self.schema_map.vortex_dtype()),
                );
                if let Some(deletes) = request.deletes() {
                    scan_req = scan_req.with_deletes(Arc::clone(deletes));
                }
                let phys_req = scan_req.for_expansion(&self.session);
                let plan = self.plan_file(&phys_req, io).await?.into_plan(&phys_req);
                let ids = self.field_ids();
                return evol.evolve_plan(plan, Some(&ids));
            }
            Ok(self.plan_file(request, io).await?.into_plan(request))
        }
        .boxed()
    }

    fn has_membership_index(&self, column: FieldOrdinal) -> bool {
        if self.target_schema.is_some() {
            return false;
        }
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
pub fn dict_pushdown_cols(
    conjuncts: &[CompiledConjunct],
    extra: &[FieldOrdinal],
) -> ColumnSelection {
    let filters = conjuncts.iter().filter_map(|c| match c.dict_pushdown() {
        DictPushdownEligibility::Eligible(col) => Some(col),
        DictPushdownEligibility::Ineligible(_) => None,
    });
    ColumnSelection::from_indices(filters.chain(extra.iter().copied()).collect())
}
