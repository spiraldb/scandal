//! Parquet as a [`FileFormat`]: opens footers and plans page-index reads per scan.

mod page_indexes;
pub(crate) use page_indexes::PageRefinement;
mod plan;
mod summary;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_schema::{DataType, Schema, SchemaRef};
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
use vortex_error::{VortexResult, vortex_bail};
use vortex_session::VortexSession;

use self::page_indexes::PageIndexes;
use crate::{ParquetBloomStore, ParquetSchemaMap};

/// Expected physical width for a fixed-length byte array exposed as binary.
pub const FIXED_LENGTH_KEY: &str = "scandal.parquet.fixed_length";

/// Apache Parquet files.
#[derive(Clone, Debug)]
pub struct ParquetFormat {
    nested_ids: Option<SchemaRef>,
    session: VortexSession,
}

impl ParquetFormat {
    /// Parquet read with `session`'s Vortex types and functions, opening each file's footer
    /// alone: each scan reads the page indexes its plan needs.
    #[must_use]
    pub const fn new(session: VortexSession) -> Self {
        Self {
            session,
            nested_ids: None,
        }
    }

    /// Require unchanged child identities for nested fields bound by root field ID.
    /// Root projection can reorder entire structs, but cannot remap their children.
    #[must_use]
    pub fn with_nested_field_ids(mut self, schema: SchemaRef) -> Self {
        self.nested_ids = Some(schema);
        self
    }

    fn validate_nested_ids(&self, physical: &Schema) -> VortexResult<()> {
        let Some(table) = &self.nested_ids else {
            return Ok(());
        };
        let key = parquet::arrow::PARQUET_FIELD_ID_META_KEY;
        for expected in table
            .fields()
            .iter()
            .filter(|f| f.data_type().is_nested() || f.metadata().contains_key(FIXED_LENGTH_KEY))
        {
            let Some(id) = expected.metadata().get(key) else {
                vortex_bail!("missing table field ID for {}", expected.name());
            };
            let Some(actual) = physical
                .fields()
                .iter()
                .find(|f| f.metadata().get(key) == Some(id))
            else {
                continue;
            };
            if let Some(width) = expected.metadata().get(FIXED_LENGTH_KEY) {
                if !matches!(actual.data_type(), DataType::FixedSizeBinary(n) if Ok(*n) == width.parse::<i32>())
                {
                    vortex_bail!("fixed width mismatch for {}", expected.name());
                }
                continue;
            }
            // Variant children describe a per-file encoding and have no table IDs.
            if expected.extension_type_name() == Some("arrow.parquet.variant") {
                continue;
            }
            let expected_schema = Schema::new(vec![Arc::clone(expected)]);
            let physical_schema = Schema::new(vec![Arc::clone(actual)]);
            if !expected_schema
                .flattened_fields()
                .into_iter()
                .map(|f| f.metadata().get(key))
                .eq(physical_schema
                    .flattened_fields()
                    .into_iter()
                    .map(|f| f.metadata().get(key)))
            {
                vortex_bail!(
                    "unsupported nested field ID evolution in {}",
                    expected.name()
                );
            }
        }
        Ok(())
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
            let file = ParquetFile::open(object, self.session.clone(), io).await?;
            self.validate_nested_ids(file.schema_map.arrow_schema())?;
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

    fn field_ids(&self) -> Option<Vec<Option<i32>>> {
        Some(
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
                .collect(),
        )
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
            if matches!(
                col_descr.physical_type(),
                parquet::basic::Type::FLOAT
                    | parquet::basic::Type::DOUBLE
                    | parquet::basic::Type::INT96
            ) || col_descr.logical_type_ref() == Some(&parquet::basic::LogicalType::Float16)
                || col_descr.path().parts().len() != 1
                || col_descr.max_rep_level() != 0
            {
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

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        async move { Ok(self.plan_file(request, io).await?.into_plan(request)) }.boxed()
    }

    fn has_membership_index(&self, column: FieldOrdinal) -> bool {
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
