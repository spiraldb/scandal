//! DataFusion 56 [`TableProvider`] implementation (`ScandalTableProvider`) over an arbitrary scan root.

mod builder;
mod config;
mod files;
#[cfg(feature = "iceberg")]
mod iceberg;
mod object;
mod register;
mod storage;
mod table;

use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DFSchema, Result as DFResult, Statistics};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use rustc_hash::FxHashMap;
use scandal::operator::scan::{Cardinality, ColumnFacts};
use scandal::plan::{FieldOrdinal, Plan};
use scandal_tokio::ScanRuntime;
use vortex_session::VortexSession;

use crate::exec::ScandalExec;
use crate::expr::{TranslatedFilter, translate_logical_expr_with_cached};
pub use builder::resolve_entry_size;
pub(crate) use builder::{build_schema_statistics, vortex_to_df_err};
use builder::{extract_column_facts, normalize_exposed_schema};
pub use config::{ScandalTableConfig, default_scandal_session, new_scandal_session};
pub use object::ScandalObjectEntry;
pub use register::{PartitionFile, exposed_schema};
pub use storage::ScandalStorage;
pub(crate) use storage::TableIo;

pub use table::{ScandalTable, join_format_names};

/// DataFusion 56 [`TableProvider`] backed by `scandal` over one table plan, usually a
/// directory of files in a supported [`FileFormat`](scandal::format::FileFormat).
#[derive(Clone, Debug)]
pub struct ScandalTableProvider {
    table: ScandalTable,
    storage: ScandalStorage,
    schema: SchemaRef,
    df_schema: Option<Arc<DFSchema>>,
    cardinality: Cardinality,
    total_bytes: u64,
    lazy_files: bool,
    column_facts: Arc<FxHashMap<FieldOrdinal, ColumnFacts>>,
    config: ScandalTableConfig,
    vortex_session: VortexSession,
}

impl ScandalTableProvider {
    /// Attach an index built from this provider's immutable table snapshot.
    /// Execution declines mismatched snapshots and incompatible field mappings.
    #[must_use]
    pub fn with_membership_index(mut self, index: Arc<dyn crate::rules::MembershipIndex>) -> Self {
        self.config = self.config.with_membership_index(index);
        self
    }

    /// Attaches a [`crate::ZoneBloomIndex`] for runtime Bloom zone pruning.
    #[cfg(feature = "parquet")]
    #[must_use]
    pub fn with_zone_bloom_index(self, index: Arc<crate::ZoneBloomIndex>) -> Self {
        self.with_membership_index(index)
    }

    /// Backwards-compatible alias for [`Self::with_zone_bloom_index`].
    #[cfg(feature = "parquet")]
    #[must_use]
    pub fn with_vortex_bloom_index(self, index: Arc<crate::ZoneBloomIndex>) -> Self {
        self.with_zone_bloom_index(index)
    }

    /// Register a single-use plan with no physical file list. The root must be
    /// usable with the supplied runtime. Bind scheduler-local IDs there before use.
    /// For repeated execution use [`Self::try_from_reusable_plan`].
    pub fn try_from_plan(
        root: Arc<Plan>,
        schema: SchemaRef,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        Self::try_from_root(
            ScandalTable::new(root),
            ScandalStorage::empty(),
            schema,
            config,
        )
    }

    /// Verify restartability before exposing a metadata root to independent scans.
    pub fn try_from_reusable_plan(
        root: Arc<Plan>,
        storage: ScandalStorage,
        schema: SchemaRef,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        Self::try_from_root(ScandalTable::from_metadata(root)?, storage, schema, config)
    }

    /// Register any table with its storage bindings. Only metadata can establish
    /// the exact number of live rows, even for a physically exact root.
    pub fn try_from_root(
        table: ScandalTable,
        storage: ScandalStorage,
        schema: SchemaRef,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let estimate = table.plan().row_domain().estimated_rows();
        let bytes = storage.total_bytes();
        Self::try_from_table(table, storage, schema, estimate, bytes, config)
    }

    /// Constructs a [`ScandalTableProvider`] over the table plan `table`, whose files are the
    /// objects of `storage` in order, with pre-resolved schema, row estimate, and byte size. The
    /// plan may be any [`scandal::plan::Plan`] (see [`ScandalTable::new`]) or a single
    /// [`scandal::plan::LazyNode`] (see [`ScandalTable::from_node`]).
    ///
    /// Every feature that addresses the table's rows (late-materialized top-k, sorted probes,
    /// bloom sidecars) works in the plan's row domain, whatever its nodes: a
    /// [`scandal::format::Directory`] of files or one node over many objects.
    /// A custom plan must expose the declared schema at its root. Resolve
    /// heterogeneous files inside the plan, e.g. with `Directory::resolving`.
    pub fn try_from_table(
        table: ScandalTable,
        storage: ScandalStorage,
        schema: SchemaRef,
        total_rows: u64,
        total_bytes: u64,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let final_schema = config
            .arrow_schema
            .as_ref()
            .map_or_else(|| schema, Arc::clone);
        let session = config.resolve_session();
        table.validate_schema(&session, &final_schema)?;
        let live = Cardinality::of(table.plan());
        let column_facts = match table.plan().as_ref() {
            Plan::Lazy(node) if config.cache_metadata => {
                extract_column_facts(&final_schema, std::slice::from_ref(node))
            }
            _ => Arc::default(),
        };
        let df_schema = DFSchema::try_from(Arc::clone(&final_schema))
            .ok()
            .map(Arc::new);
        Ok(Self {
            table,
            storage: storage.bind(config.runtime.as_ref()),
            schema: final_schema,
            df_schema,
            cardinality: match live {
                Cardinality::Exact(_) => live,
                Cardinality::Estimate(_) => Cardinality::Estimate(total_rows),
            },
            total_bytes,
            lazy_files: false,
            column_facts,
            config,
            vortex_session: session,
        })
    }

    /// The table's plan.
    #[must_use]
    pub const fn table(&self) -> &ScandalTable {
        &self.table
    }

    /// The table's files' format names, distinct, in file order (`"parquet+vortex"`).
    #[must_use]
    pub fn format_names(&self) -> &str {
        self.table.format_names()
    }

    /// Backing storage specification.
    #[must_use]
    pub const fn storage(&self) -> &ScandalStorage {
        &self.storage
    }

    /// Table configuration.
    #[must_use]
    pub const fn config(&self) -> &ScandalTableConfig {
        &self.config
    }

    /// Number of live rows, estimated if metadata has no exact answer.
    #[must_use]
    pub const fn total_rows(&self) -> u64 {
        self.cardinality.rows()
    }

    /// Total compressed byte size across all files in the table.
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Shared sans-IO `VortexSession`.
    #[must_use]
    pub const fn vortex_session(&self) -> &VortexSession {
        &self.vortex_session
    }

    /// Attaches a shared [`ScanRuntime`] to this table provider.
    #[must_use]
    pub fn with_runtime(mut self, runtime: Arc<ScanRuntime>) -> Self {
        self.storage = self.storage.bind(Some(&runtime));
        self.config = self.config.with_runtime(runtime);
        self
    }

    /// Returns the attached shared [`ScanRuntime`], if configured.
    #[must_use]
    pub const fn runtime(&self) -> Option<&Arc<ScanRuntime>> {
        self.config.runtime()
    }
}

#[async_trait]
impl TableProvider for ScandalTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn statistics(&self) -> Option<Statistics> {
        if self.lazy_files || self.cardinality == Cardinality::Estimate(0) {
            return Some(Statistics::new_unknown(&self.schema));
        }
        Some(build_schema_statistics(
            &self.schema,
            None,
            self.cardinality,
            &self.column_facts,
            self.cardinality.exact_rows().is_none(),
        ))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        let Some(df_schema) = &self.df_schema else {
            return Ok(vec![
                TableProviderFilterPushDown::Unsupported;
                filters.len()
            ]);
        };
        let table_dtype = self.table.plan().dtype();
        Ok(filters
            .iter()
            .map(|f| {
                match translate_logical_expr_with_cached(
                    f,
                    self.schema.as_ref(),
                    df_schema,
                    table_dtype,
                    &self.vortex_session,
                ) {
                    TranslatedFilter::Exact(_) => TableProviderFilterPushDown::Exact,
                    TranslatedFilter::Inexact(_) => TableProviderFilterPushDown::Inexact,
                    TranslatedFilter::Unsupported => TableProviderFilterPushDown::Unsupported,
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let proj_vec: Vec<usize> = match projection {
            Some(indices) => indices.to_vec(),
            None => (0..self.schema.fields().len()).collect(),
        };

        let mut pushed_predicates = Vec::new();
        let mut unsupported = false;
        let table_dtype = self.table.plan().dtype();
        for f in filters {
            let translated =
                self.df_schema
                    .as_ref()
                    .map_or(TranslatedFilter::Unsupported, |df_schema| {
                        translate_logical_expr_with_cached(
                            f,
                            self.schema.as_ref(),
                            df_schema,
                            table_dtype,
                            &self.vortex_session,
                        )
                    });
            match translated.into_predicate() {
                Some(pred) => pushed_predicates.push(pred),
                None => unsupported = true,
            }
        }

        let effective_limit = if unsupported || pushed_predicates.iter().any(|p| p.has_residual()) {
            None
        } else {
            limit
        };
        let target_partitions = state.config().target_partitions().max(1);
        let effective_partitions = if self.storage.is_local() && self.total_bytes > 0 {
            let by_bytes =
                usize::try_from(self.total_bytes.div_ceil(512 * 1024)).unwrap_or(target_partitions);
            let by_rows = if self.cardinality.rows() > 0 {
                usize::try_from(self.cardinality.rows().div_ceil(65_536))
                    .unwrap_or(target_partitions)
            } else {
                0
            };
            by_rows.max(by_bytes).clamp(1, target_partitions)
        } else {
            target_partitions
        };
        let exec = ScandalExec::try_new(
            self.table.clone(),
            self.storage.clone(),
            Arc::clone(&self.schema),
            proj_vec,
            pushed_predicates,
            effective_limit,
            effective_partitions,
            self.cardinality,
            self.total_bytes,
            self.config.clone(),
            self.vortex_session.clone(),
        )?
        .with_lazy_files(self.lazy_files)
        .with_has_inexact_pushed_filter(unsupported)
        .with_column_facts(Arc::clone(&self.column_facts));
        Ok(Arc::new(exec))
    }
}

#[cfg(test)]
mod tests;
