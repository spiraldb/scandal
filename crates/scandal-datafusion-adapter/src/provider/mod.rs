//! DataFusion 56 [`TableProvider`] implementation (`ScandalTableProvider`) over an arbitrary scan root.

mod builder;
mod config;
mod files;
mod object;
mod register;
mod storage;
mod table;

use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Result as DFResult, Statistics};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use rustc_hash::FxHashMap;
use scandal::plan::{FieldId, Plan};
use scandal_tokio::ScanRuntime;
use vortex_session::VortexSession;

use crate::exec::ScandalExec;
use crate::expr::{TranslatedFilter, translate_logical_expr};
pub use builder::resolve_entry_size;
pub(crate) use builder::{build_schema_statistics, vortex_to_df_err};
use builder::{extract_file_int_bounds, normalize_exposed_schema};
pub use config::{ScandalTableConfig, default_scandal_session};
pub use object::ScandalObjectEntry;
pub use register::{PartitionFile, exposed_schema};
pub use storage::ScandalStorage;
pub(crate) use storage::TableIo;
use table::LiveRows;
pub use table::{ScandalTable, join_format_names};

/// DataFusion 56 [`TableProvider`] backed by `scandal` over one table plan, usually a
/// directory of files in a supported [`FileFormat`](scandal::format::FileFormat).
#[derive(Clone, Debug)]
pub struct ScandalTableProvider {
    table: ScandalTable,
    storage: ScandalStorage,
    schema: SchemaRef,
    total_rows: u64,
    rows_exact: bool,
    total_bytes: u64,
    lazy_files: bool,
    file_int_bounds: Arc<FxHashMap<FieldId, (i64, i64)>>,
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
        let session = config.session();
        table.validate_schema(&session, &final_schema)?;
        let live = table.plan().live_row_count();
        let file_int_bounds = match table.plan().as_ref() {
            Plan::Lazy(node) if config.cache_metadata => {
                extract_file_int_bounds(&final_schema, std::slice::from_ref(node))
            }
            _ => Arc::default(),
        };
        Ok(Self {
            table,
            storage: storage.bind(config.runtime.as_ref()),
            schema: final_schema,
            total_rows: live.unwrap_or(total_rows),
            rows_exact: live.is_some(),
            total_bytes,
            lazy_files: false,
            file_int_bounds,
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
        self.total_rows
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
        if self.lazy_files || (!self.rows_exact && self.total_rows == 0) {
            return Some(Statistics::new_unknown(&self.schema));
        }
        let rows_usize = usize::try_from(self.total_rows).unwrap_or(usize::MAX);
        let fixed_row_width: Option<usize> =
            self.schema.fields().iter().try_fold(0usize, |acc, f| {
                f.data_type().primitive_width().map(|w| acc + w)
            });
        let total_byte_size = match fixed_row_width {
            Some(w) => Precision::Exact(rows_usize.saturating_mul(w)),
            None => Precision::Absent,
        };
        let mut stats = Statistics {
            num_rows: Precision::Exact(rows_usize),
            total_byte_size,
            column_statistics: vec![ColumnStatistics::new_unknown(); self.schema.fields().len()],
        };
        if !self.rows_exact {
            stats = stats.to_inexact();
        }
        Some(stats)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(
                |f| match translate_logical_expr(f, self.schema.as_ref(), &self.vortex_session) {
                    TranslatedFilter::Exact(_) => TableProviderFilterPushDown::Exact,
                    TranslatedFilter::Inexact(_) => TableProviderFilterPushDown::Inexact,
                    TranslatedFilter::Unsupported => TableProviderFilterPushDown::Unsupported,
                },
            )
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
        let mut all_filters_exact = true;
        for f in filters {
            match translate_logical_expr(f, self.schema.as_ref(), &self.vortex_session) {
                TranslatedFilter::Exact(p) => pushed_predicates.push(p),
                TranslatedFilter::Inexact(p) => {
                    all_filters_exact = false;
                    pushed_predicates.push(p);
                }
                TranslatedFilter::Unsupported => all_filters_exact = false,
            }
        }

        let effective_limit = if all_filters_exact { limit } else { None };
        let target_partitions = state.config().target_partitions().max(1);
        let effective_partitions = if self.storage.is_local() && self.total_bytes > 0 {
            let by_bytes =
                usize::try_from(self.total_bytes.div_ceil(512 * 1024)).unwrap_or(target_partitions);
            let by_rows = if self.total_rows > 0 {
                usize::try_from(self.total_rows.div_ceil(65_536)).unwrap_or(target_partitions)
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
            self.total_rows,
            self.total_bytes,
            self.config.clone(),
            self.vortex_session.clone(),
        )?
        .with_lazy_files(self.lazy_files)
        .with_has_inexact_pushed_filter(!all_filters_exact)
        .with_file_int_bounds(Arc::clone(&self.file_int_bounds))
        .with_rows_exact(self.rows_exact);
        Ok(Arc::new(exec))
    }
}

#[cfg(test)]
mod tests;
