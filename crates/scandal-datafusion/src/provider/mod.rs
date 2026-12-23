//! Constructors for the bundled readers. Execution and pushdown live in
//! the generic provider, including for mixed tables and manifest roots.

mod config;
#[cfg(feature = "iceberg")]
mod iceberg;

use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Result as DFResult, Statistics};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use scandal::plan::Plan;
use scandal_datafusion_adapter::ScandalTableProvider as Provider;
use scandal_tokio::ScanRuntime;

#[cfg(feature = "duckdb")]
use crate::ScandalFormat;
use crate::{ScandalPartition, TableFormat, ZoneBloomIndex};
pub use config::{ScandalTableConfig, default_scandal_session, new_scandal_session};
pub use scandal_datafusion_adapter::{ScandalObjectEntry, ScandalStorage, ScandalTable};

/// DataFusion provider with the workspace reader constructors.
#[derive(Clone, Debug)]
pub struct ScandalTableProvider(Provider);

impl Deref for ScandalTableProvider {
    type Target = Provider;
    fn deref(&self) -> &Provider {
        &self.0
    }
}

impl ScandalTableProvider {
    #[must_use]
    pub fn with_zone_bloom_index(self, index: Arc<ZoneBloomIndex>) -> Self {
        Self(self.0.with_membership_index(index))
    }

    #[must_use]
    pub fn with_vortex_bloom_index(self, index: Arc<ZoneBloomIndex>) -> Self {
        self.with_zone_bloom_index(index)
    }

    #[must_use]
    pub fn with_runtime(self, runtime: Arc<ScanRuntime>) -> Self {
        Self(self.0.with_runtime(runtime))
    }

    pub fn try_from_plan(
        root: Arc<Plan>,
        schema: SchemaRef,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        Provider::try_from_plan(root, schema, config.into()).map(Self)
    }

    pub fn try_from_table(
        table: ScandalTable,
        storage: ScandalStorage,
        schema: SchemaRef,
        total_rows: u64,
        total_bytes: u64,
        config: impl Into<ScandalTableConfig>,
    ) -> DFResult<Self> {
        Provider::try_from_table(
            table,
            storage,
            schema,
            total_rows,
            total_bytes,
            config.into().into(),
        )
        .map(Self)
    }

    pub fn try_from_lazy_files(
        format: impl Into<TableFormat>,
        schema: SchemaRef,
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = impl Into<ScandalObjectEntry>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let reader = format
            .into()
            .file_format(&config.resolve_session(), &config)?;
        Provider::try_from_lazy_files(reader, schema, store, objects, config.into()).map(Self)
    }

    pub fn try_from_lazy_local_paths(
        format: impl Into<TableFormat>,
        schema: SchemaRef,
        paths: impl IntoIterator<Item = (PathBuf, u64)>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let reader = format
            .into()
            .file_format(&config.resolve_session(), &config)?;
        Provider::try_from_lazy_local_paths(reader, schema, paths, config.into()).map(Self)
    }

    pub async fn try_from_local_path(
        format: impl Into<TableFormat>,
        path: impl AsRef<Path>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let reader = format
            .into()
            .file_format(&config.resolve_session(), &config)?;
        Provider::try_from_local_path(reader, path, config.into())
            .await
            .map(Self)
    }

    pub async fn try_from_local_paths(
        format: impl Into<TableFormat>,
        paths: impl IntoIterator<Item = PathBuf>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let reader = format
            .into()
            .file_format(&config.resolve_session(), &config)?;
        Provider::try_from_local_paths(reader, paths, config.into())
            .await
            .map(Self)
    }

    pub async fn try_from_local_dir(
        format: impl Into<TableFormat>,
        dir: impl AsRef<Path>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let reader = format
            .into()
            .file_format(&config.resolve_session(), &config)?;
        Provider::try_from_local_dir(reader, dir, config.into())
            .await
            .map(Self)
    }

    pub async fn try_from_object_store(
        format: impl Into<TableFormat>,
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = impl Into<ScandalObjectEntry>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let reader = format
            .into()
            .file_format(&config.resolve_session(), &config)?;
        Provider::try_from_object_store(reader, store, objects, config.into())
            .await
            .map(Self)
    }

    pub async fn try_from_object_store_prefix(
        format: impl Into<TableFormat>,
        store: Arc<dyn ObjectStore>,
        prefix: Option<&ObjectPath>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let reader = format
            .into()
            .file_format(&config.resolve_session(), &config)?;
        Provider::try_from_object_store_prefix(reader, store, prefix, config.into())
            .await
            .map(Self)
    }

    /// Opens table `table` of a local `.duckdb` v1.5.2 database file via `pread`.
    #[cfg(feature = "duckdb")]
    pub async fn try_from_duckdb_path(
        path: impl AsRef<Path>,
        table: impl Into<String>,
        mut config: ScandalTableConfig,
    ) -> DFResult<Self> {
        config.duckdb_table = Some(table.into());
        Self::try_from_local_path(ScandalFormat::DuckDb, path, config).await
    }

    /// Opens table `table` across one or more local `.duckdb` v1.5.2 database files.
    #[cfg(feature = "duckdb")]
    pub async fn try_from_duckdb_paths(
        paths: impl IntoIterator<Item = PathBuf>,
        table: impl Into<String>,
        mut config: ScandalTableConfig,
    ) -> DFResult<Self> {
        config.duckdb_table = Some(table.into());
        Self::try_from_local_paths(ScandalFormat::DuckDb, paths, config).await
    }

    /// Opens table `table` of one or more `.duckdb` v1.5.2 objects on `store`.
    #[cfg(feature = "duckdb")]
    pub async fn try_from_duckdb_object_store(
        store: Arc<dyn ObjectStore>,
        objects: impl crate::IntoDuckDbObjects,
        table: impl Into<String>,
        mut config: ScandalTableConfig,
    ) -> DFResult<Self> {
        config.duckdb_table = Some(table.into());
        Self::try_from_object_store(
            ScandalFormat::DuckDb,
            store,
            objects.into_duckdb_objects(),
            config,
        )
        .await
    }

    /// Opens a table whose files on `store` each have their own format (Vortex, Parquet,
    /// DuckDB, or a caller's), served through one [`crate::ScandalExec`].
    pub async fn try_from_mixed(
        store: Arc<dyn ObjectStore>,
        partitions: impl IntoIterator<Item = ScandalPartition>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let session = config.resolve_session();
        let files = partitions
            .into_iter()
            .map(|partition| partition.into_file(&session, &config))
            .collect::<DFResult<Vec<_>>>()?;
        Provider::try_from_partition_files(store, files, config.into())
            .await
            .map(Self)
    }
}

#[async_trait]
impl TableProvider for ScandalTableProvider {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }
    fn table_type(&self) -> TableType {
        self.0.table_type()
    }
    fn statistics(&self) -> Option<Statistics> {
        self.0.statistics()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        self.0.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.0.scan(state, projection, filters, limit).await
    }
}
