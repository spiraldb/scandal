//! DataFusion 56 [`TableProvider`] implementation (`ScandalTableProvider`) for Vortex and Parquet.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, DataFusionError, Result as DFResult, Statistics};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use futures::StreamExt;
use futures::future::try_join_all;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use rustc_hash::FxHashMap;
use scandal::ScanKvCache;
use scandal::budget::SegmentBudget;
use scandal::compile::EvidenceEvaluator;
use scandal::format::{FileSchemaPolicy, Layout};
use scandal::io::{CoalesceConfig, IoLimits, ObjectIdentity};
use scandal::plan::{FieldId, SortOrder};
use scandal_tokio::ScanRuntime;
use scandal_tokio::object_store_driver::ObjectRevision;
use scandal_tokio::runtime::LocalFileSnapshot;
use vortex::VortexSessionDefault;
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

use crate::exec::ScandalExec;
use crate::expr::{TranslatedFilter, translate_logical_expr};
#[cfg(any(feature = "orc", feature = "duckdb"))]
use crate::formats::ScandalFormat;
use crate::formats::{PartitionFile, ScandalPartition, TableFormat};

mod builder;
#[cfg(feature = "iceberg")]
mod iceberg;
mod register;
mod storage;
pub use storage::ScandalStorage;
pub(crate) use storage::TableIo;
mod table;
use builder::*;
use register::PendingFile;

pub(crate) use builder::{build_schema_statistics, vortex_to_df_err};
pub use table::ScandalTable;

/// Builds a full `VortexSession` pre-registered with all Vortex BtrBlocks/FastLanes/Zstd/FSST/ALP
/// file encodings AND Parquet `Variant` / `UUID` / `Temporal` extensions.
#[must_use]
pub fn default_scandal_session() -> VortexSession {
    let session = VortexSession::default();
    vortex_temporal::initialize(&session);
    vortex_parquet_variant::initialize(&session);
    vortex_uuid::initialize(&session);
    EvidenceEvaluator::register_rules(&session);
    session
}

/// Object-store snapshot registered with [`ScandalTableProvider`]. The cache
/// identity and conditional GETs are derived from the same immutable revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScandalObjectEntry {
    path: ObjectPath,
    size: Option<u64>,
    version: EntryVersion,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum EntryVersion {
    Unversioned,
    Asserted(Arc<str>),
    Metadata(Arc<ObjectRevision>),
}

impl ScandalObjectEntry {
    /// Creates an entry with an unknown size (discovered via `head` for Parquet or `Suffix` for Vortex).
    #[must_use]
    pub fn new(path: impl Into<ObjectPath>) -> Self {
        Self {
            path: path.into(),
            size: None,
            version: EntryVersion::Unversioned,
        }
    }

    /// Creates an entry with a known byte size.
    #[must_use]
    pub fn with_size(path: impl Into<ObjectPath>, size: u64) -> Self {
        Self {
            size: Some(size),
            ..Self::new(path)
        }
    }

    /// Assert that the path is immutable for this opaque cache token. This
    /// replaces any metadata conditions. The token is never sent to the store.
    #[must_use]
    pub fn with_version(mut self, version: impl Into<Arc<str>>) -> Self {
        let token = version.into();
        self.version = if token.is_empty() {
            EntryVersion::Unversioned
        } else {
            EntryVersion::Asserted(token)
        };
        self
    }

    /// Capture the length and conditional read parameters from a listing or HEAD.
    #[must_use]
    pub fn from_object_meta(meta: &ObjectMeta) -> Self {
        Self::new(meta.location.clone()).with_metadata(meta)
    }

    fn with_metadata(mut self, meta: &ObjectMeta) -> Self {
        self.size = Some(meta.size);
        if !matches!(self.version, EntryVersion::Asserted(_)) {
            self.version = match ObjectRevision::from_meta(meta) {
                Some(revision) => EntryVersion::Metadata(Arc::new(revision)),
                None => EntryVersion::Unversioned,
            };
        }
        self
    }

    /// Object path inside the backing store.
    #[must_use]
    pub fn path(&self) -> &ObjectPath {
        &self.path
    }

    /// Known object length in bytes, if available.
    #[must_use]
    pub fn size(&self) -> Option<u64> {
        self.size
    }

    /// Cache token derived from the backend revision or asserted by the caller.
    #[must_use]
    pub fn version(&self) -> Option<Arc<str>> {
        match &self.version {
            EntryVersion::Unversioned => None,
            EntryVersion::Asserted(token) => Some(Arc::clone(token)),
            EntryVersion::Metadata(revision) => Some(revision.cache_token()),
        }
    }

    fn is_versioned(&self) -> bool {
        !matches!(self.version, EntryVersion::Unversioned)
    }

    fn revision(&self) -> Option<Arc<ObjectRevision>> {
        match &self.version {
            EntryVersion::Metadata(revision) => Some(Arc::clone(revision)),
            EntryVersion::Unversioned | EntryVersion::Asserted(_) => None,
        }
    }

    /// Identity before applying the backing store's namespace.
    #[must_use]
    pub fn object_identity(&self) -> ObjectIdentity {
        let mut identity = ObjectIdentity::named(self.path.as_ref());
        identity.version = self.version();
        // A caller's opaque token must not alias a conditional store route.
        if matches!(self.version, EntryVersion::Metadata(_)) {
            identity.scope = Arc::from(&b"object-meta"[..]);
        }
        identity
    }
}

impl From<ObjectMeta> for ScandalObjectEntry {
    fn from(meta: ObjectMeta) -> Self {
        Self::from_object_meta(&meta)
    }
}

impl From<&ObjectMeta> for ScandalObjectEntry {
    fn from(meta: &ObjectMeta) -> Self {
        Self::from_object_meta(meta)
    }
}

impl From<ObjectPath> for ScandalObjectEntry {
    fn from(path: ObjectPath) -> Self {
        Self::new(path)
    }
}

impl From<(ObjectPath, u64)> for ScandalObjectEntry {
    fn from((path, size): (ObjectPath, u64)) -> Self {
        Self::with_size(path, size)
    }
}

impl From<&str> for ScandalObjectEntry {
    fn from(path: &str) -> Self {
        Self::new(ObjectPath::from(path))
    }
}

impl From<String> for ScandalObjectEntry {
    fn from(path: String) -> Self {
        Self::new(ObjectPath::from(path))
    }
}

/// Execution, memory-budget, and I/O coalescing configuration for [`ScandalTableProvider`].
#[derive(Clone, Debug)]
pub struct ScandalTableConfig {
    /// Optional per-scan `SegmentBudget` byte cap (`None` runs unbounded).
    pub segment_budget_bytes: Option<usize>,
    /// Optional explicit coalescing window (`None` selects `CoalesceConfig::nvme()` on local NVMe
    /// `pread` and `256 KiB / 16 MiB / 64 KiB` BDP-calibrated coalescing on `ObjectStore`).
    pub coalesce: Option<CoalesceConfig>,
    /// Optional explicit `IoScheduler` bandwidth-delay-product and concurrency limits (`None`
    /// auto-selects based on local vs remote storage).
    pub io_limits: Option<IoLimits>,
    /// Optional intra-file morsel row target (`None` uses format/storage-appropriate defaults).
    pub target_morsel_rows: Option<u64>,
    /// Optional explicit Arrow table schema override (e.g. preserving `Utf8` vs `Utf8View`).
    pub arrow_schema: Option<SchemaRef>,
    /// Optional custom `VortexSession` (defaults to [`default_scandal_session()`]).
    pub vortex_session: Option<VortexSession>,
    /// Whether to reuse parsed file footers & zone indexes cached at table registration (`true`
    /// by default, matching DataFusion's file metadata cache and `CachedVortexMetadata`).
    pub cache_metadata: bool,
    /// Declared physical sort order `(column_name, SortOrder)` for sorted tables (enables
    /// `SortedProbeJoinRule` semi/anti-join pushdown).
    pub sort_order: Vec<(String, SortOrder)>,
    /// Maximum concurrent `Plan::Lazy` footer expansions when scanning lazy small-file tables (`32` default).
    pub lazy_footer_concurrency: usize,
    /// Require the declared Vortex type for every lazy file. See [`Self::with_exact_lazy_schema`].
    pub exact_lazy_schema: bool,
    /// Optional shared process-wide [`ScanRuntime`] coordinating `SegmentBudget`, `IoScheduler`,
    /// `S3FifoCache`, and `SharedIoPump` across concurrent scans and DataFusion `MemoryPool`s.
    pub runtime: Option<Arc<ScanRuntime>>,
    /// Target table name inside `.duckdb` files when scanning [`ScandalFormat::DuckDb`](crate::ScandalFormat).
    #[cfg(feature = "duckdb")]
    pub duckdb_table: Option<String>,
    /// Whether any inspected table/partition carries committed row-level delete vectors.
    pub has_deletes: bool,
    /// Optional per-zone Split-Block Bloom Filter secondary index for Vortex tables (`RuntimeBloomFilterPushdown`).
    pub vortex_bloom_index: Option<Arc<crate::rules::VortexZoneBloomIndex>>,
    /// Optional pluggable scan result KV cache forwarded directly to core `scandal`.
    pub kv_cache: Option<Arc<ScanKvCache>>,
}

impl Default for ScandalTableConfig {
    fn default() -> Self {
        Self {
            segment_budget_bytes: None,
            coalesce: None,
            io_limits: None,
            target_morsel_rows: None,
            arrow_schema: None,
            vortex_session: None,
            cache_metadata: true,
            sort_order: Vec::new(),
            lazy_footer_concurrency: 32,
            exact_lazy_schema: false,
            runtime: None,
            #[cfg(feature = "duckdb")]
            duckdb_table: None,
            has_deletes: false,
            vortex_bloom_index: None,
            kv_cache: None,
        }
    }
}

impl ScandalTableConfig {
    /// Creates a default [`ScandalTableConfig`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets a per-scan `SegmentBudget` byte cap.
    #[must_use]
    pub const fn with_segment_budget_bytes(mut self, bytes: usize) -> Self {
        self.segment_budget_bytes = Some(bytes);
        self
    }

    /// Overrides the physical range coalescing configuration.
    #[must_use]
    pub const fn with_coalesce(mut self, coalesce: CoalesceConfig) -> Self {
        self.coalesce = Some(coalesce);
        self
    }

    /// Overrides `IoScheduler` in-flight byte and concurrency limits.
    #[must_use]
    pub const fn with_io_limits(mut self, limits: IoLimits) -> Self {
        self.io_limits = Some(limits);
        self
    }

    /// Overrides the intra-file morsel target row count.
    #[must_use]
    pub const fn with_target_morsel_rows(mut self, rows: u64) -> Self {
        self.target_morsel_rows = Some(rows);
        self
    }

    /// Overrides the exposed Arrow [`SchemaRef`].
    #[must_use]
    pub fn with_arrow_schema(mut self, schema: SchemaRef) -> Self {
        self.arrow_schema = Some(schema);
        self
    }

    /// Overrides the `VortexSession` used for decoding Vortex layouts and Parquet extensions.
    #[must_use]
    pub fn with_vortex_session(mut self, session: VortexSession) -> Self {
        self.vortex_session = Some(session);
        self
    }

    /// Controls whether parsed file footers & zone indexes are reused across queries (`true` default).
    #[must_use]
    pub const fn with_cache_metadata(mut self, cache_metadata: bool) -> Self {
        self.cache_metadata = cache_metadata;
        self
    }

    /// Declares a physical sort column `(col_name, order)` on the backing files (enables
    /// `SortedProbeJoinRule` rewrite of `HashJoinExec(LeftSemi | LeftAnti)` onto `SortedProbe`).
    #[must_use]
    pub fn with_sort_order(mut self, col_name: impl Into<String>, order: SortOrder) -> Self {
        self.sort_order.push((col_name.into(), order));
        self
    }

    /// Require each lazy file to match the declared Vortex type exactly.
    /// By default a worker can resolve compatible schema differences when it
    /// opens a file. Strictness does not change when files are discovered.
    #[must_use]
    pub const fn with_exact_lazy_schema(mut self, exact: bool) -> Self {
        self.exact_lazy_schema = exact;
        self
    }

    /// Overrides the bounded concurrency cap for `Plan::Lazy` small-file footer expansion (`32` default).
    #[must_use]
    pub const fn with_lazy_footer_concurrency(mut self, concurrency: usize) -> Self {
        self.lazy_footer_concurrency = if concurrency == 0 { 1 } else { concurrency };
        self
    }

    /// Attaches a shared [`ScanRuntime`] (inheriting its `IoLimits`, `SegmentBudget`,
    /// `IoScheduler`, and `S3FifoCache`).
    #[must_use]
    pub fn with_runtime(mut self, runtime: Arc<ScanRuntime>) -> Self {
        self.io_limits = Some(runtime.io_limits());
        self.runtime = Some(runtime);
        self
    }

    /// Returns the attached shared [`ScanRuntime`], if configured.
    #[must_use]
    pub const fn runtime(&self) -> Option<&Arc<ScanRuntime>> {
        self.runtime.as_ref()
    }

    /// Attaches a per-zone Split-Block Bloom Filter secondary index for Vortex tables
    /// (`RuntimeBloomFilterPushdown` / `SecondaryIndex::eval_index`).
    /// Supply batches from the same immutable table snapshot in physical row order,
    /// including deleted rows. Schema checks cannot establish snapshot identity.
    #[must_use]
    pub fn with_vortex_bloom_index(
        mut self,
        index: Arc<crate::rules::VortexZoneBloomIndex>,
    ) -> Self {
        self.vortex_bloom_index = Some(index);
        self
    }

    /// Attaches a pluggable [`ScanKvCache`] forwarded directly to core `scandal` scan execution.
    #[must_use]
    pub fn with_kv_cache(mut self, kv_cache: Arc<ScanKvCache>) -> Self {
        self.kv_cache = Some(kv_cache);
        self
    }

    /// Returns the attached [`ScanKvCache`], if configured.
    #[must_use]
    pub const fn kv_cache(&self) -> Option<&Arc<ScanKvCache>> {
        self.kv_cache.as_ref()
    }

    /// The session files decode with: [`Self::vortex_session`], or [`default_scandal_session`].
    #[must_use]
    pub fn session(&self) -> VortexSession {
        self.vortex_session
            .clone()
            .unwrap_or_else(default_scandal_session)
    }

    /// Effective `CoalesceConfig` for `storage`.
    #[must_use]
    pub const fn effective_coalesce(&self, storage: &ScandalStorage) -> Option<CoalesceConfig> {
        if self.coalesce.is_some() {
            return self.coalesce;
        }
        if storage.is_local() {
            Some(CoalesceConfig::nvme())
        } else {
            Some(
                CoalesceConfig::new(256 * 1024, 16 * 1024 * 1024)
                    .with_unconditional_gap_bytes(64 * 1024),
            )
        }
    }

    /// Constructs a per-scan `SegmentBudget` if `segment_budget_bytes` is configured (or clones the
    /// shared [`ScanRuntime`]'s `SegmentBudget`).
    #[must_use]
    pub fn build_budget(&self) -> Option<SegmentBudget> {
        if let Some(ref rt) = self.runtime {
            return Some((**rt.budget()).clone());
        }
        self.segment_budget_bytes.map(SegmentBudget::new)
    }
}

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
    pub fn with_vortex_bloom_index(
        mut self,
        index: Arc<crate::rules::VortexZoneBloomIndex>,
    ) -> Self {
        self.config = self.config.with_vortex_bloom_index(index);
        self
    }

    /// Constructs a [`ScandalTableProvider`] over the table plan `table`, whose files are the
    /// objects of `storage` in order, with pre-resolved schema, row count, and byte size. The
    /// plan may be any [`scandal::plan::Plan`] (see [`ScandalTable::new`]) or a single
    /// [`scandal::plan::LazyNode`] (see [`ScandalTable::from_node`]).
    ///
    /// Every feature that addresses the table's rows (late-materialized top-k, sorted probes,
    /// bloom sidecars) works in the plan's row domain, whatever its nodes: a
    /// [`scandal::format::Directory`] of files or one node over many objects, such as an
    /// Iceberg table.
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
        Ok(Self {
            table,
            storage: storage.bind(config.runtime.as_ref()),
            schema: final_schema,
            total_rows,
            rows_exact: true,
            total_bytes,
            lazy_files: false,
            file_int_bounds: Arc::new(FxHashMap::default()),
            config,
            vortex_session: session,
        })
    }

    /// Registers 1,000+ small files on `store` with **zero eager footer GETs** (and zero `HEAD`
    /// calls), deferring every file's open to [`Plan::Lazy`](scandal::plan::Plan::Lazy) with
    /// bounded concurrency inside [`ScandalExec`].
    pub fn try_from_lazy_files(
        format: impl Into<TableFormat>,
        schema: SchemaRef,
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = impl Into<ScandalObjectEntry>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let entries: Vec<ScandalObjectEntry> = objects.into_iter().map(Into::into).collect();
        if entries.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider::try_from_lazy_files requires at least one entry".to_string(),
            ));
        }
        let total_bytes: u64 = entries.iter().filter_map(ScandalObjectEntry::size).sum();
        let storage = ScandalStorage::object_store(store, entries);
        Self::lazy(format.into(), schema, storage, total_bytes, config)
    }

    /// Registers local files with **zero footer reads** at registration time, deferring every
    /// file's open to [`Plan::Lazy`](scandal::plan::Plan::Lazy) inside [`ScandalExec`].
    pub fn try_from_lazy_local_paths(
        format: impl Into<TableFormat>,
        schema: SchemaRef,
        paths: impl IntoIterator<Item = (PathBuf, u64)>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let mut files = Vec::new();
        let mut total_bytes = 0_u64;
        for (path, len) in paths {
            let file = LocalFileSnapshot::open(&path).map_err(DataFusionError::IoError)?;
            if file.byte_len() != len {
                return Err(DataFusionError::Plan(format!(
                    "file size changed for {} (expected {len}, opened {})",
                    path.display(),
                    file.byte_len()
                )));
            }
            total_bytes = total_bytes.saturating_add(len);
            files.push(file);
        }
        if files.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider::try_from_lazy_local_paths requires at least one file"
                    .to_string(),
            ));
        }
        let storage = ScandalStorage::local_files(files);
        Self::lazy(format.into(), schema, storage, total_bytes, config)
    }

    fn lazy(
        format: TableFormat,
        schema: SchemaRef,
        storage: ScandalStorage,
        total_bytes: u64,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let session = config.session();
        let format = format.file_format(&session, &config, !storage.is_local())?;
        let dtype = session
            .arrow()
            .from_arrow_schema(config.arrow_schema.as_ref().unwrap_or(&schema))
            .map_err(vortex_to_df_err)?;
        let policy = if config.exact_lazy_schema {
            FileSchemaPolicy::Exact
        } else {
            FileSchemaPolicy::Resolve
        };
        let layout = Layout::from_catalog(dtype, storage.catalog(Arc::clone(&format)), policy);
        let table = ScandalTable::from_layout(layout)
            .with_formats(format.name())
            .with_deletes(config.has_deletes);
        let final_schema = config
            .arrow_schema
            .as_ref()
            .map_or_else(|| normalize_exposed_schema(&schema), Arc::clone);
        Ok(Self {
            table,
            storage: storage.bind(config.runtime.as_ref()),
            schema: final_schema,
            total_rows: 0,
            rows_exact: false,
            total_bytes,
            lazy_files: true,
            file_int_bounds: Arc::new(FxHashMap::default()),
            config,
            vortex_session: session,
        })
    }

    /// The table's plan.
    #[must_use]
    pub const fn table(&self) -> &ScandalTable {
        &self.table
    }

    /// Opens a single local file via `LocalFileDriver` (`pread` fast path), reading its metadata
    /// to resolve exact `SchemaRef`, `total_rows`, and `total_bytes`.
    pub async fn try_from_local_path(
        format: impl Into<TableFormat>,
        path: impl AsRef<Path>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        Self::try_from_local_paths(format, [path.as_ref().to_path_buf()], config).await
    }

    /// Opens one or more local files via `LocalFileDriver` (`pread` fast path).
    pub async fn try_from_local_paths(
        format: impl Into<TableFormat>,
        paths: impl IntoIterator<Item = PathBuf>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let mut files = Vec::new();
        for p in paths {
            files.push(LocalFileSnapshot::open(&p).map_err(DataFusionError::IoError)?);
        }
        if files.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider requires at least one file".to_string(),
            ));
        }
        let format = format
            .into()
            .registered_file_format(&config.session(), &config, false)?;
        let pending = vec![PendingFile::new(format); files.len()];
        let storage = ScandalStorage::local_files(files);
        Self::register(storage, pending, config).await
    }

    /// Opens every file in `dir` with the format's extension (sorted lexicographically) via
    /// `LocalFileDriver`.
    pub async fn try_from_local_dir(
        format: impl Into<TableFormat>,
        dir: impl AsRef<Path>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let format = format.into();
        let ext = format
            .file_format(&config.session(), &config, false)?
            .extension();
        let mut paths = Vec::new();
        for entry in std::fs::read_dir(dir.as_ref()).map_err(DataFusionError::IoError)? {
            let entry = entry.map_err(DataFusionError::IoError)?;
            let path = entry.path();
            if path.is_file()
                && path
                    .extension()
                    .and_then(|s| s.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case(ext))
            {
                paths.push(path);
            }
        }
        paths.sort();
        Self::try_from_local_paths(format, paths, config).await
    }

    /// Opens one or more objects on an `ObjectStore` (`ObjectStoreDriver`), resolving missing
    /// object sizes and reading their metadata concurrently via `SharedIoPump`.
    pub async fn try_from_object_store(
        format: impl Into<TableFormat>,
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = impl Into<ScandalObjectEntry>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let format = format
            .into()
            .registered_file_format(&config.session(), &config, true)?;
        let files = objects
            .into_iter()
            .map(|object| PartitionFile::new(object.into(), Arc::clone(&format)))
            .collect();
        Self::try_from_partition_files(store, files, config).await
    }

    /// Lists the objects under `prefix` on `store` with the format's extension and opens them.
    pub async fn try_from_object_store_prefix(
        format: impl Into<TableFormat>,
        store: Arc<dyn ObjectStore>,
        prefix: Option<&ObjectPath>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let format = format.into();
        let ext = format!(
            ".{}",
            format
                .file_format(&config.session(), &config, true)?
                .extension()
        );
        let mut list_stream = store.list(prefix);
        let mut entries = Vec::new();
        while let Some(item) = list_stream.next().await {
            let meta = item.map_err(|e| DataFusionError::External(Box::new(e)))?;
            if meta.location.as_ref().ends_with(&ext) {
                entries.push(ScandalObjectEntry::from_object_meta(&meta));
            }
        }
        entries.sort_by(|a, b| a.path().cmp(b.path()));
        Self::try_from_object_store(format, store, entries, config).await
    }

    /// Opens private `SCORC001` fixtures on `store`. Apache ORC files are unsupported.
    #[cfg(feature = "orc")]
    pub async fn try_from_orc_object_store(
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = impl Into<ScandalObjectEntry>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        Self::try_from_object_store(ScandalFormat::Orc, store, objects, config).await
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
    /// DuckDB, the private `SCORC001` fixture, or a caller's), served through one [`ScandalExec`].
    pub async fn try_from_mixed(
        store: Arc<dyn ObjectStore>,
        partitions: impl IntoIterator<Item = ScandalPartition>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let session = config.session();
        let files = partitions
            .into_iter()
            .map(|partition| partition.into_file(&session, &config))
            .collect::<DFResult<Vec<_>>>()?;
        Self::try_from_partition_files(store, files, config).await
    }

    async fn try_from_partition_files(
        store: Arc<dyn ObjectStore>,
        files: Vec<PartitionFile>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        if files.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider requires at least one ObjectStore entry".to_string(),
            ));
        }
        let resolved = try_join_all(files.into_iter().map(|mut file| {
            let store = Arc::clone(&store);
            async move {
                file.object = resolve_entry_size(&store, file.object).await?;
                Ok::<_, DataFusionError>(file)
            }
        }))
        .await?;
        let mut objects = Vec::with_capacity(resolved.len());
        let mut pending = Vec::with_capacity(resolved.len());
        for file in resolved {
            objects.push(file.object);
            pending.push(PendingFile {
                format: file.format,
                has_deletes: file.has_deletes,
            });
        }
        let storage = ScandalStorage::object_store(store, objects);
        Self::register(storage, pending, config).await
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

    /// Total live row count across all files in the table; an upper bound when a file's
    /// metadata cannot count its live rows exactly.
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
        if self.lazy_files {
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
mod tests {

    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use datafusion::catalog::TableProvider as _;
    use datafusion::common::arrow::temporal_conversions::timestamp_ns_to_datetime;
    use datafusion::prelude::SessionContext;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, PutPayload};
    use parquet::arrow::ArrowWriter;
    use scandal::cache::{MemoryKvCache, PlanCacheIdentity, ScanKvCache};

    use super::{ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider};
    use crate::exec::ScandalExec;
    use crate::formats::ScandalFormat;

    #[test]
    fn object_identity_from_meta_carries_version_tokens() -> Result<(), Box<dyn std::error::Error>>
    {
        let location = ObjectPath::from("warehouse/part-0001.parquet");
        let t1 = timestamp_ns_to_datetime(1_700_000_000_123_456_789)
            .ok_or("invalid timestamp")?
            .and_utc();
        let t2 = timestamp_ns_to_datetime(1_700_000_001_123_456_789)
            .ok_or("invalid timestamp")?
            .and_utc();

        let meta_etag_a = ObjectMeta {
            location: location.clone(),
            last_modified: t1,
            size: 4096,
            e_tag: Some("\"etag-v1\"".to_string()),
            version: None,
        };
        let meta_etag_b = ObjectMeta {
            e_tag: Some("\"etag-v2\"".to_string()),
            ..meta_etag_a.clone()
        };
        let object_identity_from_meta =
            |meta: &ObjectMeta| ScandalObjectEntry::from_object_meta(meta).object_identity();
        let id_a = object_identity_from_meta(&meta_etag_a);
        let id_b = object_identity_from_meta(&meta_etag_b);
        assert!(id_a.version.as_ref().is_some_and(|v| !v.is_empty()));
        assert_ne!(id_a, id_b);

        // Even the same token cannot alias a conditional read after the
        // caller explicitly replaces metadata with an opaque assertion.
        let asserted = ScandalObjectEntry::from_object_meta(&meta_etag_a)
            .with_version(id_a.version.clone().ok_or("missing ETag token")?);
        assert_ne!(asserted.object_identity(), id_a);
        assert!(asserted.revision().is_none());

        let meta_lm_a = ObjectMeta {
            location: location.clone(),
            last_modified: t1,
            size: 4096,
            e_tag: None,
            version: None,
        };
        let meta_lm_b = ObjectMeta {
            last_modified: t2,
            ..meta_lm_a.clone()
        };
        let meta_lm_size = ObjectMeta {
            size: 8192,
            ..meta_lm_a.clone()
        };
        let id_lm_a = object_identity_from_meta(&meta_lm_a);
        let id_lm_b = object_identity_from_meta(&meta_lm_b);
        let id_lm_size = object_identity_from_meta(&meta_lm_size);
        assert!(id_lm_a.version.is_none());
        assert!(id_lm_b.version.is_none());
        assert!(id_lm_size.version.is_none());

        let unversioned_entry = ScandalObjectEntry::with_size(location, 4096);
        assert!(
            unversioned_entry.object_identity().version.is_none(),
            "entries without ObjectMeta or explicit version must fail closed (version: None)"
        );

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn table_provider_forwards_kv_cache_and_versioned_object_identity_to_exec()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4]))],
        )?;
        let mut pq_bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut pq_bytes, Arc::clone(&schema), None)?;
        writer.write(&batch)?;
        writer.close()?;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let obj_path = ObjectPath::from("kv_forward.parquet");
        let file_len = u64::try_from(pq_bytes.len())?;
        store
            .put(&obj_path, PutPayload::from_bytes(Bytes::from(pq_bytes)))
            .await?;

        let kv = Arc::new(ScanKvCache::new(Arc::new(MemoryKvCache::new(
            4 * 1024 * 1024,
        ))));
        let cfg = ScandalTableConfig::new().with_kv_cache(Arc::clone(&kv));

        // Passing `with_size` without an explicit version still resolves version metadata via HEAD.
        let provider = ScandalTableProvider::try_from_object_store(
            ScandalFormat::Parquet,
            Arc::clone(&store),
            [ScandalObjectEntry::with_size(obj_path, file_len)],
            cfg,
        )
        .await?;

        let ctx = SessionContext::new();
        let plan_exec = provider.scan(&ctx.state(), None, &[], None).await?;
        let scandal_exec = (plan_exec.as_ref() as &dyn std::any::Any)
            .downcast_ref::<ScandalExec>()
            .ok_or("expected ScandalExec")?;
        let attached_kv = scandal_exec
            .kv_cache()
            .ok_or("expected attached kv_cache")?;
        assert!(Arc::ptr_eq(attached_kv, &kv));

        let opened = scandal_exec.open_plan_with_zone_cols(&[])?;
        let ids: Vec<PlanCacheIdentity> = opened
            .expanded_parts()
            .await?
            .iter()
            .filter_map(|part| part.cache_identity())
            .collect();
        assert!(
            !ids.is_empty(),
            "lowered Parquet plan from ScandalExec must carry PlanCacheIdentity"
        );
        for id in &ids {
            assert_eq!(id.format_tag, "parquet");
            assert!(
                id.has_version_token(),
                "ObjectMeta-backed plan identity must carry a non-empty version token"
            );
        }
        Ok(())
    }
}
