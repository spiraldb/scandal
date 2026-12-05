//! DataFusion 56 [`TableProvider`] implementation (`ScandalTableProvider`) for Vortex and Parquet.

use std::future::{Future, poll_fn};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::task::Poll;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::Precision;
use datafusion::common::{
    ColumnStatistics, DataFusionError, Result as DFResult, ScalarValue, Statistics,
};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use futures::StreamExt;
use futures::future::try_join_all;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics as ParquetColStats;
use rustc_hash::FxHashMap;
use scandal::ScandalRuntime;
use scandal::budget::SegmentBudget;
use scandal::compile::{EvidenceEvaluator, ZoneStats};
use scandal::host::{HostIoDriver, IoPumpMode, LocalFileDriver, ObjectStoreDriver, SharedIoPump};
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, IoScope, IoSession, ObjectId, ObjectIdentity,
    ObjectSpec, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::plan::{FieldId, IoCx, SortOrder};
use scandal_parquet::{ParquetMetadataLoader, ParquetSchemaMap};
use scandal_vortex::VortexPlanBuilder;
use vortex::VortexSessionDefault;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::FieldPath;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::stats::{Precision as VxPrecision, Stat};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexError, VortexResult, vortex_err};
use vortex_file::Footer;
use vortex_layout::layouts::zoned::Zoned;
use vortex_session::VortexSession;

use crate::exec::ScandalExec;
use crate::expr::{TranslatedFilter, translate_logical_expr};

/// Per-zone Vortex statistics extracted from a `ZonedLayout` auxiliary stats segment.
#[derive(Clone, Debug)]
pub struct VortexZoneStatEntry {
    /// Non-truncated zone minimum scalar (`None` if truncated or all-null).
    pub min: Option<Scalar>,
    /// Non-truncated zone maximum scalar (`None` if truncated or all-null).
    pub max: Option<Scalar>,
    /// Exact zone sum scalar (`None` if absent or null).
    pub sum: Option<Scalar>,
    /// Exact zone null count (`None` if absent).
    pub null_count: Option<u64>,
    /// True if the zone may contain `NaN` values (`nan_count != Some(0)` on floats).
    pub has_nan: bool,
    /// Pre-built [`ZoneStats`] (with IEEE-754 signed-zero widening and `is_exact` truncation tracking).
    pub zone_stats: ZoneStats,
}

/// Cached per-column Vortex `(zone_len, [VortexZoneStatEntry])` bounds for 0-overhead dynamic-filter
/// and aggregate pushdown plans.
pub type CachedVortexZoneBounds = FxHashMap<FieldId, Option<(u64, Arc<[VortexZoneStatEntry]>)>>;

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

/// Pre-parsed footer & zone-index metadata cached at table registration (matching DataFusion's
/// `FileMetadataCache` and `vortex-datafusion`'s `CachedVortexMetadata` so queries avoid redundant
/// Thrift/FlatBuffers decode and S3 footer RTTs).
#[derive(Clone, Debug)]
pub enum CachedFileMetadata {
    /// Cached `ParquetMetaData` (including `ColumnIndex` & `OffsetIndex` when present) + `ParquetSchemaMap`.
    Parquet {
        /// Parsed Parquet footer + page indexes.
        metadata: Arc<ParquetMetaData>,
        /// Precomputed root-to-leaf column mapping.
        schema_map: ParquetSchemaMap,
    },
    /// Cached Vortex `Footer` + pre-fetched `ZonedLayout` auxiliary stats segments (`< 4 KiB`).
    Vortex {
        /// Parsed Vortex file footer.
        footer: Footer,
        /// Pre-fetched `ZonedLayout` stats segments keyed by `u32` `SegmentId`.
        zone_segments: Arc<FxHashMap<u32, BufferHandle>>,
        /// Lazily memoized per-column `(zone_len, [(min, max)])` bounds across queries.
        decoded_zone_bounds: Arc<RwLock<CachedVortexZoneBounds>>,
        /// Lazily memoized decoded `ZonedLayout` statistics tables & `ZoneStats` keyed by `SegmentId`.
        decoded_zone_stats: Arc<scandal_vortex::DecodedZoneStatsCache>,
    },
    /// Cached pure-Rust DuckDB (`.duckdb` v1.5.2) table catalog + `MetadataBlockStore`.
    #[cfg(feature = "duckdb")]
    DuckDb {
        /// Parsed table catalog & RowGroup descriptors.
        table: Arc<scandal_duckdb_format::DuckDbTableMeta>,
        /// Loaded `MetadataManager` blocks (`BaseStatistics` + `PersistentColumnData`).
        meta_store: Arc<scandal_duckdb_format::MetadataBlockStore>,
        /// Whether any `RowGroup` has committed `RowVersionManager` delete vectors.
        has_deletes: bool,
    },
}

/// File format backed by a [`ScandalTableProvider`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ScandalFormat {
    /// Vortex (`core2025.05+`) columnar file format.
    Vortex,
    /// Apache Parquet (`v1` / `v2`) columnar file format.
    Parquet,
    /// Apache Iceberg v2/v3 table partitions (`DataFileEntry` + Puffin Deletion Vectors).
    #[cfg(feature = "iceberg")]
    Iceberg,
    /// Apache ORC 1-RTT columnar stripe format (`StripeFooter + IndexStreams`).
    #[cfg(feature = "orc")]
    Orc,
    /// Pure-Rust DuckDB (`.duckdb` v1.5.2) storage format (`BaseStatistics` + `RowVersionManager`).
    #[cfg(feature = "duckdb")]
    DuckDb,
    /// Heterogeneous multi-format table combining Vortex, Parquet, Iceberg, ORC, and/or DuckDB partitions.
    Mixed,
}

impl ScandalFormat {
    /// Default file extension (`"vortex"`, `"parquet"`, `"iceberg"`, `"orc"`, `"duckdb"`, or `"mixed"`).
    #[must_use]
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Vortex => "vortex",
            Self::Parquet => "parquet",
            #[cfg(feature = "iceberg")]
            Self::Iceberg => "iceberg",
            #[cfg(feature = "orc")]
            Self::Orc => "orc",
            #[cfg(feature = "duckdb")]
            Self::DuckDb => "duckdb",
            Self::Mixed => "mixed",
        }
    }
}

/// Object-store entry `(path, optional known byte size)` registered with [`ScandalTableProvider`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScandalObjectEntry {
    /// Object path inside the backing `ObjectStore`.
    pub path: ObjectPath,
    /// Optional known object byte size (avoids a `HEAD` round-trip on Parquet open and turns
    /// Vortex `Suffix` tail reads into exact `Range` reads).
    pub size: Option<u64>,
}

impl ScandalObjectEntry {
    /// Creates an entry with an unknown size (discovered via `head` for Parquet or `Suffix` for Vortex).
    #[must_use]
    pub fn new(path: impl Into<ObjectPath>) -> Self {
        Self {
            path: path.into(),
            size: None,
        }
    }

    /// Creates an entry with a known byte size.
    #[must_use]
    pub fn with_size(path: impl Into<ObjectPath>, size: u64) -> Self {
        Self {
            path: path.into(),
            size: Some(size),
        }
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

/// A single partition inside a heterogeneous [`ScandalTableProvider::try_from_mixed`] table.
#[derive(Clone, Debug)]
pub enum ScandalPartition {
    /// Vortex file entry.
    Vortex(ScandalObjectEntry),
    /// Apache Parquet file entry.
    Parquet(ScandalObjectEntry),
    /// Apache Iceberg v3 partition entry (`data_file` + optional Puffin DV + `R7` manifest bounds).
    #[cfg(feature = "iceberg")]
    Iceberg(crate::iceberg::IcebergPartitionEntry),
    /// Apache ORC 1-RTT stripe object entry.
    #[cfg(feature = "orc")]
    Orc(ScandalObjectEntry),
    /// Pure-Rust DuckDB (`.duckdb` v1.5.2) database file + table entry.
    #[cfg(feature = "duckdb")]
    DuckDb(crate::duckdb::DuckDbPartitionEntry),
}

/// Backing storage specification for [`ScandalTableProvider`] and [`ScandalExec`].
#[derive(Clone, Debug)]
pub enum ScandalStorage {
    /// Local filesystem files `(path, file_len)` served via zero-Tokio-hop `pread` (`LocalFileDriver`).
    LocalFiles {
        /// Ordered `(path, byte_len)` entries comprising the table.
        files: Arc<[(PathBuf, u64)]>,
    },
    /// Generic `object_store::ObjectStore` objects served via `ObjectStoreDriver`.
    ObjectStore {
        /// Backing `ObjectStore` implementation (local, S3, GCS, Azure, `InMemory`, `ThrottledStore`).
        store: Arc<dyn ObjectStore>,
        /// Ordered object entries comprising the table.
        objects: Arc<[ScandalObjectEntry]>,
    },
    /// Heterogeneous multi-format partitions on an `ObjectStore` (Vortex + Parquet + Iceberg + ORC).
    Mixed {
        /// Backing `ObjectStore` implementation.
        store: Arc<dyn ObjectStore>,
        /// Ordered heterogeneous partition entries comprising the table.
        partitions: Arc<[ScandalPartition]>,
    },
}

impl ScandalStorage {
    /// Number of backing files / objects in this table.
    #[must_use]
    pub fn num_files(&self) -> usize {
        match self {
            Self::LocalFiles { files } => files.len(),
            Self::ObjectStore { objects, .. } => objects.len(),
            Self::Mixed { partitions, .. } => partitions.len(),
        }
    }

    /// Returns `true` iff backed by `LocalFileDriver` (`pread`).
    #[must_use]
    pub const fn is_local(&self) -> bool {
        matches!(self, Self::LocalFiles { .. })
    }

    /// Returns `true` iff any partition carries an unapplied deletion vector (e.g. Iceberg v3
    /// Puffin DV), meaning manifest `total_rows` is an upper bound rather than an exact live count.
    #[must_use]
    pub fn has_deletes(&self) -> bool {
        match self {
            #[cfg(feature = "iceberg")]
            Self::Mixed { partitions, .. } => partitions.iter().any(|p| {
                matches!(
                    p,
                    ScandalPartition::Iceberg(entry) if entry.puffin_dv.is_some()
                )
            }),
            _ => false,
        }
    }
}

/// Execution, memory-budget, and I/O coalescing configuration for [`ScandalTableProvider`].
#[derive(Clone, Debug)]
pub struct ScandalTableConfig {
    /// Shared I/O pump mode (`SharedRuntime` vs CPU-starvation-immune `DedicatedThread`).
    pub io_pump_mode: IoPumpMode,
    /// Optional per-scan `SegmentBudget` byte cap (`None` runs unbounded).
    pub segment_budget_bytes: Option<usize>,
    /// Optional explicit coalescing window (`None` selects `CoalesceConfig::nvme()` on local NVMe
    /// `pread` and `256 KiB / 16 MiB / 64 KiB` BDP-calibrated coalescing on `ObjectStore`).
    pub coalesce: Option<CoalesceConfig>,
    /// `IoScheduler` bandwidth-delay-product and concurrency limits.
    pub io_limits: IoLimits,
    /// Optional intra-file morsel row target (`None` uses format/storage-appropriate defaults).
    pub target_morsel_rows: Option<u64>,
    /// Optional explicit Arrow table schema override (e.g. preserving `Utf8` vs `Utf8View`).
    pub arrow_schema: Option<SchemaRef>,
    /// Optional custom `VortexSession` (defaults to [`default_scandal_session()`]).
    pub vortex_session: Option<VortexSession>,
    /// Whether to reuse parsed file footers & zone indexes cached at table registration (`true`
    /// by default, matching DataFusion's `FileMetadataCache` and `CachedVortexMetadata`).
    pub cache_metadata: bool,
    /// Declared physical sort order `(column_name, SortOrder)` for sorted tables (enables
    /// `SortedProbeJoinRule` semi/anti-join pushdown).
    pub sort_order: Vec<(String, SortOrder)>,
    /// Maximum concurrent `Plan::Lazy` footer expansions when scanning lazy small-file tables (`32` default).
    pub lazy_footer_concurrency: usize,
    /// Optional shared process-wide [`ScandalRuntime`] coordinating `SegmentBudget`, `IoScheduler`,
    /// `S3FifoCache`, and `SharedIoPump` across concurrent scans and DataFusion `MemoryPool`s.
    pub runtime: Option<Arc<ScandalRuntime>>,
    /// Target table name inside `.duckdb` files when scanning [`ScandalFormat::DuckDb`].
    #[cfg(feature = "duckdb")]
    pub duckdb_table: Option<String>,
    /// Whether any inspected table/partition carries committed row-level delete vectors.
    pub has_deletes: bool,
}

impl Default for ScandalTableConfig {
    fn default() -> Self {
        Self {
            io_pump_mode: IoPumpMode::SharedRuntime,
            segment_budget_bytes: None,
            coalesce: None,
            io_limits: IoLimits::default(),
            target_morsel_rows: None,
            arrow_schema: None,
            vortex_session: None,
            cache_metadata: true,
            sort_order: Vec::new(),
            lazy_footer_concurrency: 32,
            runtime: None,
            #[cfg(feature = "duckdb")]
            duckdb_table: None,
            has_deletes: false,
        }
    }
}

impl ScandalTableConfig {
    /// Creates a default [`ScandalTableConfig`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets [`IoPumpMode`] (`SharedRuntime` vs `DedicatedThread`).
    #[must_use]
    pub const fn with_io_pump_mode(mut self, mode: IoPumpMode) -> Self {
        self.io_pump_mode = mode;
        self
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
        self.io_limits = limits;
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

    /// Overrides the bounded concurrency cap for `Plan::Lazy` small-file footer expansion (`32` default).
    #[must_use]
    pub const fn with_lazy_footer_concurrency(mut self, concurrency: usize) -> Self {
        self.lazy_footer_concurrency = if concurrency == 0 { 1 } else { concurrency };
        self
    }

    /// Attaches a shared [`ScandalRuntime`] (inheriting its `IoPumpMode`, `IoLimits`, `SegmentBudget`,
    /// `IoScheduler`, and `S3FifoCache`).
    #[must_use]
    pub fn with_runtime(mut self, runtime: Arc<ScandalRuntime>) -> Self {
        self.io_pump_mode = runtime.pump_mode();
        self.io_limits = runtime.io_limits();
        self.runtime = Some(runtime);
        self
    }

    /// Returns the attached shared [`ScandalRuntime`], if configured.
    #[must_use]
    pub const fn runtime(&self) -> Option<&Arc<ScandalRuntime>> {
        self.runtime.as_ref()
    }

    /// Effective `CoalesceConfig` for `storage`.
    #[must_use]
    pub const fn effective_coalesce(&self, storage: &ScandalStorage) -> Option<CoalesceConfig> {
        if self.coalesce.is_some() {
            return self.coalesce;
        }
        match storage {
            ScandalStorage::LocalFiles { .. } => Some(CoalesceConfig::nvme()),
            ScandalStorage::ObjectStore { .. } | ScandalStorage::Mixed { .. } => Some(
                CoalesceConfig::new(256 * 1024, 16 * 1024 * 1024).with_unconditional_gap(64 * 1024),
            ),
        }
    }

    /// Constructs a per-scan `SegmentBudget` if `segment_budget_bytes` is configured (or clones the
    /// shared [`ScandalRuntime`]'s `SegmentBudget`).
    #[must_use]
    pub fn build_budget(&self) -> Option<SegmentBudget> {
        if let Some(ref rt) = self.runtime {
            return Some((**rt.budget()).clone());
        }
        self.segment_budget_bytes.map(SegmentBudget::new)
    }
}

/// DataFusion 56 [`TableProvider`] backed by `scandal` over Vortex or Parquet files.
#[derive(Clone, Debug)]
pub struct ScandalTableProvider {
    format: ScandalFormat,
    storage: ScandalStorage,
    schema: SchemaRef,
    total_rows: u64,
    total_bytes: u64,
    lazy_files: bool,
    file_int_bounds: Arc<FxHashMap<FieldId, (i64, i64)>>,
    cached_files: Option<Arc<[CachedFileMetadata]>>,
    config: ScandalTableConfig,
    vortex_session: VortexSession,
}

impl ScandalTableProvider {
    /// Constructs a [`ScandalTableProvider`] with pre-resolved schema, row count, and byte size.
    #[must_use]
    pub fn new_with_metadata(
        format: ScandalFormat,
        storage: ScandalStorage,
        schema: SchemaRef,
        total_rows: u64,
        total_bytes: u64,
        config: ScandalTableConfig,
    ) -> Self {
        let final_schema = config
            .arrow_schema
            .as_ref()
            .map_or_else(|| schema, Arc::clone);
        let session = config
            .vortex_session
            .clone()
            .unwrap_or_else(default_scandal_session);
        Self {
            format,
            storage,
            schema: final_schema,
            total_rows,
            total_bytes,
            lazy_files: false,
            file_int_bounds: Arc::new(FxHashMap::default()),
            cached_files: None,
            config,
            vortex_session: session,
        }
    }

    /// Registers 1,000+ small Vortex or Parquet files on `store` with **zero eager footer GETs**
    /// (and zero `HEAD` calls), deferring all footer & page-index expansion to [`Plan::Lazy`](scandal::plan::Plan::Lazy)
    /// with bounded concurrency inside [`ScandalExec`].
    pub fn try_from_lazy_files(
        format: ScandalFormat,
        schema: SchemaRef,
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = impl Into<ScandalObjectEntry>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        if !matches!(format, ScandalFormat::Vortex | ScandalFormat::Parquet) {
            return Err(DataFusionError::Plan(format!(
                "ScandalTableProvider::try_from_lazy_files supports Vortex and Parquet, got {format:?}"
            )));
        }
        let entries: Vec<ScandalObjectEntry> = objects.into_iter().map(Into::into).collect();
        if entries.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider::try_from_lazy_files requires at least one entry".to_string(),
            ));
        }
        let total_bytes: u64 = entries.iter().filter_map(|e| e.size).sum();
        let final_schema = config
            .arrow_schema
            .as_ref()
            .map_or_else(|| normalize_exposed_schema(&schema), Arc::clone);
        let session = config
            .vortex_session
            .clone()
            .unwrap_or_else(default_scandal_session);
        let storage = ScandalStorage::ObjectStore {
            store,
            objects: Arc::from(entries),
        };
        Ok(Self {
            format,
            storage,
            schema: final_schema,
            total_rows: 0,
            total_bytes,
            lazy_files: true,
            file_int_bounds: Arc::new(FxHashMap::default()),
            cached_files: None,
            config,
            vortex_session: session,
        })
    }

    /// Registers local Vortex or Parquet files with **zero footer reads** at registration time,
    /// deferring footer & page-index expansion to [`Plan::Lazy`](scandal::plan::Plan::Lazy) inside [`ScandalExec`].
    pub fn try_from_lazy_local_paths(
        format: ScandalFormat,
        schema: SchemaRef,
        paths: impl IntoIterator<Item = (PathBuf, u64)>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        if !matches!(format, ScandalFormat::Vortex | ScandalFormat::Parquet) {
            return Err(DataFusionError::Plan(format!(
                "ScandalTableProvider::try_from_lazy_local_paths supports Vortex and Parquet, got {format:?}"
            )));
        }
        let files: Vec<(PathBuf, u64)> = paths.into_iter().collect();
        if files.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider::try_from_lazy_local_paths requires at least one file"
                    .to_string(),
            ));
        }
        let total_bytes: u64 = files.iter().map(|(_, len)| *len).sum();
        let final_schema = config
            .arrow_schema
            .as_ref()
            .map_or_else(|| normalize_exposed_schema(&schema), Arc::clone);
        let session = config
            .vortex_session
            .clone()
            .unwrap_or_else(default_scandal_session);
        let storage = ScandalStorage::LocalFiles {
            files: Arc::from(files),
        };
        Ok(Self {
            format,
            storage,
            schema: final_schema,
            total_rows: 0,
            total_bytes,
            lazy_files: true,
            file_int_bounds: Arc::new(FxHashMap::default()),
            cached_files: None,
            config,
            vortex_session: session,
        })
    }

    /// Returns the cached per-file footer & zone-index metadata inspected at table registration, if eager.
    #[must_use]
    pub const fn cached_files(&self) -> Option<&Arc<[CachedFileMetadata]>> {
        self.cached_files.as_ref()
    }

    /// Opens a single local file via `LocalFileDriver` (`pread` fast path), inspecting its footer
    /// sans-IO to resolve exact `SchemaRef`, `total_rows`, and `total_bytes`.
    pub async fn try_from_local_path(
        format: ScandalFormat,
        path: impl AsRef<Path>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        Self::try_from_local_paths(format, [path.as_ref().to_path_buf()], config).await
    }

    /// Opens one or more local files via `LocalFileDriver` (`pread` fast path).
    pub async fn try_from_local_paths(
        format: ScandalFormat,
        paths: impl IntoIterator<Item = PathBuf>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let mut files = Vec::new();
        let mut total_bytes = 0_u64;
        for p in paths {
            let meta = std::fs::metadata(&p).map_err(DataFusionError::IoError)?;
            let len = meta.len();
            total_bytes = total_bytes.saturating_add(len);
            files.push((p, len));
        }
        if files.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider requires at least one file".to_string(),
            ));
        }
        let storage = ScandalStorage::LocalFiles {
            files: Arc::from(files),
        };
        Self::open_and_inspect(format, storage, Some(total_bytes), config).await
    }

    /// Discovers all matching `.vortex` or `.parquet` files in `dir` (sorted lexicographically)
    /// and opens them via `LocalFileDriver`.
    pub async fn try_from_local_dir(
        format: ScandalFormat,
        dir: impl AsRef<Path>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let ext = format.extension();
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
    /// object sizes and inspecting footers concurrently via `SharedIoPump`.
    pub async fn try_from_object_store(
        format: ScandalFormat,
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = impl Into<ScandalObjectEntry>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let raw_entries: Vec<ScandalObjectEntry> = objects.into_iter().map(Into::into).collect();
        if raw_entries.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider requires at least one ObjectStore entry".to_string(),
            ));
        }

        let resolved_futs = raw_entries.into_iter().map(|entry| {
            let st = Arc::clone(&store);
            async move {
                match entry.size {
                    Some(_) => Ok::<ScandalObjectEntry, DataFusionError>(entry),
                    None => {
                        let meta = st
                            .head(&entry.path)
                            .await
                            .map_err(|e| DataFusionError::External(Box::new(e)))?;
                        Ok(ScandalObjectEntry::with_size(entry.path, meta.size))
                    }
                }
            }
        });
        let entries = try_join_all(resolved_futs).await?;
        let total_bytes: u64 = entries.iter().filter_map(|e| e.size).sum();

        let storage = ScandalStorage::ObjectStore {
            store,
            objects: Arc::from(entries),
        };
        Self::open_and_inspect(format, storage, Some(total_bytes), config).await
    }

    /// Lists matching `.vortex` or `.parquet` objects under `prefix` on `store` and opens them.
    pub async fn try_from_object_store_prefix(
        format: ScandalFormat,
        store: Arc<dyn ObjectStore>,
        prefix: Option<&ObjectPath>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let ext = format!(".{}", format.extension());
        let mut list_stream = store.list(prefix);
        let mut entries = Vec::new();
        while let Some(item) = list_stream.next().await {
            let meta = item.map_err(|e| DataFusionError::External(Box::new(e)))?;
            if meta.location.as_ref().ends_with(&ext) {
                entries.push(ScandalObjectEntry::with_size(meta.location, meta.size));
            }
        }
        entries.sort_by(|a, b| a.path.as_ref().cmp(b.path.as_ref()));
        Self::try_from_object_store(format, store, entries, config).await
    }

    /// Opens an Apache Iceberg v3 table backed by [`IcebergPartitionEntry`](crate::IcebergPartitionEntry)
    /// manifest entries (with `R7` 0-I/O manifest pruning and lazy Puffin Deletion Vectors).
    #[cfg(feature = "iceberg")]
    pub async fn try_from_iceberg_partitions(
        store: Arc<dyn ObjectStore>,
        entries: impl IntoIterator<Item = crate::iceberg::IcebergPartitionEntry>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let parts: Vec<ScandalPartition> =
            entries.into_iter().map(ScandalPartition::Iceberg).collect();
        let mut provider = Self::try_from_mixed(store, parts, config).await?;
        provider.format = ScandalFormat::Iceberg;
        Ok(provider)
    }

    /// Opens an Apache ORC table backed by 1-RTT stripe objects on `store`.
    #[cfg(feature = "orc")]
    pub async fn try_from_orc_object_store(
        store: Arc<dyn ObjectStore>,
        objects: impl IntoIterator<Item = impl Into<ScandalObjectEntry>>,
        config: ScandalTableConfig,
    ) -> DFResult<Self> {
        Self::try_from_object_store(ScandalFormat::Orc, store, objects, config).await
    }

    /// Opens a table inside a local `.duckdb` v1.5.2 database file via zero-Tokio-hop `pread`
    /// (`LocalFileDriver`), honoring `BaseStatistics` RowGroup zone pruning and `RowVersionManager` deletes.
    #[cfg(feature = "duckdb")]
    pub async fn try_from_duckdb_path(
        path: impl AsRef<Path>,
        table: impl Into<String>,
        mut config: ScandalTableConfig,
    ) -> DFResult<Self> {
        config.duckdb_table = Some(table.into());
        Self::try_from_local_path(ScandalFormat::DuckDb, path, config).await
    }

    /// Opens a table across one or more local `.duckdb` v1.5.2 database files via `LocalFileDriver`.
    #[cfg(feature = "duckdb")]
    pub async fn try_from_duckdb_paths(
        paths: impl IntoIterator<Item = PathBuf>,
        table: impl Into<String>,
        mut config: ScandalTableConfig,
    ) -> DFResult<Self> {
        config.duckdb_table = Some(table.into());
        Self::try_from_local_paths(ScandalFormat::DuckDb, paths, config).await
    }

    /// Opens a table inside one or more `.duckdb` v1.5.2 objects on `store` using
    /// `DuckDbOpenOptions::s3()` (`1-RTT` pipelined tail + `1-batch` coalesced metadata open),
    /// `BaseStatistics` RowGroup zone pruning, and `RowVersionManager` delete vectors.
    #[cfg(feature = "duckdb")]
    pub async fn try_from_duckdb_object_store(
        store: Arc<dyn ObjectStore>,
        objects: impl crate::duckdb::IntoDuckDbObjects,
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

    /// Opens a heterogeneous multi-format table (`Vortex + Parquet + Iceberg + ORC + DuckDB`) served
    /// through a single [`ScandalTableProvider`] and [`ScandalExec`].
    pub async fn try_from_mixed(
        store: Arc<dyn ObjectStore>,
        partitions: impl IntoIterator<Item = ScandalPartition>,
        mut config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let raw_parts: Vec<ScandalPartition> = partitions.into_iter().collect();
        if raw_parts.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider::try_from_mixed requires at least one partition".to_string(),
            ));
        }

        let resolved_futs = raw_parts.into_iter().map(|part| {
            let st = Arc::clone(&store);
            async move { resolve_partition_sizes(&st, part).await }
        });
        let mut resolved_parts = try_join_all(resolved_futs).await?;

        let session = config
            .vortex_session
            .clone()
            .unwrap_or_else(default_scandal_session);
        let temp_storage = ScandalStorage::Mixed {
            store: Arc::clone(&store),
            partitions: Arc::from(resolved_parts.as_slice()),
        };
        let coalesce = config.effective_coalesce(&temp_storage);
        let (scheduler, pump, reg_parts, _rt_guard) = if let Some(ref rt) = config.runtime {
            let guard = rt.acquire_io_guard();
            let reg = register_mixed_partitions_with_runtime(&store, &resolved_parts, rt, coalesce);
            (
                Arc::clone(rt.scheduler()),
                Arc::clone(rt.pump()),
                reg,
                Some(guard),
            )
        } else {
            let scheduler = Arc::new(IoScheduler::new(config.io_limits, config.build_budget()));
            let (io_driver, reg_parts) =
                register_mixed_partitions(&store, &resolved_parts, &scheduler, coalesce);
            let pump = SharedIoPump::new(Arc::clone(&scheduler), io_driver, config.io_pump_mode);
            (scheduler, pump, reg_parts, None)
        };

        let cache_meta = config.cache_metadata;
        let inspect_futs = reg_parts.iter().enumerate().map(|(idx, reg)| {
            let sched = Arc::clone(&scheduler);
            let pmp = Arc::clone(&pump);
            let sess = session.clone();
            let reg_clone = reg.clone();
            async move {
                let io_scope = sched.scope();
                let mut io_session = sched.session(&io_scope);
                let mut io_cx = IoCx::new(&sched, &mut io_session, Some(&io_scope));
                inspect_registered_partition(
                    idx == 0,
                    cache_meta,
                    &reg_clone,
                    &sess,
                    &mut io_cx,
                    &pmp,
                )
                .await
            }
        });
        let inspected = try_join_all(inspect_futs).await?;

        let mut resolved_schema: Option<SchemaRef> = None;
        let mut total_rows = 0_u64;
        for (idx, (schema_opt, rows, updated_part, part_has_deletes)) in
            inspected.into_iter().enumerate()
        {
            if resolved_schema.is_none() {
                resolved_schema = schema_opt;
            }
            total_rows = total_rows.saturating_add(rows);
            if part_has_deletes {
                config.has_deletes = true;
            }
            if let Some(updated) = updated_part
                && let Some(slot) = resolved_parts.get_mut(idx)
            {
                *slot = updated;
            }
        }
        let storage = ScandalStorage::Mixed {
            store: Arc::clone(&store),
            partitions: Arc::from(resolved_parts),
        };
        let total_bytes: u64 = reg_parts
            .iter()
            .filter_map(RegisteredMixedPartition::data_size)
            .sum();
        let schema = config
            .arrow_schema
            .as_ref()
            .map(Arc::clone)
            .or(resolved_schema)
            .unwrap_or_else(|| Arc::new(Schema::empty()));

        Ok(Self {
            format: ScandalFormat::Mixed,
            storage,
            schema,
            total_rows,
            total_bytes,
            lazy_files: false,
            file_int_bounds: Arc::new(FxHashMap::default()),
            cached_files: None,
            config,
            vortex_session: session,
        })
    }

    /// File format (`Vortex` or `Parquet`).
    #[must_use]
    pub const fn format(&self) -> ScandalFormat {
        self.format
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

    /// Total row count across all files in the table.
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

    /// Attaches a shared [`ScandalRuntime`] to this table provider.
    #[must_use]
    pub fn with_runtime(mut self, runtime: Arc<ScandalRuntime>) -> Self {
        self.config = self.config.with_runtime(runtime);
        self
    }

    /// Returns the attached shared [`ScandalRuntime`], if configured.
    #[must_use]
    pub const fn runtime(&self) -> Option<&Arc<ScandalRuntime>> {
        self.config.runtime()
    }

    async fn open_and_inspect(
        format: ScandalFormat,
        storage: ScandalStorage,
        known_total_bytes: Option<u64>,
        #[cfg_attr(not(feature = "duckdb"), allow(unused_mut))] mut config: ScandalTableConfig,
    ) -> DFResult<Self> {
        let session = config
            .vortex_session
            .clone()
            .unwrap_or_else(default_scandal_session);
        let coalesce = config.effective_coalesce(&storage);
        let is_cloud = !storage.is_local();
        #[cfg(feature = "duckdb")]
        let duckdb_table_opt = config.duckdb_table.clone();
        let (scheduler, pump, obj_specs, _rt_guard) = if let Some(ref rt) = config.runtime {
            let guard = rt.acquire_io_guard();
            let specs = register_storage_objects_with_runtime(&storage, rt, coalesce)
                .map_err(vortex_to_df_err)?;
            (
                Arc::clone(rt.scheduler()),
                Arc::clone(rt.pump()),
                specs,
                Some(guard),
            )
        } else {
            let scheduler = Arc::new(IoScheduler::new(config.io_limits, config.build_budget()));
            let (io_driver, obj_specs) = register_storage_objects(&storage, &scheduler, coalesce)
                .map_err(vortex_to_df_err)?;
            let pump = SharedIoPump::new(Arc::clone(&scheduler), io_driver, config.io_pump_mode);
            (scheduler, pump, obj_specs, None)
        };
        let cache_meta = config.cache_metadata;
        let _ = is_cloud;

        let inspect_futs = obj_specs
            .iter()
            .enumerate()
            .map(|(idx, &(obj_id, file_len))| {
                let sched = Arc::clone(&scheduler);
                let pmp = Arc::clone(&pump);
                let sess = session.clone();
                #[cfg(feature = "duckdb")]
                let duck_tbl = duckdb_table_opt.clone();
                async move {
                    let io_scope = sched.scope();
                    let mut io_session = sched.session(&io_scope);
                    let mut io_cx = IoCx::new(&sched, &mut io_session, Some(&io_scope));
                    match format {
                        ScandalFormat::Parquet => {
                            let len = file_len.unwrap_or(0);
                            let loader = ParquetMetadataLoader::new(obj_id, len);
                            let base_meta = drive_with_pump(loader.load_footer(&mut io_cx), &pmp)
                                .await
                                .map_err(vortex_to_df_err)?;
                            let rows = (0..base_meta.num_row_groups())
                                .map(|rg| {
                                    u64::try_from(base_meta.row_group(rg).num_rows()).unwrap_or(0)
                                })
                                .sum::<u64>();

                            let final_meta = if cache_meta && base_meta.num_row_groups() > 0 {
                                let all_rgs: Vec<usize> = (0..base_meta.num_row_groups()).collect();
                                let num_leaves =
                                    base_meta.file_metadata().schema_descr().num_columns();
                                let all_leaves: Vec<usize> = (0..num_leaves).collect();
                                drive_with_pump(
                                    loader.load_page_indexes(
                                        base_meta,
                                        &all_rgs,
                                        &all_leaves,
                                        &all_leaves,
                                        &mut io_cx,
                                    ),
                                    &pmp,
                                )
                                .await
                                .map_err(vortex_to_df_err)?
                            } else {
                                base_meta
                            };

                            let mut sm = ParquetSchemaMap::try_new(
                                &final_meta,
                                ArrowReaderOptions::new(),
                                &sess,
                            )
                            .map_err(vortex_to_df_err)?;
                            let _ = sm.refresh_metadata(&final_meta);
                            let schema_opt =
                                (idx == 0).then(|| normalize_exposed_schema(sm.arrow_schema()));
                            let cached = cache_meta.then_some(CachedFileMetadata::Parquet {
                                metadata: final_meta,
                                schema_map: sm,
                            });
                            Ok::<
                                (Option<SchemaRef>, u64, Option<CachedFileMetadata>),
                                DataFusionError,
                            >((schema_opt, rows, cached))
                        }
                        ScandalFormat::Vortex => {
                            let builder = VortexPlanBuilder::new(sess.clone(), obj_id);
                            let (footer, _) =
                                drive_with_pump(builder.open_sans_io(file_len, &mut io_cx), &pmp)
                                    .await
                                    .map_err(vortex_to_df_err)?;
                            let rows = footer.layout().row_count();
                            let schema_opt = if idx == 0 {
                                let arrow_schema = sess
                                    .arrow()
                                    .to_arrow_schema(footer.layout().dtype())
                                    .map_err(vortex_to_df_err)?;
                                Some(normalize_exposed_schema(&Arc::new(arrow_schema)))
                            } else {
                                None
                            };
                            let cached = if cache_meta {
                                let zone_segs = drive_with_pump(
                                    prefetch_vortex_zone_segments(
                                        &footer,
                                        obj_id,
                                        &sched,
                                        &mut io_session,
                                        &io_scope,
                                    ),
                                    &pmp,
                                )
                                .await
                                .map_err(vortex_to_df_err)?;
                                Some(CachedFileMetadata::Vortex {
                                    footer,
                                    zone_segments: Arc::new(zone_segs),
                                    decoded_zone_bounds: Arc::new(
                                        RwLock::new(FxHashMap::default()),
                                    ),
                                    decoded_zone_stats: Arc::new(
                                        scandal_vortex::DecodedZoneStatsCache::new(),
                                    ),
                                })
                            } else {
                                None
                            };
                            Ok((schema_opt, rows, cached))
                        }
                        #[cfg(feature = "orc")]
                        ScandalFormat::Orc => {
                            let (raw_schema, rows) = drive_with_pump(
                                crate::orc::inspect_orc_stripe(obj_id, file_len, &mut io_cx),
                                &pmp,
                            )
                            .await
                            .map_err(vortex_to_df_err)?;
                            let schema_opt =
                                (idx == 0).then(|| normalize_exposed_schema(&raw_schema));
                            Ok((schema_opt, rows, None))
                        }
                        #[cfg(feature = "duckdb")]
                        ScandalFormat::DuckDb => {
                            let tbl_name = duck_tbl.as_deref().ok_or_else(|| {
                                DataFusionError::Plan(
                                    "ScandalFormat::DuckDb requires config.duckdb_table"
                                        .to_string(),
                                )
                            })?;
                            let inspected = drive_with_pump(
                                crate::duckdb::DuckDbFormatBridge::inspect_table(
                                    obj_id, file_len, tbl_name, is_cloud, &sess, &mut io_cx,
                                ),
                                &pmp,
                            )
                            .await
                            .map_err(vortex_to_df_err)?;
                            let schema_opt =
                                (idx == 0).then(|| normalize_exposed_schema(&inspected.schema));
                            let cached = Some(CachedFileMetadata::DuckDb {
                                table: inspected.table,
                                meta_store: inspected.meta_store,
                                has_deletes: inspected.has_deletes,
                            });
                            Ok((schema_opt, inspected.live_rows, cached))
                        }
                        #[cfg(feature = "iceberg")]
                        ScandalFormat::Iceberg => Err(DataFusionError::Plan(
                            "Use ScandalTableProvider::try_from_iceberg_partitions for Iceberg"
                                .to_string(),
                        )),
                        ScandalFormat::Mixed => Err(DataFusionError::Plan(
                            "Use ScandalTableProvider::try_from_mixed for Mixed tables".to_string(),
                        )),
                    }
                }
            });

        let inspected = try_join_all(inspect_futs).await?;
        let mut resolved_schema: Option<SchemaRef> = None;
        let mut total_rows = 0_u64;
        let mut cached_vec = Vec::with_capacity(inspected.len());
        let mut all_cached = cache_meta;
        for (schema_opt, rows, cached_opt) in inspected {
            if resolved_schema.is_none() {
                resolved_schema = schema_opt;
            }
            total_rows = total_rows.saturating_add(rows);
            if let Some(c) = cached_opt {
                #[cfg(feature = "duckdb")]
                if let CachedFileMetadata::DuckDb {
                    has_deletes: true, ..
                } = &c
                {
                    config.has_deletes = true;
                }
                if cache_meta {
                    cached_vec.push(c);
                } else {
                    all_cached = false;
                }
            } else {
                all_cached = false;
            }
        }

        let schema = config
            .arrow_schema
            .as_ref()
            .map(Arc::clone)
            .or(resolved_schema)
            .unwrap_or_else(|| Arc::new(Schema::empty()));
        let file_int_bounds = if all_cached {
            extract_file_int_bounds(schema.as_ref(), &cached_vec)
        } else {
            Arc::new(FxHashMap::default())
        };

        Ok(Self {
            format,
            storage,
            schema,
            total_rows,
            total_bytes: known_total_bytes.unwrap_or(0),
            lazy_files: false,
            file_int_bounds,
            cached_files: all_cached.then(|| Arc::from(cached_vec)),
            config,
            vortex_session: session,
        })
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
        if self.storage.has_deletes() {
            stats = stats.to_inexact();
        }
        Some(stats)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        let decline_struct_preds =
            matches!(self.format, ScandalFormat::Vortex | ScandalFormat::Mixed);
        Ok(filters
            .iter()
            .map(
                |f| match translate_logical_expr(f, self.schema.as_ref(), &self.vortex_session) {
                    TranslatedFilter::Exact(p)
                        if !(decline_struct_preds
                            && predicate_touches_struct_col(&p, self.schema.as_ref())) =>
                    {
                        TableProviderFilterPushDown::Exact
                    }
                    TranslatedFilter::Inexact(p)
                        if !(decline_struct_preds
                            && predicate_touches_struct_col(&p, self.schema.as_ref())) =>
                    {
                        TableProviderFilterPushDown::Inexact
                    }
                    TranslatedFilter::Exact(_)
                    | TranslatedFilter::Inexact(_)
                    | TranslatedFilter::Unsupported => TableProviderFilterPushDown::Unsupported,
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

        let decline_struct_preds =
            matches!(self.format, ScandalFormat::Vortex | ScandalFormat::Mixed);
        let mut pushed_predicates = Vec::new();
        let mut all_filters_exact = true;
        for f in filters {
            match translate_logical_expr(f, self.schema.as_ref(), &self.vortex_session) {
                TranslatedFilter::Exact(p)
                    if !(decline_struct_preds
                        && predicate_touches_struct_col(&p, self.schema.as_ref())) =>
                {
                    pushed_predicates.push(p);
                }
                TranslatedFilter::Inexact(p)
                    if !(decline_struct_preds
                        && predicate_touches_struct_col(&p, self.schema.as_ref())) =>
                {
                    all_filters_exact = false;
                    pushed_predicates.push(p);
                }
                TranslatedFilter::Exact(_)
                | TranslatedFilter::Inexact(_)
                | TranslatedFilter::Unsupported => {
                    all_filters_exact = false;
                }
            }
        }

        let effective_limit = if all_filters_exact { limit } else { None };
        let target_partitions = state.config().target_partitions().max(1);
        let effective_partitions = if self.storage.is_local() && self.total_bytes > 0 {
            usize::try_from(self.total_bytes.div_ceil(512 * 1024))
                .unwrap_or(target_partitions)
                .clamp(1, target_partitions)
        } else {
            target_partitions
        };
        let cached = if self.config.cache_metadata {
            self.cached_files.as_ref().map(Arc::clone)
        } else {
            None
        };

        let exec = ScandalExec::try_new(
            self.format,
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
        .with_cached_metadata(cached);
        Ok(Arc::new(exec))
    }
}

/// Registers every file/object in `storage` onto `scheduler`, returning the matching
/// `Arc<dyn HostIoDriver>` and `(ObjectId, Option<u64>)` list.
pub(crate) type RegisteredObjectSpec = (ObjectId, Option<u64>);

pub(crate) fn register_storage_objects(
    storage: &ScandalStorage,
    scheduler: &IoScheduler,
    coalesce: Option<CoalesceConfig>,
) -> VortexResult<(Arc<dyn HostIoDriver>, Vec<RegisteredObjectSpec>)> {
    match storage {
        ScandalStorage::LocalFiles { files } => {
            let driver = LocalFileDriver::new();
            let mut specs = Vec::with_capacity(files.len());
            for (path, len) in files.iter() {
                let loc = path.to_string_lossy();
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named(loc.as_ref()),
                    128,
                    coalesce,
                    Some(*len),
                ));
                driver
                    .register_file(obj_id, path)
                    .map_err(VortexError::from)?;
                specs.push((obj_id, Some(*len)));
            }
            let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);
            Ok((io_driver, specs))
        }
        ScandalStorage::ObjectStore { store, objects } => {
            let rt_handle = tokio::runtime::Handle::try_current().ok();
            let driver = ObjectStoreDriver::new(Arc::clone(store), rt_handle);
            let mut specs = Vec::with_capacity(objects.len());
            for entry in objects.iter() {
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named(entry.path.as_ref()),
                    128,
                    coalesce,
                    entry.size,
                ));
                driver.register_path(obj_id, entry.path.clone());
                specs.push((obj_id, entry.size));
            }
            let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);
            Ok((io_driver, specs))
        }
        ScandalStorage::Mixed { store, .. } => {
            let rt_handle = tokio::runtime::Handle::try_current().ok();
            let driver = ObjectStoreDriver::new(Arc::clone(store), rt_handle);
            let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);
            Ok((io_driver, Vec::new()))
        }
    }
}

pub(crate) fn register_storage_objects_with_runtime(
    storage: &ScandalStorage,
    runtime: &Arc<ScandalRuntime>,
    coalesce: Option<CoalesceConfig>,
) -> VortexResult<Vec<RegisteredObjectSpec>> {
    match storage {
        ScandalStorage::LocalFiles { files } => {
            let mut specs = Vec::with_capacity(files.len());
            for (path, len) in files.iter() {
                let (obj_id, _) = runtime
                    .register_local_file(path, 128, coalesce)
                    .map_err(VortexError::from)?;
                specs.push((obj_id, Some(*len)));
            }
            Ok(specs)
        }
        ScandalStorage::ObjectStore { store, objects } => {
            let mut specs = Vec::with_capacity(objects.len());
            for entry in objects.iter() {
                let obj_id = runtime.register_object_store_path(
                    Arc::clone(store),
                    entry.path.clone(),
                    entry.size,
                    128,
                    coalesce,
                );
                specs.push((obj_id, entry.size));
            }
            Ok(specs)
        }
        ScandalStorage::Mixed { .. } => Ok(Vec::new()),
    }
}

#[derive(Clone, Debug)]
pub(crate) enum RegisteredMixedPartition {
    Vortex {
        object_id: ObjectId,
        size: Option<u64>,
    },
    Parquet {
        object_id: ObjectId,
        size: Option<u64>,
    },
    #[cfg(feature = "iceberg")]
    Iceberg {
        entry: crate::iceberg::IcebergPartitionEntry,
        data_object_id: ObjectId,
        data_size: Option<u64>,
        dv_object_id: Option<ObjectId>,
    },
    #[cfg(feature = "orc")]
    Orc {
        object_id: ObjectId,
        size: Option<u64>,
    },
    #[cfg(feature = "duckdb")]
    DuckDb {
        entry: crate::duckdb::DuckDbPartitionEntry,
        object_id: ObjectId,
        size: Option<u64>,
    },
}

impl RegisteredMixedPartition {
    pub(crate) const fn data_size(&self) -> Option<u64> {
        match self {
            Self::Vortex { size, .. } | Self::Parquet { size, .. } => *size,
            #[cfg(feature = "iceberg")]
            Self::Iceberg { data_size, .. } => *data_size,
            #[cfg(feature = "orc")]
            Self::Orc { size, .. } => *size,
            #[cfg(feature = "duckdb")]
            Self::DuckDb { size, .. } => *size,
        }
    }
}

pub(crate) fn register_mixed_partitions(
    store: &Arc<dyn ObjectStore>,
    partitions: &[ScandalPartition],
    scheduler: &IoScheduler,
    coalesce: Option<CoalesceConfig>,
) -> (Arc<dyn HostIoDriver>, Vec<RegisteredMixedPartition>) {
    let rt_handle = tokio::runtime::Handle::try_current().ok();
    let driver = ObjectStoreDriver::new(Arc::clone(store), rt_handle);
    let mut out = Vec::with_capacity(partitions.len());

    for part in partitions {
        match part {
            ScandalPartition::Vortex(entry) => {
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named(entry.path.as_ref()),
                    128,
                    coalesce,
                    entry.size,
                ));
                driver.register_path(obj_id, entry.path.clone());
                out.push(RegisteredMixedPartition::Vortex {
                    object_id: obj_id,
                    size: entry.size,
                });
            }
            ScandalPartition::Parquet(entry) => {
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named(entry.path.as_ref()),
                    128,
                    coalesce,
                    entry.size,
                ));
                driver.register_path(obj_id, entry.path.clone());
                out.push(RegisteredMixedPartition::Parquet {
                    object_id: obj_id,
                    size: entry.size,
                });
            }
            #[cfg(feature = "iceberg")]
            ScandalPartition::Iceberg(ice) => {
                let data_obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named(ice.data_file.path.as_ref()),
                    128,
                    coalesce,
                    ice.data_file.size,
                ));
                driver.register_path(data_obj_id, ice.data_file.path.clone());
                let dv_object_id = ice.puffin_dv.as_ref().map(|dv| {
                    let dv_id = scheduler.register(ObjectSpec::new(
                        ObjectIdentity::named(dv.path.as_ref()),
                        128,
                        coalesce,
                        dv.object_size,
                    ));
                    driver.register_path(dv_id, dv.path.clone());
                    dv_id
                });
                out.push(RegisteredMixedPartition::Iceberg {
                    entry: ice.clone(),
                    data_object_id: data_obj_id,
                    data_size: ice.data_file.size,
                    dv_object_id,
                });
            }
            #[cfg(feature = "orc")]
            ScandalPartition::Orc(entry) => {
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named(entry.path.as_ref()),
                    128,
                    coalesce,
                    entry.size,
                ));
                driver.register_path(obj_id, entry.path.clone());
                out.push(RegisteredMixedPartition::Orc {
                    object_id: obj_id,
                    size: entry.size,
                });
            }
            #[cfg(feature = "duckdb")]
            ScandalPartition::DuckDb(duck) => {
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::named(duck.file.path.as_ref()),
                    128,
                    coalesce,
                    duck.file.size,
                ));
                driver.register_path(obj_id, duck.file.path.clone());
                out.push(RegisteredMixedPartition::DuckDb {
                    entry: duck.clone(),
                    object_id: obj_id,
                    size: duck.file.size,
                });
            }
        }
    }

    let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);
    (io_driver, out)
}

pub(crate) fn register_mixed_partitions_with_runtime(
    store: &Arc<dyn ObjectStore>,
    partitions: &[ScandalPartition],
    runtime: &Arc<ScandalRuntime>,
    coalesce: Option<CoalesceConfig>,
) -> Vec<RegisteredMixedPartition> {
    let mut out = Vec::with_capacity(partitions.len());
    for part in partitions {
        match part {
            ScandalPartition::Vortex(entry) => {
                let obj_id = runtime.register_object_store_path(
                    Arc::clone(store),
                    entry.path.clone(),
                    entry.size,
                    128,
                    coalesce,
                );
                out.push(RegisteredMixedPartition::Vortex {
                    object_id: obj_id,
                    size: entry.size,
                });
            }
            ScandalPartition::Parquet(entry) => {
                let obj_id = runtime.register_object_store_path(
                    Arc::clone(store),
                    entry.path.clone(),
                    entry.size,
                    128,
                    coalesce,
                );
                out.push(RegisteredMixedPartition::Parquet {
                    object_id: obj_id,
                    size: entry.size,
                });
            }
            #[cfg(feature = "iceberg")]
            ScandalPartition::Iceberg(ice) => {
                let data_obj_id = runtime.register_object_store_path(
                    Arc::clone(store),
                    ice.data_file.path.clone(),
                    ice.data_file.size,
                    128,
                    coalesce,
                );
                let dv_object_id = ice.puffin_dv.as_ref().map(|dv| {
                    runtime.register_object_store_path(
                        Arc::clone(store),
                        dv.path.clone(),
                        dv.object_size,
                        128,
                        coalesce,
                    )
                });
                out.push(RegisteredMixedPartition::Iceberg {
                    entry: ice.clone(),
                    data_object_id: data_obj_id,
                    data_size: ice.data_file.size,
                    dv_object_id,
                });
            }
            #[cfg(feature = "orc")]
            ScandalPartition::Orc(entry) => {
                let obj_id = runtime.register_object_store_path(
                    Arc::clone(store),
                    entry.path.clone(),
                    entry.size,
                    128,
                    coalesce,
                );
                out.push(RegisteredMixedPartition::Orc {
                    object_id: obj_id,
                    size: entry.size,
                });
            }
            #[cfg(feature = "duckdb")]
            ScandalPartition::DuckDb(duck) => {
                let obj_id = runtime.register_object_store_path(
                    Arc::clone(store),
                    duck.file.path.clone(),
                    duck.file.size,
                    128,
                    coalesce,
                );
                out.push(RegisteredMixedPartition::DuckDb {
                    entry: duck.clone(),
                    object_id: obj_id,
                    size: duck.file.size,
                });
            }
        }
    }
    out
}

async fn resolve_entry_size(
    store: &Arc<dyn ObjectStore>,
    entry: ScandalObjectEntry,
) -> DFResult<ScandalObjectEntry> {
    if entry.size.is_some() {
        return Ok(entry);
    }
    let meta = store
        .head(&entry.path)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok(ScandalObjectEntry::with_size(entry.path, meta.size))
}

async fn resolve_partition_sizes(
    store: &Arc<dyn ObjectStore>,
    part: ScandalPartition,
) -> DFResult<ScandalPartition> {
    match part {
        ScandalPartition::Vortex(e) => Ok(ScandalPartition::Vortex(
            resolve_entry_size(store, e).await?,
        )),
        ScandalPartition::Parquet(e) => Ok(ScandalPartition::Parquet(
            resolve_entry_size(store, e).await?,
        )),
        #[cfg(feature = "iceberg")]
        ScandalPartition::Iceberg(mut ice) => {
            ice.data_file = resolve_entry_size(store, ice.data_file).await?;
            Ok(ScandalPartition::Iceberg(ice))
        }
        #[cfg(feature = "orc")]
        ScandalPartition::Orc(e) => Ok(ScandalPartition::Orc(resolve_entry_size(store, e).await?)),
        #[cfg(feature = "duckdb")]
        ScandalPartition::DuckDb(mut duck) => {
            duck.file = resolve_entry_size(store, duck.file).await?;
            Ok(ScandalPartition::DuckDb(duck))
        }
    }
}

async fn inspect_registered_partition(
    want_schema: bool,
    cache_metadata: bool,
    reg: &RegisteredMixedPartition,
    session: &VortexSession,
    io_cx: &mut IoCx<'_>,
    pump: &Arc<SharedIoPump>,
) -> DFResult<(Option<SchemaRef>, u64, Option<ScandalPartition>, bool)> {
    let _ = cache_metadata;
    match reg {
        RegisteredMixedPartition::Parquet { object_id, size } => {
            let loader = ParquetMetadataLoader::new(*object_id, size.unwrap_or(0));
            let meta = drive_with_pump(loader.load_footer(io_cx), pump)
                .await
                .map_err(vortex_to_df_err)?;
            let rows = (0..meta.num_row_groups())
                .map(|rg| u64::try_from(meta.row_group(rg).num_rows()).unwrap_or(0))
                .sum();
            let schema_opt = if want_schema {
                let sm = ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), session)
                    .map_err(vortex_to_df_err)?;
                Some(normalize_exposed_schema(sm.arrow_schema()))
            } else {
                None
            };
            Ok((schema_opt, rows, None, false))
        }
        RegisteredMixedPartition::Vortex { object_id, size } => {
            let builder = VortexPlanBuilder::new(session.clone(), *object_id);
            let (footer, _) = drive_with_pump(builder.open_sans_io(*size, io_cx), pump)
                .await
                .map_err(vortex_to_df_err)?;
            let rows = footer.layout().row_count();
            let schema_opt = if want_schema {
                let arrow_schema = session
                    .arrow()
                    .to_arrow_schema(footer.layout().dtype())
                    .map_err(vortex_to_df_err)?;
                Some(normalize_exposed_schema(&Arc::new(arrow_schema)))
            } else {
                None
            };
            Ok((schema_opt, rows, None, false))
        }
        #[cfg(feature = "iceberg")]
        RegisteredMixedPartition::Iceberg {
            entry,
            data_object_id,
            data_size,
            ..
        } => {
            let ice_has_deletes = entry.puffin_dv.is_some();
            if !want_schema {
                return Ok((None, entry.row_count, None, ice_has_deletes));
            }
            match entry.data_format {
                crate::iceberg::IcebergDataFormat::Parquet => {
                    let loader =
                        ParquetMetadataLoader::new(*data_object_id, data_size.unwrap_or(0));
                    let meta = drive_with_pump(loader.load_footer(io_cx), pump)
                        .await
                        .map_err(vortex_to_df_err)?;
                    let sm = ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), session)
                        .map_err(vortex_to_df_err)?;
                    Ok((
                        Some(normalize_exposed_schema(sm.arrow_schema())),
                        entry.row_count,
                        None,
                        ice_has_deletes,
                    ))
                }
                crate::iceberg::IcebergDataFormat::Vortex => {
                    let builder = VortexPlanBuilder::new(session.clone(), *data_object_id);
                    let (footer, _) =
                        drive_with_pump(builder.open_sans_io(*data_size, io_cx), pump)
                            .await
                            .map_err(vortex_to_df_err)?;
                    let arrow_schema = session
                        .arrow()
                        .to_arrow_schema(footer.layout().dtype())
                        .map_err(vortex_to_df_err)?;
                    Ok((
                        Some(normalize_exposed_schema(&Arc::new(arrow_schema))),
                        entry.row_count,
                        None,
                        ice_has_deletes,
                    ))
                }
            }
        }
        #[cfg(feature = "orc")]
        RegisteredMixedPartition::Orc { object_id, size } => {
            let (raw_schema, rows) = drive_with_pump(
                crate::orc::inspect_orc_stripe(*object_id, *size, io_cx),
                pump,
            )
            .await
            .map_err(vortex_to_df_err)?;
            let schema_opt = want_schema.then(|| normalize_exposed_schema(&raw_schema));
            Ok((schema_opt, rows, None, false))
        }
        #[cfg(feature = "duckdb")]
        RegisteredMixedPartition::DuckDb {
            entry,
            object_id,
            size,
        } => {
            let inspected = drive_with_pump(
                crate::duckdb::DuckDbFormatBridge::inspect_table(
                    *object_id,
                    *size,
                    &entry.table_name,
                    true,
                    session,
                    io_cx,
                ),
                pump,
            )
            .await
            .map_err(vortex_to_df_err)?;
            let schema_opt = want_schema.then(|| normalize_exposed_schema(&inspected.schema));
            let mut updated = entry.clone();
            updated.has_deletes = inspected.has_deletes;
            if cache_metadata {
                updated.cached = Some((inspected.table, inspected.meta_store));
            }
            Ok((
                schema_opt,
                inspected.live_rows,
                Some(ScandalPartition::DuckDb(updated)),
                inspected.has_deletes,
            ))
        }
    }
}

/// Drives a sans-IO `IoCx` open future via `pump`, running `pread` inline with zero async yield
/// when `pump` uses `LocalFileDriver` in `SharedRuntime` mode!
pub(crate) async fn drive_with_pump<F, T>(fut: F, pump: &Arc<SharedIoPump>) -> T
where
    F: Future<Output = T>,
{
    let mut pinned = std::pin::pin!(fut);
    poll_fn(|cx| {
        loop {
            if let Poll::Ready(out) = pinned.as_mut().poll(cx) {
                return Poll::Ready(out);
            }
            let prev_gets = pump.metrics().physical_gets;
            pump.kick();
            if pump.mode() == IoPumpMode::SharedRuntime
                && pump.io_driver().is_synchronous()
                && pump.metrics().physical_gets > prev_gets
            {
                continue;
            }
            return Poll::Pending;
        }
    })
    .await
}

/// Maps `VortexError` to `DataFusionError::External`.
pub(crate) fn vortex_to_df_err(err: VortexError) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

pub(crate) fn predicate_touches_struct_col(
    pred: &crate::expr::PushedPredicate,
    schema: &Schema,
) -> bool {
    pred.referenced_cols().iter().any(|fid| {
        schema
            .fields()
            .get(fid.0)
            .is_some_and(|f| matches!(f.data_type(), DataType::Struct(_)))
    })
}

async fn prefetch_vortex_zone_segments(
    footer: &Footer,
    object_id: ObjectId,
    scheduler: &Arc<IoScheduler>,
    session: &mut IoSession,
    scope: &IoScope,
) -> VortexResult<FxHashMap<u32, BufferHandle>> {
    let root = footer.layout();
    let num_fields = root.nslots().saturating_sub(1);
    let mut wanted_segs: Vec<(u32, ReadTarget)> = Vec::new();

    for idx in 0..num_fields {
        let Some(field_layout) = root.slot(idx + 1)? else {
            continue;
        };
        if field_layout.as_opt::<Zoned>().is_none() {
            continue;
        }
        let Some(stats_layout) = field_layout.slot(1)? else {
            continue;
        };
        for seg_id in stats_layout.segment_ids() {
            let raw_id = *seg_id;
            if wanted_segs.iter().any(|&(existing, _)| existing == raw_id) {
                continue;
            }
            let seg_idx = usize::try_from(raw_id).unwrap_or(usize::MAX);
            if let Some(spec) = footer.segment_map().get(seg_idx) {
                wanted_segs.push((
                    raw_id,
                    ReadTarget {
                        object: object_id,
                        read: ByteRead::Range {
                            offset: spec.offset,
                            len: spec.length,
                            alignment: spec.alignment,
                        },
                    },
                ));
            }
        }
    }

    if wanted_segs.is_empty() {
        return Ok(FxHashMap::default());
    }

    let mut builder = ReadBatchBuilder::with_capacity(wanted_segs.len());
    for &(_, target) in &wanted_segs {
        let _ = builder.add_fetch(target);
    }
    let batch = session.submit_batch(builder, Priority::Pioneer);
    scheduler.flush(session, Some(scope));

    let handles = poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(res) => Poll::Ready(res),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    })
    .await
    .map_err(|e| vortex_err!("{e}"))?;

    let mut out = FxHashMap::default();
    for ((seg_id, _), handle) in wanted_segs.into_iter().zip(handles) {
        out.insert(seg_id, handle);
    }
    Ok(out)
}

fn normalize_exposed_schema(schema: &SchemaRef) -> SchemaRef {
    let mut changed = false;
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => {
                changed = true;
                Arc::new(f.as_ref().clone().with_data_type(DataType::Utf8View))
            }
            DataType::Binary | DataType::LargeBinary => {
                changed = true;
                Arc::new(f.as_ref().clone().with_data_type(DataType::BinaryView))
            }
            _ => Arc::clone(f),
        })
        .collect();
    if changed {
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    } else {
        Arc::clone(schema)
    }
}

/// Builds DataFusion [`Statistics`] with uncompressed Arrow primitive byte widths and exact
/// file-level integer/date `[min, max]` + `null_count = 0` bounds (matching DataFusion's
/// `ListingTable` / `DataSourceExec` cardinality & `JoinSelection` contract).
pub(crate) fn build_schema_statistics(
    schema: &Schema,
    projection: Option<&[usize]>,
    total_rows: u64,
    file_int_bounds: &FxHashMap<FieldId, (i64, i64)>,
    has_deletes: bool,
    is_inexact: bool,
) -> Statistics {
    let rows_usize = usize::try_from(total_rows).unwrap_or(usize::MAX);
    let fixed_row_width: Option<usize> = schema.fields().iter().try_fold(0usize, |acc, f| {
        f.data_type().primitive_width().map(|w| acc + w)
    });
    let total_byte_size = match fixed_row_width {
        Some(w) => Precision::Exact(rows_usize.saturating_mul(w)),
        None => Precision::Absent,
    };

    let mut col_stats = Vec::with_capacity(schema.fields().len());
    for (slot, field) in schema.fields().iter().enumerate() {
        let tbl_idx = projection
            .and_then(|p| p.get(slot).copied())
            .unwrap_or(slot);
        if !has_deletes
            && let Some(&(lo, hi)) = file_int_bounds.get(&FieldId(tbl_idx))
            && let (Some(lo_sv), Some(hi_sv)) = (
                i64_to_df_scalar(lo, field.data_type()),
                i64_to_df_scalar(hi, field.data_type()),
            )
        {
            col_stats.push(ColumnStatistics {
                null_count: Precision::Exact(0),
                max_value: Precision::Exact(hi_sv),
                min_value: Precision::Exact(lo_sv),
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            });
        } else {
            col_stats.push(ColumnStatistics::new_unknown());
        }
    }

    let mut stats = Statistics {
        num_rows: Precision::Exact(rows_usize),
        total_byte_size,
        column_statistics: col_stats,
    };
    if is_inexact {
        stats = stats.to_inexact();
    }
    stats
}

fn i64_to_df_scalar(val: i64, dt: &DataType) -> Option<ScalarValue> {
    match dt {
        DataType::Int8 => i8::try_from(val).ok().map(|v| ScalarValue::Int8(Some(v))),
        DataType::Int16 => i16::try_from(val).ok().map(|v| ScalarValue::Int16(Some(v))),
        DataType::Int32 => i32::try_from(val).ok().map(|v| ScalarValue::Int32(Some(v))),
        DataType::Date32 => i32::try_from(val)
            .ok()
            .map(|v| ScalarValue::Date32(Some(v))),
        DataType::Int64 => Some(ScalarValue::Int64(Some(val))),
        DataType::Date64 => Some(ScalarValue::Date64(Some(val))),
        DataType::UInt8 => u8::try_from(val).ok().map(|v| ScalarValue::UInt8(Some(v))),
        DataType::UInt16 => u16::try_from(val)
            .ok()
            .map(|v| ScalarValue::UInt16(Some(v))),
        DataType::UInt32 => u32::try_from(val)
            .ok()
            .map(|v| ScalarValue::UInt32(Some(v))),
        _ => None,
    }
}

/// Extracts exact non-null integer `[min, max]` bounds per column across all cached file footers
/// (used internally to elide 100%-tautological runtime `DynamicFilter` bounds without altering
/// DataFusion's join selection statistics).
fn extract_file_int_bounds(
    schema: &Schema,
    cached_files: &[CachedFileMetadata],
) -> Arc<FxHashMap<FieldId, (i64, i64)>> {
    let mut out = FxHashMap::default();
    if cached_files.is_empty() || schema.fields().is_empty() {
        return Arc::new(out);
    }

    for (col_idx, field) in schema.fields().iter().enumerate() {
        let mut min_val: Option<i64> = None;
        let mut max_val: Option<i64> = None;
        let mut null_sum: u64 = 0;
        let mut all_valid = true;

        for cached in cached_files {
            match cached {
                CachedFileMetadata::Parquet {
                    metadata,
                    schema_map,
                } => {
                    let Some(leaf_r) = schema_map.leaf_range(FieldId(col_idx)) else {
                        all_valid = false;
                        break;
                    };
                    if leaf_r.len() != 1 || metadata.num_row_groups() == 0 {
                        all_valid = false;
                        break;
                    }
                    let leaf_idx = leaf_r.start;
                    for rg_idx in 0..metadata.num_row_groups() {
                        let col_meta = metadata.row_group(rg_idx).column(leaf_idx);
                        let Some(st) = col_meta.statistics() else {
                            all_valid = false;
                            break;
                        };
                        if st.is_min_max_deprecated() {
                            all_valid = false;
                            break;
                        }
                        if let Some(nc) = st.null_count_opt() {
                            null_sum = null_sum.saturating_add(nc);
                        } else if field.is_nullable() {
                            all_valid = false;
                            break;
                        }
                        let Some((lo, hi)) = parquet_stat_to_i64(st, field.data_type()) else {
                            all_valid = false;
                            break;
                        };
                        min_val = Some(min_val.map_or(lo, |cur| cur.min(lo)));
                        max_val = Some(max_val.map_or(hi, |cur| cur.max(hi)));
                    }
                }
                CachedFileMetadata::Vortex { footer, .. } => {
                    let Some(fs) = footer.statistics() else {
                        all_valid = false;
                        break;
                    };
                    let agg_opt = if let Some(sf) = footer.layout().dtype().as_struct_fields_opt() {
                        sf.field_name(col_idx)
                            .and_then(|n| fs.get_by_path(&FieldPath::from_name(n.clone())))
                    } else if col_idx == 0 {
                        fs.get_by_path(&FieldPath::root())
                    } else {
                        None
                    };
                    let Some((agg_st, _)) = agg_opt else {
                        all_valid = false;
                        break;
                    };
                    if field.is_nullable() {
                        if let Some(nc_fn) = Stat::NullCount.aggregate_fn()
                            && let VxPrecision::Exact(s) = agg_st.get(&nc_fn)
                            && let Some(nc) = vx_scalar_u64(&s)
                        {
                            null_sum = null_sum.saturating_add(nc);
                        } else {
                            all_valid = false;
                            break;
                        }
                    }
                    let lo_opt = Stat::Min.aggregate_fn().and_then(|f| match agg_st.get(&f) {
                        VxPrecision::Exact(s) | VxPrecision::Inexact(s) => {
                            vx_scalar_to_i64(&s, field.data_type())
                        }
                        VxPrecision::Absent => None,
                    });
                    let hi_opt = Stat::Max.aggregate_fn().and_then(|f| match agg_st.get(&f) {
                        VxPrecision::Exact(s) | VxPrecision::Inexact(s) => {
                            vx_scalar_to_i64(&s, field.data_type())
                        }
                        VxPrecision::Absent => None,
                    });
                    let (Some(lo), Some(hi)) = (lo_opt, hi_opt) else {
                        all_valid = false;
                        break;
                    };
                    min_val = Some(min_val.map_or(lo, |cur| cur.min(lo)));
                    max_val = Some(max_val.map_or(hi, |cur| cur.max(hi)));
                }
                #[cfg(feature = "duckdb")]
                CachedFileMetadata::DuckDb {
                    table,
                    meta_store,
                    has_deletes,
                } => {
                    if *has_deletes {
                        all_valid = false;
                        break;
                    }
                    let Some((lo, hi, nc)) =
                        crate::duckdb::DuckDbFormatBridge::extract_col_int_bounds(
                            table,
                            meta_store,
                            col_idx,
                            field.data_type(),
                            vx_scalar_to_i64,
                        )
                    else {
                        all_valid = false;
                        break;
                    };
                    null_sum = null_sum.saturating_add(nc);
                    min_val = Some(min_val.map_or(lo, |cur| cur.min(lo)));
                    max_val = Some(max_val.map_or(hi, |cur| cur.max(hi)));
                }
            }
        }

        if all_valid
            && null_sum == 0
            && let (Some(lo), Some(hi)) = (min_val, max_val)
        {
            out.insert(FieldId(col_idx), (lo, hi));
        }
    }

    Arc::new(out)
}

fn parquet_stat_to_i64(st: &ParquetColStats, dt: &DataType) -> Option<(i64, i64)> {
    match (st, dt) {
        (
            ParquetColStats::Int32(s),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Date32
            | DataType::UInt8
            | DataType::UInt16,
        ) => Some((i64::from(*s.min_opt()?), i64::from(*s.max_opt()?))),
        (ParquetColStats::Int32(s), DataType::UInt32) => {
            let lo = u32::from_ne_bytes(s.min_opt()?.to_ne_bytes());
            let hi = u32::from_ne_bytes(s.max_opt()?.to_ne_bytes());
            Some((i64::from(lo), i64::from(hi)))
        }
        (ParquetColStats::Int64(s), DataType::Int64 | DataType::Date64) => {
            Some((*s.min_opt()?, *s.max_opt()?))
        }
        _ => None,
    }
}

fn vx_scalar_u64(s: &Scalar) -> Option<u64> {
    match s.as_primitive_opt()?.pvalue()? {
        PValue::U8(v) => Some(u64::from(v)),
        PValue::U16(v) => Some(u64::from(v)),
        PValue::U32(v) => Some(u64::from(v)),
        PValue::U64(v) => Some(v),
        PValue::I8(v) => u64::try_from(v).ok(),
        PValue::I16(v) => u64::try_from(v).ok(),
        PValue::I32(v) => u64::try_from(v).ok(),
        PValue::I64(v) => u64::try_from(v).ok(),
        _ => None,
    }
}

fn vx_scalar_to_i64(s: &Scalar, dt: &DataType) -> Option<i64> {
    let storage = s.as_extension_opt().map(|ext| ext.to_storage_scalar());
    let base = storage.as_ref().unwrap_or(s);
    let pv = base.as_primitive_opt()?.pvalue()?;
    match (pv, dt) {
        (PValue::I8(v), DataType::Int8) => Some(i64::from(v)),
        (PValue::I16(v), DataType::Int16) => Some(i64::from(v)),
        (PValue::I32(v), DataType::Int32 | DataType::Date32) => Some(i64::from(v)),
        (PValue::I64(v), DataType::Int64 | DataType::Date64) => Some(v),
        (PValue::U8(v), DataType::UInt8) => Some(i64::from(v)),
        (PValue::U16(v), DataType::UInt16) => Some(i64::from(v)),
        (PValue::U32(v), DataType::UInt32) => Some(i64::from(v)),
        (PValue::U64(v), DataType::UInt64) => i64::try_from(v).ok(),
        _ => None,
    }
}
