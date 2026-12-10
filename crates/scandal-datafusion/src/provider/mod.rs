//! DataFusion 56 [`TableProvider`] implementation (`ScandalTableProvider`) for Vortex and Parquet.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use arrow_schema::{Schema, SchemaRef};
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
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use rustc_hash::FxHashMap;
use scandal::budget::SegmentBudget;
use scandal::compile::{EvidenceEvaluator, ZoneStats};
use scandal::host::SharedIoPump;
use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity};
use scandal::plan::{FieldId, IoCx, SortOrder};
use scandal::{ScanKvCache, ScanRuntime};
use scandal_parquet::{ParquetMetadataLoader, ParquetSchemaMap};
use scandal_vortex::VortexPlanBuilder;
use vortex::VortexSessionDefault;
use vortex_array::buffer::BufferHandle;
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;
use vortex_file::Footer;
use vortex_session::VortexSession;

use crate::exec::ScandalExec;
use crate::expr::{TranslatedFilter, translate_logical_expr};

// Per-zone Vortex statistics extracted from a `ZonedLayout` auxiliary stats segment.

mod builder;
use builder::*;

pub use builder::{collect_vortex_zone_segment_ids, prefetch_vortex_cached_metadata, prefetch_vortex_segments_batch};
pub(crate) use builder::{
    RegisteredMixedPartition, build_schema_statistics, drive_with_pump,
    predicate_touches_struct_col, register_mixed_partitions,
    register_mixed_partitions_with_runtime, register_storage_objects,
    register_storage_objects_with_runtime, vortex_to_df_err,
};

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
    /// True if physical rows inside this zone are proven sorted ascending (`IsSorted` or `IsStrictSorted`).
    pub is_sorted_asc: bool,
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
impl CachedFileMetadata {
    /// Constructs a cached Vortex entry with an empty `zone_segments` map so callers can
    /// incrementally prefetch only the `FileStats` and zone-map segments needed by a query.
    pub fn empty_vortex(footer: vortex_file::Footer) -> Self {
        Self::vortex_with_zones(footer, Arc::new(FxHashMap::default()))
    }

    pub fn vortex_with_zones(
        footer: vortex_file::Footer,
        zone_segments: Arc<FxHashMap<u32, vortex_array::buffer::BufferHandle>>,
    ) -> Self {
        Self::Vortex {
            footer,
            zone_segments,
            decoded_zone_bounds: Arc::new(parking_lot::RwLock::new(FxHashMap::default())),
            decoded_zone_stats: Arc::new(scandal_vortex::DecodedZoneStatsCache::new()),
        }
    }
}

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

/// Constructs a versioned [`ObjectIdentity`] from an `object_store` [`ObjectMeta`].
///
/// Prefers `e_tag` and/or `version` when present, falling back to `last_modified` + `size` so
/// immutable/versioned objects carry a deterministic version token for `ScanKvCache`.
#[must_use]
pub(crate) fn object_identity_from_meta(meta: &ObjectMeta) -> ObjectIdentity {
    let etag = meta.e_tag.as_deref().filter(|s| !s.is_empty());
    let ver = meta.version.as_deref().filter(|s| !s.is_empty());
    let token = match (etag, ver) {
        (Some(e), Some(v)) => format!("etag:{e}:ver:{v}:sz:{}", meta.size),
        (Some(e), None) => format!("etag:{e}:sz:{}", meta.size),
        (None, Some(v)) => format!("ver:{v}:sz:{}", meta.size),
        (None, None) => format!(
            "lm:{}:{}:sz:{}",
            meta.last_modified.timestamp(),
            meta.last_modified.timestamp_subsec_nanos(),
            meta.size
        ),
    };
    ObjectIdentity::versioned(meta.location.as_ref(), token)
}

/// Constructs a versioned [`ObjectIdentity`] from a local filesystem [`std::fs::Metadata`].
///
/// Falls back to an unversioned [`ObjectIdentity::named`] (fail-closed under `CostBenefitPolicy`)
/// if the platform filesystem does not report `modified()` timestamps.
#[must_use]
pub(crate) fn object_identity_from_local_metadata(
    path: &Path,
    meta: &std::fs::Metadata,
) -> ObjectIdentity {
    let loc = path.to_string_lossy();
    let len = meta.len();
    match meta.modified() {
        Ok(mtime) => {
            let token = match mtime.duration_since(UNIX_EPOCH) {
                Ok(d) => format!("mtime:{}:{}:len:{len}", d.as_secs(), d.subsec_nanos()),
                Err(pre) => {
                    let d = pre.duration();
                    format!("mtime:-{}:{}:len:{len}", d.as_secs(), d.subsec_nanos())
                }
            };
            ObjectIdentity::versioned(loc.as_ref(), token)
        }
        Err(_) => ObjectIdentity::named(loc.as_ref()),
    }
}

/// Inspects `std::fs::metadata(path)` to build a versioned [`ObjectIdentity`] for a local file,
/// falling back to [`ObjectIdentity::named`] if metadata lookup fails.
#[must_use]
pub(crate) fn local_file_object_identity(path: &Path) -> ObjectIdentity {
    match std::fs::metadata(path) {
        Ok(meta) => object_identity_from_local_metadata(path, &meta),
        Err(_) => ObjectIdentity::named(path.to_string_lossy().as_ref()),
    }
}

/// Object-store entry `(path, optional known byte size, optional version token)` registered with
/// [`ScandalTableProvider`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScandalObjectEntry {
    /// Object path inside the backing `ObjectStore`.
    pub path: ObjectPath,
    /// Optional known object byte size (avoids a `HEAD` round-trip on Parquet open and turns
    /// Vortex `Suffix` tail reads into exact `Range` reads).
    pub size: Option<u64>,
    /// Optional generation / version token (e.g. `e_tag` or `last_modified + size` from
    /// [`ObjectMeta`]) enabling fail-closed [`ScanKvCache`] reuse.
    pub version: Option<Arc<str>>,
}

impl ScandalObjectEntry {
    /// Creates an entry with an unknown size (discovered via `head` for Parquet or `Suffix` for Vortex).
    #[must_use]
    pub fn new(path: impl Into<ObjectPath>) -> Self {
        Self {
            path: path.into(),
            size: None,
            version: None,
        }
    }

    /// Creates an entry with a known byte size.
    #[must_use]
    pub fn with_size(path: impl Into<ObjectPath>, size: u64) -> Self {
        Self {
            path: path.into(),
            size: Some(size),
            version: None,
        }
    }

    /// Attaches an explicit object version token (e.g. `ETag` or generation ID) for KV caching.
    #[must_use]
    pub fn with_version(mut self, version: impl Into<Arc<str>>) -> Self {
        self.version = Some(version.into());
        self
    }

    /// Constructs a [`ScandalObjectEntry`] capturing both `size` and version token from [`ObjectMeta`].
    #[must_use]
    pub fn from_object_meta(meta: &ObjectMeta) -> Self {
        let id = object_identity_from_meta(meta);
        Self {
            path: meta.location.clone(),
            size: Some(meta.size),
            version: id.version,
        }
    }

    /// Converts this entry into a core [`ObjectIdentity`] (versioned when `self.version` is
    /// populated, or unversioned fail-closed [`ObjectIdentity::named`] otherwise).
    #[must_use]
    pub fn object_identity(&self) -> ObjectIdentity {
        match self.version.as_ref().filter(|v| !v.is_empty()) {
            Some(ver) => ObjectIdentity::versioned(self.path.as_ref(), Arc::clone(ver)),
            None => ObjectIdentity::named(self.path.as_ref()),
        }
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
/// Pre-opened local file handle and byte length for zero-syscall `LocalFileDriver` registration.
#[derive(Clone, Debug)]
pub struct LocalFileEntry {
    /// Filesystem path.
    pub path: PathBuf,
    /// File length in bytes.
    pub len: u64,
    /// Pre-opened read-only file handle.
    pub file: Arc<std::fs::File>,
}

#[derive(Clone, Debug)]
pub enum ScandalStorage {
    /// Local filesystem files served via zero-Tokio-hop `pread` (`LocalFileDriver`).
    LocalFiles {
        /// Ordered pre-opened file entries comprising the table.
        files: Arc<[LocalFileEntry]>,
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
    /// by default, matching DataFusion's `FileMetadataCache` and `CachedVortexMetadata`).
    pub cache_metadata: bool,
    /// Declared physical sort order `(column_name, SortOrder)` for sorted tables (enables
    /// `SortedProbeJoinRule` semi/anti-join pushdown).
    pub sort_order: Vec<(String, SortOrder)>,
    /// Maximum concurrent `Plan::Lazy` footer expansions when scanning lazy small-file tables (`32` default).
    pub lazy_footer_concurrency: usize,
    /// Optional shared process-wide [`ScanRuntime`] coordinating `SegmentBudget`, `IoScheduler`,
    /// `S3FifoCache`, and `SharedIoPump` across concurrent scans and DataFusion `MemoryPool`s.
    pub runtime: Option<Arc<ScanRuntime>>,
    /// Target table name inside `.duckdb` files when scanning [`ScandalFormat::DuckDb`].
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
    /// (`RuntimeBloomFilterPushdown` / `EvidenceSource::eval_index`).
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
    /// shared [`ScanRuntime`]'s `SegmentBudget`).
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
        let mut files = Vec::new();
        let mut total_bytes = 0_u64;
        for (path, len) in paths {
            let file = std::fs::File::open(&path).map_err(DataFusionError::IoError)?;
            total_bytes = total_bytes.saturating_add(len);
            files.push(LocalFileEntry {
                path,
                len,
                file: Arc::new(file),
            });
        }
        if files.is_empty() {
            return Err(DataFusionError::Plan(
                "ScandalTableProvider::try_from_lazy_local_paths requires at least one file"
                    .to_string(),
            ));
        }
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
            let file = std::fs::File::open(&p).map_err(DataFusionError::IoError)?;
            let meta = file.metadata().map_err(DataFusionError::IoError)?;
            let len = meta.len();
            total_bytes = total_bytes.saturating_add(len);
            files.push(LocalFileEntry {
                path: p,
                len,
                file: Arc::new(file),
            });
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
            async move { resolve_entry_size(&st, entry).await }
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
                entries.push(ScandalObjectEntry::from_object_meta(&meta));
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
            let scheduler = Arc::new(IoScheduler::new(
                config.io_limits.unwrap_or_default(),
                config.build_budget(),
            ));
            let (io_driver, reg_parts) =
                register_mixed_partitions(&store, &resolved_parts, &scheduler, coalesce);
            let pump = SharedIoPump::new(Arc::clone(&scheduler), io_driver);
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

    /// Attaches a shared [`ScanRuntime`] to this table provider.
    #[must_use]
    pub fn with_runtime(mut self, runtime: Arc<ScanRuntime>) -> Self {
        self.config = self.config.with_runtime(runtime);
        self
    }

    /// Returns the attached shared [`ScanRuntime`], if configured.
    #[must_use]
    pub const fn runtime(&self) -> Option<&Arc<ScanRuntime>> {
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
            let scheduler = Arc::new(IoScheduler::new(
                config.io_limits.unwrap_or_default(),
                config.build_budget(),
            ));
            let (io_driver, obj_specs) = register_storage_objects(&storage, &scheduler, coalesce)
                .map_err(vortex_to_df_err)?;
            let pump = SharedIoPump::new(Arc::clone(&scheduler), io_driver);
            (scheduler, pump, obj_specs, None)
        };
        let cache_meta = config.cache_metadata;
        let _ = is_cloud;

        let inspect_futs =
            obj_specs
                .iter()
                .enumerate()
                .map(|(idx, &(obj_id, file_len, ref obj_ident))| {
                    let sched = Arc::clone(&scheduler);
                    let pmp = Arc::clone(&pump);
                    let sess = session.clone();
                    let obj_ident = obj_ident.clone();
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
                                let base_meta =
                                    drive_with_pump(loader.load_footer(&mut io_cx), &pmp)
                                        .await
                                        .map_err(vortex_to_df_err)?;
                                let rows = (0..base_meta.num_row_groups())
                                    .map(|rg| {
                                        u64::try_from(base_meta.row_group(rg).num_rows())
                                            .unwrap_or(0)
                                    })
                                    .sum::<u64>();

                                let final_meta = if cache_meta && base_meta.num_row_groups() > 0 {
                                    let all_rgs: Vec<usize> =
                                        (0..base_meta.num_row_groups()).collect();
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
                                let builder = VortexPlanBuilder::new(sess.clone(), obj_id)
                                    .with_object_identity(obj_ident);
                                let (footer, _) = drive_with_pump(
                                    builder.open_sans_io(file_len, &mut io_cx),
                                    &pmp,
                                )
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
                                        decoded_zone_bounds: Arc::new(RwLock::new(
                                            FxHashMap::default(),
                                        )),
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
                                "Use ScandalTableProvider::try_from_mixed for Mixed tables"
                                    .to_string(),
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
/// `Arc<dyn HostIoDriver>` and `(ObjectId, Option<u64>, ObjectIdentity)` list.
pub(crate) type RegisteredObjectSpec = (ObjectId, Option<u64>, ObjectIdentity);

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::io::Write as _;
    use std::num::NonZeroU32;
    use std::sync::Arc;

    use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use datafusion::catalog::TableProvider as _;
    use datafusion::common::arrow::temporal_conversions::timestamp_ns_to_datetime;
    use datafusion::common::{DataFusionError, ScalarValue};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::{
        ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        Volatility,
    };
    use datafusion::physical_plan::{ExecutionPlan, collect};
    use datafusion::prelude::SessionContext;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, PutPayload};
    use parquet::arrow::ArrowWriter;
    use scandal::cache::{MemoryKvCache, PlanCacheIdentity, ScanKvCache};
    use scandal::plan::Plan;
    use tempfile::NamedTempFile;
    use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray, VariantArray};
    use vortex_array::dtype::{DType, FieldNames};
    use vortex_array::validity::Validity;
    use vortex_array::IntoArray;
    use vortex_buffer::ByteBufferMut;
    use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
    use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, default_zone_maps};
    use vortex_parquet_variant::ParquetVariant;

    use super::{
        ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
        default_scandal_session, local_file_object_identity, object_identity_from_local_metadata,
        object_identity_from_meta,
    };
    use crate::agg_exec::ScandalAggExec;
    use crate::exec::ScandalExec;
    use crate::group_by_exec::ScandalGroupByExec;
    use crate::optimizer::SessionStateBuilderExt;
    use crate::rules::{ScandalProbeHydrateExec, register_scandal_new_rules};

    fn collect_cache_identities(plan: &Arc<Plan>, out: &mut Vec<PlanCacheIdentity>) {
        if let Some(id) = plan.cache_identity() {
            out.push(id);
            return;
        }
        if let Plan::Concat { children, .. } = plan.as_ref() {
            for child in children {
                collect_cache_identities(child, out);
            }
        }
    }

    #[test]
    fn object_identity_from_meta_and_local_metadata_carry_version_tokens()
    -> Result<(), Box<dyn std::error::Error>> {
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
        let id_a = object_identity_from_meta(&meta_etag_a);
        let id_b = object_identity_from_meta(&meta_etag_b);
        assert!(id_a.version.as_ref().is_some_and(|v| !v.is_empty()));
        assert_ne!(id_a, id_b);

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
        assert!(id_lm_a.version.as_ref().is_some_and(|v| !v.is_empty()));
        assert_ne!(id_lm_a, id_lm_b);
        assert_ne!(id_lm_a, id_lm_size);

        let unversioned_entry = ScandalObjectEntry::with_size(location, 4096);
        assert!(
            unversioned_entry.object_identity().version.is_none(),
            "entries without ObjectMeta or explicit version must fail closed (version: None)"
        );

        let mut tmp = NamedTempFile::new()?;
        tmp.write_all(b"initial-bytes")?;
        tmp.flush()?;
        let fs_meta_1 = std::fs::metadata(tmp.path())?;
        let local_id_1 = object_identity_from_local_metadata(tmp.path(), &fs_meta_1);
        assert!(local_id_1.version.as_ref().is_some_and(|v| !v.is_empty()));
        assert_eq!(local_id_1, local_file_object_identity(tmp.path()));

        tmp.write_all(b"-appended-bytes")?;
        tmp.flush()?;
        let fs_meta_2 = std::fs::metadata(tmp.path())?;
        let local_id_2 = object_identity_from_local_metadata(tmp.path(), &fs_meta_2);
        assert_ne!(local_id_1, local_id_2);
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

        let (lowered_plan, _, _, _, _, _) =
            scandal_exec.open_plan_with_zone_cols(&[], false).await?;
        let mut ids = Vec::new();
        collect_cache_identities(&lowered_plan, &mut ids);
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

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct SqlTryVariantGetUdf {
        signature: Signature,
    }

    impl ScalarUDFImpl for SqlTryVariantGetUdf {
        fn name(&self) -> &str {
            "try_variant_get"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
            Ok(DataType::Utf8)
        }

        fn return_field_from_args(
            &self,
            args: ReturnFieldArgs<'_>,
        ) -> datafusion::common::Result<Arc<Field>> {
            let dt = match args.scalar_arguments.get(2).and_then(|s| *s) {
                Some(ScalarValue::Utf8(Some(s))) if s.eq_ignore_ascii_case("BIGINT") => {
                    DataType::Int64
                }
                _ => DataType::Utf8,
            };
            Ok(Arc::new(Field::new("try_variant_get", dt, true)))
        }

        fn invoke_with_args(
            &self,
            _args: ScalarFunctionArgs,
        ) -> datafusion::common::Result<ColumnarValue> {
            Err(DataFusionError::Internal(
                "try_variant_get should have been pushed down into Scandal/Vortex".to_string(),
            ))
        }
    }

    fn plan_contains<T: 'static>(plan: &Arc<dyn ExecutionPlan>) -> bool {
        if (plan.as_ref() as &dyn Any).is::<T>() {
            return true;
        }
        plan.children().iter().any(|c| plan_contains::<T>(c))
    }

    fn find_plan<'a, T: 'static>(plan: &'a Arc<dyn ExecutionPlan>) -> Option<&'a T> {
        if let Some(found) = (plan.as_ref() as &dyn Any).downcast_ref::<T>() {
            return Some(found);
        }
        for child in plan.children() {
            if let Some(found) = find_plan::<T>(child) {
                return Some(found);
            }
        }
        None
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn vortex_file_stats_zoned_v2_and_variant_e2e_queries()
    -> Result<(), Box<dyn std::error::Error>> {
        let session = default_scandal_session();
        let n = 16usize;

        // Parquet Variant metadata dictionary containing `["lat", "svc"]` + empty object `value`
        // (all field values are shredded in `typed_value`).
        let meta_bytes: &[u8] = &[
            0x11_u8, 0x02, 0x00, 0x03, 0x06, b'l', b'a', b't', b's', b'v', b'c',
        ];
        let metadata = VarBinViewArray::from_iter_bin(vec![meta_bytes; n]).into_array();
        let value = VarBinViewArray::from_iter_bin(vec![&[0x02_u8, 0x00, 0x00][..]; n]).into_array();
        let core = ParquetVariant::try_new(Validity::NonNullable, metadata, Some(value), None)?
            .into_array();
        let svc_vals: Vec<&str> = (0..n)
            .map(|i| if i < 6 { "auth" } else { "billing" })
            .collect();
        let lat_vals: Vec<Option<i64>> = (0..n)
            .map(|i| Some(i64::try_from(i).unwrap_or(0) * 10))
            .collect();
        let shredded = StructArray::try_new(
            FieldNames::from(["svc", "lat"]),
            vec![
                VarBinViewArray::from_iter_str(svc_vals).into_array(),
                PrimitiveArray::from_option_iter(lat_vals).into_array(),
            ],
            n,
            Validity::AllValid,
        )?
        .into_array();
        let variant_col = VariantArray::try_new(core, Some(shredded))?.into_array();

        let mk_i64 = |base: i64| {
            PrimitiveArray::from_iter((0..n).map(|i| base + i64::try_from(i).unwrap_or(0)))
                .into_array()
        };
        let table = StructArray::from_fields(&[
            ("ts", mk_i64(1000)),
            ("data", variant_col),
            ("p0", mk_i64(10)),
            ("p1", mk_i64(20)),
            ("p2", mk_i64(30)),
            ("p3", mk_i64(40)),
            ("p4", mk_i64(50)),
        ])?
        .into_array();

        // Write a Vortex file with root `FileStatsLayout`, multi-zone-map `ZonedV2` (zone_len=4 + 16),
        // and complete shredded `VariantLayout`.
        let two_zone_maps = |dtype: &DType| {
            let fine = NonZeroU32::new(4).map_or(NonZeroU32::MIN, |z| z);
            let whole = NonZeroU32::new(16).map_or(NonZeroU32::MIN, |z| z);
            let mut zms = default_zone_maps(dtype, fine);
            zms.extend(default_zone_maps(dtype, whole));
            zms
        };
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_zoned(ZonedLayoutOptions::default().override_type_zone_maps_with(two_zone_maps))
            .build();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .exclude_legacy_statistics()
            .with_file_stats_layout()
            .with_strategy(strategy)
            .write(&mut buf, table.to_array_stream())
            .await?;
        let vx_bytes = buf.freeze();

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let obj_path = ObjectPath::from("agent_logs_v2.vortex");
        let file_len = u64::try_from(vx_bytes.len())?;
        store
            .put(&obj_path, PutPayload::from_bytes(Bytes::from(vx_bytes.to_vec())))
            .await?;

        let provider = ScandalTableProvider::try_from_object_store(
            ScandalFormat::Vortex,
            Arc::clone(&store),
            [ScandalObjectEntry::with_size(obj_path, file_len)],
            ScandalTableConfig::new(),
        )
        .await?;

        let state = register_scandal_new_rules(
            SessionStateBuilder::new()
                .with_default_features()
                .with_scandal_optimizer_rules(),
        )
        .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_udf(ScalarUDF::from(SqlTryVariantGetUdf {
            signature: Signature::any(3, Volatility::Immutable),
        }));
        ctx.register_table("t", Arc::new(provider))?;

        // 1. Filtered scan with `try_variant_get` pushed down cleanly into Scandal/Vortex (UDF never invoked!).
        let df1 = ctx
            .sql(
                "SELECT ts FROM t \
                 WHERE try_variant_get(data, '$.svc', 'VARCHAR') = 'billing' \
                   AND try_variant_get(data, '$.lat', 'BIGINT') >= 120 \
                 ORDER BY ts",
            )
            .await?;
        let batches1 = df1.collect().await?;
        let mut got_ts = Vec::new();
        for b in &batches1 {
            let arr = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?;
            for i in 0..arr.len() {
                got_ts.push(arr.value(i));
            }
        }
        assert_eq!(got_ts, vec![1012, 1013, 1014, 1015]);

        // 2. Ungrouped aggregates over shredded `try_variant_get`: `ScandalAggExec` folds in 0 leaf I/O via `VortexFileStatsSource`!
        let plan2 = ctx
            .sql(
                "SELECT COUNT(*), \
                        MIN(try_variant_get(data, '$.lat', 'BIGINT')), \
                        MAX(try_variant_get(data, '$.lat', 'BIGINT')), \
                        COUNT(try_variant_get(data, '$.lat', 'BIGINT')) \
                 FROM t",
            )
            .await?
            .create_physical_plan()
            .await?;
        assert!(
            plan_contains::<ScandalAggExec>(&plan2),
            "Expected AggregatePushdownRule to rewrite ungrouped VariantGet aggregates into ScandalAggExec: {plan2:?}"
        );
        let batches2 = collect(Arc::clone(&plan2), ctx.task_ctx()).await?;
        assert_eq!(batches2.len(), 1);
        let b2 = &batches2[0];
        let v = |col: usize| -> Result<i64, Box<dyn std::error::Error>> {
            Ok(b2
                .column(col)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?
                .value(0))
        };
        assert_eq!(v(0)?, 16);
        assert_eq!(v(1)?, 0);
        assert_eq!(v(2)?, 150);
        assert_eq!(v(3)?, 16);
        let agg_exec =
            find_plan::<ScandalAggExec>(&plan2).ok_or("expected ScandalAggExec in plan")?;
        let agg_tel = agg_exec.telemetry();
        assert!(
            agg_tel.zones_folded_zero_io > 0 && agg_tel.zones_scanned_fallback == 0,
            "Expected 0-leaf-I/O FileStats folding in ScandalAggExec, got {agg_tel:?}"
        );

        // 3. Grouped aggregate over shredded `try_variant_get`: `ScandalGroupByExec`!
        let plan3 = ctx
            .sql(
                "SELECT try_variant_get(data, '$.svc', 'VARCHAR') AS svc, COUNT(*) AS cnt \
                 FROM t GROUP BY 1 ORDER BY 1",
            )
            .await?
            .create_physical_plan()
            .await?;
        assert!(
            plan_contains::<ScandalGroupByExec>(&plan3),
            "Expected AggregatePushdownRule to rewrite VariantGet GROUP BY into ScandalGroupByExec: {plan3:?}"
        );
        let batches3 = collect(plan3, ctx.task_ctx()).await?;
        let mut groups = Vec::new();
        for b in &batches3 {
            let s_arr = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("expected StringArray")?;
            let c_arr = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?;
            for i in 0..b.num_rows() {
                groups.push((s_arr.value(i).to_string(), c_arr.value(i)));
            }
        }
        assert_eq!(
            groups,
            vec![("auth".to_string(), 6), ("billing".to_string(), 10)]
        );

        // 4. Wide Top-K with `Variant` payload column over `FileStatsLayout` + `ZonedV2`:
        //    `TopKLateMaterializeProbeRule` (`ScandalProbeHydrateExec`) hydrates top-3 rows cleanly!
        let plan4 = ctx
            .sql("SELECT ts, data, p0, p1, p2, p3, p4 FROM t ORDER BY ts DESC LIMIT 3")
            .await?
            .create_physical_plan()
            .await?;
        assert!(
            plan_contains::<ScandalProbeHydrateExec>(&plan4)
                || plan_contains::<ScandalExec>(&plan4),
            "Expected ScandalProbeHydrateExec or ScandalExec in Top-K plan: {plan4:?}"
        );
        let batches4 = collect(plan4, ctx.task_ctx()).await?;
        let mut top_ts = Vec::new();
        for b in &batches4 {
            assert_eq!(b.num_columns(), 7);
            let ts_arr = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?;
            let p4_arr = b
                .column(6)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?;
            for i in 0..b.num_rows() {
                top_ts.push((ts_arr.value(i), p4_arr.value(i)));
            }
        }
        assert_eq!(top_ts, vec![(1015, 65), (1014, 64), (1013, 63)]);

        Ok(())
    }
}
