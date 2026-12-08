//! Checksum- and stat-invalidated plan caches for `.duckdb`, `.parquet`, and `.vortex` sources.

use std::fs::File;
use std::future::Future;
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, Waker};
use std::time::SystemTime;

use bytes::Bytes;
use parking_lot::RwLock;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use rustc_hash::FxHashMap;
use scandal::budget::{HostMemoryAccountant, S3FifoStats};
use scandal::compile::EvidenceEvaluator;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::kernel::CoalesceConfig;
use scandal::plan::{IoCx, Plan};
use scandal::runtime::ScanRuntime;
use scandal_duckdb_format::{DuckDbDatabase, DuckDbFileHeader};
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::VortexPlanBuilder;
use vortex::VortexSessionDefault;
use vortex::array::memory::MemorySessionExt;
use vortex_duckdb::DuckDbAllocator;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::register_default_encodings;
use vortex_session::VortexSession;
use vortex_temporal::initialize as initialize_temporal;

use crate::http_driver::{HttpRangeDriver, http_get_range_sync, http_head_len_sync, is_http_url};

const DUCKDB_HEADER_PREFIX_LEN: usize = 12_288;
pub(crate) const MAX_DUCKDB_SCAN_THREADS: usize = 16;
const DEFAULT_RUNTIME_BUDGET_BYTES: usize = 256 * 1024 * 1024;
const DEFAULT_BLOCK_CACHE_DATA_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_BLOCK_CACHE_PINNED_BYTES: usize = 16 * 1024 * 1024;

/// Host memory accountant tracking `SegmentBudget` reservations for DuckDB scans.
#[derive(Debug)]
pub struct DuckDbMemoryAccountant {
    reserved_bytes: AtomicUsize,
    max_bytes: usize,
}

impl DuckDbMemoryAccountant {
    /// Creates a new accountant with an optional byte ceiling (`usize::MAX` for unbounded).
    #[must_use]
    pub const fn new(max_bytes: usize) -> Self {
        Self {
            reserved_bytes: AtomicUsize::new(0),
            max_bytes,
        }
    }

    /// Returns the currently reserved host memory bytes.
    #[must_use]
    pub fn reserved_bytes(&self) -> usize {
        self.reserved_bytes.load(Ordering::Relaxed)
    }
}

impl HostMemoryAccountant for DuckDbMemoryAccountant {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        if bytes == 0 {
            return Ok(());
        }
        let mut current = self.reserved_bytes.load(Ordering::Relaxed);
        loop {
            let next = current
                .checked_add(bytes)
                .ok_or_else(|| vortex_err!("host memory accounting overflow"))?;
            if next > self.max_bytes {
                vortex_bail!(
                    "DuckDB host memory limit exceeded: requested {bytes} B, reserved {current} B, limit {} B",
                    self.max_bytes
                );
            }
            match self.reserved_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(observed) => current = observed,
            }
        }
    }

    fn shrink(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut current = self.reserved_bytes.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(bytes);
            match self.reserved_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DuckDbCacheKey {
    path: String,
    file_len: u64,
    iteration: u64,
    meta_block: u64,
    free_list: u64,
}

impl DuckDbCacheKey {
    fn object_identity(&self) -> ObjectIdentity {
        ObjectIdentity::named(format!(
            "{}@len={}:iter={}:meta={}:free={}",
            self.path, self.file_len, self.iteration, self.meta_block, self.free_list
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct FileStatKey {
    path: String,
    file_len: u64,
    modified: Option<SystemTime>,
}

impl FileStatKey {
    fn object_identity(&self) -> ObjectIdentity {
        let mod_ns = self
            .modified
            .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
            .map_or(0u128, |d| d.as_nanos());
        ObjectIdentity::named(format!("{}@len={}:mod={mod_ns}", self.path, self.file_len))
    }
}

/// Backing storage handle for a cached plan.
#[derive(Clone)]
pub(crate) enum SourceBacking {
    Local(Arc<File>),
    Http(String),
}

/// Logical storage format of a cached plan.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum SourceFormat {
    Parquet,
    Vortex,
    DuckDb,
}

struct CachedDuckDbEntry {
    backing: SourceBacking,
    identity: ObjectIdentity,
    object_id: ObjectId,
    database: Arc<DuckDbDatabase>,
    table_plans: RwLock<FxHashMap<String, Arc<Plan>>>,
}

struct CachedFlatFileEntry {
    backing: SourceBacking,
    identity: ObjectIdentity,
    object_id: ObjectId,
    plan: Arc<Plan>,
}

static SHARED_ACCOUNTANT: LazyLock<Arc<DuckDbMemoryAccountant>> =
    LazyLock::new(|| Arc::new(DuckDbMemoryAccountant::new(usize::MAX)));

static SHARED_RUNTIME: LazyLock<Arc<ScanRuntime>> = LazyLock::new(|| {
    let data_bytes = std::env::var("SCANDAL_DUCKDB_CACHE_BYTES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(DEFAULT_BLOCK_CACHE_DATA_BYTES);
    let pinned_bytes = (data_bytes / 4).max(DEFAULT_BLOCK_CACHE_PINNED_BYTES.min(data_bytes));
    ScanRuntime::builder()
        .with_memory_budget_bytes(DEFAULT_RUNTIME_BUDGET_BYTES)
        .with_accountant(Arc::clone(&SHARED_ACCOUNTANT) as Arc<dyn HostMemoryAccountant>)
        .with_block_cache(data_bytes, pinned_bytes)
        .with_io_limits(IoLimits::object_storage())
        .with_pump_mode(scandal::host::IoPumpMode::DedicatedThread)
        .build()
});

static SHARED_SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
    let mut session = VortexSession::default();
    if std::env::var("VORTEX_DUCKDB_ALLOCATOR").as_deref() != Ok("0") {
        session = session.with_allocator(DuckDbAllocator::buffer_allocator());
    }
    register_default_encodings(&session);
    initialize_temporal(&session);
    EvidenceEvaluator::register_rules(&session);
    session
});

static DUCKDB_CACHE: LazyLock<RwLock<FxHashMap<DuckDbCacheKey, Arc<CachedDuckDbEntry>>>> =
    LazyLock::new(|| RwLock::new(FxHashMap::default()));

static PARQUET_CACHE: LazyLock<RwLock<FxHashMap<FileStatKey, Arc<CachedFlatFileEntry>>>> =
    LazyLock::new(|| RwLock::new(FxHashMap::default()));

static VORTEX_CACHE: LazyLock<RwLock<FxHashMap<FileStatKey, Arc<CachedFlatFileEntry>>>> =
    LazyLock::new(|| RwLock::new(FxHashMap::default()));

/// Returns the shared process-wide [`VortexSession`] with `DuckDbAllocator`, default encodings,
/// temporal types, and `EvidenceEvaluator` rewrite rules registered.
#[must_use]
pub(crate) fn shared_session() -> &'static VortexSession {
    &SHARED_SESSION
}

/// Returns the shared [`ScanRuntime`] with `S3FifoCache` and `DuckDbMemoryAccountant`.
#[must_use]
pub fn shared_runtime() -> &'static Arc<ScanRuntime> {
    &SHARED_RUNTIME
}

/// Returns the shared [`DuckDbMemoryAccountant`] tracking `SegmentBudget` host reservations.
#[must_use]
pub fn shared_accountant() -> &'static Arc<DuckDbMemoryAccountant> {
    &SHARED_ACCOUNTANT
}

/// Returns the current `S3FifoCache` block cache statistics from the shared `ScanRuntime`.
#[must_use]
pub fn runtime_block_cache_stats() -> Option<S3FifoStats> {
    SHARED_RUNTIME.block_cache_stats()
}

/// Clears all cached blocks/pages from the shared `ScanRuntime`.
pub fn clear_runtime_caches() -> usize {
    SHARED_RUNTIME.clear_caches()
}

/// Cached, ready-to-scan file handle and lowered `scandal::Plan`.
pub(crate) struct LoadedSourcePlan {
    pub(crate) format: SourceFormat,
    pub(crate) backing: SourceBacking,
    pub(crate) file_len: u64,
    pub(crate) identity: ObjectIdentity,
    pub(crate) object_id: ObjectId,
    pub(crate) plan: Arc<Plan>,
}

impl LoadedSourcePlan {
    /// Opens or reuses a checksum-validated `.duckdb` table plan (local file or `http://`).
    pub(crate) fn open_duckdb_table(path: &str, table_name: &str) -> VortexResult<Self> {
        let (backing, file_len, hdr_bytes) = if is_http_url(path) {
            let len = http_head_len_sync(path)?;
            let prefix_len = len.min(DUCKDB_HEADER_PREFIX_LEN as u64);
            let buf = http_get_range_sync(path, 0, prefix_len)?;
            (
                SourceBacking::Http(path.to_owned()),
                len,
                buf.as_ref().to_vec(),
            )
        } else {
            let probe_file = Arc::new(
                File::open(path)
                    .map_err(|e| vortex_err!("failed to open DuckDB file '{path}': {e}"))?,
            );
            let file_len = probe_file
                .metadata()
                .map_err(|e| vortex_err!("failed to stat DuckDB file '{path}': {e}"))?
                .len();
            let hdr_bytes = read_prefix_at_zero(probe_file.as_ref(), file_len)?;
            (SourceBacking::Local(probe_file), file_len, hdr_bytes)
        };
        let hdr = DuckDbFileHeader::parse_prefix(&hdr_bytes)?;
        let key = DuckDbCacheKey {
            path: path.to_owned(),
            file_len,
            iteration: hdr.active_db.iteration,
            meta_block: hdr.active_db.meta_block,
            free_list: hdr.active_db.free_list,
        };

        let entry = if let Some(existing) = DUCKDB_CACHE.read().get(&key) {
            Arc::clone(existing)
        } else {
            let scheduler = Arc::clone(shared_runtime().scheduler());
            let coalesce = match &backing {
                SourceBacking::Local(_) => CoalesceConfig::nvme(),
                SourceBacking::Http(_) => CoalesceConfig::object_store(),
            };
            let identity = key.object_identity();
            let spec = ObjectSpec::new(
                identity.clone(),
                MAX_DUCKDB_SCAN_THREADS,
                Some(coalesce),
                Some(file_len),
            );
            let obj_id = scheduler.register(spec.clone());
            let driver: Arc<dyn HostIoDriver> = match &backing {
                SourceBacking::Local(f) => {
                    let d = LocalFileDriver::new();
                    d.insert(obj_id, Arc::clone(f), file_len);
                    Arc::new(d)
                }
                SourceBacking::Http(url) => {
                    let d = HttpRangeDriver::new();
                    d.insert(obj_id, url.clone(), file_len);
                    Arc::new(d)
                }
            };
            shared_runtime().register_custom_object(spec, driver);

            let scope = scheduler.scope();
            let mut io_session = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_session, Some(&scope));
            let db = Arc::new(drive_sans_io_sync(
                &scheduler,
                shared_runtime().io_router().as_ref(),
                DuckDbDatabase::open(obj_id, &mut io_cx),
            )?);
            let created = Arc::new(CachedDuckDbEntry {
                backing: backing.clone(),
                identity,
                object_id: obj_id,
                database: db,
                table_plans: RwLock::new(FxHashMap::default()),
            });
            DUCKDB_CACHE.write().insert(key, Arc::clone(&created));
            created
        };

        if let Some(plan) = entry.table_plans.read().get(table_name) {
            return Ok(Self {
                format: SourceFormat::DuckDb,
                backing: entry.backing.clone(),
                file_len,
                identity: entry.identity.clone(),
                object_id: entry.object_id,
                plan: Arc::clone(plan),
            });
        }

        let plan = entry.database.table_plan(table_name)?;
        entry
            .table_plans
            .write()
            .insert(table_name.to_owned(), Arc::clone(&plan));
        Ok(Self {
            format: SourceFormat::DuckDb,
            backing: entry.backing.clone(),
            file_len,
            identity: entry.identity.clone(),
            object_id: entry.object_id,
            plan,
        })
    }

    /// Opens or reuses a stat-validated `.parquet` plan (local file or `http://`).
    pub(crate) fn open_parquet_file(path: &str) -> VortexResult<Self> {
        if is_http_url(path) {
            let file_len = http_head_len_sync(path)?;
            let key = FileStatKey {
                path: path.to_owned(),
                file_len,
                modified: None,
            };
            if let Some(existing) = PARQUET_CACHE.read().get(&key) {
                return Ok(Self {
                    format: SourceFormat::Parquet,
                    backing: existing.backing.clone(),
                    file_len,
                    identity: existing.identity.clone(),
                    object_id: existing.object_id,
                    plan: Arc::clone(&existing.plan),
                });
            }
            let identity = key.object_identity();
            let scheduler = shared_runtime().scheduler();
            let obj_id = scheduler.register(ObjectSpec::new(
                identity.clone(),
                MAX_DUCKDB_SCAN_THREADS,
                Some(CoalesceConfig::object_store()),
                Some(file_len),
            ));
            let tail_len = file_len.min(512 * 1024);
            let tail_start = file_len - tail_len;
            let tail_buf = http_get_range_sync(path, tail_start, file_len)?;
            let tail_bytes = Bytes::copy_from_slice(tail_buf.as_ref());
            let mut reader =
                ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional);
            let meta = if reader.try_parse_sized(&tail_bytes, file_len).is_ok() {
                reader
                    .finish()
                    .map_err(|e| vortex_err!("parse parquet footer: {e}"))?
            } else {
                // Fallback: fetch full footer using exact footer length from last 8 bytes
                let footer_len = u64::from(u32::from_le_bytes(
                    tail_bytes[tail_bytes.len() - 8..tail_bytes.len() - 4]
                        .try_into()
                        .map_err(|_| vortex_err!("short parquet tail"))?,
                ));
                let full_tail = http_get_range_sync(path, file_len - footer_len - 8, file_len)?;
                let full_bytes = Bytes::copy_from_slice(full_tail.as_ref());
                let mut r2 =
                    ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional);
                r2.try_parse_sized(&full_bytes, file_len)
                    .map_err(|e| vortex_err!("parse parquet footer fallback: {e}"))?;
                r2.finish()
                    .map_err(|e| vortex_err!("finish parquet footer: {e}"))?
            };
            let plan =
                ParquetPlanBuilder::new(shared_session().clone(), obj_id).build(Arc::new(meta))?;
            let backing = SourceBacking::Http(path.to_owned());
            let entry = Arc::new(CachedFlatFileEntry {
                backing: backing.clone(),
                identity: identity.clone(),
                object_id: obj_id,
                plan: Arc::clone(&plan),
            });
            PARQUET_CACHE.write().insert(key, entry);
            return Ok(Self {
                format: SourceFormat::Parquet,
                backing,
                file_len,
                identity,
                object_id: obj_id,
                plan,
            });
        }

        let file = Arc::new(
            File::open(path)
                .map_err(|e| vortex_err!("failed to open Parquet file '{path}': {e}"))?,
        );
        let fmeta = file
            .metadata()
            .map_err(|e| vortex_err!("failed to stat Parquet file '{path}': {e}"))?;
        let file_len = fmeta.len();
        let key = FileStatKey {
            path: path.to_owned(),
            file_len,
            modified: fmeta.modified().ok(),
        };
        if let Some(existing) = PARQUET_CACHE.read().get(&key) {
            return Ok(Self {
                format: SourceFormat::Parquet,
                backing: existing.backing.clone(),
                file_len,
                identity: existing.identity.clone(),
                object_id: existing.object_id,
                plan: Arc::clone(&existing.plan),
            });
        }

        let identity = key.object_identity();
        let scheduler = shared_runtime().scheduler();
        let obj_id = scheduler.register(ObjectSpec::new(
            identity.clone(),
            MAX_DUCKDB_SCAN_THREADS,
            Some(CoalesceConfig::nvme()),
            Some(file_len),
        ));
        let meta = Arc::new(
            ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Optional)
                .parse_and_finish(file.as_ref())
                .map_err(|e| vortex_err!("failed to parse Parquet metadata for '{path}': {e}"))?,
        );
        let plan = ParquetPlanBuilder::new(shared_session().clone(), obj_id).build(meta)?;
        let backing = SourceBacking::Local(file);
        let entry = Arc::new(CachedFlatFileEntry {
            backing: backing.clone(),
            identity: identity.clone(),
            object_id: obj_id,
            plan: Arc::clone(&plan),
        });
        PARQUET_CACHE.write().insert(key, entry);
        Ok(Self {
            format: SourceFormat::Parquet,
            backing,
            file_len,
            identity,
            object_id: obj_id,
            plan,
        })
    }

    /// Opens or reuses a stat-validated `.vortex` plan (local file or `http://`).
    pub(crate) fn open_vortex_file(path: &str) -> VortexResult<Self> {
        let (backing, file_len, key) = if is_http_url(path) {
            let file_len = http_head_len_sync(path)?;
            let key = FileStatKey {
                path: path.to_owned(),
                file_len,
                modified: None,
            };
            (SourceBacking::Http(path.to_owned()), file_len, key)
        } else {
            let file = Arc::new(
                File::open(path)
                    .map_err(|e| vortex_err!("failed to open Vortex file '{path}': {e}"))?,
            );
            let fmeta = file
                .metadata()
                .map_err(|e| vortex_err!("failed to stat Vortex file '{path}': {e}"))?;
            let file_len = fmeta.len();
            let key = FileStatKey {
                path: path.to_owned(),
                file_len,
                modified: fmeta.modified().ok(),
            };
            (SourceBacking::Local(file), file_len, key)
        };
        if let Some(existing) = VORTEX_CACHE.read().get(&key) {
            return Ok(Self {
                format: SourceFormat::Vortex,
                backing: existing.backing.clone(),
                file_len,
                identity: existing.identity.clone(),
                object_id: existing.object_id,
                plan: Arc::clone(&existing.plan),
            });
        }

        let identity = key.object_identity();
        let scheduler = Arc::clone(shared_runtime().scheduler());
        let coalesce = match &backing {
            SourceBacking::Local(_) => CoalesceConfig::nvme(),
            SourceBacking::Http(_) => CoalesceConfig::object_store(),
        };
        let spec = ObjectSpec::new(
            identity.clone(),
            MAX_DUCKDB_SCAN_THREADS,
            Some(coalesce),
            Some(file_len),
        );
        let obj_id = scheduler.register(spec.clone());
        let driver: Arc<dyn HostIoDriver> = match &backing {
            SourceBacking::Local(f) => {
                let d = LocalFileDriver::new();
                d.insert(obj_id, Arc::clone(f), file_len);
                Arc::new(d)
            }
            SourceBacking::Http(url) => {
                let d = HttpRangeDriver::new();
                d.insert(obj_id, url.clone(), file_len);
                Arc::new(d)
            }
        };
        shared_runtime().register_custom_object(spec, driver);

        let scope = scheduler.scope();
        let mut io_session = scheduler.session(&scope);
        let mut io_cx = IoCx::new(&scheduler, &mut io_session, Some(&scope));
        let builder = VortexPlanBuilder::new(shared_session().clone(), obj_id);
        let (_footer, plan) = drive_sans_io_sync(
            &scheduler,
            shared_runtime().io_router().as_ref(),
            builder.open_pruned_sans_io(Some(file_len), &[], &mut io_cx),
        )?;
        let entry = Arc::new(CachedFlatFileEntry {
            backing: backing.clone(),
            identity: identity.clone(),
            object_id: obj_id,
            plan: Arc::clone(&plan),
        });
        VORTEX_CACHE.write().insert(key, entry);
        Ok(Self {
            format: SourceFormat::Vortex,
            backing,
            file_len,
            identity,
            object_id: obj_id,
            plan,
        })
    }
}

fn drive_sans_io_sync<T>(
    scheduler: &IoScheduler,
    driver: &dyn HostIoDriver,
    fut: impl Future<Output = VortexResult<T>>,
) -> VortexResult<T> {
    let mut pinned = Box::pin(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..16_384 {
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(res) => return res,
            Poll::Pending => {
                let _ = driver.drive_sync(scheduler, 64);
            }
        }
    }
    vortex_bail!("sans-IO metadata open exceeded 16,384 synchronous pread iterations")
}

fn read_prefix_at_zero(file: &File, file_len: u64) -> VortexResult<Vec<u8>> {
    let to_read = usize::try_from(file_len.min(DUCKDB_HEADER_PREFIX_LEN as u64)).unwrap_or(0);
    let mut buf = vec![0u8; to_read];
    #[cfg(unix)]
    {
        file.read_exact_at(&mut buf, 0)
            .map_err(|e| vortex_err!("failed to read DuckDB header prefix: {e}"))?;
    }
    #[cfg(not(unix))]
    {
        let mut clone = file
            .try_clone()
            .map_err(|e| vortex_err!("failed to clone file handle: {e}"))?;
        clone
            .seek(SeekFrom::Start(0))
            .map_err(|e| vortex_err!("failed to seek to DuckDB header: {e}"))?;
        clone
            .read_exact(&mut buf)
            .map_err(|e| vortex_err!("failed to read DuckDB header prefix: {e}"))?;
    }
    Ok(buf)
}
