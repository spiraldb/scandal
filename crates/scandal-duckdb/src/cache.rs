//! Checksum- and stat-invalidated plan caches for `.duckdb`, `.parquet`, and `.vortex` sources.

use std::fs::File;
use std::future::Future;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, Waker};
use std::time::SystemTime;

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::compile::EvidenceEvaluator;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::kernel::CoalesceConfig;
use scandal::plan::{IoCx, Plan};
use scandal_duckdb_format::{DuckDbDatabase, DuckDbFileHeader};
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::VortexPlanBuilder;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

const DUCKDB_HEADER_PREFIX_LEN: usize = 12_288;
pub(crate) const MAX_DUCKDB_SCAN_THREADS: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DuckDbCacheKey {
    path: String,
    file_len: u64,
    iteration: u64,
    meta_block: u64,
    free_list: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct FileStatKey {
    path: String,
    file_len: u64,
    modified: Option<SystemTime>,
}

struct CachedDuckDbEntry {
    file: Arc<File>,
    object_id: ObjectId,
    database: Arc<DuckDbDatabase>,
    table_plans: RwLock<FxHashMap<String, Arc<Plan>>>,
}

struct CachedFlatFileEntry {
    file: Arc<File>,
    object_id: ObjectId,
    plan: Arc<Plan>,
}

static SHARED_SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
    use vortex::VortexSessionDefault;
    let session = VortexSession::default();
    vortex_file::register_default_encodings(&session);
    vortex_temporal::initialize(&session);
    EvidenceEvaluator::register_rules(&session);
    session
});

static DUCKDB_CACHE: LazyLock<RwLock<FxHashMap<DuckDbCacheKey, Arc<CachedDuckDbEntry>>>> =
    LazyLock::new(|| RwLock::new(FxHashMap::default()));

static PARQUET_CACHE: LazyLock<RwLock<FxHashMap<FileStatKey, Arc<CachedFlatFileEntry>>>> =
    LazyLock::new(|| RwLock::new(FxHashMap::default()));

static VORTEX_CACHE: LazyLock<RwLock<FxHashMap<FileStatKey, Arc<CachedFlatFileEntry>>>> =
    LazyLock::new(|| RwLock::new(FxHashMap::default()));

/// Returns the shared process-wide [`VortexSession`] with default encodings, temporal types,
/// and `EvidenceEvaluator` rewrite rules registered.
#[must_use]
pub(crate) fn shared_session() -> &'static VortexSession {
    &SHARED_SESSION
}

/// Cached, ready-to-scan file handle and lowered `scandal::Plan`.
pub(crate) struct LoadedSourcePlan {
    pub(crate) file: Arc<File>,
    pub(crate) file_len: u64,
    pub(crate) object_id: ObjectId,
    pub(crate) plan: Arc<Plan>,
}

impl LoadedSourcePlan {
    /// Opens or reuses a checksum-validated `.duckdb` table plan.
    pub(crate) fn open_duckdb_table(path: &str, table_name: &str) -> VortexResult<Self> {
        let probe_file = Arc::new(
            File::open(path).map_err(|e| vortex_err!("failed to open DuckDB file '{path}': {e}"))?,
        );
        let file_len = probe_file
            .metadata()
            .map_err(|e| vortex_err!("failed to stat DuckDB file '{path}': {e}"))?
            .len();
        let hdr_bytes = read_prefix_at_zero(probe_file.as_ref(), file_len)?;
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
            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::named(path),
                MAX_DUCKDB_SCAN_THREADS,
                Some(CoalesceConfig::nvme()),
                Some(file_len),
            ));
            let driver = LocalFileDriver::new();
            driver.insert(obj_id, Arc::clone(&probe_file), file_len);

            let scope = scheduler.scope();
            let mut io_session = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_session, Some(&scope));
            let db = Arc::new(drive_sans_io_sync(
                &scheduler,
                &driver,
                DuckDbDatabase::open(obj_id, &mut io_cx),
            )?);
            let created = Arc::new(CachedDuckDbEntry {
                file: Arc::clone(&probe_file),
                object_id: obj_id,
                database: db,
                table_plans: RwLock::new(FxHashMap::default()),
            });
            DUCKDB_CACHE.write().insert(key, Arc::clone(&created));
            created
        };

        if let Some(plan) = entry.table_plans.read().get(table_name) {
            return Ok(Self {
                file: Arc::clone(&entry.file),
                file_len,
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
            file: Arc::clone(&entry.file),
            file_len,
            object_id: entry.object_id,
            plan,
        })
    }

    /// Opens or reuses a stat-validated `.parquet` plan.
    pub(crate) fn open_parquet_file(path: &str) -> VortexResult<Self> {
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
                file: Arc::clone(&existing.file),
                file_len,
                object_id: existing.object_id,
                plan: Arc::clone(&existing.plan),
            });
        }

        let scheduler = IoScheduler::new(IoLimits::unlimited(), None);
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(path),
            MAX_DUCKDB_SCAN_THREADS,
            Some(CoalesceConfig::nvme()),
            Some(file_len),
        ));
        let meta = Arc::new(
            parquet::file::metadata::ParquetMetaDataReader::new()
                .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Optional)
                .parse_and_finish(file.as_ref())
                .map_err(|e| vortex_err!("failed to parse Parquet metadata for '{path}': {e}"))?,
        );
        let plan = ParquetPlanBuilder::new(shared_session().clone(), obj_id).build(meta)?;
        let entry = Arc::new(CachedFlatFileEntry {
            file: Arc::clone(&file),
            object_id: obj_id,
            plan: Arc::clone(&plan),
        });
        PARQUET_CACHE.write().insert(key, entry);
        Ok(Self {
            file,
            file_len,
            object_id: obj_id,
            plan,
        })
    }

    /// Opens or reuses a stat-validated `.vortex` plan.
    pub(crate) fn open_vortex_file(path: &str) -> VortexResult<Self> {
        let file = Arc::new(
            File::open(path).map_err(|e| vortex_err!("failed to open Vortex file '{path}': {e}"))?,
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
        if let Some(existing) = VORTEX_CACHE.read().get(&key) {
            return Ok(Self {
                file: Arc::clone(&existing.file),
                file_len,
                object_id: existing.object_id,
                plan: Arc::clone(&existing.plan),
            });
        }

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(path),
            MAX_DUCKDB_SCAN_THREADS,
            Some(CoalesceConfig::nvme()),
            Some(file_len),
        ));
        let driver = LocalFileDriver::new();
        driver.insert(obj_id, Arc::clone(&file), file_len);

        let scope = scheduler.scope();
        let mut io_session = scheduler.session(&scope);
        let mut io_cx = IoCx::new(&scheduler, &mut io_session, Some(&scope));
        let builder = VortexPlanBuilder::new(shared_session().clone(), obj_id);
        let (_footer, plan) = drive_sans_io_sync(
            &scheduler,
            &driver,
            builder.open_pruned_sans_io(Some(file_len), &[], &mut io_cx),
        )?;
        let entry = Arc::new(CachedFlatFileEntry {
            file: Arc::clone(&file),
            object_id: obj_id,
            plan: Arc::clone(&plan),
        });
        VORTEX_CACHE.write().insert(key, entry);
        Ok(Self {
            file,
            file_len,
            object_id: obj_id,
            plan,
        })
    }
}

fn drive_sans_io_sync<T>(
    scheduler: &IoScheduler,
    driver: &LocalFileDriver,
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
        use std::os::unix::fs::FileExt;
        file.read_exact_at(&mut buf, 0)
            .map_err(|e| vortex_err!("failed to read DuckDB header prefix: {e}"))?;
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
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
