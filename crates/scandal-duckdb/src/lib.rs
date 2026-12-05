//! DuckDB table function integration (`scandal_parquet`, `scandal_vortex`, `scandal_duckdb`) for `scandal`.

use std::error::Error;
use std::fs::File;
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, Waker};
use std::thread::ThreadId;
use std::time::SystemTime;

use arrow_array::types::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrowPrimitiveType, BooleanArray, Date32Array, LargeStringArray, PrimitiveArray,
    RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use duckdb::Connection;
use duckdb::core::{
    ArrayVector, DataChunkHandle, FlatVector, Inserter, ListVector, LogicalTypeHandle,
    LogicalTypeId, StructVector,
};
use duckdb::vtab::arrow::{
    WritableVector, to_duckdb_logical_type_for_field, write_arrow_array_to_vector,
};
use duckdb::vtab::{BindInfo, InitInfo, TableFunctionInfo, VTab};
use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use scandal::budget::SegmentBudget;
use scandal::compile::{Blueprint, EvidenceEvaluator};
use scandal::host::{HostIoDriver, LocalFileDriver, SyncPullScanner};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::kernel::CoalesceConfig;
use scandal::plan::{
    BoundExpression, ColMask, CompareOperator, FieldId, FloatOrder, IoCx, Plan, ScalarCompareMode,
    bound,
};
use scandal::scan::{OrderMode, Progress, Scan};
use scandal_duckdb_format::{DuckDbDatabase, DuckDbFileHeader};
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::VortexPlanBuilder;
use vortex_arrow::ArrowSessionExt;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

const DUCKDB_HEADER_PREFIX_LEN: usize = 12_288;
const DUCKDB_VECTOR_CHUNK_ROWS: usize = 2_048;
const MAX_DUCKDB_SCAN_THREADS: usize = 16;

/// Registers `scandal_parquet`, `scandal_vortex`, and `scandal_duckdb` table functions on `conn`.
pub fn register_scandal_functions(conn: &Connection) -> duckdb::Result<()> {
    conn.register_table_function::<ScandalParquetVTab>("scandal_parquet")?;
    conn.register_table_function::<ScandalVortexVTab>("scandal_vortex")?;
    conn.register_table_function::<ScandalDuckDbVTab>("scandal_duckdb")?;
    Ok(())
}

// ============================================================================
// Checksum- & Stat-Invalidated Plan Cache (Zero Stale Reads, Warm Zone Indexes)
// ============================================================================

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
    table_plans: RwLock<FxHashMap<String, (Arc<Plan>, SchemaRef)>>,
}

struct CachedFlatFileEntry {
    file: Arc<File>,
    object_id: ObjectId,
    plan: Arc<Plan>,
    schema: SchemaRef,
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

fn drive_sans_io_sync<T>(
    scheduler: &IoScheduler,
    driver: &LocalFileDriver,
    fut: impl Future<Output = VortexResult<T>>,
) -> Result<T, Box<dyn Error>> {
    let mut pinned = Box::pin(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..16_384 {
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(res) => return Ok(res?),
            Poll::Pending => {
                let _ = driver.drive_sync(scheduler, 64);
            }
        }
    }
    Err("sans-IO metadata open exceeded 16,384 synchronous pread iterations".into())
}

fn read_prefix_at_zero(file: &File, file_len: u64) -> Result<Vec<u8>, Box<dyn Error>> {
    let to_read = usize::try_from(file_len.min(DUCKDB_HEADER_PREFIX_LEN as u64)).unwrap_or(0);
    let mut buf = vec![0u8; to_read];
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(&mut buf, 0)?;
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut clone = file.try_clone()?;
        clone.seek(SeekFrom::Start(0))?;
        clone.read_exact(&mut buf)?;
    }
    Ok(buf)
}

struct LoadedSourcePlan {
    file: Arc<File>,
    file_len: u64,
    object_id: ObjectId,
    plan: Arc<Plan>,
    schema: SchemaRef,
}

fn load_or_open_duckdb_table(
    path: &str,
    table_name: &str,
) -> Result<LoadedSourcePlan, Box<dyn Error>> {
    let probe_file = Arc::new(File::open(path)?);
    let file_len = probe_file.metadata()?.len();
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

    if let Some((plan, schema)) = entry.table_plans.read().get(table_name) {
        return Ok(LoadedSourcePlan {
            file: Arc::clone(&entry.file),
            file_len,
            object_id: entry.object_id,
            plan: Arc::clone(plan),
            schema: Arc::clone(schema),
        });
    }

    let plan = entry.database.table_plan(table_name)?;
    let schema = Arc::new(SHARED_SESSION.arrow().to_arrow_schema(plan.dtype())?);
    entry.table_plans.write().insert(
        table_name.to_owned(),
        (Arc::clone(&plan), Arc::clone(&schema)),
    );
    Ok(LoadedSourcePlan {
        file: Arc::clone(&entry.file),
        file_len,
        object_id: entry.object_id,
        plan,
        schema,
    })
}

fn load_or_open_parquet_file(path: &str) -> Result<LoadedSourcePlan, Box<dyn Error>> {
    let file = Arc::new(File::open(path)?);
    let fmeta = file.metadata()?;
    let file_len = fmeta.len();
    let key = FileStatKey {
        path: path.to_owned(),
        file_len,
        modified: fmeta.modified().ok(),
    };
    if let Some(existing) = PARQUET_CACHE.read().get(&key) {
        return Ok(LoadedSourcePlan {
            file: Arc::clone(&existing.file),
            file_len,
            object_id: existing.object_id,
            plan: Arc::clone(&existing.plan),
            schema: Arc::clone(&existing.schema),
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
            .parse_and_finish(file.as_ref())?,
    );
    let schema = Arc::new(parquet::arrow::parquet_to_arrow_schema(
        meta.file_metadata().schema_descr(),
        meta.file_metadata().key_value_metadata(),
    )?);
    let plan = ParquetPlanBuilder::new(SHARED_SESSION.clone(), obj_id).build(meta)?;
    let entry = Arc::new(CachedFlatFileEntry {
        file: Arc::clone(&file),
        object_id: obj_id,
        plan: Arc::clone(&plan),
        schema: Arc::clone(&schema),
    });
    PARQUET_CACHE.write().insert(key, entry);
    Ok(LoadedSourcePlan {
        file,
        file_len,
        object_id: obj_id,
        plan,
        schema,
    })
}

fn load_or_open_vortex_file(path: &str) -> Result<LoadedSourcePlan, Box<dyn Error>> {
    let file = Arc::new(File::open(path)?);
    let fmeta = file.metadata()?;
    let file_len = fmeta.len();
    let key = FileStatKey {
        path: path.to_owned(),
        file_len,
        modified: fmeta.modified().ok(),
    };
    if let Some(existing) = VORTEX_CACHE.read().get(&key) {
        return Ok(LoadedSourcePlan {
            file: Arc::clone(&existing.file),
            file_len,
            object_id: existing.object_id,
            plan: Arc::clone(&existing.plan),
            schema: Arc::clone(&existing.schema),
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
    let builder = VortexPlanBuilder::new(SHARED_SESSION.clone(), obj_id);
    let (footer, plan) = drive_sans_io_sync(
        &scheduler,
        &driver,
        builder.open_pruned_sans_io(Some(file_len), &[], &mut io_cx),
    )?;
    let schema = Arc::new(
        SHARED_SESSION
            .arrow()
            .to_arrow_schema(footer.layout().dtype())?,
    );
    let entry = Arc::new(CachedFlatFileEntry {
        file: Arc::clone(&file),
        object_id: obj_id,
        plan: Arc::clone(&plan),
        schema: Arc::clone(&schema),
    });
    VORTEX_CACHE.write().insert(key, entry);
    Ok(LoadedSourcePlan {
        file,
        file_len,
        object_id: obj_id,
        plan,
        schema,
    })
}

// ============================================================================
// Bind & Init State for `scandal_parquet`, `scandal_vortex`, `scandal_duckdb`
// ============================================================================

#[derive(Clone, Debug)]
struct ParsedFilterClause {
    col_name: String,
    op: CompareOperator,
    raw_lit: vortex_array::scalar::Scalar,
    float_order: FloatOrder,
}

/// Bind data shared across DuckDB worker threads.
pub struct ScandalBindData {
    path: String,
    file: Arc<File>,
    file_len: u64,
    expected_object_id: ObjectId,
    plan: Arc<Plan>,
    arrow_schema: SchemaRef,
    filter_clauses: Vec<ParsedFilterClause>,
}

struct SharedBatchWindow {
    batch: RecordBatch,
    next_offset: AtomicUsize,
}

impl SharedBatchWindow {
    fn new(batch: RecordBatch, initial_offset: usize) -> Self {
        Self {
            batch,
            next_offset: AtomicUsize::new(initial_offset),
        }
    }

    fn take_chunk(&self) -> Option<(usize, usize)> {
        let total = self.batch.num_rows();
        let start = self
            .next_offset
            .fetch_add(DUCKDB_VECTOR_CHUNK_ROWS, Ordering::Relaxed);
        if start >= total {
            None
        } else {
            Some((start, (total - start).min(DUCKDB_VECTOR_CHUNK_ROWS)))
        }
    }
}

struct ThreadScanState {
    scanner: SyncPullScanner,
    current: Option<Arc<SharedBatchWindow>>,
}

struct CountWorkerSlot {
    worker: scandal::scan::Worker,
    done: bool,
}

struct CountOnlyState {
    tick_ns: AtomicU64,
    remaining_rows: AtomicUsize,
    workers: RwLock<FxHashMap<ThreadId, Arc<Mutex<CountWorkerSlot>>>>,
}

/// Init data shared across DuckDB worker threads.
pub struct ScandalInitData {
    scan: Arc<Scan>,
    io_driver: Arc<dyn HostIoDriver>,
    proj_schema: SchemaRef,
    /// Maps DuckDB output column index -> index in `RecordBatch` (which is sorted by `FieldId`).
    col_remap: Vec<usize>,
    /// Zero-column fast path (`SELECT COUNT(*)`), bypassing Arrow `RecordBatch` conversion.
    count_only: Option<CountOnlyState>,
    /// Per-thread `SyncPullScanner` + active batch window (uncontended `RwLock` read path).
    thread_states: RwLock<FxHashMap<ThreadId, Arc<Mutex<ThreadScanState>>>>,
    /// Shared overflow windows (`> 4,096` rows, e.g. `122,880`-row RowGroups) so idle threads
    /// help drain tail RowGroups without straggler stalls or `RecordBatch` cloning.
    shared_windows: Mutex<Vec<Arc<SharedBatchWindow>>>,
}

/// DuckDB `VTab` for `scandal_parquet(path [, filter := '...'])`.
pub struct ScandalParquetVTab;

/// DuckDB `VTab` for `scandal_vortex(path [, filter := '...'])`.
pub struct ScandalVortexVTab;

/// DuckDB `VTab` for `scandal_duckdb(path, table [, filter := '...'])`.
pub struct ScandalDuckDbVTab;

impl VTab for ScandalParquetVTab {
    type InitData = ScandalInitData;
    type BindData = ScandalBindData;

    fn bind(bind: &BindInfo) -> Result<Self::BindData, Box<dyn Error>> {
        let path = bind.get_parameter(0).to_string();
        let loaded = load_or_open_parquet_file(&path)?;
        finish_bind(bind, path, loaded)
    }

    fn init(init: &InitInfo) -> Result<Self::InitData, Box<dyn Error>> {
        init_scan(init)
    }

    fn func(
        func: &TableFunctionInfo<Self>,
        output: &mut DataChunkHandle,
    ) -> Result<(), Box<dyn Error>> {
        poll_chunk(func.get_init_data(), output)
    }

    fn supports_pushdown() -> bool {
        true
    }

    fn parameters() -> Option<Vec<LogicalTypeHandle>> {
        Some(vec![LogicalTypeHandle::from(LogicalTypeId::Varchar)])
    }

    fn named_parameters() -> Option<Vec<(String, LogicalTypeHandle)>> {
        Some(vec![(
            "filter".to_string(),
            LogicalTypeHandle::from(LogicalTypeId::Varchar),
        )])
    }
}

impl VTab for ScandalVortexVTab {
    type InitData = ScandalInitData;
    type BindData = ScandalBindData;

    fn bind(bind: &BindInfo) -> Result<Self::BindData, Box<dyn Error>> {
        let path = bind.get_parameter(0).to_string();
        let loaded = load_or_open_vortex_file(&path)?;
        finish_bind(bind, path, loaded)
    }

    fn init(init: &InitInfo) -> Result<Self::InitData, Box<dyn Error>> {
        init_scan(init)
    }

    fn func(
        func: &TableFunctionInfo<Self>,
        output: &mut DataChunkHandle,
    ) -> Result<(), Box<dyn Error>> {
        poll_chunk(func.get_init_data(), output)
    }

    fn supports_pushdown() -> bool {
        true
    }

    fn parameters() -> Option<Vec<LogicalTypeHandle>> {
        Some(vec![LogicalTypeHandle::from(LogicalTypeId::Varchar)])
    }

    fn named_parameters() -> Option<Vec<(String, LogicalTypeHandle)>> {
        Some(vec![(
            "filter".to_string(),
            LogicalTypeHandle::from(LogicalTypeId::Varchar),
        )])
    }
}

impl VTab for ScandalDuckDbVTab {
    type InitData = ScandalInitData;
    type BindData = ScandalBindData;

    fn bind(bind: &BindInfo) -> Result<Self::BindData, Box<dyn Error>> {
        let path = bind.get_parameter(0).to_string();
        let table_name = bind.get_parameter(1).to_string();
        let loaded = load_or_open_duckdb_table(&path, &table_name)?;
        finish_bind(bind, path, loaded)
    }

    fn init(init: &InitInfo) -> Result<Self::InitData, Box<dyn Error>> {
        init_scan(init)
    }

    fn func(
        func: &TableFunctionInfo<Self>,
        output: &mut DataChunkHandle,
    ) -> Result<(), Box<dyn Error>> {
        poll_chunk(func.get_init_data(), output)
    }

    fn supports_pushdown() -> bool {
        true
    }

    fn parameters() -> Option<Vec<LogicalTypeHandle>> {
        Some(vec![
            LogicalTypeHandle::from(LogicalTypeId::Varchar),
            LogicalTypeHandle::from(LogicalTypeId::Varchar),
        ])
    }

    fn named_parameters() -> Option<Vec<(String, LogicalTypeHandle)>> {
        Some(vec![(
            "filter".to_string(),
            LogicalTypeHandle::from(LogicalTypeId::Varchar),
        )])
    }
}

fn finish_bind(
    bind: &BindInfo,
    path: String,
    loaded: LoadedSourcePlan,
) -> Result<ScandalBindData, Box<dyn Error>> {
    for field in loaded.schema.fields() {
        let logical = to_duckdb_logical_type_for_field(field)?;
        bind.add_result_column(field.name(), logical);
    }

    let filter_str = bind.get_named_parameter("filter").map(|v| v.to_string());
    let filter_clauses = match filter_str {
        Some(ref s) if !s.trim().is_empty() => parse_filter_clauses(s, &loaded.schema)?,
        _ => Vec::new(),
    };

    Ok(ScandalBindData {
        path,
        file: loaded.file,
        file_len: loaded.file_len,
        expected_object_id: loaded.object_id,
        plan: loaded.plan,
        arrow_schema: loaded.schema,
        filter_clauses,
    })
}

fn promote_field_for_scan(field: &Field) -> Field {
    match field.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 => field.clone().with_data_type(DataType::Utf8View),
        _ => field.clone(),
    }
}

fn init_scan(init: &InitInfo) -> Result<ScandalInitData, Box<dyn Error>> {
    let bind_ptr = init.get_bind_data::<ScandalBindData>();
    // SAFETY: DuckDB guarantees `bind_data` is non-null, properly aligned, and lives for the query.
    let bind = unsafe { &*bind_ptr };

    let nfields = bind.arrow_schema.fields().len();
    // Filter out DuckDB virtual columns such as COLUMN_IDENTIFIER_ROW_ID (u64::MAX).
    let col_indices: Vec<usize> = init
        .get_column_indices()
        .into_iter()
        .filter_map(|i| usize::try_from(i).ok().filter(|&idx| idx < nfields))
        .collect();
    let has_projected_cols = !col_indices.is_empty();

    let mut sorted_cols = col_indices.clone();
    sorted_cols.sort_unstable();
    sorted_cols.dedup();
    let col_remap: Vec<usize> = if !has_projected_cols {
        Vec::new()
    } else {
        col_indices
            .iter()
            .map(|c| sorted_cols.binary_search(c).unwrap_or(0))
            .collect()
    };
    let proj_fields: Vec<_> = sorted_cols
        .iter()
        .map(|&i| promote_field_for_scan(bind.arrow_schema.field(i)))
        .collect();
    let proj_schema = Arc::new(Schema::new(proj_fields));

    let budget = Some(SegmentBudget::new(256 * 1024 * 1024));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), budget));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named(bind.path.as_str()),
        MAX_DUCKDB_SCAN_THREADS,
        Some(CoalesceConfig::nvme()),
        Some(bind.file_len),
    ));
    if obj_id != bind.expected_object_id {
        return Err(format!(
            "ObjectId mismatch on cached Plan: expected {:?}, got {:?}",
            bind.expected_object_id, obj_id
        )
        .into());
    }
    let driver = LocalFileDriver::new();
    driver.insert(obj_id, Arc::clone(&bind.file), bind.file_len);
    let io_driver: Arc<dyn HostIoDriver> = Arc::new(driver);

    let proj_mask = ColMask::from_indices(sorted_cols.into_iter().map(FieldId).collect());

    let bound_filter = bind_filter_clauses(&bind.filter_clauses, bind.plan.dtype())?;
    let blueprint = Arc::new(Blueprint::compile(
        bind.plan.dtype(),
        bound_filter,
        proj_mask,
    )?);

    let scan = Arc::new(
        Scan::open_with_scheduler(
            Arc::clone(&bind.plan),
            blueprint,
            scheduler,
            OrderMode::Unordered,
        )
        .with_session(SHARED_SESSION.clone()),
    );

    let desired_threads =
        (bind.plan.row_count().div_ceil(122_880)).clamp(1, MAX_DUCKDB_SCAN_THREADS as u64);
    init.set_max_threads(desired_threads);

    let count_only = (!has_projected_cols).then(|| CountOnlyState {
        tick_ns: AtomicU64::new(1_000),
        remaining_rows: AtomicUsize::new(0),
        workers: RwLock::new(FxHashMap::default()),
    });

    Ok(ScandalInitData {
        scan,
        io_driver,
        proj_schema,
        col_remap,
        count_only,
        thread_states: RwLock::new(FxHashMap::default()),
        shared_windows: Mutex::new(Vec::new()),
    })
}

fn poll_count_only(
    init: &ScandalInitData,
    cnt_state: &CountOnlyState,
    output: &mut DataChunkHandle,
) -> Result<(), Box<dyn Error>> {
    loop {
        let rem = cnt_state.remaining_rows.load(Ordering::Relaxed);
        if rem > 0 {
            let take = rem.min(DUCKDB_VECTOR_CHUNK_ROWS);
            if cnt_state
                .remaining_rows
                .compare_exchange_weak(rem, rem - take, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                output.set_len(take);
                return Ok(());
            }
            continue;
        }

        let tid = std::thread::current().id();
        let slot_arc = if let Some(w) = cnt_state.workers.read().get(&tid) {
            Arc::clone(w)
        } else {
            let mut guard = cnt_state.workers.write();
            Arc::clone(guard.entry(tid).or_insert_with(|| {
                Arc::new(Mutex::new(CountWorkerSlot {
                    worker: init.scan.worker(),
                    done: false,
                }))
            }))
        };

        let mut slot = slot_arc.lock();
        if slot.done {
            drop(slot);
            if cnt_state.remaining_rows.load(Ordering::Relaxed) > 0 {
                continue;
            }
            output.set_len(0);
            return Ok(());
        }
        loop {
            let now_ns = cnt_state.tick_ns.fetch_add(250, Ordering::Relaxed);
            match slot.worker.step(now_ns)? {
                Progress::Batch(arr) => {
                    let n = arr.len();
                    if n == 0 {
                        continue;
                    }
                    let take = n.min(DUCKDB_VECTOR_CHUNK_ROWS);
                    if n > take {
                        cnt_state
                            .remaining_rows
                            .fetch_add(n - take, Ordering::Relaxed);
                    }
                    output.set_len(take);
                    return Ok(());
                }
                Progress::Yield | Progress::Blocked(_) => {
                    let _ = init.io_driver.drive_sync(init.scan.scheduler(), 32);
                }
                Progress::Done => {
                    slot.done = true;
                    drop(slot);
                    if cnt_state.remaining_rows.load(Ordering::Relaxed) > 0 {
                        break;
                    }
                    output.set_len(0);
                    return Ok(());
                }
            }
        }
    }
}

fn thread_state_for(init: &ScandalInitData) -> Arc<Mutex<ThreadScanState>> {
    let tid = std::thread::current().id();
    if let Some(existing) = init.thread_states.read().get(&tid) {
        return Arc::clone(existing);
    }
    let mut guard = init.thread_states.write();
    Arc::clone(guard.entry(tid).or_insert_with(|| {
        let scanner = SyncPullScanner::new(Arc::clone(&init.scan), 1, Arc::clone(&init.io_driver))
            .with_schema(Arc::clone(&init.proj_schema));
        Arc::new(Mutex::new(ThreadScanState {
            scanner,
            current: None,
        }))
    }))
}

fn steal_shared_chunk(init: &ScandalInitData) -> Option<(Arc<SharedBatchWindow>, usize, usize)> {
    let mut shared = init.shared_windows.lock();
    while let Some(win) = shared.last() {
        if let Some((offset, take)) = win.take_chunk() {
            return Some((Arc::clone(win), offset, take));
        }
        let _ = shared.pop();
    }
    None
}

fn poll_chunk(init: &ScandalInitData, output: &mut DataChunkHandle) -> Result<(), Box<dyn Error>> {
    if let Some(ref cnt_state) = init.count_only {
        return poll_count_only(init, cnt_state, output);
    }

    let state_arc = thread_state_for(init);
    let mut state = state_arc.lock();

    loop {
        if let Some(ref win) = state.current {
            if let Some((offset, take)) = win.take_chunk() {
                fill_data_chunk(&win.batch, &init.col_remap, offset, take, output)?;
                return Ok(());
            }
            state.current = None;
        }

        match state.scanner.next_batch()? {
            Some(batch) => {
                let nrows = batch.num_rows();
                if nrows == 0 {
                    continue;
                }
                if nrows <= DUCKDB_VECTOR_CHUNK_ROWS {
                    fill_data_chunk(&batch, &init.col_remap, 0, nrows, output)?;
                    return Ok(());
                }
                let win = Arc::new(SharedBatchWindow::new(batch, DUCKDB_VECTOR_CHUNK_ROWS));
                if nrows > DUCKDB_VECTOR_CHUNK_ROWS * 2 {
                    init.shared_windows.lock().push(Arc::clone(&win));
                }
                fill_data_chunk(
                    &win.batch,
                    &init.col_remap,
                    0,
                    DUCKDB_VECTOR_CHUNK_ROWS,
                    output,
                )?;
                state.current = Some(win);
                return Ok(());
            }
            None => {
                drop(state);
                if let Some((win, offset, take)) = steal_shared_chunk(init) {
                    fill_data_chunk(&win.batch, &init.col_remap, offset, take, output)?;
                    return Ok(());
                }
                output.set_len(0);
                return Ok(());
            }
        }
    }
}

// ============================================================================
// High-Throughput Arrow -> DuckDB `DataChunkHandle` Conversion
// ============================================================================

struct ChunkColumnSlot<'a> {
    chunk: &'a mut DataChunkHandle,
    col_idx: usize,
}

impl WritableVector for ChunkColumnSlot<'_> {
    fn flat_vector(&mut self) -> FlatVector<'_> {
        self.chunk.flat_vector(self.col_idx)
    }

    fn list_vector(&mut self) -> ListVector<'_> {
        self.chunk.list_vector(self.col_idx)
    }

    fn array_vector(&mut self) -> ArrayVector<'_> {
        self.chunk.array_vector(self.col_idx)
    }

    fn struct_vector(&mut self) -> StructVector<'_> {
        self.chunk.struct_vector(self.col_idx)
    }
}

#[inline]
fn apply_slice_nulls(col: &dyn Array, offset: usize, len: usize, vec: &mut FlatVector<'_>) {
    if let Some(nulls) = col.nulls() {
        let sliced = nulls.slice(offset, len);
        if sliced.null_count() > 0 {
            for i in 0..len {
                if sliced.is_null(i) {
                    vec.set_null(i);
                }
            }
        }
    }
}

fn fill_data_chunk(
    batch: &RecordBatch,
    col_remap: &[usize],
    offset: usize,
    len: usize,
    output: &mut DataChunkHandle,
) -> Result<(), Box<dyn Error>> {
    for (col_idx, &batch_col_idx) in col_remap.iter().enumerate() {
        let col = batch.column(batch_col_idx);
        match col.data_type() {
            DataType::Int8 => copy_prim::<Int8Type>(col, offset, len, output, col_idx)?,
            DataType::Int16 => copy_prim::<Int16Type>(col, offset, len, output, col_idx)?,
            DataType::Int32 => copy_prim::<Int32Type>(col, offset, len, output, col_idx)?,
            DataType::Int64 => copy_prim::<Int64Type>(col, offset, len, output, col_idx)?,
            DataType::UInt8 => copy_prim::<UInt8Type>(col, offset, len, output, col_idx)?,
            DataType::UInt16 => copy_prim::<UInt16Type>(col, offset, len, output, col_idx)?,
            DataType::UInt32 => copy_prim::<UInt32Type>(col, offset, len, output, col_idx)?,
            DataType::UInt64 => copy_prim::<UInt64Type>(col, offset, len, output, col_idx)?,
            DataType::Float32 => copy_prim::<Float32Type>(col, offset, len, output, col_idx)?,
            DataType::Float64 => copy_prim::<Float64Type>(col, offset, len, output, col_idx)?,
            DataType::Date32 => {
                let arr = col
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or("expected Date32Array")?;
                let mut vec = output.flat_vector(col_idx);
                // SAFETY: Date32 is i32 days since epoch, matching DuckDB DATE.
                let dst = unsafe { vec.as_mut_slice_with_len::<i32>(len) };
                dst.copy_from_slice(&arr.values()[offset..offset + len]);
                apply_slice_nulls(arr, offset, len, &mut vec);
            }
            DataType::Boolean => {
                let arr = col
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or("expected BooleanArray")?;
                let mut vec = output.flat_vector(col_idx);
                // SAFETY: DuckDB BOOLEAN is 1-byte (0 or 1); writing via u8 avoids &mut [bool] UB.
                {
                    let dst = unsafe { vec.as_mut_slice_with_len::<u8>(len) };
                    for (i, slot) in dst.iter_mut().enumerate() {
                        *slot = u8::from(arr.value(offset + i));
                    }
                }
                apply_slice_nulls(arr, offset, len, &mut vec);
            }
            DataType::Utf8View => {
                let arr = col
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or("expected StringViewArray")?;
                let mut vec = output.flat_vector(col_idx);
                let views = &arr.views()[offset..offset + len];
                if arr.data_buffers().is_empty() {
                    // Fast inline German-string path: when `data_buffers()` is empty, every view is
                    // `<= 12` bytes (`[len: u32, inlined: [u8; 12]]`), which is bit-for-bit identical
                    // to `duckdb_string_t`'s inline union representation!
                    // SAFETY: `duckdb_string_t` is 16 bytes with 8-byte C alignment; using `[u8; 16]`
                    // (`align == 1`) avoids 16-byte `u128` alignment UB on 8-byte-aligned vectors.
                    let dst = unsafe { vec.as_mut_slice_with_len::<[u8; 16]>(len) };
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            views.as_ptr().cast::<[u8; 16]>(),
                            dst.as_mut_ptr(),
                            len,
                        );
                    }
                    apply_slice_nulls(arr, offset, len, &mut vec);
                } else {
                    let has_nulls = arr
                        .nulls()
                        .is_some_and(|n| n.slice(offset, len).null_count() > 0);
                    for (i, &raw_view) in views.iter().enumerate() {
                        if has_nulls && arr.is_null(offset + i) {
                            vec.set_null(i);
                        } else if (raw_view as u32) <= 12 {
                            // SAFETY: `duckdb_string_t` is 16 bytes; `[u8; 16]` has `align == 1`.
                            unsafe {
                                vec.as_mut_slice_with_len::<[u8; 16]>(len)[i] =
                                    raw_view.to_ne_bytes();
                            }
                        } else {
                            vec.insert(i, arr.value(offset + i));
                        }
                    }
                }
            }
            DataType::Utf8 => {
                let arr = col
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("expected StringArray")?;
                let mut vec = output.flat_vector(col_idx);
                let has_nulls = arr
                    .nulls()
                    .is_some_and(|n| n.slice(offset, len).null_count() > 0);
                for i in 0..len {
                    if has_nulls && arr.is_null(offset + i) {
                        vec.set_null(i);
                    } else {
                        vec.insert(i, arr.value(offset + i));
                    }
                }
            }
            DataType::LargeUtf8 => {
                let arr = col
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or("expected LargeStringArray")?;
                let mut vec = output.flat_vector(col_idx);
                let has_nulls = arr
                    .nulls()
                    .is_some_and(|n| n.slice(offset, len).null_count() > 0);
                for i in 0..len {
                    if has_nulls && arr.is_null(offset + i) {
                        vec.set_null(i);
                    } else {
                        vec.insert(i, arr.value(offset + i));
                    }
                }
            }
            _ => {
                let sliced = col.slice(offset, len);
                let mut slot = ChunkColumnSlot {
                    chunk: output,
                    col_idx,
                };
                write_arrow_array_to_vector(&sliced, &mut slot)?;
            }
        }
    }
    output.set_len(len);
    Ok(())
}

fn copy_prim<P: ArrowPrimitiveType>(
    col: &Arc<dyn Array>,
    offset: usize,
    len: usize,
    output: &mut DataChunkHandle,
    col_idx: usize,
) -> Result<(), Box<dyn Error>> {
    let arr = col
        .as_any()
        .downcast_ref::<PrimitiveArray<P>>()
        .ok_or("unexpected PrimitiveArray type")?;
    let mut vec = output.flat_vector(col_idx);
    // SAFETY: Caller matched DataType to P::Native, which has identical layout in DuckDB FlatVector.
    let dst = unsafe { vec.as_mut_slice_with_len::<P::Native>(len) };
    dst.copy_from_slice(&arr.values()[offset..offset + len]);
    apply_slice_nulls(arr, offset, len, &mut vec);
    Ok(())
}

fn parse_filter_clauses(
    s: &str,
    schema: &SchemaRef,
) -> Result<Vec<ParsedFilterClause>, Box<dyn Error>> {
    use vortex_array::scalar::Scalar;
    let mut parts = Vec::new();
    for raw in s.split(" AND ") {
        let clause = raw.trim();
        if clause.is_empty() {
            continue;
        }
        let (op_str, op) = if clause.contains(">=") {
            (">=", CompareOperator::Gte)
        } else if clause.contains("<=") {
            ("<=", CompareOperator::Lte)
        } else if clause.contains("!=") {
            ("!=", CompareOperator::NotEq)
        } else if clause.contains('>') {
            (">", CompareOperator::Gt)
        } else if clause.contains('<') {
            ("<", CompareOperator::Lt)
        } else if clause.contains('=') {
            ("=", CompareOperator::Eq)
        } else {
            return Err(format!("unsupported filter clause: {clause}").into());
        };
        let (col_name, val_str) = clause
            .split_once(op_str)
            .ok_or_else(|| format!("invalid filter clause: {clause}"))?;
        let col_name = col_name.trim();
        let val_str = val_str.trim().trim_matches('\'');
        let field = schema
            .fields()
            .iter()
            .find(|f| f.name() == col_name)
            .ok_or_else(|| format!("unknown filter column: {col_name}"))?;
        let (raw_lit, float_order) = match field.data_type() {
            DataType::Boolean => (
                Scalar::from(val_str.parse::<bool>()?),
                FloatOrder::TotalOrder,
            ),
            DataType::Int8 => (Scalar::from(val_str.parse::<i8>()?), FloatOrder::TotalOrder),
            DataType::Int16 => (
                Scalar::from(val_str.parse::<i16>()?),
                FloatOrder::TotalOrder,
            ),
            DataType::Int32 | DataType::Date32 => (
                Scalar::from(val_str.parse::<i32>()?),
                FloatOrder::TotalOrder,
            ),
            DataType::Int64 => (
                Scalar::from(val_str.parse::<i64>()?),
                FloatOrder::TotalOrder,
            ),
            DataType::UInt8 => (Scalar::from(val_str.parse::<u8>()?), FloatOrder::TotalOrder),
            DataType::UInt16 => (
                Scalar::from(val_str.parse::<u16>()?),
                FloatOrder::TotalOrder,
            ),
            DataType::UInt32 => (
                Scalar::from(val_str.parse::<u32>()?),
                FloatOrder::TotalOrder,
            ),
            DataType::UInt64 => (
                Scalar::from(val_str.parse::<u64>()?),
                FloatOrder::TotalOrder,
            ),
            DataType::Float32 => (Scalar::from(val_str.parse::<f32>()?), FloatOrder::Ieee754),
            DataType::Float64 => (Scalar::from(val_str.parse::<f64>()?), FloatOrder::Ieee754),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                (Scalar::from(val_str), FloatOrder::TotalOrder)
            }
            other => {
                return Err(format!("unsupported filter column type {other:?}").into());
            }
        };
        parts.push(ParsedFilterClause {
            col_name: col_name.to_owned(),
            op,
            raw_lit,
            float_order,
        });
    }
    Ok(parts)
}

fn bind_filter_clauses(
    clauses: &[ParsedFilterClause],
    root_dtype: &vortex_array::dtype::DType,
) -> Result<Option<BoundExpression>, Box<dyn Error>> {
    use vortex_array::dtype::DType;
    use vortex_array::scalar::Scalar;
    if clauses.is_empty() {
        return Ok(None);
    }
    let mut exprs = Vec::with_capacity(clauses.len());
    for c in clauses {
        let col_expr = bound::col(c.col_name.as_str(), root_dtype.clone());
        let col_nonnull = col_expr.dtype().as_nonnullable();
        let aligned_lit = match &col_nonnull {
            DType::Extension(ext_dt) => {
                let storage_target = ext_dt.storage_dtype().as_nonnullable();
                let storage_val = if c.raw_lit.dtype() == &storage_target {
                    c.raw_lit.clone()
                } else {
                    c.raw_lit.cast(&storage_target)?
                };
                Scalar::extension_ref(ext_dt.clone(), storage_val)
            }
            target if c.raw_lit.dtype() == target => c.raw_lit.clone(),
            target => c.raw_lit.cast(target)?,
        };
        exprs.push(bound::compare_with_mode(
            c.op,
            ScalarCompareMode::new(c.float_order),
            col_expr,
            bound::lit(aligned_lit),
        ));
    }
    Ok(bound::and_collect(exprs))
}
