//! Direct Vortex-to-DuckDB table function integration (`scandal_parquet`, `scandal_vortex`,
//! `scandal_duckdb`) powered by `scandal` and `vortex-duckdb`.
//!
//! Exports Vortex `StructArray` batches directly into DuckDB `DataChunkRef` via
//! `vortex_duckdb`'s `ArrayExporter` (preserving dictionary, constant, run-end, sequence,
//! and zero-copy string-view encodings) with zero Arrow intermediates and zero per-chunk
//! global locks.

mod c_api;
mod cache;
mod filter;
mod http_driver;

use std::sync::Arc;

use scandal::budget::SegmentBudget;
use scandal::compile::Blueprint;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::kernel::CoalesceConfig;
use scandal::plan::{ColMask, Plan};
use scandal::scan::{OrderMode, Progress, Scan, Worker};
use vortex_array::arrays::chunked::ChunkedArrayExt as _;
use vortex_array::arrays::{Chunked, StructArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_duckdb::_benchmarking::{ArrayExporter, ConversionCache};
use vortex_duckdb::duckdb::duckdb_vector_size;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{get_item, pack, root};

pub use vortex_duckdb::duckdb::{
    Connection, ConnectionRef, DataChunk, DataChunkRef, Database, DatabaseRef, ExtractedValue,
    LogicalType, QueryResult,
};

use crate::c_api::{BindInfo, InitInfo, TableFunction, register_table_function};
use crate::cache::{LoadedSourcePlan, MAX_DUCKDB_SCAN_THREADS, SourceBacking, shared_session};
use crate::filter::ParsedFilterClause;
use crate::http_driver::HttpRangeDriver;

const CONVERSION_CACHE_RESET_INTERVAL: usize = 256;
const DEFAULT_SEGMENT_BUDGET_BYTES: usize = 256 * 1024 * 1024;
const ROWS_PER_DUCKDB_THREAD: u64 = 122_880;

/// Registers `scandal_parquet`, `scandal_vortex`, and `scandal_duckdb` table functions on `conn`.
pub fn register_scandal_functions(conn: &ConnectionRef) -> VortexResult<()> {
    register_table_function::<ScandalParquetFn>(conn, "scandal_parquet")?;
    register_table_function::<ScandalVortexFn>(conn, "scandal_vortex")?;
    register_table_function::<ScandalDuckDbFn>(conn, "scandal_duckdb")?;
    Ok(())
}

/// Bind data shared immutably across DuckDB worker threads.
pub struct ScandalBindData {
    path: String,
    backing: SourceBacking,
    file_len: u64,
    expected_object_id: ObjectId,
    plan: Arc<Plan>,
    filter_clauses: Vec<ParsedFilterClause>,
}

/// Global init data shared immutably across DuckDB worker threads.
pub struct ScandalInitData {
    scan: Arc<Scan>,
    io_driver: Arc<dyn HostIoDriver>,
    count_only: bool,
}

/// Thread-local scan state owned exclusively by one DuckDB worker thread (zero locks).
pub struct LocalScanState {
    worker: Option<Worker>,
    exporter: Option<ArrayExporter>,
    pending: Vec<ArrayRef>,
    cache: ConversionCache,
    batches_exported: usize,
    pending_count_rows: usize,
    done: bool,
}

impl LocalScanState {
    fn new() -> Self {
        Self {
            worker: None,
            exporter: None,
            pending: Vec::new(),
            cache: ConversionCache::default(),
            batches_exported: 0,
            pending_count_rows: 0,
            done: false,
        }
    }

    fn next_batch(&mut self, init: &ScandalInitData) -> VortexResult<Option<ArrayRef>> {
        if let Some(arr) = self.pending.pop() {
            return Ok(Some(arr));
        }
        if self.done {
            return Ok(None);
        }
        let worker = self.worker.get_or_insert_with(|| init.scan.worker());
        loop {
            match worker.step()? {
                Progress::Batch(arr) => {
                    if let Some(chunked) = arr.as_opt::<Chunked>() {
                        self.pending.extend(chunked.chunks().into_iter().rev());
                        if let Some(first) = self.pending.pop() {
                            return Ok(Some(first));
                        }
                        continue;
                    }
                    return Ok(Some(arr));
                }
                Progress::Yield => {
                    let _ = init.io_driver.drive_sync(init.scan.scheduler(), 32);
                }
                Progress::Blocked(waiter) => {
                    let driven = init.io_driver.drive_sync(init.scan.scheduler(), 32);
                    if driven == 0 {
                        std::thread::yield_now();
                        drop(waiter);
                    }
                }
                Progress::Done => {
                    self.done = true;
                    return Ok(None);
                }
            }
        }
    }

    fn poll_count_only(
        &mut self,
        init: &ScandalInitData,
        output: &mut DataChunkRef,
    ) -> VortexResult<()> {
        let vec_size = duckdb_vector_size();
        loop {
            if self.pending_count_rows > 0 {
                let take = self.pending_count_rows.min(vec_size);
                self.pending_count_rows -= take;
                output.reset();
                output.set_len(take);
                return Ok(());
            }
            match self.next_batch(init)? {
                Some(arr) => {
                    let n = arr.len();
                    if n == 0 {
                        continue;
                    }
                    let take = n.min(vec_size);
                    self.pending_count_rows = n - take;
                    output.reset();
                    output.set_len(take);
                    return Ok(());
                }
                None => {
                    output.reset();
                    output.set_len(0);
                    return Ok(());
                }
            }
        }
    }

    fn poll_chunk(
        &mut self,
        init: &ScandalInitData,
        output: &mut DataChunkRef,
    ) -> VortexResult<()> {
        if init.count_only {
            return self.poll_count_only(init, output);
        }

        loop {
            if let Some(exporter) = self.exporter.as_mut() {
                if exporter.export(output, None)? {
                    return Ok(());
                }
                self.exporter = None;
            }

            let Some(arr) = self.next_batch(init)? else {
                output.reset();
                output.set_len(0);
                return Ok(());
            };
            if arr.is_empty() {
                continue;
            }

            self.batches_exported += 1;
            if self.batches_exported.is_multiple_of(CONVERSION_CACHE_RESET_INTERVAL) {
                self.cache = ConversionCache::default();
            }

            let mut ctx = ExecutionCtx::new(shared_session().clone());
            let struct_arr = arr.execute::<StructArray>(&mut ctx)?;
            self.exporter = Some(ArrayExporter::try_new(&struct_arr, &self.cache, ctx)?);
        }
    }
}

fn varchar_logical_type() -> VortexResult<LogicalType> {
    LogicalType::try_from(&DType::Utf8(Nullability::NonNullable))
}

struct ScandalParquetFn;
struct ScandalVortexFn;
struct ScandalDuckDbFn;

impl TableFunction for ScandalParquetFn {
    type BindData = ScandalBindData;
    type InitData = ScandalInitData;
    type LocalInitData = LocalScanState;

    fn parameters() -> VortexResult<Vec<LogicalType>> {
        Ok(vec![varchar_logical_type()?])
    }

    fn named_parameters() -> VortexResult<Vec<(&'static str, LogicalType)>> {
        Ok(vec![("filter", varchar_logical_type()?)])
    }

    fn bind(info: &BindInfo) -> VortexResult<Self::BindData> {
        let path = info.parameter_string(0)?;
        let loaded = LoadedSourcePlan::open_parquet_file(&path)?;
        finish_bind(info, path, loaded)
    }

    fn init(info: &InitInfo, bind: &Self::BindData) -> VortexResult<Self::InitData> {
        init_scan(info, bind)
    }

    fn local_init(_info: &InitInfo, _bind: &Self::BindData) -> VortexResult<Self::LocalInitData> {
        Ok(LocalScanState::new())
    }

    fn func(
        init: &Self::InitData,
        local: &mut Self::LocalInitData,
        output: &mut DataChunkRef,
    ) -> VortexResult<()> {
        local.poll_chunk(init, output)
    }
}

impl TableFunction for ScandalVortexFn {
    type BindData = ScandalBindData;
    type InitData = ScandalInitData;
    type LocalInitData = LocalScanState;

    fn parameters() -> VortexResult<Vec<LogicalType>> {
        Ok(vec![varchar_logical_type()?])
    }

    fn named_parameters() -> VortexResult<Vec<(&'static str, LogicalType)>> {
        Ok(vec![("filter", varchar_logical_type()?)])
    }

    fn bind(info: &BindInfo) -> VortexResult<Self::BindData> {
        let path = info.parameter_string(0)?;
        let loaded = LoadedSourcePlan::open_vortex_file(&path)?;
        finish_bind(info, path, loaded)
    }

    fn init(info: &InitInfo, bind: &Self::BindData) -> VortexResult<Self::InitData> {
        init_scan(info, bind)
    }

    fn local_init(_info: &InitInfo, _bind: &Self::BindData) -> VortexResult<Self::LocalInitData> {
        Ok(LocalScanState::new())
    }

    fn func(
        init: &Self::InitData,
        local: &mut Self::LocalInitData,
        output: &mut DataChunkRef,
    ) -> VortexResult<()> {
        local.poll_chunk(init, output)
    }
}

impl TableFunction for ScandalDuckDbFn {
    type BindData = ScandalBindData;
    type InitData = ScandalInitData;
    type LocalInitData = LocalScanState;

    fn parameters() -> VortexResult<Vec<LogicalType>> {
        Ok(vec![varchar_logical_type()?, varchar_logical_type()?])
    }

    fn named_parameters() -> VortexResult<Vec<(&'static str, LogicalType)>> {
        Ok(vec![("filter", varchar_logical_type()?)])
    }

    fn bind(info: &BindInfo) -> VortexResult<Self::BindData> {
        let path = info.parameter_string(0)?;
        let table_name = info.parameter_string(1)?;
        let loaded = LoadedSourcePlan::open_duckdb_table(&path, &table_name)?;
        finish_bind(info, path, loaded)
    }

    fn init(info: &InitInfo, bind: &Self::BindData) -> VortexResult<Self::InitData> {
        init_scan(info, bind)
    }

    fn local_init(_info: &InitInfo, _bind: &Self::BindData) -> VortexResult<Self::LocalInitData> {
        Ok(LocalScanState::new())
    }

    fn func(
        init: &Self::InitData,
        local: &mut Self::LocalInitData,
        output: &mut DataChunkRef,
    ) -> VortexResult<()> {
        local.poll_chunk(init, output)
    }
}

fn finish_bind(
    info: &BindInfo,
    path: String,
    loaded: LoadedSourcePlan,
) -> VortexResult<ScandalBindData> {
    let root_dtype = loaded.plan.dtype();
    let DType::Struct(struct_fields, _) = root_dtype else {
        vortex_bail!("expected Struct root DType for table plan, got {root_dtype:?}");
    };

    for (name, field_dtype) in struct_fields.names().iter().zip(struct_fields.fields()) {
        let logical = LogicalType::try_from(&field_dtype)?;
        info.add_result_column(name.as_ref(), &logical)?;
    }

    let filter_clauses = match info.named_parameter_string("filter")? {
        Some(ref s) if !s.trim().is_empty() => ParsedFilterClause::parse_all(s, root_dtype)?,
        _ => Vec::new(),
    };

    info.set_cardinality(loaded.plan.row_count(), filter_clauses.is_empty());

    Ok(ScandalBindData {
        path,
        backing: loaded.backing,
        file_len: loaded.file_len,
        expected_object_id: loaded.object_id,
        plan: loaded.plan,
        filter_clauses,
    })
}

fn init_scan(info: &InitInfo, bind: &ScandalBindData) -> VortexResult<ScandalInitData> {
    let root_dtype = bind.plan.dtype();
    let DType::Struct(struct_fields, _) = root_dtype else {
        vortex_bail!("expected Struct root DType for table plan, got {root_dtype:?}");
    };
    let nfields = struct_fields.nfields();

    // Filter out DuckDB virtual columns such as COLUMN_IDENTIFIER_ROW_ID (u64::MAX).
    let col_indices: Vec<usize> = info
        .column_indices()
        .into_iter()
        .filter_map(|i| usize::try_from(i).ok().filter(|&idx| idx < nfields))
        .collect();
    let count_only = col_indices.is_empty();

    let budget = Some(SegmentBudget::new(DEFAULT_SEGMENT_BUDGET_BYTES));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), budget));
    let coalesce = match &bind.backing {
        SourceBacking::Local(_) => CoalesceConfig::nvme(),
        SourceBacking::Http(_) => CoalesceConfig::object_store(),
    };
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named(bind.path.as_str()),
        MAX_DUCKDB_SCAN_THREADS,
        Some(coalesce),
        Some(bind.file_len),
    ));
    if obj_id != bind.expected_object_id {
        vortex_bail!(
            "ObjectId mismatch on cached Plan: expected {:?}, got {:?}",
            bind.expected_object_id,
            obj_id
        );
    }
    let io_driver: Arc<dyn HostIoDriver> = match &bind.backing {
        SourceBacking::Local(f) => {
            let driver = LocalFileDriver::new();
            driver.insert(obj_id, Arc::clone(f), bind.file_len);
            Arc::new(driver)
        }
        SourceBacking::Http(url) => {
            let driver = HttpRangeDriver::new();
            driver.insert(obj_id, url.clone(), bind.file_len);
            Arc::new(driver)
        }
    };

    let bound_filter = ParsedFilterClause::bind_all(&bind.filter_clauses, root_dtype)?;

    let blueprint = if count_only {
        Arc::new(Blueprint::compile(
            root_dtype,
            bound_filter,
            ColMask::from_indices(Vec::new()),
        )?)
    } else if col_indices.len() == nfields
        && col_indices
            .iter()
            .enumerate()
            .all(|(pos, &idx)| pos == idx)
    {
        Arc::new(Blueprint::project_all(root_dtype, bound_filter))
    } else {
        // Emit fields in the exact column order DuckDB expects so `ArrayExporter` writes
        // chunk columns `0..col_indices.len()` directly with zero remapping.
        let mut pack_fields = Vec::with_capacity(col_indices.len());
        for (pos, &field_idx) in col_indices.iter().enumerate() {
            let field_name = struct_fields
                .field_name(field_idx)
                .ok_or_else(|| vortex_err!("column index {field_idx} out of bounds"))?;
            pack_fields.push((format!("c_{pos}"), get_item(field_name.clone(), root())));
        }
        let proj_expr = pack(pack_fields, Nullability::NonNullable).bind(root_dtype)?;
        Arc::new(Blueprint::compile_project(bound_filter, proj_expr))
    };

    let desired_threads = (bind.plan.row_count().div_ceil(ROWS_PER_DUCKDB_THREAD))
        .clamp(1, MAX_DUCKDB_SCAN_THREADS as u64);
    let expected_workers = usize::try_from(desired_threads).unwrap_or(1);

    let scan = Arc::new(
        Scan::open_with_scheduler(
            Arc::clone(&bind.plan),
            blueprint,
            scheduler,
            OrderMode::Unordered,
        )
        .with_session(shared_session().clone())
        .with_expected_workers(expected_workers),
    );

    info.set_max_threads(desired_threads);

    Ok(ScandalInitData {
        scan,
        io_driver,
        count_only,
    })
}
