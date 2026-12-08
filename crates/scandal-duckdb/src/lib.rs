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
use std::task::{Wake, Waker};

use parking_lot::{Condvar, Mutex};
use rustc_hash::FxHashSet;
use scandal::budget::SegmentBudget;
use scandal::compile::{Blueprint, EvidenceEvaluator};
use scandal::host::{HostIoDriver, IoPumpMode, LocalFileDriver, SharedIoPump};
use scandal::io::{
    IoIntent, IoLimits, IoScheduler, IoScope, IoSession, ObjectId, ObjectIdentity, ObjectSpec,
};
use scandal::kernel::CoalesceConfig;
use scandal::plan::{
    ColMask, EvidenceCost, Field, FieldMask, FieldMaskOps, IoCx, IoRequest, Plan, RowSet,
};
use scandal::scan::{OrderMode, Progress, Scan, Worker};
use scandal_vortex::VortexPlanBuilder;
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
use crate::cache::{
    LoadedSourcePlan, MAX_DUCKDB_SCAN_THREADS, SourceBacking, SourceFormat, shared_session,
};
use crate::filter::ParsedFilterClause;
use crate::http_driver::HttpRangeDriver;

const CONVERSION_CACHE_RESET_INTERVAL: usize = 256;
const DEFAULT_SEGMENT_BUDGET_BYTES: usize = 256 * 1024 * 1024;
const HTTP_MAX_IN_FLIGHT_PER_OBJECT: usize = 64;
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
    format: SourceFormat,
    backing: SourceBacking,
    file_len: u64,
    expected_object_id: ObjectId,
    plan: Arc<Plan>,
    filter_clauses: Vec<ParsedFilterClause>,
}

enum ScanIoMode {
    Local(Arc<LocalFileDriver>),
    Http {
        pump: Arc<SharedIoPump>,
        announce_scope: Option<IoScope>,
    },
}

/// Global init data shared immutably across DuckDB worker threads.
pub struct ScandalInitData {
    scan: Arc<Scan>,
    io: ScanIoMode,
    count_only: bool,
}

impl Drop for ScandalInitData {
    fn drop(&mut self) {
        self.scan.cancel();
        if let ScanIoMode::Http {
            pump,
            announce_scope,
        } = &mut self.io
        {
            drop(announce_scope.take());
            pump.shutdown();
        }
    }
}

#[derive(Default)]
struct BlockLatch {
    ready: Mutex<bool>,
    condvar: Condvar,
}

impl BlockLatch {
    fn reset(&self) {
        *self.ready.lock() = false;
    }

    fn wait(&self) {
        let mut ready = self.ready.lock();
        while !*ready {
            self.condvar.wait(&mut ready);
        }
    }
}

impl Wake for BlockLatch {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *self.ready.lock() = true;
        self.condvar.notify_all();
    }
}

/// Thread-local scan state owned exclusively by one DuckDB worker thread (zero locks).
pub struct LocalScanState {
    worker: Option<Worker>,
    latch: Option<(Arc<BlockLatch>, Waker)>,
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
            latch: None,
            exporter: None,
            pending: Vec::new(),
            cache: ConversionCache::default(),
            batches_exported: 0,
            pending_count_rows: 0,
            done: false,
        }
    }

    fn latch(&mut self) -> &(Arc<BlockLatch>, Waker) {
        self.latch.get_or_insert_with(|| {
            let latch = Arc::new(BlockLatch::default());
            let waker = Waker::from(Arc::clone(&latch));
            (latch, waker)
        })
    }

    fn next_batch(&mut self, init: &ScandalInitData) -> VortexResult<Option<ArrayRef>> {
        if let Some(arr) = self.pending.pop() {
            return Ok(Some(arr));
        }
        if self.done {
            return Ok(None);
        }
        let _ = self.worker.get_or_insert_with(|| init.scan.worker());
        loop {
            let step = {
                let worker = self
                    .worker
                    .as_mut()
                    .ok_or_else(|| vortex_err!("missing local scan worker"))?;
                worker.step()?
            };
            match step {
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
                Progress::Yield => match &init.io {
                    ScanIoMode::Local(driver) => {
                        let _ = driver.drive_sync(init.scan.scheduler(), 32);
                    }
                    ScanIoMode::Http { pump, .. } => {
                        pump.kick();
                    }
                },
                Progress::Blocked(waiter) => match &init.io {
                    ScanIoMode::Local(driver) => {
                        let driven = driver.drive_sync(init.scan.scheduler(), 32);
                        if driven == 0 {
                            let (latch, waker) = self.latch();
                            latch.reset();
                            if !waiter.register(waker.clone())
                                && driver.drive_sync(init.scan.scheduler(), 32) == 0
                            {
                                latch.wait();
                            }
                        }
                    }
                    ScanIoMode::Http { pump, .. } => {
                        pump.kick();
                        let (latch, waker) = self.latch();
                        latch.reset();
                        if !waiter.register(waker.clone()) {
                            pump.kick();
                            latch.wait();
                        }
                    }
                },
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
        format: loaded.format,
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
    let (io_limits, coalesce, max_in_flight) = match &bind.backing {
        SourceBacking::Local(_) => (
            IoLimits::unlimited(),
            CoalesceConfig::nvme(),
            MAX_DUCKDB_SCAN_THREADS,
        ),
        SourceBacking::Http(_) => (
            IoLimits::object_storage(),
            CoalesceConfig::object_store(),
            HTTP_MAX_IN_FLIGHT_PER_OBJECT,
        ),
    };
    let scheduler = Arc::new(IoScheduler::new(io_limits, budget));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named(bind.path.as_str()),
        max_in_flight,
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

    let io = match &bind.backing {
        SourceBacking::Local(f) => {
            let driver = LocalFileDriver::new();
            driver.insert(obj_id, Arc::clone(f), bind.file_len);
            ScanIoMode::Local(Arc::new(driver))
        }
        SourceBacking::Http(url) => {
            let driver = HttpRangeDriver::new();
            driver.insert(obj_id, url.clone(), bind.file_len);
            let driver: Arc<dyn HostIoDriver> = Arc::new(driver);
            let pump = SharedIoPump::new(
                Arc::clone(&scheduler),
                driver,
                IoPumpMode::DedicatedThread,
            );
            let scope = scheduler.scope();
            let mut announce_session = scheduler.session(&scope);
            let staged_prefetch = stage_http_plan_reads(
                bind.format,
                &bind.plan,
                &blueprint,
                &scheduler,
                &mut announce_session,
                &scope,
            )?;
            if staged_prefetch > 0 {
                pump.kick();
            }
            ScanIoMode::Http {
                pump,
                announce_scope: Some(scope),
            }
        }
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
        io,
        count_only,
    })
}

/// Announces surviving-zone reads (and prefetches unfiltered scans) on `scheduler` for remote
/// HTTP/S3 scans so late-materialized filter + payload columns coalesce into single-RTT waves.
/// Returns the number of `IoIntent::Prefetch` reads staged (non-zero when `pump.kick()` should run).
fn stage_http_plan_reads(
    format: SourceFormat,
    plan: &Plan,
    blueprint: &Blueprint,
    scheduler: &Arc<IoScheduler>,
    session: &mut IoSession,
    scope: &IoScope,
) -> VortexResult<usize> {
    let cols = &blueprint.masks.total_cols;
    if cols.is_empty() {
        return Ok(0);
    }
    let unfiltered = blueprint.conjuncts.is_empty();
    match format {
        SourceFormat::Vortex => {
            let _ = VortexPlanBuilder::announce_plan_reads(plan, cols, scheduler, session, scope);
            if unfiltered {
                Ok(VortexPlanBuilder::prefetch_plan_reads(
                    plan, cols, scheduler, session, scope,
                )
                .unwrap_or(0))
            } else {
                Ok(0)
            }
        }
        SourceFormat::Parquet | SourceFormat::DuckDb => {
            let masks = cols.to_field_masks(plan.dtype());
            let mut reqs = Vec::new();
            let mut eval_session = scheduler.session(scope);
            let mut io_cx = IoCx::new(scheduler, &mut eval_session, Some(scope));
            let mut eval_ctx = EvidenceEvaluator::pruning_execution_ctx();
            collect_surviving_plan_targets(
                plan,
                &masks,
                blueprint,
                &mut io_cx,
                &mut eval_ctx,
                &mut reqs,
            )?;
            if reqs.is_empty() {
                return Ok(0);
            }
            let intent = if unfiltered {
                IoIntent::Prefetch
            } else {
                IoIntent::Announce
            };
            let mut seen = FxHashSet::default();
            let mut staged = 0usize;
            for req in reqs {
                if seen.insert(req.target) {
                    let _ = session.submit(req.target, intent);
                    staged += 1;
                }
            }
            scheduler.flush(session, Some(scope));
            Ok(if unfiltered { staged } else { 0 })
        }
    }
}

fn collect_surviving_plan_targets(
    plan: &Plan,
    masks: &[FieldMask],
    blueprint: &Blueprint,
    io_cx: &mut IoCx<'_>,
    eval_ctx: &mut ExecutionCtx,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let n = leaf.row_count();
            if n > 0 {
                leaf.reads(&RowSet::from_range(0..n), out);
            }
            Ok(())
        }
        Plan::List {
            offsets, elements, ..
        } => {
            collect_surviving_plan_targets(
                offsets,
                &[FieldMask::All],
                blueprint,
                io_cx,
                eval_ctx,
                out,
            )?;
            collect_surviving_plan_targets(
                elements,
                &[FieldMask::All],
                blueprint,
                io_cx,
                eval_ctx,
                out,
            )
        }
        Plan::Dict { codes, values, .. } => {
            collect_surviving_plan_targets(
                values,
                &[FieldMask::All],
                blueprint,
                io_cx,
                eval_ctx,
                out,
            )?;
            collect_surviving_plan_targets(
                codes,
                &[FieldMask::All],
                blueprint,
                io_cx,
                eval_ctx,
                out,
            )
        }
        Plan::Struct { fields, .. } => {
            if fields.dtype().is_nullable()
                && let Some(val_plan) = fields.validity()?
            {
                collect_surviving_plan_targets(
                    &val_plan,
                    &[FieldMask::All],
                    blueprint,
                    io_cx,
                    eval_ctx,
                    out,
                )?;
            }
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in fields.fields(masks)? {
                let sub_masks = sf_opt.and_then(|sf| sf.field_name(idx)).map_or_else(
                    || vec![FieldMask::All],
                    |fname| FieldMaskOps::step(masks, &Field::Name(fname.clone())),
                );
                collect_surviving_plan_targets(
                    &child, &sub_masks, blueprint, io_cx, eval_ctx, out,
                )?;
            }
            Ok(())
        }
        Plan::Concat { children, .. } => {
            for child in children {
                collect_surviving_plan_targets(child, masks, blueprint, io_cx, eval_ctx, out)?;
            }
            Ok(())
        }
        Plan::Indexed { data, evidence } => {
            if !blueprint.conjuncts.is_empty()
                && evidence.evidence_cost() == EvidenceCost::InMemory
            {
                let bounds = evidence.zone_bounds();
                if !bounds.is_empty() {
                    for conj in &blueprint.conjuncts {
                        if let Some(proof) = conj.falsify_proof.as_ref()
                            && let Some(Ok(falsified)) = EvidenceEvaluator::eval_proof_now(
                                proof,
                                evidence.as_ref(),
                                &bounds,
                                io_cx,
                                eval_ctx,
                            )
                            && falsified.all_true()
                        {
                            return Ok(());
                        }
                    }
                }
            }
            collect_surviving_plan_targets(data, masks, blueprint, io_cx, eval_ctx, out)
        }
        Plan::Deleted { data, .. } => {
            collect_surviving_plan_targets(data, masks, blueprint, io_cx, eval_ctx, out)
        }
        Plan::Sequence(_) | Plan::Nested(_) | Plan::Lazy(_) => Ok(()),
    }
}
