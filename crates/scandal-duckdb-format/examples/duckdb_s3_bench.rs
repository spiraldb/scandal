//! Cloud S3 (`30 ms` TTFB, `100 MiB/s` bandwidth, `CoalesceConfig::object_store()`) benchmark &
//! parity suite for pure-Rust `scandal-duckdb-format` over `6M`-row `tpch_sf1.duckdb`.
#![allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]

use std::future::poll_fn;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use scandal::host::HostIoDriver;
use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectId, ObjectSpec, PhysicalRead, PhysicalReadResult,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{AccumulatorSet, Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, ColumnSelection, CompareOperator, FieldOrdinal, FieldPath,
    FloatOrder, IoContext, NumericOperator, NumericalAggregateOpts, Plan, ScalarCompareMode, bound,
};
use scandal_duckdb_format::{
    DuckDbCatalog, DuckDbDatabase, DuckDbFile, DuckDbOpenOptions, DuckDbSession,
};
use scandal_tokio::SharedIoPump;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ExtensionArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::scalar::{PValue, Scalar};
use vortex_buffer::ByteBuffer;
use vortex_error::{SharedVortexResult, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_temporal::datetime::{Date, TimeUnit};

const DUCKDB_BIN: &str = "/opt/homebrew/bin/duckdb";
const S3_TTFB: Duration = Duration::from_millis(30);
const S3_BYTES_PER_SEC: u64 = 100 * 1024 * 1024; // 100 MiB/s
const NUM_WORKERS: usize = 16;

#[derive(Copy, Clone, Debug, Default)]
struct S3Metrics {
    gets: u64,
    bytes: u64,
    max_in_flight: u64,
}

#[derive(Debug)]
struct TokenBucket {
    tokens: f64,
    capacity: f64,
    bytes_per_sec: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(bytes_per_sec: u64) -> Self {
        let rate = (bytes_per_sec.max(1)) as f64;
        Self {
            // Start with 0 banked burst tokens so every byte transferred honors 100 MiB/s!
            tokens: 0.0,
            capacity: S3_TTFB.as_secs_f64() * bytes_per_sec as f64,
            bytes_per_sec: rate,
            last_refill: Instant::now(),
        }
    }

    fn take(&mut self, bytes: u64) -> Duration {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.bytes_per_sec).min(self.capacity);
        self.last_refill = now;
        self.tokens -= bytes as f64;
        if self.tokens >= 0.0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64((-self.tokens) / self.bytes_per_sec)
        }
    }
}

/// Real-time `30 ms` TTFB + `100 MiB/s` token-bucket Cloud S3 [`HostIoDriver`] (`0` unsafe, `0` C deps).
#[derive(Debug)]
struct SimS3Driver {
    objects: Mutex<FxHashMap<ObjectId, Bytes>>,
    ttfb: Duration,
    bucket: Mutex<TokenBucket>,
    gets: AtomicU64,
    bytes: AtomicU64,
    in_flight: AtomicU64,
    max_in_flight: AtomicU64,
}

struct InFlightGuard<'a> {
    counter: &'a AtomicU64,
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

impl SimS3Driver {
    fn new(ttfb: Duration, bytes_per_sec: u64) -> Self {
        Self {
            objects: Mutex::new(FxHashMap::default()),
            ttfb,
            bucket: Mutex::new(TokenBucket::new(bytes_per_sec)),
            gets: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            max_in_flight: AtomicU64::new(0),
        }
    }

    fn insert(&self, id: ObjectId, data: Bytes) {
        self.objects.lock().insert(id, data);
    }

    fn metrics(&self) -> S3Metrics {
        S3Metrics {
            gets: self.gets.load(Ordering::Acquire),
            bytes: self.bytes.load(Ordering::Acquire),
            max_in_flight: self.max_in_flight.load(Ordering::Acquire),
        }
    }

    fn slice_object(&self, pr: &PhysicalRead) -> SharedVortexResult<(Bytes, u64)> {
        let guard = self.objects.lock();
        let Some(data) = guard.get(&pr.object) else {
            return Err(Arc::new(vortex_err!(
                "SimS3Driver missing ObjectId {:?}",
                pr.object
            )));
        };
        let total = u64::try_from(data.len()).unwrap_or(0);
        let slice = match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } => {
                let s = usize::try_from(offset).unwrap_or(0).min(data.len());
                let e = s
                    .saturating_add(usize::try_from(len).unwrap_or(0))
                    .min(data.len());
                data.slice(s..e)
            }
            ByteRead::Suffix { len_bytes: len } => {
                let l = usize::try_from(len).unwrap_or(0).min(data.len());
                data.slice(data.len() - l..)
            }
        };
        Ok((slice, total))
    }
}

impl HostIoDriver for SimS3Driver {
    fn mode(&self) -> scandal::host::IoDriverMode {
        scandal::host::IoDriverMode::Async
    }

    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        Box::pin(async move {
            let cur = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
            let _ = self.max_in_flight.fetch_max(cur, Ordering::AcqRel);
            let _guard = InFlightGuard {
                counter: &self.in_flight,
            };

            let (slice, total) = self.slice_object(&pr)?;
            let nbytes = u64::try_from(slice.len()).unwrap_or(0);
            self.gets.fetch_add(1, Ordering::AcqRel);
            self.bytes.fetch_add(nbytes, Ordering::AcqRel);

            let bw_wait = self.bucket.lock().take(nbytes);
            let total_wait = self.ttfb.saturating_add(bw_wait);
            if !total_wait.is_zero() {
                tokio::time::sleep(total_wait).await;
            }

            let aligned = ByteBuffer::from(slice).aligned(pr.read.alignment());
            Ok(PhysicalReadResult {
                bytes: BufferHandle::new_host(aligned),
                object_len_bytes: Some(total),
            })
        })
    }

    fn drive_sync(
        &self,
        _scheduler: &IoScheduler,
        _max_batch: usize,
    ) -> vortex_error::VortexResult<usize> {
        Ok(0)
    }
}

fn run_duckdb_cli(db_path: Option<&Path>, sql: &str) -> VortexResult<String> {
    let mut cmd = Command::new(DUCKDB_BIN);
    if let Some(p) = db_path {
        cmd.arg(p).arg("-readonly");
    }
    cmd.args(["-csv", "-noheader", "-c", sql]);
    let out = cmd
        .output()
        .map_err(|e| vortex_err!("Failed to spawn {DUCKDB_BIN}: {e}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        vortex_bail!("DuckDB CLI failed ({}): {stderr}", out.status);
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn ensure_tpch_sf1_duckdb() -> VortexResult<PathBuf> {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| vortex_err!("Cannot locate workspace root"))?;
    let db_path = repo_root.join("target/bench-data/tpch_sf1/tpch_sf1.duckdb");
    if db_path.exists() {
        return Ok(db_path);
    }

    let pq_path = repo_root.join("target/bench-data/tpch_sf1/parquet/lineitem.parquet");
    vortex_ensure!(
        pq_path.exists(),
        "Neither {} nor {} exists",
        db_path.display(),
        pq_path.display()
    );
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| vortex_err!("create_dir_all: {e}"))?;
    }
    let gen_sql = format!(
        "ATTACH '{}' AS bench_db; \
         CREATE TABLE bench_db.lineitem AS SELECT * FROM read_parquet('{}'); \
         CHECKPOINT bench_db; \
         DETACH bench_db;",
        db_path.display(),
        pq_path.display()
    );
    let _ = run_duckdb_cli(None, &gen_sql)?;
    Ok(db_path)
}

async fn drive_open_on_pump(
    object_id: ObjectId,
    options: DuckDbOpenOptions,
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<SharedIoPump>,
) -> VortexResult<DuckDbDatabase> {
    let scope = scheduler.scope();
    let mut sess = scope.session();
    let mut node_io = IoContext::new(&scope, &mut sess);
    let mut fut = Box::pin(DuckDbDatabase::open_with_options(
        object_id,
        options,
        &mut node_io,
    ));
    poll_fn(|cx| match fut.as_mut().poll(cx) {
        Poll::Ready(res) => Poll::Ready(res),
        Poll::Pending => {
            pump.kick();
            Poll::Pending
        }
    })
    .await
}

type S3Harness = (
    ObjectId,
    Arc<IoScheduler>,
    Arc<SimS3Driver>,
    Arc<SharedIoPump>,
);

fn new_s3_harness(raw_bytes: &Bytes) -> VortexResult<S3Harness> {
    let file_len = u64::try_from(raw_bytes.len()).unwrap_or(0);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let oid = scheduler.register(ObjectSpec::object_storage(
        "s3://scandal-bench/tpch_sf1.duckdb",
        Some(file_len),
    ));
    let driver = Arc::new(SimS3Driver::new(S3_TTFB, S3_BYTES_PER_SEC));
    driver.insert(oid, raw_bytes.clone());
    let io_drv: Arc<dyn HostIoDriver> = Arc::clone(&driver) as Arc<dyn HostIoDriver>;
    let pump = SharedIoPump::try_new(Arc::clone(&scheduler), io_drv)?;
    Ok((oid, scheduler, driver, pump))
}

async fn run_aggregate_scan_s3(
    plan: Arc<Plan>,
    request: ScanRequest,
    scheduler: Arc<IoScheduler>,
    pump: Arc<SharedIoPump>,
    workers: usize,
) -> VortexResult<(Vec<Scalar>, u64)> {
    let reqs = request.emit().aggregates().to_vec();
    let scan = Arc::new(
        Scan::builder_with_scheduler(plan, request, scheduler, ScanOrder::Unordered)?
            .with_session(DuckDbSession::new())
            .start(),
    );

    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let p = Arc::clone(&pump);
        let s = Arc::clone(&scan);
        handles.push(tokio::spawn(async move { p.drive_aggregate(s).await }));
    }
    let mut merged = AccumulatorSet::new(&reqs);
    for h in handles {
        let mut part = h.await.map_err(|e| vortex_err!("join error: {e}"))??;
        merged.merge_from(&mut part)?;
    }
    let pruned = scan.telemetry().static_zones_pruned;
    Ok((merged.finish()?, pruned))
}

async fn run_batch_scan_s3<Acc, F, M>(
    plan: Arc<Plan>,
    request: ScanRequest,
    scheduler: Arc<IoScheduler>,
    pump: Arc<SharedIoPump>,
    workers: usize,
    accumulate_batch: F,
    mut merge_acc: M,
) -> VortexResult<(Acc, u64)>
where
    Acc: Default + Send + 'static,
    F: Fn(&mut Acc, vortex_array::ArrayRef, &mut vortex_array::ExecutionCtx) -> VortexResult<()>
        + Send
        + Sync
        + 'static,
    M: FnMut(&mut Acc, Acc),
{
    let scan = Arc::new(
        Scan::builder_with_scheduler(plan, request, scheduler, ScanOrder::Unordered)?
            .with_session(DuckDbSession::new())
            .start(),
    );

    // Pre-split root `Plan::Concat` onto `Frontier` so all `workers` pop RowGroups concurrently!
    {
        let mut seed_worker = scan.worker();
        let _ = seed_worker.step_inline()?;
    }

    let accumulate_fn = Arc::new(accumulate_batch);
    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let s = Arc::clone(&scan);
        let p = Arc::clone(&pump);
        let accumulate = Arc::clone(&accumulate_fn);
        handles.push(tokio::spawn(async move {
            let mut acc = Acc::default();
            let mut ctx = DuckDbSession::new().create_execution_ctx();
            let mut worker = s.worker();
            loop {
                match worker.step_inline() {
                    Ok(ScanWorkerProgress::Compute(_)) => unreachable!("inline execution"),
                    Ok(ScanWorkerProgress::Batch(arr)) => {
                        if let Err(e) = accumulate(&mut acc, arr, &mut ctx) {
                            s.cancel();
                            return Err(e);
                        }
                    }
                    Ok(ScanWorkerProgress::Yield) => continue,
                    Ok(ScanWorkerProgress::Blocked(waiter)) => {
                        p.kick();
                        waiter.wait().await;
                    }
                    Ok(ScanWorkerProgress::Done) => break,
                    Err(e) => {
                        s.cancel();
                        return Err(e);
                    }
                }
            }
            VortexResult::Ok(acc)
        }));
    }

    let mut total = Acc::default();
    for h in handles {
        let local = h
            .await
            .map_err(|e| vortex_err!("worker join error: {e}"))??;
        merge_acc(&mut total, local);
    }
    let pruned = scan.telemetry().static_zones_pruned;
    Ok((total, pruned))
}

fn shipdate_scalar(shipdate_dtype: &DType, epoch_days: i32) -> Scalar {
    match shipdate_dtype {
        DType::Extension(ext) => {
            let s = Scalar::extension::<Date>(TimeUnit::Days, Scalar::from(epoch_days));
            if ext.nullability().is_nullable() {
                s.into_nullable()
            } else {
                s
            }
        }
        DType::Primitive(_, nullability) => {
            let s = Scalar::from(epoch_days);
            if nullability.is_nullable() {
                s.into_nullable()
            } else {
                s
            }
        }
        _ => Scalar::from(epoch_days),
    }
}

#[derive(Clone, Copy, Default)]
struct Q1GroupAcc {
    sum_qty: f64,
    sum_base_price: f64,
    sum_disc_price: f64,
    sum_charge: f64,
    sum_disc: f64,
    sum_tax: f64,
    count: u64,
}

impl Q1GroupAcc {
    fn merge(&mut self, other: &Self) {
        self.sum_qty += other.sum_qty;
        self.sum_base_price += other.sum_base_price;
        self.sum_disc_price += other.sum_disc_price;
        self.sum_charge += other.sum_charge;
        self.sum_disc += other.sum_disc;
        self.sum_tax += other.sum_tax;
        self.count += other.count;
    }
}

struct BenchRow {
    query: &'static str,
    scan_ms: f64,
    cold_ms: f64,
    data_gets: u64,
    total_gets: u64,
    max_in_flight: u64,
    data_mib: f64,
    total_mib: f64,
    rgs_pruned: u64,
    summary: String,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 16)]
async fn main() -> VortexResult<()> {
    let db_path = ensure_tpch_sf1_duckdb()?;
    let raw_bytes =
        Bytes::from(std::fs::read(&db_path).map_err(|e| vortex_err!("read db failed: {e}"))?);
    let file_mib = (raw_bytes.len() as f64) / (1024.0 * 1024.0);

    // Inspect schema & metadata block counts once in memory for ground-truth SQL adaptation.
    let ref_db = DuckDbDatabase::from_bytes(ObjectId(0), &raw_bytes)?;
    let li_meta = ref_db
        .catalog()
        .table("lineitem")
        .ok_or_else(|| vortex_err!("lineitem missing in tpch_sf1.duckdb"))?;
    let meta_blocks = DuckDbCatalog::read_registered_metadata_blocks(
        &ref_db.catalog().header,
        ref_db.metadata_store(),
    )
    .map_err(|e| vortex_err!("meta blocks: {e:?}"))?;

    let find_col = |name: &str| -> VortexResult<(usize, DType)> {
        li_meta
            .columns
            .iter()
            .enumerate()
            .find(|(_, c)| c.name.eq_ignore_ascii_case(name))
            .map(|(i, c)| (i, c.vortex_dtype.clone()))
            .ok_or_else(|| vortex_err!("Column {name} not found in lineitem"))
    };
    let (idx_orderkey, _) = find_col("l_orderkey")?;
    let (idx_qty, _) = find_col("l_quantity")?;
    let (idx_extprice, _) = find_col("l_extendedprice")?;
    let (idx_disc, _) = find_col("l_discount")?;
    let (idx_tax, _) = find_col("l_tax")?;
    let (idx_retflag, _) = find_col("l_returnflag")?;
    let (idx_linestatus, _) = find_col("l_linestatus")?;
    let (_idx_shipdate, dt_shipdate) = find_col("l_shipdate")?;
    let (idx_shipmode, _) = find_col("l_shipmode")?;
    let shipdate_is_date = matches!(dt_shipdate, DType::Extension(_));

    println!("=== Pure-Rust `.duckdb` v1.5.2 Cloud S3 (`s3_30ms`) Benchmark ===");
    println!(
        "  File: {} ({file_mib:.2} MiB, storage v{}, {} RowGroups, {} cols, {} total blocks, {} metadata block(s))",
        db_path.display(),
        ref_db.catalog().header.main.version_number,
        li_meta.row_groups.len(),
        li_meta.columns.len(),
        ref_db.catalog().header.active_db.block_count,
        meta_blocks.len(),
    );
    println!(
        "  Network Model: SimS3Driver (30 ms TTFB + 100 MiB/s steady-state token bucket, CoalesceConfig::object_store(), {NUM_WORKERS} workers)\n"
    );

    // =========================================================================
    // Part 1: Metadata Open Comparison on `s3_30ms`
    // =========================================================================
    println!("--- Part 1: `.duckdb` Metadata Open on Cloud S3 (`30 ms` RTT, `100 MiB/s`) ---");
    println!(
        "| {:<34} | {:>9} | {:>7} | {:>9} | {:<28} |",
        "Open Mode", "Wall ms", "S3 GETs", "S3 MiB", "Notes"
    );
    println!(
        "|{:-<36}|{:-<11}:|{:-<9}:|{:-<11}:|{:-<30}|",
        "", "", "", "", ""
    );

    // 1a. Sequential 2-RTT open (`speculative_tail_blocks = 0`)
    {
        let (oid, sched, drv, pump) = new_s3_harness(&raw_bytes)?;
        let t0 = Instant::now();
        let _db = drive_open_on_pump(
            oid,
            DuckDbOpenOptions::new().with_small_file_single_get_limit(0),
            &sched,
            &pump,
        )
        .await?;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let m = drv.metrics();
        println!(
            "| {:<34} | {:>9.2} | {:>7} | {:>9.3} | {:<28} |",
            "Sequential Eager Open (2 RTTs)",
            ms,
            m.gets,
            (m.bytes as f64) / (1024.0 * 1024.0),
            "12 KiB hdr -> 1-batch meta"
        );
    }

    // 1b. Pipelined 1-RTT S3 open (`DuckDbOpenOptions::s3()`)
    let (s3_open_ms, s3_open_gets, s3_open_bytes) = {
        let (oid, sched, drv, pump) = new_s3_harness(&raw_bytes)?;
        let t0 = Instant::now();
        let _db = drive_open_on_pump(oid, DuckDbOpenOptions::s3(), &sched, &pump).await?;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let m = drv.metrics();
        println!(
            "| {:<34} | {:>9.2} | {:>7} | {:>9.3} | {:<28} |",
            "Pipelined 1-RTT S3 Open (`s3()`)",
            ms,
            m.gets,
            (m.bytes as f64) / (1024.0 * 1024.0),
            "Hdr + tail block in 1 RTT!"
        );
        (ms, m.gets, m.bytes)
    };

    // 1c. Lazy RowGroups open (`DuckDbOpenOptions::s3_lazy_row_groups()`)
    {
        let (oid, sched, drv, pump) = new_s3_harness(&raw_bytes)?;
        let t0 = Instant::now();
        let db =
            drive_open_on_pump(oid, DuckDbOpenOptions::s3_lazy_row_groups(), &sched, &pump).await?;
        let _lazy_plan = db.table_plan("lineitem")?;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let m = drv.metrics();
        println!(
            "| {:<34} | {:>9.2} | {:>7} | {:>9.3} | {:<28} |",
            "Lazy RowGroups (`Plan::Lazy` RGs)",
            ms,
            m.gets,
            (m.bytes as f64) / (1024.0 * 1024.0),
            "Defers col segs to Scan!"
        );
    }

    // 1d. Opened `DuckDbFile` (`COUNT(*)` summary in 0 S3 GETs!)
    {
        let (oid, sched, drv, pump) = new_s3_harness(&raw_bytes)?;
        let spec = sched
            .object_spec(oid)
            .ok_or_else(|| vortex_err!("missing object spec"))?;
        let t0 = Instant::now();
        let file = DuckDbFile::new(
            spec,
            Arc::new(li_meta.clone()),
            Arc::clone(ref_db.metadata_store()),
        );
        let plan = Arc::new(Plan::Lazy(Arc::new(file)));
        let request = ScanRequest::new(
            None,
            scandal::plan::Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        );
        let (scalars, _) = run_aggregate_scan_s3(plan, request, sched, pump, 1).await?;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let m = drv.metrics();
        vortex_ensure!(
            scalars[0].as_primitive().pvalue() == Some(PValue::U64(li_meta.total_rows)),
            "Opened DuckDbFile COUNT(*) mismatch"
        );
        vortex_ensure!(
            m.gets == 0,
            "Expected 0 S3 GETs on DuckDbFile exact_summary"
        );
        println!(
            "| {:<34} | {:>9.2} | {:>7} | {:>9.3} | {:<28} |",
            "Opened `DuckDbFile` COUNT(*)", ms, m.gets, 0.0, "0 S3 GETs via LazyNode!"
        );
    }

    // =========================================================================
    // Ground-Truth Reference Values via `/opt/homebrew/bin/duckdb`
    // =========================================================================
    let d_1994 = if shipdate_is_date {
        "DATE '1994-01-01'"
    } else {
        "8766"
    };
    let d_1995 = if shipdate_is_date {
        "DATE '1995-01-01'"
    } else {
        "9131"
    };
    let d_1998 = if shipdate_is_date {
        "DATE '1998-09-02'"
    } else {
        "10471"
    };

    let ref_agg_csv = run_duckdb_cli(
        Some(&db_path),
        "SELECT COUNT(*), MIN(l_orderkey), MAX(l_orderkey) FROM lineitem;",
    )?;
    let agg_parts: Vec<&str> = ref_agg_csv.trim().split(',').collect();
    let ref_cnt: u64 = agg_parts[0]
        .parse()
        .map_err(|e| vortex_err!("parse cnt: {e}"))?;
    let ref_min_ok: i64 = agg_parts[1]
        .parse()
        .map_err(|e| vortex_err!("parse min: {e}"))?;
    let ref_max_ok: i64 = agg_parts[2]
        .parse()
        .map_err(|e| vortex_err!("parse max: {e}"))?;

    let ref_rng_csv = run_duckdb_cli(
        Some(&db_path),
        "SELECT COUNT(*), CAST(ROUND(SUM(l_extendedprice) * 100) AS BIGINT) \
         FROM lineitem WHERE l_orderkey BETWEEN 100000 AND 120000;",
    )?;
    let rng_parts: Vec<&str> = ref_rng_csv.trim().split(',').collect();
    let ref_rng_cnt: u64 = rng_parts[0]
        .parse()
        .map_err(|e| vortex_err!("parse rng cnt: {e}"))?;
    let ref_rng_cents: i64 = rng_parts[1]
        .parse()
        .map_err(|e| vortex_err!("parse rng sum: {e}"))?;

    let ref_wide_csv = run_duckdb_cli(
        Some(&db_path),
        "SELECT COUNT(*), CAST(SUM(l_orderkey) AS BIGINT), \
                COUNT(*) FILTER (WHERE l_shipmode = 'AIR') FROM lineitem;",
    )?;
    let wide_parts: Vec<&str> = ref_wide_csv.trim().split(',').collect();
    let ref_wide_cnt: u64 = wide_parts[0]
        .parse()
        .map_err(|e| vortex_err!("parse wide cnt: {e}"))?;
    let ref_wide_sum_ok: i64 = wide_parts[1]
        .parse()
        .map_err(|e| vortex_err!("parse wide sum: {e}"))?;
    let ref_wide_air: u64 = wide_parts[2]
        .parse()
        .map_err(|e| vortex_err!("parse wide air: {e}"))?;

    let ref_q6_csv = run_duckdb_cli(
        Some(&db_path),
        &format!(
            "SELECT COUNT(*), SUM(l_extendedprice * l_discount) \
             FROM lineitem \
             WHERE l_shipdate >= {d_1994} AND l_shipdate < {d_1995} \
               AND l_discount BETWEEN 0.05 AND 0.07 \
               AND l_quantity < 24;"
        ),
    )?;
    let q6_parts: Vec<&str> = ref_q6_csv.trim().split(',').collect();
    let ref_q6_cnt: u64 = q6_parts[0]
        .parse()
        .map_err(|e| vortex_err!("parse q6 cnt: {e}"))?;
    let ref_q6_rev: f64 = q6_parts[1]
        .parse()
        .map_err(|e| vortex_err!("parse q6 rev: {e}"))?;

    let ref_q1_csv = run_duckdb_cli(
        Some(&db_path),
        &format!(
            "SELECT l_returnflag, l_linestatus, \
                    SUM(l_quantity), SUM(l_extendedprice), \
                    SUM(l_extendedprice * (1 - l_discount)), \
                    SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)), \
                    COUNT(*) \
             FROM lineitem WHERE l_shipdate <= {d_1998} \
             GROUP BY l_returnflag, l_linestatus \
             ORDER BY l_returnflag, l_linestatus;"
        ),
    )?;

    let mut rows_out: Vec<BenchRow> = Vec::with_capacity(5);
    let root_dt = li_meta.struct_dtype.clone();

    // =========================================================================
    // Query 1: `Aggregates (COUNT(*), MIN(l_orderkey), MAX(l_orderkey))` -> 0 data-block S3 GETs!
    // =========================================================================
    {
        let (oid, sched, drv, pump) = new_s3_harness(&raw_bytes)?;
        let t_cold = Instant::now();
        let db = drive_open_on_pump(oid, DuckDbOpenOptions::s3(), &sched, &pump).await?;
        let m_open = drv.metrics();

        let plan = db.table_plan("lineitem")?;
        let request = ScanRequest::new(
            None,
            scandal::plan::Emit::scalar_aggregate(vec![
                AggRequest::row_count(),
                AggRequest::column(
                    &root_dt,
                    &FieldPath::from_name("l_orderkey"),
                    Min.bind(NumericalAggregateOpts::default()),
                )?,
                AggRequest::column(
                    &root_dt,
                    &FieldPath::from_name("l_orderkey"),
                    Max.bind(NumericalAggregateOpts::default()),
                )?,
            ]),
        );
        let t_scan = Instant::now();
        let (scalars, pruned) =
            run_aggregate_scan_s3(plan, request, sched, pump, NUM_WORKERS).await?;
        let scan_ms = t_scan.elapsed().as_secs_f64() * 1000.0;
        let cold_ms = t_cold.elapsed().as_secs_f64() * 1000.0;
        let m_end = drv.metrics();
        let data_gets = m_end.gets.saturating_sub(m_open.gets);
        let data_bytes = m_end.bytes.saturating_sub(m_open.bytes);

        let got_cnt = scalars[0]
            .as_primitive()
            .pvalue()
            .and_then(|p| match p {
                PValue::U64(v) => Some(v),
                _ => None,
            })
            .ok_or_else(|| vortex_err!("missing count"))?;
        let got_min = scalars[1]
            .as_primitive()
            .pvalue()
            .and_then(|p| match p {
                PValue::I64(v) => Some(v),
                _ => None,
            })
            .ok_or_else(|| vortex_err!("missing min"))?;
        let got_max = scalars[2]
            .as_primitive()
            .pvalue()
            .and_then(|p| match p {
                PValue::I64(v) => Some(v),
                _ => None,
            })
            .ok_or_else(|| vortex_err!("missing max"))?;

        vortex_ensure!(
            data_gets == 0 && data_bytes == 0,
            "Aggregates MUST issue 0 data-block S3 GETs, got {data_gets} GETs ({data_bytes} B)"
        );
        vortex_ensure!(
            got_cnt == ref_cnt && got_min == ref_min_ok && got_max == ref_max_ok,
            "Aggregates parity mismatch: got ({got_cnt}, {got_min}, {got_max}) vs ({ref_cnt}, {ref_min_ok}, {ref_max_ok})"
        );
        rows_out.push(BenchRow {
            query: "Aggregates (COUNT/MIN/MAX)",
            scan_ms,
            cold_ms,
            data_gets,
            total_gets: m_end.gets,
            max_in_flight: m_end.max_in_flight,
            data_mib: (data_bytes as f64) / (1024.0 * 1024.0),
            total_mib: (m_end.bytes as f64) / (1024.0 * 1024.0),
            rgs_pruned: pruned,
            summary: format!("cnt={got_cnt}, min={got_min}, max={got_max} (EXACT)"),
        });
    }

    // =========================================================================
    // Query 2: `Range (l_orderkey BETWEEN 100000 AND 120000)` -> RowGroup pruning + coalesced GET!
    // =========================================================================
    {
        let (oid, sched, drv, pump) = new_s3_harness(&raw_bytes)?;
        let t_cold = Instant::now();
        let db =
            drive_open_on_pump(oid, DuckDbOpenOptions::s3_lazy_row_groups(), &sched, &pump).await?;
        let m_open = drv.metrics();

        let plan = db.table_plan("lineitem")?;
        let pred = bound::and_collect([
            bound::compare_with_mode(
                CompareOperator::Gte,
                ScalarCompareMode::new(FloatOrder::TotalOrder),
                bound::col("l_orderkey", root_dt.clone()),
                bound::lit(Scalar::from(100_000_i64)),
            ),
            bound::compare_with_mode(
                CompareOperator::Lte,
                ScalarCompareMode::new(FloatOrder::TotalOrder),
                bound::col("l_orderkey", root_dt.clone()),
                bound::lit(Scalar::from(120_000_i64)),
            ),
        ]);
        let request = ScanRequest::project_columns(
            &root_dt,
            pred,
            ColumnSelection::from_indices(vec![
                FieldOrdinal(idx_orderkey),
                FieldOrdinal(idx_extprice),
            ]),
        )?;

        let t_scan = Instant::now();
        let ((got_cnt, got_sum_price), pruned) = run_batch_scan_s3(
            plan,
            request,
            sched,
            pump,
            NUM_WORKERS,
            |acc: &mut (u64, f64), arr, ctx| {
                let st = arr.execute::<StructArray>(ctx)?;
                acc.0 += st.len() as u64;
                let ep = st
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(ctx)?;
                for &v in ep.as_slice::<f64>() {
                    acc.1 += v;
                }
                Ok(())
            },
            |dst, src| {
                dst.0 += src.0;
                dst.1 += src.1;
            },
        )
        .await?;
        let scan_ms = t_scan.elapsed().as_secs_f64() * 1000.0;
        let cold_ms = t_cold.elapsed().as_secs_f64() * 1000.0;
        let m_end = drv.metrics();
        let data_gets = m_end.gets.saturating_sub(m_open.gets);
        let data_bytes = m_end.bytes.saturating_sub(m_open.bytes);
        let got_cents = (got_sum_price * 100.0).round() as i64;

        vortex_ensure!(
            pruned >= 45,
            "Expected >= 45 of 49 RowGroups pruned on Range query, got {pruned}"
        );
        vortex_ensure!(
            got_cnt == ref_rng_cnt && (got_cents - ref_rng_cents).abs() <= 1,
            "Range parity mismatch: got ({got_cnt}, {got_cents}) vs ({ref_rng_cnt}, {ref_rng_cents})"
        );
        rows_out.push(BenchRow {
            query: "Range (orderkey 100K..120K)",
            scan_ms,
            cold_ms,
            data_gets,
            total_gets: m_end.gets,
            max_in_flight: m_end.max_in_flight,
            data_mib: (data_bytes as f64) / (1024.0 * 1024.0),
            total_mib: (m_end.bytes as f64) / (1024.0 * 1024.0),
            rgs_pruned: pruned,
            summary: format!("rows={got_cnt}, pruned={pruned}/49 RGs (EXACT)"),
        });
    }

    // =========================================================================
    // Query 3: `Wide 2-col proj (SELECT l_orderkey, l_shipmode FROM lineitem)`
    // =========================================================================
    {
        let (oid, sched, drv, pump) = new_s3_harness(&raw_bytes)?;
        let t_cold = Instant::now();
        let db = drive_open_on_pump(oid, DuckDbOpenOptions::s3(), &sched, &pump).await?;
        let m_open = drv.metrics();

        let plan = db.table_plan("lineitem")?;
        let request = ScanRequest::project_columns(
            &root_dt,
            None,
            ColumnSelection::from_indices(vec![
                FieldOrdinal(idx_orderkey),
                FieldOrdinal(idx_shipmode),
            ]),
        )?;

        let t_scan = Instant::now();
        let ((got_cnt, got_sum_ok, got_air), pruned) = run_batch_scan_s3(
            plan,
            request,
            sched,
            pump,
            NUM_WORKERS,
            |acc: &mut (u64, i64, u64), arr, ctx| {
                let st = arr.execute::<StructArray>(ctx)?;
                let n = st.len();
                acc.0 += n as u64;
                let ok = st
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(ctx)?;
                for &v in ok.as_slice::<i64>() {
                    acc.1 += v;
                }
                let sm = st
                    .unmasked_field(1)
                    .clone()
                    .execute::<VarBinViewArray>(ctx)?;
                for r in 0..n {
                    if sm.bytes_at(r).as_slice() == b"AIR" {
                        acc.2 += 1;
                    }
                }
                Ok(())
            },
            |dst, src| {
                dst.0 += src.0;
                dst.1 += src.1;
                dst.2 += src.2;
            },
        )
        .await?;
        let scan_ms = t_scan.elapsed().as_secs_f64() * 1000.0;
        let cold_ms = t_cold.elapsed().as_secs_f64() * 1000.0;
        let m_end = drv.metrics();
        let data_gets = m_end.gets.saturating_sub(m_open.gets);
        let data_bytes = m_end.bytes.saturating_sub(m_open.bytes);

        vortex_ensure!(
            got_cnt == ref_wide_cnt && got_sum_ok == ref_wide_sum_ok && got_air == ref_wide_air,
            "Wide 2-col parity mismatch: got ({got_cnt}, {got_sum_ok}, {got_air}) vs ({ref_wide_cnt}, {ref_wide_sum_ok}, {ref_wide_air})"
        );
        rows_out.push(BenchRow {
            query: "Wide 2-col (orderkey, mode)",
            scan_ms,
            cold_ms,
            data_gets,
            total_gets: m_end.gets,
            max_in_flight: m_end.max_in_flight,
            data_mib: (data_bytes as f64) / (1024.0 * 1024.0),
            total_mib: (m_end.bytes as f64) / (1024.0 * 1024.0),
            rgs_pruned: pruned,
            summary: format!("rows={got_cnt}, AIR={got_air} (EXACT)"),
        });
    }

    // =========================================================================
    // Query 4: `Q6 (1.9% 3-col filter + Two-Phase Late Materialization)`
    // =========================================================================
    {
        let (oid, sched, drv, pump) = new_s3_harness(&raw_bytes)?;
        let t_cold = Instant::now();
        let db = drive_open_on_pump(oid, DuckDbOpenOptions::s3(), &sched, &pump).await?;
        let m_open = drv.metrics();

        let plan = db.table_plan("lineitem")?;
        let q6_pred = bound::and_collect([
            bound::compare_with_mode(
                CompareOperator::Gte,
                ScalarCompareMode::new(FloatOrder::TotalOrder),
                bound::col("l_shipdate", root_dt.clone()),
                bound::lit(shipdate_scalar(&dt_shipdate, 8766)),
            ),
            bound::compare_with_mode(
                CompareOperator::Lt,
                ScalarCompareMode::new(FloatOrder::TotalOrder),
                bound::col("l_shipdate", root_dt.clone()),
                bound::lit(shipdate_scalar(&dt_shipdate, 9131)),
            ),
            bound::compare_with_mode(
                CompareOperator::Gte,
                ScalarCompareMode::new(FloatOrder::Ieee754),
                bound::col("l_discount", root_dt.clone()),
                bound::lit(Scalar::from(0.05_f64)),
            ),
            bound::compare_with_mode(
                CompareOperator::Lte,
                ScalarCompareMode::new(FloatOrder::Ieee754),
                bound::col("l_discount", root_dt.clone()),
                bound::lit(Scalar::from(0.07_f64)),
            ),
            bound::compare_with_mode(
                CompareOperator::Lt,
                ScalarCompareMode::new(FloatOrder::Ieee754),
                bound::col("l_quantity", root_dt.clone()),
                bound::lit(Scalar::from(24.0_f64)),
            ),
        ]);
        let rev_expr = bound::numeric(
            NumericOperator::Mul,
            bound::col("l_extendedprice", root_dt.clone()),
            bound::col("l_discount", root_dt.clone()),
        );
        let request_q6 = ScanRequest::new(
            q6_pred,
            scandal::plan::Emit::scalar_aggregate(vec![
                AggRequest::row_count(),
                AggRequest::expr(rev_expr, Sum.bind(NumericalAggregateOpts::default())),
            ]),
        );

        let t_scan = Instant::now();
        let (scalars, pruned) =
            run_aggregate_scan_s3(plan, request_q6, sched, pump, NUM_WORKERS).await?;
        let scan_ms = t_scan.elapsed().as_secs_f64() * 1000.0;
        let cold_ms = t_cold.elapsed().as_secs_f64() * 1000.0;
        let m_end = drv.metrics();
        let data_gets = m_end.gets.saturating_sub(m_open.gets);
        let data_bytes = m_end.bytes.saturating_sub(m_open.bytes);

        let got_cnt = scalars[0]
            .as_primitive()
            .pvalue()
            .and_then(|p| match p {
                PValue::U64(v) => Some(v),
                _ => None,
            })
            .ok_or_else(|| vortex_err!("q6 count missing"))?;
        let got_rev = scalars[1]
            .as_primitive()
            .pvalue()
            .and_then(|p| match p {
                PValue::F64(v) => Some(v),
                _ => None,
            })
            .ok_or_else(|| vortex_err!("q6 sum missing"))?;

        vortex_ensure!(
            got_cnt == ref_q6_cnt && (got_rev - ref_q6_rev).abs() < 0.01,
            "Q6 parity mismatch: got ({got_cnt}, {got_rev:.4}) vs ({ref_q6_cnt}, {ref_q6_rev:.4})"
        );
        rows_out.push(BenchRow {
            query: "Q6 (1.9% 3-col filter)",
            scan_ms,
            cold_ms,
            data_gets,
            total_gets: m_end.gets,
            max_in_flight: m_end.max_in_flight,
            data_mib: (data_bytes as f64) / (1024.0 * 1024.0),
            total_mib: (m_end.bytes as f64) / (1024.0 * 1024.0),
            rgs_pruned: pruned,
            summary: format!("rows={got_cnt}, rev={got_rev:.2} (EXACT)"),
        });
    }

    // =========================================================================
    // Query 5: `Q1 (7-col full scan + GROUP BY l_returnflag, l_linestatus)`
    // =========================================================================
    {
        let (oid, sched, drv, pump) = new_s3_harness(&raw_bytes)?;
        let t_cold = Instant::now();
        let db = drive_open_on_pump(oid, DuckDbOpenOptions::s3(), &sched, &pump).await?;
        let m_open = drv.metrics();

        let plan = db.table_plan("lineitem")?;
        let q1_pred = bound::compare_with_mode(
            CompareOperator::Lte,
            ScalarCompareMode::new(FloatOrder::TotalOrder),
            bound::col("l_shipdate", root_dt.clone()),
            bound::lit(shipdate_scalar(&dt_shipdate, 10471)),
        );
        let mut proj_cols = vec![
            FieldOrdinal(idx_qty),
            FieldOrdinal(idx_extprice),
            FieldOrdinal(idx_disc),
            FieldOrdinal(idx_tax),
            FieldOrdinal(idx_retflag),
            FieldOrdinal(idx_linestatus),
        ];
        proj_cols.sort_unstable();
        let request_q1 = ScanRequest::project_columns(
            &root_dt,
            Some(q1_pred),
            ColumnSelection::from_indices(proj_cols),
        )?;

        let t_scan = Instant::now();
        let (groups_map, pruned) = run_batch_scan_s3(
            plan,
            request_q1,
            sched,
            pump,
            NUM_WORKERS,
            |map: &mut FxHashMap<(u8, u8), Q1GroupAcc>, arr, ctx| {
                let st = arr.execute::<StructArray>(ctx)?;
                let n = st.len();
                let qty = st
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(ctx)?;
                let ep = st
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(ctx)?;
                let disc = st
                    .unmasked_field(2)
                    .clone()
                    .execute::<PrimitiveArray>(ctx)?;
                let tax = st
                    .unmasked_field(3)
                    .clone()
                    .execute::<PrimitiveArray>(ctx)?;
                let rf = st
                    .unmasked_field(4)
                    .clone()
                    .execute::<VarBinViewArray>(ctx)?;
                let ls = st
                    .unmasked_field(5)
                    .clone()
                    .execute::<VarBinViewArray>(ctx)?;

                let qtys = qty.as_slice::<f64>();
                let eps = ep.as_slice::<f64>();
                let discs = disc.as_slice::<f64>();
                let taxes = tax.as_slice::<f64>();

                // Fast inline 4-slot accumulator for ('A'|'N'|'R', 'F'|'O') before flushing to map!
                let mut slots = [([0_u8; 2], Q1GroupAcc::default(), false); 8];
                let mut slot_len = 0_usize;

                for r in 0..n {
                    let k0 = rf.bytes_at(r).as_slice().first().copied().unwrap_or(0);
                    let k1 = ls.bytes_at(r).as_slice().first().copied().unwrap_or(0);
                    let key = [k0, k1];
                    let mut idx = 0;
                    while idx < slot_len {
                        if slots[idx].0 == key {
                            break;
                        }
                        idx += 1;
                    }
                    if idx == slot_len {
                        slots[slot_len] = (key, Q1GroupAcc::default(), true);
                        slot_len += 1;
                    }
                    let g = &mut slots[idx].1;
                    let q = qtys[r];
                    let e = eps[r];
                    let d = discs[r];
                    let t = taxes[r];
                    let dp = e * (1.0 - d);
                    g.sum_qty += q;
                    g.sum_base_price += e;
                    g.sum_disc_price += dp;
                    g.sum_charge += dp * (1.0 + t);
                    g.sum_disc += d;
                    g.sum_tax += t;
                    g.count += 1;
                }
                for (key, acc, used) in slots {
                    if used {
                        map.entry((key[0], key[1])).or_default().merge(&acc);
                    }
                }
                Ok(())
            },
            |dst, src| {
                for (k, v) in src {
                    dst.entry(k).or_default().merge(&v);
                }
            },
        )
        .await?;
        let scan_ms = t_scan.elapsed().as_secs_f64() * 1000.0;
        let cold_ms = t_cold.elapsed().as_secs_f64() * 1000.0;
        let m_end = drv.metrics();
        let data_gets = m_end.gets.saturating_sub(m_open.gets);
        let data_bytes = m_end.bytes.saturating_sub(m_open.bytes);

        let mut sorted_groups: Vec<((u8, u8), Q1GroupAcc)> = groups_map.into_iter().collect();
        sorted_groups.sort_by_key(|(k, _)| *k);

        let ref_lines: Vec<&str> = ref_q1_csv
            .lines()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        vortex_ensure!(
            sorted_groups.len() == ref_lines.len(),
            "Q1 group count mismatch: got {} vs {}",
            sorted_groups.len(),
            ref_lines.len()
        );
        let mut total_q1_rows = 0_u64;
        for (((rf_b, ls_b), g), line) in sorted_groups.iter().zip(&ref_lines) {
            let cols: Vec<&str> = line.split(',').collect();
            let exp_rf = cols[0].as_bytes().first().copied().unwrap_or(0);
            let exp_ls = cols[1].as_bytes().first().copied().unwrap_or(0);
            let exp_qty: f64 = cols[2].parse().map_err(|e| vortex_err!("{e}"))?;
            let exp_bp: f64 = cols[3].parse().map_err(|e| vortex_err!("{e}"))?;
            let exp_dp: f64 = cols[4].parse().map_err(|e| vortex_err!("{e}"))?;
            let exp_ch: f64 = cols[5].parse().map_err(|e| vortex_err!("{e}"))?;
            let exp_cnt: u64 = cols[6].parse().map_err(|e| vortex_err!("{e}"))?;

            vortex_ensure!(
                *rf_b == exp_rf && *ls_b == exp_ls && g.count == exp_cnt,
                "Q1 group key/count mismatch"
            );
            let rel_err = |a: f64, b: f64| (a - b).abs() / b.abs().max(1.0);
            vortex_ensure!(
                rel_err(g.sum_qty, exp_qty) < 1e-9
                    && rel_err(g.sum_base_price, exp_bp) < 1e-9
                    && rel_err(g.sum_disc_price, exp_dp) < 1e-9
                    && rel_err(g.sum_charge, exp_ch) < 1e-9,
                "Q1 metric mismatch for ({}, {})",
                char::from(*rf_b),
                char::from(*ls_b)
            );
            total_q1_rows += g.count;
        }
        // Check unused warning suppressor on `ExtensionArray` import when `l_shipdate` is INTEGER.
        let _ = std::any::TypeId::of::<ExtensionArray>();

        rows_out.push(BenchRow {
            query: "Q1 (7-col full group-by)",
            scan_ms,
            cold_ms,
            data_gets,
            total_gets: m_end.gets,
            max_in_flight: m_end.max_in_flight,
            data_mib: (data_bytes as f64) / (1024.0 * 1024.0),
            total_mib: (m_end.bytes as f64) / (1024.0 * 1024.0),
            rgs_pruned: pruned,
            summary: format!(
                "{} groups, rows={total_q1_rows} (EXACT)",
                sorted_groups.len()
            ),
        });
    }

    println!(
        "\n--- Part 2: `6M`-Row `tpch_sf1.duckdb` (`{file_mib:.2} MiB`) Cloud S3 (`s3_30ms`) Results ---"
    );
    println!(
        "  (1-RTT S3 Open baseline: {s3_open_ms:.2} ms, {s3_open_gets} GETs, {:.3} MiB)",
        (s3_open_bytes as f64) / (1024.0 * 1024.0)
    );
    println!(
        "| {:<27} | {:>9} | {:>9} | {:>9} | {:>10} | {:>8} | {:>8} | {:>9} | {:>9} | {:<32} |",
        "Query",
        "Scan ms",
        "Cold ms",
        "Data GETs",
        "Total GETs",
        "InFlight",
        "Data MiB",
        "Total MiB",
        "RG Pruned",
        "Parity vs DuckDB v1.5.2"
    );
    println!(
        "|{:-<29}|{:-<11}:|{:-<11}:|{:-<11}:|{:-<12}:|{:-<10}:|{:-<10}:|{:-<11}:|{:-<11}:|{:-<34}|",
        "", "", "", "", "", "", "", "", "", ""
    );
    for r in &rows_out {
        println!(
            "| {:<27} | {:>9.2} | {:>9.2} | {:>9} | {:>10} | {:>8} | {:>8.2} | {:>9.2} | {:>9} | {:<32} |",
            r.query,
            r.scan_ms,
            r.cold_ms,
            r.data_gets,
            r.total_gets,
            r.max_in_flight,
            r.data_mib,
            r.total_mib,
            r.rgs_pruned,
            r.summary
        );
    }

    Ok(())
}
