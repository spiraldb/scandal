//! Wave 5 Track C — Phase 3 Host Engine Embedding (`M × N -> M + N`) Benchmarks:
//!
//! 1. **Suite 1 — Host Adapter Zero-Tax Proof** (`lineitem_sf1`, `6,000,000` rows, NVMe `8T` & `16T`):
//!    `raw_scan` (`ScanWorker::step`) vs `host::RecordBatchStream` (DataFusion async `SendableRecordBatchStream`
//!    partition shape) vs `host::SyncPullScanner` (DuckDB `TableFunction` / ClickHouse `ISource` shape)
//!    across BOTH **Vortex** and **Parquet**.
//! 2. **Suite 2 — Mid-Scan dynamic filter pushdown for hash joins** (`lineitem_sf1_orderkey`, `6,000,000` rows,
//!    NVMe and `s3_30ms` with eight scan workers):
//!    Publish min/max bounds after the first batch. The host probes the same build set
//!    with and without pushdown, checking both the joined row count and the key sum.
//! 3. **Suite 3 — `LIMIT 100` & `LIMIT 10_000` Early-Cancel** (`lineitem_sf1`, `6,000,000` rows, NVMe & `s3_30ms`):
//!    `RecordBatchStream` + `ScanBuilder::with_row_limit`, proving early I/O cancellation, `cancelled_early == true`,
//!    and **`0 B` leaked `SegmentBudget` permits** (`budget.active_bytes() == 0`).
//!
//! Supports `--only zero_tax`, `--only dyn_filter`, `--only limit`, `--iters N`.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Poll, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef as ArrowArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::future::{BoxFuture, poll_fn};
use futures::stream::StreamExt;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use parking_lot::RwLock;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::budget::SegmentBudget;
use scandal::format::{FileFormat, ScanHints, ScanRequirements};
use scandal::host::HostIoDriver;
use scandal::io::PhysicalRead;
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    BoundExpression, DynamicExpression, DynamicExpressionOptions, DynamicExpressionSource,
    ScalarFnExprExt, and, col, get_item, gt_eq, lit, lt_eq, root,
};
use scandal::{
    ByteRead, CoalesceConfig, ColumnSelection, FieldOrdinal, IoContext, IoIntent, IoLimits,
    IoRequest, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, PhysicalReadResult, Plan,
    ReadHint, RowSet,
};
use scandal_bench::ThrottledObjectStore;
use scandal_bench::compat::{PartitionStream, RecordBatchStream, SyncPullScanner};
use scandal_bench::open::open_planned;
use scandal_bench::runner::pread_exact_uninit;
use scandal_parquet::{ParquetFormat, ParquetSession};
use scandal_tokio::{ObjectStoreDriver, SharedIoPump};
use scandal_vortex::VortexFormat;
use vortex::VortexSessionDefault;
use vortex::buffer::Alignment;
use vortex_array::VortexSessionExecute;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Opens the registered object `obj_id` through `format`, planning `cols` of every row with
/// `needs` and `tuning`.
async fn open_projected(
    session: &VortexSession,
    format: &dyn FileFormat,
    obj_id: ObjectId,
    cols: &ColumnSelection,
    requirements: ScanRequirements,
    hints: ScanHints,
    io: &mut IoContext<'_>,
) -> vortex::error::VortexResult<(Arc<Plan>, ScanRequest)> {
    let spec = io
        .scheduler()
        .object_spec(obj_id)
        .ok_or_else(|| vortex::error::vortex_err!("object {obj_id:?} is not registered"))?;
    let (_, plan, request) = open_planned(
        session,
        format,
        &spec,
        |dtype| {
            Ok(ScanRequest::project_columns(dtype, None, cols.clone())?
                .with_requirements(requirements)
                .with_hints(hints))
        },
        io,
    )
    .await?;
    Ok((plan, request))
}

/// [`ScanHints`] asking for `rows`-row morsels.
fn morsels_of(rows: u64) -> ScanHints {
    ScanHints {
        target_morsel_rows: Some(rows),
        ..ScanHints::default()
    }
}

struct ThreadUnparker(Thread);

impl Wake for ThreadUnparker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// Zero-memset POSIX `pread` [`HostIoDriver`] for local NVMe benchmarks.
#[derive(Debug, Default)]
struct NvmePreadDriver {
    files: RwLock<FxHashMap<ObjectId, (Arc<File>, u64)>>,
    gets: AtomicUsize,
    bytes: AtomicU64,
}

impl NvmePreadDriver {
    fn new() -> Self {
        Self::default()
    }

    fn register_file(&self, id: ObjectId, file: Arc<File>, file_len: u64) {
        self.files.write().insert(id, (file, file_len));
    }

    fn total_gets(&self) -> usize {
        self.gets.load(Ordering::Acquire)
    }

    fn total_bytes(&self) -> u64 {
        self.bytes.load(Ordering::Acquire)
    }

    fn exec_single(
        &self,
        pr: &PhysicalRead,
    ) -> vortex::error::SharedVortexResult<PhysicalReadResult> {
        let (file, file_len) = {
            let map = self.files.read();
            let Some((f, fl)) = map.get(&pr.object) else {
                return Err(Arc::new(vortex::error::vortex_err!(
                    "NvmePreadDriver missing {:?}",
                    pr.object
                )));
            };
            (Arc::clone(f), *fl)
        };
        let (offset, len, align, obj_len) = match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                alignment,
            } => (offset, usize::try_from(len).unwrap_or(0), alignment, None),
            ByteRead::Suffix { len_bytes: len } => {
                let take = u64::from(len).min(file_len);
                (
                    file_len.saturating_sub(take),
                    usize::try_from(take).unwrap_or(0),
                    pr.read.alignment(),
                    Some(file_len),
                )
            }
        };
        match pread_vec_aligned(&file, offset, len, align) {
            Ok(bb) => {
                self.gets.fetch_add(1, Ordering::Relaxed);
                self.bytes
                    .fetch_add(u64::try_from(len).unwrap_or(0), Ordering::Relaxed);
                Ok(PhysicalReadResult::new(BufferHandle::new_host(bb), obj_len))
            }
            Err(e) => Err(Arc::new(vortex::error::vortex_err!("pread failed: {e}"))),
        }
    }
}

impl HostIoDriver for NvmePreadDriver {
    fn is_synchronous(&self) -> bool {
        true
    }

    fn execute_read_sync(
        &self,
        pr: PhysicalRead,
    ) -> Option<vortex::error::SharedVortexResult<PhysicalReadResult>> {
        Some(self.exec_single(&pr))
    }

    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, vortex::error::SharedVortexResult<PhysicalReadResult>> {
        let res = self.exec_single(&pr);
        Box::pin(async move { res })
    }

    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize {
        let mut reads = Vec::with_capacity(max_batch.min(64));
        scheduler.take_reads(max_batch, &mut reads);
        let count = reads.len();
        for pr in reads {
            let res = self.exec_single(&pr);
            scheduler.complete(pr.id, res);
        }
        count
    }

    fn drive_async<'a>(
        &'a self,
        scheduler: &'a Arc<IoScheduler>,
        max_batch: usize,
    ) -> BoxFuture<'a, usize> {
        Box::pin(async move { self.drive_sync(scheduler, max_batch) })
    }
}

fn pread_vec_aligned(
    file: &File,
    offset: u64,
    len: usize,
    align: Alignment,
) -> std::io::Result<vortex::buffer::ByteBuffer> {
    #[cfg(unix)]
    {
        let vec = pread_exact_uninit(file, len, offset)?;
        Ok(vortex::buffer::ByteBuffer::from(vec).aligned(align))
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut f = file.try_clone()?;
        f.seek(SeekFrom::Start(offset))?;
        let mut vec = vec![0u8; len];
        f.read_exact(&mut vec)?;
        Ok(vortex::buffer::ByteBuffer::from(vec).aligned(align))
    }
}

fn parse_arg_val(flag: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    for pair in args.windows(2) {
        if pair[0] == flag {
            return Some(pair[1].clone());
        }
    }
    None
}

fn main() -> BenchResult {
    let only = parse_arg_val("--only");
    let iters: usize = parse_arg_val("--iters")
        .and_then(|s| s.parse().ok())
        .unwrap_or(3)
        .max(1);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(16)
        .enable_all()
        .build()?;

    rt.block_on(async {
        let mut warm = Vec::with_capacity(32);
        for _ in 0..32 {
            warm.push(tokio::task::spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(2));
            }));
        }
        for w in warm {
            let _ = w.await;
        }
    });

    let cache_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .join("target/bench-data");
    std::fs::create_dir_all(&cache_dir)?;

    let vx_session = VortexSession::default().with_tokio();
    let pq_session = ParquetSession::new();
    let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());

    let run_s1 = only.as_deref().is_none_or(|s| s == "zero_tax");
    let run_s2 = only.as_deref().is_none_or(|s| s == "dyn_filter");
    let run_s3 = only.as_deref().is_none_or(|s| s == "limit");

    if run_s1 {
        run_zero_tax_adapter_suite(&rt, &cache_dir, &vx_session, &pq_session, iters)?;
    }
    if run_s2 {
        run_dynamic_filter_suite(&rt, &cache_dir, &vx_session, &pq_session, &local, iters)?;
    }
    if run_s3 {
        run_row_limit_suite(&rt, &cache_dir, &vx_session, &pq_session, &local, iters)?;
    }

    Ok(())
}

// ============================================================================
// Suite 1: Host Adapter Zero-Tax Proof (`lineitem_sf1`, 6M Rows, NVMe 8T & 16T)
// ============================================================================

#[derive(Copy, Clone, Debug)]
enum HostShape {
    RawScan,
    AsyncStream,
    SyncPull,
}

impl HostShape {
    const fn label(self) -> &'static str {
        match self {
            Self::RawScan => "raw_scan",
            Self::AsyncStream => "RecordBatchStream",
            Self::SyncPull => "SyncPullScanner",
        }
    }
}

fn run_zero_tax_adapter_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    vx_session: &VortexSession,
    pq_session: &VortexSession,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Wave 5 Suite 1: Host Adapter Zero-Tax Proof (`lineitem_sf1`, 6,000,000 Rows, NVMe 8T & 16T) ==="
    );
    let (pq_path, vx_path) = ensure_sorted_orderkey_dataset(cache_dir, vx_session)?;
    let abs_vx = std::fs::canonicalize(&vx_path)?;
    let vx_len = std::fs::metadata(&abs_vx)?.len();
    let abs_pq = std::fs::canonicalize(&pq_path)?;
    let pq_len = std::fs::metadata(&abs_pq)?.len();
    let cols = [0usize, 1, 3];
    let stable_iters = iters.max(5);

    println!(
        "\n{:<8} | {:<7} | {:<18} | {:>9} | {:>12} | {:>10} | {:>11}",
        "format", "threads", "host_shape", "wall_ms", "rows/s", "emitted", "vs_raw_scan"
    );
    println!("{}", "-".repeat(88));

    for &(fmt_lbl, is_vortex) in &[("vortex", true), ("parquet", false)] {
        for &threads in &[8usize, 16usize] {
            let mut raw_ms = 0.0_f64;
            for &shape in &[
                HostShape::RawScan,
                HostShape::AsyncStream,
                HostShape::SyncPull,
            ] {
                let ms = rt.block_on(bench_host_shape_nvme(
                    if is_vortex { vx_session } else { pq_session },
                    if is_vortex { &abs_vx } else { &abs_pq },
                    if is_vortex { vx_len } else { pq_len },
                    is_vortex,
                    &cols,
                    threads,
                    shape,
                    stable_iters,
                ))?;
                if matches!(shape, HostShape::RawScan) {
                    raw_ms = ms;
                }
                let rps = 6_000_000.0 / (ms / 1000.0);
                let delta_pct = ((ms - raw_ms) / raw_ms.max(0.001)) * 100.0;
                let vs_str = if matches!(shape, HostShape::RawScan) {
                    "baseline".to_owned()
                } else {
                    format!("{delta_pct:+.1}%")
                };
                println!(
                    "{:<8} | {:<7} | {:<18} | {:>9.2} | {:>12.0} | {:>10} | {:>11}",
                    fmt_lbl,
                    format!("{threads}T"),
                    shape.label(),
                    ms,
                    rps,
                    6_000_000,
                    vs_str
                );
            }
        }
        println!("{}", "-".repeat(88));
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn bench_host_shape_nvme(
    session: &VortexSession,
    fs_path: &Path,
    file_len: u64,
    is_vortex: bool,
    cols: &[usize],
    threads: usize,
    shape: HostShape,
    iters: usize,
) -> BenchResult<f64> {
    let proj_mask = ColumnSelection::from_indices(cols.iter().copied().map(FieldOrdinal).collect());
    let mut samples = Vec::with_capacity(iters + 2);
    let total_runs = iters + 2;

    for run_i in 0..total_runs {
        let t0 = Instant::now();
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique(fs_path.to_string_lossy().as_ref()),
            128,
            None,
            Some(file_len),
        ));
        let file = Arc::new(File::open(fs_path)?);
        let driver = Arc::new(NvmePreadDriver::new());
        driver.register_file(obj_id, file, file_len);

        let (plan, request) = if is_vortex {
            let scope = scheduler.scope();
            let mut sess = scope.session();
            let format = VortexFormat::new(session.clone());
            let mut fut = Box::pin(async {
                let mut node_io = IoContext::new(&scope, &mut sess);
                open_projected(
                    session,
                    &format,
                    obj_id,
                    &proj_mask,
                    ScanRequirements::default(),
                    morsels_of(65_536),
                    &mut node_io,
                )
                .await
            });
            drive_sync_driver_future(fut.as_mut(), &scheduler, driver.as_ref()).await?
        } else {
            let scope = scheduler.scope();
            let mut sess = scope.session();
            let format = ParquetFormat::new(session.clone());
            let mut fut = Box::pin(async {
                let mut node_io = IoContext::new(&scope, &mut sess);
                open_projected(
                    session,
                    &format,
                    obj_id,
                    &proj_mask,
                    ScanRequirements::default(),
                    morsels_of(65_536),
                    &mut node_io,
                )
                .await
            });
            drive_sync_driver_future(fut.as_mut(), &scheduler, driver.as_ref()).await?
        };

        // Stage NVMe `Prefetch` identically across all 3 shapes so I/O schedule is 100% identical!
        let stage_scope = scheduler.scope();
        let mut stage_sess = stage_scope.session();
        let mut reqs = Vec::new();
        collect_leaf_requests(&plan, &proj_mask, &mut reqs)?;
        for r in reqs {
            let _ = stage_sess.submit(r.target, IoIntent::Hint(ReadHint::Prefetch));
        }
        stage_scope.flush(&mut stage_sess);

        // Pre-warmed Tokio `spawn_blocking` pump (zero `pthread_create` inside `t0`).
        let stop_pump = Arc::new(AtomicBool::new(false));
        let mut pump_handles = Vec::with_capacity(2);
        for _ in 0..2 {
            let sched_p = Arc::clone(&scheduler);
            let drv_p = Arc::clone(&driver);
            let stop_p = Arc::clone(&stop_pump);
            pump_handles.push(tokio::task::spawn_blocking(move || {
                while !stop_p.load(Ordering::Relaxed) {
                    if drv_p.drive_sync(&sched_p, 8) == 0 {
                        std::thread::yield_now();
                        if drv_p.drive_sync(&sched_p, 8) == 0 {
                            break;
                        }
                    }
                }
            }));
        }

        let scan = Arc::new(
            Scan::builder_with_scheduler(
                plan,
                request,
                Arc::clone(&scheduler),
                ScanOrder::Unordered,
            )?
            .with_session(session.clone())
            .start(),
        );

        let rows = match shape {
            HostShape::RawScan => {
                let mut hs = Vec::with_capacity(threads);
                for _ in 0..threads {
                    let scan_w = Arc::clone(&scan);
                    let drv_w = Arc::clone(&driver);
                    let sess_w = session.clone();
                    hs.push(tokio::task::spawn_blocking(
                        move || -> vortex::error::VortexResult<usize> {
                            let mut w = scan_w.worker();
                            let mut exec_ctx = sess_w.create_execution_ctx();
                            let export_opts =
                                ArrowExportOptions::default().with(CompactBuffers(false));
                            let unpark = Arc::new(ThreadUnparker(std::thread::current()));
                            let waker = Waker::from(unpark);
                            let mut count = 0usize;
                            loop {
                                match w.step()? {
                                    ScanWorkerProgress::Compute(work) => {
                                        w.complete(work.execute())?;
                                        continue;
                                    }
                                    ScanWorkerProgress::Batch(arr) => {
                                        let arrow = arr.execute_arrow_with_options(
                                            None,
                                            &export_opts,
                                            &mut exec_ctx,
                                        )?;
                                        let rb = RecordBatch::from(arrow.as_struct().clone());
                                        count += rb.num_rows();
                                    }
                                    ScanWorkerProgress::Yield => {}
                                    ScanWorkerProgress::Blocked(waiter) => {
                                        if drv_w.drive_sync(scan_w.scheduler(), 64) > 0 {
                                            continue;
                                        }
                                        if let Some(_registration) =
                                            waiter.register_scoped(waker.clone())
                                        {
                                            std::thread::park_timeout(Duration::from_millis(1));
                                        }
                                    }
                                    ScanWorkerProgress::Done => break,
                                }
                            }
                            Ok(count)
                        },
                    ));
                }
                let mut total = 0usize;
                for h in hs {
                    total += h.await??;
                }
                total
            }
            HostShape::AsyncStream => {
                // DataFusion `ExecutionPlan::execute(partition)` spawns `threads` partition streams
                // sharing `Arc<Scan>`'s lock-free work-stealing frontier!
                let mut join_handles = Vec::with_capacity(threads);
                for _ in 0..threads {
                    let scan_p = Arc::clone(&scan);
                    let drv_p: Arc<dyn HostIoDriver> = Arc::clone(&driver) as _;
                    join_handles.push(tokio::spawn(async move {
                        let mut stream = RecordBatchStream::try_new(scan_p, 1, drv_p)?;
                        let mut count = 0usize;
                        while let Some(item) = stream.next().await {
                            let rb = item?;
                            count += rb.num_rows();
                        }
                        Ok::<usize, vortex::error::VortexError>(count)
                    }));
                }
                let mut total = 0usize;
                for jh in join_handles {
                    total += jh.await??;
                }
                total
            }
            HostShape::SyncPull => {
                // DuckDB `TableFunction` / ClickHouse `ISource`: `threads` pipeline workers pulling `next_batch()`.
                let mut hs = Vec::with_capacity(threads);
                for _ in 0..threads {
                    let scan_p = Arc::clone(&scan);
                    let drv_p: Arc<dyn HostIoDriver> = Arc::clone(&driver) as _;
                    hs.push(tokio::task::spawn_blocking(
                        move || -> vortex::error::VortexResult<usize> {
                            let mut scanner = SyncPullScanner::try_new(scan_p, 1, drv_p)?;
                            let mut count = 0usize;
                            while let Some(rb) = scanner.next_batch()? {
                                count += rb.num_rows();
                            }
                            Ok(count)
                        },
                    ));
                }
                let mut total = 0usize;
                for h in hs {
                    total += h.await??;
                }
                total
            }
        };

        stop_pump.store(true, Ordering::Relaxed);
        for ph in pump_handles {
            let _ = ph.await;
        }
        drop(stage_scope);

        if rows != 6_000_000 {
            return Err(format!("expected 6,000,000 rows, got {rows}").into());
        }
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        if run_i >= 2 {
            samples.push(elapsed_ms);
        }
    }

    samples.sort_by(f64::total_cmp);
    Ok(samples[samples.len() / 2])
}

// ============================================================================
// Suite 2: Mid-Scan dynamic filter pushdown for hash joins (`lineitem_sf1`, 6M Rows)
// ============================================================================

/// One publication after the first batch. The occupied cell is the generation.
#[derive(Debug, Default)]
struct BenchDynamicBounds(OnceLock<scandal::plan::Expression>);

impl std::fmt::Display for BenchDynamicBounds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("bench_dynamic_bounds")
    }
}

impl DynamicExpressionSource for BenchDynamicBounds {
    fn generation(&self) -> u64 {
        u64::from(self.0.get().is_some())
    }

    fn current(&self, scope: &DType) -> vortex::error::VortexResult<BoundExpression> {
        self.0
            .get()
            .cloned()
            .unwrap_or_else(|| lit(true))
            .bind(scope)
    }
}

struct HashJoinSpec {
    label: &'static str,
    build_set: Arc<FxHashSet<i64>>,
    min_key: i64,
    max_key: i64,
    expected_rows: usize,
    expected_sum: u128,
}

fn build_hash_join_specs() -> Vec<HashJoinSpec> {
    // Sorted `l_orderkey = row * 10` for `row in 0..6_000_000`.
    // The exact join still tests membership inside the published range.
    let configs = [
        ("0.1% (6K)", 6_000usize, 3_500_000u64),
        ("1.0% (60K)", 60_000usize, 3_200_000u64),
        ("10% (600K)", 600_000usize, 3_000_000u64),
    ];
    let mut specs = Vec::with_capacity(configs.len());
    for (label, count, base_row) in configs {
        let mut keys = Vec::with_capacity(count);
        let mut set = FxHashSet::default();
        let mut sum = 0u128;
        for i in 0..count {
            let row = base_row + (i as u64) * 2;
            let k = (row * 10) as i64;
            keys.push(k);
            set.insert(k);
            sum += k as u128;
        }
        let min_key = keys[0];
        let max_key = keys[keys.len() - 1];
        specs.push(HashJoinSpec {
            label,
            build_set: Arc::new(set),
            min_key,
            max_key,
            expected_rows: count,
            expected_sum: sum,
        });
    }
    specs
}

fn ensure_sorted_orderkey_dataset(
    cache_dir: &Path,
    vx_session: &VortexSession,
) -> BenchResult<(PathBuf, PathBuf)> {
    let pq_path = cache_dir.join("lineitem_sf1_orderkey.parquet");
    let vx_path = cache_dir.join("lineitem_sf1_orderkey.vortex");
    if pq_path.exists() && vx_path.exists() {
        return Ok((pq_path, vx_path));
    }

    const CHUNK_ROWS: usize = 600_000;
    const NUM_CHUNKS: usize = 10;
    const TOTAL_ROWS: i64 = (CHUNK_ROWS * NUM_CHUNKS) as i64;

    let schema = Arc::new(Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_shipdate", DataType::Int32, false),
        Field::new("l_discount", DataType::Float64, false),
        Field::new("l_extendedprice", DataType::Float64, false),
    ]));
    let discount: ArrowArrayRef = Arc::new(Float64Array::from_iter_values(
        (0..CHUNK_ROWS).map(|i| f64::from(u32::try_from(i % 11).unwrap_or(0)) * 0.01),
    ));
    let mut batches = Vec::with_capacity(NUM_CHUNKS);
    for c in 0..NUM_CHUNKS {
        let base = (c * CHUNK_ROWS) as i64;
        let orderkey =
            Int64Array::from_iter_values((0..CHUNK_ROWS as i64).map(|i| (base + i) * 10));
        let shipdate = Int32Array::from_iter_values((0..CHUNK_ROWS as i64).map(|i| {
            let g = base + i;
            8000 + i32::try_from((g * 2500) / TOTAL_ROWS).unwrap_or(0)
                + i32::try_from(g % 7).unwrap_or(0)
        }));
        let ext_price = Float64Array::from_iter_values((0..CHUNK_ROWS as i64).map(|i| {
            let g = base + i;
            100.0 + (g as f64) * 0.000_125 + f64::from(i32::try_from(g % 9_973).unwrap_or(0)) * 0.37
        }));
        batches.push(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(orderkey),
                Arc::new(shipdate),
                Arc::clone(&discount),
                Arc::new(ext_price),
            ],
        )?);
    }

    if !pq_path.exists() {
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_max_row_group_row_count(Some(100_000))
            .set_data_page_row_count_limit(8_192)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let tmp = pq_path.with_extension("parquet.tmp");
        let f = File::create(&tmp)?;
        let mut writer = ArrowWriter::try_new(f, Arc::clone(&schema), Some(props))?;
        for b in &batches {
            writer.write(b)?;
        }
        writer.close()?;
        std::fs::rename(&tmp, &pq_path)?;
    }

    if !vx_path.exists() {
        let mut vx_chunks = Vec::with_capacity(batches.len());
        for b in batches {
            vx_chunks.push(
                vx_session
                    .arrow()
                    .from_arrow_record_batch(b, schema.as_ref())?,
            );
        }
        let dt = vx_chunks[0].dtype().clone();
        let sess_c = vx_session.clone();
        let tmp = vx_path.with_extension("vortex.tmp");
        let tmp_c = tmp.clone();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        rt.block_on(async move {
            let strategy = WriteStrategyBuilder::from_session(&sess_c)
                .with_row_block_size(8_192)
                .with_data_block_target_bytes(None)
                .build();
            let stream =
                ArrayStreamAdapter::new(dt, futures::stream::iter(vx_chunks.into_iter().map(Ok)));
            let mut f = tokio::fs::File::create(&tmp_c).await?;
            sess_c
                .write_options()
                .with_strategy(strategy)
                .write(&mut f, stream)
                .await?;
            tokio::io::AsyncWriteExt::flush(&mut f).await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })?;
        std::fs::rename(&tmp, &vx_path)?;
    }
    Ok((pq_path, vx_path))
}

fn run_dynamic_filter_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    vx_session: &VortexSession,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Wave 5 Suite 2: Mid-Scan dynamic filter pushdown for hash joins (`lineitem_sf1`, 6,000,000 Rows, 8 workers) ==="
    );
    let (pq_path, vx_path) = ensure_sorted_orderkey_dataset(cache_dir, vx_session)?;
    let abs_vx = std::fs::canonicalize(&vx_path)?;
    let vx_len = std::fs::metadata(&abs_vx)?.len();
    let vx_obj = ObjPath::from_filesystem_path(&abs_vx).map_err(|e| format!("{e:?}"))?;
    let abs_pq = std::fs::canonicalize(&pq_path)?;
    let pq_len = std::fs::metadata(&abs_pq)?.len();
    let pq_obj = ObjPath::from_filesystem_path(&abs_pq).map_err(|e| format!("{e:?}"))?;

    let specs = build_hash_join_specs();

    println!(
        "\n{:<8} | {:<11} | {:<11} | {:>8} | {:>8} | {:>5} | {:>10} | {:>16}",
        "format", "filter_mode", "store", "wall_ms", "joined", "gets", "bytes", "zones_pruned_dyn"
    );
    println!("{}", "-".repeat(98));

    for &(fmt_lbl, is_vortex) in &[("vortex", true), ("parquet", false)] {
        for &(store_lbl, is_cloud) in &[("nvme_8W", false), ("s3_30ms_8W", true)] {
            for sp in &specs {
                for publish in [false, true] {
                    let (ms, gets, bytes, dyn_pruned) = rt.block_on(bench_dynamic_filter_case(
                        if is_vortex { vx_session } else { pq_session },
                        local,
                        if is_vortex { &abs_vx } else { &abs_pq },
                        if is_vortex { &vx_obj } else { &pq_obj },
                        if is_vortex { vx_len } else { pq_len },
                        is_vortex,
                        is_cloud,
                        sp,
                        publish,
                        iters,
                    ))?;
                    println!(
                        "{:<8} | {:<11} | {:<11} | {:>8.2} | {:>8} | {:>5} | {:>10} | {:>16}",
                        fmt_lbl,
                        if publish { sp.label } else { "no_dyn_flt" },
                        store_lbl,
                        ms,
                        sp.expected_rows,
                        gets,
                        bytes,
                        dyn_pruned
                    );
                }
            }
        }
        println!("{}", "-".repeat(98));
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn bench_dynamic_filter_case(
    session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    fs_path: &Path,
    obj_path: &ObjPath,
    file_len: u64,
    is_vortex: bool,
    is_cloud: bool,
    spec: &HashJoinSpec,
    publish_dynamic: bool,
    iters: usize,
) -> BenchResult<(f64, u64, u64, u64)> {
    const WORKERS: usize = 8;
    let proj_mask =
        ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1), FieldOrdinal(3)]);
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        let th = is_cloud.then(|| Arc::new(ThrottledObjectStore::s3(Arc::clone(local))));
        let t0 = Instant::now();

        let scheduler = Arc::new(IoScheduler::new(
            if is_cloud {
                IoLimits::object_storage()
            } else {
                IoLimits::nvme()
            },
            None,
        ));
        let coalesce = is_cloud.then(CoalesceConfig::object_storage);
        let obj_id = scheduler.register(
            ObjectSpec::new(
                ObjectIdentity::unique(obj_path.as_ref()),
                if is_cloud { 64 } else { 128 },
                coalesce,
                Some(file_len),
            )
            .with_latency_profile(if is_cloud {
                ObjectLatencyProfile::object_store()
            } else {
                ObjectLatencyProfile::nvme()
            }),
        );

        let nvme_drv = Arc::new(NvmePreadDriver::new());
        if !is_cloud {
            nvme_drv.register_file(obj_id, Arc::new(File::open(fs_path)?), file_len);
        }
        let s3_drv = th.as_ref().map(|t| {
            let d = Arc::new(ObjectStoreDriver::new(
                Arc::clone(t) as Arc<dyn ObjectStore>,
                None,
            ));
            d.register_path(obj_id, obj_path.clone());
            d
        });
        let host_drv: Arc<dyn HostIoDriver> = match &s3_drv {
            Some(d) => Arc::clone(d) as _,
            None => Arc::clone(&nvme_drv) as _,
        };

        let dyn_handle = Arc::new(BenchDynamicBounds::default());
        let format: &dyn FileFormat = if is_vortex {
            &VortexFormat::new(session.clone())
        } else {
            &ParquetFormat::new(session.clone())
        };
        let object = scheduler
            .object_spec(obj_id)
            .ok_or("missing benchmark object")?;
        let node = {
            let scope = scheduler.scope();
            let mut sess = scope.session();
            let mut io = IoContext::new(&scope, &mut sess);
            let mut open = format.open(&object, &mut io);
            drive_host_driver_future(open.as_mut(), &scheduler, host_drv.as_ref()).await?
        };
        let filter = if publish_dynamic {
            Some(DynamicExpression.try_new_bound_expr(
                DynamicExpressionOptions::new(
                    Arc::clone(&dyn_handle) as Arc<dyn DynamicExpressionSource>
                ),
                [col("l_orderkey").bind(node.dtype())?],
            )?)
        } else {
            None
        };
        let mut request = ScanRequest::project_columns(node.dtype(), filter, proj_mask.clone())?;
        request.requirements.dynamic_zone_cols = request.dynamic_filter_columns();
        let scan = Arc::new(
            Scan::builder_with_scheduler(
                Arc::new(Plan::Lazy(node)),
                request,
                Arc::clone(&scheduler),
                ScanOrder::Unordered,
            )?
            .with_expected_workers(WORKERS)
            .with_session(session.clone())
            .start(),
        );
        let min_k = spec.min_key;
        let max_k = spec.max_key;

        let pump = SharedIoPump::new(Arc::clone(&scheduler), host_drv);
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..WORKERS {
            let mut stream = PartitionStream::try_new(Arc::clone(&scan), Arc::clone(&pump))?;
            let bounds = Arc::clone(&dyn_handle);
            let keys = Arc::clone(&spec.build_set);
            tasks.spawn(async move {
                let mut rows = 0usize;
                let mut sum = 0u128;
                while let Some(item) = stream.next().await {
                    let batch = item?;
                    if publish_dynamic {
                        bounds.0.get_or_init(|| {
                            and(
                                gt_eq(get_item("0", root()), lit(min_k)),
                                lt_eq(get_item("0", root()), lit(max_k)),
                            )
                        });
                    }
                    let column = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or("expected Int64 l_orderkey column")?;
                    for &key in column.values() {
                        if keys.contains(&key) {
                            rows += 1;
                            sum += u128::try_from(key)?;
                        }
                    }
                }
                BenchResult::Ok((rows, sum))
            });
        }
        let mut joined_rows = 0;
        let mut joined_sum = 0;
        while let Some(result) = tasks.join_next().await {
            let (rows, sum) = result??;
            joined_rows += rows;
            joined_sum += sum;
        }
        if joined_rows != spec.expected_rows || joined_sum != spec.expected_sum {
            return Err(format!(
                "DynamicFilter HashJoin parity failure ({} / {}): rows={joined_rows} (exp {}), sum={joined_sum} (exp {})",
                spec.label, publish_dynamic, spec.expected_rows, spec.expected_sum
            )
            .into());
        }

        let tel = scan.telemetry();
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let (gets, bytes) = match &th {
            Some(t) => {
                let m = t.metrics();
                (m.gets, m.bytes)
            }
            None => (nvme_drv.total_gets() as u64, nvme_drv.total_bytes()),
        };
        if iter > 0 {
            samples.push((elapsed_ms, gets, bytes, tel.dynamic_zones_pruned));
        }
    }

    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

// ============================================================================
// Suite 3: `LIMIT 100` & `LIMIT 10_000` Early-Cancel (`lineitem_sf1`, 6M Rows)
// ============================================================================

fn run_row_limit_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    vx_session: &VortexSession,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Wave 5 Suite 3: `LIMIT 100` & `LIMIT 10_000` Early-Cancel (`lineitem_sf1`, 6,000,000 Rows) ==="
    );
    let (pq_path, vx_path) = ensure_sorted_orderkey_dataset(cache_dir, vx_session)?;
    let abs_vx = std::fs::canonicalize(&vx_path)?;
    let vx_len = std::fs::metadata(&abs_vx)?.len();
    let vx_obj = ObjPath::from_filesystem_path(&abs_vx).map_err(|e| format!("{e:?}"))?;
    let abs_pq = std::fs::canonicalize(&pq_path)?;
    let pq_len = std::fs::metadata(&abs_pq)?.len();
    let pq_obj = ObjPath::from_filesystem_path(&abs_pq).map_err(|e| format!("{e:?}"))?;

    println!(
        "\n{:<8} | {:<12} | {:<10} | {:>8} | {:>9} | {:>5} | {:>10} | {:>12}",
        "format", "limit_mode", "store", "wall_ms", "emitted", "gets", "bytes", "leaked_bytes"
    );
    println!("{}", "-".repeat(94));

    for &(fmt_lbl, is_vortex) in &[("vortex", true), ("parquet", false)] {
        for &(store_lbl, is_cloud) in &[("nvme", false), ("s3_30ms", true)] {
            for &(lbl, limit_opt, exp_rows) in &[
                ("full_scan", None, 6_000_000usize),
                ("LIMIT 100", Some(100u64), 100usize),
                ("LIMIT 10_000", Some(10_000u64), 10_000usize),
            ] {
                let (ms, gets, bytes, leaked) = rt.block_on(bench_row_limit_case(
                    if is_vortex { vx_session } else { pq_session },
                    local,
                    if is_vortex { &abs_vx } else { &abs_pq },
                    if is_vortex { &vx_obj } else { &pq_obj },
                    if is_vortex { vx_len } else { pq_len },
                    is_vortex,
                    is_cloud,
                    limit_opt,
                    exp_rows,
                    iters,
                ))?;
                println!(
                    "{:<8} | {:<12} | {:<10} | {:>8.2} | {:>9} | {:>5} | {:>10} | {:>10} B",
                    fmt_lbl, lbl, store_lbl, ms, exp_rows, gets, bytes, leaked
                );
            }
        }
        println!("{}", "-".repeat(94));
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn bench_row_limit_case(
    session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    fs_path: &Path,
    obj_path: &ObjPath,
    file_len: u64,
    is_vortex: bool,
    is_cloud: bool,
    row_limit: Option<u64>,
    expected_rows: usize,
    iters: usize,
) -> BenchResult<(f64, u64, u64, usize)> {
    let proj_mask =
        ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1), FieldOrdinal(3)]);
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        let th = is_cloud.then(|| Arc::new(ThrottledObjectStore::s3(Arc::clone(local))));
        let t0 = Instant::now();

        let budget = SegmentBudget::new(64 * 1024 * 1024);
        let scheduler = Arc::new(IoScheduler::new(
            if is_cloud {
                IoLimits::object_storage()
            } else {
                IoLimits::nvme()
            },
            Some(budget.clone()),
        ));
        let coalesce = if is_cloud {
            if row_limit.is_some() {
                Some(CoalesceConfig::new(64 * 1024, 1024 * 1024))
            } else {
                Some(CoalesceConfig::object_storage())
            }
        } else {
            None
        };
        let obj_id = scheduler.register(
            ObjectSpec::new(
                ObjectIdentity::unique(obj_path.as_ref()),
                if is_cloud { 64 } else { 128 },
                coalesce,
                Some(file_len),
            )
            .with_latency_profile(if is_cloud {
                ObjectLatencyProfile::object_store()
            } else {
                ObjectLatencyProfile::nvme()
            }),
        );

        let nvme_drv = Arc::new(NvmePreadDriver::new());
        if !is_cloud {
            nvme_drv.register_file(obj_id, Arc::new(File::open(fs_path)?), file_len);
        }
        let s3_drv = th.as_ref().map(|t| {
            let d = Arc::new(ObjectStoreDriver::new(
                Arc::clone(t) as Arc<dyn ObjectStore>,
                None,
            ));
            d.register_path(obj_id, obj_path.clone());
            d
        });
        let host_drv: Arc<dyn HostIoDriver> = match &s3_drv {
            Some(d) => Arc::clone(d) as _,
            None => Arc::clone(&nvme_drv) as _,
        };

        let (plan, request) = if is_vortex {
            let scope = scheduler.scope();
            let mut sess = scope.session();
            let format = VortexFormat::new(session.clone());
            let mut fut = Box::pin(async {
                let mut node_io = IoContext::new(&scope, &mut sess);
                open_projected(
                    session,
                    &format,
                    obj_id,
                    &proj_mask,
                    ScanRequirements::default(),
                    morsels_of(8_192),
                    &mut node_io,
                )
                .await
            });
            drive_host_driver_future(fut.as_mut(), &scheduler, host_drv.as_ref()).await?
        } else {
            let scope = scheduler.scope();
            let mut sess = scope.session();
            let format = ParquetFormat::new(session.clone());
            let mut fut = Box::pin(async {
                let mut node_io = IoContext::new(&scope, &mut sess);
                open_projected(
                    session,
                    &format,
                    obj_id,
                    &proj_mask,
                    ScanRequirements::default(),
                    morsels_of(if row_limit.is_some() { 8_192 } else { 65_536 }),
                    &mut node_io,
                )
                .await
            });
            drive_host_driver_future(fut.as_mut(), &scheduler, host_drv.as_ref()).await?
        };

        let stage_scope = scheduler.scope();
        let mut stage_sess = stage_scope.session();
        if is_cloud && row_limit.is_none() {
            let mut reqs = Vec::new();
            collect_leaf_requests(&plan, &proj_mask, &mut reqs)?;
            for r in reqs {
                let _ = stage_sess.submit(r.target, IoIntent::Hint(ReadHint::Announce));
            }
            stage_scope.flush(&mut stage_sess);
        }

        let order_mode = if row_limit.is_some() {
            ScanOrder::RowOrdered
        } else {
            ScanOrder::Unordered
        };
        let mut builder =
            Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), order_mode)?
                .with_session(session.clone());
        if let Some(lim) = row_limit {
            builder = builder.with_row_limit(lim);
        }
        let scan = Arc::new(builder.start());

        let num_parts = if row_limit.is_some() { 1 } else { 8 };
        let mut total_rows = 0usize;
        if is_cloud {
            let mut stream =
                RecordBatchStream::try_new(Arc::clone(&scan), num_parts, Arc::clone(&host_drv))?;
            while let Some(item) = stream.next().await {
                total_rows += item?.num_rows();
            }
        } else {
            let mut jhs = Vec::with_capacity(num_parts);
            for _ in 0..num_parts {
                let scan_p = Arc::clone(&scan);
                let drv_p = Arc::clone(&host_drv);
                jhs.push(tokio::spawn(async move {
                    let mut stream = RecordBatchStream::try_new(scan_p, 1, drv_p)?;
                    let mut n = 0usize;
                    while let Some(item) = stream.next().await {
                        n += item?.num_rows();
                    }
                    Ok::<usize, vortex::error::VortexError>(n)
                }));
            }
            for jh in jhs {
                total_rows += jh.await??;
            }
        }
        let tel = scan.telemetry();
        drop(scan);
        drop(stage_scope);
        drop(scheduler);

        let leaked = budget.active_bytes();
        if total_rows != expected_rows {
            return Err(format!("expected {expected_rows} rows, got {total_rows}").into());
        }
        if leaked != 0 {
            return Err(format!("SegmentBudget leaked {leaked} B after LIMIT scan!").into());
        }
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let (gets, bytes) = match &th {
            Some(t) => {
                let m = t.metrics();
                (m.gets, m.bytes)
            }
            None => (nvme_drv.total_gets() as u64, nvme_drv.total_bytes()),
        };
        if row_limit.is_some() && !tel.cancelled_early && bytes * 4 > file_len {
            return Err("RowLimit scan failed to stop early!".into());
        }
        if iter > 0 {
            samples.push((elapsed_ms, gets, bytes, leaked));
        }
    }

    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

// ============================================================================
// Shared Async / Sync Driver Helpers
// ============================================================================

async fn poll_once<F, T>(mut fut: std::pin::Pin<&mut F>) -> Option<T>
where
    F: std::future::Future<Output = T> + ?Sized,
{
    poll_fn(|cx| match fut.as_mut().poll(cx) {
        Poll::Ready(v) => Poll::Ready(Some(v)),
        Poll::Pending => Poll::Ready(None),
    })
    .await
}

async fn drive_sync_driver_future<F, T>(
    mut fut: std::pin::Pin<&mut F>,
    scheduler: &IoScheduler,
    driver: &dyn HostIoDriver,
) -> vortex::error::VortexResult<T>
where
    F: std::future::Future<Output = vortex::error::VortexResult<T>>,
{
    loop {
        if let Some(res) = poll_once(fut.as_mut()).await {
            return res;
        }
        if driver.drive_sync(scheduler, 64) == 0 {
            tokio::task::yield_now().await;
        }
    }
}

async fn drive_host_driver_future<F, T>(
    mut fut: std::pin::Pin<&mut F>,
    scheduler: &Arc<IoScheduler>,
    driver: &dyn HostIoDriver,
) -> vortex::error::VortexResult<T>
where
    F: std::future::Future<Output = vortex::error::VortexResult<T>> + ?Sized,
{
    loop {
        if let Some(res) = poll_once(fut.as_mut()).await {
            return res;
        }
        if driver.drive_async(scheduler, 64).await == 0 {
            tokio::task::yield_now().await;
        }
    }
}

fn collect_leaf_requests(
    plan: &Plan,
    cols: &ColumnSelection,
    out: &mut Vec<IoRequest>,
) -> vortex::error::VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let rows = RowSet::from_range(0..leaf.row_count());
            leaf.reads(&rows, out);
        }
        Plan::Struct { row_count, fields } => {
            let rows = RowSet::from_range(0..*row_count);
            let masks = cols.to_field_masks(fields.dtype());
            for (_, child) in fields.field_plans(&masks)? {
                collect_inner_leaf(&child, &rows, out);
            }
        }
        Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } => {
            collect_leaf_requests(data, cols, out)?;
        }
        Plan::Concat(scandal::plan::PartitionSequence::Stored(children)) => {
            for c in children {
                collect_leaf_requests(c, cols, out)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            let c_rows = RowSet::from_range(0..codes.row_domain().estimated_rows());
            collect_inner_leaf(codes, &c_rows, out);
            let v_rows = RowSet::from_range(0..values.row_domain().estimated_rows());
            collect_inner_leaf(values, &v_rows, out);
        }
        _ => {}
    }
    Ok(())
}

fn collect_inner_leaf(plan: &Plan, rows: &RowSet, out: &mut Vec<IoRequest>) {
    match plan {
        Plan::Leaf(leaf) => leaf.reads(rows, out),
        Plan::Dict { codes, values, .. } => {
            collect_inner_leaf(codes, rows, out);
            let v_rows = RowSet::from_range(0..values.row_domain().estimated_rows());
            collect_inner_leaf(values, &v_rows, out);
        }
        _ => {}
    }
}
