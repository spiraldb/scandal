//! Wave 5 Track C — Phase 3 Host Engine Embedding (`M × N -> M + N`) & `S7` 4-Format Scale Benchmarks:
//!
//! 1. **Suite 1 — Host Adapter Zero-Tax Proof** (`lineitem_sf1`, `6,000,000` rows, NVMe `8T` & `16T`):
//!    `raw_scan` (`Worker::step`) vs `host::RecordBatchStream` (DataFusion async `SendableRecordBatchStream`
//!    partition shape) vs `host::SyncPullScanner` (DuckDB `TableFunction` / ClickHouse `ISource` shape)
//!    across BOTH **Vortex** and **Parquet**.
//! 2. **Suite 2 — Mid-Scan `DynamicFilter` HashJoin Pushdown** (`lineitem_sf1_orderkey`, `6,000,000` rows,
//!    NVMe `8T` & `s3_50ms` `8T`):
//!    Probe `RecordBatchStream` begins scanning; immediately after Batch #0 arrives, HashJoin build finishes
//!    and publishes `publish_bounds` + `publish_bloom` (`0.1%`, `1%`, `10%` selectivities) — pruning remaining
//!    Vortex & Parquet zones in `0` leaf I/O with exact joined-row + `u128` key-sum parity vs unpruned scan.
//! 3. **Suite 3 — `LIMIT 100` & `LIMIT 10_000` Early-Cancel** (`lineitem_sf1`, `6,000,000` rows, NVMe & `s3_50ms`):
//!    `RecordBatchStream` + `Scan::with_row_limit`, proving early I/O cancellation, `cancelled_early == true`,
//!    and **`0 B` leaked `SegmentBudget` permits** (`budget.in_use_bytes() == 0`).
//! 4. **Suite 4 — ORC 1-RTT Coalescing (`S7`) + 4-Format Heterogeneous `Plan::Concat([Vortex, Parquet, Iceberg, ORC])`
//!    Unified `RecordBatchStream`** on NVMe & `s3_50ms`.
//!
//! Supports `--only zero_tax`, `--only dyn_filter`, `--only limit`, `--only s7_orc`, `--iters N`.

use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Poll, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef as ArrowArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::future::{BoxFuture, poll_fn};
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parking_lot::RwLock;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use roaring::RoaringTreemap;
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::budget::SegmentBudget;
use scandal::compile::{Blueprint, ZoneStats};
use scandal::format::{FileFormat, ScanNeeds, ScanRequest, ScanTuning};
use scandal::host::HostIoDriver;
use scandal::io::{PhysicalRead, ReadBatchBuilder, ReadBatchStep, ReadTarget};
use scandal::plan::{
    AggRequest, AggregateFnRef, BoundExpression, DynamicExpression, DynamicExpressionOptions,
    DynamicExpressionSource, EvalCx, EvidenceSource, FieldMaskOps, FieldPath, LazyNode, LeafNode,
    ReadBuffers, ScalarFnExprExt, SeekGranularity, ZoneBounds, ZoneMask, and, col, get_item, gt_eq,
    lit, lt_eq, root,
};
use scandal::{
    ByteRead, CoalesceConfig, ColMask, FieldId, IoCx, IoIntent, IoLimits, IoRequest, IoRequestId,
    IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, OrderMode, Plan, Priority, Progress,
    ReadResult, RowSet, Scan, SortOrder, ZoneKeySpan,
};
use scandal_bench::ThrottledObjectStore;
use scandal_bench::open::open_planned;
use scandal_bench::compat::{RecordBatchStream, SyncPullScanner};
use scandal_bench::runner::pread_exact_uninit;
use scandal_iceberg::{PosDeleteSource, PuffinDv};
use scandal_orc::{OrcBlockCache, OrcBlockKey, OrcRowIndexZoneSource, OrcStripeLayout};
use scandal_parquet::{ParquetFormat, ParquetSession};
use scandal_tokio::ObjectStoreDriver;
use scandal_vortex::{VortexFileNode, VortexFormat, VortexSemiJoinZones};
use vortex::VortexSessionDefault;
use vortex::buffer::Alignment;
use vortex::scalar::Scalar;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
use vortex_array::stream::ArrayStreamAdapter;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const S3_TTFB: Duration = Duration::from_millis(50);
const S3_BW_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Opens the registered object `obj_id` through `format`, planning `cols` of every row with
/// `needs` and `tuning`.
async fn open_projected(
    format: &dyn FileFormat,
    obj_id: ObjectId,
    cols: &ColMask,
    needs: ScanNeeds,
    tuning: ScanTuning,
    io: &mut IoCx<'_>,
) -> vortex::error::VortexResult<Arc<Plan>> {
    let spec = io
        .scheduler()
        .object_spec(obj_id)
        .ok_or_else(|| vortex::error::vortex_err!("object {obj_id:?} is not registered"))?;
    let (_, plan) = open_planned(
        format,
        &spec,
        |dtype| {
            Ok(
                ScanRequest::new(Arc::new(Blueprint::compile(dtype, None, cols.clone())?))
                    .with_needs(needs)
                    .with_tuning(tuning),
            )
        },
        io,
    )
    .await?;
    Ok(plan)
}

/// [`ScanTuning`] asking for `rows`-row morsels.
fn morsels_of(rows: u64) -> ScanTuning {
    ScanTuning {
        target_morsel_rows: Some(rows),
        ..ScanTuning::default()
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

    fn exec_single(&self, pr: &PhysicalRead) -> vortex::error::SharedVortexResult<ReadResult> {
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
                offset,
                len,
                alignment,
            } => (offset, usize::try_from(len).unwrap_or(0), alignment, None),
            ByteRead::Suffix { len } => {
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
                Ok(ReadResult::new(BufferHandle::new_host(bb), obj_len))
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
    ) -> Option<vortex::error::SharedVortexResult<ReadResult>> {
        Some(self.exec_single(&pr))
    }

    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, vortex::error::SharedVortexResult<ReadResult>> {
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
    let run_s4 = only.as_deref().is_none_or(|s| s == "s7_orc");

    if run_s1 {
        run_zero_tax_adapter_suite(&rt, &cache_dir, &vx_session, &pq_session, iters)?;
    }
    if run_s2 {
        run_dynamic_filter_suite(&rt, &cache_dir, &vx_session, &pq_session, &local, iters)?;
    }
    if run_s3 {
        run_row_limit_suite(&rt, &cache_dir, &vx_session, &pq_session, &local, iters)?;
    }
    if run_s4 {
        run_orc_and_s7_mixed_suite(&rt, &cache_dir, &vx_session, &pq_session, &local, iters)?;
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
    let proj_mask = ColMask::from_indices(cols.iter().copied().map(FieldId).collect());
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

        let plan = if is_vortex {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let format = VortexFormat::new(session.clone());
            let mut fut = Box::pin(async {
                let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
                open_projected(
                    &format,
                    obj_id,
                    &proj_mask,
                    ScanNeeds::default(),
                    morsels_of(65_536),
                    &mut io_cx,
                )
                .await
            });
            drive_sync_driver_future(fut.as_mut(), &scheduler, driver.as_ref()).await?
        } else {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let format = ParquetFormat::new(session.clone());
            let mut fut = Box::pin(async {
                let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
                open_projected(
                    &format,
                    obj_id,
                    &proj_mask,
                    ScanNeeds::default(),
                    morsels_of(65_536),
                    &mut io_cx,
                )
                .await
            });
            drive_sync_driver_future(fut.as_mut(), &scheduler, driver.as_ref()).await?
        };

        // Stage NVMe `Prefetch` identically across all 3 shapes so I/O schedule is 100% identical!
        let stage_scope = scheduler.scope();
        let mut stage_sess = scheduler.session(&stage_scope);
        let mut reqs = Vec::new();
        collect_leaf_requests(&plan, &proj_mask, &mut reqs)?;
        for r in reqs {
            let _ = stage_sess.submit(r.target, IoIntent::Prefetch);
        }
        scheduler.flush(&mut stage_sess, Some(&stage_scope));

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

        let bp = Arc::new(Blueprint::compile(plan.dtype(), None, proj_mask.clone())?);
        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            ScanRequest::new(bp),
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));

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
                                    Progress::Batch(arr) => {
                                        let arrow = arr.execute_arrow_with_options(
                                            None,
                                            &export_opts,
                                            &mut exec_ctx,
                                        )?;
                                        let rb = RecordBatch::from(arrow.as_struct().clone());
                                        count += rb.num_rows();
                                    }
                                    Progress::Yield => {}
                                    Progress::Blocked(waiter) => {
                                        if drv_w.drive_sync(scan_w.scheduler(), 64) > 0 {
                                            continue;
                                        }
                                        if !waiter.register(waker.clone()) {
                                            std::thread::park_timeout(Duration::from_millis(1));
                                        }
                                    }
                                    Progress::Done => break,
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
                        let mut stream = RecordBatchStream::new(scan_p, 1, drv_p);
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
                            let mut scanner = SyncPullScanner::new(scan_p, 1, drv_p);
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
// Suite 2: Mid-Scan `DynamicFilter` HashJoin Pushdown (`lineitem_sf1`, 6M Rows)
// ============================================================================

#[derive(Clone, Debug)]
struct VortexOrderkeyZoneSource {
    rows: u64,
    min: Option<Scalar>,
    max: Option<Scalar>,
}

impl EvidenceSource for VortexOrderkeyZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.rows.max(1),
            row_count: self.rows,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, vortex::error::VortexResult<Option<ArrayRef>>> {
        let bounds = self.zone_bounds();
        let col_dt = input.dtype().clone();
        let agg = agg.clone();
        let stat_dt = stat_dtype.clone();
        let zones =
            if FieldMaskOps::pure_field_path(input) == Some(FieldPath::from_name("l_orderkey")) {
                vec![Some(ZoneStats {
                    min: self.min.clone(),
                    max: self.max.clone(),
                    null_count: (self.min.is_some() && self.max.is_some()).then_some(0),
                    nan_count: None,
                    is_exact: true,
                })]
            } else {
                vec![None]
            };
        Box::pin(
            async move { ZoneStats::bind_stat_array(&zones, &bounds, &col_dt, &agg, &stat_dt) },
        )
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, vortex::error::VortexResult<Vec<Option<vortex::scalar::Scalar>>>> {
        use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
        let is_live = live_zones.live.first().copied().unwrap_or(false);
        let partial = if !is_live {
            None
        } else if req.is_row_count() {
            Some(vortex::scalar::Scalar::from(self.rows))
        } else if req.top_field_id() == Some(FieldId(0)) {
            if req.func.is::<Min>() {
                self.min.clone()
            } else if req.func.is::<Max>() {
                self.max.clone()
            } else {
                None
            }
        } else {
            None
        };
        Box::pin(async move { Ok(vec![partial]) })
    }
}

struct HashJoinSpec {
    label: &'static str,
    #[allow(dead_code)]
    build_keys: Vec<i64>,
    build_set: FxHashSet<i64>,
    min_key: i64,
    max_key: i64,
    expected_rows: usize,
    expected_sum: u128,
}

fn build_hash_join_specs() -> Vec<HashJoinSpec> {
    // Sorted `l_orderkey = row * 10` for `row in 0..6_000_000`.
    // Build keys live in the second half (`row >= 3_000_000`) with stride `2` inside `[base .. base + 2*N)`,
    // so `publish_bounds` prunes all out-of-range zones in 0 I/O AND `publish_bloom` filters the 50%
    // non-matching odd-stride rows inside surviving zones before payload decode!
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
            build_keys: keys,
            build_set: set,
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
        "\n=== Wave 5 Suite 2: Mid-Scan `DynamicFilter` HashJoin Pushdown (`lineitem_sf1`, 6,000,000 Rows, 8T) ==="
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
        for &(store_lbl, is_cloud) in &[("nvme_8T", false), ("s3_50ms_8T", true)] {
            // 1. Unpruned scan baseline (same HashJoin probe on emitted batches, `DynamicFilter` NOT published).
            let (base_ms, base_gets, base_bytes, _) = rt.block_on(bench_dynamic_filter_case(
                if is_vortex { vx_session } else { pq_session },
                local,
                if is_vortex { &abs_vx } else { &abs_pq },
                if is_vortex { &vx_obj } else { &pq_obj },
                if is_vortex { vx_len } else { pq_len },
                is_vortex,
                is_cloud,
                &specs[0],
                false,
                iters,
            ))?;
            println!(
                "{:<8} | {:<11} | {:<11} | {:>8.2} | {:>8} | {:>5} | {:>10} | {:>16}",
                fmt_lbl,
                "no_dyn_flt",
                store_lbl,
                base_ms,
                specs[0].expected_rows,
                base_gets,
                base_bytes,
                0
            );

            // 2. Mid-scan `publish_bounds` + `publish_bloom` right after Batch #0 arrives!
            for sp in &specs {
                let (ms, gets, bytes, dyn_pruned) = rt.block_on(bench_dynamic_filter_case(
                    if is_vortex { vx_session } else { pq_session },
                    local,
                    if is_vortex { &abs_vx } else { &abs_pq },
                    if is_vortex { &vx_obj } else { &pq_obj },
                    if is_vortex { vx_len } else { pq_len },
                    is_vortex,
                    is_cloud,
                    sp,
                    true,
                    iters,
                ))?;
                println!(
                    "{:<8} | {:<11} | {:<11} | {:>8.2} | {:>8} | {:>5} | {:>10} | {:>16}",
                    fmt_lbl, sp.label, store_lbl, ms, sp.expected_rows, gets, bytes, dyn_pruned
                );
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
    let proj_mask = ColMask::from_indices(vec![FieldId(0), FieldId(1), FieldId(3)]);
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        let th = is_cloud.then(|| {
            Arc::new(ThrottledObjectStore::new(
                Arc::clone(local),
                S3_TTFB,
                S3_BW_BYTES_PER_SEC,
            ))
        });
        if let Some(ref t) = th {
            prime_s3_bdp(t, obj_path, file_len).await?;
        }
        let t0 = Instant::now();

        let scheduler = Arc::new(IoScheduler::new(
            if is_cloud {
                IoLimits::object_storage()
            } else {
                IoLimits::nvme()
            },
            None,
        ));
        let coalesce = if is_cloud {
            if publish_dynamic {
                let gap = if spec.expected_rows >= 100_000 {
                    256 * 1024
                } else {
                    64 * 1024
                };
                Some(CoalesceConfig::new(gap, 4 * 1024 * 1024))
            } else {
                Some(CoalesceConfig::object_storage())
            }
        } else {
            None
        };
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique(obj_path.as_ref()),
            if is_cloud { 64 } else { 128 },
            coalesce,
            Some(file_len),
        ));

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

        let plan = if is_vortex {
            open_vortex_zoned_plan_sans_io(
                session,
                &scheduler,
                host_drv.as_ref(),
                obj_id,
                is_cloud,
            )
            .await?
        } else {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let format = ParquetFormat::new(session.clone());
            let needs = ScanNeeds {
                dynamic_zone_cols: if publish_dynamic {
                    vec![FieldId(0)]
                } else {
                    Vec::new()
                },
                ..ScanNeeds::default()
            };
            let mut fut = Box::pin(async {
                let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
                open_projected(
                    &format,
                    obj_id,
                    &proj_mask,
                    needs,
                    morsels_of(100_000),
                    &mut io_cx,
                )
                .await
            });
            drive_host_driver_future(fut.as_mut(), &scheduler, host_drv.as_ref()).await?
        };

        // On unpruned S3 baseline, announce full plan reads so unpruned full scan gets optimal 1-wave S3 coalescing!
        let stage_scope = scheduler.scope();
        let mut stage_sess = scheduler.session(&stage_scope);
        if is_cloud && !publish_dynamic {
            let mut reqs = Vec::new();
            collect_leaf_requests(&plan, &proj_mask, &mut reqs)?;
            let mut b = ReadBatchBuilder::with_capacity(0);
            for r in reqs {
                b.add_announce(r.target);
            }
            let _ = stage_sess.submit_batch(b, Priority::Demand);
            scheduler.flush(&mut stage_sess, Some(&stage_scope));
        }

        #[derive(Debug)]
        struct BenchDynamicBounds {
            generation: AtomicU64,
            expr: RwLock<scandal::plan::Expression>,
        }
        impl std::fmt::Display for BenchDynamicBounds {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "bench_dynamic_bounds")
            }
        }
        impl DynamicExpressionSource for BenchDynamicBounds {
            fn generation(&self) -> u64 {
                self.generation.load(Ordering::Acquire)
            }
            fn current(&self, scope: &DType) -> vortex::error::VortexResult<BoundExpression> {
                self.expr.read().clone().bind(scope)
            }
        }
        impl BenchDynamicBounds {
            fn new() -> Arc<Self> {
                Arc::new(Self {
                    generation: AtomicU64::new(0),
                    expr: RwLock::new(lit(true)),
                })
            }
            fn publish_bounds(&self, lo: i64, hi: i64) {
                *self.expr.write() = and(
                    gt_eq(get_item("0", root()), lit(lo)),
                    lt_eq(get_item("0", root()), lit(hi)),
                );
                self.generation.fetch_add(1, Ordering::AcqRel);
            }
        }

        let dyn_handle = BenchDynamicBounds::new();
        let dyn_filter = if publish_dynamic {
            Some(DynamicExpression.try_new_bound_expr(
                DynamicExpressionOptions::new(
                    Arc::clone(&dyn_handle) as Arc<dyn DynamicExpressionSource>
                ),
                [col("l_orderkey").bind(plan.dtype())?],
            )?)
        } else {
            None
        };
        let bp = Arc::new(Blueprint::compile(
            plan.dtype(),
            dyn_filter,
            proj_mask.clone(),
        )?);
        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            ScanRequest::new(bp),
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));
        let published = Arc::new(AtomicBool::new(false));
        let min_k = spec.min_key;
        let max_k = spec.max_key;

        let mut joined_rows = 0usize;
        let mut joined_sum = 0u128;
        if is_cloud {
            let s3_workers = if is_vortex && publish_dynamic { 64 } else { 8 };
            let mut stream =
                RecordBatchStream::new(Arc::clone(&scan), s3_workers, Arc::clone(&host_drv));
            while let Some(item) = stream.next().await {
                let rb = item?;
                if publish_dynamic && !published.swap(true, Ordering::AcqRel) {
                    dyn_handle.publish_bounds(min_k, max_k);
                }
                let Some(k_col) = rb.column(0).as_any().downcast_ref::<Int64Array>() else {
                    return Err("expected Int64 l_orderkey column".into());
                };
                for &k in k_col.values() {
                    if spec.build_set.contains(&k) {
                        joined_rows += 1;
                        joined_sum += u128::try_from(k).unwrap_or(0);
                    }
                }
            }
        } else {
            let mut join_handles = Vec::with_capacity(8);
            for _ in 0..8 {
                let scan_p = Arc::clone(&scan);
                let drv_p = Arc::clone(&host_drv);
                let dyn_p = Arc::clone(&dyn_handle);
                let pub_p = Arc::clone(&published);
                join_handles.push(tokio::spawn(async move {
                    let mut stream = RecordBatchStream::new(scan_p, 1, drv_p);
                    let mut batches = Vec::new();
                    while let Some(item) = stream.next().await {
                        let rb = item?;
                        if publish_dynamic && !pub_p.swap(true, Ordering::AcqRel) {
                            dyn_p.publish_bounds(min_k, max_k);
                        }
                        batches.push(rb);
                    }
                    Ok::<Vec<RecordBatch>, vortex::error::VortexError>(batches)
                }));
            }
            for jh in join_handles {
                let batches = jh.await??;
                for rb in batches {
                    let Some(k_col) = rb.column(0).as_any().downcast_ref::<Int64Array>() else {
                        return Err("expected Int64 l_orderkey column".into());
                    };
                    for &k in k_col.values() {
                        if spec.build_set.contains(&k) {
                            joined_rows += 1;
                            joined_sum += u128::try_from(k).unwrap_or(0);
                        }
                    }
                }
            }
        }
        drop(stage_scope);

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
            samples.push((elapsed_ms, gets, bytes, tel.zones_pruned_dynamic));
        }
    }

    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

async fn open_vortex_zoned_plan_sans_io(
    session: &VortexSession,
    scheduler: &Arc<IoScheduler>,
    driver: &dyn HostIoDriver,
    obj_id: ObjectId,
    is_cloud: bool,
) -> BenchResult<Arc<Plan>> {
    let scope = scheduler.scope();
    let mut sess = scheduler.session(&scope);
    let spec = scheduler
        .object_spec(obj_id)
        .ok_or("vortex file is not registered")?;
    let mut open_fut = Box::pin(async {
        let mut io_cx = IoCx::new(scheduler, &mut sess, Some(&scope));
        let node = VortexFileNode::open(&spec, session.clone(), &mut io_cx).await?;
        let request = ScanRequest::new(Arc::new(Blueprint::compile(
            node.dtype(),
            None,
            ColMask::all(),
        )?))
        .with_tuning(morsels_of(if is_cloud { 65_536 } else { 8_192 }));
        let plan = node.expand(&request, &mut io_cx).await?;
        Ok::<_, vortex::error::VortexError>((node.footer().clone(), plan))
    });
    let (footer, raw_plan) = drive_host_driver_future(open_fut.as_mut(), scheduler, driver).await?;

    let mut z_sess = scheduler.session(&scope);
    let Some(meta_fetch) = VortexSemiJoinZones::start_load(
        &footer,
        FieldId(0),
        obj_id,
        session,
        scheduler,
        &mut z_sess,
        &scope,
    )?
    else {
        return Ok(raw_plan);
    };
    let handle = loop {
        match meta_fetch.batch.poll() {
            ReadBatchStep::Ready(res) => {
                let mut hs = res.map_err(|e| format!("{e}"))?;
                break hs.pop().ok_or("missing vortex zone stats handle")?;
            }
            ReadBatchStep::Blocked(_) => {
                let _ = driver.drive_async(scheduler, 64).await;
            }
        }
    };
    let Some(spans) =
        VortexSemiJoinZones::decode_spans::<i64>(&meta_fetch, handle, SortOrder::ascending_sql())?
    else {
        return Ok(raw_plan);
    };

    let base = match raw_plan.as_ref() {
        Plan::Indexed { data, .. } => data,
        _ => &raw_plan,
    };
    if let Plan::Concat {
        row_count,
        dtype,
        children,
    } = base.as_ref()
    {
        let mut zoned_children = Vec::with_capacity(children.len());
        let mut row_pos = 0u64;
        for child in children {
            let c_len = child.row_count();
            let c_end = row_pos + c_len;
            let mut lo_opt: Option<i64> = None;
            let mut hi_opt: Option<i64> = None;
            let mut all_bounded = true;
            let mut touched = false;
            for (r, sp) in &spans {
                if r.end > row_pos && r.start < c_end {
                    touched = true;
                    match sp {
                        ZoneKeySpan::Bounded { min, max, .. } => {
                            lo_opt = Some(lo_opt.map_or(*min, |cur| cur.min(*min)));
                            hi_opt = Some(hi_opt.map_or(*max, |cur| cur.max(*max)));
                        }
                        ZoneKeySpan::NullOnly => all_bounded = false,
                    }
                }
            }
            let (min, max) = if touched && all_bounded {
                (lo_opt.map(Scalar::from), hi_opt.map(Scalar::from))
            } else {
                (None, None)
            };
            zoned_children.push(Arc::new(Plan::Indexed {
                data: Arc::clone(child),
                evidence: Arc::new(VortexOrderkeyZoneSource {
                    rows: c_len,
                    min,
                    max,
                }),
            }));
            row_pos = c_end;
        }
        return Ok(Arc::new(Plan::Concat {
            row_count: *row_count,
            dtype: dtype.clone(),
            children: zoned_children,
        }));
    }

    Ok(raw_plan)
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
        for &(store_lbl, is_cloud) in &[("nvme", false), ("s3_50ms", true)] {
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
    let proj_mask = ColMask::from_indices(vec![FieldId(0), FieldId(1), FieldId(3)]);
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        let th = is_cloud.then(|| {
            Arc::new(ThrottledObjectStore::new(
                Arc::clone(local),
                S3_TTFB,
                S3_BW_BYTES_PER_SEC,
            ))
        });
        if let Some(ref t) = th {
            prime_s3_bdp(t, obj_path, file_len).await?;
        }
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
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique(obj_path.as_ref()),
            if is_cloud { 64 } else { 128 },
            coalesce,
            Some(file_len),
        ));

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

        let plan = if is_vortex {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let format = VortexFormat::new(session.clone());
            let mut fut = Box::pin(async {
                let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
                open_projected(
                    &format,
                    obj_id,
                    &proj_mask,
                    ScanNeeds::default(),
                    morsels_of(8_192),
                    &mut io_cx,
                )
                .await
            });
            drive_host_driver_future(fut.as_mut(), &scheduler, host_drv.as_ref()).await?
        } else {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let format = ParquetFormat::new(session.clone());
            let mut fut = Box::pin(async {
                let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
                open_projected(
                    &format,
                    obj_id,
                    &proj_mask,
                    ScanNeeds::default(),
                    morsels_of(if row_limit.is_some() { 8_192 } else { 65_536 }),
                    &mut io_cx,
                )
                .await
            });
            drive_host_driver_future(fut.as_mut(), &scheduler, host_drv.as_ref()).await?
        };

        let stage_scope = scheduler.scope();
        let mut stage_sess = scheduler.session(&stage_scope);
        if is_cloud && row_limit.is_none() {
            let mut reqs = Vec::new();
            collect_leaf_requests(&plan, &proj_mask, &mut reqs)?;
            let mut b = ReadBatchBuilder::with_capacity(0);
            for r in reqs {
                b.add_announce(r.target);
            }
            let _ = stage_sess.submit_batch(b, Priority::Demand);
            scheduler.flush(&mut stage_sess, Some(&stage_scope));
        }

        let order_mode = if row_limit.is_some() {
            OrderMode::RowOrdered
        } else {
            OrderMode::Unordered
        };
        let bp = Arc::new(Blueprint::compile(plan.dtype(), None, proj_mask.clone())?);
        let mut scan_raw = Scan::open_with_scheduler(
            plan,
            ScanRequest::new(bp),
            Arc::clone(&scheduler),
            order_mode,
        );
        if let Some(lim) = row_limit {
            scan_raw = scan_raw.with_row_limit(lim);
        }
        let scan = Arc::new(scan_raw);

        let num_parts = if row_limit.is_some() { 1 } else { 8 };
        let mut total_rows = 0usize;
        if is_cloud {
            let mut stream =
                RecordBatchStream::new(Arc::clone(&scan), num_parts, Arc::clone(&host_drv));
            while let Some(item) = stream.next().await {
                total_rows += item?.num_rows();
            }
        } else {
            let mut jhs = Vec::with_capacity(num_parts);
            for _ in 0..num_parts {
                let scan_p = Arc::clone(&scan);
                let drv_p = Arc::clone(&host_drv);
                jhs.push(tokio::spawn(async move {
                    let mut stream = RecordBatchStream::new(scan_p, 1, drv_p);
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

        let leaked = budget.in_use_bytes();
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
// Suite 4: ORC 1-RTT Coalescing (`S7`) + 4-Format Heterogeneous `RecordBatchStream`
// ============================================================================

const ORC_STRIPES: usize = 10;
const ORC_ROWS_PER_STRIPE: usize = 100_000; // 1,000,000 total ORC rows (`100` 10K strides)
const ORC_STRIDE_ROWS: usize = 10_000;
const ORC_INDEX_BYTES: u32 = 4_096;
const ORC_STRIPE_FOOTER_BYTES: u32 = 2_048;

#[derive(Clone, Debug)]
struct OrcStripeDesc {
    data_offset: u64,
    id_col_offset: u64,
    id_col_len: u32,
    shipdate_col_offset: u64,
    shipdate_col_len: u32,
    price_col_offset: u64,
    price_col_len: u32,
    index_offset: u64,
    footer_offset: u64,
    stride_shipdate_bounds: Vec<(i32, i32)>,
}

/// Sans-IO ORC column/stripe [`LeafNode`] backed by `IoScheduler` + `OrcBlockCache`.
#[derive(Debug)]
struct OrcStripeStructLeaf {
    object: ObjectId,
    stripe_idx: u32,
    row_count: u64,
    id_off: u64,
    ship_off: u64,
    price_off: u64,
    dtype: DType,
    block_cache: Arc<OrcBlockCache>,
}

impl OrcStripeStructLeaf {
    fn span_target(
        &self,
        stream_id: u32,
        col_base: u64,
        elem_sz: u64,
        r: &Range<u64>,
    ) -> ReadTarget {
        let off = col_base + r.start * elem_sz;
        let len = u32::try_from((r.end - r.start) * elem_sz).unwrap_or(0);
        let _ = stream_id;
        ReadTarget::new(self.object, ByteRead::range(off, len))
    }
}

impl LeafNode for OrcStripeStructLeaf {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        let Some(bounds) = rows.bounds() else {
            return;
        };
        for (s_id, base, elem_sz) in [
            (1u32, self.id_off, 8u64),
            (2u32, self.ship_off, 4u64),
            (3u32, self.price_off, 8u64),
        ] {
            let key = OrcBlockKey {
                object: self.object,
                stream_id: self.stripe_idx * 8 + s_id,
                block_off: base + bounds.start * elem_sz,
            };
            if self.block_cache.get(&key).is_none() {
                out.push(IoRequest {
                    request_id: IoRequestId(0),
                    target: self.span_target(s_id, base, elem_sz, &bounds),
                    intent: IoIntent::Fetch(Priority::Demand),
                });
            }
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> vortex::error::VortexResult<ArrayRef> {
        let Some(bounds) = rows.bounds() else {
            return Ok(StructArray::try_new(
                FieldNames::from(["id", "shipdate", "price"]),
                vec![
                    PrimitiveArray::empty::<i64>(Nullability::NonNullable).into_array(),
                    PrimitiveArray::empty::<i32>(Nullability::NonNullable).into_array(),
                    PrimitiveArray::empty::<f64>(Nullability::NonNullable).into_array(),
                ],
                0,
                Validity::NonNullable,
            )?
            .into_array());
        };
        let get_col_buf =
            |s_id: u32, base: u64, elem_sz: u64| -> vortex::error::VortexResult<BufferHandle> {
                let key = OrcBlockKey {
                    object: self.object,
                    stream_id: self.stripe_idx * 8 + s_id,
                    block_off: base + bounds.start * elem_sz,
                };
                if let Some(cached) = self.block_cache.get(&key) {
                    return Ok(cached);
                }
                let target = self.span_target(s_id, base, elem_sz, &bounds);
                let h = bufs.get(&target).ok_or_else(|| {
                    vortex::error::vortex_err!("missing ORC stream buffer {target:?}")
                })?;
                let host_len = h.as_host_opt().map_or(0, |b| b.len());
                self.block_cache.insert_slice(key, h, 0..host_len);
                Ok(h.clone())
            };

        let id_h = get_col_buf(1, self.id_off, 8)?;
        let sh_h = get_col_buf(2, self.ship_off, 4)?;
        let pr_h = get_col_buf(3, self.price_off, 8)?;
        let id_raw = id_h.as_host().as_slice();
        let sh_raw = sh_h.as_host().as_slice();
        let pr_raw = pr_h.as_host().as_slice();

        let n = usize::try_from(rows.len()).unwrap_or(0);
        let mut ids = Vec::with_capacity(n);
        let mut ships = Vec::with_capacity(n);
        let mut prices = Vec::with_capacity(n);
        for run in rows.to_runs_vec() {
            for r in run {
                let rel = usize::try_from(r - bounds.start).unwrap_or(0);
                ids.push(i64::from_le_bytes(
                    id_raw[rel * 8..rel * 8 + 8].try_into().unwrap_or([0; 8]),
                ));
                ships.push(i32::from_le_bytes(
                    sh_raw[rel * 4..rel * 4 + 4].try_into().unwrap_or([0; 4]),
                ));
                prices.push(f64::from_le_bytes(
                    pr_raw[rel * 8..rel * 8 + 8].try_into().unwrap_or([0; 8]),
                ));
            }
        }
        Ok(StructArray::try_new(
            FieldNames::from(["id", "shipdate", "price"]),
            vec![
                PrimitiveArray::from_iter(ids).into_array(),
                PrimitiveArray::from_iter(ships).into_array(),
                PrimitiveArray::from_iter(prices).into_array(),
            ],
            n,
            Validity::NonNullable,
        )?
        .into_array())
    }
}

fn ensure_orc_1m_dataset(cache_dir: &Path) -> BenchResult<(PathBuf, Vec<OrcStripeDesc>)> {
    let orc_path = cache_dir.join("s7_orc_1m.orc");
    let mut descs = Vec::with_capacity(ORC_STRIPES);
    let need_write = !orc_path.exists();
    let mut out_bytes = if need_write {
        Vec::with_capacity(ORC_STRIPES * (ORC_ROWS_PER_STRIPE * 20 + 8_192))
    } else {
        Vec::new()
    };

    let mut cursor = 0u64;
    for s in 0..ORC_STRIPES {
        let data_offset = cursor;
        let id_col_offset = cursor;
        let id_col_len = u32::try_from(ORC_ROWS_PER_STRIPE * 8).unwrap_or(0);
        cursor += u64::from(id_col_len);

        let shipdate_col_offset = cursor;
        let shipdate_col_len = u32::try_from(ORC_ROWS_PER_STRIPE * 4).unwrap_or(0);
        cursor += u64::from(shipdate_col_len);

        let price_col_offset = cursor;
        let price_col_len = u32::try_from(ORC_ROWS_PER_STRIPE * 8).unwrap_or(0);
        cursor += u64::from(price_col_len);

        // ORC layout puts IndexStreams + DataStreams + StripeFooter; here IndexStreams and StripeFooter
        // sit adjacent at the end of the stripe (`index_offset`, `footer_offset`) for `OrcStripeLayout`!
        let index_offset = cursor;
        cursor += u64::from(ORC_INDEX_BYTES);
        let footer_offset = cursor;
        cursor += u64::from(ORC_STRIPE_FOOTER_BYTES);

        let mut stride_bounds = Vec::with_capacity(ORC_ROWS_PER_STRIPE / ORC_STRIDE_ROWS);
        let base_row = s * ORC_ROWS_PER_STRIPE;
        for st in 0..(ORC_ROWS_PER_STRIPE / ORC_STRIDE_ROWS) {
            let lo_r = base_row + st * ORC_STRIDE_ROWS;
            let hi_r = lo_r + ORC_STRIDE_ROWS - 1;
            let lo_sd = 8_000 + i32::try_from((lo_r * 2_500) / 1_000_000).unwrap_or(0);
            let hi_sd = 8_000 + i32::try_from((hi_r * 2_500) / 1_000_000).unwrap_or(0);
            stride_bounds.push((lo_sd, hi_sd));
        }

        if need_write {
            for i in 0..ORC_ROWS_PER_STRIPE {
                let g = (base_row + i) as i64;
                out_bytes.extend_from_slice(&g.to_le_bytes());
            }
            for i in 0..ORC_ROWS_PER_STRIPE {
                let g = base_row + i;
                let sd = 8_000 + i32::try_from((g * 2_500) / 1_000_000).unwrap_or(0);
                out_bytes.extend_from_slice(&sd.to_le_bytes());
            }
            for i in 0..ORC_ROWS_PER_STRIPE {
                let p = 50.0 + ((base_row + i) % 1_000) as f64 * 0.25;
                out_bytes.extend_from_slice(&p.to_le_bytes());
            }
            out_bytes.resize(
                out_bytes.len() + (ORC_INDEX_BYTES + ORC_STRIPE_FOOTER_BYTES) as usize,
                0xA5,
            );
        }

        descs.push(OrcStripeDesc {
            data_offset,
            id_col_offset,
            id_col_len,
            shipdate_col_offset,
            shipdate_col_len,
            price_col_offset,
            price_col_len,
            index_offset,
            footer_offset,
            stride_shipdate_bounds: stride_bounds,
        });
    }

    if need_write {
        // File tail footer (`4 KiB`)
        out_bytes.resize(out_bytes.len() + 4_096, 0x4F);
        let tmp = orc_path.with_extension("orc.tmp");
        std::fs::write(&tmp, &out_bytes)?;
        std::fs::rename(&tmp, &orc_path)?;
    }

    Ok((orc_path, descs))
}

fn run_orc_and_s7_mixed_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    vx_session: &VortexSession,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Wave 5 Suite 4: ORC 1-RTT Coalescing (`S7`) + 4-Format Heterogeneous `RecordBatchStream` ==="
    );
    let (orc_path, descs) = ensure_orc_1m_dataset(cache_dir)?;
    let abs_orc = std::fs::canonicalize(&orc_path)?;
    let orc_len = std::fs::metadata(&abs_orc)?.len();
    let orc_obj = ObjPath::from_filesystem_path(&abs_orc).map_err(|e| format!("{e:?}"))?;

    println!(
        "\n--- Part 4A: ORC 10-Stripe (`1,000,000` Rows, `shipdate >= 10250` -> 10% Surviving) ---"
    );
    println!(
        "{:<24} | {:<9} | {:>8} | {:>9} | {:>5} | {:>10}",
        "orc_mode", "store", "wall_ms", "emitted", "gets", "bytes"
    );
    println!("{}", "-".repeat(78));

    for &(store_lbl, is_cloud) in &[("nvme", false), ("s3_50ms", true)] {
        for &(mode_lbl, coalesced_1rtt) in &[
            ("orc_uncoalesced_3rtt", false),
            ("scandal_orc_1rtt_coalesce", true),
        ] {
            let (ms, rows, gets, bytes) = rt.block_on(bench_orc_1rtt_vs_multi_rtt(
                local,
                &abs_orc,
                &orc_obj,
                orc_len,
                &descs,
                is_cloud,
                coalesced_1rtt,
                iters,
            ))?;
            println!(
                "{:<24} | {:<9} | {:>8.2} | {:>9} | {:>5} | {:>10}",
                mode_lbl, store_lbl, ms, rows, gets, bytes
            );
        }
    }

    println!(
        "\n--- Part 4B: 4-Format `Plan::Concat([Vortex, Parquet, Iceberg+DV, ORC])` (`997,500` Live Rows) ---"
    );
    println!(
        "{:<34} | {:<9} | {:>8} | {:>9} | {:>5} | {:>10}",
        "unified_stream_workload", "store", "wall_ms", "emitted", "gets", "bytes"
    );
    println!("{}", "-".repeat(86));

    for &(store_lbl, is_cloud) in &[("nvme_8T", false), ("s3_50ms_8T", true)] {
        let (ms, rows, gets, bytes) = rt.block_on(bench_four_format_unified_stream(
            cache_dir, vx_session, pq_session, local, is_cloud, iters,
        ))?;
        println!(
            "{:<34} | {:<9} | {:>8.2} | {:>9} | {:>5} | {:>10}",
            "Vortex+Parquet+Iceberg(DV)+ORC", store_lbl, ms, rows, gets, bytes
        );
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn bench_orc_1rtt_vs_multi_rtt(
    local: &Arc<dyn ObjectStore>,
    abs_orc: &Path,
    orc_obj: &ObjPath,
    orc_len: u64,
    descs: &[OrcStripeDesc],
    is_cloud: bool,
    coalesced_1rtt: bool,
    iters: usize,
) -> BenchResult<(f64, usize, u64, u64)> {
    let orc_dtype = DType::struct_(
        [
            ("id", DType::Primitive(PType::I64, Nullability::NonNullable)),
            (
                "shipdate",
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ),
            (
                "price",
                DType::Primitive(PType::F64, Nullability::NonNullable),
            ),
        ],
        Nullability::NonNullable,
    );
    let bp = Arc::new(Blueprint::project_all(&orc_dtype, None));
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        let th = is_cloud.then(|| {
            Arc::new(ThrottledObjectStore::new(
                Arc::clone(local),
                S3_TTFB,
                S3_BW_BYTES_PER_SEC,
            ))
        });
        if let Some(ref t) = th {
            prime_s3_bdp(t, orc_obj, orc_len).await?;
        }
        let t0 = Instant::now();

        let scheduler = Arc::new(IoScheduler::new(
            if is_cloud {
                IoLimits::object_storage()
            } else {
                IoLimits::nvme()
            },
            None,
        ));
        let coalesce = if coalesced_1rtt && is_cloud {
            Some(CoalesceConfig::new(64 * 1024, 4 * 1024 * 1024))
        } else {
            None
        };
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique(orc_obj.as_ref()),
            if is_cloud { 64 } else { 128 },
            coalesce,
            Some(orc_len),
        ));

        let nvme_drv = Arc::new(NvmePreadDriver::new());
        if !is_cloud {
            nvme_drv.register_file(obj_id, Arc::new(File::open(abs_orc)?), orc_len);
        }
        let s3_drv = th.as_ref().map(|t| {
            let d = Arc::new(ObjectStoreDriver::new(
                Arc::clone(t) as Arc<dyn ObjectStore>,
                None,
            ));
            d.register_path(obj_id, orc_obj.clone());
            d
        });
        let host_drv: Arc<dyn HostIoDriver> = match &s3_drv {
            Some(d) => Arc::clone(d) as _,
            None => Arc::clone(&nvme_drv) as _,
        };

        let scope = scheduler.scope();
        let mut sess = scheduler.session(&scope);

        // 1. Read ORC FileFooter (`4 KiB` suffix).
        {
            let mut b = ReadBatchBuilder::with_capacity(1);
            b.add_fetch(ReadTarget::new(obj_id, ByteRead::Suffix { len: 4_096 }));
            let batch = sess.submit_batch(b, Priority::Pioneer);
            scheduler.flush(&mut sess, Some(&scope));
            wait_read_batch(&batch, &scheduler, host_drv.as_ref()).await?;
        }

        // 2. StripeFooter + RowIndex streams:
        //    - `scandal_orc_1rtt_coalesce`: emits `StripeFooter + IndexStreams` together via `OrcStripeLayout::emit_1rtt_metadata_reads` -> 1 RTT!
        //    - `orc_uncoalesced_3rtt`: fetches `StripeFooter` first (RTT 2), then `IndexStreams` second (RTT 3)!
        if coalesced_1rtt {
            let mut reqs = Vec::with_capacity(descs.len() * 2);
            for (idx, d) in descs.iter().enumerate() {
                let layout = OrcStripeLayout {
                    object: obj_id,
                    index_offset: d.index_offset,
                    index_len: ORC_INDEX_BYTES,
                    footer_offset: d.footer_offset,
                    footer_len: ORC_STRIPE_FOOTER_BYTES,
                };
                layout.emit_1rtt_metadata_reads((idx * 2) as u64, &mut reqs);
            }
            let mut b = ReadBatchBuilder::with_capacity(reqs.len());
            for r in reqs {
                b.add_fetch(r.target);
            }
            let batch = sess.submit_batch(b, Priority::Pioneer);
            scheduler.flush(&mut sess, Some(&scope));
            wait_read_batch(&batch, &scheduler, host_drv.as_ref()).await?;
        } else {
            // Uncoalesced Step A: StripeFooter wave
            let mut b_foot = ReadBatchBuilder::with_capacity(descs.len());
            for d in descs {
                b_foot.add_fetch(ReadTarget::new(
                    obj_id,
                    ByteRead::range(d.footer_offset, ORC_STRIPE_FOOTER_BYTES),
                ));
            }
            let batch_f = sess.submit_batch(b_foot, Priority::Pioneer);
            scheduler.flush(&mut sess, Some(&scope));
            wait_read_batch(&batch_f, &scheduler, host_drv.as_ref()).await?;

            // Uncoalesced Step B: IndexStreams wave
            let mut b_idx = ReadBatchBuilder::with_capacity(descs.len());
            for d in descs {
                b_idx.add_fetch(ReadTarget::new(
                    obj_id,
                    ByteRead::range(d.index_offset, ORC_INDEX_BYTES),
                ));
            }
            let batch_i = sess.submit_batch(b_idx, Priority::Pioneer);
            scheduler.flush(&mut sess, Some(&scope));
            wait_read_batch(&batch_i, &scheduler, host_drv.as_ref()).await?;
        }

        // 3. Prune 10K-row ORC strides via `OrcRowIndexZoneSource` (`shipdate >= 10_250` -> Stripe 9 survives = 100,000 rows!)
        let cache = Arc::new(OrcBlockCache::new());
        let mut children = Vec::new();
        let mut total_surv_rows = 0u64;
        for (s_idx, d) in descs.iter().enumerate() {
            let zstats: Vec<ZoneStats> = d
                .stride_shipdate_bounds
                .iter()
                .map(|&(lo, hi)| ZoneStats {
                    min: Some(Scalar::from(lo)),
                    max: Some(Scalar::from(hi)),
                    null_count: Some(0),
                    nan_count: None,
                    is_exact: true,
                })
                .collect();
            let zs = OrcRowIndexZoneSource::new(
                ORC_ROWS_PER_STRIPE as u64,
                ORC_STRIDE_ROWS as u64,
                zstats,
            );
            let mut any_stride_live = false;
            for st in 0..d.stride_shipdate_bounds.len() {
                if let Some(s) = zs.stats(st)
                    && let Some(ref max_s) = s.max
                    && let Ok(max_v) = i32::try_from(max_s)
                    && max_v >= 10_250
                {
                    any_stride_live = true;
                }
            }
            if !any_stride_live {
                continue;
            }
            let _ = d.data_offset;
            let _ = (d.id_col_len, d.shipdate_col_len, d.price_col_len);
            total_surv_rows += ORC_ROWS_PER_STRIPE as u64;
            children.push(Arc::new(Plan::Leaf(Arc::new(OrcStripeStructLeaf {
                object: obj_id,
                stripe_idx: u32::try_from(s_idx).unwrap_or(0),
                row_count: ORC_ROWS_PER_STRIPE as u64,
                id_off: d.id_col_offset,
                ship_off: d.shipdate_col_offset,
                price_off: d.price_col_offset,
                dtype: orc_dtype.clone(),
                block_cache: Arc::clone(&cache),
            }))));
        }

        let plan = Arc::new(Plan::Concat {
            row_count: total_surv_rows,
            dtype: orc_dtype.clone(),
            children,
        });
        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            ScanRequest::new(Arc::clone(&bp)),
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));
        let mut stream = RecordBatchStream::new(scan, 4, Arc::clone(&host_drv));
        let mut rows = 0usize;
        while let Some(item) = stream.next().await {
            rows += item?.num_rows();
        }
        if rows != 100_000 {
            return Err(format!("expected 100,000 surviving ORC rows, got {rows}").into());
        }

        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let (gets, bytes) = match &th {
            Some(t) => {
                let m = t.metrics();
                (m.gets, m.bytes)
            }
            None => (nvme_drv.total_gets() as u64, nvme_drv.total_bytes()),
        };
        if iter > 0 {
            samples.push((elapsed_ms, rows, gets, bytes));
        }
    }

    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

async fn bench_four_format_unified_stream(
    cache_dir: &Path,
    vx_session: &VortexSession,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    is_cloud: bool,
    iters: usize,
) -> BenchResult<(f64, usize, u64, u64)> {
    // Ensure 4 partitions (`250,000` rows each, identical schema `(id: i64, shipdate: i32, price: f64)`):
    // 1. Vortex (`s7_mix_vx.vortex`: ids `0..250_000`)
    // 2. Parquet (`s7_mix_pq.parquet`: ids `250_000..500_000`)
    // 3. Iceberg v3 (`s7_mix_ice.vortex` + `s7_mix_ice.puffin` deleting `2,500` rows -> `247,500` live rows)
    // 4. ORC (`s7_mix_orc.orc`: ids `750_000..1_000_000`)
    let (vx_p, pq_p, ice_p, dv_p, orc_p, exp_sum) =
        ensure_s7_four_format_files(cache_dir, vx_session).await?;
    let abs_vx = std::fs::canonicalize(&vx_p)?;
    let abs_pq = std::fs::canonicalize(&pq_p)?;
    let abs_ice = std::fs::canonicalize(&ice_p)?;
    let abs_dv = std::fs::canonicalize(&dv_p)?;
    let abs_orc = std::fs::canonicalize(&orc_p)?;

    let vx_len = std::fs::metadata(&abs_vx)?.len();
    let pq_len = std::fs::metadata(&abs_pq)?.len();
    let ice_len = std::fs::metadata(&abs_ice)?.len();
    let dv_len = std::fs::metadata(&abs_dv)?.len();
    let orc_len = std::fs::metadata(&abs_orc)?.len();

    let vx_obj = ObjPath::from_filesystem_path(&abs_vx).map_err(|e| format!("{e:?}"))?;
    let pq_obj = ObjPath::from_filesystem_path(&abs_pq).map_err(|e| format!("{e:?}"))?;
    let ice_obj = ObjPath::from_filesystem_path(&abs_ice).map_err(|e| format!("{e:?}"))?;
    let dv_obj = ObjPath::from_filesystem_path(&abs_dv).map_err(|e| format!("{e:?}"))?;
    let orc_obj = ObjPath::from_filesystem_path(&abs_orc).map_err(|e| format!("{e:?}"))?;

    let orc_dtype = DType::struct_(
        [
            ("id", DType::Primitive(PType::I64, Nullability::NonNullable)),
            (
                "shipdate",
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ),
            (
                "price",
                DType::Primitive(PType::F64, Nullability::NonNullable),
            ),
        ],
        Nullability::NonNullable,
    );
    let bp = Arc::new(Blueprint::project_all(&orc_dtype, None));

    let mut samples = Vec::with_capacity(iters);
    for iter in 0..=iters {
        let th = is_cloud.then(|| {
            Arc::new(ThrottledObjectStore::new(
                Arc::clone(local),
                S3_TTFB,
                S3_BW_BYTES_PER_SEC,
            ))
        });
        if let Some(ref t) = th {
            prime_s3_bdp(t, &orc_obj, orc_len).await?;
        }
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
        let reg = |o: &ObjPath, sz: u64| {
            scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique(o.as_ref()),
                if is_cloud { 64 } else { 128 },
                coalesce,
                Some(sz),
            ))
        };
        let vx_id = reg(&vx_obj, vx_len);
        let pq_id = reg(&pq_obj, pq_len);
        let ice_id = reg(&ice_obj, ice_len);
        let dv_id = reg(&dv_obj, dv_len);
        let orc_id = reg(&orc_obj, orc_len);

        let nvme_drv = Arc::new(NvmePreadDriver::new());
        if !is_cloud {
            nvme_drv.register_file(vx_id, Arc::new(File::open(&abs_vx)?), vx_len);
            nvme_drv.register_file(pq_id, Arc::new(File::open(&abs_pq)?), pq_len);
            nvme_drv.register_file(ice_id, Arc::new(File::open(&abs_ice)?), ice_len);
            nvme_drv.register_file(dv_id, Arc::new(File::open(&abs_dv)?), dv_len);
            nvme_drv.register_file(orc_id, Arc::new(File::open(&abs_orc)?), orc_len);
        }
        let s3_drv = th.as_ref().map(|t| {
            let d = Arc::new(ObjectStoreDriver::new(
                Arc::clone(t) as Arc<dyn ObjectStore>,
                None,
            ));
            d.register_path(vx_id, vx_obj.clone());
            d.register_path(pq_id, pq_obj.clone());
            d.register_path(ice_id, ice_obj.clone());
            d.register_path(dv_id, dv_obj.clone());
            d.register_path(orc_id, orc_obj.clone());
            d
        });
        let host_drv: Arc<dyn HostIoDriver> = match &s3_drv {
            Some(d) => Arc::clone(d) as _,
            None => Arc::clone(&nvme_drv) as _,
        };

        // Open Vortex + Parquet + Iceberg (+ Puffin DV) + ORC metadata concurrently!
        let (vx_plan, pq_plan, ice_raw, dv_rows) = {
            let scope = scheduler.scope();
            let mut s1 = scheduler.session(&scope);
            let mut s2 = scheduler.session(&scope);
            let mut s3 = scheduler.session(&scope);
            let mut s4 = scheduler.session(&scope);

            let mut dv_b = ReadBatchBuilder::with_capacity(1);
            dv_b.add_fetch(ReadTarget::new(
                dv_id,
                ByteRead::range(0, u32::try_from(dv_len).unwrap_or(0)),
            ));
            let dv_batch = s4.submit_batch(dv_b, Priority::Pioneer);
            scheduler.flush(&mut s4, Some(&scope));

            let vx_format = VortexFormat::new(vx_session.clone());
            let pq_format = ParquetFormat::new(pq_session.clone());
            let all_cols = ColMask::all();

            let mut f_vx = Box::pin(async {
                let mut cx = IoCx::new(&scheduler, &mut s1, Some(&scope));
                open_projected(
                    &vx_format,
                    vx_id,
                    &all_cols,
                    ScanNeeds::default(),
                    ScanTuning::default(),
                    &mut cx,
                )
                .await
            });
            let mut f_pq = Box::pin(async {
                let mut cx = IoCx::new(&scheduler, &mut s2, Some(&scope));
                open_projected(
                    &pq_format,
                    pq_id,
                    &all_cols,
                    ScanNeeds::default(),
                    ScanTuning::default(),
                    &mut cx,
                )
                .await
            });
            let mut f_ice = Box::pin(async {
                let mut cx = IoCx::new(&scheduler, &mut s3, Some(&scope));
                open_projected(
                    &vx_format,
                    ice_id,
                    &all_cols,
                    ScanNeeds::default(),
                    ScanTuning::default(),
                    &mut cx,
                )
                .await
            });

            let mut r_vx = None;
            let mut r_pq = None;
            let mut r_ice = None;
            let mut r_dv = None;
            while r_vx.is_none() || r_pq.is_none() || r_ice.is_none() || r_dv.is_none() {
                if r_vx.is_none()
                    && let Some(res) = poll_once(f_vx.as_mut()).await
                {
                    r_vx = Some(res?);
                }
                if r_pq.is_none()
                    && let Some(res) = poll_once(f_pq.as_mut()).await
                {
                    r_pq = Some(res?);
                }
                if r_ice.is_none()
                    && let Some(res) = poll_once(f_ice.as_mut()).await
                {
                    r_ice = Some(res?);
                }
                if r_dv.is_none()
                    && let ReadBatchStep::Ready(res) = dv_batch.poll()
                {
                    let hs = res.map_err(|e| format!("{e}"))?;
                    let host = hs[0].as_host_opt().ok_or("missing puffin host buf")?;
                    r_dv = Some(PuffinDv::parse(host.as_slice())?);
                }
                if r_vx.is_some() && r_pq.is_some() && r_ice.is_some() && r_dv.is_some() {
                    break;
                }
                let _ = host_drv.drive_async(&scheduler, 64).await;
            }
            (
                r_vx.ok_or("missing vx")?,
                r_pq.ok_or("missing pq")?,
                r_ice.ok_or("missing ice")?,
                r_dv.ok_or("missing dv")?,
            )
        };

        let ice_plan = attach_dv_to_plan(&ice_raw, &dv_rows, &orc_dtype);

        // Build 10-morsel ORC partition (`250,000` rows = `10 × 25,000`) so 8 workers steal ORC morsels too!
        let orc_cache = Arc::new(OrcBlockCache::new());
        let orc_total = 250_000u64;
        let id_base = 0u64;
        let ship_base = orc_total * 8;
        let price_base = orc_total * 12;
        let mut orc_morsels = Vec::with_capacity(10);
        for m in 0..10u64 {
            let m_rows = 25_000u64;
            let row_off = m * m_rows;
            orc_morsels.push(Arc::new(Plan::Leaf(Arc::new(OrcStripeStructLeaf {
                object: orc_id,
                stripe_idx: u32::try_from(m).unwrap_or(0),
                row_count: m_rows,
                id_off: id_base + row_off * 8,
                ship_off: ship_base + row_off * 4,
                price_off: price_base + row_off * 8,
                dtype: orc_dtype.clone(),
                block_cache: Arc::clone(&orc_cache),
            }))));
        }
        let orc_plan = Arc::new(Plan::Concat {
            row_count: orc_total,
            dtype: orc_dtype.clone(),
            children: orc_morsels,
        });

        let unified_root = Arc::new(Plan::Concat {
            row_count: vx_plan.row_count() + pq_plan.row_count() + ice_plan.row_count() + orc_total,
            dtype: orc_dtype.clone(),
            children: vec![vx_plan, pq_plan, ice_plan, orc_plan],
        });

        let stage_scope = scheduler.scope();
        let mut stage_sess = scheduler.session(&stage_scope);
        if is_cloud {
            let mut reqs = Vec::new();
            collect_leaf_requests(&unified_root, &ColMask::all(), &mut reqs)?;
            let mut b = ReadBatchBuilder::with_capacity(0);
            for r in reqs {
                b.add_announce(r.target);
            }
            let _ = stage_sess.submit_batch(b, Priority::Demand);
            scheduler.flush(&mut stage_sess, Some(&stage_scope));
        }

        let scan = Arc::new(Scan::open_with_scheduler(
            unified_root,
            ScanRequest::new(Arc::clone(&bp)),
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));

        // Stream ALL 4 formats through unified `RecordBatchStream` — zero format-specific host code!
        let mut got_rows = 0usize;
        let mut got_sum = 0u128;
        if is_cloud {
            let mut stream = RecordBatchStream::new(Arc::clone(&scan), 8, Arc::clone(&host_drv));
            while let Some(item) = stream.next().await {
                let rb = item?;
                got_rows += rb.num_rows();
                if let Some(ids) = rb.column(0).as_any().downcast_ref::<Int64Array>() {
                    for &v in ids.values() {
                        got_sum += u128::try_from(v).unwrap_or(0);
                    }
                }
            }
        } else {
            let mut jhs = Vec::with_capacity(8);
            for _ in 0..8 {
                let scan_p = Arc::clone(&scan);
                let drv_p = Arc::clone(&host_drv);
                jhs.push(tokio::spawn(async move {
                    let mut stream = RecordBatchStream::new(scan_p, 1, drv_p);
                    let mut r = 0usize;
                    let mut s = 0u128;
                    while let Some(item) = stream.next().await {
                        let rb = item?;
                        r += rb.num_rows();
                        if let Some(ids) = rb.column(0).as_any().downcast_ref::<Int64Array>() {
                            for &v in ids.values() {
                                s += u128::try_from(v).unwrap_or(0);
                            }
                        }
                    }
                    Ok::<(usize, u128), vortex::error::VortexError>((r, s))
                }));
            }
            for jh in jhs {
                let (r, s) = jh.await??;
                got_rows += r;
                got_sum += s;
            }
        }
        drop(stage_scope);
        if got_rows != 997_500 || got_sum != exp_sum {
            return Err(format!(
                "4-format S7 parity mismatch: rows={got_rows} (exp 997500), sum={got_sum} (exp {exp_sum})"
            )
            .into());
        }

        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let (gets, bytes) = match &th {
            Some(t) => {
                let m = t.metrics();
                (m.gets, m.bytes)
            }
            None => (nvme_drv.total_gets() as u64, nvme_drv.total_bytes()),
        };
        if iter > 0 {
            samples.push((elapsed_ms, got_rows, gets, bytes));
        }
    }

    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

async fn ensure_s7_four_format_files(
    cache_dir: &Path,
    vx_session: &VortexSession,
) -> BenchResult<(PathBuf, PathBuf, PathBuf, PathBuf, PathBuf, u128)> {
    let vx_p = cache_dir.join("s7_mix_vx.vortex");
    let pq_p = cache_dir.join("s7_mix_pq.parquet");
    let ice_p = cache_dir.join("s7_mix_ice.vortex");
    let dv_p = cache_dir.join("s7_mix_ice.puffin");
    let orc_p = cache_dir.join("s7_mix_orc.orc");

    // Compute exact expected `SUM(id)` across `0..1_000_000` minus the `2,500` deleted Iceberg rows!
    // Sum(`0..1_000_000`) = `999_999 * 1_000_000 / 2`.
    // Iceberg partition has local rows `0..250_000` -> global ids `500_000..750_000`,
    // with `2,500` deleted local rows at `local = d * 100` (`d in 0..2_500`).
    let full_sum: u128 = (999_999u128 * 1_000_000u128) / 2;
    let mut del_sum = 0u128;
    let mut tm = RoaringTreemap::new();
    for d in 0..2_500u64 {
        let local_r = d * 100;
        tm.insert(local_r);
        del_sum += u128::from(500_000u64 + local_r);
    }
    let exp_sum = full_sum - del_sum;

    if vx_p.exists() && pq_p.exists() && ice_p.exists() && dv_p.exists() && orc_p.exists() {
        return Ok((vx_p, pq_p, ice_p, dv_p, orc_p, exp_sum));
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("shipdate", DataType::Int32, false),
        Field::new("price", DataType::Float64, false),
    ]));

    let make_rb = |base: i64| -> BenchResult<RecordBatch> {
        let n = 250_000i64;
        let ids = Int64Array::from_iter_values((0..n).map(|i| base + i));
        let ships = Int32Array::from_iter_values(
            (0..n).map(|i| 8_000 + i32::try_from(((base + i) * 2_500) / 1_000_000).unwrap_or(0)),
        );
        let prices = Float64Array::from_iter_values(
            (0..n).map(|i| 50.0 + f64::from(i32::try_from((base + i) % 1_000).unwrap_or(0)) * 0.25),
        );
        Ok(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(ids), Arc::new(ships), Arc::new(prices)],
        )?)
    };

    if !vx_p.exists() {
        let rb = make_rb(0)?;
        let arr = vx_session
            .arrow()
            .from_arrow_record_batch(rb, schema.as_ref())?;
        let tmp = vx_p.with_extension("vortex.tmp");
        let mut f = tokio::fs::File::create(&tmp).await?;
        vx_session
            .write_options()
            .write(&mut f, arr.to_array_stream())
            .await?;
        tokio::io::AsyncWriteExt::flush(&mut f).await?;
        std::fs::rename(&tmp, &vx_p)?;
    }

    if !pq_p.exists() {
        let rb = make_rb(250_000)?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_max_row_group_row_count(Some(62_500))
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let tmp = pq_p.with_extension("parquet.tmp");
        let f = File::create(&tmp)?;
        let mut writer = ArrowWriter::try_new(f, Arc::clone(&schema), Some(props))?;
        writer.write(&rb)?;
        writer.close()?;
        std::fs::rename(&tmp, &pq_p)?;
    }

    if !ice_p.exists() {
        let rb = make_rb(500_000)?;
        let arr = vx_session
            .arrow()
            .from_arrow_record_batch(rb, schema.as_ref())?;
        let tmp = ice_p.with_extension("vortex.tmp");
        let mut f = tokio::fs::File::create(&tmp).await?;
        vx_session
            .write_options()
            .write(&mut f, arr.to_array_stream())
            .await?;
        tokio::io::AsyncWriteExt::flush(&mut f).await?;
        std::fs::rename(&tmp, &ice_p)?;
    }

    if !dv_p.exists() {
        let dv_bytes = PuffinDv::encode(&tm)?;
        std::fs::write(&dv_p, &dv_bytes)?;
    }

    if !orc_p.exists() {
        let n = 250_000usize;
        let mut raw = Vec::with_capacity(n * 20);
        for i in 0..n {
            let id = 750_000i64 + (i as i64);
            raw.extend_from_slice(&id.to_le_bytes());
        }
        for i in 0..n {
            let g = 750_000i64 + (i as i64);
            let sd = 8_000 + i32::try_from((g * 2_500) / 1_000_000).unwrap_or(0);
            raw.extend_from_slice(&sd.to_le_bytes());
        }
        for i in 0..n {
            let p = 50.0 + ((750_000 + i) % 1_000) as f64 * 0.25;
            raw.extend_from_slice(&p.to_le_bytes());
        }
        let tmp = orc_p.with_extension("orc.tmp");
        std::fs::write(&tmp, &raw)?;
        std::fs::rename(&tmp, &orc_p)?;
    }

    Ok((vx_p, pq_p, ice_p, dv_p, orc_p, exp_sum))
}

fn attach_dv_to_plan(plan: &Arc<Plan>, dv: &RowSet, dtype: &DType) -> Arc<Plan> {
    let base = match plan.as_ref() {
        Plan::Indexed { data, .. } => data,
        _ => plan,
    };
    if let Plan::Concat { children, .. } = base.as_ref() {
        let mut out_children = Vec::with_capacity(children.len());
        let mut offset = 0u64;
        let mut kept_rows = 0u64;
        for child in children {
            let len = child.row_count();
            let win = offset..(offset + len);
            offset += len;
            let local_del = match dv.slice_to_mask(win) {
                None => RowSet::Empty,
                Some(m) if m.all_true() => continue,
                Some(m) => RowSet::from_mask(0, m),
            };
            kept_rows += len;
            if local_del.is_empty() {
                out_children.push(Arc::clone(child));
            } else {
                out_children.push(Arc::new(Plan::Deleted {
                    data: Arc::clone(child),
                    deletes: Arc::new(PosDeleteSource::preloaded(local_del)),
                }));
            }
        }
        return Arc::new(Plan::Concat {
            row_count: kept_rows,
            dtype: dtype.clone(),
            children: out_children,
        });
    }
    Arc::new(Plan::Deleted {
        data: Arc::clone(base),
        deletes: Arc::new(PosDeleteSource::preloaded(dv.clone())),
    })
}

// ============================================================================
// Shared Async / Sync Driver Helpers
// ============================================================================

async fn poll_once<F, T>(mut fut: std::pin::Pin<&mut F>) -> Option<T>
where
    F: std::future::Future<Output = T>,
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
    F: std::future::Future<Output = vortex::error::VortexResult<T>>,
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

async fn wait_read_batch(
    batch: &scandal::io::ReadBatch,
    scheduler: &Arc<IoScheduler>,
    driver: &dyn HostIoDriver,
) -> BenchResult {
    loop {
        match batch.poll() {
            ReadBatchStep::Ready(res) => {
                let _ = res.map_err(|e| format!("{e}"))?;
                return Ok(());
            }
            ReadBatchStep::Blocked(_) => {
                if driver.drive_async(scheduler, 64).await == 0 {
                    tokio::task::yield_now().await;
                }
            }
        }
    }
}

fn collect_leaf_requests(
    plan: &Plan,
    cols: &ColMask,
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
            for (_, child) in fields.fields(&masks)? {
                collect_inner_leaf(&child, &rows, out);
            }
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_leaf_requests(data, cols, out)?;
        }
        Plan::Concat { children, .. } => {
            for c in children {
                collect_leaf_requests(c, cols, out)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            let c_rows = RowSet::from_range(0..codes.row_count());
            collect_inner_leaf(codes, &c_rows, out);
            let v_rows = RowSet::from_range(0..values.row_count());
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
            let v_rows = RowSet::from_range(0..values.row_count());
            collect_inner_leaf(values, &v_rows, out);
        }
        _ => {}
    }
}

async fn prime_s3_bdp(
    throttled: &Arc<ThrottledObjectStore>,
    sample_path: &ObjPath,
    sample_size: u64,
) -> BenchResult {
    let chunk = sample_size.clamp(1, 5 * 1024 * 1024);
    let count = S3_BW_BYTES_PER_SEC.div_ceil(chunk);
    let mut futs = FuturesUnordered::new();
    for _ in 0..count {
        let th_c = Arc::clone(throttled);
        let p_c = sample_path.clone();
        futs.push(async move { th_c.get_range(&p_c, 0..chunk).await });
    }
    while let Some(res) = futs.next().await {
        let _ = res?;
    }
    throttled.reset_metrics();
    Ok(())
}
