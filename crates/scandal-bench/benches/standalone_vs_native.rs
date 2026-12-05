//! Head-to-head native-reader & `scandal-vortex` benchmark (`parquet-rs` vs `vortex-v1` vs `scandal-vortex`)
//! across `lineitem_sf01`, `clickbench_1m`, `statpopgen_5k`, and `wide_1k` on local NVMe (`1..16` threads)
//! and `ThrottledObjectStore` (`s3_50ms`: 50ms TTFB, 100 MB/s).

use std::fs::File;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Poll, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use futures::future::{Either, poll_fn, select};
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt};
use parquet::arrow::ProjectionMask;
#[allow(deprecated)]
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use scandal::compile::Blueprint;
use scandal::{
    ByteRead, ColMask, FieldId, IoCx, IoLimits, IoScheduler, ObjectSpec, OrderMode, Progress,
    ReadResult, Scan, WorkerStats,
};
use scandal_bench::{DatasetGen, DatasetKind, RunMetrics, ThrottledObjectStore};
use scandal_vortex::{ObjectStoreIoPump, VortexPlanBuilder};
use vortex::VortexSessionDefault;
use vortex_array::buffer::BufferHandle;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::{ArrowScanExt, ArrowSessionExt, ExecuteArrowExt};
use vortex_file::{OpenOptionsSessionExt, VortexFile, WriteOptionsSessionExt};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const S3_TTFB: Duration = Duration::from_millis(50);
const S3_BW_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;
const NVME_THREADS: [usize; 5] = [1, 2, 4, 8, 16];

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct ThreadUnparker(Thread);

impl Wake for ThreadUnparker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn main() -> BenchResult {
    let filtered_only = std::env::args().any(|a| a == "--filtered-only");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    // Pre-warm Tokio's blocking pool once at startup (matching Tokio's pre-spawned async workers).
    rt.block_on(async {
        let mut warm = Vec::with_capacity(20);
        for _ in 0..20 {
            warm.push(tokio::task::spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(1));
            }));
        }
        for w in warm {
            let _ = w.await;
        }
    });

    let cache_dir = PathBuf::from("target/bench-data");
    let session = VortexSession::default().with_tokio();

    if filtered_only {
        run_filtered_and_agg_suite(&rt, &cache_dir, &session)?;
        return Ok(());
    }

    let datasets = [
        (DatasetKind::LineitemSf01, "lineitem_sf01", vec![0, 1, 2]),
        (DatasetKind::Clickbench1M, "clickbench_1m", vec![0, 3]),
        (DatasetKind::Statpopgen5K, "statpopgen_5k", vec![0]),
        (DatasetKind::Wide1K, "wide_1k", vec![0, 100, 200, 500, 999]),
    ];

    println!(
        "=== 1. Head-to-Head (`parquet-rs` vs `vortex-v1` vs `scandal-vortex`, NVMe & S3 50ms) ==="
    );
    println!(
        "{:<15} | {:<14} | {:<8} | {:>9} | {:>12} | {:>5} | {:>10} | {:>6} | {:>6} | {:>6}",
        "dataset",
        "engine",
        "store",
        "wall_ms",
        "rows/s",
        "gets",
        "bytes",
        "max_if",
        "cpu%",
        "io_w%"
    );
    println!("{}", "-".repeat(112));

    let mut prepared = Vec::with_capacity(datasets.len());

    for (kind, name, cols) in &datasets {
        let paths = DatasetGen::ensure(&cache_dir, *kind, &session)?;
        let abs_pq = std::fs::canonicalize(&paths.parquet)?;
        let abs_vx = std::fs::canonicalize(&paths.vortex)?;
        let vx_size = std::fs::metadata(&abs_vx)?.len();
        let pq_obj_path =
            ObjPath::from_filesystem_path(&abs_pq).map_err(|e| format!("pq obj path: {e:?}"))?;
        let vx_obj_path =
            ObjPath::from_filesystem_path(&abs_vx).map_err(|e| format!("vx obj path: {e:?}"))?;

        let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());

        // 1. parquet-rs (NVMe & S3 50ms)
        rt.block_on(bench_parquet(
            name,
            "nvme",
            Arc::clone(&local),
            None,
            &pq_obj_path,
            cols,
        ))?;

        let throttled_pq = Arc::new(ThrottledObjectStore::new(
            Arc::clone(&local),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        rt.block_on(bench_parquet(
            name,
            "s3_50ms",
            Arc::clone(&throttled_pq) as Arc<dyn ObjectStore>,
            Some(&throttled_pq),
            &pq_obj_path,
            cols,
        ))?;

        // 2. vortex-v1 (NVMe & S3 50ms)
        rt.block_on(bench_vortex(
            &session,
            name,
            "nvme",
            Arc::clone(&local),
            None,
            &vx_obj_path,
            cols,
        ))?;

        let throttled_vx = Arc::new(ThrottledObjectStore::new(
            Arc::clone(&local),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        rt.block_on(bench_vortex(
            &session,
            name,
            "s3_50ms",
            Arc::clone(&throttled_vx) as Arc<dyn ObjectStore>,
            Some(&throttled_vx),
            &vx_obj_path,
            cols,
        ))?;

        // 2b. vortex-v2 (`VortexFile::scan_file()`, NVMe & S3 50ms)
        rt.block_on(bench_vortex_v2(
            &session,
            name,
            "nvme",
            Arc::clone(&local),
            None,
            &vx_obj_path,
            cols,
        ))?;

        let throttled_vx2 = Arc::new(ThrottledObjectStore::new(
            Arc::clone(&local),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        rt.block_on(bench_vortex_v2(
            &session,
            name,
            "s3_50ms",
            Arc::clone(&throttled_vx2) as Arc<dyn ObjectStore>,
            Some(&throttled_vx2),
            &vx_obj_path,
            cols,
        ))?;

        // 3. scandal-vortex (NVMe up to 16T & S3 50ms up to 8T)
        rt.block_on(bench_scandal_vortex(
            &session,
            name,
            "nvme",
            Arc::clone(&local),
            None,
            &vx_obj_path,
            Some(&abs_vx),
            vx_size,
            cols,
            16,
            64,
        ))?;

        let throttled_svx = Arc::new(ThrottledObjectStore::new(
            Arc::clone(&local),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        rt.block_on(bench_scandal_vortex(
            &session,
            name,
            "s3_50ms",
            Arc::clone(&throttled_svx) as Arc<dyn ObjectStore>,
            Some(&throttled_svx),
            &vx_obj_path,
            None,
            vx_size,
            cols,
            8,
            64,
        ))?;

        prepared.push((*name, abs_vx, vx_obj_path, vx_size, cols.clone(), local));
    }

    println!(
        "\n=== 2. `scandal-vortex` NVMe Thread Scaling (1 / 2 / 4 / 8 / 16 Workers, Arrow RecordBatch Output) ==="
    );
    println!(
        "{:<15} | {:>7} | {:>9} | {:>12} | {:>8} | {:>8} | {:>10}",
        "dataset", "threads", "wall_ms", "rows/s", "cpu%", "io_wait%", "frontier%"
    );
    println!("{}", "-".repeat(84));

    for (name, abs_vx, vx_obj_path, vx_size, cols, local) in &prepared {
        for &threads in &NVME_THREADS {
            let metrics = rt.block_on(measure_scandal_vortex_median(
                &session,
                Arc::clone(local),
                None,
                vx_obj_path,
                Some(abs_vx),
                *vx_size,
                cols,
                threads,
                64,
                false,
                false,
            ))?;
            println!(
                "{:<15} | {:>7} | {:>9.2} | {:>12.0} | {:>7.1}% | {:>7.1}% | {:>9.1}%",
                name,
                threads,
                metrics.wall_ms,
                metrics.rows_per_sec,
                metrics.cpu_util_pct,
                metrics.io_wait_pct,
                metrics.frontier_wait_pct
            );
        }
    }

    println!(
        "\n=== 3. 10M-Row NVMe Scaling (`clickbench_10m`: 10,000,000 Rows, `EventTime` + `URL`) ==="
    );
    let (cb10m_path, cb10m_size) = rt.block_on(ensure_clickbench_10m(&cache_dir, &session))?;
    let abs_cb10m = std::fs::canonicalize(&cb10m_path)?;
    let cb10m_obj =
        ObjPath::from_filesystem_path(&abs_cb10m).map_err(|e| format!("cb10m obj path: {e:?}"))?;
    let local_10m: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
    let cb10m_cols = vec![0usize, 3];

    rt.block_on(bench_vortex(
        &session,
        "clickbench_10m",
        "nvme",
        Arc::clone(&local_10m),
        None,
        &cb10m_obj,
        &cb10m_cols,
    ))?;
    rt.block_on(bench_vortex_v2(
        &session,
        "clickbench_10m",
        "nvme",
        Arc::clone(&local_10m),
        None,
        &cb10m_obj,
        &cb10m_cols,
    ))?;

    println!(
        "{:<15} | {:>7} | {:>9} | {:>12} | {:>8} | {:>8} | {:>8} | {:>10}",
        "dataset", "threads", "wall_ms", "rows/s", "speedup", "cpu%", "io_wait%", "frontier%"
    );
    println!("{}", "-".repeat(95));
    let mut base_1t_ms = 0.0_f64;
    for &threads in &NVME_THREADS {
        let metrics = rt.block_on(measure_scandal_vortex_median(
            &session,
            Arc::clone(&local_10m),
            None,
            &cb10m_obj,
            Some(&abs_cb10m),
            cb10m_size,
            &cb10m_cols,
            threads,
            128,
            false,
            false,
        ))?;
        if threads == 1 {
            base_1t_ms = metrics.wall_ms;
        }
        let speedup = if metrics.wall_ms > 0.0 {
            base_1t_ms / metrics.wall_ms
        } else {
            1.0
        };
        println!(
            "{:<15} | {:>7} | {:>9.2} | {:>12.0} | {:>7.2}x | {:>7.1}% | {:>7.1}% | {:>9.1}%",
            "clickbench_10m",
            threads,
            metrics.wall_ms,
            metrics.rows_per_sec,
            speedup,
            metrics.cpu_util_pct,
            metrics.io_wait_pct,
            metrics.frontier_wait_pct
        );
    }

    run_filtered_and_agg_suite(&rt, &cache_dir, &session)?;

    Ok(())
}

async fn ensure_clickbench_10m(
    cache_dir: &std::path::Path,
    session: &VortexSession,
) -> BenchResult<(PathBuf, u64)> {
    std::fs::create_dir_all(cache_dir)?;
    let path = cache_dir.join("clickbench_10m.vortex");
    if let Ok(meta) = std::fs::metadata(&path)
        && meta.len() > 50 * 1024 * 1024
    {
        return Ok((path, meta.len()));
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("EventTime", DataType::Int64, false),
        Field::new("WatchID", DataType::Int64, false),
        Field::new("UserID", DataType::Int64, false),
        Field::new("URL", DataType::Utf8, false),
        Field::new("SearchPhrase", DataType::Utf8, false),
    ]));
    let url_pool: Vec<String> = (0..10_000)
        .map(|k| match k % 4 {
            0 => format!("https://example.com/news/tech/{k}"),
            1 => format!("https://example.com/shop/cart/{k}"),
            2 => format!("https://example.com/search?q=vortex&p={k}"),
            _ => format!("https://example.com/home/{k}"),
        })
        .collect();

    let chunk_rows = 500_000usize;
    let num_chunks = 20usize;
    let vx_dtype = session.arrow().from_arrow_schema(schema.as_ref())?;
    let mut vx_chunks = Vec::with_capacity(num_chunks);
    for c in 0..num_chunks {
        let base = c * chunk_rows;
        let base_i64 = i64::try_from(base)?;
        let rows_i64 = i64::try_from(chunk_rows)?;
        let event_time =
            Int64Array::from_iter_values((0..rows_i64).map(|i| 1_372_636_800 + base_i64 + i));
        let watch_id = Int64Array::from_iter_values(
            (0..rows_i64).map(|i| (base_i64 + i).wrapping_mul(6364136223846793005)),
        );
        let user_id = Int64Array::from_iter_values((0..rows_i64).map(|i| (base_i64 + i) % 100_000));
        let url = StringArray::from_iter_values(
            (0..chunk_rows).map(|i| url_pool[(base + i) % url_pool.len()].as_str()),
        );
        let phrase = StringArray::from_iter_values((0..chunk_rows).map(|i| match (base + i) % 5 {
            0 => "google",
            1 => "vortex columnar",
            2 => "rust parquet",
            _ => "",
        }));
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(event_time),
                Arc::new(watch_id),
                Arc::new(user_id),
                Arc::new(url),
                Arc::new(phrase),
            ],
        )?;
        let arr = session
            .arrow()
            .from_arrow_record_batch(rb, schema.as_ref())?
            .into_array();
        vx_chunks.push(Ok(arr));
    }

    let stream = ArrayStreamAdapter::new(vx_dtype, futures::stream::iter(vx_chunks));
    let mut file = tokio::fs::File::create(&path).await?;
    session.write_options().write(&mut file, stream).await?;
    let len = tokio::fs::metadata(&path).await?.len();
    Ok((path, len))
}

async fn bench_parquet(
    name: &str,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    cols: &[usize],
) -> BenchResult {
    let mut times = Vec::with_capacity(3);
    let mut rows = 0usize;
    for iter in 0..4 {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let t0 = Instant::now();
        #[allow(deprecated)]
        let reader = ParquetObjectReader::new(Arc::clone(&store), path.clone());
        let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), cols.iter().copied());
        let stream = builder.with_projection(mask).build()?;
        let batches: Vec<_> = stream.try_collect().await?;
        rows = batches.iter().map(RecordBatch::num_rows).sum();
        if iter > 0 {
            times.push(t0.elapsed());
        }
    }
    times.sort_unstable();
    print_row(
        name,
        "parquet-rs",
        store_name,
        rows,
        times[1],
        throttled,
        None,
    );
    Ok(())
}

async fn bench_vortex(
    session: &VortexSession,
    name: &str,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    cols: &[usize],
) -> BenchResult {
    let mut times = Vec::with_capacity(3);
    let mut rows = 0usize;
    for iter in 0..4 {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let t0 = Instant::now();
        let file: VortexFile = session
            .open_options()
            .open_object_store(&store, path.clone())
            .await?;
        let mut scan = file.scan()?;
        let schema = if let Some(sf) = file.dtype().as_struct_fields_opt() {
            let names: Vec<_> = cols
                .iter()
                .filter_map(|&idx| sf.field_name(idx).cloned())
                .collect();
            let proj = vortex::expr::select(names, vortex::expr::root()).bind(file.dtype())?;
            let proj_dtype = proj.dtype().clone();
            scan = scan.with_projection(proj);
            Arc::new(session.arrow().to_arrow_schema(&proj_dtype)?)
        } else {
            Arc::new(session.arrow().to_arrow_schema(file.dtype())?)
        };
        let stream = scan.into_record_batch_stream(schema)?;
        let batches: Vec<_> = stream.try_collect().await?;
        rows = batches.iter().map(RecordBatch::num_rows).sum();
        if iter > 0 {
            times.push(t0.elapsed());
        }
    }
    times.sort_unstable();
    print_row(
        name,
        "vortex-v1",
        store_name,
        rows,
        times[1],
        throttled,
        None,
    );
    Ok(())
}

async fn bench_vortex_v2(
    session: &VortexSession,
    name: &str,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    cols: &[usize],
) -> BenchResult {
    let mut times = Vec::with_capacity(3);
    let mut rows = 0usize;
    for iter in 0..4 {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let t0 = Instant::now();
        let file: VortexFile = session
            .open_options()
            .open_object_store(&store, path.clone())
            .await?;
        let scan_file = file.scan_file();
        let mut scan = vortex::scan::prepare::ScanBuilder::new(session.clone(), scan_file);
        let schema = if let Some(sf) = file.dtype().as_struct_fields_opt() {
            let names: Vec<_> = cols
                .iter()
                .filter_map(|&idx| sf.field_name(idx).cloned())
                .collect();
            let proj = vortex::expr::select(names, vortex::expr::root()).bind(file.dtype())?;
            let proj_dtype = proj.dtype().clone();
            scan = scan.with_projection(proj);
            Arc::new(session.arrow().to_arrow_schema(&proj_dtype)?)
        } else {
            Arc::new(session.arrow().to_arrow_schema(file.dtype())?)
        };
        let driver = vortex::scan::execution::driver::ScanDriver::new(session.handle(), 16, false);
        let stream = driver.run_record_batches(scan, Some(schema));
        let batches: Vec<_> = stream.try_collect().await?;
        rows = batches.iter().map(RecordBatch::num_rows).sum();
        if iter > 0 {
            times.push(t0.elapsed());
        }
    }
    times.sort_unstable();
    print_row(
        name,
        "vortex-v2",
        store_name,
        rows,
        times[1],
        throttled,
        None,
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn bench_scandal_vortex(
    session: &VortexSession,
    name: &str,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    local_fs_path: Option<&std::path::Path>,
    file_size: u64,
    cols: &[usize],
    num_workers: usize,
    io_concurrency: usize,
) -> BenchResult {
    let is_cloud = throttled.is_some();
    let metrics = measure_scandal_vortex_median(
        session,
        store,
        throttled,
        path,
        local_fs_path,
        file_size,
        cols,
        num_workers,
        io_concurrency,
        is_cloud,
        true,
    )
    .await?;
    let rows = usize::try_from(metrics.rows).unwrap_or(usize::MAX);
    print_row(
        name,
        "scandal-vortex",
        store_name,
        rows,
        Duration::from_secs_f64(metrics.wall_ms / 1000.0),
        throttled,
        Some(&metrics),
    );
    Ok(())
}

fn plan_parallelism(plan: &scandal::Plan) -> usize {
    match plan {
        scandal::Plan::Concat { children, .. } => children.len().max(1),
        scandal::Plan::Zoned { data, .. } | scandal::Plan::Deleted { data, .. } => {
            plan_parallelism(data)
        }
        _ => 1,
    }
}

#[allow(clippy::too_many_arguments)]
async fn measure_scandal_vortex_median(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    local_fs_path: Option<&std::path::Path>,
    file_size: u64,
    cols: &[usize],
    num_workers: usize,
    io_concurrency: usize,
    is_cloud: bool,
    clamp_to_morsels: bool,
) -> BenchResult<RunMetrics> {
    let mut runs = Vec::with_capacity(3);
    for iter in 0..4 {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let t0 = Instant::now();

        let limits = if is_cloud {
            IoLimits::object_storage()
        } else {
            IoLimits::nvme()
        };
        let scheduler = Arc::new(IoScheduler::new(limits, None));
        let spec = if is_cloud {
            ObjectSpec::object_storage(path.as_ref(), None)
        } else {
            // Segment-aligned direct NVMe spec (`coalesce: None` -> 100% zero-copy `EntryState::Held`,
            // zero `DetachPolicy` memcpy across multi-MB files!).
            ObjectSpec::new(
                scandal::ObjectIdentity::named(path.as_ref()),
                128,
                None,
                Some(file_size),
            )
        };
        let obj_id = scheduler.register(spec);
        let builder = if is_cloud {
            VortexPlanBuilder::new(session.clone(), obj_id).with_target_morsel_rows(None)
        } else {
            VortexPlanBuilder::new(session.clone(), obj_id)
        };

        #[cfg(unix)]
        let opened_local_fd: Option<Arc<File>> = match local_fs_path {
            Some(p) => Some(Arc::new(File::open(p)?)),
            None => None,
        };
        #[cfg(not(unix))]
        let opened_local_fd: Option<Arc<File>> = None;

        let (dtype, plan) = {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let known_sz = local_fs_path.map(|_| file_size);
            let mut open_fut = Box::pin(async {
                let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
                builder.open_sans_io(known_sz, &mut io_cx).await
            });
            let (footer, plan) = loop {
                let drv_waiter = scheduler.driver_waiter();
                let poll_res = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                    Poll::Ready(r) => Poll::Ready(Some(r)),
                    Poll::Pending => Poll::Ready(None),
                })
                .await;
                if let Some(res) = poll_res {
                    break res?;
                }
                #[cfg(unix)]
                if let Some(ref f) = opened_local_fd {
                    let mut reads = Vec::new();
                    scheduler.take_reads(usize::MAX, &mut reads);
                    for pr in reads {
                        let res = execute_local_pread(f, file_size, pr.read);
                        scheduler.complete(pr.id, res);
                    }
                    continue;
                }
                let pumped = ObjectStoreIoPump::pump_once(&scheduler, &store, io_concurrency).await;
                if pumped == 0 {
                    poll_fn(|cx| {
                        if drv_waiter.register(cx.waker().clone()) {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                }
            };
            (footer.layout().dtype().clone(), plan)
        };

        let proj_mask = ColMask::from_indices(cols.iter().map(|&c| FieldId(c)).collect());
        let stage_scope = scheduler.scope();
        let mut stage_sess = scheduler.session(&stage_scope);
        if is_cloud {
            let _ = VortexPlanBuilder::announce_plan_reads(
                &plan,
                &proj_mask,
                &scheduler,
                &mut stage_sess,
                &stage_scope,
            )?;
        } else {
            let _ = VortexPlanBuilder::prefetch_plan_reads(
                &plan,
                &proj_mask,
                &scheduler,
                &mut stage_sess,
                &stage_scope,
            )?;
        }

        let effective_workers = if clamp_to_morsels {
            num_workers.min(plan_parallelism(&plan)).max(1)
        } else {
            num_workers.max(1)
        };

        let mut run_metrics = if let Some(local_fd) = opened_local_fd {
            run_scandal_nvme_to_arrow(
                plan,
                proj_mask,
                &dtype,
                cols,
                scheduler,
                local_fd,
                file_size,
                session.clone(),
                effective_workers,
            )
            .await?
        } else {
            let arrow_target_field = build_arrow_target_field(session, &dtype, cols)?;
            let blueprint = Arc::new(Blueprint::compile(None, proj_mask));
            let scan = Arc::new(Scan::open_with_scheduler(
                plan,
                blueprint,
                scheduler,
                OrderMode::Unordered,
            ));
            run_scandal_cloud_to_arrow(
                scan,
                Arc::clone(&store),
                path.clone(),
                session.clone(),
                arrow_target_field,
                effective_workers,
                io_concurrency,
            )
            .await?
        };
        drop(stage_scope);

        // Include full open + footer + scan + Arrow RecordBatch materialization in `wall_ms`!
        let total_elapsed = t0.elapsed();
        run_metrics.wall_ms = total_elapsed.as_secs_f64() * 1000.0;
        run_metrics.rows_per_sec = if total_elapsed.as_secs_f64() > 0.0 {
            (run_metrics.rows as f64) / total_elapsed.as_secs_f64()
        } else {
            0.0
        };

        if iter > 0 {
            runs.push(run_metrics);
        }
    }
    runs.sort_by(|a, b| a.wall_ms.total_cmp(&b.wall_ms));
    Ok(runs[1])
}

fn build_arrow_target_field(
    session: &VortexSession,
    dtype: &vortex_array::dtype::DType,
    cols: &[usize],
) -> BenchResult<Arc<Field>> {
    if let Some(sf) = dtype.as_struct_fields_opt() {
        let names: Vec<_> = cols
            .iter()
            .filter_map(|&idx| sf.field_name(idx).cloned())
            .collect();
        let proj = vortex::expr::select(names, vortex::expr::root()).bind(dtype)?;
        let schema = session.arrow().to_arrow_schema(proj.dtype())?;
        Ok(Arc::new(Field::new_struct(
            "",
            schema.fields().clone(),
            false,
        )))
    } else {
        let schema = session.arrow().to_arrow_schema(dtype)?;
        Ok(Arc::new(Field::new_struct(
            "",
            schema.fields().clone(),
            false,
        )))
    }
}

#[cfg(unix)]
fn execute_local_pread(
    file: &File,
    file_len: u64,
    read: ByteRead,
) -> Result<ReadResult, Arc<vortex::error::VortexError>> {
    match read {
        ByteRead::Range {
            offset,
            len,
            alignment,
        } => read_local_pread(file, offset, usize::try_from(len).unwrap_or(0), alignment),
        ByteRead::Suffix { len } => {
            let l = u64::from(len).min(file_len);
            read_local_pread(
                file,
                file_len.saturating_sub(l),
                usize::try_from(l).unwrap_or(0),
                read.alignment(),
            )
            .map(|mut r| {
                r.object_len = Some(file_len);
                r
            })
        }
    }
}

fn run_nvme_worker_blocking(
    scan: &Scan,
    session: &VortexSession,
    target_field: &Field,
    file: &File,
    file_len: u64,
    t0: Instant,
) -> vortex::error::VortexResult<(WorkerStats, usize)> {
    let mut w = scan.worker();
    let mut exec_ctx = session.create_execution_ctx();
    let unparker = Arc::new(ThreadUnparker(std::thread::current()));
    let waker = Waker::from(unparker);
    let mut arrow_rows = 0usize;
    let mut inline_reads = Vec::with_capacity(2);
    #[cfg(not(unix))]
    let _ = (file, file_len);
    loop {
        let now_ns = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
        match w.step(now_ns)? {
            Progress::Batch(arr) => {
                let arrow = arr.execute_arrow(Some(target_field), &mut exec_ctx)?;
                let rb = RecordBatch::from(arrow.as_struct().clone());
                arrow_rows = arrow_rows.saturating_add(rb.num_rows());
            }
            Progress::Yield => {}
            Progress::Blocked(waiter) => {
                inline_reads.clear();
                scan.scheduler().take_reads(1, &mut inline_reads);
                if !inline_reads.is_empty() {
                    #[cfg(unix)]
                    for pr in inline_reads.drain(..) {
                        let res = execute_local_pread(file, file_len, pr.read);
                        scan.scheduler().complete(pr.id, res);
                    }
                    continue;
                }
                if !waiter.register(waker.clone()) {
                    std::thread::park();
                }
            }
            Progress::Done => break,
        }
    }
    Ok((w.stats(), arrow_rows))
}

#[allow(clippy::too_many_arguments)]
async fn run_scandal_nvme_to_arrow(
    plan: Arc<scandal::Plan>,
    proj_mask: ColMask,
    dtype: &vortex_array::dtype::DType,
    cols: &[usize],
    scheduler: Arc<IoScheduler>,
    file: Arc<File>,
    file_len: u64,
    session: VortexSession,
    workers_n: usize,
) -> BenchResult<RunMetrics> {
    let t0 = Instant::now();
    // Dispatch async NVMe `pread` prefetcher tasks onto the warm Tokio blocking pool FIRST so
    // `IoIntent::Prefetch` reads populate `EntryState::Held` zero-copy while schema/scan setup runs!
    let stop_prefetch = Arc::new(AtomicBool::new(false));
    let num_io_pumps = if file_len >= (4 << 20) {
        4
    } else if file_len >= (512 << 10) {
        2
    } else {
        1
    };
    let mut pump_handles = Vec::with_capacity(num_io_pumps);
    for _ in 0..num_io_pumps {
        let sched_io = Arc::clone(&scheduler);
        let file_io = Arc::clone(&file);
        let stop_io = Arc::clone(&stop_prefetch);
        pump_handles.push(tokio::task::spawn_blocking(move || {
            #[cfg(not(unix))]
            let _ = (&file_io, file_len);
            let mut reads = Vec::with_capacity(8);
            while !stop_io.load(Ordering::Relaxed) {
                reads.clear();
                sched_io.take_reads(4, &mut reads);
                if reads.is_empty() {
                    std::thread::yield_now();
                    reads.clear();
                    sched_io.take_reads(4, &mut reads);
                    if reads.is_empty() {
                        break;
                    }
                }
                #[cfg(unix)]
                for pr in reads.drain(..) {
                    let res = execute_local_pread(&file_io, file_len, pr.read);
                    sched_io.complete(pr.id, res);
                }
            }
        }));
    }

    let target_field = build_arrow_target_field(&session, dtype, cols)?;
    let blueprint = Arc::new(Blueprint::compile(None, proj_mask));
    let scan = Arc::new(Scan::open_with_scheduler(
        plan,
        blueprint,
        Arc::clone(&scheduler),
        OrderMode::Unordered,
    ));

    let mut arrow_total_rows = 0usize;
    let mut stats = Vec::with_capacity(workers_n);
    if workers_n == 1 {
        let (st, r) =
            run_nvme_worker_blocking(&scan, &session, &target_field, &file, file_len, t0)?;
        arrow_total_rows = r;
        stats.push(st);
    } else {
        let mut handles = Vec::with_capacity(workers_n);
        for _ in 0..workers_n {
            let scan_w = Arc::clone(&scan);
            let sess_w = session.clone();
            let field_w = Arc::clone(&target_field);
            let file_w = Arc::clone(&file);
            handles.push(tokio::task::spawn_blocking(move || {
                run_nvme_worker_blocking(&scan_w, &sess_w, &field_w, &file_w, file_len, t0)
            }));
        }
        for h in handles {
            let (st, r) = h.await??;
            arrow_total_rows = arrow_total_rows.saturating_add(r);
            stats.push(st);
        }
    }

    stop_prefetch.store(true, Ordering::Relaxed);
    for ph in pump_handles {
        let _ = ph.await;
    }

    let elapsed = t0.elapsed();
    let wall_ms = elapsed.as_secs_f64() * 1000.0;
    let total_rows = u64::try_from(arrow_total_rows).unwrap_or(0);
    let rows_per_sec = if elapsed.as_secs_f64() > 0.0 {
        (total_rows as f64) / elapsed.as_secs_f64()
    } else {
        0.0
    };
    let mut total_cpu = 0_u64;
    let mut total_io = 0_u64;
    let mut total_frontier = 0_u64;
    let mut total_budget = 0_u64;
    for st in stats {
        total_cpu = total_cpu.saturating_add(st.cpu_work_ns);
        total_io = total_io.saturating_add(st.io_blocked_ns);
        total_frontier = total_frontier.saturating_add(st.frontier_blocked_ns);
        total_budget = total_budget.saturating_add(st.budget_blocked_ns);
    }
    let total_ns = total_cpu
        .saturating_add(total_io)
        .saturating_add(total_frontier)
        .saturating_add(total_budget)
        .max(1) as f64;
    Ok(RunMetrics {
        wall_ms,
        rows: total_rows,
        rows_per_sec,
        cpu_util_pct: (total_cpu as f64) * 100.0 / total_ns,
        io_wait_pct: (total_io as f64) * 100.0 / total_ns,
        frontier_wait_pct: (total_frontier as f64) * 100.0 / total_ns,
        budget_wait_pct: (total_budget as f64) * 100.0 / total_ns,
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_scandal_cloud_to_arrow(
    scan: Arc<Scan>,
    store: Arc<dyn ObjectStore>,
    location: ObjPath,
    session: VortexSession,
    target_field: Arc<Field>,
    num_workers: usize,
    io_concurrency: usize,
) -> BenchResult<RunMetrics> {
    let t0 = Instant::now();
    let workers_n = num_workers.max(1);
    let max_io = io_concurrency.max(1);
    let mut handles = Vec::with_capacity(workers_n);
    for _ in 0..workers_n {
        let scan_w = Arc::clone(&scan);
        let sess_w = session.clone();
        let field_w = Arc::clone(&target_field);
        handles.push(tokio::task::spawn_blocking(
            move || -> vortex::error::VortexResult<(WorkerStats, usize)> {
                let mut w = scan_w.worker();
                let mut exec_ctx = sess_w.create_execution_ctx();
                let unparker = Arc::new(ThreadUnparker(std::thread::current()));
                let waker = Waker::from(unparker);
                let mut arrow_rows = 0usize;
                loop {
                    let now_ns = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    match w.step(now_ns)? {
                        Progress::Batch(arr) => {
                            let arrow = arr.execute_arrow(Some(field_w.as_ref()), &mut exec_ctx)?;
                            let rb = RecordBatch::from(arrow.as_struct().clone());
                            arrow_rows = arrow_rows.saturating_add(rb.num_rows());
                        }
                        Progress::Yield => {}
                        Progress::Blocked(waiter) => {
                            if !waiter.register(waker.clone()) {
                                std::thread::park();
                            }
                        }
                        Progress::Done => break,
                    }
                }
                Ok((w.stats(), arrow_rows))
            },
        ));
    }

    let mut in_flight = FuturesUnordered::new();
    let mut phys_reads = Vec::new();
    loop {
        let drv_waiter = scan.scheduler().driver_waiter();
        while in_flight.len() < max_io {
            phys_reads.clear();
            scan.scheduler()
                .take_reads(max_io - in_flight.len(), &mut phys_reads);
            if phys_reads.is_empty() {
                break;
            }
            for pr in phys_reads.drain(..) {
                let store_c = Arc::clone(&store);
                let loc_c = location.clone();
                in_flight.push(async move {
                    let res = execute_store_read(&store_c, &loc_c, pr.read).await;
                    (pr.id, res)
                });
            }
        }

        if !in_flight.is_empty() {
            let waiter_fut = poll_fn(|cx| {
                if drv_waiter.register(cx.waker().clone()) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            });
            futures::pin_mut!(waiter_fut);
            match select(in_flight.next(), waiter_fut).await {
                Either::Left((Some((id, res)), _)) => {
                    scan.scheduler().complete(id, res);
                }
                Either::Left((None, _)) | Either::Right(((), _)) => {}
            }
        } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
            break;
        } else {
            tokio::task::yield_now().await;
        }
    }

    let mut total_rows = 0_u64;
    let mut total_cpu = 0_u64;
    let mut total_io = 0_u64;
    let mut total_frontier = 0_u64;
    let mut total_budget = 0_u64;
    for h in handles {
        let (st, arrow_rows) = h.await??;
        total_rows =
            total_rows.saturating_add(u64::try_from(arrow_rows).unwrap_or(st.rows_emitted));
        total_cpu = total_cpu.saturating_add(st.cpu_work_ns);
        total_io = total_io.saturating_add(st.io_blocked_ns);
        total_frontier = total_frontier.saturating_add(st.frontier_blocked_ns);
        total_budget = total_budget.saturating_add(st.budget_blocked_ns);
    }

    let elapsed = t0.elapsed();
    let wall_ms = elapsed.as_secs_f64() * 1000.0;
    let rows_per_sec = if elapsed.as_secs_f64() > 0.0 {
        (total_rows as f64) / elapsed.as_secs_f64()
    } else {
        0.0
    };
    let total_ns = total_cpu
        .saturating_add(total_io)
        .saturating_add(total_frontier)
        .saturating_add(total_budget)
        .max(1) as f64;
    Ok(RunMetrics {
        wall_ms,
        rows: total_rows,
        rows_per_sec,
        cpu_util_pct: (total_cpu as f64) * 100.0 / total_ns,
        io_wait_pct: (total_io as f64) * 100.0 / total_ns,
        frontier_wait_pct: (total_frontier as f64) * 100.0 / total_ns,
        budget_wait_pct: (total_budget as f64) * 100.0 / total_ns,
    })
}

async fn execute_store_read(
    store: &Arc<dyn ObjectStore>,
    loc: &ObjPath,
    read: ByteRead,
) -> Result<ReadResult, Arc<vortex::error::VortexError>> {
    match read {
        ByteRead::Range {
            offset,
            len,
            alignment,
        } => {
            let end = offset.saturating_add(u64::from(len));
            let bytes = store
                .get_range(loc, offset..end)
                .await
                .map_err(|e| Arc::new(vortex::error::vortex_err!("{e}")))?;
            let bb = vortex::buffer::ByteBuffer::from(bytes).aligned(alignment);
            Ok(ReadResult::new(BufferHandle::new_host(bb), None))
        }
        ByteRead::Suffix { len } => {
            let resp = store
                .get_opts(
                    loc,
                    GetOptions {
                        range: Some(GetRange::Suffix(u64::from(len))),
                        ..Default::default()
                    },
                )
                .await
                .map_err(|e| Arc::new(vortex::error::vortex_err!("{e}")))?;
            let total_size = resp.meta.size;
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| Arc::new(vortex::error::vortex_err!("{e}")))?;
            let bb = vortex::buffer::ByteBuffer::from(bytes).aligned(read.alignment());
            Ok(ReadResult::new(
                BufferHandle::new_host(bb),
                Some(total_size),
            ))
        }
    }
}

#[cfg(unix)]
fn read_local_pread(
    file: &File,
    offset: u64,
    length: usize,
    alignment: vortex::buffer::Alignment,
) -> Result<ReadResult, Arc<vortex::error::VortexError>> {
    let mut buf = vortex::buffer::ByteBufferMut::zeroed_aligned(length, alignment);
    file.read_exact_at(buf.as_mut_slice(), offset)
        .map_err(|e| Arc::new(vortex::error::vortex_err!("pread error: {e}")))?;
    Ok(ReadResult::new(BufferHandle::new_host(buf.freeze()), None))
}

fn print_row(
    dataset: &str,
    engine: &str,
    store: &str,
    rows: usize,
    elapsed: Duration,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    metrics: Option<&RunMetrics>,
) {
    let wall_ms = elapsed.as_secs_f64() * 1000.0;
    let rows_per_s = if elapsed.as_secs_f64() > 0.0 {
        (rows as f64) / elapsed.as_secs_f64()
    } else {
        0.0
    };
    let (gets, bytes, max_if) = match throttled {
        Some(t) => {
            let m = t.metrics();
            (m.gets, m.bytes, m.max_in_flight)
        }
        None => (0, 0, 0),
    };
    let (cpu_str, io_str) = match metrics {
        Some(m) => (
            format!("{:>5.1}%", m.cpu_util_pct),
            format!("{:>5.1}%", m.io_wait_pct),
        ),
        None => ("   n/a".to_string(), "   n/a".to_string()),
    };
    println!(
        "{:<15} | {:<14} | {:<8} | {:>9.2} | {:>12.0} | {:>5} | {:>10} | {:>6} | {:>6} | {:>6}",
        dataset, engine, store, wall_ms, rows_per_s, gets, bytes, max_if, cpu_str, io_str
    );
}

#[derive(Copy, Clone)]
enum FilteredQueryKind {
    LineitemFlt,
    ClickbenchLike,
    LineitemAgg,
}

fn run_filtered_and_agg_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &std::path::Path,
    session: &VortexSession,
) -> BenchResult {
    println!(
        "\n=== 4. Filtered & 0-I/O Aggregate Head-to-Head (`vortex-v1` vs `vortex-v2` vs `scandal-vortex`, NVMe & S3 50ms) ==="
    );
    println!(
        "{:<15} | {:<14} | {:<8} | {:>9} | {:>12} | {:>5} | {:>10} | {:>6} | {:>6} | {:>6}",
        "query", "engine", "store", "wall_ms", "rows/s", "gets", "bytes", "max_if", "cpu%", "io_w%"
    );
    println!("{}", "-".repeat(112));

    let li_paths = DatasetGen::ensure(cache_dir, DatasetKind::LineitemSf01, session)?;
    let abs_li = std::fs::canonicalize(&li_paths.vortex)?;
    let li_size = std::fs::metadata(&abs_li)?.len();
    let li_obj =
        ObjPath::from_filesystem_path(&abs_li).map_err(|e| format!("li obj path: {e:?}"))?;

    let cb_paths = DatasetGen::ensure(cache_dir, DatasetKind::Clickbench1M, session)?;
    let abs_cb = std::fs::canonicalize(&cb_paths.vortex)?;
    let cb_size = std::fs::metadata(&abs_cb)?.len();
    let cb_obj =
        ObjPath::from_filesystem_path(&abs_cb).map_err(|e| format!("cb obj path: {e:?}"))?;

    let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());

    let cases = [
        (
            FilteredQueryKind::LineitemFlt,
            "lineitem_flt",
            &abs_li,
            &li_obj,
            li_size,
            vec![0usize, 1, 2],
            6_742usize,
        ),
        (
            FilteredQueryKind::ClickbenchLike,
            "clickbench_like",
            &abs_cb,
            &cb_obj,
            cb_size,
            vec![0usize, 3],
            50_000usize,
        ),
        (
            FilteredQueryKind::LineitemAgg,
            "lineitem_agg",
            &abs_li,
            &li_obj,
            li_size,
            Vec::new(),
            600_000usize,
        ),
    ];

    for (qkind, label, abs_vx, vx_obj, vx_size, proj_cols, expected_rows) in cases {
        for is_cloud in [false, true] {
            let store_name = if is_cloud { "s3_50ms" } else { "nvme" };

            // 1. vortex-v1
            let t_v1 = is_cloud.then(|| {
                Arc::new(ThrottledObjectStore::new(
                    Arc::clone(&local),
                    S3_TTFB,
                    S3_BW_BYTES_PER_SEC,
                ))
            });
            let store_v1: Arc<dyn ObjectStore> = match &t_v1 {
                Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
                None => Arc::clone(&local),
            };
            rt.block_on(bench_vortex_filtered_or_agg(
                session,
                false,
                qkind,
                label,
                store_name,
                store_v1,
                t_v1.as_ref(),
                vx_obj,
                &proj_cols,
                expected_rows,
            ))?;

            // 2. vortex-v2
            let t_v2 = is_cloud.then(|| {
                Arc::new(ThrottledObjectStore::new(
                    Arc::clone(&local),
                    S3_TTFB,
                    S3_BW_BYTES_PER_SEC,
                ))
            });
            let store_v2: Arc<dyn ObjectStore> = match &t_v2 {
                Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
                None => Arc::clone(&local),
            };
            rt.block_on(bench_vortex_filtered_or_agg(
                session,
                true,
                qkind,
                label,
                store_name,
                store_v2,
                t_v2.as_ref(),
                vx_obj,
                &proj_cols,
                expected_rows,
            ))?;

            // 3. scandal-vortex
            let t_sv = is_cloud.then(|| {
                Arc::new(ThrottledObjectStore::new(
                    Arc::clone(&local),
                    S3_TTFB,
                    S3_BW_BYTES_PER_SEC,
                ))
            });
            let store_sv: Arc<dyn ObjectStore> = match &t_sv {
                Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
                None => Arc::clone(&local),
            };
            rt.block_on(bench_scandal_vortex_filtered_or_agg(
                session,
                qkind,
                label,
                store_name,
                store_sv,
                t_sv.as_ref(),
                vx_obj,
                (!is_cloud).then_some(abs_vx.as_path()),
                vx_size,
                &proj_cols,
                expected_rows,
            ))?;
        }
    }

    Ok(())
}

fn build_vortex_filter_expr(kind: FilteredQueryKind) -> Option<vortex::expr::Expression> {
    use vortex::expr::{and, get_item, gt_eq, lit, lt, root};
    match kind {
        FilteredQueryKind::LineitemFlt => Some(and(
            gt_eq(get_item("l_shipdate", root()), lit(10_400_i32)),
            lt(get_item("l_discount", root()), lit(0.03_f64)),
        )),
        FilteredQueryKind::ClickbenchLike => Some(and(
            vortex::expr::like(get_item("SearchPhrase", root()), lit("%vortex%")),
            vortex::expr::like(get_item("URL", root()), lit("%vortex%")),
        )),
        FilteredQueryKind::LineitemAgg => None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn bench_vortex_filtered_or_agg(
    session: &VortexSession,
    use_v2: bool,
    qkind: FilteredQueryKind,
    label: &str,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    proj_cols: &[usize],
    expected_rows: usize,
) -> BenchResult {
    let engine_name = if use_v2 { "vortex-v2" } else { "vortex-v1" };
    let mut times = Vec::with_capacity(3);
    let mut out_rows = 0usize;

    for iter in 0..4 {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let t0 = Instant::now();
        let file: VortexFile = session
            .open_options()
            .open_object_store(&store, path.clone())
            .await?;

        let active_cols: &[usize] = match qkind {
            FilteredQueryKind::LineitemAgg => &[0],
            _ => proj_cols,
        };
        let sf = file
            .dtype()
            .as_struct_fields_opt()
            .ok_or("expected struct VortexFile")?;
        let names: Vec<_> = active_cols
            .iter()
            .filter_map(|&idx| sf.field_name(idx).cloned())
            .collect();
        let proj = vortex::expr::select(names, vortex::expr::root()).bind(file.dtype())?;
        let schema = Arc::new(session.arrow().to_arrow_schema(proj.dtype())?);
        let filter_bound = match build_vortex_filter_expr(qkind) {
            Some(expr) => Some(expr.bind(file.dtype())?),
            None => None,
        };

        let batches: Vec<RecordBatch> = if use_v2 {
            let scan = vortex::scan::prepare::ScanBuilder::new(session.clone(), file.scan_file())
                .with_projection(proj)
                .with_some_filter(filter_bound);
            let driver =
                vortex::scan::execution::driver::ScanDriver::new(session.handle(), 16, false);
            driver
                .run_record_batches(scan, Some(schema))
                .try_collect()
                .await?
        } else {
            let mut scan = file.scan()?.with_projection(proj);
            if let Some(f) = filter_bound {
                scan = scan.with_filter(f);
            }
            scan.into_record_batch_stream(schema)?.try_collect().await?
        };

        if matches!(qkind, FilteredQueryKind::LineitemAgg) {
            let mut count = 0usize;
            let mut min_v = i32::MAX;
            let mut max_v = i32::MIN;
            for b in &batches {
                count += b.num_rows();
                let arr = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int32Array>()
                    .ok_or("expected Int32Array for l_shipdate")?;
                if let Some(lo) = arrow_arith_min(arr) {
                    min_v = min_v.min(lo);
                }
                if let Some(hi) = arrow_arith_max(arr) {
                    max_v = max_v.max(hi);
                }
            }
            if count != expected_rows || min_v != 8_000 || max_v != 10_505 {
                return Err(
                    format!("{engine_name} agg mismatch: got ({count}, {min_v}, {max_v})").into(),
                );
            }
            out_rows = count;
        } else {
            out_rows = batches.iter().map(RecordBatch::num_rows).sum();
            if out_rows != expected_rows {
                return Err(format!(
                    "{engine_name} row mismatch on {label}: got {out_rows}, expected {expected_rows}"
                )
                .into());
            }
        }

        if iter > 0 {
            times.push(t0.elapsed());
        }
    }
    times.sort_unstable();
    print_row(
        label,
        engine_name,
        store_name,
        out_rows,
        times[1],
        throttled,
        None,
    );
    Ok(())
}

fn arrow_arith_min(arr: &arrow_array::Int32Array) -> Option<i32> {
    arr.values().iter().copied().min()
}

fn arrow_arith_max(arr: &arrow_array::Int32Array) -> Option<i32> {
    arr.values().iter().copied().max()
}

#[allow(clippy::too_many_arguments)]
async fn bench_scandal_vortex_filtered_or_agg(
    session: &VortexSession,
    qkind: FilteredQueryKind,
    label: &str,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    local_fs_path: Option<&std::path::Path>,
    file_size: u64,
    proj_cols: &[usize],
    expected_rows: usize,
) -> BenchResult {
    let is_cloud = throttled.is_some();
    let is_agg = matches!(qkind, FilteredQueryKind::LineitemAgg);
    let mut runs = Vec::with_capacity(3);

    for iter in 0..4 {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let t0 = Instant::now();

        let limits = if is_cloud {
            IoLimits::object_storage()
        } else {
            IoLimits::nvme()
        };
        let scheduler = Arc::new(IoScheduler::new(limits, None));
        let spec = if is_cloud {
            ObjectSpec::object_storage(path.as_ref(), None)
        } else {
            ObjectSpec::new(
                scandal::ObjectIdentity::named(path.as_ref()),
                128,
                None,
                Some(file_size),
            )
        };
        let obj_id = scheduler.register(spec);
        let mut builder = if is_cloud {
            VortexPlanBuilder::new(session.clone(), obj_id).with_target_morsel_rows(None)
        } else if matches!(qkind, FilteredQueryKind::ClickbenchLike) {
            VortexPlanBuilder::new(session.clone(), obj_id).with_target_morsel_rows(Some(65_536))
        } else {
            VortexPlanBuilder::new(session.clone(), obj_id)
        };
        if is_agg {
            // Aggregate-only scan needs ONLY the 64 KiB footer (`0` data bytes!).
            builder = builder.with_initial_read_size(65_536);
        }

        let proj_mask = ColMask::from_indices(proj_cols.iter().map(|&c| FieldId(c)).collect());
        let blueprint = match qkind {
            FilteredQueryKind::LineitemFlt => {
                let pred = scandal::compile::PredicateExpr::And(vec![
                    scandal::compile::PredicateExpr::Compare {
                        op: scandal::compile::CompareOp::Gte,
                        mode: scandal::compile::CompareMode::TotalOrder,
                        col: FieldId(0),
                        lit: vortex_array::scalar::Scalar::from(10_400_i32),
                    },
                    scandal::compile::PredicateExpr::Compare {
                        op: scandal::compile::CompareOp::Lt,
                        mode: scandal::compile::CompareMode::Float,
                        col: FieldId(1),
                        lit: vortex_array::scalar::Scalar::from(0.03_f64),
                    },
                ]);
                Arc::new(Blueprint::compile(Some(&pred), proj_mask))
            }
            FilteredQueryKind::ClickbenchLike => {
                let pred = scandal::compile::PredicateExpr::And(vec![
                    scandal::compile::PredicateExpr::Contains {
                        col: FieldId(4),
                        needle: Arc::from("vortex"),
                    },
                    scandal::compile::PredicateExpr::Contains {
                        col: FieldId(3),
                        needle: Arc::from("vortex"),
                    },
                ]);
                Arc::new(Blueprint::compile(Some(&pred), proj_mask))
            }
            FilteredQueryKind::LineitemAgg => {
                use scandal::plan::{AggRequest, AggregateFnVTableExt, NumericalAggregateOpts};
                use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
                use vortex_array::dtype::{DType, Nullability, PType};
                let shipdate_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
                let lineitem_dt =
                    DType::struct_([("l_shipdate", shipdate_dt)], Nullability::NonNullable);
                let mut aggs = vec![AggRequest::row_count()];
                if let Ok(r) = AggRequest::top_field(
                    &lineitem_dt,
                    FieldId(0),
                    Min.bind(NumericalAggregateOpts::default()),
                ) {
                    aggs.push(r);
                }
                if let Ok(r) = AggRequest::top_field(
                    &lineitem_dt,
                    FieldId(0),
                    Max.bind(NumericalAggregateOpts::default()),
                ) {
                    aggs.push(r);
                }
                Arc::new(Blueprint::compile_aggregates(None, aggs))
            }
        };

        #[cfg(unix)]
        let opened_local_fd: Option<Arc<File>> = match local_fs_path {
            Some(p) => Some(Arc::new(File::open(p)?)),
            None => None,
        };
        #[cfg(not(unix))]
        let opened_local_fd: Option<Arc<File>> = None;

        let (dtype, plan) = {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let known_sz = local_fs_path.map(|_| file_size);
            let mut open_fut = Box::pin(async {
                let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
                builder
                    .open_pruned_sans_io(known_sz, &blueprint.conjuncts, &mut io_cx)
                    .await
            });
            let (footer, plan) = loop {
                let drv_waiter = scheduler.driver_waiter();
                let poll_res = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                    Poll::Ready(r) => Poll::Ready(Some(r)),
                    Poll::Pending => Poll::Ready(None),
                })
                .await;
                if let Some(res) = poll_res {
                    break res?;
                }
                #[cfg(unix)]
                if let Some(ref f) = opened_local_fd {
                    let mut reads = Vec::new();
                    scheduler.take_reads(usize::MAX, &mut reads);
                    for pr in reads {
                        let res = execute_local_pread(f, file_size, pr.read);
                        scheduler.complete(pr.id, res);
                    }
                    continue;
                }
                let pumped = ObjectStoreIoPump::pump_once(&scheduler, &store, 64).await;
                if pumped == 0 {
                    poll_fn(|cx| {
                        if drv_waiter.register(cx.waker().clone()) {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                }
            };
            (footer.layout().dtype().clone(), plan)
        };

        if is_agg {
            let scan = Arc::new(Scan::open_with_scheduler(
                plan,
                blueprint,
                Arc::clone(&scheduler),
                OrderMode::Unordered,
            ));
            let mut w = scan.worker();
            let t_w = Instant::now();
            loop {
                let now_ns = u64::try_from(t_w.elapsed().as_nanos()).unwrap_or(u64::MAX);
                match w.step(now_ns)? {
                    Progress::Batch(_) | Progress::Yield => {}
                    Progress::Blocked(_) => {
                        return Err("expected 0 leaf I/O on 0-I/O lineitem_agg!".into());
                    }
                    Progress::Done => break,
                }
            }
            let scalars = w.finish_aggregates()?;
            if scalars.first() != Some(&vortex_array::scalar::Scalar::from(600_000_u64))
                || scalars.get(1)
                    != Some(&vortex_array::scalar::Scalar::primitive(
                        8_000_i32,
                        vortex_array::dtype::Nullability::Nullable,
                    ))
                || scalars.get(2)
                    != Some(&vortex_array::scalar::Scalar::primitive(
                        10_505_i32,
                        vortex_array::dtype::Nullability::Nullable,
                    ))
            {
                return Err(format!("scandal-vortex agg mismatch: {scalars:?}").into());
            }
            let st = w.stats();
            let total_elapsed = t0.elapsed();
            let total_ns = st
                .cpu_work_ns
                .saturating_add(st.io_blocked_ns)
                .saturating_add(st.frontier_blocked_ns)
                .max(1) as f64;
            let m = RunMetrics {
                wall_ms: total_elapsed.as_secs_f64() * 1000.0,
                rows: expected_rows as u64,
                rows_per_sec: (expected_rows as f64) / total_elapsed.as_secs_f64().max(1e-9),
                cpu_util_pct: (st.cpu_work_ns as f64) * 100.0 / total_ns,
                io_wait_pct: (st.io_blocked_ns as f64) * 100.0 / total_ns,
                frontier_wait_pct: 0.0,
                budget_wait_pct: 0.0,
            };
            if iter > 0 {
                runs.push(m);
            }
            continue;
        }

        let stage_scope = scheduler.scope();
        let mut stage_sess = scheduler.session(&stage_scope);
        let max_workers = if is_cloud { 8 } else { 16 };
        let effective_workers = max_workers.min(plan_parallelism(&plan)).max(1);
        if is_cloud {
            if matches!(qkind, FilteredQueryKind::ClickbenchLike) {
                let _ = VortexPlanBuilder::prefetch_plan_reads(
                    &plan,
                    &blueprint.masks.total_cols,
                    &scheduler,
                    &mut stage_sess,
                    &stage_scope,
                )?;
            } else {
                let _ = VortexPlanBuilder::announce_plan_reads(
                    &plan,
                    &blueprint.masks.total_cols,
                    &scheduler,
                    &mut stage_sess,
                    &stage_scope,
                )?;
            }
        } else {
            let _ = VortexPlanBuilder::prefetch_plan_reads(
                &plan,
                &blueprint.masks.total_cols,
                &scheduler,
                &mut stage_sess,
                &stage_scope,
            )?;
        }

        let arrow_target_field = build_arrow_target_field(session, &dtype, proj_cols)?;
        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            blueprint,
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));

        let mut run_metrics = if let Some(local_fd) = opened_local_fd {
            run_vortex_scan_nvme_to_arrow(
                scan,
                arrow_target_field,
                scheduler,
                local_fd,
                file_size,
                session.clone(),
                effective_workers,
            )
            .await?
        } else {
            run_scandal_cloud_to_arrow(
                scan,
                Arc::clone(&store),
                path.clone(),
                session.clone(),
                arrow_target_field,
                effective_workers,
                64,
            )
            .await?
        };
        drop(stage_scope);

        let got_rows = usize::try_from(run_metrics.rows).unwrap_or(0);
        if got_rows != expected_rows {
            return Err(format!(
                "scandal-vortex row mismatch on {label}: got {got_rows}, expected {expected_rows}"
            )
            .into());
        }

        let total_elapsed = t0.elapsed();
        run_metrics.wall_ms = total_elapsed.as_secs_f64() * 1000.0;
        run_metrics.rows_per_sec =
            (run_metrics.rows as f64) / total_elapsed.as_secs_f64().max(1e-9);
        if iter > 0 {
            runs.push(run_metrics);
        }
    }

    runs.sort_by(|a, b| a.wall_ms.total_cmp(&b.wall_ms));
    let med = runs[1];
    print_row(
        label,
        "scandal-vortex",
        store_name,
        expected_rows,
        Duration::from_secs_f64(med.wall_ms / 1000.0),
        throttled,
        Some(&med),
    );
    Ok(())
}

async fn run_vortex_scan_nvme_to_arrow(
    scan: Arc<Scan>,
    target_field: Arc<Field>,
    scheduler: Arc<IoScheduler>,
    file: Arc<File>,
    file_len: u64,
    session: VortexSession,
    workers_n: usize,
) -> BenchResult<RunMetrics> {
    let t0 = Instant::now();
    let stop_prefetch = Arc::new(AtomicBool::new(false));
    let num_io_pumps = if file_len >= (4 << 20) { 4 } else { 3 };
    let mut pump_handles = Vec::with_capacity(num_io_pumps);
    for _ in 0..num_io_pumps {
        let sched_io = Arc::clone(&scheduler);
        let file_io = Arc::clone(&file);
        let stop_io = Arc::clone(&stop_prefetch);
        pump_handles.push(tokio::task::spawn_blocking(move || {
            #[cfg(not(unix))]
            let _ = (&file_io, file_len);
            let mut reads = Vec::with_capacity(8);
            while !stop_io.load(Ordering::Relaxed) {
                reads.clear();
                sched_io.take_reads(4, &mut reads);
                if reads.is_empty() {
                    std::thread::yield_now();
                    reads.clear();
                    sched_io.take_reads(4, &mut reads);
                    if reads.is_empty() {
                        break;
                    }
                }
                #[cfg(unix)]
                for pr in reads.drain(..) {
                    let res = execute_local_pread(&file_io, file_len, pr.read);
                    sched_io.complete(pr.id, res);
                }
            }
        }));
    }

    let mut arrow_total_rows = 0usize;
    let mut stats = Vec::with_capacity(workers_n);
    if workers_n == 1 {
        let (st, r) =
            run_nvme_worker_blocking(&scan, &session, &target_field, &file, file_len, t0)?;
        arrow_total_rows = r;
        stats.push(st);
    } else {
        let mut handles = Vec::with_capacity(workers_n);
        for _ in 0..workers_n {
            let scan_w = Arc::clone(&scan);
            let sess_w = session.clone();
            let field_w = Arc::clone(&target_field);
            let file_w = Arc::clone(&file);
            handles.push(tokio::task::spawn_blocking(move || {
                run_nvme_worker_blocking(&scan_w, &sess_w, &field_w, &file_w, file_len, t0)
            }));
        }
        for h in handles {
            let (st, r) = h.await??;
            arrow_total_rows = arrow_total_rows.saturating_add(r);
            stats.push(st);
        }
    }

    stop_prefetch.store(true, Ordering::Relaxed);
    for ph in pump_handles {
        let _ = ph.await;
    }

    let elapsed = t0.elapsed();
    let total_rows = u64::try_from(arrow_total_rows).unwrap_or(0);
    let mut total_cpu = 0_u64;
    let mut total_io = 0_u64;
    let mut total_frontier = 0_u64;
    let mut total_budget = 0_u64;
    for st in stats {
        total_cpu = total_cpu.saturating_add(st.cpu_work_ns);
        total_io = total_io.saturating_add(st.io_blocked_ns);
        total_frontier = total_frontier.saturating_add(st.frontier_blocked_ns);
        total_budget = total_budget.saturating_add(st.budget_blocked_ns);
    }
    let total_ns = total_cpu
        .saturating_add(total_io)
        .saturating_add(total_frontier)
        .saturating_add(total_budget)
        .max(1) as f64;
    Ok(RunMetrics {
        wall_ms: elapsed.as_secs_f64() * 1000.0,
        rows: total_rows,
        rows_per_sec: (total_rows as f64) / elapsed.as_secs_f64().max(1e-9),
        cpu_util_pct: (total_cpu as f64) * 100.0 / total_ns,
        io_wait_pct: (total_io as f64) * 100.0 / total_ns,
        frontier_wait_pct: (total_frontier as f64) * 100.0 / total_ns,
        budget_wait_pct: (total_budget as f64) * 100.0 / total_ns,
    })
}
