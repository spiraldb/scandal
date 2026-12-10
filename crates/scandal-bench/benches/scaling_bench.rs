#![allow(
    clippy::expect_used,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_possible_wrap,
    clippy::collapsible_if,
    clippy::let_unit_value,
    clippy::disallowed_methods
)]

//! Multi-core scaling benchmark harness for `vortex-scandal` (Phase 1).
//!
//! Measures scaling from `T = 1` up to `N` cores across four suites:
//! 1. `scan`: End-to-end DataFusion (`df-parquet`, `scandal-pq`, `scandal-vx`, `vortex-v1`) and
//!    direct core `SyncPullScanner` (Parquet & Vortex) on TPC-H `lineitem`.
//! 2. `contention`: Direct `std::thread::scope` micro-benchmarks on core primitives (`IoScheduler`,
//!    `SegmentBudget`, `StealPool`, `S3FifoCache`, `SegmentCache`, `FlightTable`, `WaitQueue`).
//! 3. `cloud`: `SharedIoPump` with an in-memory async `IoDriver` + CPU burn driven by `T` tasks.
//! 4. `tls`: Parquet TLS memory retention probe across `T` persistent worker threads.

use std::collections::BTreeMap;
use std::fs;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use bytes::Bytes;
use datafusion::common::DataFusionError;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::context::SessionContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::prelude::SessionConfig;
use futures::future::BoxFuture;
use object_store::local::LocalFileSystem;
use parquet::file::reader::FileReader;
use scandal::budget::{CacheKey, CacheTier, PinnedKind, S3FifoCache, SegmentBudget, SegmentCache};
use scandal::compile::Blueprint;
use scandal::host::{HostIoDriver, SharedIoPump, SyncPullScanner};
use scandal::io::{
    ByteRead, IoIntent, IoLimits, IoScheduler, MemoryPlacement, ObjectIdentity, ObjectSpec,
    PhysicalRead, Priority, ReadResult, ReadTarget,
};
use scandal::scan::{BenchStealPool, OrderMode};
use scandal::sync::{FlightAcquire, FlightTable, WaitQueue};
use scandal::{ColMask, Scan};
use scandal_bench::tpch_gen::SqlDatasetGen;
use scandal_datafusion::{ScandalFormat, ScandalTableConfig, ScandalTableProvider};
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::VortexPlanBuilder;
use tokio::runtime::Builder as RuntimeBuilder;
use vortex::VortexSessionDefault;
use vortex::error::SharedVortexResult;
use vortex::file::OpenOptionsSessionExt;
use vortex::session::VortexSession;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_datafusion::VortexFormat;
use vortex_io::session::RuntimeSessionExt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Suite {
    All,
    Scan,
    Contention,
    Cloud,
    Tls,
}

struct CliArgs {
    threads: Vec<usize>,
    sf: f64,
    data_dir: Option<PathBuf>,
    suite: Suite,
    iters: usize,
    json_path: Option<PathBuf>,
    engines: Option<Vec<String>>,
    workloads: Option<Vec<String>>,
}

fn default_threads() -> Vec<usize> {
    let max_p = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let mut out = Vec::new();
    let mut t = 1;
    while t < max_p {
        out.push(t);
        t *= 2;
    }
    if out.last().copied() != Some(max_p) {
        out.push(max_p);
    }
    out
}

fn parse_args() -> CliArgs {
    let mut threads = None;
    let mut sf = 1.0_f64;
    let mut data_dir = None;
    let mut suite = Suite::All;
    let mut iters = 3_usize;
    let mut json_path = None;
    let mut engines: Option<Vec<String>> = None;
    let mut workloads: Option<Vec<String>> = None;

    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--threads" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    let parsed: Vec<usize> = v
                        .split(',')
                        .filter_map(|s| s.trim().parse::<usize>().ok())
                        .filter(|&n| n > 0)
                        .collect();
                    if !parsed.is_empty() {
                        threads = Some(parsed);
                    }
                }
            }
            "--sf" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    if let Ok(parsed) = v.parse::<f64>() {
                        sf = parsed;
                    }
                }
            }
            "--data-dir" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    data_dir = Some(PathBuf::from(v));
                }
            }
            "--suite" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    suite = match v.as_str() {
                        "all" => Suite::All,
                        "scan" => Suite::Scan,
                        "contention" => Suite::Contention,
                        "cloud" => Suite::Cloud,
                        "tls" => Suite::Tls,
                        other => {
                            eprintln!("Unknown --suite '{other}', defaulting to all");
                            Suite::All
                        }
                    };
                }
            }
            "--iters" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    if let Ok(parsed) = v.parse::<usize>() {
                        iters = parsed.max(1);
                    }
                }
            }
            "--json" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    json_path = Some(PathBuf::from(v));
                }
            }
            "--engine" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    let parsed: Vec<String> = v
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    if !parsed.is_empty() {
                        engines = Some(parsed);
                    }
                }
            }
            "--workload" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    let parsed: Vec<String> = v
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    if !parsed.is_empty() {
                        workloads = Some(parsed);
                    }
                }
            }
            "--bench" => {}
            other => {
                eprintln!("Ignoring unrecognized argument: {other}");
            }
        }
        i += 1;
    }

    CliArgs {
        threads: threads.unwrap_or_else(default_threads),
        sf,
        data_dir,
        suite,
        iters,
        json_path,
        engines,
        workloads,
    }
}

/// Returns current process RSS in bytes.
fn current_rss_bytes() -> u64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(status) = fs::read_to_string("/proc/self/status") {
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    let kb: u64 = rest
                        .split_whitespace()
                        .next()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    return kb * 1024;
                }
            }
        }
        0
    }
    #[cfg(target_os = "macos")]
    {
        let pid = std::process::id().to_string();
        if let Ok(out) = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
        {
            if let Ok(s) = String::from_utf8(out.stdout) {
                if let Ok(kb) = s.trim().parse::<u64>() {
                    return kb * 1024;
                }
            }
        }
        0
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        0
    }
}

fn median_ms(samples: &mut [f64]) -> f64 {
    samples.sort_by(|a, b| a.total_cmp(b));
    let mid = samples.len() / 2;
    if samples.len().is_multiple_of(2) {
        (samples[mid - 1] + samples[mid]) * 0.5
    } else {
        samples[mid]
    }
}

#[derive(Clone)]
struct JsonRecord {
    suite: String,
    case: String,
    threads: usize,
    metrics: BTreeMap<String, f64>,
}

fn write_json(path: &Path, records: &[JsonRecord]) {
    let mut out = String::from("[\n");
    for (idx, rec) in records.iter().enumerate() {
        out.push_str("  {\n");
        out.push_str(&format!("    \"suite\": \"{}\",\n", rec.suite));
        out.push_str(&format!("    \"case\": \"{}\",\n", rec.case));
        out.push_str(&format!("    \"threads\": {},\n", rec.threads));
        out.push_str("    \"metrics\": {");
        for (m_idx, (k, v)) in rec.metrics.iter().enumerate() {
            if m_idx > 0 {
                out.push(',');
            }
            out.push_str(&format!(" \"{k}\": {v:.4}"));
        }
        out.push_str(" }\n  }");
        if idx + 1 < records.len() {
            out.push(',');
        }
        out.push('\n');
    }
    out.push_str("]\n");
    if let Err(e) = fs::write(path, out) {
        eprintln!("Failed to write JSON to {}: {e}", path.display());
    }
}

// ============================================================================
// Suite 1: End-to-End Multi-Core Scan Scaling
// ============================================================================

#[derive(Clone, Copy)]
enum ScanWorkload {
    FullScan,
    SelectiveFilter,
    MultiFilterStr,
}

impl ScanWorkload {
    fn name(self) -> &'static str {
        match self {
            Self::FullScan => "full_scan",
            Self::SelectiveFilter => "selective_filter",
            Self::MultiFilterStr => "multi_filter_str",
        }
    }

    fn sql(self) -> &'static str {
        match self {
            Self::FullScan => {
                "SELECT l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus \
                 FROM lineitem WHERE l_shipdate <= DATE '1998-09-02'"
            }
            Self::SelectiveFilter => {
                "SELECT l_extendedprice, l_discount FROM lineitem \
                 WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' \
                 AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"
            }
            Self::MultiFilterStr => {
                "SELECT l_shipmode, l_orderkey FROM lineitem \
                 WHERE l_shipmode IN ('MAIL', 'SHIP') \
                 AND l_commitdate < l_receiptdate \
                 AND l_shipdate < l_commitdate \
                 AND l_receiptdate >= DATE '1994-01-01' \
                 AND l_receiptdate < DATE '1995-01-01'"
            }
        }
    }
}

async fn register_df_table(
    ctx: &SessionContext,
    engine: &str,
    parquet_path: &Path,
    vortex_path: &Path,
) -> Result<(), DataFusionError> {
    let store = Arc::new(LocalFileSystem::new());
    let root_url = ObjectStoreUrl::parse("file:///").expect("valid file url");
    ctx.register_object_store(root_url.as_ref(), store);

    match engine {
        "df-parquet" => {
            let url = ListingTableUrl::parse(parquet_path.to_string_lossy().as_ref())?;
            let opts = ListingOptions::new(Arc::new(ParquetFormat::default()))
                .with_file_extension("parquet");
            let cfg = ListingTableConfig::new(url)
                .with_listing_options(opts)
                .infer_schema(&ctx.state())
                .await?;
            ctx.register_table("lineitem", Arc::new(ListingTable::try_new(cfg)?))?;
        }
        "vortex-v1" => {
            let vx_session = VortexSession::default().with_tokio();
            let url = ListingTableUrl::parse(vortex_path.to_string_lossy().as_ref())?;
            let opts = ListingOptions::new(Arc::new(VortexFormat::new(vx_session)))
                .with_file_extension("vortex");
            let cfg = ListingTableConfig::new(url)
                .with_listing_options(opts)
                .infer_schema(&ctx.state())
                .await?;
            ctx.register_table("lineitem", Arc::new(ListingTable::try_new(cfg)?))?;
        }
        "scandal-pq" => {
            let provider = ScandalTableProvider::try_from_local_paths(
                ScandalFormat::Parquet,
                vec![parquet_path.to_path_buf()],
                ScandalTableConfig::default(),
            )
            .await?;
            ctx.register_table("lineitem", Arc::new(provider))?;
        }
        "scandal-vx" => {
            let provider = ScandalTableProvider::try_from_local_paths(
                ScandalFormat::Vortex,
                vec![vortex_path.to_path_buf()],
                ScandalTableConfig::default(),
            )
            .await?;
            ctx.register_table("lineitem", Arc::new(provider))?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

fn run_df_scan(
    engine: &str,
    workload: ScanWorkload,
    threads: usize,
    iters: usize,
    parquet_path: &Path,
    vortex_path: &Path,
) -> (f64, usize, i64) {
    let rt = RuntimeBuilder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .expect("tokio runtime");

    let mut samples = Vec::with_capacity(iters);
    let mut last_rows = 0_usize;
    let rss_before = current_rss_bytes();

    rt.block_on(async {
        let cfg = SessionConfig::new().with_target_partitions(threads);
        let ctx = SessionContext::new_with_config(cfg);
        register_df_table(&ctx, engine, parquet_path, vortex_path)
            .await
            .expect("register table");

        // Warmup
        let _ = ctx
            .sql(workload.sql())
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");

        for _ in 0..iters {
            let t0 = Instant::now();
            let batches = ctx
                .sql(workload.sql())
                .await
                .expect("sql")
                .collect()
                .await
                .expect("collect");
            let dt = t0.elapsed().as_secs_f64() * 1000.0;
            last_rows = batches.iter().map(|b| b.num_rows()).sum();
            samples.push(dt);
        }
    });

    let rss_after = current_rss_bytes();
    let rss_delta = rss_after as i64 - rss_before as i64;
    (median_ms(&mut samples), last_rows, rss_delta)
}

fn run_sync_pull_scan(
    is_vortex: bool,
    threads: usize,
    iters: usize,
    file_path: &Path,
) -> (f64, usize, i64) {
    let local_driver = Arc::new(scandal::host::LocalFileDriver::new());
    let driver: Arc<dyn HostIoDriver> = Arc::clone(&local_driver) as Arc<dyn HostIoDriver>;
    let file_name = file_path.to_string_lossy().into_owned();

    let mut samples = Vec::with_capacity(iters);
    let mut last_rows = 0_usize;
    let rss_before = current_rss_bytes();

    for iter_idx in 0..=iters {
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scan: Arc<Scan> = if is_vortex {
            let rt = RuntimeBuilder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("tokio rt");
            let store: Arc<dyn object_store::ObjectStore> = Arc::new(LocalFileSystem::new());
            let obj_path = object_store::path::Path::from(file_name.as_str());
            rt.block_on(async {
                let vx_session = VortexSession::default().with_tokio();
                let open = vx_session
                    .open_options()
                    .open_object_store(&store, obj_path)
                    .await
                    .expect("open vortex");
                let file_len = fs::metadata(file_path)
                    .map(|m| m.len() as usize)
                    .unwrap_or(0);
                let obj = sched.register(ObjectSpec::new(
                    ObjectIdentity::named(file_name.as_str()),
                    file_len,
                    None,
                    None,
                ));
                local_driver
                    .register_file(obj, file_path)
                    .expect("register_file");
                let layout = Arc::clone(open.footer().layout());
                let segments = Arc::clone(open.footer().segment_map());
                let plan = VortexPlanBuilder::new(vx_session, obj)
                    .build(&layout, open.segment_source(), segments)
                    .expect("vortex plan");
                let bp =
                    Arc::new(Blueprint::compile(plan.dtype(), None, ColMask::all()).expect("bp"));
                Arc::new(Scan::open_with_scheduler(
                    plan,
                    bp,
                    sched,
                    OrderMode::Unordered,
                ))
            })
        } else {
            let file = fs::File::open(file_path).expect("open parquet");
            let meta = parquet::file::reader::SerializedFileReader::new(file)
                .expect("parquet reader")
                .metadata()
                .clone();
            let file_len = fs::metadata(file_path)
                .map(|m| m.len() as usize)
                .unwrap_or(0);
            let obj = sched.register(ObjectSpec::new(
                ObjectIdentity::named(file_name.as_str()),
                file_len,
                None,
                None,
            ));
            local_driver
                .register_file(obj, file_path)
                .expect("register_file");
            let plan = ParquetPlanBuilder::new(VortexSession::default(), obj)
                .build(Arc::new(meta))
                .expect("parquet plan");
            let bp = Arc::new(Blueprint::compile(plan.dtype(), None, ColMask::all()).expect("bp"));
            Arc::new(Scan::open_with_scheduler(
                plan,
                bp,
                sched,
                OrderMode::Unordered,
            ))
        };

        let t0 = Instant::now();
        let total_rows = AtomicU64::new(0);
        std::thread::scope(|s| {
            for _ in 0..threads {
                let scan_c = Arc::clone(&scan);
                let drv_c = Arc::clone(&driver);
                let rows_ref = &total_rows;
                s.spawn(move || {
                    let mut scanner = SyncPullScanner::new(scan_c, 1, drv_c);
                    let mut local_rows = 0_u64;
                    while let Some(batch) = scanner.next_batch().expect("sync pull") {
                        local_rows += batch.num_rows() as u64;
                    }
                    rows_ref.fetch_add(local_rows, Ordering::Relaxed);
                });
            }
        });
        let dt = t0.elapsed().as_secs_f64() * 1000.0;
        last_rows = total_rows.load(Ordering::Relaxed) as usize;
        if iter_idx > 0 {
            samples.push(dt);
        }
    }

    let rss_after = current_rss_bytes();
    (
        median_ms(&mut samples),
        last_rows,
        rss_after as i64 - rss_before as i64,
    )
}

fn run_scan_suite(args: &CliArgs, records: &mut Vec<JsonRecord>) {
    println!(
        "\n=== Suite 1: End-to-End Multi-Core Scan Scaling (sf={}) ===",
        args.sf
    );
    let tmp_dir;
    let data_dir = match &args.data_dir {
        Some(p) => {
            fs::create_dir_all(p).expect("create data-dir");
            p.clone()
        }
        None => {
            tmp_dir = tempfile::tempdir().expect("tempdir");
            tmp_dir.path().to_path_buf()
        }
    };

    let vx_session = VortexSession::default().with_tokio();
    let tables =
        SqlDatasetGen::ensure_tpch_only(&data_dir, args.sf, &vx_session).expect("generate tpch");
    let lineitem = tables
        .iter()
        .find(|t| t.name == "lineitem")
        .expect("lineitem table");
    let pq_path = &lineitem.parquet_path;
    let vx_path = &lineitem.vortex_path;
    println!("  parquet: {}", pq_path.display());
    println!("  vortex : {}", vx_path.display());

    let workloads = [
        ScanWorkload::FullScan,
        ScanWorkload::SelectiveFilter,
        ScanWorkload::MultiFilterStr,
    ];
    let engines = ["df-parquet", "scandal-pq", "scandal-vx", "vortex-v1"];
    let base_t = args.threads[0];

    for workload in workloads {
        if let Some(ref filter) = args.workloads
            && !filter.iter().any(|w| w == workload.name())
        {
            continue;
        }
        println!("\n--- Workload: {} ---", workload.name());
        println!(
            "{:<14} {:>4} {:>10} {:>12} {:>8} {:>10}",
            "engine", "T", "med_ms", "Mrows/s", "eff", "rss_d_mb"
        );
        let mut expected_rows: Option<usize> = None;
        for engine in engines {
            if let Some(ref filter) = args.engines
                && !filter.iter().any(|e| e == engine)
            {
                continue;
            }
            let mut t1_ms = None;
            for &t in &args.threads {
                let (ms, rows, rss_d) =
                    run_df_scan(engine, workload, t, args.iters, pq_path, vx_path);
                match expected_rows {
                    None => expected_rows = Some(rows),
                    Some(exp) => assert_eq!(
                        rows,
                        exp,
                        "row count mismatch for {} on {engine} at T={t}: got {rows}, expected {exp}",
                        workload.name()
                    ),
                }
                let base = *t1_ms.get_or_insert(ms);
                let eff = (base / ms) / (t as f64 / base_t as f64);
                let mrows_s = (rows as f64 / 1e6) / (ms / 1000.0);
                let rss_mb = rss_d as f64 / (1024.0 * 1024.0);
                println!(
                    "{:<14} {:>4} {:>10.2} {:>12.2} {:>8.2} {:>10.2}",
                    engine, t, ms, mrows_s, eff, rss_mb
                );
                let mut metrics = BTreeMap::new();
                metrics.insert("median_ms".into(), ms);
                metrics.insert("rows".into(), rows as f64);
                metrics.insert("mrows_per_sec".into(), mrows_s);
                metrics.insert("efficiency".into(), eff);
                metrics.insert("rss_delta_bytes".into(), rss_d as f64);
                records.push(JsonRecord {
                    suite: "scan".into(),
                    case: format!("{}/{}", workload.name(), engine),
                    threads: t,
                    metrics,
                });
            }
        }
    }

    if args.workloads.is_none()
        && args
            .engines
            .as_ref()
            .is_none_or(|f| f.iter().any(|e| e == "sync-pq" || e == "sync-vx"))
    {
        println!("\n--- Direct Core SyncPullScanner (zero Tokio, all_cols_unfiltered) ---");
        println!(
            "{:<14} {:>4} {:>10} {:>12} {:>8} {:>10}",
            "engine", "T", "med_ms", "Mrows/s", "eff", "rss_d_mb"
        );
        for (name, is_vx, path) in [("sync-pq", false, pq_path), ("sync-vx", true, vx_path)] {
            if let Some(ref filter) = args.engines
                && !filter.iter().any(|e| e == name)
            {
                continue;
            }
            let mut t1_ms = None;
            for &t in &args.threads {
                let (ms, rows, rss_d) = run_sync_pull_scan(is_vx, t, args.iters, path);
                let base = *t1_ms.get_or_insert(ms);
                let eff = (base / ms) / (t as f64 / base_t as f64);
                let mrows_s = (rows as f64 / 1e6) / (ms / 1000.0);
                let rss_mb = rss_d as f64 / (1024.0 * 1024.0);
                println!(
                    "{:<14} {:>4} {:>10.2} {:>12.2} {:>8.2} {:>10.2}",
                    name, t, ms, mrows_s, eff, rss_mb
                );
                let mut metrics = BTreeMap::new();
                metrics.insert("median_ms".into(), ms);
                metrics.insert("rows".into(), rows as f64);
                metrics.insert("mrows_per_sec".into(), mrows_s);
                metrics.insert("efficiency".into(), eff);
                metrics.insert("rss_delta_bytes".into(), rss_d as f64);
                records.push(JsonRecord {
                    suite: "scan".into(),
                    case: format!("sync_pull/{name}"),
                    threads: t,
                    metrics,
                });
            }
        }
    }
}

// ============================================================================
// Suite 2: Core Primitive Scaling Micro-Benchmarks
// ============================================================================

const CONTENTION_DURATION: Duration = Duration::from_millis(300);

fn bench_threads<F>(threads: usize, f: F) -> (f64, f64)
where
    F: Fn(usize, &AtomicBool) -> u64 + Sync,
{
    let stop = AtomicBool::new(false);
    let barrier = Barrier::new(threads + 1);
    let total_ops = AtomicU64::new(0);

    let elapsed = std::thread::scope(|s| {
        for tid in 0..threads {
            let stop_ref = &stop;
            let bar_ref = &barrier;
            let ops_ref = &total_ops;
            let f_ref = &f;
            s.spawn(move || {
                bar_ref.wait();
                let ops = f_ref(tid, stop_ref);
                ops_ref.fetch_add(ops, Ordering::Relaxed);
            });
        }
        barrier.wait();
        let t0 = Instant::now();
        std::thread::sleep(CONTENTION_DURATION);
        stop.store(true, Ordering::Release);
        t0.elapsed()
    });

    let ops = total_ops.load(Ordering::Relaxed) as f64;
    let secs = elapsed.as_secs_f64();
    let mops = (ops / 1e6) / secs;
    let ns_per_op = (secs * 1e9) / ops.max(1.0);
    (mops, ns_per_op)
}

fn run_contention_suite(args: &CliArgs, records: &mut Vec<JsonRecord>) {
    println!("\n=== Suite 2: Core Primitive Scaling Micro-Benchmarks ===");
    println!(
        "{:<26} {:>4} {:>12} {:>12}",
        "primitive", "T", "Mops/s", "ns/op"
    );

    type ContentionCase = (&'static str, fn(usize) -> (f64, f64));
    let cases: [ContentionCase; 8] = [
        ("io_scheduler_roundtrip", |t| {
            let budget = SegmentBudget::new(256 * 1024 * 1024);
            let sched = Arc::new(IoScheduler::new(IoLimits::default(), Some(budget)));
            let stride = 64_usize * 1024 * 1024;
            let obj = sched.register(ObjectSpec::new(
                ObjectIdentity::named("bench_obj"),
                t.max(1) * stride,
                None,
                None,
            ));
            let scope = Arc::new(sched.scope());
            bench_threads(t, |tid, stop| {
                let mut sess = sched.session(&scope);
                let mut ops = 0_u64;
                let base = (tid as u64) * (stride as u64);
                let mut off = 0_u64;
                let mut out = Vec::new();
                let mut reads = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let _ = sess.submit(
                        ReadTarget::new(
                            obj,
                            ByteRead::Range {
                                offset: base + off,
                                len: 4096,
                                alignment: Alignment::new(1),
                            },
                        ),
                        IoIntent::Fetch(Priority::Demand),
                    );
                    let _ = sched.flush(&mut sess, Some(&scope));
                    sched.take_reads(1, &mut reads);
                    for r in reads.drain(..) {
                        sched.complete(
                            r.id,
                            Ok(ReadResult {
                                bytes: BufferHandle::new_host(ByteBuffer::copy_from([0u8; 4096])),
                                object_len: None,
                            }),
                        );
                    }
                    sess.poll_completions(&mut out);
                    out.clear();
                    off = off.wrapping_add(4096) & ((stride as u64) - 1);
                    ops += 1;
                }
                ops
            })
        }),
        ("segment_budget_churn", |t| {
            let budget = SegmentBudget::new(256 * 1024 * 1024);
            bench_threads(t, |_tid, stop| {
                let mut ops = 0_u64;
                while !stop.load(Ordering::Relaxed) {
                    if budget.try_reserve_for(64 * 1024, MemoryPlacement::Host) {
                        budget.release_for(64 * 1024, MemoryPlacement::Host);
                    }
                    ops += 1;
                }
                ops
            })
        }),
        ("steal_pool_churn", |t| {
            let pool = BenchStealPool::new();
            let deques: Vec<_> = (0..t).map(|_| pool.register()).collect();
            bench_threads(t, |tid, stop| {
                let mut ops = 0_u64;
                let mut hint = (tid + 1) % t;
                let my_deque = &deques[tid];
                while !stop.load(Ordering::Relaxed) {
                    if tid == 0 {
                        if t == 1 {
                            my_deque.push_dummy_ready();
                            let _ = my_deque.pop_ready();
                        } else {
                            if my_deque.len() < 8 {
                                my_deque.push_dummy_ready();
                            }
                            let _ = my_deque.pop_ready();
                        }
                    } else {
                        let _ = my_deque.try_steal(&mut hint);
                    }
                    ops += 1;
                }
                ops
            })
        }),
        ("s3_fifo_hot_pinned", |t| {
            let cache = S3FifoCache::<u64, u64>::new(16 * 1024 * 1024, 4 * 1024 * 1024);
            for k in 0..64_u64 {
                cache.insert(k, k, 1024, CacheTier::Pinned(PinnedKind::Footer));
            }
            bench_threads(t, |tid, stop| {
                let mut ops = 0_u64;
                let mut k = (tid as u64) & 63;
                while !stop.load(Ordering::Relaxed) {
                    black_box(cache.get(&k));
                    k = (k + 1) & 63;
                    ops += 1;
                }
                ops
            })
        }),
        ("s3_fifo_uniform", |t| {
            let cache = S3FifoCache::<u64, u64>::new(16 * 1024 * 1024, 4 * 1024 * 1024);
            for k in 0..4096_u64 {
                cache.insert(k, k, 1024, CacheTier::Data);
            }
            bench_threads(t, |tid, stop| {
                let mut ops = 0_u64;
                let mut state = (tid as u64).wrapping_add(1);
                while !stop.load(Ordering::Relaxed) {
                    state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                    let k = (state >> 16) & 4095;
                    black_box(cache.get(&k));
                    ops += 1;
                }
                ops
            })
        }),
        ("segment_cache_get", |t| {
            let cache = SegmentCache::new(16 * 1024 * 1024);
            let parent = BufferHandle::new_host(vortex::buffer::ByteBuffer::from(vec![0u8; 4096]));
            for k in 0..256_u64 {
                let key = CacheKey::segment(1, k * 4096, 4096);
                let _ = cache.insert_from_parent(key, parent.clone(), 0);
            }
            bench_threads(t, |tid, stop| {
                let mut ops = 0_u64;
                let mut k = (tid as u64) & 255;
                while !stop.load(Ordering::Relaxed) {
                    let key = CacheKey::segment(1, k * 4096, 4096);
                    black_box(cache.get(&key));
                    k = (k + 1) & 255;
                    ops += 1;
                }
                ops
            })
        }),
        ("flight_table_lookup", |t| {
            let table = FlightTable::<u64, u64>::new();
            for k in 0..256_u64 {
                if let FlightAcquire::Leader(l) = table.acquire(k) {
                    l.complete(Ok(k));
                }
            }
            bench_threads(t, |tid, stop| {
                let mut ops = 0_u64;
                let mut k = (tid as u64) & 255;
                while !stop.load(Ordering::Relaxed) {
                    black_box(table.acquire(k));
                    k = (k + 1) & 255;
                    ops += 1;
                }
                ops
            })
        }),
        ("wait_queue_notify_empty", |t| {
            let wq = WaitQueue::new();
            bench_threads(t, |_tid, stop| {
                let mut ops = 0_u64;
                while !stop.load(Ordering::Relaxed) {
                    wq.notify_all();
                    ops += 1;
                }
                ops
            })
        }),
    ];

    for (name, func) in cases {
        for &t in &args.threads {
            let (mops, ns_op) = func(t);
            println!("{:<26} {:>4} {:>12.2} {:>12.2}", name, t, mops, ns_op);
            let mut metrics = BTreeMap::new();
            metrics.insert("mops_per_sec".into(), mops);
            metrics.insert("ns_per_op".into(), ns_op);
            records.push(JsonRecord {
                suite: "contention".into(),
                case: name.into(),
                threads: t,
                metrics,
            });
        }
    }
}

// ============================================================================
// Suite 3: Simulated High-Bandwidth Async Cloud Pump
// ============================================================================

#[derive(Debug)]
struct MemBurnDriver {
    payload: Bytes,
}

impl HostIoDriver for MemBurnDriver {
    fn drive_sync(&self, _scheduler: &IoScheduler, _max_reads: usize) -> usize {
        0
    }

    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        Box::pin(async move {
            let len = pr.read.len().min(self.payload.len());
            let slice = self.payload.slice(0..len);
            // Realistic TLS AES-GCM decryption + HTTP framing CPU cost (~1-3 GB/s/core).
            black_box(blake3::hash(&slice));
            Ok(ReadResult {
                bytes: BufferHandle::new_host(ByteBuffer::from(slice.to_vec())),
                object_len: None,
            })
        })
    }
}

fn run_cloud_suite(args: &CliArgs, records: &mut Vec<JsonRecord>) {
    println!("\n=== Suite 3: Simulated High-Bandwidth Async Cloud Pump ===");
    println!("{:<20} {:>4} {:>12}", "case", "T", "GB/s");

    let chunk_size = 256 * 1024;
    let payload = Bytes::from(vec![0xAB_u8; chunk_size]);
    let driver: Arc<dyn HostIoDriver> = Arc::new(MemBurnDriver { payload });

    for &t in &args.threads {
        let rt = RuntimeBuilder::new_multi_thread()
            .worker_threads(t)
            .enable_all()
            .build()
            .expect("tokio runtime");

        let gb_per_sec = rt.block_on(async {
            let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let ops_per_task = 256_usize;
            let obj = sched.register(ObjectSpec::new(
                ObjectIdentity::named("cloud_obj"),
                (t.max(1) * ops_per_task * chunk_size).max(1024 * 1024 * 1024),
                None,
                None,
            ));
            let scope = Arc::new(sched.scope());
            let pump = SharedIoPump::new(Arc::clone(&sched), Arc::clone(&driver));
            let t0 = Instant::now();
            let mut handles = Vec::with_capacity(t);
            for tid in 0..t {
                let s = Arc::clone(&sched);
                let sc = Arc::clone(&scope);
                let p = Arc::clone(&pump);
                handles.push(tokio::spawn(async move {
                    let mut sess = s.session(&sc);
                    let mut out = Vec::new();
                    for i in 0..ops_per_task {
                        let off = ((tid * ops_per_task + i) * chunk_size) as u64;
                        let _ = sess.submit(
                            ReadTarget::new(
                                obj,
                                ByteRead::Range {
                                    offset: off,
                                    len: chunk_size as u32,
                                    alignment: Alignment::new(1),
                                },
                            ),
                            IoIntent::Fetch(Priority::Demand),
                        );
                        let _ = s.flush(&mut sess, Some(&sc));
                        p.kick();
                        loop {
                            sess.poll_completions(&mut out);
                            if !out.is_empty() {
                                out.clear();
                                break;
                            }
                            sess.waiter().wait().await;
                        }
                    }
                }));
            }
            for h in handles {
                h.await.expect("task");
            }
            pump.shutdown();
            let secs = t0.elapsed().as_secs_f64();
            let total_bytes = (t * ops_per_task * chunk_size) as f64;
            (total_bytes / 1e9) / secs
        });

        println!("{:<20} {:>4} {:>12.2}", "shared_io_pump", t, gb_per_sec);
        let mut metrics = BTreeMap::new();
        metrics.insert("gb_per_sec".into(), gb_per_sec);
        records.push(JsonRecord {
            suite: "cloud".into(),
            case: "shared_io_pump".into(),
            threads: t,
            metrics,
        });
    }
}

// ============================================================================
// Suite 4: Parquet TLS Memory Retention Probe
// ============================================================================

fn run_tls_suite(args: &CliArgs, records: &mut Vec<JsonRecord>) {
    println!(
        "\n=== Suite 4: Parquet TLS Memory Retention Probe (sf={}) ===",
        args.sf
    );
    println!("{:<20} {:>4} {:>12}", "case", "T", "rss_delta_mb");

    let tmp_dir;
    let data_dir = match &args.data_dir {
        Some(p) => {
            fs::create_dir_all(p).expect("create data-dir");
            p.clone()
        }
        None => {
            tmp_dir = tempfile::tempdir().expect("tempdir");
            tmp_dir.path().to_path_buf()
        }
    };
    let vx_session = VortexSession::default().with_tokio();
    let tables =
        SqlDatasetGen::ensure_tpch_only(&data_dir, args.sf, &vx_session).expect("gen tpch");
    let lineitem = tables
        .iter()
        .find(|t| t.name == "lineitem")
        .expect("lineitem");
    let pq_path = lineitem.parquet_path.clone();

    for &t in &args.threads {
        let rss_before = current_rss_bytes();
        let rt = RuntimeBuilder::new_multi_thread()
            .worker_threads(t)
            .enable_all()
            .build()
            .expect("tokio runtime");
        let rss_after = rt.block_on(async {
            let cfg = SessionConfig::new().with_target_partitions(t);
            let ctx = SessionContext::new_with_config(cfg);
            register_df_table(&ctx, "scandal-pq", &pq_path, &pq_path)
                .await
                .expect("register");
            let batches = ctx
                .sql(ScanWorkload::FullScan.sql())
                .await
                .expect("sql")
                .collect()
                .await
                .expect("collect");
            black_box(batches.len());
            drop(batches);
            drop(ctx);
            // Sample RSS while Tokio worker threads are still alive so thread-local
            // pools/buffers retained on workers are captured.
            current_rss_bytes()
        });
        drop(rt);
        let delta_bytes = rss_after as i64 - rss_before as i64;
        let delta_mb = delta_bytes as f64 / (1024.0 * 1024.0);
        println!("{:<20} {:>4} {:>12.2}", "scandal_pq_tls", t, delta_mb);
        let mut metrics = BTreeMap::new();
        metrics.insert("rss_delta_bytes".into(), delta_bytes as f64);
        metrics.insert("rss_delta_mb".into(), delta_mb);
        records.push(JsonRecord {
            suite: "tls".into(),
            case: "scandal_pq_tls".into(),
            threads: t,
            metrics,
        });
    }
}

fn main() {
    let args = parse_args();
    let mut records = Vec::new();

    match args.suite {
        Suite::All => {
            run_scan_suite(&args, &mut records);
            run_contention_suite(&args, &mut records);
            run_cloud_suite(&args, &mut records);
            run_tls_suite(&args, &mut records);
        }
        Suite::Scan => run_scan_suite(&args, &mut records),
        Suite::Contention => run_contention_suite(&args, &mut records),
        Suite::Cloud => run_cloud_suite(&args, &mut records),
        Suite::Tls => run_tls_suite(&args, &mut records),
    }

    if let Some(ref json_path) = args.json_path {
        write_json(json_path, &records);
        println!("\nWrote JSON results to {}", json_path.display());
    }
}
