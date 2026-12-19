//! Storage latency (TTFB) sweep benchmark over DataFusion 56 TPC-H SF=1.0
//! (`H-Q6`, `H-Q14`, `H-Q1`) comparing:
//! - `df-parquet` (native DataFusion `ParquetExec`)
//! - `scandal-df-pq` (`scandal-datafusion` over Parquet)
//! - `vortex-datafusion` (upstream `vortex-datafusion` v1 scan)
//! - `scandal-df-vx` (`scandal-datafusion` over Vortex)
//!
//! Sweeps simulated storage TTFB (`0` = local NVMe `LocalFileSystem`; `5/30/100` =
//! `ThrottledObjectStore` at `ttfb_ms`, `100 MiB/s`).
//!
//! Output (one line per `(ttfb_ms, query, engine)`):
//! `lat_sweep ttfb_ms={ttfb} query={qid} engine={eng} warm_ms={:.3} first_ms={:.3} gets={gets} bytes={bytes}`

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use datafusion::common::GetExt;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::{collect, execute_stream};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use scandal_bench::ThrottledObjectStore;
use scandal_bench::tpch_gen::{SqlDatasetGen, TableFiles, tpch_queries};
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
};
use vortex::VortexSessionDefault;
use vortex_datafusion::{VortexFormat, VortexFormatFactory, VortexTableOptions};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const BANDWIDTH_BYTES_PER_SEC: u64 = 100 * 1024 * 1024; // 100 MiB/s

#[derive(Clone, Debug)]
struct CliArgs {
    ttfb_ms: Vec<u64>,
    partitions: usize,
    iters: usize,
}

impl CliArgs {
    fn parse() -> BenchResult<Self> {
        let raw: Vec<String> = std::env::args().skip(1).collect();
        let mut ttfb_ms = vec![0u64, 5, 30, 100];
        let mut partitions = 8usize;
        let mut iters = 3usize;
        let mut i = 0;
        while i < raw.len() {
            match raw[i].as_str() {
                "--ttfb" if i + 1 < raw.len() => {
                    ttfb_ms = raw[i + 1]
                        .split(',')
                        .map(|s| s.trim().parse::<u64>())
                        .collect::<Result<Vec<_>, _>>()?;
                    i += 2;
                }
                "--partitions" if i + 1 < raw.len() => {
                    partitions = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                "--iters" if i + 1 < raw.len() => {
                    iters = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                other => return Err(format!("unknown argument: {other}").into()),
            }
        }
        Ok(Self {
            ttfb_ms,
            partitions,
            iters,
        })
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Engine {
    DfParquet,
    ScandalDfPq,
    VortexDf,
    ScandalDfVx,
}

impl Engine {
    const ALL: [Self; 4] = [
        Self::DfParquet,
        Self::ScandalDfPq,
        Self::VortexDf,
        Self::ScandalDfVx,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::DfParquet => "df-parquet",
            Self::ScandalDfPq => "scandal-df-pq",
            Self::VortexDf => "vortex-datafusion",
            Self::ScandalDfVx => "scandal-df-vx",
        }
    }
}

fn median_f64(vals: &mut [f64]) -> f64 {
    vals.sort_by(f64::total_cmp);
    vals[vals.len() / 2]
}

fn table_url_string(path: &Path, abs_cache_dir: &Path, is_remote: bool) -> BenchResult<String> {
    if is_remote {
        let abs = std::fs::canonicalize(path)?;
        let rel = abs
            .strip_prefix(abs_cache_dir)
            .map_err(|e| format!("strip prefix failed: {e}"))?;
        let rel_str = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join("/");
        Ok(format!("s3://bench/{rel_str}"))
    } else {
        let abs = std::fs::canonicalize(path)?;
        Ok(format!("file://{}", abs.display()))
    }
}

fn rel_object_path(path: &Path, abs_cache_dir: &Path) -> BenchResult<String> {
    let abs = std::fs::canonicalize(path)?;
    let rel = abs
        .strip_prefix(abs_cache_dir)
        .map_err(|e| format!("strip prefix failed: {e}"))?;
    Ok(rel
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/"))
}

fn target_queries() -> BenchResult<Vec<(&'static str, &'static str)>> {
    let all = tpch_queries();
    let pick = |id: &str, label: &'static str| -> BenchResult<(&'static str, &'static str)> {
        let (_, sql) = all
            .iter()
            .find(|(qid, _)| *qid == id)
            .ok_or_else(|| format!("missing TPC-H query {id}"))?;
        Ok((label, *sql))
    };
    Ok(vec![
        pick("Q6", "H-Q6")?,
        pick("Q14", "H-Q14")?,
        pick("Q1", "H-Q1")?,
    ])
}

async fn build_ctx(
    engine: Engine,
    ttfb_ms: u64,
    tables: &[TableFiles],
    abs_cache_dir: &Path,
    vx_session: &VortexSession,
    partitions: usize,
) -> BenchResult<(SessionContext, Option<Arc<ThrottledObjectStore>>)> {
    let is_remote = ttfb_ms > 0;
    let mut cfg = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_collect_statistics(true);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.pushdown_filters = true;
    cfg.options_mut().execution.parquet.reorder_filters = true;
    cfg.options_mut().execution.parquet.schema_force_view_types = true;

    let factory = Arc::new(VortexFormatFactory::new_with_session(vx_session.clone()));
    let mut state_builder = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        );
    if let Some(file_formats) = state_builder.file_formats() {
        file_formats.push(Arc::clone(&factory) as _);
    }
    let ctx = SessionContext::new_with_state(state_builder.build());

    let throttled = if is_remote {
        let backing: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(abs_cache_dir)?);
        let store = Arc::new(ThrottledObjectStore::new(
            backing,
            Duration::from_millis(ttfb_ms),
            BANDWIDTH_BYTES_PER_SEC,
        ));
        let s3_url = ObjectStoreUrl::parse("s3://bench")?;
        ctx.runtime_env()
            .register_object_store(s3_url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        Some(store)
    } else {
        None
    };

    for t in tables {
        match engine {
            Engine::DfParquet => {
                let url_str = table_url_string(&t.parquet_path, abs_cache_dir, is_remote)?;
                let table_url = ListingTableUrl::parse(&url_str)?;
                let format = Arc::new(
                    ParquetFormat::default()
                        .with_options(ctx.state().default_table_options().parquet)
                        .with_enable_pruning(true)
                        .with_skip_metadata(true),
                );
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(ListingOptions::new(format))
                    .infer_schema(&ctx.state())
                    .await?;
                ctx.register_table(t.name, Arc::new(ListingTable::try_new(lcfg)?))?;
            }
            Engine::VortexDf => {
                let url_str = table_url_string(&t.vortex_path, abs_cache_dir, is_remote)?;
                let table_url = ListingTableUrl::parse(&url_str)?;
                let mut options = VortexTableOptions::default();
                options.scan_v2 = false;
                let format = Arc::new(VortexFormat::new_with_options(vx_session.clone(), options));
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(ListingOptions::new(format))
                    .infer_schema(&ctx.state())
                    .await?;
                ctx.register_table(t.name, Arc::new(ListingTable::try_new(lcfg)?))?;
            }
            Engine::ScandalDfPq | Engine::ScandalDfVx => {
                let (format, file_path) = match engine {
                    Engine::ScandalDfPq => (ScandalFormat::Parquet, &t.parquet_path),
                    Engine::ScandalDfVx => (ScandalFormat::Vortex, &t.vortex_path),
                    _ => unreachable!(),
                };
                let cfg = ScandalTableConfig::new();
                let provider = if let Some(store) = &throttled {
                    let len = std::fs::metadata(file_path)?.len();
                    let rel = rel_object_path(file_path, abs_cache_dir)?;
                    let entry = ScandalObjectEntry::with_size(rel, len);
                    ScandalTableProvider::try_from_object_store(
                        format,
                        Arc::clone(store) as Arc<dyn ObjectStore>,
                        vec![entry],
                        cfg,
                    )
                    .await?
                } else {
                    let abs = std::fs::canonicalize(file_path)?;
                    ScandalTableProvider::try_from_local_paths(format, vec![abs], cfg).await?
                };
                ctx.register_table(t.name, Arc::new(provider))?;
            }
        }
    }

    Ok((ctx, throttled))
}

async fn run_first_and_warm(
    ctx: &SessionContext,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    sql: &str,
    iters: usize,
) -> BenchResult<(RecordBatch, f64, f64, u64, u64)> {
    // Warmup / first-batch sample.
    if let Some(s) = throttled {
        s.reset_metrics();
    }
    let t_first = Instant::now();
    let df = ctx.sql(sql).await?;
    let plan = df.create_physical_plan().await?;
    let mut stream = execute_stream(plan, ctx.task_ctx())?;
    let mut first_ms: Option<f64> = None;
    let mut batches = Vec::new();
    while let Some(res) = stream.next().await {
        let rb = res?;
        if first_ms.is_none() && rb.num_rows() > 0 {
            first_ms = Some(t_first.elapsed().as_secs_f64() * 1_000.0);
        }
        if rb.num_rows() > 0 {
            batches.push(rb);
        }
    }
    let total_first = t_first.elapsed().as_secs_f64() * 1_000.0;
    let first_ms = first_ms.unwrap_or(total_first);
    let schema = stream.schema();
    let merged = if batches.is_empty() {
        RecordBatch::new_empty(schema)
    } else {
        concat_batches(&schema, &batches)?
    };

    let mut warm_times = Vec::with_capacity(iters);
    let mut last_gets = 0u64;
    let mut last_bytes = 0u64;
    for _ in 0..iters {
        if let Some(s) = throttled {
            s.reset_metrics();
        }
        let t0 = Instant::now();
        let df = ctx.sql(sql).await?;
        let plan = df.create_physical_plan().await?;
        let out = collect(plan, ctx.task_ctx()).await?;
        let _rows: usize = out.iter().map(RecordBatch::num_rows).sum();
        warm_times.push(t0.elapsed().as_secs_f64() * 1_000.0);
        if let Some(s) = throttled {
            let m = s.metrics();
            last_gets = m.gets;
            last_bytes = m.bytes;
        }
    }

    Ok((
        merged,
        median_f64(&mut warm_times),
        first_ms,
        last_gets,
        last_bytes,
    ))
}

fn verify_parity(
    qid: &str,
    engine: &str,
    expected: &RecordBatch,
    actual: &RecordBatch,
) -> BenchResult {
    if expected.num_rows() != actual.num_rows() || expected.num_columns() != actual.num_columns() {
        return Err(format!(
            "parity shape mismatch {qid}/{engine}: got {}x{}, expected {}x{}",
            actual.num_rows(),
            actual.num_columns(),
            expected.num_rows(),
            expected.num_columns()
        )
        .into());
    }
    // Check exact formatted batch parity for small TPC-H agg outputs (Q1=4 rows, Q6=1 row, Q14=1 row).
    let expected_s =
        datafusion::arrow::util::pretty::pretty_format_batches(std::slice::from_ref(expected))?
            .to_string();
    let actual_s =
        datafusion::arrow::util::pretty::pretty_format_batches(std::slice::from_ref(actual))?
            .to_string();
    if expected_s != actual_s {
        return Err(format!(
            "parity value mismatch {qid}/{engine}:\nexpected:\n{expected_s}\nactual:\n{actual_s}"
        )
        .into());
    }
    Ok(())
}

fn main() -> BenchResult {
    let args = CliArgs::parse()?;
    let vx_session = VortexSession::default().with_tokio();
    let cache_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .join("target/bench-data");
    std::fs::create_dir_all(&cache_dir)?;
    let abs_cache_dir = std::fs::canonicalize(&cache_dir)?;

    let tables = SqlDatasetGen::ensure_tpch_only(&abs_cache_dir, 1.0, &vx_session)?;
    let needed: Vec<TableFiles> = tables
        .into_iter()
        .filter(|t| matches!(t.name, "lineitem" | "part"))
        .collect();
    let queries = target_queries()?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.partitions)
        .enable_all()
        .build()?;

    for &ttfb_ms in &args.ttfb_ms {
        for &(qid, sql) in &queries {
            let mut baseline: Option<RecordBatch> = None;
            for engine in Engine::ALL {
                let (ctx, throttled) = rt.block_on(build_ctx(
                    engine,
                    ttfb_ms,
                    &needed,
                    &abs_cache_dir,
                    &vx_session,
                    args.partitions,
                ))?;
                let (merged, warm_ms, first_ms, gets, bytes) = rt.block_on(run_first_and_warm(
                    &ctx,
                    throttled.as_ref(),
                    sql,
                    args.iters,
                ))?;
                if let Some(ref exp) = baseline {
                    verify_parity(qid, engine.label(), exp, &merged)?;
                } else {
                    baseline = Some(merged);
                }
                println!(
                    "lat_sweep ttfb_ms={ttfb_ms} query={qid} engine={} warm_ms={warm_ms:.3} first_ms={first_ms:.3} gets={gets} bytes={bytes}",
                    engine.label()
                );
            }
        }
    }

    Ok(())
}
