//! 43-query ClickBench 4-way benchmark on DataFusion 56 over partitioned `hits`:
//! 1. `df-parquet`: Native DataFusion `ParquetFormat` (page index, pruning, filter pushdown)
//! 2. `scandal-df-pq`: `ScandalTableProvider` over Parquet with `register_scandal_rules`
//! 3. `vortex-datafusion`: Upstream `vortex-datafusion` (v1 scan)
//! 4. `scandal-df-vx`: `ScandalTableProvider` over Vortex with `register_scandal_rules`

use rustc_hash::FxHashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use datafusion::common::GetExt;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use scandal_datafusion::{
    ScandalFormat, ScandalOptimizerRules, ScandalTableConfig, ScandalTableProvider,
};
use vortex::VortexSessionDefault;
use vortex_datafusion::{VortexFormat, VortexFormatFactory, VortexTableOptions};
use vortex_file::OpenOptionsSessionExt;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const DEFAULT_DATA_DIR: &str = "/mnt/nvme/clickbench_partitioned";
const DEFAULT_SQL_PATH: &str = "benchmarks/sql/clickbench_queries.sql";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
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

    const fn label(self) -> &'static str {
        match self {
            Self::DfParquet => "df-parquet",
            Self::ScandalDfPq => "scandal-df-pq",
            Self::VortexDf => "vortex-datafusion",
            Self::ScandalDfVx => "scandal-df-vx",
        }
    }

    fn parse(raw: &str) -> BenchResult<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "df-parquet" | "df-pq" => Ok(Self::DfParquet),
            "scandal-df-pq" | "scandal-pq" => Ok(Self::ScandalDfPq),
            "vortex-datafusion" | "vortex-df" | "vortex-v1" => Ok(Self::VortexDf),
            "scandal-df-vx" | "scandal-vx" => Ok(Self::ScandalDfVx),
            other => Err(format!("unknown engine '{other}'").into()),
        }
    }

    const fn is_scandal(self) -> bool {
        matches!(self, Self::ScandalDfPq | Self::ScandalDfVx)
    }
}

struct CliArgs {
    data_dir: PathBuf,
    sql_path: PathBuf,
    partitions: usize,
    iters: usize,
    query_filter: Option<FxHashSet<usize>>,
    engines: Vec<Engine>,
    explain: bool,
    no_topk: bool,
    inspect_layout: bool,
}

impl CliArgs {
    fn parse() -> BenchResult<Self> {
        let mut data_dir = std::env::var("CLICKBENCH_DATA_DIR")
            .or_else(|_| {
                std::env::var("VORTEX_BENCH_DIR")
                    .map(|root| format!("{root}/data/clickbench_partitioned"))
            })
            .map_or_else(|_| PathBuf::from(DEFAULT_DATA_DIR), PathBuf::from);
        let mut sql_path = std::env::var("CLICKBENCH_SQL_PATH")
            .or_else(|_| {
                std::env::var("VORTEX_BENCH_DIR")
                    .map(|root| format!("{root}/sql/clickbench_queries.sql"))
            })
            .map_or_else(|_| PathBuf::from(DEFAULT_SQL_PATH), PathBuf::from);
        let mut partitions = 8usize;
        let mut iters = 3usize;
        let mut query_filter: Option<FxHashSet<usize>> = None;
        let mut engines = Engine::ALL.to_vec();
        let mut explain = false;
        let mut no_topk = false;
        let mut inspect_layout = false;

        let raw: Vec<String> = std::env::args().skip(1).collect();
        let mut i = 0usize;
        while i < raw.len() {
            match raw[i].as_str() {
                "--data-dir" => {
                    let val = raw.get(i + 1).ok_or("missing value for --data-dir")?;
                    data_dir = PathBuf::from(val);
                    i += 2;
                }
                "--sql-path" => {
                    let val = raw.get(i + 1).ok_or("missing value for --sql-path")?;
                    sql_path = PathBuf::from(val);
                    i += 2;
                }
                "--partitions" => {
                    let val = raw.get(i + 1).ok_or("missing value for --partitions")?;
                    partitions = val.parse::<usize>()?.max(1);
                    i += 2;
                }
                "--iters" => {
                    let val = raw.get(i + 1).ok_or("missing value for --iters")?;
                    iters = val.parse::<usize>()?.max(1);
                    i += 2;
                }
                "--queries" => {
                    let val = raw.get(i + 1).ok_or("missing value for --queries")?;
                    let set = query_filter.get_or_insert_with(FxHashSet::default);
                    for tok in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        let stripped = tok
                            .strip_prefix("CB-Q")
                            .or_else(|| tok.strip_prefix("cb-q"))
                            .or_else(|| tok.strip_prefix('Q'))
                            .or_else(|| tok.strip_prefix('q'))
                            .unwrap_or(tok);
                        let idx: usize = stripped
                            .parse()
                            .map_err(|_| format!("invalid query filter token '{tok}'"))?;
                        set.insert(idx);
                    }
                    i += 2;
                }
                "--engines" => {
                    let val = raw.get(i + 1).ok_or("missing value for --engines")?;
                    let mut parsed = Vec::new();
                    for tok in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        let eng = Engine::parse(tok)?;
                        if !parsed.contains(&eng) {
                            parsed.push(eng);
                        }
                    }
                    if parsed.is_empty() {
                        return Err("--engines must list at least one engine".into());
                    }
                    engines = parsed;
                    i += 2;
                }
                "--explain" => {
                    explain = true;
                    i += 1;
                }
                "--no-topk" => {
                    no_topk = true;
                    i += 1;
                }
                "--inspect-layout" => {
                    inspect_layout = true;
                    i += 1;
                }
                other => return Err(format!("unknown argument '{other}'").into()),
            }
        }

        Ok(Self {
            data_dir,
            sql_path,
            partitions,
            iters,
            query_filter,
            engines,
            explain,
            no_topk,
            inspect_layout,
        })
    }
}

fn collect_ext_files(dir: &Path, ext: &str) -> BenchResult<Vec<PathBuf>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let p = entry?.path();
        if p.is_file() && p.extension().and_then(|e| e.to_str()) == Some(ext) {
            out.push(std::fs::canonicalize(p)?);
        }
    }
    out.sort();
    Ok(out)
}

fn load_queries(path: &Path) -> BenchResult<Vec<(usize, String)>> {
    let raw = std::fs::read_to_string(path)?;
    let queries = raw
        .lines()
        .map(|line| line.split("--").next().unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n")
        .split(';')
        .map(str::trim)
        .filter(|stmt| !stmt.is_empty())
        .map(str::to_owned)
        .enumerate()
        .collect();
    Ok(queries)
}

fn make_ctx(
    engine: Engine,
    partitions: usize,
    no_topk: bool,
    vx_session: &VortexSession,
) -> SessionContext {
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
    if engine.is_scandal() {
        state_builder = ScandalOptimizerRules::new()
            .with_topk_zone_order(!no_topk)
            .register(state_builder);
    }
    SessionContext::new_with_state(state_builder.build())
}

#[expect(clippy::too_many_arguments, reason = "benchmark context builder")]
async fn build_engine_ctx(
    engine: Engine,
    partitions: usize,
    no_topk: bool,
    pq_dir: &Path,
    vx_dir: &Path,
    pq_files: &[PathBuf],
    vx_files: &[PathBuf],
    vx_session: &VortexSession,
) -> BenchResult<SessionContext> {
    let ctx = make_ctx(engine, partitions, no_topk, vx_session);
    match engine {
        Engine::DfParquet => {
            let format = Arc::new(
                ParquetFormat::default()
                    .with_options(ctx.state().default_table_options().parquet)
                    .with_enable_pruning(true)
                    .with_skip_metadata(true),
            );
            let opts = ListingOptions::new(format).with_file_extension(".parquet");
            let abs_pq = std::fs::canonicalize(pq_dir)?;
            let table_url = ListingTableUrl::parse(format!("file://{}/", abs_pq.display()))?;
            let lcfg = ListingTableConfig::new(table_url)
                .with_listing_options(opts)
                .infer_schema(&ctx.state())
                .await?;
            ctx.register_table("hits", Arc::new(ListingTable::try_new(lcfg)?))?;
        }
        Engine::ScandalDfPq => {
            let provider = ScandalTableProvider::try_from_local_paths(
                ScandalFormat::Parquet,
                pq_files.to_vec(),
                ScandalTableConfig::new(),
            )
            .await?;
            ctx.register_table("hits", Arc::new(provider))?;
        }
        Engine::VortexDf => {
            let mut options = VortexTableOptions::default();
            options.scan_v2 = false;
            let format = Arc::new(VortexFormat::new_with_options(vx_session.clone(), options));
            let opts = ListingOptions::new(format).with_file_extension(".vortex");
            let abs_vx = std::fs::canonicalize(vx_dir)?;
            let table_url = ListingTableUrl::parse(format!("file://{}/", abs_vx.display()))?;
            let lcfg = ListingTableConfig::new(table_url)
                .with_listing_options(opts)
                .infer_schema(&ctx.state())
                .await?;
            ctx.register_table("hits", Arc::new(ListingTable::try_new(lcfg)?))?;
        }
        Engine::ScandalDfVx => {
            let provider = ScandalTableProvider::try_from_local_paths(
                ScandalFormat::Vortex,
                vx_files.to_vec(),
                ScandalTableConfig::new(),
            )
            .await?;
            ctx.register_table("hits", Arc::new(provider))?;
        }
    }
    Ok(ctx)
}

struct QueryMetrics {
    warm_ms: f64,
    first_ms: f64,
    rows: usize,
}

async fn run_stream_once(ctx: &SessionContext, sql: &str) -> BenchResult<(f64, f64, usize)> {
    let start = Instant::now();
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let mut stream = execute_stream(plan, ctx.task_ctx())?;
    let mut first_ms: Option<f64> = None;
    let mut rows = 0usize;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let batch_rows = batch.num_rows();
        if first_ms.is_none() && batch_rows > 0 {
            first_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
        }
        rows += batch_rows;
    }
    let warm_ms = start.elapsed().as_secs_f64() * 1000.0;
    Ok((warm_ms, first_ms.unwrap_or(warm_ms), rows))
}

async fn run_one(ctx: &SessionContext, sql: &str, iters: usize) -> BenchResult<QueryMetrics> {
    // Untimed warmup run establishes baseline row count for determinism check.
    let (_warmup_ms, _warmup_first, rows) = run_stream_once(ctx, sql).await?;

    let mut warm_samples = Vec::with_capacity(iters);
    let mut first_samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let (warm_ms, first_ms, iter_rows) = run_stream_once(ctx, sql).await?;
        if iter_rows != rows {
            return Err(format!("non-deterministic row count: {iter_rows} vs {rows}").into());
        }
        warm_samples.push(warm_ms);
        first_samples.push(first_ms);
    }
    warm_samples.sort_by(f64::total_cmp);
    first_samples.sort_by(f64::total_cmp);
    Ok(QueryMetrics {
        warm_ms: warm_samples[warm_samples.len() / 2],
        first_ms: first_samples[first_samples.len() / 2],
        rows,
    })
}

fn sanitize_err(err: &(dyn std::error::Error + 'static)) -> String {
    err.to_string().replace(['\n', '\r'], " ")
}

fn main() -> BenchResult {
    let args = CliArgs::parse()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.partitions)
        .enable_all()
        .build()?;
    runtime.block_on(run(args))
}

async fn run(args: CliArgs) -> BenchResult {
    let pq_dir = args.data_dir.join("parquet");
    let vx_dir = args.data_dir.join("vortex-file-compressed");
    let pq_files = collect_ext_files(&pq_dir, "parquet")?;
    let vx_files = collect_ext_files(&vx_dir, "vortex")?;
    let all_queries = load_queries(&args.sql_path)?;
    let queries: Vec<(usize, String)> = all_queries
        .into_iter()
        .filter(|(idx, _)| args.query_filter.as_ref().is_none_or(|f| f.contains(idx)))
        .collect();

    println!(
        "=== DataFusion 56 ClickBench 4-Way ({} queries, {} Parquet / {} Vortex files, partitions={}, iters={}) ===",
        queries.len(),
        pq_files.len(),
        vx_files.len(),
        args.partitions,
        args.iters,
    );

    let vx_session = VortexSession::default().with_tokio();
    if args.inspect_layout
        && let Some(first_vx) = vx_files.first()
    {
        let vf = vx_session.open_options().open_path(first_vx).await?;
        let root = vf.footer().layout();
        println!(
            "=== Layout of {} ({} rows) ===",
            first_vx.display(),
            root.row_count()
        );
        let target_cols = [
            "SearchPhrase",
            "URL",
            "Title",
            "MobilePhoneModel",
            "EventDate",
        ];
        let children = root.children()?;
        if let Some(fields) = root.dtype().as_struct_fields_opt() {
            for col_name in target_cols {
                if let Some(fi) = fields.find(col_name)
                    && let Some(child) = children.get(fi)
                {
                    println!(
                        "--- Column {col_name} (field {fi}, dtype={}) ---",
                        child.dtype()
                    );
                    println!("{}", child.display_tree());
                }
            }
        }
    }

    let mut contexts = Vec::with_capacity(args.engines.len());
    for &engine in &args.engines {
        let ctx = build_engine_ctx(
            engine,
            args.partitions,
            args.no_topk,
            &pq_dir,
            &vx_dir,
            &pq_files,
            &vx_files,
            &vx_session,
        )
        .await?;
        contexts.push((engine, ctx));
    }

    let mut sum_ms = vec![0.0_f64; contexts.len()];
    let mut log_ms = vec![0.0_f64; contexts.len()];
    let mut ok_counts = vec![0usize; contexts.len()];
    let mut table_rows: Vec<(usize, Vec<Option<f64>>, Option<usize>)> =
        Vec::with_capacity(queries.len());

    for (idx, sql) in &queries {
        let mut baseline_rows: Option<usize> = None;
        let mut row_times = vec![None; contexts.len()];

        for (eng_pos, (engine, ctx)) in contexts.iter().enumerate() {
            if args.explain {
                let plan = ctx.sql(sql).await?.create_physical_plan().await?;
                let mut stream = execute_stream(Arc::clone(&plan), ctx.task_ctx())?;
                while let Some(batch) = stream.next().await {
                    let _ = batch?;
                }
                println!(
                    "\n=== EXPLAIN ANALYZE CB-Q{idx} [{}] ===\n{}",
                    engine.label(),
                    DisplayableExecutionPlan::with_metrics(plan.as_ref()).indent(true)
                );
            }
            match run_one(ctx, sql, args.iters).await {
                Ok(metrics) => {
                    if let Some(expected) = baseline_rows {
                        if metrics.rows != expected {
                            eprintln!(
                                "cb43_err host=df query=CB-Q{idx} engine={} err=row count mismatch ({} vs baseline {expected})",
                                engine.label(),
                                metrics.rows
                            );
                            continue;
                        }
                    } else {
                        baseline_rows = Some(metrics.rows);
                    }
                    println!(
                        "cb43 host=df query=CB-Q{idx} engine={} warm_ms={:.3} first_ms={:.3} rows={}",
                        engine.label(),
                        metrics.warm_ms,
                        metrics.first_ms,
                        metrics.rows
                    );
                    sum_ms[eng_pos] += metrics.warm_ms;
                    log_ms[eng_pos] += metrics.warm_ms.max(0.001).ln();
                    ok_counts[eng_pos] += 1;
                    row_times[eng_pos] = Some(metrics.warm_ms);
                }
                Err(err) => {
                    eprintln!(
                        "cb43_err host=df query=CB-Q{idx} engine={} err={}",
                        engine.label(),
                        sanitize_err(err.as_ref())
                    );
                }
            }
        }
        table_rows.push((*idx, row_times, baseline_rows));
    }

    // Readable summary table
    print!("\n{:<7}", "query");
    for (engine, _) in &contexts {
        print!(" | {:>17}", engine.label());
    }
    println!(" | {:>6}", "rows");
    println!("{}", "-".repeat(7 + contexts.len() * 20 + 9));

    for (idx, times, rows) in &table_rows {
        print!("CB-Q{idx:<3}");
        for t in times {
            match t {
                Some(ms) => print!(" | {:>17.2}", ms),
                None => print!(" | {:>17}", "ERR"),
            }
        }
        match rows {
            Some(r) => println!(" | {:>6}", r),
            None => println!(" | {:>6}", "-"),
        }
    }

    println!("{}", "-".repeat(7 + contexts.len() * 20 + 9));
    print!("{:<7}", "SUM");
    for (pos, _) in contexts.iter().enumerate() {
        if ok_counts[pos] > 0 {
            print!(" | {:>17.2}", sum_ms[pos]);
        } else {
            print!(" | {:>17}", "-");
        }
    }
    println!(" |");

    print!("{:<7}", "GEOMEAN");
    for (pos, _) in contexts.iter().enumerate() {
        if ok_counts[pos] > 0 {
            let gm = (log_ms[pos] / ok_counts[pos] as f64).exp();
            print!(" | {:>17.2}", gm);
        } else {
            print!(" | {:>17}", "-");
        }
    }
    println!(" |");

    print!("{:<7}", "OK");
    for (pos, _) in contexts.iter().enumerate() {
        print!(" | {:>17}", format!("{}/{}", ok_counts[pos], queries.len()));
    }
    println!(" |");

    Ok(())
}
