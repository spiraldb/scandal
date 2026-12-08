//! 43-query ClickBench benchmark comparing Native DataFusion 56 Parquet vs
//! DataFusion + Scandal (Parquet) and DataFusion + Scandal (Vortex) on partitioned `hits`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use scandal::host::IoPumpMode;
use scandal_datafusion::{ScandalFormat, ScandalTableConfig, ScandalTableProvider};

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn collect_ext_files(dir: &Path, ext: &str) -> BenchResult<Vec<PathBuf>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let p = entry?.path();
        if p.extension().and_then(|e| e.to_str()) == Some(ext) {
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
        .map(|l| l.split("--").next().unwrap_or(l))
        .collect::<Vec<_>>()
        .join("\n")
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .enumerate()
        .collect();
    Ok(queries)
}

fn make_ctx(partitions: usize) -> SessionContext {
    let mut cfg = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_collect_statistics(true);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.pushdown_filters = true;
    cfg.options_mut().execution.parquet.reorder_filters = true;
    cfg.options_mut().execution.parquet.schema_force_view_types = true;
    let state = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features()
        .build();
    SessionContext::new_with_state(state)
}

async fn run_one(ctx: &SessionContext, sql: &str, iters: usize) -> BenchResult<(f64, usize)> {
    // Untimed warmup
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let batches = collect(plan, ctx.task_ctx()).await?;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();

    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        let batches = collect(plan, ctx.task_ctx()).await?;
        let r: usize = batches.iter().map(|b| b.num_rows()).sum();
        if r != rows {
            return Err(format!("non-deterministic row count: {r} vs {rows}").into());
        }
        samples.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    samples.sort_by(f64::total_cmp);
    Ok((samples[samples.len() / 2], rows))
}

#[tokio::main]
async fn main() -> BenchResult {
    let data_root = std::env::args()
        .nth(1)
        .or_else(|| std::env::var("CLICKBENCH_DATA_DIR").ok())
        .or_else(|| {
            std::env::var("VORTEX_BENCH_DIR")
                .ok()
                .map(|root| format!("{root}/data/clickbench_partitioned"))
        })
        .ok_or("missing ClickBench data dir: pass arg 1, CLICKBENCH_DATA_DIR, or VORTEX_BENCH_DIR")?;
    let sql_path = std::env::args()
        .nth(2)
        .or_else(|| std::env::var("CLICKBENCH_SQL_PATH").ok())
        .or_else(|| {
            std::env::var("VORTEX_BENCH_DIR")
                .ok()
                .map(|root| format!("{root}/sql/clickbench_queries.sql"))
        })
        .ok_or("missing ClickBench SQL path: pass arg 2, CLICKBENCH_SQL_PATH, or VORTEX_BENCH_DIR")?;
    let iters: usize = std::env::args()
        .nth(3)
        .and_then(|s| s.parse().ok())
        .unwrap_or(3);
    let partitions = 16usize;

    let pq_dir = Path::new(&data_root).join("parquet");
    let vx_dir = Path::new(&data_root).join("vortex-file-compressed");
    let pq_files = collect_ext_files(&pq_dir, "parquet")?;
    let vx_files = collect_ext_files(&vx_dir, "vortex")?;
    let queries = load_queries(Path::new(&sql_path))?;

    println!(
        "=== DataFusion 56 ClickBench ({} queries, {} Parquet / {} Vortex files, partitions={}, iters={}) ===",
        queries.len(),
        pq_files.len(),
        vx_files.len(),
        partitions,
        iters
    );

    // 1. Native DataFusion Parquet
    let ctx_df_pq = make_ctx(partitions);
    {
        // Register only .parquet files (avoid duckdb.db in same directory)
        let format = Arc::new(
            ParquetFormat::default()
                .with_enable_pruning(true)
                .with_skip_metadata(true),
        );
        let opts = ListingOptions::new(format).with_file_extension(".parquet");
        let table_url = ListingTableUrl::parse(format!("file://{}/", pq_dir.display()))?;
        let lcfg = ListingTableConfig::new(table_url)
            .with_listing_options(opts)
            .infer_schema(&ctx_df_pq.state())
            .await?;
        ctx_df_pq.register_table("hits", Arc::new(ListingTable::try_new(lcfg)?))?;
    }

    // 2. DataFusion + Scandal (Parquet)
    let ctx_sc_pq = make_ctx(partitions);
    {
        let cfg = ScandalTableConfig::new().with_io_pump_mode(IoPumpMode::DedicatedThread);
        let provider = ScandalTableProvider::try_from_local_paths(
            ScandalFormat::Parquet,
            pq_files,
            cfg,
        )
        .await?;
        ctx_sc_pq.register_table("hits", Arc::new(provider))?;
    }

    // 3. DataFusion + Scandal (Vortex)
    let ctx_sc_vx = make_ctx(partitions);
    {
        let cfg = ScandalTableConfig::new().with_io_pump_mode(IoPumpMode::DedicatedThread);
        let provider = ScandalTableProvider::try_from_local_paths(
            ScandalFormat::Vortex,
            vx_files,
            cfg,
        )
        .await?;
        ctx_sc_vx.register_table("hits", Arc::new(provider))?;
    }

    println!(
        "\n{:<5} | {:>10} | {:>10} | {:>8} | {:>10} | {:>8} | {:>5}",
        "query", "df-pq ms", "sc-pq ms", "pq x", "sc-vx ms", "vx x", "rows"
    );
    println!("{}", "-".repeat(72));

    let mut sum_df = 0.0_f64;
    let mut sum_pq = 0.0_f64;
    let mut sum_vx = 0.0_f64;
    let mut log_df = 0.0_f64;
    let mut log_pq = 0.0_f64;
    let mut log_vx = 0.0_f64;
    let mut wins_pq = 0usize;
    let mut wins_vx = 0usize;
    let mut ran = 0usize;

    for (idx, sql) in &queries {
        let (ms_df, r_df) = match run_one(&ctx_df_pq, sql, iters).await {
            Ok(v) => v,
            Err(e) => {
                eprintln!("Q{idx:02} df-parquet error: {e}");
                continue;
            }
        };
        let (ms_pq, r_pq) = match run_one(&ctx_sc_pq, sql, iters).await {
            Ok(v) => v,
            Err(e) => {
                eprintln!("Q{idx:02} scandal-pq error: {e}");
                continue;
            }
        };
        let (ms_vx, r_vx) = match run_one(&ctx_sc_vx, sql, iters).await {
            Ok(v) => v,
            Err(e) => {
                eprintln!("Q{idx:02} scandal-vx error: {e}");
                continue;
            }
        };
        if r_df != r_pq || r_df != r_vx {
            return Err(format!("Q{idx:02} row mismatch: df={r_df}, pq={r_pq}, vx={r_vx}").into());
        }
        sum_df += ms_df;
        sum_pq += ms_pq;
        sum_vx += ms_vx;
        log_df += ms_df.max(0.001).ln();
        log_pq += ms_pq.max(0.001).ln();
        log_vx += ms_vx.max(0.001).ln();
        if ms_pq < ms_df {
            wins_pq += 1;
        }
        if ms_vx < ms_df {
            wins_vx += 1;
        }
        ran += 1;
        println!(
            "Q{idx:<4} | {:>10.2} | {:>10.2} | {:>7.2}x | {:>10.2} | {:>7.2}x | {:>5}",
            ms_df,
            ms_pq,
            ms_df / ms_pq,
            ms_vx,
            ms_df / ms_vx,
            r_df
        );
    }

    let n = ran as f64;
    let gm_df = (log_df / n).exp();
    let gm_pq = (log_pq / n).exp();
    let gm_vx = (log_vx / n).exp();
    println!("{}", "-".repeat(72));
    println!(
        "SUM   | {:>10.2} | {:>10.2} | {:>7.2}x | {:>10.2} | {:>7.2}x | {}/{}",
        sum_df,
        sum_pq,
        sum_df / sum_pq,
        sum_vx,
        sum_df / sum_vx,
        ran,
        queries.len()
    );
    println!(
        "GM    | {:>10.2} | {:>10.2} | {:>7.2}x | {:>10.2} | {:>7.2}x | wins pq={wins_pq}/{ran} vx={wins_vx}/{ran}",
        gm_df,
        gm_pq,
        gm_df / gm_pq,
        gm_vx,
        gm_df / gm_vx
    );
    Ok(())
}
