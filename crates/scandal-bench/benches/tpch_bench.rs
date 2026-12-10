//! `tpchgen-arrow` 4.0 TPC-H (22 queries) 4-way Local NVMe benchmark:
//!
//! Compares on identical `tpchgen-arrow` TPC-H Parquet & Vortex files (DataFusion 56,
//! `partitions = 16`, `Date32`, `Decimal128(15, 2)`, and full comments):
//! 1. `df-parquet`: DataFusion 56 native `ParquetFormat` (default config).
//! 2. `vortex-v1`: Upstream `vortex-datafusion` (`VortexFormat`, `predicate_pushdown = true`).
//! 3. `scandal-pq`: `scandal-datafusion` over Parquet.
//! 4. `scandal-vx`: `scandal-datafusion` over Vortex.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use datafusion::common::GetExt;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use scandal_bench::tpch_gen::{SqlDatasetGen, TableFiles, tpch_queries};
use scandal_datafusion::{
    ScandalFormat, ScandalTableConfig, ScandalTableProvider, register_scandal_new_rules,
    register_scandal_rules,
};
use vortex::VortexSessionDefault;
use vortex_datafusion::{VortexFormat, VortexFormatFactory};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn median(vals: &mut [f64]) -> f64 {
    vals.sort_by(f64::total_cmp);
    vals[vals.len() / 2]
}

fn geomean(vals: &[f64]) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    let sum_ln: f64 = vals.iter().map(|v| v.max(1e-6).ln()).sum();
    (sum_ln / (vals.len() as f64)).exp()
}

fn collect_data_files(path: &Path, ext: &str) -> BenchResult<Vec<PathBuf>> {
    if path.is_dir() {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(path)? {
            let p = entry?.path();
            if p.is_file() && p.extension().and_then(|e| e.to_str()) == Some(ext) {
                out.push(std::fs::canonicalize(p)?);
            }
        }
        out.sort();
        Ok(out)
    } else {
        Ok(vec![std::fs::canonicalize(path)?])
    }
}

fn listing_url_for_path(path: &Path) -> BenchResult<ListingTableUrl> {
    let abs = std::fs::canonicalize(path)?;
    if abs.is_dir() {
        ListingTableUrl::parse(format!("file://{}/", abs.display())).map_err(Into::into)
    } else {
        ListingTableUrl::parse(format!("file://{}", abs.display())).map_err(Into::into)
    }
}

async fn make_df_parquet_ctx(
    tables: &[TableFiles],
    partitions: usize,
) -> BenchResult<SessionContext> {
    let mut cfg = SessionConfig::new().with_target_partitions(partitions);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.pushdown_filters = false;
    cfg.options_mut().execution.parquet.schema_force_view_types = true;
    let ctx = SessionContext::new_with_config(cfg);
    for tbl in tables {
        let url = listing_url_for_path(&tbl.parquet_path)?;
        let fmt = Arc::new(ParquetFormat::default().with_enable_pruning(true));
        let opts = ListingOptions::new(fmt).with_file_extension(".parquet");
        let schema = opts.infer_schema(&ctx.state(), &url).await?;
        let lcfg = ListingTableConfig::new(url)
            .with_listing_options(opts)
            .with_schema(schema);
        ctx.register_table(tbl.name, Arc::new(ListingTable::try_new(lcfg)?))?;
    }
    Ok(ctx)
}

async fn make_vortex_v1_ctx(
    tables: &[TableFiles],
    vx_session: &VortexSession,
    partitions: usize,
) -> BenchResult<SessionContext> {
    let factory = Arc::new(VortexFormatFactory::new_with_session(vx_session.clone()));
    let mut cfg = SessionConfig::new().with_target_partitions(partitions);
    cfg.options_mut().execution.parquet.schema_force_view_types = true;
    let state = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        )
        .with_file_formats(vec![factory])
        .build();
    let ctx = SessionContext::new_with_state(state);
    for tbl in tables {
        let url = listing_url_for_path(&tbl.vortex_path)?;
        let fmt = Arc::new(VortexFormat::new(vx_session.clone()));
        let opts = ListingOptions::new(fmt).with_file_extension(".vortex");
        let schema = opts.infer_schema(&ctx.state(), &url).await?;
        let lcfg = ListingTableConfig::new(url)
            .with_listing_options(opts)
            .with_schema(schema);
        ctx.register_table(tbl.name, Arc::new(ListingTable::try_new(lcfg)?))?;
    }
    Ok(ctx)
}

async fn make_scandal_ctx(
    fmt: ScandalFormat,
    tables: &[TableFiles],
    partitions: usize,
    with_rules: bool,
) -> BenchResult<SessionContext> {
    let cfg = SessionConfig::new().with_target_partitions(partitions);
    let mut builder = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features();
    if with_rules {
        builder = register_scandal_rules(builder);
        builder = register_scandal_new_rules(builder);
    }
    let ctx = SessionContext::new_with_state(builder.build());
    for tbl in tables {
        let (path, ext) = match fmt {
            ScandalFormat::Parquet => (&tbl.parquet_path, "parquet"),
            ScandalFormat::Vortex => (&tbl.vortex_path, "vortex"),
            other => return Err(format!("unsupported format in tpch_bench: {other:?}").into()),
        };
        let files = collect_data_files(path, ext)?;
        let tcfg = ScandalTableConfig::new();
        let prov = ScandalTableProvider::try_from_local_paths(fmt, files, tcfg).await?;
        ctx.register_table(tbl.name, Arc::new(prov))?;
    }
    Ok(ctx)
}

async fn bench_query(ctx: &SessionContext, sql: &str, iters: usize) -> BenchResult<(f64, usize)> {
    // 1 warmup iteration
    let warm = ctx.sql(sql).await?.collect().await?;
    let rows: usize = warm.iter().map(RecordBatch::num_rows).sum();
    let mut times = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let out = ctx.sql(sql).await?.collect().await?;
        let r: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(r, rows);
        times.push(t0.elapsed().as_secs_f64() * 1_000.0);
    }
    Ok((median(&mut times), rows))
}

fn main() -> BenchResult {
    let mut sf: f64 = 1.0;
    let mut iters: usize = 3;
    let mut partitions: usize = 16;
    let mut rg_rows: usize = 122_880;
    let mut with_rules = false;
    let mut query_filter: Option<Vec<String>> = None;
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < raw.len() {
        match raw[i].as_str() {
            "--sf" if i + 1 < raw.len() => {
                sf = raw[i + 1].parse()?;
                i += 2;
            }
            "--iters" if i + 1 < raw.len() => {
                iters = raw[i + 1].parse::<usize>()?.max(1);
                i += 2;
            }
            "--partitions" if i + 1 < raw.len() => {
                partitions = raw[i + 1].parse::<usize>()?.max(1);
                i += 2;
            }
            "--rg-rows" if i + 1 < raw.len() => {
                rg_rows = raw[i + 1].parse::<usize>()?.max(1);
                i += 2;
            }
            "--with-rules" => {
                with_rules = true;
                i += 1;
            }
            "--query" if i + 1 < raw.len() => {
                query_filter = Some(
                    raw[i + 1]
                        .split(',')
                        .map(|s| s.trim().to_ascii_uppercase())
                        .collect(),
                );
                i += 2;
            }
            _ => i += 1,
        }
    }

    let vx_session = VortexSession::default().with_tokio();
    let cache_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .join("target/bench-data");
    std::fs::create_dir_all(&cache_dir)?;
    let abs_cache_dir = std::fs::canonicalize(&cache_dir)?;
    let tag = SqlDatasetGen::tpch_cache_tag(sf, rg_rows);
    eprintln!(
        "Ensuring tpchgen-arrow SF={sf} dataset at {}...",
        abs_cache_dir.join(&tag).display()
    );
    let tables = SqlDatasetGen::ensure_tpch_only_with_rg(&abs_cache_dir, sf, rg_rows, &vx_session)?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    rt.block_on(async {
        let ctx_df_pq = make_df_parquet_ctx(&tables, partitions).await?;
        let ctx_vx_v1 = make_vortex_v1_ctx(&tables, &vx_session, partitions).await?;
        let ctx_sc_pq =
            make_scandal_ctx(ScandalFormat::Parquet, &tables, partitions, false).await?;
        let ctx_sc_pq_opt =
            make_scandal_ctx(ScandalFormat::Parquet, &tables, partitions, true).await?;
        let ctx_sc_vx =
            make_scandal_ctx(ScandalFormat::Vortex, &tables, partitions, false).await?;
        let ctx_sc_vx_opt =
            make_scandal_ctx(ScandalFormat::Vortex, &tables, partitions, true).await?;
        let _ = with_rules;

        println!(
            "=== TPC-H tpchgen-arrow SF={sf} (Local NVMe, partitions={partitions}, rg_rows={rg_rows}, iters={iters}) ==="
        );
        println!(
            "{:<4} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>6}",
            "Q",
            "df-pq",
            "vx-v1",
            "sc-pq",
            "sc-pq+opt",
            "sc-vx",
            "sc-vx+opt",
            "df/sc-pq+",
            "v1/sc-vx+",
            "rows"
        );
        println!("{}", "-".repeat(108));

        let mut df_pq_all = Vec::new();
        let mut vx_v1_all = Vec::new();
        let mut sc_pq_all = Vec::new();
        let mut sc_pq_opt_all = Vec::new();
        let mut sc_vx_all = Vec::new();
        let mut sc_vx_opt_all = Vec::new();

        for (qname, sql) in tpch_queries() {
            if let Some(ref flt) = query_filter
                && !flt.iter().any(|f| f == qname)
            {
                continue;
            }
            let (t_df_pq, r0) = bench_query(&ctx_df_pq, sql, iters).await?;
            let (t_vx_v1, r1) = bench_query(&ctx_vx_v1, sql, iters).await?;
            let (t_sc_pq, r2) = bench_query(&ctx_sc_pq, sql, iters).await?;
            let (t_sc_pq_opt, r3) = bench_query(&ctx_sc_pq_opt, sql, iters).await?;
            let (t_sc_vx, r4) = bench_query(&ctx_sc_vx, sql, iters).await?;
            let (t_sc_vx_opt, r5) = bench_query(&ctx_sc_vx_opt, sql, iters).await?;
            assert_eq!(r0, r1, "{qname}: vx-v1 row mismatch");
            assert_eq!(r0, r2, "{qname}: sc-pq row mismatch");
            assert_eq!(r0, r3, "{qname}: sc-pq+opt row mismatch");
            assert_eq!(r0, r4, "{qname}: sc-vx row mismatch");
            assert_eq!(r0, r5, "{qname}: sc-vx+opt row mismatch");
            println!(
                "{:<4} | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}x | {:>8.2}x | {:>6}",
                qname,
                t_df_pq,
                t_vx_v1,
                t_sc_pq,
                t_sc_pq_opt,
                t_sc_vx,
                t_sc_vx_opt,
                t_df_pq / t_sc_pq_opt,
                t_vx_v1 / t_sc_vx_opt,
                r0
            );
            df_pq_all.push(t_df_pq);
            vx_v1_all.push(t_vx_v1);
            sc_pq_all.push(t_sc_pq);
            sc_pq_opt_all.push(t_sc_pq_opt);
            sc_vx_all.push(t_sc_vx);
            sc_vx_opt_all.push(t_sc_vx_opt);
        }

        let s_df_pq: f64 = df_pq_all.iter().sum();
        let s_vx_v1: f64 = vx_v1_all.iter().sum();
        let s_sc_pq: f64 = sc_pq_all.iter().sum();
        let s_sc_pq_opt: f64 = sc_pq_opt_all.iter().sum();
        let s_sc_vx: f64 = sc_vx_all.iter().sum();
        let s_sc_vx_opt: f64 = sc_vx_opt_all.iter().sum();
        let g_df_pq = geomean(&df_pq_all);
        let g_vx_v1 = geomean(&vx_v1_all);
        let g_sc_pq = geomean(&sc_pq_all);
        let g_sc_pq_opt = geomean(&sc_pq_opt_all);
        let g_sc_vx = geomean(&sc_vx_all);
        let g_sc_vx_opt = geomean(&sc_vx_opt_all);
        println!("{}", "-".repeat(108));
        println!(
            "{:<4} | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}x | {:>8.2}x |",
            "SUM",
            s_df_pq,
            s_vx_v1,
            s_sc_pq,
            s_sc_pq_opt,
            s_sc_vx,
            s_sc_vx_opt,
            s_df_pq / s_sc_pq_opt,
            s_vx_v1 / s_sc_vx_opt
        );
        println!(
            "{:<4} | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}x | {:>8.2}x |",
            "GM",
            g_df_pq,
            g_vx_v1,
            g_sc_pq,
            g_sc_pq_opt,
            g_sc_vx,
            g_sc_vx_opt,
            g_df_pq / g_sc_pq_opt,
            g_vx_v1 / g_sc_vx_opt
        );
        Ok(())
    })
}
