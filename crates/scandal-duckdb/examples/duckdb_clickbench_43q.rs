//! 43-query ClickBench 4-way benchmark on DuckDB v2.0 over partitioned `hits`:
//! 1. `duckdb-parquet`: Native DuckDB `read_parquet`
//! 2. `scandal-duck-pq`: `scandal_parquet`
//! 3. `vortex-v1`: Upstream `read_vortex` (`ScanEngineMode::V1`)
//! 4. `scandal-duck-vx`: `scandal_vortex`

#![allow(clippy::print_stdout, reason = "benchmark harness prints results")]
#![allow(clippy::print_stderr, reason = "benchmark harness prints progress")]
#![allow(clippy::cast_precision_loss, reason = "benchmark timing math")]

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use scandal_duckdb::{ConnectionRef, Database, ScanEngineMode};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_utils::aliases::hash_set::HashSet;

const DEFAULT_DATA_DIR: &str = "/mnt/nvme/clickbench_partitioned";
const DEFAULT_SQL_PATH: &str = "benchmarks/sql/clickbench_queries.sql";

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Engine {
    DuckDbParquet,
    ScandalDuckPq,
    VortexV1,
    ScandalDuckVx,
}

impl Engine {
    const ALL: [Self; 4] = [
        Self::DuckDbParquet,
        Self::ScandalDuckPq,
        Self::VortexV1,
        Self::ScandalDuckVx,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::DuckDbParquet => "duckdb-parquet",
            Self::ScandalDuckPq => "scandal-duck-pq",
            Self::VortexV1 => "vortex-v1",
            Self::ScandalDuckVx => "scandal-duck-vx",
        }
    }

    fn parse(raw: &str) -> VortexResult<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "duckdb-parquet" | "duckdb-pq" => Ok(Self::DuckDbParquet),
            "scandal-duck-pq" | "scandal-pq" => Ok(Self::ScandalDuckPq),
            "vortex-v1" | "read-vortex" => Ok(Self::VortexV1),
            "scandal-duck-vx" | "scandal-vx" => Ok(Self::ScandalDuckVx),
            other => vortex_bail!("unknown engine '{other}'"),
        }
    }

    fn view_sql(self, pq_dir: &Path, vx_dir: &Path) -> String {
        match self {
            Self::DuckDbParquet => format!(
                "CREATE OR REPLACE VIEW hits AS SELECT * FROM read_parquet('{}/hits_*.parquet');",
                pq_dir.display()
            ),
            Self::ScandalDuckPq => format!(
                "CREATE OR REPLACE VIEW hits AS SELECT * FROM scandal_parquet('{}/hits_*.parquet');",
                pq_dir.display()
            ),
            Self::VortexV1 => format!(
                "CREATE OR REPLACE VIEW hits AS SELECT * FROM read_vortex('{}/hits_*.vortex');",
                vx_dir.display()
            ),
            Self::ScandalDuckVx => format!(
                "CREATE OR REPLACE VIEW hits AS SELECT * FROM scandal_vortex('{}/hits_*.vortex');",
                vx_dir.display()
            ),
        }
    }
}

struct CliArgs {
    data_dir: PathBuf,
    sql_path: PathBuf,
    threads: usize,
    iters: usize,
    query_filter: Option<HashSet<usize>>,
    engines: Vec<Engine>,
}

impl CliArgs {
    fn parse() -> VortexResult<Self> {
        let mut data_dir = env::var("CLICKBENCH_DATA_DIR")
            .or_else(|_| {
                env::var("VORTEX_BENCH_DIR")
                    .map(|root| format!("{root}/data/clickbench_partitioned"))
            })
            .map_or_else(|_| PathBuf::from(DEFAULT_DATA_DIR), PathBuf::from);
        let mut sql_path = env::var("CLICKBENCH_SQL_PATH")
            .or_else(|_| {
                env::var("VORTEX_BENCH_DIR")
                    .map(|root| format!("{root}/sql/clickbench_queries.sql"))
            })
            .map_or_else(|_| PathBuf::from(DEFAULT_SQL_PATH), PathBuf::from);
        let mut threads = 8usize;
        let mut iters = 3usize;
        let mut query_filter: Option<HashSet<usize>> = None;
        let mut engines = Engine::ALL.to_vec();

        let raw: Vec<String> = env::args().skip(1).collect();
        let mut idx = 0usize;
        while idx < raw.len() {
            match raw[idx].as_str() {
                "--data-dir" => {
                    let val = raw
                        .get(idx + 1)
                        .ok_or_else(|| vortex_err!("missing value for --data-dir"))?;
                    data_dir = PathBuf::from(val);
                    idx += 2;
                }
                "--sql-path" => {
                    let val = raw
                        .get(idx + 1)
                        .ok_or_else(|| vortex_err!("missing value for --sql-path"))?;
                    sql_path = PathBuf::from(val);
                    idx += 2;
                }
                "--threads" => {
                    let val = raw
                        .get(idx + 1)
                        .ok_or_else(|| vortex_err!("missing value for --threads"))?;
                    threads = val
                        .parse::<usize>()
                        .map_err(|err| vortex_err!("invalid --threads '{val}': {err}"))?;
                    if threads == 0 {
                        vortex_bail!("--threads must be positive");
                    }
                    idx += 2;
                }
                "--iters" => {
                    let val = raw
                        .get(idx + 1)
                        .ok_or_else(|| vortex_err!("missing value for --iters"))?;
                    iters = val
                        .parse::<usize>()
                        .map_err(|err| vortex_err!("invalid --iters '{val}': {err}"))?;
                    if iters == 0 {
                        vortex_bail!("--iters must be positive");
                    }
                    idx += 2;
                }
                "--queries" => {
                    let val = raw
                        .get(idx + 1)
                        .ok_or_else(|| vortex_err!("missing value for --queries"))?;
                    let set = query_filter.get_or_insert_with(HashSet::new);
                    for tok in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        let stripped = tok
                            .strip_prefix("CB-Q")
                            .or_else(|| tok.strip_prefix("cb-q"))
                            .or_else(|| tok.strip_prefix('Q'))
                            .or_else(|| tok.strip_prefix('q'))
                            .unwrap_or(tok);
                        let q_num: usize = stripped
                            .parse()
                            .map_err(|_| vortex_err!("invalid query filter token '{tok}'"))?;
                        set.insert(q_num);
                    }
                    idx += 2;
                }
                "--engines" => {
                    let val = raw
                        .get(idx + 1)
                        .ok_or_else(|| vortex_err!("missing value for --engines"))?;
                    let mut parsed = Vec::new();
                    for tok in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        let eng = Engine::parse(tok)?;
                        if !parsed.contains(&eng) {
                            parsed.push(eng);
                        }
                    }
                    if parsed.is_empty() {
                        vortex_bail!("--engines must list at least one engine");
                    }
                    engines = parsed;
                    idx += 2;
                }
                other => vortex_bail!("unknown argument '{other}'"),
            }
        }

        Ok(Self {
            data_dir,
            sql_path,
            threads,
            iters,
            query_filter,
            engines,
        })
    }
}

fn load_clickbench_queries(path: &Path) -> VortexResult<Vec<(usize, String)>> {
    let raw =
        fs::read_to_string(path).map_err(|err| vortex_err!("read {}: {err}", path.display()))?;
    let queries = raw
        .lines()
        .map(|line| line.split("--").next().unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n")
        .replace("OCTET_LENGTH(\"URL\")", "STRLEN(\"URL\")")
        .replace("OCTET_LENGTH(\"Referer\")", "STRLEN(\"Referer\")")
        .split(';')
        .map(str::trim)
        .filter(|stmt| !stmt.is_empty())
        .map(str::to_owned)
        .enumerate()
        .collect();
    Ok(queries)
}

fn run_query(conn: &ConnectionRef, sql: &str) -> VortexResult<u64> {
    let result = conn.query(sql)?;
    let mut rows = 0u64;
    for chunk in result {
        rows += chunk.len();
    }
    Ok(rows)
}

fn bench_query(conn: &ConnectionRef, sql: &str, iters: usize) -> VortexResult<(f64, u64)> {
    let warmup_rows = run_query(conn, sql)?;
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let start = Instant::now();
        let rows = run_query(conn, sql)?;
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        if rows != warmup_rows {
            vortex_bail!("non-deterministic row count: {rows} vs {warmup_rows}");
        }
        samples.push(elapsed_ms);
    }
    samples.sort_by(f64::total_cmp);
    Ok((samples[samples.len() / 2], warmup_rows))
}

fn sanitize_err(err: &VortexError) -> String {
    err.to_string().replace(['\n', '\r'], " ")
}

fn main() -> VortexResult<()> {
    let args = CliArgs::parse()?;
    let pq_dir = args.data_dir.join("parquet");
    let vx_dir = args.data_dir.join("vortex-file-compressed");
    let all_queries = load_clickbench_queries(&args.sql_path)?;
    let queries: Vec<(usize, String)> = all_queries
        .into_iter()
        .filter(|(idx, _)| args.query_filter.as_ref().is_none_or(|f| f.contains(idx)))
        .collect();

    println!(
        "=== DuckDB v2.0 ClickBench 4-Way ({} queries, threads={}, iters={}) ===",
        queries.len(),
        args.threads,
        args.iters
    );

    let mut handles = Vec::with_capacity(args.engines.len());
    for &engine in &args.engines {
        scandal_duckdb::set_scan_mode(ScanEngineMode::V1);
        let db = Database::open_in_memory()?;
        scandal_duckdb::initialize(&db)?;
        let conn = db.connect()?;
        conn.query(&format!("PRAGMA threads = {};", args.threads))?;
        conn.query(&engine.view_sql(&pq_dir, &vx_dir))?;
        handles.push((engine, db, conn));
    }

    let mut sum_ms = vec![0.0_f64; handles.len()];
    let mut log_ms = vec![0.0_f64; handles.len()];
    let mut ok_counts = vec![0usize; handles.len()];
    let mut table_rows: Vec<(usize, Vec<Option<f64>>, Option<u64>)> =
        Vec::with_capacity(queries.len());

    for (q_idx, sql) in &queries {
        let mut baseline_rows: Option<u64> = None;
        let mut row_times = vec![None; handles.len()];

        for (eng_pos, (engine, _db, conn)) in handles.iter().enumerate() {
            scandal_duckdb::set_scan_mode(ScanEngineMode::V1);
            match bench_query(conn, sql, args.iters) {
                Ok((warm_ms, rows)) => {
                    if let Some(expected) = baseline_rows {
                        if rows != expected {
                            eprintln!(
                                "cb43_err host=duck query=CB-Q{q_idx} engine={} err=row count mismatch ({rows} vs baseline {expected})",
                                engine.label()
                            );
                            continue;
                        }
                    } else {
                        baseline_rows = Some(rows);
                    }
                    println!(
                        "cb43 host=duck query=CB-Q{q_idx} engine={} warm_ms={warm_ms:.3} rows={rows}",
                        engine.label()
                    );
                    sum_ms[eng_pos] += warm_ms;
                    log_ms[eng_pos] += warm_ms.max(0.001).ln();
                    ok_counts[eng_pos] += 1;
                    row_times[eng_pos] = Some(warm_ms);
                }
                Err(err) => {
                    eprintln!(
                        "cb43_err host=duck query=CB-Q{q_idx} engine={} err={}",
                        engine.label(),
                        sanitize_err(&err)
                    );
                }
            }
        }
        table_rows.push((*q_idx, row_times, baseline_rows));
    }

    print!("\n{:<7}", "query");
    for (engine, _, _) in &handles {
        print!(" | {:>15}", engine.label());
    }
    println!(" | {:>6}", "rows");
    println!("{}", "-".repeat(7 + handles.len() * 18 + 9));

    for (q_idx, times, rows) in &table_rows {
        print!("CB-Q{q_idx:<3}");
        for maybe_ms in times {
            match maybe_ms {
                Some(ms) => print!(" | {:>15.2}", ms),
                None => print!(" | {:>15}", "ERR"),
            }
        }
        match rows {
            Some(row_count) => println!(" | {:>6}", row_count),
            None => println!(" | {:>6}", "-"),
        }
    }

    println!("{}", "-".repeat(7 + handles.len() * 18 + 9));
    print!("{:<7}", "SUM");
    for (pos, _) in handles.iter().enumerate() {
        if ok_counts[pos] > 0 {
            print!(" | {:>15.2}", sum_ms[pos]);
        } else {
            print!(" | {:>15}", "-");
        }
    }
    println!(" |");

    print!("{:<7}", "GEOMEAN");
    for (pos, _) in handles.iter().enumerate() {
        if ok_counts[pos] > 0 {
            let gm = (log_ms[pos] / ok_counts[pos] as f64).exp();
            print!(" | {:>15.2}", gm);
        } else {
            print!(" | {:>15}", "-");
        }
    }
    println!(" |");

    print!("{:<7}", "OK");
    for (pos, _) in handles.iter().enumerate() {
        print!(" | {:>15}", format!("{}/{}", ok_counts[pos], queries.len()));
    }
    println!(" |");

    Ok(())
}
