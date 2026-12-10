//! Multi-core DuckDB scaling benchmark comparing:
//! 1. `duckdb_pq`: Native DuckDB `read_parquet`
//! 2. `scandal_pq`: `scandal_parquet`
//! 3. `scandal_vx`: `scandal_vortex`
//!
//! Measures median latency, throughput (rows/s), scaling speedup (`t_1 / t_T`),
//! parallel efficiency (`E(T) = (t_1 / t_T) / T`), and `scandal / native` ratio
//! across `SET threads = T` while verifying exact result parity against native
//! DuckDB `read_parquet`.

#![allow(clippy::use_debug, reason = "benchmark harness prints debug output")]
#![allow(clippy::print_stdout, reason = "benchmark harness prints results")]
#![allow(clippy::print_stderr, reason = "benchmark harness prints progress")]

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Instant;

use arrow_array::RecordBatchReader;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use scandal_duckdb::{ConnectionRef, Database, ExtractedValue};
use vortex::VortexSessionDefault;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::array::{ArrayRef, IntoArray};
use vortex::error::{VortexResult, vortex_bail, vortex_err};
use vortex::file::WriteOptionsSessionExt;
use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;
use vortex_arrow::ArrowSessionExt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Engine {
    DuckDbParquet,
    ScandalParquet,
    ScandalVortex,
}

impl Engine {
    const ALL: [Self; 3] = [
        Self::DuckDbParquet,
        Self::ScandalParquet,
        Self::ScandalVortex,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::DuckDbParquet => "duckdb_pq",
            Self::ScandalParquet => "scandal_pq",
            Self::ScandalVortex => "scandal_vx",
        }
    }

    fn scan_expr(self, pq_path: &Path, vx_path: &Path) -> String {
        match self {
            Self::DuckDbParquet => format!("read_parquet('{}')", pq_path.display()),
            Self::ScandalParquet => format!("scandal_parquet('{}')", pq_path.display()),
            Self::ScandalVortex => format!("scandal_vortex('{}')", vx_path.display()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QueryKind {
    Q1Scan,
    Q6Filter,
    Q12Str,
    RawSum,
}

impl QueryKind {
    const ALL: [Self; 4] = [Self::Q1Scan, Self::Q6Filter, Self::Q12Str, Self::RawSum];

    const fn name(self) -> &'static str {
        match self {
            Self::Q1Scan => "q1_scan",
            Self::Q6Filter => "q6_filter",
            Self::Q12Str => "q12_str",
            Self::RawSum => "raw_sum",
        }
    }

    fn sql(self, src: &str) -> String {
        match self {
            Self::Q1Scan => format!(
                "SELECT l_returnflag, l_linestatus, SUM(l_quantity), SUM(l_extendedprice), COUNT(*) \
                 FROM {src} \
                 WHERE l_shipdate <= DATE '1998-09-02' \
                 GROUP BY 1, 2 \
                 ORDER BY 1, 2"
            ),
            Self::Q6Filter => format!(
                "SELECT SUM(l_extendedprice * l_discount) \
                 FROM {src} \
                 WHERE l_shipdate >= DATE '1994-01-01' \
                   AND l_shipdate < DATE '1995-01-01' \
                   AND l_discount BETWEEN 0.05 AND 0.07 \
                   AND l_quantity < 24"
            ),
            Self::Q12Str => format!(
                "SELECT l_shipmode, COUNT(*) \
                 FROM {src} \
                 WHERE l_shipmode IN ('MAIL', 'SHIP') \
                   AND l_commitdate < l_receiptdate \
                   AND l_shipdate < l_commitdate \
                   AND l_receiptdate >= DATE '1994-01-01' \
                   AND l_receiptdate < DATE '1995-01-01' \
                 GROUP BY 1 \
                 ORDER BY 1"
            ),
            Self::RawSum => format!(
                "SELECT SUM(l_quantity), SUM(l_extendedprice) \
                 FROM {src}"
            ),
        }
    }
}

struct CliArgs {
    threads: Vec<usize>,
    data_dir: Option<PathBuf>,
    parquet: Option<PathBuf>,
    vortex: Option<PathBuf>,
    rows: usize,
    iters: usize,
    queries: Vec<QueryKind>,
    json_path: Option<PathBuf>,
}

fn default_threads() -> Vec<usize> {
    let max_threads = vortex_utils::parallelism::get_available_parallelism().unwrap_or(4);
    let mut threads = Vec::new();
    let mut t = 1usize;
    while t <= max_threads {
        threads.push(t);
        t *= 2;
    }
    if threads.last().copied() != Some(max_threads) {
        threads.push(max_threads);
    }
    threads
}

fn parse_args() -> VortexResult<Option<CliArgs>> {
    let mut threads = None;
    let mut data_dir = None;
    let mut parquet = None;
    let mut vortex = None;
    let mut rows = 600_000usize;
    let mut iters = 3usize;
    let mut queries = QueryKind::ALL.to_vec();
    let mut json_path = None;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--threads" => {
                let val = args
                    .next()
                    .ok_or_else(|| vortex_err!("--threads requires a value"))?;
                let parsed: Vec<usize> = val
                    .split(',')
                    .map(|s| {
                        s.trim()
                            .parse::<usize>()
                            .map_err(|e| vortex_err!("invalid thread count '{s}': {e}"))
                    })
                    .collect::<VortexResult<_>>()?;
                if parsed.is_empty() || parsed.contains(&0) {
                    vortex_bail!("--threads must contain positive integers");
                }
                threads = Some(parsed);
            }
            "--data-dir" => {
                let val = args
                    .next()
                    .ok_or_else(|| vortex_err!("--data-dir requires a value"))?;
                data_dir = Some(PathBuf::from(val));
            }
            "--parquet" => {
                let val = args
                    .next()
                    .ok_or_else(|| vortex_err!("--parquet requires a value"))?;
                parquet = Some(PathBuf::from(val));
            }
            "--vortex" => {
                let val = args
                    .next()
                    .ok_or_else(|| vortex_err!("--vortex requires a value"))?;
                vortex = Some(PathBuf::from(val));
            }
            "--rows" => {
                let val = args
                    .next()
                    .ok_or_else(|| vortex_err!("--rows requires a value"))?;
                rows = val
                    .parse::<usize>()
                    .map_err(|e| vortex_err!("invalid --rows '{val}': {e}"))?;
            }
            "--iters" => {
                let val = args
                    .next()
                    .ok_or_else(|| vortex_err!("--iters requires a value"))?;
                iters = val
                    .parse::<usize>()
                    .map_err(|e| vortex_err!("invalid --iters '{val}': {e}"))?;
                if iters == 0 {
                    vortex_bail!("--iters must be >= 1");
                }
            }
            "--queries" => {
                let val = args
                    .next()
                    .ok_or_else(|| vortex_err!("--queries requires a value"))?;
                queries = match val.as_str() {
                    "all" => QueryKind::ALL.to_vec(),
                    "q1_scan" => vec![QueryKind::Q1Scan],
                    "q6_filter" => vec![QueryKind::Q6Filter],
                    "q12_str" => vec![QueryKind::Q12Str],
                    "raw_sum" | "count" => vec![QueryKind::RawSum],
                    other => vortex_bail!(
                        "unknown --queries '{other}', expected all|q1_scan|q6_filter|q12_str|raw_sum|count"
                    ),
                };
            }
            "--json" => {
                let val = args
                    .next()
                    .ok_or_else(|| vortex_err!("--json requires a value"))?;
                json_path = Some(PathBuf::from(val));
            }
            "--help" | "-h" => {
                println!(
                    "Usage: duckdb_scaling_bench [--threads 1,2,4,...] [--data-dir <path>] \
                     [--parquet <path>] [--vortex <path>] [--rows <n>] [--iters <n>] \
                     [--queries all|q1_scan|q6_filter|q12_str|count] [--json <path>]"
                );
                return Ok(None);
            }
            other => vortex_bail!("unknown argument: {other}"),
        }
    }

    Ok(Some(CliArgs {
        threads: threads.unwrap_or_else(default_threads),
        data_dir,
        parquet,
        vortex,
        rows,
        iters,
        queries,
        json_path,
    }))
}

fn generate_dataset(
    conn: &ConnectionRef,
    dir: &Path,
    rows: usize,
) -> VortexResult<(PathBuf, PathBuf)> {
    let pq_path = dir.join("lineitem.parquet");
    let vx_path = dir.join("lineitem.vortex");

    eprintln!(
        "Generating {rows}-row TPC-H-like lineitem dataset in {}...",
        dir.display()
    );

    let copy_sql = format!(
        "COPY (
            SELECT
                (i % 200000 + 1)::BIGINT AS l_orderkey,
                (i % 20000 + 1)::BIGINT AS l_partkey,
                (i % 1000 + 1)::BIGINT AS l_suppkey,
                (i % 7 + 1)::INTEGER AS l_linenumber,
                ((i % 50) + 1)::DOUBLE AS l_quantity,
                (((i % 50) + 1) * (100.0 + (i % 900)))::DOUBLE AS l_extendedprice,
                ((i % 11) * 0.01)::DOUBLE AS l_discount,
                ((i % 9) * 0.01)::DOUBLE AS l_tax,
                CASE i % 3 WHEN 0 THEN 'A' WHEN 1 THEN 'N' ELSE 'R' END AS l_returnflag,
                CASE WHEN i % 4 = 0 THEN 'F' ELSE 'O' END AS l_linestatus,
                DATE '1992-01-01' + ((i % 2556)::INTEGER) AS l_shipdate,
                DATE '1992-01-01' + (((i % 2556) + (i % 90) + 1)::INTEGER) AS l_commitdate,
                DATE '1992-01-01' + (((i % 2556) + (i % 120) + 1)::INTEGER) AS l_receiptdate,
                CASE i % 7
                    WHEN 0 THEN 'REG AIR'
                    WHEN 1 THEN 'AIR'
                    WHEN 2 THEN 'RAIL'
                    WHEN 3 THEN 'SHIP'
                    WHEN 4 THEN 'TRUCK'
                    WHEN 5 THEN 'MAIL'
                    ELSE 'FOB'
                END AS l_shipmode
            FROM range({rows}) AS t(i)
        ) TO '{}' (FORMAT PARQUET, ROW_GROUP_SIZE 122880);",
        pq_path.display()
    );
    conn.query(&copy_sql)?;

    let pq_file =
        File::open(&pq_path).map_err(|e| vortex_err!("failed to open generated parquet: {e}"))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(pq_file)
        .map_err(|e| vortex_err!("failed to read generated parquet: {e}"))?
        .with_batch_size(65_536);
    let reader = builder
        .build()
        .map_err(|e| vortex_err!("failed to build parquet reader: {e}"))?;
    let arrow_schema = reader.schema();
    let session = VortexSession::default();
    let arrow_session = session.arrow();
    let vx_dtype = arrow_session.from_arrow_schema(arrow_schema.as_ref())?;

    let batches: Vec<VortexResult<ArrayRef>> = reader
        .map(|batch_res| {
            let batch = batch_res.map_err(|e| vortex_err!("parquet batch read error: {e}"))?;
            let vx_arr = arrow_session.from_arrow_record_batch(batch, arrow_schema.as_ref())?;
            Ok(vx_arr.into_array())
        })
        .collect();

    let stream = ArrayStreamAdapter::new(vx_dtype, futures::stream::iter(batches));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| vortex_err!("tokio runtime error: {e}"))?;
    rt.block_on(async {
        let vx_session = VortexSession::default().with_tokio();
        let file = tokio::fs::File::create(&vx_path)
            .await
            .map_err(|e| vortex_err!("failed to create {}: {e}", vx_path.display()))?;
        vx_session
            .write_options()
            .write(file, stream)
            .await
            .map(|_| ())
    })?;

    Ok((pq_path, vx_path))
}

#[derive(Clone, Debug, PartialEq)]
enum CellValue {
    Null,
    Bool(bool),
    Int(i128),
    Float(f64),
    Str(String),
    Other(String),
}

impl CellValue {
    fn from_extracted(v: ExtractedValue) -> Self {
        match v {
            ExtractedValue::Null => Self::Null,
            ExtractedValue::Boolean(b) => Self::Bool(b),
            ExtractedValue::TinyInt(x) => Self::Int(i128::from(x)),
            ExtractedValue::SmallInt(x) => Self::Int(i128::from(x)),
            ExtractedValue::Integer(x) => Self::Int(i128::from(x)),
            ExtractedValue::BigInt(x) => Self::Int(i128::from(x)),
            ExtractedValue::HugeInt(x) => Self::Int(x),
            ExtractedValue::UTinyInt(x) => Self::Int(i128::from(x)),
            ExtractedValue::USmallInt(x) => Self::Int(i128::from(x)),
            ExtractedValue::UInteger(x) => Self::Int(i128::from(x)),
            ExtractedValue::UBigInt(x) => Self::Int(i128::from(x)),
            ExtractedValue::Float(x) => Self::Float(f64::from(x)),
            ExtractedValue::Double(x) => Self::Float(x),
            ExtractedValue::Varchar(s) => Self::Str(s.to_string()),
            other => Self::Other(format!("{other:?}")),
        }
    }

    fn approx_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Float(a), Self::Float(b)) => {
                if a.is_nan() && b.is_nan() {
                    return true;
                }
                let diff = (a - b).abs();
                let scale = a.abs().max(b.abs()).max(1.0);
                diff <= 1e-6 * scale
            }
            _ => self == other,
        }
    }
}

type QueryRows = Vec<Vec<CellValue>>;

fn run_query_rows(conn: &ConnectionRef, sql: &str) -> VortexResult<QueryRows> {
    let result = conn.query(sql)?;
    let col_count = usize::try_from(result.column_count())
        .map_err(|_| vortex_err!("column count overflows usize"))?;
    let mut rows = Vec::new();
    for chunk in result {
        let len = chunk.len();
        for row_idx in 0..len {
            let mut row = Vec::with_capacity(col_count);
            for col_idx in 0..col_count {
                let cell = chunk
                    .get_vector(col_idx)
                    .get_value(row_idx, len)
                    .map_or(CellValue::Null, |v| CellValue::from_extracted(v.extract()));
                row.push(cell);
            }
            rows.push(row);
        }
    }
    Ok(rows)
}

fn assert_rows_eq(
    expected: &QueryRows,
    actual: &QueryRows,
    query: QueryKind,
    engine: Engine,
    threads: usize,
) -> VortexResult<()> {
    if expected.len() != actual.len() {
        vortex_bail!(
            "parity mismatch for ({}, {}, T={threads}): expected {} rows, got {}",
            query.name(),
            engine.name(),
            expected.len(),
            actual.len()
        );
    }
    for (r_idx, (exp_row, act_row)) in expected.iter().zip(actual.iter()).enumerate() {
        if exp_row.len() != act_row.len() {
            vortex_bail!(
                "parity mismatch for ({}, {}, T={threads}) row {r_idx}: column count {} != {}",
                query.name(),
                engine.name(),
                exp_row.len(),
                act_row.len()
            );
        }
        for (c_idx, (e, a)) in exp_row.iter().zip(act_row.iter()).enumerate() {
            if !e.approx_eq(a) {
                vortex_bail!(
                    "parity mismatch for ({}, {}, T={threads}) at ({r_idx}, {c_idx}): expected {e:?}, got {a:?}",
                    query.name(),
                    engine.name()
                );
            }
        }
    }
    Ok(())
}

fn count_rows(conn: &ConnectionRef, pq_path: &Path) -> VortexResult<usize> {
    let sql = format!("SELECT COUNT(*) FROM read_parquet('{}')", pq_path.display());
    let rows = run_query_rows(conn, &sql)?;
    match rows.first().and_then(|r| r.first()) {
        Some(CellValue::Int(n)) => {
            usize::try_from(*n).map_err(|_| vortex_err!("row count {n} does not fit in usize"))
        }
        other => vortex_bail!("unexpected COUNT(*) result: {other:?}"),
    }
}

struct BenchResult {
    query: QueryKind,
    engine: Engine,
    threads: usize,
    median_ms: f64,
    rows_per_sec: f64,
    speedup: f64,
    efficiency: f64,
    vs_native: f64,
}

fn find_lineitem_in_dir(dir: &Path, ext: &str) -> Option<PathBuf> {
    let file_name = format!("lineitem.{ext}");
    let direct = dir.join(&file_name);
    if direct.is_file() {
        return Some(direct);
    }
    let sub = dir.join(ext).join(&file_name);
    if sub.is_file() {
        return Some(sub);
    }
    let sharded_direct = dir.join("lineitem");
    if sharded_direct.is_dir() {
        return Some(sharded_direct.join(format!("*.{ext}")));
    }
    let sharded_sub = dir.join(ext).join("lineitem");
    if sharded_sub.is_dir() {
        return Some(sharded_sub.join(format!("*.{ext}")));
    }
    if let Ok(entries) = std::fs::read_dir(dir) {
        let mut candidates: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.is_dir()
                    && p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("tpchgen_sf"))
            })
            .collect();
        candidates.sort();
        if candidates.len() > 1 {
            let chosen = candidates.last().expect("non-empty");
            eprintln!(
                "duckdb_scaling_bench: multiple tpchgen_sf* dirs in {}; picking {}",
                dir.display(),
                chosen.display()
            );
        }
        for sf_dir in candidates.into_iter().rev() {
            let f = sf_dir.join(ext).join(&file_name);
            if f.is_file() {
                return Some(f);
            }
            let sharded = sf_dir.join(ext).join("lineitem");
            if sharded.is_dir() {
                return Some(sharded.join(format!("*.{ext}")));
            }
        }
    }
    None
}

fn resolve_data_paths(
    data_dir: Option<&Path>,
    parquet: Option<&Path>,
    vortex: Option<&Path>,
) -> VortexResult<Option<(PathBuf, PathBuf)>> {
    if data_dir.is_none() && parquet.is_none() && vortex.is_none() {
        return Ok(None);
    }
    let pq = match parquet {
        Some(p) => p.to_path_buf(),
        None => {
            let dir = data_dir.ok_or_else(|| {
                vortex_err!("--vortex was provided without --parquet or --data-dir")
            })?;
            find_lineitem_in_dir(dir, "parquet").ok_or_else(|| {
                vortex_err!(
                    "could not find lineitem.parquet (or sharded lineitem/*.parquet) under {}",
                    dir.display()
                )
            })?
        }
    };
    let vx = match vortex {
        Some(v) => v.to_path_buf(),
        None => {
            let dir = data_dir.ok_or_else(|| {
                vortex_err!("--parquet was provided without --vortex or --data-dir")
            })?;
            find_lineitem_in_dir(dir, "vortex").ok_or_else(|| {
                vortex_err!(
                    "could not find lineitem.vortex (or sharded lineitem/*.vortex) under {}",
                    dir.display()
                )
            })?
        }
    };
    Ok(Some((pq, vx)))
}

fn bench_single<F: FnMut() -> VortexResult<QueryRows>>(
    iters: usize,
    query: QueryKind,
    engine: Engine,
    threads: usize,
    mut f: F,
) -> VortexResult<(f64, QueryRows)> {
    let warmup = f()?;
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let rows = f()?;
        samples.push(t0.elapsed().as_secs_f64() * 1000.0);
        assert_rows_eq(&warmup, &rows, query, engine, threads)?;
    }
    samples.sort_by(f64::total_cmp);
    Ok((samples[samples.len() / 2], warmup))
}

fn main() -> VortexResult<()> {
    let Some(cli) = parse_args()? else {
        return Ok(());
    };

    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;

    let (pq_path, vx_path, _temp_dir) = match resolve_data_paths(
        cli.data_dir.as_deref(),
        cli.parquet.as_deref(),
        cli.vortex.as_deref(),
    )? {
        Some((pq, vx)) => (pq, vx, None),
        None => {
            let td =
                tempfile::tempdir().map_err(|e| vortex_err!("failed to create temp dir: {e}"))?;
            let (pq, vx) = generate_dataset(&conn, td.path(), cli.rows)?;
            (pq, vx, Some(td))
        }
    };

    let total_rows = count_rows(&conn, &pq_path)?;
    println!(
        "DuckDB Scaling Benchmark | rows={total_rows} | threads={:?} | iters={} (+1 warmup)",
        cli.threads, cli.iters
    );
    println!("  parquet: {}", pq_path.display());
    println!("  vortex : {}", vx_path.display());
    println!();

    let mut raw_timings: BTreeMap<(usize, Engine, usize), f64> = BTreeMap::new();
    let mut results: Vec<BenchResult> = Vec::new();

    for (q_idx, &query) in cli.queries.iter().enumerate() {
        let mut expected_rows: Option<QueryRows> = None;
        for &t in &cli.threads {
            conn.query(&format!("SET threads = {t};"))?;
            for &engine in &Engine::ALL {
                let src = engine.scan_expr(&pq_path, &vx_path);
                let sql = query.sql(&src);
                let (med_ms, rows) =
                    bench_single(cli.iters, query, engine, t, || run_query_rows(&conn, &sql))?;
                match &expected_rows {
                    None => expected_rows = Some(rows),
                    Some(exp) => assert_rows_eq(exp, &rows, query, engine, t)?,
                }
                raw_timings.insert((q_idx, engine, t), med_ms);
            }
        }

        let t1 = cli.threads[0];
        for &t in &cli.threads {
            let native_ms = raw_timings[&(q_idx, Engine::DuckDbParquet, t)];
            for &engine in &Engine::ALL {
                let med_ms = raw_timings[&(q_idx, engine, t)];
                let t1_ms = raw_timings[&(q_idx, engine, t1)];
                let speedup = t1_ms / med_ms;
                let efficiency = speedup / (t as f64 / t1 as f64);
                let vs_native = med_ms / native_ms;
                let rows_per_sec = (total_rows as f64) / (med_ms / 1000.0);
                results.push(BenchResult {
                    query,
                    engine,
                    threads: t,
                    median_ms: med_ms,
                    rows_per_sec,
                    speedup,
                    efficiency,
                    vs_native,
                });
            }
        }
    }

    println!(
        "| {:<10} | {:<11} | {:>7} | {:>10} | {:>12} | {:>8} | {:>8} | {:>9} |",
        "Query", "Engine", "Threads", "Median(ms)", "Rows/s", "Speedup", "Eff(T)", "vs Native"
    );
    println!(
        "|{:-<12}|{:-<13}|{:-<9}|{:-<12}|{:-<14}|{:-<10}|{:-<10}|{:-<11}|",
        "", "", "", "", "", "", "", ""
    );
    for r in &results {
        println!(
            "| {:<10} | {:<11} | {:>7} | {:>10.2} | {:>12.0} | {:>7.2}x | {:>7.2} | {:>8.2}x |",
            r.query.name(),
            r.engine.name(),
            r.threads,
            r.median_ms,
            r.rows_per_sec,
            r.speedup,
            r.efficiency,
            r.vs_native,
        );
    }

    if let Some(json_path) = &cli.json_path {
        let mut out = String::from("{\n  \"rows\": ");
        out.push_str(&total_rows.to_string());
        out.push_str(",\n  \"results\": [\n");
        for (i, r) in results.iter().enumerate() {
            let comma = if i + 1 < results.len() { "," } else { "" };
            out.push_str(&format!(
                "    {{\"query\": \"{}\", \"engine\": \"{}\", \"threads\": {}, \
                 \"median_ms\": {:.3}, \"rows_per_sec\": {:.1}, \"speedup\": {:.3}, \
                 \"efficiency\": {:.3}, \"vs_native\": {:.3}}}{comma}\n",
                r.query.name(),
                r.engine.name(),
                r.threads,
                r.median_ms,
                r.rows_per_sec,
                r.speedup,
                r.efficiency,
                r.vs_native,
            ));
        }
        out.push_str("  ]\n}\n");
        let mut f = File::create(json_path)
            .map_err(|e| vortex_err!("failed to create {}: {e}", json_path.display()))?;
        f.write_all(out.as_bytes())
            .map_err(|e| vortex_err!("failed to write {}: {e}", json_path.display()))?;
        println!("\nWrote JSON report to {}", json_path.display());
    }

    Ok(())
}
