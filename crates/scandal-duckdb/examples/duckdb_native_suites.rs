#![allow(
    clippy::cast_possible_truncation,
    clippy::unwrap_used,
    reason = "Fail fast on invalid inputs to this standalone measurement tool."
)]
//! Linux whole-query comparison. Set VORTEX_BENCH_DIR to vortex-bench for SQL.
//! duckdb_native_suites <parquet|vortex|duckdb|lance|tpch|tpchv|tpchl|tpcds|tpcdsv|tpcdsl> <threads> <reps> <data stem or TPCH directory> [query numbers...]
//! vortex_native_suites runs the Vortex read arm and accepts "copy" to convert a Parquet stem.

#[path = "common/answer.rs"]
mod answer;
#[path = "common/pairs.rs"]
mod pairs;

use pairs::io;
use std::io::Write;
use std::path::{Path, PathBuf};
#[cfg(not(feature = "upstream"))]
use std::sync::atomic::Ordering;
use std::time::Instant;

use answer::Answer;
#[cfg(not(feature = "upstream"))]
use scandal_duckdb::{ConnectionRef, Database, ExtractedValue as Cell};
#[cfg(not(feature = "upstream"))]
use scandal_duckdb_adapter::extension::native_io::NATIVE_IO_STATS as IO;
#[cfg(feature = "upstream")]
use vortex_duckdb::duckdb::{ConnectionRef, Database, ExtractedValue as Cell};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

fn bench_root() -> VortexResult<PathBuf> {
    std::env::var("VORTEX_BENCH_DIR")
        .map(PathBuf::from)
        .map_err(|_| vortex_err!("set VORTEX_BENCH_DIR to the directory containing sql"))
}

fn load_queries(dir: &Path, count: usize) -> VortexResult<Vec<(usize, String)>> {
    let mut out = Vec::with_capacity(count);
    for q in 1..=count {
        let p = dir.join(format!("q{q}.sql"));
        let sql =
            std::fs::read_to_string(&p).map_err(|e| vortex_err!("read {}: {e}", p.display()))?;
        out.push((q, sql));
    }
    Ok(out)
}

fn load_clickbench_queries(path: &Path) -> VortexResult<Vec<(usize, String)>> {
    let raw =
        std::fs::read_to_string(path).map_err(|e| vortex_err!("read {}: {e}", path.display()))?;
    let queries = raw
        .lines()
        .map(|l| l.split("--").next().unwrap_or(l))
        .collect::<Vec<_>>()
        .join("\n")
        .replace("OCTET_LENGTH(\"URL\")", "STRLEN(\"URL\")")
        .replace("OCTET_LENGTH(\"Referer\")", "STRLEN(\"Referer\")")
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .enumerate()
        .collect();
    Ok(queries)
}

// Make LIMIT subsets and output order reproducible when keys tie.
fn ordered(q: usize, sql: String) -> String {
    let key = match q {
        7..=10 | 12..=13 | 15 | 21..=22 | 27..=28 | 33 | 35..=38 => "1",
        11 | 14 | 16..=17 | 30..=32 | 40..=41 => "1, 2",
        18 => "1, 2, 3",
        23 => "WatchID",
        24 => "1",
        34 => "2",
        39 => "1, 2, 3, 4, 5",
        _ => return sql,
    };
    if q == 7 {
        return format!("{sql}, 1");
    }
    let prefix = if q == 17 { " ORDER BY " } else { ", " };
    sql.replace(" LIMIT ", &format!("{prefix}{key} LIMIT "))
}

unsafe extern "C" {
    fn clock() -> i64;
}

fn cpu_us() -> i64 {
    // POSIX clock measures process CPU in millionths of a second on Linux.
    unsafe { clock() }
}

#[cfg(feature = "upstream")]
fn counters() -> [u64; 8] {
    [0; 8]
}

fn open_files() -> u64 {
    #[cfg(feature = "upstream")]
    return 0;
    #[cfg(not(feature = "upstream"))]
    IO.open_files.load(Ordering::Relaxed)
}

// Keep strings lossless, including embedded separators. Ignore decimal storage width.
#[expect(
    clippy::use_debug,
    reason = "The comparison harness uses the exact debug representation as an answer key."
)]
fn save(answer: &Answer, ordered: bool, path: std::ffi::OsString) -> std::io::Result<()> {
    let mut file = std::io::BufWriter::new(std::fs::File::create(path)?);
    if answer.rows > 0 {
        let mut rows = Vec::new();
        for row in answer
            .cells
            .chunks(answer.cells.len() / answer.rows as usize)
        {
            let mut data = Vec::new();
            for cell in row {
                match cell {
                    Cell::Double(v) => write!(data, "D{v:.9e}")?,
                    Cell::Float(v) => write!(data, "F{v:.5e}")?,
                    Cell::Decimal(_, s, v) => write!(data, "Decimal({s},{v})")?,
                    Cell::Varchar(v) => write!(data, "{:?}", v.as_str())?,
                    Cell::Blob(v) => write!(data, "{:?}", &v[..])?,
                    _ => write!(data, "{cell:?}")?,
                }
                data.push(0);
            }
            rows.push(data);
        }
        if !ordered {
            rows.sort_unstable();
        }
        for row in rows {
            file.write_all(&row)?;
            file.write_all(b"\n")?;
        }
    }
    file.flush()
}

#[cfg(not(feature = "upstream"))]
fn counters() -> [u64; 8] {
    [
        &IO.file_reads,
        &IO.file_bytes,
        &IO.parked,
        &IO.scan_advice,
        &IO.scan_migrations,
        &IO.scan_rows,
        &IO.scan_bytes,
        &IO.reads_elsewhere,
    ]
    .map(|counter| counter.load(Ordering::Relaxed))
}

fn run(
    conn: &ConnectionRef,
    sql: &str,
    id: &str,
    engine: &str,
    rep: usize,
    reference: Option<&Answer>,
) -> VortexResult<Answer> {
    let before = counters();
    let (calls, bytes, overhead) = io();
    let cpu = cpu_us();
    let start = Instant::now();
    let result = conn.query(sql)?;
    let us = start.elapsed().as_micros();
    let cpu = cpu_us() - cpu;
    let (reads, chars, _) = io();
    let mut delta = counters();
    for (v, base) in delta.iter_mut().zip(before) {
        *v -= base;
    }
    let [
        requests,
        requested,
        parks,
        advice,
        moves,
        output,
        handed,
        remote,
    ] = delta;
    let answer = Answer::collect(result, id, engine)?;
    if let Some(path) = std::env::var_os("SCANDAL_ANSWER") {
        let rows = if matches!(engine, "scandal") {
            output.to_string()
        } else {
            String::new()
        };
        println!(
            "sample,{}000,{}000,{},{},{rows}",
            us,
            cpu,
            reads - calls - 1,
            chars - bytes - overhead
        );
        save(&answer, sql.to_ascii_uppercase().contains("ORDER BY"), path)?;
        return Ok(answer);
    }
    if let Some(expected) = reference {
        expected.verify(&answer, id, engine)?;
    }
    println!(
        "{id},{engine},{rep},{us},{cpu},{},{},{requests},{requested},{parks},{advice},{moves},{output},{handed},{remote},{}",
        reads - calls - 1,
        chars - bytes - overhead,
        answer.rows
    );
    Ok(answer)
}

fn check_files(before: u64, after: u64) -> VortexResult<()> {
    if after != before {
        vortex_bail!("open DuckDB files changed from {before} to {after}")
    }
    Ok(())
}

#[expect(
    clippy::cognitive_complexity,
    reason = "Keep the ordering of the benchmark arms explicit."
)]
fn main() -> VortexResult<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [suite, threads, reps, path, filter @ ..] = args.as_slice() else {
        vortex_bail!("expected suite threads repetitions path [queries...]")
    };
    let reps: usize = reps
        .parse()
        .map_err(|e| vortex_error::vortex_err!("invalid repetition count: {e}"))?;
    let tpcds = matches!(suite.as_str(), "tpcds" | "tpcdsv" | "tpcdsl");
    let tpch = matches!(suite.as_str(), "tpch" | "tpchv" | "tpchl");
    let format = match suite.as_str() {
        "tpch" | "tpcds" => "parquet",
        "tpchv" | "tpcdsv" => "vortex",
        "tpchl" | "tpcdsl" => "lance",
        other => other,
    };
    if !cfg!(feature = "upstream") && suite == "copy" {
        vortex_bail!("use vortex_native_suites copy to convert Parquet to Vortex")
    }
    let mut connections = Vec::new();
    let emit = std::env::var_os("COMPARE_EMIT").is_some();
    let phase = std::env::var("SCANDAL_PAIRS").ok();
    if phase.is_some() && (format == "vortex" || cfg!(feature = "upstream")) {
        vortex_bail!("use benchmarks/run.py to compare Vortex readers across processes")
    }
    let modes = std::env::var("MODES").ok();
    let engines: &[&str] = if cfg!(feature = "upstream") {
        &["read"]
    } else if format == "vortex" && emit {
        &["off", "scandal"]
    } else if format == "vortex" {
        &["scandal"]
    } else if phase.is_some() {
        &["native", "scandal"]
    } else if emit {
        &["read", "off", "scandal"]
    } else {
        &["read", "scandal"]
    };
    for (arm, engine) in engines.iter().copied().enumerate() {
        let function = if phase.is_some() {
            pairs::reader(arm, "read", "scandal")
        } else {
            match engine {
                "off" => "scandal",
                _ => engine,
            }
        };
        if let Some(modes) = &modes
            && !modes.split(',').any(|mode| mode == engine)
        {
            continue;
        }
        let db = Database::open_in_memory()?;
        #[cfg(feature = "upstream")]
        vortex_duckdb::initialize(&db)?;
        #[cfg(not(feature = "upstream"))]
        scandal_duckdb::initialize(&db)?;
        let conn = db.connect()?;
        conn.query(&format!("SET threads={threads}"))?;
        if format == "lance" && function == "read" {
            if let Ok(file) = std::env::var("LANCE_EXTENSION") {
                conn.query(&format!("LOAD '{}'", file.replace('\'', "''")))?;
            } else {
                conn.query("LOAD lance")?;
            }
        }
        if path.starts_with("http://") {
            conn.query("LOAD httpfs")?;
            conn.query("SET GLOBAL enable_external_file_cache=false")?;
        }
        if engine == "off" {
            conn.query("SET scandal_aggregate_pushdown=false")?;
        }
        #[cfg(feature = "upstream")]
        if suite == "copy" {
            conn.query(&format!(
                "COPY (FROM '{path}.parquet') TO '{path}.vortex' (FORMAT vortex)"
            ))?;
            return Ok(());
        }
        let names = std::env::var("TABLES").unwrap_or_default();
        let selected = names.split(',').collect::<Vec<_>>();
        let tables: &[&str] = if !names.is_empty() {
            &selected
        } else if tpcds {
            vortex_bail!("set TABLES to the comma-separated tables in this query")
        } else if tpch {
            &[
                "customer", "lineitem", "nation", "orders", "part", "partsupp", "region",
                "supplier",
            ]
        } else {
            &["hits"]
        };
        for table in tables {
            let base = if tpch || tpcds {
                format!("{path}/{table}")
            } else {
                path.clone()
            };
            let source = match (format, function) {
                ("lance", "read") => format!("'{base}.lance'"),
                ("duckdb", "read") => {
                    conn.query(&format!("ATTACH '{base}.duckdb' AS original (READ_ONLY)"))?;
                    format!("original.{table}")
                }
                ("duckdb", _) => format!("{function}_duckdb('{base}.duckdb', '{table}')"),
                _ => format!("{function}_{format}('{base}.{format}')"),
            };
            conn.query(&format!("CREATE VIEW {table} AS SELECT * FROM {source}"))?;
        }
        connections.push((engine, db, conn));
    }
    if phase.is_some() && connections.len() != 2 {
        vortex_bail!("SCANDAL_PAIRS requires both a native reader and ScanDAL")
    }
    if connections.is_empty() {
        vortex_bail!("MODES selected no engines")
    }
    let root = bench_root()?.join("sql");
    let queries = if tpch {
        load_queries(&root.join("tpch"), 22)?
    } else if tpcds {
        load_queries(&root.join("tpcds"), 99)?
    } else {
        load_clickbench_queries(&root.join("clickbench_queries.sql"))?
    };

    if phase.is_none() {
        println!(
            "suite,threads,q,engine,rep,us,cpu_us,reads,bytes,requests,requested,parks,advice,moves,output,handed,remote,rows"
        );
    }
    let mut failed = false;
    for (q, sql) in queries {
        if !filter.is_empty() && !filter.contains(&q.to_string()) {
            continue;
        }
        let sql = if tpch || tpcds {
            let sql = sql.trim().trim_end_matches(';');
            if tpch && q == 11 && !sql.ends_with("ps_partkey") {
                format!("{sql}, ps_partkey")
            } else {
                sql.to_owned()
            }
        } else {
            ordered(q, sql)
        };
        let id = format!("{suite},{threads},{q}");
        let mut reference = None;
        if let Some(phase) = &phase {
            let timed = phase != "count";
            let mut pass = if phase == "confirm" {
                pairs::Pairs::confirmation()
            } else {
                pairs::Pairs::new(timed)
            };
            loop {
                let mut samples = [pairs::Sample::default(); 2];
                for arm in pass.order() {
                    let (engine, _, conn) = &connections[arm];
                    let files = open_files();
                    let (calls, chars, overhead) = io();
                    let clock = timed.then(|| (cpu_us(), Instant::now()));
                    let result = conn.query(&sql)?;
                    let (wall, cpu) = clock.map_or((0, 0), |(cpu, start)| {
                        (
                            u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX),
                            (cpu_us() - cpu) as u64 * 1000,
                        )
                    });
                    let (reads, bytes, _) = io();
                    let answer = Answer::collect(result, &id, engine)?;
                    if !timed {
                        check_files(files, open_files())?;
                    }
                    samples[arm] = pairs::Sample {
                        reads: reads - calls - 1,
                        bytes: bytes - chars - overhead,
                        batches: answer.batches,
                        cpu,
                        wall,
                    };
                    if let Some(expected) = &reference {
                        Answer::verify(expected, &answer, &id, engine)?;
                    } else {
                        reference = Some(answer);
                    }
                }
                if !pass.record(samples) {
                    break;
                }
            }
            let name = format!(
                "{}{q}",
                if tpch {
                    "T"
                } else if tpcds {
                    "D"
                } else {
                    "C"
                }
            );
            pass.emit(
                &name,
                reference
                    .unwrap_or_else(|| unreachable!("reference answer required"))
                    .rows,
            );
            continue;
        }
        let mut invalid = false;
        for rep in 0..=reps {
            for i in 0..connections.len() {
                let (engine, _, conn) = &connections[(i + rep) % connections.len()];
                if rep == 0 && std::env::var_os("SCANDAL_BENCH_PHASES").is_some() {
                    eprintln!("{id} {engine} {sql}");
                    let explain = if emit { "EXPLAIN" } else { "EXPLAIN ANALYZE" };
                    let plan = conn.query(&format!("{explain} {sql}"))?;
                    for cell in Answer::collect(plan, &id, engine)?.cells {
                        if let Cell::Varchar(text) = cell {
                            eprintln!("{}", text.as_str());
                        }
                    }
                }
                match run(conn, &sql, &id, engine, rep, reference.as_ref()) {
                    Ok(answer) if reference.is_none() => reference = Some(answer),
                    Ok(_) => {}
                    Err(e) => {
                        eprintln!("{id} {engine} {rep}: {e}");
                        failed = true;
                        invalid = true;
                        if reference.is_none() {
                            break;
                        }
                    }
                }
            }
            if invalid {
                break;
            }
        }
    }
    if failed {
        vortex_bail!("query comparison failed")
    }
    Ok(())
}

#[test]
fn a_query_must_release_its_files() {
    assert!(check_files(0, 1).is_err());
    assert!(check_files(2, 2).is_ok());
}
