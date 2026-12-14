//! The same SQL and files as the DataFusion --only hosts benchmark.
//! For cold discovery run one process per query with SCANDAL_DIRECT_SQL=1
//! and SCANDAL_QUERIES=H-COUNT. The default view setup binds outside the timer.

use std::env;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, TcpStream};
use std::path::PathBuf;
use std::time::Instant;

use scandal_duckdb::{Database, QueryResult, ScanEngineMode};
use vortex_error::{VortexResult, vortex_err};

use super::{as_i64, as_string, collect_rows};

fn values(result: QueryResult) -> VortexResult<Vec<Vec<i64>>> {
    collect_rows(result)?
        .iter()
        .map(|row| row.iter().map(as_i64).collect())
        .collect()
}

fn filter(var: &str, names: &[&str]) -> Vec<String> {
    let Ok(selected) = env::var(var) else {
        return names.iter().map(|s| (*s).to_owned()).collect();
    };
    selected
        .split(',')
        .map(|name| {
            assert!(names.contains(&name), "unknown {var} entry {name}");
            name.to_owned()
        })
        .collect()
}

// scripts/duck_hosts.py serves only the two fixtures. Switch the simulated
// store outside the SQL timer so view binding stays unthrottled.
fn control(port: u16, action: &str) -> VortexResult<String> {
    let mut connection = TcpStream::connect((Ipv4Addr::LOCALHOST, port))?;
    write!(
        connection,
        "GET /{action} HTTP/1.0\r\nHost: localhost\r\n\r\n"
    )?;
    let mut response = String::new();
    connection.read_to_string(&mut response)?;
    let (status, body) = response
        .split_once("\r\n\r\n")
        .ok_or_else(|| vortex_err!("invalid response to {action}"))?;
    assert!(status.starts_with("HTTP/1.1 200 "), "{response}");
    Ok(body.to_owned())
}

#[test]
#[ignore = "run with scripts/evidence_hosts.py after generating the hits files"]
fn qualify() -> VortexResult<()> {
    let fixture = PathBuf::from(env::var("SCANDAL_HITS").map_err(|e| vortex_err!("{e}"))?);
    let threads: usize = env::var("SCANDAL_THREADS")
        .map_err(|e| vortex_err!("{e}"))?
        .parse()
        .map_err(|e| vortex_err!("{e}"))?;
    // read_vortex also supports the Scandal-backed v3 path. Require a v1 control.
    assert_eq!(scandal_duckdb::scan_mode(), ScanEngineMode::V1);
    let mut engines = [
        ("read_parquet", "parquet"),
        ("read_vortex", "vortex"),
        ("scandal_parquet", "parquet"),
        ("scandal_vortex", "vortex"),
    ];
    if env::var_os("SCANDAL_REVERSE").is_some() {
        engines.reverse();
    }
    let readers = filter("SCANDAL_READERS", &engines.map(|(name, _)| name));
    let explicit = env::var_os("SCANDAL_QUERIES").is_some();
    let lines = include_str!("../../../../scripts/evidence_hosts.tsv")
        .lines()
        .chain(
            include_str!("../../../../scripts/evidence_startup.tsv")
                .lines()
                .filter(|_| explicit),
        );
    let labels: Vec<_> = lines
        .clone()
        .filter_map(|s| s.split_once('\t').map(|p| p.0))
        .collect();
    let queries = filter("SCANDAL_QUERIES", &labels);
    let warm: usize = env::var("SCANDAL_WARM_ITERS")
        .unwrap_or_else(|_| "1".into())
        .parse()
        .map_err(|e| vortex_err!("invalid warm count: {e}"))?;
    let direct = env::var_os("SCANDAL_DIRECT_SQL").is_some();
    let port = env::var("SCANDAL_HTTP_PORT")
        .ok()
        .map(|s| s.parse::<u16>())
        .transpose()
        .map_err(|e| vortex_err!("invalid HTTP port: {e}"))?;
    for line in lines {
        let (query, sql) = line
            .split_once('\t')
            .ok_or_else(|| vortex_err!("invalid host query"))?;
        if !queries.iter().any(|q| q == query) {
            continue;
        }
        let mut reference = None;
        let selected: Vec<_> = engines
            .iter()
            .copied()
            .filter(|(name, _)| readers.iter().any(|r| r == name))
            .collect();
        // Even one-reader profiles must check against an independent answer.
        if selected.len() == 1
            || selected
                .iter()
                .all(|(name, _)| name.starts_with("scandal_"))
        {
            let (reader, ext) = if selected[0].0 == "read_parquet" {
                ("read_vortex", "vortex")
            } else {
                ("read_parquet", "parquet")
            };
            let db = Database::open_in_memory()?;
            scandal_duckdb::initialize(&db)?;
            let conn = db.connect()?;
            conn.query(&format!("SET threads={threads}"))?;
            let path = fixture.join(ext).join(format!("hits.{ext}"));
            let path = path.to_string_lossy().replace('\'', "''");
            conn.query(&format!(
                "CREATE VIEW hits AS SELECT * FROM {reader}('{path}')"
            ))?;
            reference = Some(values(conn.query(sql)?)?);
        }
        for (engine, ext) in selected {
            let path = match port {
                Some(port) => format!("http://127.0.0.1:{port}/{ext}/hits.{ext}"),
                None => fixture
                    .join(ext)
                    .join(format!("hits.{ext}"))
                    .to_string_lossy()
                    .replace('\'', "''"),
            };
            let db = Database::open_in_memory()?;
            scandal_duckdb::initialize(&db)?;
            let conn = db.connect()?;
            conn.query(&format!("SET threads={threads}"))?;
            if port.is_some() {
                conn.query("SET autoinstall_known_extensions = false")?;
                conn.query("SET GLOBAL enable_external_file_cache = false")?;
                conn.query("LOAD httpfs")?;
            }
            // Direct SQL includes cold file discovery in the measured query.
            let source = format!("{engine}('{path}')");
            let statement = if direct {
                assert!(sql.contains("FROM hits"));
                sql.replace("FROM hits", &format!("FROM {source}"))
            } else {
                conn.query(&format!("CREATE VIEW hits AS SELECT * FROM {source}"))?;
                sql.to_owned()
            };
            for iteration in 0..=warm {
                let state = if iteration == 0 {
                    "fresh-session"
                } else {
                    "warm"
                };
                if let Some(port) = port {
                    control(port, "begin")?;
                }
                // duckdb_query materializes the whole result. Value extraction
                // and comparison are outside the clock for both SQL engines.
                let start = Instant::now();
                let result = conn.query(&statement)?;
                let final_ms = start.elapsed().as_secs_f64() * 1_000.0;
                let store = match port {
                    Some(port) => control(port, "end")?,
                    None => "store=local".to_owned(),
                };
                let values = values(result)?;
                let rows = values.len();
                assert!(rows > 0);
                if let Some(expected) = &reference {
                    assert_eq!(&values, expected, "{query} {engine} {state}");
                } else {
                    reference = Some(values);
                }
                println!(
                    "latency {store} query={query} engine={engine} state={state} \
                     iter={iteration} final_ms={final_ms:.3} rows={rows}"
                );
            }
            if matches!(query, "H-TOPK" | "H-MIXED")
                && env::var_os("SCANDAL_BENCH_PHASES").is_some()
            {
                let plan = collect_rows(conn.query(&format!("EXPLAIN ANALYZE {statement}"))?)?
                    .iter()
                    .map(|row| as_string(&row[1]))
                    .collect::<VortexResult<Vec<_>>>()?
                    .join("\n");
                eprintln!("{query} {engine}\n{plan}");
                if query == "H-TOPK" && engine.starts_with("scandal_") {
                    assert!(plan.contains(engine) && plan.contains("Dynamic Filter (event_time)"));
                }
            }
        }
    }
    Ok(())
}
