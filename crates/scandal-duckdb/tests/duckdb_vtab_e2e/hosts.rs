//! The same SQL and files as the DataFusion --only hosts benchmark.

use std::env;
use std::path::PathBuf;
use std::time::Instant;

use scandal_duckdb::{Database, ScanEngineMode};
use vortex_error::{VortexResult, vortex_err};

use super::{as_i64, as_string, collect_rows};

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
    for line in include_str!("../../../../scripts/evidence_hosts.tsv").lines() {
        let (query, sql) = line
            .split_once('\t')
            .ok_or_else(|| vortex_err!("invalid host query"))?;
        let mut reference = None;
        for (engine, ext) in engines {
            let path = fixture.join(ext).join(format!("hits.{ext}"));
            let path = path.to_string_lossy().replace('\'', "''");
            let db = Database::open_in_memory()?;
            scandal_duckdb::initialize(&db)?;
            let conn = db.connect()?;
            conn.query(&format!("SET threads={threads}"))?;
            conn.query(&format!(
                "CREATE VIEW hits AS SELECT * FROM {engine}('{path}')"
            ))?;
            for (iteration, state) in ["fresh-session", "warm"].into_iter().enumerate() {
                // duckdb_query materializes the whole result. Value extraction
                // and comparison are outside the clock for both SQL engines.
                let start = Instant::now();
                let result = conn.query(sql)?;
                let final_ms = start.elapsed().as_secs_f64() * 1_000.0;
                let values = collect_rows(result)?
                    .iter()
                    .map(|row| row.iter().map(as_i64).collect::<VortexResult<Vec<_>>>())
                    .collect::<VortexResult<Vec<_>>>()?;
                let rows = values.len();
                assert!(rows > 0);
                if let Some(expected) = &reference {
                    assert_eq!(&values, expected, "{query} {engine} {state}");
                } else {
                    reference = Some(values);
                }
                println!(
                    "latency store=local query={query} engine={engine} state={state} \
                     iter={iteration} final_ms={final_ms:.3} rows={rows}"
                );
            }
            if query == "H-TOPK" && env::var_os("SCANDAL_BENCH_PHASES").is_some() {
                let plan = collect_rows(conn.query(&format!("EXPLAIN ANALYZE {sql}"))?)?
                    .iter()
                    .map(|row| as_string(&row[1]))
                    .collect::<VortexResult<Vec<_>>>()?
                    .join("\n");
                eprintln!("{query} {engine}\n{plan}");
                if engine.starts_with("scandal_") {
                    assert!(plan.contains(engine) && plan.contains("Dynamic Filter (event_time)"));
                }
            }
        }
    }
    Ok(())
}
