//! Compare DuckDB providers on the same November 2023 NYC taxi fixtures as taxi_df.
//!
//! cargo +ohm run --manifest-path crates/scandal-duckdb/Cargo.toml --profile samply --example taxi_duck -- 4 /path/to/mirror selective
//!
//! The mirror contains taxi.parquet and taxi.vortex. Replace the directory with s3
//! to use public HTTPS URLs with an existing DuckDB httpfs extension. Stock Vortex
//! V2 uses its own remote filesystem registry so only runs on local mirrors.
//! Use s3-no-file-cache for a separate control that disables DuckDB's external
//! file cache in every database. Other caches and connections still survive.
//! Run one of selective (default), dense or limit per CSV. Each round rotates
//! the starting engine and reuses connections. Setup includes view binding.
//! DuckDB materializes before returning from query, so first_us measures access
//! to the first result chunk after materialization, including query planning.

use std::env;
use std::fs;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use scandal_duckdb::{
    Connection, Database, ExtractedValue, ScanEngineMode, initialize, set_scan_mode,
};

const SELECTIVE: &str = "
    SELECT COUNT(*), SUM(CAST(floor(tip_amount * 100) AS BIGINT))
    FROM taxi
    WHERE trip_distance >= 5 AND fare_amount BETWEEN 20 AND 100 AND tip_amount > 0
";
const DENSE: &str = "
    SELECT COUNT(*), SUM(CAST(floor(tip_amount * 100) AS BIGINT)) FROM taxi
";
// All matching tips have the same value, so parallel scans may stop in any order.
const LIMIT: &str = "
    SELECT COUNT(*), SUM(CAST(floor(tip_amount * 100) AS BIGINT))
    FROM (SELECT tip_amount FROM taxi WHERE tip_amount = 2 LIMIT 1024) AS matched
";

struct Engine {
    label: &'static str,
    conn: Connection,
    setup: Duration,
}

impl Engine {
    fn open(label: &'static str, reader: &str, path: &str, backend: &str) -> Result<Self> {
        let start = Instant::now();
        let db = Database::open_in_memory()?;
        if reader != "read_parquet" {
            initialize(&db)?;
        }
        let conn = db.connect()?;
        conn.query("SET threads = 8")?;
        conn.query("SET autoinstall_known_extensions = false")?;
        if backend == "s3-no-file-cache" {
            conn.query("SET GLOBAL enable_external_file_cache = false")?;
        }
        if backend != "local" {
            conn.query("LOAD httpfs")
                .context("s3 requires a preinstalled DuckDB httpfs extension")?;
        }
        let path = path.replace('\'', "''");
        conn.query(&format!(
            "CREATE VIEW taxi AS SELECT * FROM {reader}('{path}')"
        ))?;
        Ok(Self {
            label,
            conn,
            setup: start.elapsed(),
        })
    }

    fn query(&self, sql: &str) -> Result<(Duration, Duration, [i64; 2])> {
        let start = Instant::now();
        let result = self.conn.query(sql)?;
        ensure!(
            result.row_count() == 1 && result.column_count() == 2,
            "expected exactly one aggregate row with two columns"
        );
        let mut chunks = result.into_iter();
        let chunk = chunks.next().context("missing aggregate row")?;
        let first = start.elapsed();
        ensure!(chunk.len() == 1, "unexpected aggregate chunk size");
        let read = |column| -> Result<i64> {
            let value = chunk
                .get_vector(column)
                .get_value(0, chunk.len())
                .context("missing aggregate value")?;
            match value.extract() {
                ExtractedValue::BigInt(n) => Ok(n),
                ExtractedValue::HugeInt(n) => Ok(i64::try_from(n)?),
                _ => bail!("expected a non-null integer in column {column}"),
            }
        };
        let values = [read(0)?, read(1)?];
        ensure!(chunks.next().is_none(), "extra aggregate rows");
        Ok((first, start.elapsed(), values))
    }
}

fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let usage = "usage: taxi_duck positive-rounds mirror-directory|s3|s3-no-file-cache [selective|dense|limit]";
    let rounds = args.next().context(usage)?.parse::<usize>()?;
    let source = args.next().context(usage)?;
    let workload = args.next().unwrap_or_else(|| "selective".to_owned());
    let sql = match workload.as_str() {
        "selective" => SELECTIVE,
        "dense" => DENSE,
        "limit" => LIMIT,
        _ => bail!(usage),
    };
    ensure!(rounds > 0 && args.next().is_none(), usage);

    let remote = matches!(source.as_str(), "s3" | "s3-no-file-cache");
    let (backend, parquet, vortex) = if remote {
        let root =
            "https://vortex-public-benchmark-fixtures.s3.us-east-1.amazonaws.com/random-access/v1";
        (
            source.as_str(),
            format!("{root}/random_access/taxi/taxi.parquet"),
            format!("{root}/taxi/taxi.vortex"),
        )
    } else {
        let path = fs::canonicalize(source)?;
        let root = path.to_str().context("mirror path must be UTF-8")?;
        (
            "local",
            format!("{root}/taxi.parquet"),
            format!("{root}/taxi.vortex"),
        )
    };

    // This mode controls read_vortex. The scandal_* functions always use Scandal.
    set_scan_mode(ScanEngineMode::V2);
    let mut engines = Vec::new();
    for (label, reader, path) in [
        ("duckdb-parquet", "read_parquet", &parquet),
        ("scandal-duckdb-parquet", "scandal_parquet", &parquet),
        ("vortex-duckdb-v2", "read_vortex", &vortex),
        ("scandal-duckdb-vortex", "scandal_vortex", &vortex),
    ] {
        if remote && reader == "read_vortex" {
            continue;
        }
        engines.push(Engine::open(label, reader, path, backend).context(label)?);
    }

    println!(
        "backend,workload,round,position,engine,setup_us,first_us,total_us,trips,tip_checksum"
    );
    let mut reference = None;
    for round in 1..=rounds {
        let mut rows = Vec::new();
        for (index, engine) in engines.iter().enumerate() {
            let label = engine.label;
            let (first, total, values) = engine.query(sql).context(label)?;
            let [trips, cents] = values;
            let [expected_trips, expected_cents] = *reference.get_or_insert(values);
            ensure!(
                trips == expected_trips && cents == expected_cents,
                "{label}: ({trips}, {cents}) != duckdb-parquet ({expected_trips}, {expected_cents})"
            );
            rows.push(format!(
                "{backend},{workload},{round},{},{label},{},{},{},{trips},{cents}",
                index + 1,
                engine.setup.as_micros(),
                first.as_micros(),
                total.as_micros(),
            ));
        }
        for row in rows {
            println!("{row}");
        }
        engines.rotate_left(1);
    }
    Ok(())
}
