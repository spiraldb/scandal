//! DuckDB control for the matched aggregate study. Run after scan_study creates the files.
use std::env;
use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, bail, ensure};
use scandal_duckdb::{Database, DatabaseExt, ExtractedValue, ScanEngineMode, set_scan_mode};

fn main() -> Result<()> {
    set_scan_mode(ScanEngineMode::V1);
    let dir = PathBuf::from(
        env::args_os()
            .nth(1)
            .context("expected fixture directory")?,
    );
    let expected: i64 = (0..524_288).map(|i| i % 10007).sum();
    println!("format,reader,round,elapsed_us,sum");
    for format in ["parquet", "vortex"] {
        let path = dir.join(format!("clustered.{format}")).canonicalize()?;
        let mut engines = Vec::new();
        for reader in ["native", "scandal", "pushdown"] {
            let db = Database::open_in_memory()?;
            db.register_table_functions()?;
            if reader != "scandal" {
                db.register_optimizer_extension()?;
            }
            let conn = db.connect()?;
            conn.query("SET threads = 4")?;
            let prefix = if reader == "native" {
                "read"
            } else {
                "scandal"
            };
            let sql = format!(
                "SELECT SUM(payload) FROM {prefix}_{format}('{}')",
                path.to_string_lossy().replace('\'', "''")
            );
            let mut plan = String::new();
            for chunk in conn.query(&format!("EXPLAIN (FORMAT JSON) {sql}"))? {
                for i in 0..chunk.len() {
                    let cell = chunk
                        .get_vector(1)
                        .get_value(i, chunk.len())
                        .context("missing plan")?;
                    let ExtractedValue::Varchar(text) = cell.extract() else {
                        bail!("expected JSON plan")
                    };
                    plan.push_str(text.as_str());
                }
            }
            ensure!(!plan.is_empty(), "empty plan");
            if reader != "native" {
                ensure!(
                    plan.contains("UNGROUPED_AGGREGATE") == (reader == "scandal"),
                    "unexpected {reader} plan: {plan}"
                );
            }
            eprintln!("{format} {reader} {plan}");
            engines.push((reader, db, conn, sql));
        }
        // Discard round zero. Rotate the first reader for each measured round.
        for round in 0..=9 {
            for (reader, _, conn, sql) in &engines {
                let start = Instant::now();
                let result = conn.query(sql)?;
                let elapsed = start.elapsed().as_micros();
                let mut output = Vec::new();
                for chunk in result {
                    for i in 0..chunk.len() {
                        let cell = chunk
                            .get_vector(0)
                            .get_value(i, chunk.len())
                            .context("missing sum")?;
                        output.push(match cell.extract() {
                            ExtractedValue::HugeInt(v) => i64::try_from(v)?,
                            ExtractedValue::BigInt(v) => v,
                            _ => bail!("expected integer sum"),
                        });
                    }
                }
                ensure!(output == [expected], "wrong {reader} sum");
                println!("{format},{reader},{round},{elapsed},{expected}");
            }
            engines.rotate_left(1);
        }
    }
    Ok(())
}
