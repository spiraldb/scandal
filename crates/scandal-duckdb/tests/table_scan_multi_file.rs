//! `scandal_vortex`, `scandal_parquet` and `scandal_duckdb` over several files: each scan is one
//! `Plan::Concat` of lazily opened files, so these compare every format against the same rows
//! in a native DuckDB table, through globs and path lists, with filters and projections.

#![allow(clippy::tests_outside_test_module)]

use std::path::Path;

use scandal_duckdb::{ConnectionRef, Database, ExtractedValue};
use tempfile::tempdir;
use vortex_error::{VortexResult, vortex_err};

/// Rows per file; three files differ in every column so a dropped or repeated file shows.
const ROWS_PER_FILE: i64 = 70_000;
const FILES: i64 = 3;

fn file_rows(file: i64) -> String {
    let start = file * ROWS_PER_FILE;
    format!(
        "SELECT i::BIGINT AS id, (i % 7)::INTEGER AS cat, (i * 0.5)::DOUBLE AS val, \
         CASE WHEN i % 11 = 0 THEN NULL ELSE 'f{file}-' || (i % 101)::VARCHAR END AS s \
         FROM range({start}, {start} + {ROWS_PER_FILE}) t(i)"
    )
}

fn rows(conn: &ConnectionRef, sql: &str) -> VortexResult<Vec<Vec<ExtractedValue>>> {
    let mut out = Vec::new();
    for chunk in conn.query(sql)? {
        let len = chunk.len();
        for row in 0..len {
            out.push(
                (0..chunk.column_count())
                    .map(|col| {
                        chunk
                            .get_vector(col)
                            .get_value(row, len)
                            .map_or(ExtractedValue::Null, |v| v.extract())
                    })
                    .collect(),
            );
        }
    }
    Ok(out)
}

/// Writes the three files of each format under `dir` and the reference table `native`.
fn write_files(conn: &ConnectionRef, dir: &Path) -> VortexResult<()> {
    let all: Vec<String> = (0..FILES).map(file_rows).collect();
    conn.query(&format!(
        "CREATE TABLE native AS {}",
        all.join(" UNION ALL ")
    ))?;
    for (file, select) in all.iter().enumerate() {
        let base = dir.join(format!("part-{file}"));
        let base = base.display();
        conn.query(&format!(
            "COPY ({select}) TO '{base}.parquet' (FORMAT parquet, ROW_GROUP_SIZE 20000)"
        ))?;
        conn.query(&format!(
            "COPY ({select}) TO '{base}.vortex' (FORMAT vortex)"
        ))?;
        conn.query(&format!("ATTACH '{base}.duckdb' AS part{file}"))?;
        conn.query(&format!("CREATE TABLE part{file}.t AS {select}"))?;
        conn.query(&format!("DETACH part{file}"))?;
    }
    Ok(())
}

fn assert_same(conn: &ConnectionRef, source: &str, query: &str) -> VortexResult<()> {
    let expected = rows(conn, &query.replace("{t}", "native"))?;
    let actual = rows(conn, &query.replace("{t}", source))?;
    assert!(!expected.is_empty(), "empty reference for `{query}`");
    assert_eq!(
        format!("{actual:?}"),
        format!("{expected:?}"),
        "{source} differs on `{query}`"
    );
    Ok(())
}

#[test]
fn table_scans_match_native_across_files() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    conn.query("PRAGMA threads=4;")?;
    scandal_duckdb::initialize(&db)?;
    write_files(&conn, dir.path())?;

    let d = dir.path().display();
    let list = |ext: &str| {
        let paths: Vec<String> = (0..FILES)
            .map(|f| format!("'{d}/part-{f}.{ext}'"))
            .collect();
        format!("[{}]", paths.join(", "))
    };
    let sources = [
        format!("scandal_vortex('{d}/*.vortex')"),
        format!("vortex_table_scan({})", list("vortex")),
        format!("scandal_parquet('{d}/*.parquet')"),
        format!("scandal_parquet({})", list("parquet")),
        format!("scandal_duckdb('{d}/*.duckdb', 't')"),
        format!("scandal_duckdb({}, 't')", list("duckdb")),
    ];
    let queries = [
        "SELECT COUNT(*) FROM {t}",
        "SELECT COUNT(*), SUM(val), MIN(id), MAX(id), COUNT(s) FROM {t} WHERE cat = 3 AND id % 5 <> 0",
        "SELECT cat, COUNT(*), SUM(id) FROM {t} WHERE s LIKE 'f2-%' OR id < 100 GROUP BY cat ORDER BY cat",
        "SELECT s, id FROM {t} WHERE id BETWEEN 69990 AND 70010 ORDER BY id",
        "SELECT COUNT(*) FROM (SELECT * FROM {t} LIMIT 1234)",
    ];
    for source in &sources {
        for query in queries {
            assert_same(&conn, source, query)?;
        }
    }
    Ok(())
}

#[test]
fn table_scan_rejects_mismatched_schema_in_a_later_file() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let d = dir.path().display();
    conn.query(&format!("COPY ({}) TO '{d}/a.parquet'", file_rows(0)))?;
    conn.query(&format!(
        "COPY (SELECT 1::INTEGER AS other) TO '{d}/b.parquet'"
    ))?;

    // Bind reads only the first file, so the second file's schema surfaces when it is opened.
    let err = conn
        .query(&format!(
            "SELECT COUNT(*) FROM scandal_parquet('{d}/*.parquet')"
        ))
        .err()
        .ok_or_else(|| vortex_err!("a mismatched later file must fail the scan"))?;
    assert!(
        err.to_string().contains("does not match the table schema"),
        "unexpected error: {err}"
    );
    Ok(())
}
