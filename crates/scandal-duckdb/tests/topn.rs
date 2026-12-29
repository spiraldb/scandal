#![cfg_attr(
    test,
    allow(
        clippy::tests_outside_test_module,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Isolate the process-wide file counters from other scans.
use std::sync::atomic::Ordering::Relaxed;

use scandal_duckdb::{Database, ExtractedValue};
use scandal_duckdb_adapter::extension::native_io::NATIVE_IO_STATS as IO;
use tempfile::tempdir;
use vortex_error::VortexResult;

#[test]
fn topn_reuses_planner_zones_after_the_first_batch() -> VortexResult<()> {
    let dir = tempdir()?;
    let file = dir.path().join("ordered.parquet");
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    let path = file.display();
    conn.query(&format!(
        "COPY (SELECT i AS id, i % 7 AS category FROM range(1048576) t(i)) \
         TO '{path}' (FORMAT parquet, COMPRESSION uncompressed, ROW_GROUP_SIZE 32768)"
    ))?;

    let scan = |order: &str| -> VortexResult<Vec<i64>> {
        let result = conn.query(&format!(
            "SELECT id FROM scandal_parquet('{path}') WHERE category <> 0 ORDER BY {order}"
        ))?;
        let mut ids = vec![];
        for chunk in result {
            for row in 0..chunk.len() {
                let value = chunk.get_vector(0).get_value(row, chunk.len()).unwrap();
                let ExtractedValue::BigInt(id) = value.extract() else {
                    panic!("expected BIGINT")
                };
                ids.push(id);
            }
        }
        Ok(ids)
    };
    let before = IO.file_bytes.load(Relaxed);
    let rows = IO.scan_rows.load(Relaxed);
    let ids = scan("id, category LIMIT 10")?;
    assert_eq!(IO.scan_rows.load(Relaxed) - rows, 10);
    let bytes = IO.file_bytes.load(Relaxed) - before;
    assert_eq!(ids, [1, 2, 3, 4, 5, 6, 8, 9, 10, 11]);
    // Allow the footer and several groups of lookahead (256 KiB each).
    assert!(
        bytes < 2 * 1024 * 1024,
        "read {bytes} bytes across 32 ordered groups"
    );

    // An offset needs the full heap before its bound is usable. The
    // first survivors already fill it on this ascending file.
    let before = IO.scan_rows.load(Relaxed);
    assert_eq!(scan("id LIMIT 3 OFFSET 7")?, [9, 10, 11]);
    assert_eq!(IO.scan_rows.load(Relaxed) - before, 10);
    let before = IO.scan_rows.load(Relaxed);
    assert_eq!(scan("id > 12, id DESC LIMIT 3 OFFSET 1")?, [11, 10, 9]);
    assert_eq!(IO.scan_rows.load(Relaxed) - before, 4);
    // An expression the host must finish leaves ties to the host.
    let before = IO.scan_rows.load(Relaxed);
    let ids = scan("category DESC, id % 10000000 LIMIT 3 OFFSET 1")?;
    assert_eq!(ids, [13, 20, 27]);
    assert_eq!(IO.scan_rows.load(Relaxed) - before, 1048576 / 7);
    let before = IO.scan_rows.load(Relaxed);
    assert_eq!(scan("id DESC LIMIT 1025")?.len(), 1025);
    assert_eq!(IO.scan_rows.load(Relaxed) - before, 1025);
    Ok(())
}
