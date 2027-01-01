#![cfg_attr(
    test,
    allow(
        clippy::tests_outside_test_module,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Alone in its process: it takes the process-wide row counter as the sign that its own scan began.
use std::fs::File;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, SystemTime};

use scandal_duckdb::Database;
use scandal_duckdb_adapter::extension::native_io::NATIVE_IO_STATS as IO;
use tempfile::tempdir;
use vortex_error::VortexResult;

const ROWS: u64 = 200_000;

#[test]
fn next_rechecks_the_local_revision_after_output_starts() -> VortexResult<()> {
    let dir = tempdir()?;
    let path = dir.path().join("changing.parquet");
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    conn.query(&format!(
        "COPY (SELECT i FROM range({ROWS}) t(i)) TO '{}' (ROW_GROUP_SIZE 8192)",
        path.display()
    ))?;
    let file = File::options().write(true).open(&path)?;
    // Ask for rows. An aggregate could run inside the scan and come out as one row at the end.
    let sql = format!("SELECT i FROM scandal_parquet('{}')", path.display());
    // A change that comes after the last row may come after the last check too. Then try again.
    for attempt in 1.. {
        let start = IO.scan_rows.load(Ordering::Relaxed);
        let done = AtomicBool::new(false);
        let (in_time, result) = thread::scope(|scope| {
            let changed = scope.spawn(|| {
                while IO.scan_rows.load(Ordering::Relaxed) == start && !done.load(Ordering::Acquire)
                {
                    thread::yield_now();
                }
                file.set_modified(SystemTime::now() - Duration::from_secs(10 * attempt))
                    .unwrap();
                IO.scan_rows.load(Ordering::Acquire) - start < ROWS
            });
            let result = conn.query(&sql);
            done.store(true, Ordering::Release);
            (changed.join().unwrap(), result)
        });
        if in_time {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("changed since bind")
            );
            break;
        }
    }
    Ok(())
}
