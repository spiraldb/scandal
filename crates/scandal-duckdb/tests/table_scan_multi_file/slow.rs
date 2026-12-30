//! Files that DuckDB reads slowly. Tasks on its async threads read them, or the pipeline tasks where there are none.
use std::sync::atomic::Ordering::{Relaxed, SeqCst};
use std::thread;
use std::time::Instant;

use parquet::file::reader::{FileReader, SerializedFileReader};
use scandal_duckdb_adapter::extension::native_io::NATIVE_IO_STATS as IO;

use super::*;

const ROWS: u64 = 4_000_000;
const PATIENCE: Duration = Duration::from_secs(20);

unsafe extern "C" {
    fn duckdb_interrupt(connection: *mut std::ffi::c_void);
}

struct Slow {
    dir: tempfile::TempDir,
    db: Database,
    server: FileServer,
    table: String,
    groups: Vec<std::ops::Range<usize>>,
}

/// Twenty row groups of one column. Nothing if DuckDB cannot read over HTTP here.
fn slow() -> VortexResult<Option<Slow>> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    if let Err(e) = conn.query("LOAD httpfs") {
        eprintln!("httpfs unavailable: {e}");
        return Ok(None);
    }
    conn.query("SET GLOBAL enable_external_file_cache = false")?;
    let file = dir.path().join("t.parquet");
    // Values that do not compress, so that the groups are far enough apart to be read on their own.
    conn.query(&format!("COPY (SELECT hash(i) AS id FROM range({ROWS}) t(i)) TO '{}' (FORMAT parquet, ROW_GROUP_SIZE 200000, COMPRESSION uncompressed)", file.display()))?;
    let reader = SerializedFileReader::new(File::open(&file)?).map_err(|e| vortex_err!("{e}"))?;
    let groups = reader
        .metadata()
        .row_groups()
        .iter()
        .map(|group| {
            let (start, len) = group.column(0).byte_range();
            start as usize..(start + len) as usize
        })
        .collect();
    let server = FileServer::start(dir.path().to_owned())?;
    let table = format!("scandal_parquet('http://{}/t.parquet')", server.addr);
    Ok(Some(Slow {
        dir,
        db,
        server,
        table,
        groups,
    }))
}

fn until(what: &str, mut is_so: impl FnMut() -> bool) {
    let start = Instant::now();
    while !is_so() {
        assert!(start.elapsed() < PATIENCE, "{what}");
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn slow_files_are_read_by_async_threads_or_by_workers() -> VortexResult<()> {
    let Some(slow) = slow()? else { return Ok(()) };
    let conn = slow.db.connect()?;
    let sql = format!("SELECT count(id), sum(id) FROM {}", slow.table);
    let expected = format!("{:?}", rows(&conn, &sql.replace("scandal_", "read_"))?);
    slow.server.gate.delay_ms.store(100, SeqCst);
    for (threads, tasks) in [(1, 0), (1, 3), (4, 0), (4, 16)] {
        conn.query(&format!("SET threads={threads}"))?;
        conn.query(&format!("SET async_threads={tasks}"))?;
        {
            slow.server.gate.most.store(0, SeqCst);
            IO.peak_readers.store(0, Relaxed);
            let (elsewhere, inline) = (
                IO.reads_elsewhere.load(Relaxed),
                IO.inline_reads.load(Relaxed),
            );
            assert_eq!(format!("{:?}", rows(&conn, &sql)?), expected);
            let most = slow.server.gate.most.load(SeqCst);
            let readers = IO.peak_readers.load(Relaxed);
            let (elsewhere, inline) = (
                IO.reads_elsewhere.load(Relaxed) - elsewhere,
                IO.inline_reads.load(Relaxed) - inline,
            );
            eprintln!(
                "threads={threads} async={tasks} {most} HTTP requests together, {readers} readers, {elsewhere} by tasks, {inline} by workers"
            );
            // httpfs can split a single handle read into concurrent requests.
            let limit = if tasks == 0 { threads } else { tasks };
            assert!((1..=limit).contains(&readers), "{readers}");
            assert!(if tasks == 0 {
                elsewhere == 0 && inline > 0
            } else {
                elsewhere > 0 && readers > 1 && most > 1
            });
        }
    }
    Ok(())
}

#[test]
#[expect(
    clippy::unwrap_in_result,
    reason = "A poisoned test gate invalidates the experiment."
)]
fn a_slow_read_holds_up_nothing_that_has_landed() -> VortexResult<()> {
    let Some(slow) = slow()? else { return Ok(()) };
    let conn = slow.db.connect()?;
    let conn: &ConnectionRef = &conn;
    conn.query("SET threads=2")?;
    conn.query("SET async_threads=8")?;
    // The operator above takes rows as they come, so what the scan has handed over shows in its counter.
    // Distinct objects cannot share a scan read. The first object's
    // entire payload may share the held request, even across row groups.
    let other = FileServer::start(slow.dir.path().to_owned())?;
    let sql = format!(
        "SELECT count(id), sum(hash(id)) FROM scandal_parquet(['http://{}/t.parquet', 'http://{}/t.parquet'])",
        slow.server.addr, other.addr
    );
    {
        let from = IO.scan_rows.load(Relaxed);
        *slow.server.gate.held.lock().unwrap() = slow.groups[3].clone();
        thread::scope(|scope| {
            let query = scope.spawn(|| rows(conn, &sql).map(|rows| rows.len()));
            let start = Instant::now();
            while (IO.scan_rows.load(Relaxed) - from < ROWS
                || slow.server.gate.blocked.load(SeqCst) == 0)
                && start.elapsed() < PATIENCE
            {
                thread::sleep(Duration::from_millis(1))
            }
            let (seen, live) = (
                IO.scan_rows.load(Relaxed) - from,
                slow.server.gate.blocked.load(SeqCst),
            );
            *slow.server.gate.held.lock().unwrap() = 0..0;
            assert_eq!(query.join().unwrap().unwrap(), 1);
            assert!(
                seen >= ROWS && live > 0,
                "{seen} rows while {live} reads were held"
            );
        });
        assert_eq!(IO.scan_rows.load(Relaxed) - from, 2 * ROWS);
    }
    Ok(())
}

#[test]
fn an_interrupted_query_leaves_no_read_behind() -> VortexResult<()> {
    let Some(slow) = slow()? else { return Ok(()) };
    let sql = format!("SELECT count(id), sum(hash(id)) FROM {}", slow.table);
    slow.server.gate.delay_ms.store(50, SeqCst);
    for (threads, tasks) in [(1, 0), (1, 2), (4, 4)] {
        {
            let conn = slow.db.connect()?;
            let conn: &ConnectionRef = &conn;
            conn.query(&format!("SET threads={threads}"))?;
            conn.query(&format!("SET async_threads={tasks}"))?;

            let files = IO.open_files.load(Relaxed);
            let from = slow.server.gets.load(SeqCst);
            let done = AtomicBool::new(false);
            thread::scope(|scope| {
                scope.spawn(|| {
                    until("the query reads", || {
                        slow.server.gets.load(SeqCst) > from + 2 || done.load(SeqCst)
                    });
                    // SAFETY: DuckDB supports it from any thread, and the connection outlives the scope.
                    unsafe { duckdb_interrupt(conn.as_ptr().cast()) };
                });
                let error = conn.query(&sql).map(|_| ()).unwrap_err().to_string();
                done.store(true, SeqCst);
                assert!(error.to_lowercase().contains("interrupt"), "{error}");
            });
            let (live, gets) = (
                slow.server.gate.live.load(SeqCst),
                slow.server.gets.load(SeqCst),
            );
            assert_eq!(live, 0, "{tasks} async threads");
            thread::sleep(Duration::from_millis(150));
            assert_eq!(slow.server.gets.load(SeqCst), gets, "read after its end");
            assert_eq!(IO.open_files.load(Relaxed), files, "a file is still open");
        }
    }
    // The database goes on.
    slow.server.gate.delay_ms.store(0, SeqCst);
    let conn = slow.db.connect()?;
    assert_eq!(rows(&conn, &sql)?.len(), 1);
    Ok(())
}

#[test]
fn an_early_sink_drains_the_async_readers() -> VortexResult<()> {
    let Some(slow) = slow()? else { return Ok(()) };
    let conn = slow.db.connect()?;
    conn.query("SET threads=2")?;
    conn.query("SET async_threads=4")?;
    slow.server.gate.delay_ms.store(10, SeqCst);
    // DuckDB keeps the residual and can abandon the scan with reads outstanding.
    let sql = format!(
        "SELECT id FROM {} WHERE md5(id::VARCHAR) LIKE 'a%' AND random() >= 0 LIMIT 1",
        slow.table
    );
    let before = IO.open_files.load(Relaxed);
    let tasks = IO.reads_elsewhere.load(Relaxed);
    assert_eq!(rows(&conn, &sql)?.len(), 1);
    assert!(IO.reads_elsewhere.load(Relaxed) > tasks);
    assert_eq!(slow.server.gate.live.load(SeqCst), 0);
    assert_eq!(IO.open_files.load(Relaxed), before);
    Ok(())
}

#[test]
fn parked_pipeline_leaves_only_the_read_in_progress_open() -> VortexResult<()> {
    let Some(slow) = slow()? else { return Ok(()) };
    let conn = slow.db.connect()?;
    let conn: &ConnectionRef = &conn;
    conn.query("SET threads=1")?;
    conn.query("SET async_threads=1")?;
    let sql = format!("SELECT sum(hash(id)) FROM {}", slow.table);
    let handles = IO.open_files.load(SeqCst);
    let parks = IO.parked.load(SeqCst);
    thread::scope(|scope| {
        *slow.server.gate.held.lock().expect("gate poisoned") = slow.groups[3].clone();
        let query = scope.spawn(|| rows(conn, &sql).map(|r| r.len()));
        let start = Instant::now();
        while (slow.server.gate.blocked.load(SeqCst) == 0 || IO.parked.load(SeqCst) == parks)
            && !query.is_finished()
            && start.elapsed() < PATIENCE
        {
            thread::yield_now();
        }
        let live = IO.open_files.load(SeqCst);
        let blocked = slow.server.gate.blocked.load(SeqCst);
        *slow.server.gate.held.lock().expect("gate poisoned") = 0..0;
        assert_eq!(
            query.join().expect("query panicked").expect("query failed"),
            1
        );
        assert!(IO.parked.load(SeqCst) > parks && blocked > 0);
        assert_eq!(live, handles + 1);
    });
    assert_eq!(IO.open_files.load(SeqCst), handles);
    Ok(())
}

#[test]
fn listing_footers_overlap_on_duckdb_workers() -> VortexResult<()> {
    let Some(slow) = slow()? else { return Ok(()) };
    let conn = slow.db.connect()?;
    let conn: &ConnectionRef = &conn;
    conn.query("SET async_threads=1")?;
    let other = FileServer::start(slow.dir.path().to_owned())?;
    let sql = format!(
        "EXPLAIN SELECT id FROM scandal_parquet(['http://{}/t.parquet', 'http://{}/t.parquet'])",
        slow.server.addr, other.addr
    );
    let gates = [&slow.server.gate, &other.gate];
    for gate in gates {
        *gate.held.lock().map_err(|_| vortex_err!("gate poisoned"))? = 0..usize::MAX;
    }
    thread::scope(|scope| {
        let query = scope.spawn(|| rows(conn, &sql).map(|_| ()));
        let start = Instant::now();
        let together = || gates.iter().all(|gate| gate.blocked.load(SeqCst) != 0);
        while !together() && !query.is_finished() && start.elapsed() < PATIENCE {
            thread::sleep(Duration::from_millis(1));
        }
        let overlapped = together();
        for gate in gates {
            *gate.held.lock().expect("gate poisoned") = 0..0;
        }
        query.join().expect("bind panicked")?;
        assert!(overlapped, "both GETs must start before either completes");
        Ok(())
    })
}
