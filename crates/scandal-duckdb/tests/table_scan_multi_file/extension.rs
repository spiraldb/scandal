//! Run alone with --test-threads=1 for process-wide FileHandle counters.
#[cfg(unix)]
use scandal_duckdb_adapter::extension::native_io::AFTER_TABLE_OPEN;
use std::ffi::c_void;
use std::io::{Seek, SeekFrom};
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::thread;

use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use scandal_duckdb_adapter::extension::native_io::{BEFORE_SCAN, NATIVE_IO_STATS as IO};

use scandal::format::{Argument, FileFormat, Formats, OptionSpec};
use scandal::plan::{Cell, Plan, Span};
use vortex_session::VortexSession;

use super::*;
use ExtractedValue::{BigInt, Double, HugeInt, Integer, Null, Varchar};

fn check_rows(expected: &[Vec<ExtractedValue>], actual: &[Vec<ExtractedValue>], sql: &str) {
    assert_eq!(expected.len(), actual.len(), "{sql}");
    for (want, got) in expected.iter().zip(actual) {
        assert_eq!(want.len(), got.len(), "{sql}");
        for pair in want.iter().zip(got) {
            let equal = match pair {
                (Null, Null) => true,
                (Integer(x), Integer(y)) => x == y,
                (BigInt(x), BigInt(y)) => x == y,
                (HugeInt(x), HugeInt(y)) => x == y,
                (Double(x), Double(y)) => x.to_bits() == y.to_bits(),
                (Varchar(x), Varchar(y)) => x == y,
                _ => false,
            };
            assert!(equal, "{sql}: {want:?} vs {got:?}");
        }
    }
}

fn counters() -> [u64; 7] {
    [
        &IO.file_reads,
        &IO.file_bytes,
        &IO.reads_elsewhere,
        &IO.parked,
        &IO.scan_advice,
        &IO.scan_migrations,
        &IO.scan_rows,
    ]
    .map(|counter| counter.load(Ordering::Relaxed))
}

#[expect(
    clippy::use_debug,
    reason = "The comparison harness uses the exact debug representation as an answer key."
)]
fn compare(db: &Database, format: &str, args: &str, native: &str) -> VortexResult<()> {
    let source = &format!("scandal_{format}({args})");
    for (case, sql) in [
        (
            "project",
            "SELECT s, id FROM @ WHERE cat=3 AND id<200 ORDER BY id",
        ),
        (
            "nulls",
            "SELECT id, s FROM @ WHERE s IS NULL OR cat=4 ORDER BY id",
        ),
        ("empty", "SELECT id FROM @ WHERE id<0"),
        ("count", "SELECT count(*) FROM @"),
        ("filtered count", "SELECT count(*) FROM @ WHERE cat=3"),
        (
            "empty measures",
            "SELECT count(*), min(id), sum(cat) FROM @ WHERE id<0",
        ),
        ("limit", "SELECT cat FROM @ WHERE cat=2 LIMIT 37 OFFSET 13"),
        ("top", "SELECT id, s FROM @ ORDER BY id LIMIT 11"),
        (
            "join",
            "SELECT id, s FROM @ JOIN range(100,300) keys(i) ON id=i ORDER BY id",
        ),
        // A candidate projection can span multiple DuckDB vectors and a short tail.
        (
            "wide join",
            "SELECT id, s FROM @ JOIN range(100,10003) keys(i) ON id=i ORDER BY id",
        ),
        ("full", "SELECT sum(id), count(s), sum(cat) FROM @"),
    ] {
        let conn = db.connect()?;
        let expected = rows(&conn, &sql.replace('@', native))?;
        let before = counters();
        let actual = rows(&conn, &sql.replace('@', source))?;
        let mut delta = counters();
        for (count, start) in delta.iter_mut().zip(before) {
            *count -= start;
        }
        eprintln!("{case} {source} {} {delta:?}", actual.len());
        if case == "top" && format == "parquet" {
            assert_eq!((delta[4], delta[6]), (0, 11));
        }
        if matches!(case, "join" | "wide join") && format == "parquet" {
            assert!(delta[4] > 0, "missing {case} advice for {source}");
        }
        check_rows(&expected, &actual, &sql.replace('@', source));
    }
    Ok(())
}

#[test]
fn next_matches_duckdb() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    write_files(&conn, dir.path())?;
    let base = dir.path().join("part-0");
    let base = base.display();
    conn.query(&format!("ATTACH '{base}.duckdb' AS original (READ_ONLY)"))?;
    for threads in [1, 4] {
        conn.query(&format!("SET threads={threads}"))?;
        eprintln!(
            "threads={threads} [reads, bytes, async reads, parked, advice, moves, engine rows]"
        );
        for format in ["parquet", "vortex"] {
            let args = format!("'{base}.{format}'");
            compare(&db, format, &args, "original.t")?;
        }
        compare(
            &db,
            "duckdb",
            &format!("'{base}.duckdb', 't'"),
            "original.t",
        )?;
    }
    // Only whole-file bounds let DuckDB discard this join before scanning.
    for format in ["parquet", "vortex", "duckdb"] {
        let arg = if format == "duckdb" { ", 't'" } else { "" };
        let source = |part| {
            format!(
                "scandal_{format}('{}/part-{part}.{format}'{arg})",
                dir.path().display()
            )
        };
        let sql = format!(
            "EXPLAIN SELECT l.id FROM {} l JOIN {} r USING (id)",
            source(0),
            source(1)
        );
        let plan = rows(&conn, &sql)?;
        assert!(
            format!("{plan:?}").contains("Empty Result"),
            "{format}: {plan:?}"
        );
    }
    let limit =
        format!("EXPLAIN SELECT s FROM scandal_parquet('{base}.parquet') WHERE cat=2 LIMIT 42");
    assert!(format!("{:?}", rows(&conn, &limit)?).contains("Scan Limit"));
    Ok(())
}

#[test]
fn next_returns_blocked_for_http() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=4")?;
    if let Err(e) = conn.query("LOAD httpfs") {
        eprintln!("httpfs unavailable: {e}");
        return Ok(());
    }
    write_files(&conn, dir.path())?;
    let server = FileServer::start(dir.path().to_owned())?;
    let url = format!("'http://{}/part-0.parquet'", server.addr);
    let before = counters();
    let sql = "SELECT id, s FROM @ WHERE cat=4 ORDER BY id";
    let result = rows(&conn, &sql.replace('@', &format!("scandal_parquet({url})")))?;
    let after = counters();
    // Reads leave the step as DuckDB tasks, or a device does them while the worker parks.
    assert!(after[2] > before[2] || after[3] > before[3]);
    eprintln!(
        "HTTP async reads {}, parked {}, moved {}",
        after[2] - before[2],
        after[3] - before[3],
        after[5] - before[5]
    );
    let query = sql.replace('@', &format!("read_parquet({url})"));
    check_rows(&rows(&conn, &query)?, &result, &query);
    Ok(())
}

#[repr(C)]
struct QueryProgress {
    percentage: f64,
    rows_processed: u64,
    total_rows_to_process: u64,
}

unsafe extern "C" {
    fn duckdb_query_progress(connection: *mut c_void) -> QueryProgress;
    fn duckdb_interrupt(connection: *mut c_void);
}

fn interrupt(conn: &ConnectionRef, sql: &str) {
    let done = AtomicBool::new(false);
    let start = IO.file_reads.load(Ordering::Relaxed);
    thread::scope(|scope| {
        scope.spawn(|| {
            // Wait for physical work in the adapter. The native Parquet
            // reader does not pass through this counter.
            while !sql.contains("read_parquet") && IO.file_reads.load(Ordering::Relaxed) < start + 2
            {
                if done.load(Ordering::Acquire) {
                    return;
                }
                thread::sleep(Duration::from_millis(1));
            }
            while !done.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(1));
                // SAFETY: DuckDB supports interrupt on a second thread. The
                // borrowed connection lives until the scoped thread exits.
                unsafe { duckdb_interrupt(conn.as_ptr().cast()) };
            }
        });
        let result = conn.query(sql);
        done.store(true, Ordering::Release);
        let error = result.unwrap_err().to_string();
        assert!(error.to_lowercase().contains("interrupt"), "{sql}: {error}");
    });
}

#[test]
fn next_interrupt_and_bad_middle_page() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    let file = dir.path().join("test.parquet");
    conn.query(&format!(
        "COPY (SELECT i AS id FROM range(500000) t(i)) TO '{}' (FORMAT parquet, ROW_GROUP_SIZE 20000)",
        file.display()
    ))?;
    let sources =
        ["read_parquet", "scandal_parquet"].map(|name| format!("{name}('{}')", file.display()));
    let handles = IO.open_files.load(Ordering::Relaxed);
    for source in &sources {
        interrupt(
            &conn,
            &format!(
                "EXPLAIN ANALYZE SELECT sum(hash(id+i)) FROM {source} CROSS JOIN range(1000) t(i)"
            ),
        );
        if source.starts_with("scandal_") {
            assert_eq!(IO.open_files.load(Ordering::Relaxed), handles);
            let result = conn.query(&format!("SELECT id FROM {source} LIMIT 1"))?;
            assert_eq!(result.row_count(), 1);
            assert_eq!(IO.open_files.load(Ordering::Relaxed), handles);
        }
        assert_eq!(
            conn.query(&format!("SELECT id FROM {source} WHERE id=7"))?
                .row_count(),
            1
        );
    }

    // Keep the footer and first groups readable. Destroy the page header halfway through.
    let broken = dir.path().join("broken.parquet");
    std::fs::copy(&file, &broken)?;
    let offset = {
        let reader =
            SerializedFileReader::new(File::open(&broken)?).map_err(|e| vortex_err!("{e}"))?;
        reader
            .metadata()
            .row_group(reader.num_row_groups() / 2)
            .column(0)
            .data_page_offset()
    };
    let mut out = File::options().write(true).open(&broken)?;
    out.seek(SeekFrom::Start(offset as u64))?;
    out.write_all(&[0; 64])?;
    drop(out);
    for source in sources {
        let bad = source.replace("test.parquet", "broken.parquet");
        let before = counters();
        let error = conn.query(&format!("SELECT id FROM {bad}")).unwrap_err();
        if bad.starts_with("scandal_") {
            assert_eq!(IO.open_files.load(Ordering::Relaxed), handles);
            assert!(
                counters()[6] > before[6],
                "failure before first output: {error}"
            );
        }
        eprintln!("{bad}: {error}");
        assert_eq!(
            conn.query(&format!("SELECT id FROM {source}"))?.row_count(),
            500000
        );
    }
    Ok(())
}

#[test]
fn next_rebinds_and_refuses_uncheckpointed_commits() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let file = dir.path().join("snapshot.duckdb");
    for id in [1, 2] {
        let replacement = dir.path().join(format!("{id}.duckdb"));
        conn.query(&format!("ATTACH '{}' AS source_db", replacement.display()))?;
        conn.query(&format!("CREATE TABLE source_db.t AS SELECT {id} AS id"))?;
        conn.query(&format!(
            "CREATE TABLE source_db.u AS SELECT {id} + 1 AS id"
        ))?;
        conn.query("DETACH source_db")?;
        std::fs::rename(replacement, &file)?;
        if id == 1 {
            conn.query(&format!(
                "PREPARE snapshot AS SELECT id FROM scandal_duckdb('{}', 't')",
                file.display()
            ))?;
        }
        check_rows(
            &[vec![Integer(id)]],
            &rows(&conn, "EXECUTE snapshot")?,
            "prepared snapshot",
        );
    }
    // Both listing ends are sampled. Union reads every schema at bind.
    conn.query("SET threads=2")?;
    let base = dir.path().display();
    for part in ["a", "b", "c"] {
        std::fs::copy(&file, dir.path().join(format!("p-{part}.duckdb")))?;
    }
    let list = |table: &str, union: bool| {
        format!(
            "SELECT sum(id) FROM scandal_duckdb('{base}/p-*.duckdb', '{table}', union_by_name={union})"
        )
    };
    for (table, union, sum) in [("t", false, 6), ("u", true, 9)] {
        let sql = list(table, union);
        check_rows(&[vec![HugeInt(sum)]], &rows(&conn, &sql)?, &sql);
    }
    std::fs::write(dir.path().join("p-b.duckdb.wal"), [1_u8])?;
    for union in [false, true] {
        let error = conn.query(&list("u", union)).unwrap_err();
        assert!(error.to_string().contains("CHECKPOINT"), "{error}");
    }
    let revision = format!("SELECT * FROM scandal_revision_duckdb('{base}/p-*.duckdb', 't')");
    let error = conn.query(&revision).unwrap_err();
    assert!(error.to_string().contains("CHECKPOINT"), "{error}");
    // A log appearing after PREPARE invalidates the file-only answer.
    std::fs::write(file.with_extension("duckdb.wal"), [1_u8])?;
    let error = conn.query("EXECUTE snapshot").unwrap_err().to_string();
    assert!(error.contains("CHECKPOINT"), "{error}");
    Ok(())
}

#[test]
fn next_computed_and_unnested_slots_match_native() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let path = dir.path().join("lists.parquet");
    let path = path.display();
    conn.query(&format!(
        "COPY (SELECT *, id > 2 AS flag FROM (VALUES (1, 'a repeated out of line value', [1,2,NULL]), (2, NULL, []),
        (3,'x',NULL), (4,'a repeated out of line value',[2,5,6])) t(id,s,xs)) TO '{path}' (FORMAT parquet)"
    ))?;
    let slice = |source: &str| {
        rows(
            &conn,
            &format!(
                "SELECT id, s, xs::VARCHAR FROM (SELECT id,s,xs FROM {source}('{path}') WHERE id BETWEEN 3 AND 4 OFFSET 0) ORDER BY id"
            ),
        )
    };
    check_rows(&slice("read_parquet")?, &slice("scandal_parquet")?, "slice");
    for (query, marker) in [
        (
            "SELECT count(*), min(id), max(id), sum(id) FROM @",
            ["Aggregations", "sum"],
        ),
        (
            "SELECT sum(flag), count(s), avg(id) FROM @",
            ["Aggregations", "sum"],
        ),
        (
            "SELECT s, count(*), sum(id) FROM @ GROUP BY s ORDER BY s",
            ["Grouped Keys", "Grouped Measures"],
        ),
        (
            "SELECT id, s, count(*) FROM @ WHERE id > 1 GROUP BY id, s ORDER BY id, s LIMIT 2",
            ["Grouped Keys", "Grouped Measures"],
        ),
        (
            "SELECT strlen(s), id FROM @ ORDER BY 2",
            ["SELECT projections", "byte_length"],
        ),
        (
            "SELECT id,x FROM (SELECT id,unnest(xs) x FROM @) WHERE x > 1 AND x > id ORDER BY id,x",
            ["Unnest: xs", "Unnest Element Filters"],
        ),
        (
            "SELECT id::BIGINT FROM @ ORDER BY 1",
            ["SELECT projections", "id: cast"],
        ),
    ] {
        let native = query.replace('@', &format!("read_parquet('{path}')"));
        let next = query.replace('@', &format!("scandal_parquet('{path}')"));
        let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {next}"))?);
        for text in marker {
            assert!(plan.contains(text), "{plan}");
        }
        check_rows(&rows(&conn, &native)?, &rows(&conn, &next)?, query);
    }
    conn.query(&format!(
        "CREATE VIEW v AS SELECT xs AS entries, id FROM scandal_parquet('{path}')"
    ))?;
    for (sql, push) in [
        (
            "SELECT id,x FROM (SELECT id,unnest(entries) x FROM @) WHERE x>1 ORDER BY id,x",
            true,
        ),
        (
            "SELECT id,x,length(entries) FROM (SELECT *,unnest(entries) x FROM @) ORDER BY id,x",
            false,
        ),
    ] {
        let native = sql.replace(
            '@',
            &format!("(SELECT xs AS entries, id FROM read_parquet('{path}'))"),
        );
        let next = sql.replace('@', "v");
        let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {next}"))?);
        assert_eq!(plan.contains("Unnest: xs"), push, "{plan}");
        check_rows(&rows(&conn, &native)?, &rows(&conn, &next)?, sql);
    }
    Ok(())
}

#[test]
fn row_fetch_joins_positions_across_snapshots() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=4")?;
    write_files(&conn, dir.path())?;
    // The same offsets win in all three files, in reverse file order.
    let query = format!(
        "SELECT * FROM {{t}} WHERE cat >= 0 ORDER BY id % {ROWS_PER_FILE}, id DESC LIMIT 10"
    );
    for format in ["parquet", "vortex", "duckdb"] {
        let arg = if format == "duckdb" { ", 't'" } else { "" };
        let source = format!(
            "scandal_{format}('{}/part-*.{format}'{arg})",
            dir.path().display()
        );
        assert_same(&conn, &source, &query)?;
        let plan = rows(&conn, &format!("EXPLAIN {}", query.replace("{t}", &source)))?;
        assert!(format!("{plan:?}").contains("Join Type: SEMI"), "{plan:?}");
    }
    Ok(())
}

#[test]
fn next_typed_partials() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let path = dir.path().join("typed.parquet");
    let path = path.display();
    conn.query(&format!(
        "COPY (SELECT k, p::DECIMAL(15,2) p, d::DECIMAL(15,2) d, t::TIMESTAMP t, s
        FROM (VALUES (0,10.23,0.02,'1969-12-31 23:59:59.999999','x'),
                     (0,-4.00,NULL,'1970-01-01 00:01:00','y'),
                     (1,NULL,NULL,NULL,'z')) v(k,p,d,t,s)) TO '{path}' (FORMAT parquet)"
    ))?;
    let mut missing = vec![];
    for (query, marker) in [
        ("SELECT sum(p*d) FROM @", "Aggregations"),
        (
            "SELECT k, sum(p) FROM @ GROUP BY k ORDER BY k",
            "Grouped Measures",
        ),
        (
            "SELECT k, sum(p*(1-d)) FROM @ GROUP BY k ORDER BY k",
            "Grouped Measures",
        ),
        (
            "SELECT k, sum(p), sum(p*(1-d)), sum(p*(1-d)*(1+d)), avg(p), avg(d), count(*) FROM @ GROUP BY k ORDER BY k",
            "Grouped Measures",
        ),
        (
            "SELECT minute(t), count(*) FROM @ GROUP BY 1 ORDER BY 1",
            "Grouped Keys",
        ),
        (
            "SELECT date_trunc('minute',t), count(*) FROM @ GROUP BY 1 ORDER BY 1",
            "Grouped Keys",
        ),
        (
            "SELECT CASE WHEN k=0 AND k<2 THEN s ELSE '' END, count(*) FROM @ GROUP BY 1 ORDER BY 1",
            "Grouped Keys",
        ),
    ] {
        let native = query.replace('@', &format!("read_parquet('{path}')"));
        let next = query.replace('@', &format!("scandal_parquet('{path}')"));
        let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {next}"))?);
        if !plan.contains(marker) {
            missing.push(query);
        }
        let result = |sql: &str| rows(&conn, &format!("SELECT COLUMNS(*)::VARCHAR FROM ({sql})"));
        check_rows(&result(&native)?, &result(&next)?, query);
    }
    assert!(missing.is_empty(), "{missing:?}");
    Ok(())
}

#[test]
fn snapshots_outlive_handle_eviction() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=4")?;
    let base = dir.path().display();
    conn.query(&format!(
        "COPY (SELECT 7 AS id) TO '{base}/seed.parquet' (FORMAT parquet)"
    ))?;
    for i in 0..3000 {
        std::fs::hard_link(
            dir.path().join("seed.parquet"),
            dir.path().join(format!("{i}.parquet")),
        )?;
    }
    let check = |prefix: &str| -> VortexResult<()> {
        let paths = (0..3000)
            .map(|i| format!("'{prefix}/{i}.parquet'"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("SELECT sum(id) FROM scandal_parquet([{paths}])");
        check_rows(&[vec![HugeInt(21000)]], &rows(&conn, &sql)?, prefix);
        Ok(())
    };
    let before = IO.open_files.load(Ordering::Relaxed);
    IO.peak_open_files.store(before, Ordering::Relaxed);
    check(&base.to_string())?;
    let peak = IO.peak_open_files.load(Ordering::Relaxed) - before;
    assert!(peak <= 4, "four workers held {peak} local files");
    if let Err(e) = conn.query("LOAD httpfs") {
        eprintln!("httpfs unavailable: {e}");
        return Ok(());
    }
    conn.query("SET GLOBAL enable_external_file_cache=false")?;
    let server = FileServer::start(dir.path().to_owned())?;
    check(&format!("http://{}", server.addr))
}

#[test]
fn bind_opens_only_the_listing_ends() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let base = dir.path().display();
    conn.query(&format!(
        "COPY (SELECT 7 AS id) TO '{base}/seed.parquet' (FORMAT parquet)"
    ))?;
    for i in 0..9999 {
        std::fs::hard_link(
            dir.path().join("seed.parquet"),
            dir.path().join(format!("{i}.parquet")),
        )?;
    }
    let sql = format!("EXPLAIN SELECT id FROM scandal_parquet('{base}/*.parquet')");
    eprintln!("native bind begins");
    conn.query(&sql.replace("scandal_parquet", "read_parquet"))?;
    eprintln!("next bind begins");
    let reads = IO.file_reads.load(Ordering::Relaxed);
    let before = IO.open_files.load(Ordering::Relaxed);
    IO.peak_open_files.store(before, Ordering::Relaxed);
    let start = std::time::Instant::now();
    let result = conn.query(&sql);
    let peak = IO.peak_open_files.load(Ordering::Relaxed) - before;
    eprintln!(
        "10,000 paths, EXPLAIN {} ms, peak {peak} handles",
        start.elapsed().as_millis()
    );
    result?;
    assert!((1..=2).contains(&peak), "{peak} open files");
    assert_eq!(IO.file_reads.load(Ordering::Relaxed) - reads, 2);
    Ok(())
}

#[test]
fn merge_partial_filters_distinct_and_empty_groups() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=2")?;
    let path = dir.path().join("measures.parquet");
    let path = path.display();
    conn.query(&format!(
        "COPY (SELECT (i%3)::INT k, i%5=0 keep, (i%11)::INT d,
         CASE WHEN i%3<>0 THEN i::INT END x, (i-5)::DECIMAL(12,3) p,
         (i%8/2)::DOUBLE f, (i*100000000000000)::BIGINT y,
         CASE WHEN i=1 THEN 'NaN'::DOUBLE WHEN i=2 THEN 'Infinity'::DOUBLE ELSE 1 END z
         FROM range(50000) t(i))
         TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE 2048)"
    ))?;
    for query in [
        "SELECT k, avg(x), avg(y), avg(p), avg(f), sum(y), sum(x), sum(f), count(x) FROM @ GROUP BY k ORDER BY k",
        "SELECT k, avg(x) FILTER (WHERE keep), count(*) FILTER (WHERE keep), count(DISTINCT d), sum(x) FROM @ GROUP BY k ORDER BY k",
        "SELECT k, avg(z), count(DISTINCT d) FILTER (WHERE keep), count(*) FROM @ GROUP BY k ORDER BY k",
        "SELECT k, avg(x), count(CASE WHEN x>20000 THEN d END), sum(x) FILTER (WHERE x>20000),
         sum(CASE WHEN x>20000 THEN x ELSE 0 END), sum(CASE WHEN k=0 THEN x ELSE 0 END)
         FROM @ GROUP BY k ORDER BY k",
        "SELECT count(*) FILTER (WHERE d>5), sum(y) FILTER (WHERE d<=5),
         sum(CASE WHEN keep THEN CAST(d AS BIGINT) ELSE 0 END) FROM @",
        "SELECT avg(p), count(*), sum(x) FROM @",
        // DuckDB drops DISTINCT from min and max while it simplifies.
        "SELECT min(DISTINCT d), avg(f), avg(x), count(*), sum(x) FROM @",
        "SELECT max(DISTINCT d), count(DISTINCT k), avg(f), count(*) FROM @",
        "SELECT k, min(DISTINCT d), avg(f), count(*) FROM @ GROUP BY k ORDER BY k",
        "SELECT count(*) FILTER (WHERE keep), avg(x) FILTER (WHERE keep), count(DISTINCT d) FROM @ WHERE k=4",
    ] {
        let native = query.replace('@', &format!("read_parquet('{path}')"));
        let next = query.replace('@', &format!("scandal_parquet('{path}')"));
        let result = |sql: &str| rows(&conn, &format!("SELECT COLUMNS(*)::VARCHAR FROM ({sql})"));
        check_rows(&result(&native)?, &result(&next)?, query);
        if !query.contains("k=4") {
            let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {next}"))?);
            // DuckDB can expand a scalar decimal AVG to a SUM and a COUNT
            // before the extension sees the logical aggregate.
            let scalar = !query.contains("GROUP BY") && plan.contains("Aggregations:");
            assert!(scalar || plan.contains("scandal_merge_avg"), "{plan}");
            assert!(!plan.contains("struct_extract"), "{plan}");
        }
    }
    let sql = "SELECT k, count(DISTINCT d) FILTER (WHERE keep),
               count(DISTINCT x) FILTER (WHERE d>5), count(*) FROM @ GROUP BY k ORDER BY k";
    let native = sql.replace('@', &format!("read_parquet('{path}')"));
    let next = sql.replace('@', &format!("scandal_parquet('{path}')"));
    check_rows(&rows(&conn, &native)?, &rows(&conn, &next)?, sql);
    let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {next}"))?);
    assert!(!plan.contains("scandal_merge_count"), "{plan}");
    Ok(())
}

#[test]
fn sources_path_columns() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for format in ["parquet", "vortex"] {
        let base = dir.path().join(format);
        std::fs::create_dir(&base)?;
        for year in [2022, 2023] {
            let path = base.join(format!("yr={year}"));
            std::fs::create_dir(&path)?;
            fixture(
                &conn,
                &format!("SELECT {year}::BIGINT id"),
                &format!("{}/part.{format}", path.display()),
            )?;
        }
        let pattern = format!("{}/*/*.{}", base.display(), format);
        for options in ["filename='src'", "filename='src', hive_partitioning=true"] {
            let sql = format!("SELECT yr, src, id FROM @('{pattern}', {options}) WHERE yr=2023");
            let expected = rows(
                &conn,
                &format!(
                    "SELECT 2023::BIGINT, '{}/yr=2023/part.{format}', 2023::BIGINT",
                    base.display()
                ),
            )?;
            let actual = rows(&conn, &sql.replace('@', &format!("scandal_{format}")))?;
            check_rows(&expected, &actual, &sql);
        }
    }
    Ok(())
}

#[test]
fn sources_empty_and_union() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let path = dir.path().display();
    for format in ["parquet", "vortex"] {
        let empty =
            format!("SELECT empty FROM scandal_{format}('{path}/*.{format}', allow_empty=true)");
        assert!(rows(&conn, &empty)?.is_empty());
        for (i, select) in [
            "42::INTEGER AS id, 'a' AS v",
            "'b' AS v, 9000000000::BIGINT AS id, 3 AS n",
        ]
        .iter()
        .enumerate()
        {
            fixture(
                &conn,
                &format!("SELECT {select}"),
                &format!("{path}/{i}.{format}"),
            )?;
        }
        let sql = format!(
            "SELECT id, v, n FROM scandal_{format}('{path}/*.{format}', union_by_name=true) ORDER BY id"
        );
        let native = format!(
            "SELECT id, v, n FROM read_parquet('{path}/*.parquet', union_by_name=true) ORDER BY id"
        );
        check_rows(&rows(&conn, &native)?, &rows(&conn, &sql)?, &sql);
    }
    Ok(())
}

#[test]
fn sources_case_and_hive_shadowing() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for (yr, field) in [(24, "X"), (25, "x")] {
        let path = dir.path().join(format!("yr={yr}"));
        std::fs::create_dir(&path)?;
        conn.query(&format!(
            "COPY (SELECT 1 YR, {yr} AS {field}) TO '{}/t.parquet'",
            path.display()
        ))?;
    }
    for union in [true, false] {
        let sql = format!(
            "SELECT * FROM @('{}/*/*.parquet', union_by_name={union}) ORDER BY yr",
            dir.path().display()
        );
        check_rows(
            &rows(&conn, &sql.replace('@', "read_parquet"))?,
            &rows(&conn, &sql.replace('@', "scandal_parquet"))?,
            &sql,
        );
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn common_subplans_pin_tables() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let dir = tempdir()?;
    let root = dir.path();
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let ice = data.join("scandal-iceberg/tests/data/address/metadata");
    let meta = root.join("metadata");
    std::fs::create_dir(&meta)?;
    for file in ["0", "1", "list", "old.list", "m0", "m1"] {
        symlink(ice.join(file), meta.join(file))?;
    }
    // Keep the same schema so only the snapshot distinguishes the two binds.
    let json = std::fs::read_to_string(ice.join("v2.metadata.json"))?
        .replace(r#""schema-id": 0,"#, r#""schema-id": 1,"#);
    let prior = json.replacen("snapshot-id\": 10", "snapshot-id\": 9", 1);
    std::fs::write(meta.join("v1.metadata.json"), prior)?;
    std::fs::write(root.join("next"), json)?;
    let delta = data.join("scandal-delta/tests/data");
    symlink(delta.join("ids.parquet"), root.join("ids.parquet"))?;
    std::fs::create_dir(root.join("_delta_log"))?;
    let commit = |v| format!("_delta_log/{v:020}.json");
    symlink(delta.join(commit(0)), root.join(commit(0)))?;
    thread::sleep(Duration::from_secs(1));
    let iceberg = (root.join("next"), meta.join("v2.metadata.json"));
    let delta = (delta.join(commit(1)), root.join(commit(1)));
    for (name, travel, old, new, (from, to)) in [
        ("ICEBERG", "snapshot_id=9", "(12),(14)", "(14)", iceberg),
        ("DELTA", "version=0", "(11),(12),(13),(14)", "(NULL)", delta),
    ] {
        let scan = format!("SCANDAL_{name}('{}')", root.display());
        let group =
            format!("(select sum(i) n from {scan} f(k) join range(20) t(i) on k=i group by k)");
        let sql = format!("select (select sum(n) from {group}), (select sum(n) from {group})");
        let plan = rows(&conn, &format!("explain (format json) {sql}"))?;
        assert_eq!(format!("{plan:?}").matches(name).count(), 1, "{plan:?}");
        let native = sql.replacen(&scan, &format!("(values {old})"), 1);
        let expected = |b| rows(&conn, &native.replace(&scan, &format!("(values {b})")));
        check_rows(&expected(old)?, &rows(&conn, &sql)?, &sql);
        AFTER_TABLE_OPEN.set(Some(Box::new(move || symlink(from, to).unwrap())));
        let different = expected(new)?;
        check_rows(&different, &rows(&conn, &sql)?, &sql);
        let past = sql.replacen("')", &format!("',{travel})"), 1);
        check_rows(&different, &rows(&conn, &past)?, &past);
    }
    Ok(())
}

#[test]
fn iceberg_address() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let base = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../scandal-iceberg/tests/data/address"
    );
    for (query, expected) in [
        (
            "select x,z,part from scandal_iceberg('@')",
            "select 14::bigint x,13 z,7 part",
        ),
        (
            "select old from scandal_iceberg('@/metadata/v2.metadata.json',snapshot_id=9) order by old",
            "select * from (values (12),(14)) t(old)",
        ),
        (
            "select sum(old) as n from scandal_iceberg('@',ref='prior')",
            "select 26::hugeint n",
        ),
        (
            "select sum(old) as n from scandal_iceberg('@',timestamp=150)",
            "select 26::hugeint n",
        ),
        (
            "select count(*) as n from scandal_iceberg('@') where part=8",
            "select 0::bigint n",
        ),
    ] {
        check_rows(
            &rows(&conn, &query.replace('@', base))?,
            &rows(&conn, expected)?,
            query,
        );
    }
    Ok(())
}

#[test]
fn explain_scan_work() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    conn.query("SET threads=1")?;
    for i in 0..2 {
        let start = i * 32768;
        let file = File::create(dir.path().join(format!("{i}.parquet")))?;
        let batch = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(start..start + 32768)) as ArrayRef,
        )])?;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(16384))
            .set_data_page_row_count_limit(8192)
            .set_dictionary_enabled(false)
            .build();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))
            .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
        writer.close().map_err(|e| vortex_err!("{e}"))?;
    }
    for suffix in ["", " LIMIT 3"] {
        let query = format!(
            "SELECT x FROM scandal_parquet('{}/*.parquet') WHERE x < 100{suffix}",
            dir.path().display()
        );
        let result = rows(&conn, &format!("EXPLAIN ANALYZE {query}"))?;
        let Varchar(plan) = &result[0][1] else {
            panic!()
        };
        // Both footers are resident from bind. Each uncompressed i64
        // page has a 23-byte header.
        let plan = plan.as_str();
        // The optional index cuts the first group in half.
        let indexed = plan.contains("zones_index:");
        if indexed {
            assert!(plan.contains("zones_index: 1 "), "{plan}");
        }
        let pages = if indexed { 1 } else { 2 };
        let expected = if suffix.is_empty() {
            [
                ("files_opened", 2),
                ("files_excluded", 1),
                ("zones_stats", 3),
                ("rows_considered", 65536),
                ("rows_delivered", 100),
                ("reads", 1),
                ("bytes_read", pages * 65559),
            ]
        } else {
            [
                ("files_opened", 1),
                ("files_excluded", 0),
                ("zones_stats", 1),
                ("rows_considered", 32768),
                ("rows_delivered", 3),
                ("reads", 1),
                ("bytes_read", pages * 65559),
            ]
        };
        for (key, value) in expected.into_iter().chain([
            ("files", 2),
            ("pages_decoded", 1),
            ("values_tested", pages * 8192),
            // Directory widening adds the two-byte all-valid constant.
            ("bytes_decoded", pages * 8192 * 8 + 2),
            ("store_hits", 0),
        ]) {
            assert!(plan.contains(&format!("{key}: {value} ")), "{plan}");
        }
        for key in ["read_ns", "decode_ns"] {
            assert!(plan.contains(key), "{plan}");
        }
    }
    Ok(())
}

#[test]
fn separate_slots_for_struct_extracts() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let path = dir.path().join("events.parquet");
    let path = path.display();
    conn.query(&format!(
        "COPY (SELECT CASE WHEN i%4<>0 THEN struct_pack(
           x:=i, nested:=struct_pack(x:=CASE WHEN i%3<>0 THEN -i END)) END ev
         FROM range(64) t(i)) TO '{path}' (FORMAT parquet)"
    ))?;
    for query in [
        "SELECT ev.x, ev.nested.x FROM @ ORDER BY ALL",
        "SELECT ev.nested.x FROM @ WHERE ev.x>5 ORDER BY ALL",
        "SELECT count(ev.nested.x), sum(ev.x) FROM @",
        "SELECT ev.x, count(ev.nested.x) FROM @ GROUP BY ev.x ORDER BY ALL",
        "SELECT count(ev.nested.x) FROM @",
        "SELECT ev.x::INT FROM @ WHERE ev.nested.x IS NULL ORDER BY ALL",
    ] {
        let native = query.replace('@', &format!("read_parquet('{path}')"));
        let next = query.replace('@', &format!("scandal_parquet('{path}')"));
        check_rows(&rows(&conn, &native)?, &rows(&conn, &next)?, query);
    }
    Ok(())
}

#[path = "../../../scandal-lance-table/tests/data/mod.rs"]
mod lance_fixture;

#[test]
fn lance_snapshot() -> VortexResult<()> {
    let dir = tempdir()?;
    lance_fixture::stage(dir.path())?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let source = format!("scandal_lance('{}')", dir.path().display());
    let sql = format!("SELECT derived FROM {source} ORDER BY key_id");
    // EXECUTE binds again. Publish after the actual bind, just before the scan.
    conn.query("SET threads=1")?;
    BEFORE_SCAN.set(Some(|data| {
        let root = Path::new(data).parent().unwrap().parent().unwrap();
        lance_fixture::publish(root).unwrap();
    }));
    let pinned = rows(&conn, &sql)?;
    check_rows(
        &rows(&conn, "select i*3 from range(1,5) t(i)")?,
        &pinned,
        "pinned",
    );
    let old = format!(
        "SELECT count(*) FROM scandal_lance('{}', version=4)",
        dir.path().display()
    );
    check_rows(&[vec![BigInt(4)]], &rows(&conn, &old)?, &old);
    check_rows(
        &[vec![BigInt(3)], vec![BigInt(9)]],
        &rows(&conn, &sql)?,
        &sql,
    );
    conn.query("SET debug_verify_serializer=true")?;
    let filtered = format!(
        "SELECT avg(derived) FROM {source} WHERE derived > 3
         UNION ALL SELECT avg(derived) FROM {source} ORDER BY 1"
    );
    check_rows(
        &[vec![Double(6.)], vec![Double(9.)]],
        &rows(&conn, &filtered)?,
        &filtered,
    );
    let empty = format!("SELECT 1 FROM {source}");
    check_rows(
        &[vec![Integer(1)], vec![Integer(1)]],
        &rows(&conn, &empty)?,
        &empty,
    );
    let count = format!("SELECT count(*) FROM {source}");
    check_rows(&[vec![BigInt(2)]], &rows(&conn, &count)?, &count);
    Ok(())
}

#[test]
fn lance_positions() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let root = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../scandal-lance-table/tests/data"
    );
    let revisions = rows(
        &conn,
        &format!("SELECT revision FROM scandal_revision_lance('{root}', version=4)"),
    )?;
    let Varchar(token) = &revisions[0][0] else {
        panic!("expected revision")
    };
    let token = token.as_str();
    let input = "(SELECT i::UBIGINT p FROM range(4) t(i))";
    let take = |options: &str| {
        format!(
            "SELECT derived FROM scandal_take_lance('{root}', {input}, position='p'{options}) ORDER BY derived"
        )
    };
    let sql = take(&format!(", version=4, revision='{token}'"));
    check_rows(
        &[
            vec![BigInt(3)],
            vec![BigInt(6)],
            vec![BigInt(9)],
            vec![BigInt(12)],
        ],
        &rows(&conn, &sql)?,
        &sql,
    );
    let sql = take("");
    check_rows(
        &[vec![BigInt(3)], vec![BigInt(9)]],
        &rows(&conn, &sql)?,
        &sql,
    );
    let error = conn
        .query(&take(&format!(", revision='{token}'")))
        .unwrap_err();
    assert!(
        error.to_string().contains("Stale position revision"),
        "{error}"
    );
    Ok(())
}

#[test]
fn lance_snapshot_empty_survives_pruning() -> VortexResult<()> {
    let dir = tempdir()?;
    lance_fixture::stage(dir.path())?;
    lance_fixture::replace(dir.path(), "empty")?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    thread_local! {
        static MANIFEST: std::cell::OnceCell<PathBuf> = const { std::cell::OnceCell::new() };
    }
    MANIFEST.with(|p| {
        p.set(dir.path().join("_versions/18446744073709551611.manifest"))
            .unwrap()
    });
    BEFORE_SCAN.set(Some(|_| {
        MANIFEST.with(|p| std::fs::remove_file(p.get().unwrap()).unwrap())
    }));
    let sql = format!(
        "SELECT key_id FROM scandal_lance('{}')",
        dir.path().display()
    );
    assert!(rows(&conn, &sql)?.is_empty());
    Ok(())
}

#[path = "../../../scandal-tablet/tests/fixture/mod.rs"]
mod tablet;

#[test]
fn explicit_tablet_reader() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let formats = scandal_formats::defaults().file(scandal_tablet::Tablet);
    db.register_formats(scandal::session::new_scan_session(), formats)?;
    let conn = db.connect()?;
    for id in [1, 4] {
        let rows = (id..id + 3)
            .map(|id| tablet::Row {
                id,
                city: None,
                price: 1.,
                tags: vec![],
            })
            .collect();
        let path = dir.path().join(format!("p={id}"));
        std::fs::create_dir(&path)?;
        std::fs::write(path.join("data.tablet"), tablet::write(&[rows], &[None]))?;
    }
    let sql = format!(
        "select id from scandal_tablet('{}/*/*.tablet', hive_partitioning=true) where p=4 and id > 4 order by id",
        dir.path().display()
    );
    check_rows(
        &[vec![BigInt(5)], vec![BigInt(6)]],
        &rows(&conn, &sql)?,
        &sql,
    );
    Ok(())
}

#[derive(Debug)]
struct Numbered;

impl FileFormat for Numbered {
    fn name(&self) -> &str {
        "numbered"
    }
    fn extensions(&self) -> &[&str] {
        &["numbered"]
    }
    fn options(&self) -> &[OptionSpec] {
        &[OptionSpec {
            name: "number",
            kind: Argument::Unsigned,
            required: true,
        }]
    }
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        scandal_tablet::Tablet.open(tail, session)
    }
}

#[test]
fn required_option_types_reach_all_signatures() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    let formats = Formats::new().file(Numbered);
    assert!(formats.of(Path::new("test.numbered")).is_none());
    db.register_formats(scandal::session::new_scan_session(), formats)?;
    let conn = db.connect()?;
    let sql = "SELECT count(DISTINCT function_name) FROM duckdb_functions()
               WHERE function_name IN ('scandal_numbered', 'scandal_revision_numbered', 'scandal_take_numbered')
                 AND parameter_types[2] = 'UBIGINT'";
    check_rows(&[vec![BigInt(3)]], &rows(&conn, sql)?, sql);
    Ok(())
}

#[test]
fn delta_snapshot() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let base = concat!(env!("CARGO_MANIFEST_DIR"), "/../scandal-delta/tests/data");
    let query = format!(
        "select old, part from scandal_delta('{base}', version=0) where old=13
         union all select old, part from scandal_delta('{base}')"
    );
    check_rows(
        &rows(&conn, &query)?,
        &rows(&conn, "select 13 as old, 7 as part")?,
        &query,
    );
    Ok(())
}

#[test]
fn scan_progress_during_a_filtered_reduction() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let conn: &ConnectionRef = &conn;
    conn.query("SET threads=1")?;
    let path = dir.path().join("progress.parquet");
    conn.query(&format!(
        "COPY (SELECT hash(i) AS k FROM range(4000000) t(i)) TO '{}' (FORMAT parquet, ROW_GROUP_SIZE 65536)",
        path.display()
    ))?;
    conn.query("SET enable_progress_bar=true")?;
    conn.query("SET enable_progress_bar_print=false")?;
    conn.query("SET progress_bar_time=0")?;
    let sql = format!(
        "SELECT sum(hash(k)) FROM scandal_parquet('{}') WHERE k > 0",
        path.display()
    );
    thread::scope(|scope| {
        let query = scope.spawn(|| rows(conn, &sql).map(|rows| rows.len()));
        let mut last = 0.;
        let mut intermediate = false;
        while !query.is_finished() {
            // SAFETY: DuckDB permits polling a live connection from another thread.
            let now = unsafe { duckdb_query_progress(conn.as_ptr().cast()) }.percentage;
            if now >= 0. {
                assert!((last..=100.).contains(&now), "{last} -> {now}");
                intermediate |= now > 0. && now < 100.;
                last = now;
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(query.join().map_err(|_| vortex_err!("query panicked"))??, 1);
        assert!(intermediate, "no progress before completion, last {last}");
        Ok(())
    })
}

#[test]
fn nested_field_demand_and_shared_filter_outputs() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET debug_verify_serializer=true")?;
    conn.query(
        "CREATE TABLE native AS SELECT i, xs::INTEGER[] AS xs, locations FROM (VALUES
        (1, [1,2], [{'address': 4, 'lines': [{'n': 9, 'label': 'abc'}, NULL]}]),
        (2, NULL, [{'address': 5, 'lines': []}]),
        (3, [3,NULL], [NULL, {'address': 6, 'lines': [{'n': NULL, 'label':'def'}]}]),
        (4, [], NULL)) t(i,xs,locations)",
    )?;
    let path = dir.path().display();
    conn.query(&format!(
        "COPY native TO '{path}/data.parquet' (FORMAT parquet)"
    ))?;
    let scan = format!("scandal_parquet('{path}/data.parquet')");
    for fields in [
        "frame.n",
        "frame.n, frame::VARCHAR",
        "frame.n, lines::VARCHAR",
    ] {
        let lines = if fields.contains("lines") {
            "loc.lines AS lines,"
        } else {
            ""
        };
        let query = format!("SELECT address, {fields} FROM (SELECT loc.address AS address, {lines}
            unnest(loc.lines) AS frame FROM (SELECT unnest(locations) AS loc FROM {{t}})) ORDER BY ALL");
        assert_same(&conn, &scan, &query)?;
    }
    let query = "SELECT * FROM (SELECT i, list_sum(xs)::DOUBLE / 2 AS rate FROM {t})
                 WHERE rate < 2 OR rate > 10 ORDER BY i";
    let plan = rows(
        &conn,
        &format!("EXPLAIN (FORMAT JSON) {}", query.replace("{t}", &scan)),
    )?;
    assert_eq!(
        format!("{plan:?}").matches("scandal.list_reduce").count(),
        1,
        "{plan:?}"
    );
    assert_same(&conn, &scan, query)?;
    assert_same(
        &conn,
        &scan,
        "SELECT i, CAST(CASE WHEN i=1 THEN 'bad' ELSE i::VARCHAR END AS INTEGER)
         FROM {t} WHERE i<>1 AND
         CAST(CASE WHEN i=1 THEN 'bad' ELSE i::VARCHAR END AS INTEGER) > 1 ORDER BY i",
    )?;
    Ok(())
}

#[test]
fn projected_paths_cross_three_expansions_and_struct_aliases() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET debug_verify_serializer=true")?;
    conn.query(
        "CREATE TABLE native AS SELECT i,
           [{'layer': {'traces': [{'frames': [
               {'info': {'code': i, 'payload': repeat(i::VARCHAR, 131072)}}, NULL
           ]}]}}] AS locations
         FROM range(3) t(i)",
    )?;
    let path = dir.path().join("deep.parquet");
    conn.query(&format!(
        "COPY native TO '{}' (FORMAT parquet, COMPRESSION uncompressed)",
        path.display()
    ))?;
    let scan = format!("scandal_parquet('{}')", path.display());
    let mut reads = Vec::new();
    for fields in ["frame.info.code", "frame.info.code, length(frame::VARCHAR)"] {
        let sql = format!(
            "SELECT i, {fields} FROM (
               SELECT i, unnest(trace.frames) AS frame FROM (
                 SELECT i, unnest(loc.layer.traces) AS trace FROM (
                   SELECT i, unnest(locations) AS loc FROM {{t}}
                 )
               )
             ) ORDER BY ALL"
        );
        assert_same(&conn, &scan, &sql)?;
        let result = rows(
            &conn,
            &format!("EXPLAIN ANALYZE {}", sql.replace("{t}", &scan)),
        )?;
        let Varchar(plan) = &result[0][1] else {
            return Err(vortex_err!("missing analyzed plan"));
        };
        let bytes = plan
            .as_str()
            .split_once("bytes_read: ")
            .and_then(|(_, value)| value.split_whitespace().next())
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| vortex_err!("missing scan bytes in {}", plan.as_str()))?;
        reads.push(bytes);
    }
    // Observing the whole frame must restore the otherwise unread payload.
    // Binding may have cached part of the last page with the footer.
    // A narrow scan reads less than one payload, a whole scan more.
    assert!(reads[0] < 131072 && reads[1] > 131072, "{reads:?}");
    Ok(())
}
