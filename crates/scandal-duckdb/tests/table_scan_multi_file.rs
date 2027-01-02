#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
#![allow(clippy::tests_outside_test_module)]

//! Compare ScanDAL scans of globs and path lists with native DuckDB.

mod common;
use common::fixture;
use std::fs::File;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;
use scandal_duckdb::{ConnectionRef, Database, ExtractedValue};
use scandal_duckdb_adapter::NATIVE_IO_STATS;
use tempfile::tempdir;
use vortex::array::memory::MemorySessionExt;
use vortex::buffer::BufferMut;
use vortex::session::VortexSession;
use vortex_error::{VortexResult, vortex_err};

#[path = "table_scan_multi_file/estimates.rs"]
mod estimates;
#[path = "table_scan_multi_file/extension.rs"]
mod extension;
#[path = "table_scan_multi_file/limit.rs"]
mod limit;
#[path = "table_scan_multi_file/pushdowns.rs"]
mod pushdowns;
#[path = "table_scan_multi_file/scalars.rs"]
mod scalars;
#[path = "table_scan_multi_file/slow.rs"]
mod slow;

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
        fixture(conn, select, &format!("{base}.vortex"))?;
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
fn grouped_distinct_uses_parallel_scans_with_insertion_order_enabled() -> VortexResult<()> {
    // Count the workers of only this scan, isolated from other test threads.
    const CHILD: &str = "SCANDAL_DISTINCT_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "grouped_distinct_uses_parallel_scans_with_insertion_order_enabled",
            ])
            .env(CHILD, "1")
            .status()?;
        assert!(status.success());
        return Ok(());
    }
    let workers = &NATIVE_IO_STATS.scan_workers;
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    write_files(&conn, dir.path())?;
    let source = format!("scandal_vortex('{}/*.vortex')", dir.path().display());
    conn.query("SET preserve_insertion_order=true")?;
    for threads in [1, 4] {
        conn.query(&format!("SET threads={threads}"))?;
        let before = workers.load(Ordering::Relaxed);
        assert_same(
            &conn,
            &source,
            "SELECT cat, count(DISTINCT id % 10000) AS n, sum(id) FROM {t} \
             GROUP BY cat ORDER BY n DESC, cat LIMIT 5",
        )?;
        let finished = workers.load(Ordering::Relaxed) - before;
        if threads == 1 {
            assert_eq!(finished, 1);
        } else {
            assert!(finished > 1, "grouped scan ran serially");
        }
    }
    Ok(())
}

#[test]
fn first_and_any_value_differ_on_leading_null() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    conn.query("SET threads=1")?;
    conn.query("CREATE TABLE native AS SELECT * FROM (VALUES (NULL), (42), (NULL)) t(x)")?;
    let path = dir.path().join("nullable.vortex");
    let path = path.display();
    fixture(&conn, "SELECT * FROM native", &path.to_string())?;

    // The optimizer pushes all aggregates together, so exercise each one independently.
    let source = format!("scandal_vortex('{path}')");
    for function in ["first", "any_value", "last"] {
        assert_same(&conn, &source, &format!("SELECT {function}(x) FROM {{t}}"))?;
    }
    Ok(())
}

fn check_reduction(
    conn: &ConnectionRef,
    source: &str,
    projection: &str,
    pushed: bool,
) -> VortexResult<()> {
    check_aggregate_plan(
        conn,
        source,
        &format!("SELECT {projection} FROM {{t}}"),
        pushed,
    )
}

fn check_aggregate_plan(
    conn: &ConnectionRef,
    source: &str,
    query: &str,
    pushed: bool,
) -> VortexResult<()> {
    let sql = query.replace("{t}", source);
    let plan = rows(conn, &format!("EXPLAIN (FORMAT JSON) {sql}"))?;
    assert_eq!(
        format!("{plan:?}").matches("UNGROUPED_AGGREGATE").count(),
        usize::from(!pushed),
        "{sql}: {plan:?}"
    );
    assert_same(conn, source, query)
}

#[test]
fn aggregate_falls_back_for_nested_values_without_scalar_export() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query(
        "CREATE TABLE native AS SELECT ['88776655-4433-2211-0000-000000000000'::UUID] AS ids",
    )?;
    let path = dir.path().join("ids.vortex");
    let path = path.display();
    fixture(&conn, "SELECT * FROM native", &path.to_string())?;
    check_reduction(
        &conn,
        &format!("scandal_vortex('{path}')"),
        "ANY_VALUE(ids)::VARCHAR",
        false,
    )
}

#[test]
fn aggregate_pushdown_resolves_table_columns_and_preserves_fallbacks() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=4")?;
    conn.query("SET debug_verify_serializer=true")?;
    write_files(&conn, dir.path())?;
    let d = dir.path().display();
    for source in [
        format!("scandal_vortex('{d}/*.vortex')"),
        format!("scandal_parquet('{d}/*.parquet')"),
        format!("scandal_duckdb('{d}/*.duckdb', 't')"),
    ] {
        check_reduction(
            &conn,
            &source,
            "COUNT(*), MIN(id), MAX(val), SUM(cat)",
            true,
        )?;
        // The filter column is absent from the aggregate inputs. Both aliases
        // and repeated uses must still resolve to the physical column.
        check_aggregate_plan(
            &conn,
            &source,
            "SELECT MAX(y), COUNT(*), SUM(x), MIN(y) FROM
             (SELECT cat AS x, id AS y FROM {t} WHERE val > 30000) q",
            true,
        )?;
        assert_same(
            &conn,
            &source,
            "SELECT cat, SUM(id) FROM {t} GROUP BY cat ORDER BY cat",
        )?;
        // After reducing the inner query, the outer aggregate must still run.
        check_aggregate_plan(
            &conn,
            &source,
            "SELECT SUM(m) FROM (SELECT MAX(id) AS m FROM {t}) q",
            false,
        )?;
        check_reduction(&conn, &source, "COUNT(*)", true)?;
        check_reduction(
            &conn,
            &source,
            "MAX(id), SUM(cat) FILTER (WHERE id > 12)",
            true,
        )?;
        check_reduction(&conn, &source, "SUM(id % 3)", true)?;
        for projection in [
            "COUNT(DISTINCT id)",
            "SUM(id % 3 + floor(random())::BIGINT)",
            "MAX(id), MEDIAN(cat)",
        ] {
            check_reduction(&conn, &source, projection, false)?;
        }
    }
    Ok(())
}

#[test]
fn unordered_double_reductions_match_duckdb() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    // Dyadic inputs keep the finite sum exact under any reduction order.
    conn.query(
        "CREATE TABLE native AS
         SELECT id, x::DOUBLE AS val, x::FLOAT AS narrow, NULL::DOUBLE AS missing,
                CASE WHEN id = 1 THEN 'NaN'::DOUBLE ELSE val END AS with_nan,
                CASE WHEN id = 1 THEN 'Inf'::DOUBLE ELSE val END AS with_inf,
                CASE WHEN id = 2 THEN '-Inf'::DOUBLE ELSE with_inf END AS opposite
         FROM (VALUES (0, NULL), (1, -2.5), (2, 7.25), (3, 0.5)) t(id, x)",
    )?;
    let d = dir.path().display();
    fixture(&conn, "SELECT * FROM native", &format!("{d}/values.vortex"))?;
    let source = format!("scandal_vortex('{d}/values.vortex')");
    let check = |projection: &str, pushed| check_reduction(&conn, &source, projection, pushed);
    for function in ["SUM", "AVG"] {
        for column in ["val", "missing", "with_nan", "with_inf", "opposite"] {
            check(&format!("{function}({column})"), true)?;
        }
        check(&format!("{function}(val ORDER BY id DESC)"), false)?;
        check(&format!("{function}(narrow)"), true)?;
        check(&format!("finalize({function}(val) EXPORT_STATE)"), false)?;
    }
    check("FSUM(val)", false)?;
    check("FAVG(val)", false)?;
    assert_same(
        &conn,
        &source,
        "SELECT id % 2 AS k, SUM(with_nan), AVG(with_inf), SUM(missing), AVG(val)
         FROM {t} GROUP BY k ORDER BY k",
    )?;

    conn.query("DELETE FROM native")?;
    fixture(&conn, "SELECT * FROM native", &format!("{d}/empty.vortex"))?;
    assert_same(
        &conn,
        &format!("scandal_vortex('{d}/empty.vortex')"),
        "SELECT SUM(val), AVG(val) FROM {t}",
    )
}

#[test]
fn signed_sums_preserve_duckdb_hugeint_across_files() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let d = dir.path().display();
    // Both directions exceed BIGINT, including an intermediate sum that later cancels.
    conn.query(
        "CREATE TABLE native AS
         SELECT part, x::BIGINT AS high, y::BIGINT AS low, z::BIGINT AS cancel,
                NULL::BIGINT AS missing, CASE WHEN part = 0 THEN 9007199254740993 ELSE 0 END::BIGINT AS rounding
         FROM (VALUES (0, 9223372036854775807, -9223372036854775808, 9223372036854775807),
                      (1, 1, -1, 1), (2, NULL, NULL, -1)) t(part, x, y, z)",
    )?;
    for part in 0..3 {
        fixture(
            &conn,
            &format!("SELECT * FROM native WHERE part = {part}"),
            &format!("{d}/{part}.vortex"),
        )?;
    }
    let source = format!("scandal_vortex('{d}/*.vortex')");
    for (projection, pushed) in [
        ("SUM(high), SUM(low), SUM(cancel), SUM(missing)", true),
        ("AVG(high), AVG(low), AVG(cancel), AVG(missing)", true),
        (
            "AVG(rounding), SUM(rounding), COUNT(rounding), MEAN(rounding),
             COUNT(high), AVG(high), SUM(high), SUM(missing), AVG(missing), COUNT(missing)",
            true,
        ),
        ("finalize(AVG(high) EXPORT_STATE)", false),
        ("finalize(SUM(high) EXPORT_STATE)", false),
    ] {
        check_reduction(&conn, &source, projection, pushed)?;
    }
    Ok(())
}

#[test]
fn integer_reductions_do_not_require_a_whole_scan_bound() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let d = dir.path().display();
    for i in 0..2 {
        fixture(
            &conn,
            &format!("SELECT i::INTEGER AS x FROM range({i} + 2) t(i)"),
            &format!("{d}/{i}.vortex"),
        )?;
    }

    for (paths, single) in [
        (format!("'{d}/0.vortex'"), true),
        (format!("'{d}/*.vortex'"), false),
        (format!("['{d}/0.vortex', '{d}/1.vortex']"), false),
    ] {
        // Probe each aggregate independently, then the mixed ClickBench shape.
        for projection in ["SUM(x)", "AVG(x)", "SUM(x), COUNT(*), AVG(x)"] {
            let sql = format!("SELECT {projection} FROM scandal_vortex({paths})");
            let plan = rows(&conn, &format!("EXPLAIN (FORMAT JSON) {sql}"))?;
            let plan = format!("{plan:?}");
            assert!(!plan.contains("UNGROUPED_AGGREGATE"), "{sql}: {plan}");
            let values = if single {
                "(0), (1)"
            } else {
                "(0), (1), (0), (1), (2)"
            };
            let reference = format!("SELECT {projection} FROM (VALUES {values}) t(x)");
            assert_eq!(
                format!("{:?}", rows(&conn, &sql)?),
                format!("{:?}", rows(&conn, &reference)?),
                "{sql}"
            );
        }
    }
    Ok(())
}

#[test]
fn local_metadata_eviction() -> Result<(), Box<dyn std::error::Error>> {
    // Isolate the process cache and bound the wait if eviction deadlocks.
    const CHILD: &str = "SCANDAL_EVICTION_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let dir = tempdir()?;
        let mut child = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "local_metadata_eviction"])
            .env(CHILD, dir.path())
            .spawn()?;
        let start = std::time::Instant::now();
        loop {
            if let Some(status) = child.try_wait()? {
                assert!(status.success(), "eviction subprocess failed: {status}");
                return Ok(());
            }
            if start.elapsed() > Duration::from_secs(60) {
                child.kill()?;
                child.wait()?;
                return Err("metadata eviction timed out".into());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    let dir = PathBuf::from(std::env::var_os(CHILD).ok_or("missing test directory")?);
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let d = dir.display();
    conn.query(&format!(
        "COPY (SELECT 42 AS id) TO '{d}/0.parquet' (FORMAT parquet)"
    ))?;
    let expected = rows(&conn, "SELECT 257::BIGINT")?;
    for threads in [1, 4] {
        for i in 0..257 {
            let link = dir.join(format!("{threads}-{i}.parquet"));
            std::fs::hard_link(dir.join("0.parquet"), link)?;
        }
        conn.query(&format!("SET threads={threads}"))?;
        let actual = rows(
            &conn,
            &format!(
                "SELECT count(*) FROM scandal_parquet('{d}/{threads}-*.parquet') WHERE id = 42"
            ),
        )?;
        assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
    }
    Ok(())
}

#[test]
fn projected_dictionary_strings_follow_each_row_groups_codes()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let path = dir.path().join("labels.parquet");
    let keys = [
        "long label shared across groups",
        "second long dictionary value",
    ];
    let batch = |start: i64| {
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(start..start + 8193)) as ArrayRef,
            ),
            (
                "label",
                Arc::new(StringArray::from_iter_values(
                    (start..start + 8193).map(|i| keys[usize::from(i % 2 != 0)]),
                )),
            ),
        ])
    };
    // An odd group length reverses dictionary insertion order in the next group.
    let first = batch(0)?;
    let mut writer = ArrowWriter::try_new(File::create(&path)?, first.schema(), None)?;
    writer.write(&first)?;
    writer.flush()?;
    writer.write(&batch(8193)?)?;
    writer.close()?;
    let path = path.display();
    conn.query(&format!(
        "CREATE VIEW native AS SELECT * FROM read_parquet('{path}')"
    ))?;
    let source = format!("scandal_parquet('{path}')");
    assert_same(
        &conn,
        &source,
        "SELECT label, SUM(id) FROM {t} WHERE id % 7 <> 0 GROUP BY label ORDER BY label",
    )?;
    assert_same(
        &conn,
        &source,
        "SELECT label, id FROM {t} WHERE id BETWEEN 8188 AND 8197 ORDER BY id",
    )?;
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
        format!("scandal_vortex({})", list("vortex")),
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
        "SELECT s, COUNT(*), SUM(id) FROM {t} WHERE cat <> 3 GROUP BY s ORDER BY s",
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
fn table_scans_reject_a_later_file_with_another_schema() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let d = dir.path().display();
    let other = "SELECT 1::INTEGER AS other";
    let incompatible = "SELECT 'invalid' AS id";
    for (name, select) in [
        ("a", file_rows(0)),
        ("b", other.to_owned()),
        ("c", incompatible.to_owned()),
    ] {
        conn.query(&format!(
            "COPY ({select}) TO '{d}/{name}.parquet' (FORMAT parquet)"
        ))?;
        fixture(&conn, &select, &format!("{d}/{name}.vortex"))?;
        conn.query(&format!("ATTACH '{d}/{name}.duckdb' AS db_{name}"))?;
        conn.query(&format!("CREATE TABLE db_{name}.t AS {select}"))?;
        conn.query(&format!("DETACH db_{name}"))?;
    }

    // A missing field is supplied as NULL. An unsafe promotion of a named
    // field fails when the query requests that field.
    conn.query(&format!(
        "CREATE TABLE native AS {} UNION ALL BY NAME {other}",
        file_rows(0)
    ))?;
    for format in ["parquet", "vortex", "duckdb"] {
        let source = |last| {
            let table = if format == "duckdb" { ", 't'" } else { "" };
            format!("scandal_{format}(['{d}/a.{format}', '{d}/{last}.{format}']{table})")
        };
        for query in ["SELECT COUNT(*) FROM {t}", "SELECT SUM(id) FROM {t}"] {
            assert_same(&conn, &source("b"), query)?;
            if query.contains("COUNT(*)") {
                assert_same(&conn, &source("c"), query)?;
                continue;
            }
            let sql = query.replace("{t}", &source("c"));
            let err = conn.query(&sql).expect_err("unsafe type promotion");
            assert!(err.to_string().contains("cannot promote"), "`{sql}`: {err}");
        }
    }
    Ok(())
}

#[test]
fn explain_names_the_table_scan() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    write_files(&conn, dir.path())?;
    let d = dir.path().display();
    for explain in ["EXPLAIN", "EXPLAIN ANALYZE"] {
        let plan = format!(
            "{:?}",
            rows(
                &conn,
                &format!(
                    "{explain} SELECT SUM(val) FROM scandal_parquet('{d}/*.parquet') WHERE cat = 3"
                ),
            )?
        );
        assert!(
            plan.contains("scandal_parquet"),
            "{explain} lacks the function: {plan}"
        );
    }
    Ok(())
}

/// Serves `dir` over HTTP/1.1 with `HEAD` and single-range `GET`, until the guard drops.
/// How a server delays the ranges that it is asked for.
#[derive(Default)]
#[expect(
    clippy::disallowed_types,
    reason = "Preserve poison detection in the threaded test harness."
)]
struct Gate {
    delay_ms: AtomicU64,
    /// Ranges that touch it wait until it is empty.
    held: Mutex<std::ops::Range<usize>>,
    blocked: AtomicUsize,
    live: AtomicUsize,
    most: AtomicUsize,
}

impl Gate {
    fn pass(&self, range: &std::ops::RangeInclusive<usize>) {
        self.most.fetch_max(
            self.live.fetch_add(1, Ordering::SeqCst) + 1,
            Ordering::SeqCst,
        );
        std::thread::sleep(Duration::from_millis(self.delay_ms.load(Ordering::SeqCst)));
        let is_held = || {
            let held = self.held.lock().unwrap();
            held.start <= *range.end() && *range.start() < held.end
        };
        if is_held() {
            self.blocked.fetch_add(1, Ordering::SeqCst);
            while is_held() {
                std::thread::sleep(Duration::from_millis(1));
            }
            self.blocked.fetch_sub(1, Ordering::SeqCst);
        }
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}

struct FileServer {
    gate: Arc<Gate>,
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    gets: Arc<AtomicUsize>,
    heads: Arc<AtomicUsize>,
    thread: Option<JoinHandle<()>>,
}

impl FileServer {
    fn start(dir: PathBuf) -> VortexResult<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| vortex_err!("{e}"))?;
        let addr = listener.local_addr().map_err(|e| vortex_err!("{e}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| vortex_err!("{e}"))?;
        let stop = Arc::new(AtomicBool::new(false));
        let server_stop = Arc::clone(&stop);
        let gets = Arc::new(AtomicUsize::new(0));
        let server_gets = Arc::clone(&gets);
        let heads = Arc::new(AtomicUsize::new(0));
        let server_heads = Arc::clone(&heads);
        let gate = Arc::new(Gate::default());
        let server_gate = Arc::clone(&gate);
        let thread = std::thread::spawn(move || {
            while !server_stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let dir = dir.clone();
                        let count = Arc::clone(&server_gets);
                        let heads = Arc::clone(&server_heads);
                        let gate = Arc::clone(&server_gate);
                        std::thread::spawn(move || {
                            drop(serve(stream, &dir, &count, &heads, &gate))
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(Self {
            gate,
            addr,
            stop,
            gets,
            heads,
            thread: Some(thread),
        })
    }
}

impl Drop for FileServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            drop(thread.join());
        }
    }
}

fn serve(
    mut stream: TcpStream,
    dir: &Path,
    gets: &AtomicUsize,
    heads: &AtomicUsize,
    gate: &Gate,
) -> std::io::Result<()> {
    stream.set_nonblocking(false)?;
    let mut reader = BufReader::new(stream.try_clone()?);
    loop {
        let mut request = String::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line)? == 0 {
                return Ok(());
            }
            if line == "\r\n" {
                break;
            }
            request.push_str(&line);
        }
        let mut parts = request.split_whitespace();
        let (method, path) = (parts.next().unwrap_or(""), parts.next().unwrap_or("/"));
        let Ok(body) = std::fs::read(dir.join(path.trim_start_matches('/'))) else {
            stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")?;
            continue;
        };
        let len = body.len();
        let mut hasher = DefaultHasher::new();
        body.hash(&mut hasher);
        let etag = match path {
            "/weak.parquet" => "ETag: W/\"weak\"\r\n".to_owned(),
            "/untagged.parquet" => String::new(),
            _ => format!("ETag: \"fixture-{:x}\"\r\n", hasher.finish()),
        };
        if method == "GET" {
            gets.fetch_add(1, Ordering::Relaxed);
        } else if method == "HEAD" {
            heads.fetch_add(1, Ordering::Relaxed);
        }
        let range = request.lines().find_map(|line| {
            let (start, end) = line
                .to_ascii_lowercase()
                .strip_prefix("range: bytes=")?
                .trim()
                .split_once('-')
                .map(|(s, e)| (s.to_owned(), e.to_owned()))?;
            let start: usize = start.parse().ok()?;
            let end = end.parse::<usize>().map_or(len - 1, |end| end.min(len - 1));
            Some(start..=end)
        });
        let head = method == "HEAD";
        match range {
            Some(range) if !head => {
                let slice = &body[range.clone()];
                gate.pass(&range);
                write!(
                    stream,
                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{len}\r\nAccept-Ranges: bytes\r\n{etag}\r\n",
                    slice.len(),
                    range.start(),
                    range.end()
                )?;
                stream.write_all(slice)?;
            }
            _ => {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {len}\r\nAccept-Ranges: bytes\r\n{etag}\r\n"
                )?;
                if !head {
                    stream.write_all(&body)?;
                }
            }
        }
    }
}

#[test]
fn vortex_over_s3_matches_native() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    if let Err(e) = conn.query("LOAD httpfs") {
        eprintln!("skipping S3 table scan: httpfs is not installed ({e})");
        return Ok(());
    }
    let bucket = dir.path().join("bucket");
    std::fs::create_dir(&bucket)?;
    conn.query("CREATE TABLE native AS SELECT i AS id, i * 2 AS doubled FROM range(1000) t(i)")?;
    fixture(
        &conn,
        "FROM native",
        &format!("{}/rows.vortex", bucket.display()),
    )?;
    // Path-style S3 requests put the bucket and key in the local range server's URL.
    let server = FileServer::start(dir.path().to_path_buf())?;
    conn.query(&format!("SET s3_endpoint='{}'", server.addr))?;
    conn.query("SET s3_use_ssl=false")?;
    conn.query("SET s3_url_style='path'")?;
    let source = "scandal_vortex('s3://bucket/rows.vortex')";
    assert_same(&conn, source, "SELECT id, doubled FROM {t} ORDER BY id")?;
    assert_same(
        &conn,
        source,
        "SELECT id FROM {t} WHERE id >= 250 AND doubled = id * 2 ORDER BY id",
    )?;
    assert!(server.gets.load(Ordering::Relaxed) > 0);
    Ok(())
}

#[test]
fn table_scans_over_http_match_native() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    if let Err(e) = conn.query("LOAD httpfs") {
        eprintln!("skipping HTTP table scans: httpfs is not installed ({e})");
        return Ok(());
    }
    write_files(&conn, dir.path())?;
    let server = FileServer::start(dir.path().to_path_buf())?;
    let urls = |ext: &str| {
        let urls: Vec<String> = (0..FILES)
            .map(|f| format!("'http://{}/part-{f}.{ext}'", server.addr))
            .collect();
        format!("[{}]", urls.join(", "))
    };
    for source in [
        format!("scandal_parquet({})", urls("parquet")),
        format!("scandal_vortex({})", urls("vortex")),
    ] {
        for query in [
            "SELECT COUNT(*) FROM {t}",
            "SELECT cat, COUNT(*), SUM(val), COUNT(s) FROM {t} WHERE id % 3 = 0 GROUP BY cat ORDER BY cat",
        ] {
            assert_same(&conn, &source, query)?;
        }
    }
    // Rebinding the same URL must see a changed validator even when the byte size
    // is unchanged. Read actual values so an unchanged footer cannot prove the answer.
    let path = dir.path().join("replace.parquet");
    let url = format!("http://{}/replace.parquet", server.addr);
    let mut size = None;
    for value in [17, 29] {
        conn.query(&format!(
            "COPY (SELECT {value}::INTEGER AS x FROM range(10000)) TO '{}' (FORMAT parquet, COMPRESSION uncompressed)",
            path.display()
        ))?;
        let bytes = std::fs::metadata(&path)
            .map_err(|e| vortex_err!("{e}"))?
            .len();
        assert_eq!(*size.get_or_insert(bytes), bytes);
        if value == 17 {
            conn.query(&format!(
                "PREPARE replaced AS SELECT x FROM scandal_parquet('{url}') WHERE x >= 20 LIMIT 1"
            ))?;
        }
        let actual = rows(&conn, "EXECUTE replaced")?;
        let expected = rows(
            &conn,
            &format!("SELECT {value}::INTEGER WHERE {value} >= 20"),
        )?;
        assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
        let actual = rows(
            &conn,
            &format!("SELECT x FROM scandal_parquet('{url}') LIMIT 1"),
        )?;
        let expected = rows(&conn, &format!("SELECT {value}::INTEGER"))?;
        assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
    }

    // ScanDAL reuses stable values across scans on this connection even when
    // DuckDB's external file cache is disabled. A new connection starts cold.
    let source = format!("scandal_parquet({})", urls("parquet"));
    let query = "SELECT SUM(val) FROM {t} WHERE id % 3 = 0";
    assert_same(&conn, &source, query)?;
    server.gets.store(0, Ordering::Relaxed);
    assert_same(&conn, &source, query)?;
    let warm = server.gets.swap(0, Ordering::Relaxed);
    conn.query("SET GLOBAL enable_external_file_cache = false")?;
    assert_same(&conn, &source, query)?;
    let reused = server.gets.swap(0, Ordering::Relaxed);
    let other = db.connect()?;
    assert_same(&other, &source, query)?;
    let cold = server.gets.load(Ordering::Relaxed);
    assert!(
        warm < cold && reused < cold,
        "warm GETs {warm}, external cache disabled {reused}, new connection {cold}"
    );
    Ok(())
}

#[test]
fn integer_equality_estimates_and_filters_projected_away_keys() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let path = dir.path().join("keys.parquet");
    let path = path.display();
    conn.query("CREATE TABLE native AS SELECT i::INTEGER k, (i%100)::INTEGER bucket, i+7 payload FROM range(100000) t(i)")?;
    conn.query(&format!("COPY native TO '{path}' (FORMAT parquet)"))?;
    let source = format!("scandal_parquet('{path}')");
    for (predicate, estimate) in [
        ("k = 100", "~1 row "),
        ("33 = bucket", "~1,000 rows"),
        ("k < 10", "~10 rows"),
        ("k >= 100 AND k < 110", "~10 rows"),
    ] {
        let sql = format!("SELECT payload FROM {{t}} WHERE {predicate} ORDER BY payload");
        let explain = format!("EXPLAIN {}", sql.replace("{t}", &source));
        let plan = format!("{:?}", rows(&conn, &explain)?);
        assert!(
            plan.contains(estimate) && !plan.contains("─ Filter "),
            "{plan}"
        );
        assert_same(&conn, &source, &sql)?;
    }
    conn.query("SET debug_verify_serializer=true")?;
    for sql in [
        "SELECT payload, k FROM {t} WHERE bucket = 33 AND k = 133",
        "SELECT COUNT(*), SUM(payload) FROM {t} WHERE bucket = 33",
        "SELECT k FROM {t} WHERE bucket = 33 AND k > 99000 ORDER BY k",
        "SELECT a.payload FROM {t} a JOIN {t} b ON a.k = b.k WHERE b.bucket = 33 ORDER BY a.payload",
        "SELECT a.payload FROM {t} a JOIN (SELECT DISTINCT bucket FROM {t} WHERE k < 50) b
         USING (bucket) WHERE a.bucket = 33 ORDER BY a.payload",
    ] {
        assert_same(&conn, &source, sql)?;
    }
    Ok(())
}

fn join_filter_rows(
    conn: &ConnectionRef,
    format: &str,
    sql: &str,
    marker: &str,
) -> VortexResult<u64> {
    let plan = rows(conn, &format!("EXPLAIN (ANALYZE, FORMAT JSON) {sql}"))?;
    let Some(ExtractedValue::Varchar(json)) = plan.first().and_then(|row| row.get(1)) else {
        return Err(vortex_err!("missing analyzed plan: {plan:?}"));
    };
    let (scan, output) = json
        .as_str()
        .split_once(&format!("\"scandal_{format}\""))
        .and_then(|(_, scan)| scan.split_once("\"intermediate_rows\":"))
        .ok_or_else(|| vortex_err!("missing scan metrics: {plan:?}"))?;
    assert!(scan.contains(&format!(" IN {marker}(")), "{plan:?}");
    output
        .split_once(',')
        .and_then(|(count, _)| count.trim().parse().ok())
        .ok_or_else(|| vortex_err!("missing scan row count: {plan:?}"))
}

#[test]
fn bloom_filters_sparse_join_keys_across_wide_batches() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    conn.query("SET threads=2")?;
    // Sparse keys across the signed integer domain. A min/max filter alone
    // retains almost every row, and a prefix bitmap would span billions of keys.
    conn.query(
        "CREATE TABLE native AS SELECT i AS payload, CASE WHEN i % 127 <> 0
                THEN (i - 500000) * 4000 END AS k FROM range(1000000) t(i)",
    )?;
    let path = dir.path().join("bloom.parquet");
    let path = path.display();
    conn.query(&format!(
        "COPY native TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE 65536)"
    ))?;
    conn.query(
        "CREATE TABLE build AS SELECT ((i*37-500000)*4000)::INTEGER AS k FROM range(27027) t(i)",
    )?;
    let source = format!("scandal_parquet('{path}')");
    let sql =
        "SELECT count(*), sum(payload) FROM {t} p JOIN build b ON TRY_CAST(p.k AS INTEGER) = b.k";
    assert_same(&conn, &source, sql)?;
    let scanned = join_filter_rows(&conn, "parquet", &sql.replace("{t}", &source), "BF")?;
    assert!(
        (26000..500000).contains(&scanned),
        "Bloom emitted {scanned} probe rows"
    );

    conn.query("INSERT INTO build VALUES (NULL)")?;
    // Out-of-domain casts are NULL, and must still reach a null-safe join.
    conn.query("INSERT INTO native VALUES (-1, 3000000000), (-2, -3000000000)")?;
    let wide = dir.path().join("out_of_range.parquet");
    let wide = wide.display();
    conn.query(&format!(
        "COPY native TO '{wide}' (FORMAT parquet, ROW_GROUP_SIZE 65536)"
    ))?;
    let source = format!("scandal_parquet('{wide}')");
    let null_safe = "SELECT count(*), sum(payload) FROM {t} p JOIN build b
            ON TRY_CAST(p.k AS INTEGER) IS NOT DISTINCT FROM b.k";
    assert_same(&conn, &source, null_safe)?;
    // DuckDB does not offer a Bloom filter for every null-safe plan.
    // The ordinary join still offers it with the out-of-domain rows present.
    assert_same(&conn, &source, sql)?;
    let scanned = join_filter_rows(&conn, "parquet", &sql.replace("{t}", &source), "BF")?;
    assert!(
        (26000..500000).contains(&scanned),
        "Bloom emitted {scanned} probe rows"
    );
    Ok(())
}

#[test]
fn prefix_range_filter_reaches_nullable_bigint_across_many_row_groups() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    conn.query("SET threads=1")?;
    // All non-null keys across 288 row groups fit INTEGER.
    conn.query(
        "CREATE TABLE native AS SELECT i AS payload,
         CASE WHEN i >= 4096 OR i%256 != 0 THEN i-294912 END AS k FROM range(589824) t(i)",
    )?;
    let path = dir.path().join("wide.parquet");
    let path = path.display();
    conn.query(&format!(
        "COPY native TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE 2048)"
    ))?;
    // The build spans the full probe range, so min/max alone cannot skip the middle.
    conn.query(
        "CREATE TABLE build AS SELECT
         (CASE WHEN i < 128 THEN i-294912 ELSE i+294656 END)::INTEGER AS k
         FROM range(256) t(i)",
    )?;
    let source = format!("scandal_parquet('{path}')");
    // The optimizer needs every group to prove a disjoint range.
    let explain = format!("EXPLAIN SELECT payload FROM {source} WHERE k = 400000");
    let plan = rows(&conn, &explain)?;
    assert!(format!("{plan:?}").contains("Empty Result"), "{plan:?}");

    let sql =
        "SELECT payload FROM {t} p JOIN build b ON TRY_CAST(p.k AS INTEGER) = b.k ORDER BY payload";
    assert_same(&conn, &source, sql)?;
    let scanned = join_filter_rows(&conn, "parquet", &sql.replace("{t}", &source), "PRF")?;
    // Allow false positives while requiring the scan to discard most of the hole.
    assert!((255..589824 / 2).contains(&scanned), "{scanned}");

    // The second group has disjoint non-null keys and matching nulls.
    conn.query("INSERT INTO build VALUES (NULL)")?;
    let null_safe = "SELECT payload FROM {t} p JOIN build b
                     ON TRY_CAST(p.k AS INTEGER) IS NOT DISTINCT FROM b.k ORDER BY payload";
    assert_same(&conn, &source, null_safe)?;

    // Keep separate groups where the only matches are nulls, including a
    // null-free source group whose out-of-domain keys convert to null.
    conn.query("INSERT INTO native SELECT 589824+i, NULL FROM range(2048) t(i)")?;
    conn.query("INSERT INTO native VALUES (591872, 4294967296), (591873, -4294967296)")?;
    let mixed = dir.path().join("mixed.parquet");
    let mixed = mixed.display();
    conn.query(&format!(
        "COPY native TO '{mixed}' (FORMAT parquet, ROW_GROUP_SIZE 2048)"
    ))?;
    let mixed = format!("scandal_parquet('{mixed}')");
    assert_same(&conn, &mixed, sql)?;
    assert_same(&conn, &mixed, null_safe)?;
    Ok(())
}

#[test]
fn prefix_range_filter_reduces_rows_before_the_join() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    conn.query("SET threads=4")?;
    conn.query(
        "CREATE TABLE native AS SELECT i AS payload,
         CASE WHEN i%256 != 0 THEN (i%65536-32768)::INTEGER END AS k FROM range(131072) t(i)",
    )?;
    // Two clusters leave a hole spanning 14 of the 16 sorted Parquet row groups.
    conn.query("CREATE TABLE build(k INTEGER)")?;
    for format in ["parquet", "vortex"] {
        conn.query("INSERT INTO build SELECT CASE WHEN i < 128 THEN i-32768 ELSE i+32512 END FROM range(256) t(i)")?;
        let path = dir.path().join(format!("probe.{format}"));
        let path = path.display();
        if format == "parquet" {
            conn.query(&format!(
                "COPY (SELECT * FROM native ORDER BY k) TO '{path}' (ROW_GROUP_SIZE 8192)"
            ))?;
        } else {
            fixture(&conn, "SELECT * FROM native ORDER BY k", &path.to_string())?;
        }
        let source = format!("scandal_{format}('{path}')");
        let sql = "SELECT payload FROM {t} JOIN build USING (k) ORDER BY payload";
        assert_same(&conn, &source, sql)?;
        // Both clusters contain matches on either side of the required cutoffs.
        // Dropping the OR admits extra keys, and dropping either arm loses matches.
        let disjunction = "SELECT payload FROM {t} JOIN build USING (k)
                           WHERE k < -32700 OR k >= 32700 ORDER BY payload";
        assert_same(&conn, &source, disjunction)?;
        // A plan annotation only proves DuckDB offered a filter. Check actual scan output.
        // Each key occurs twice, and the first build key is null in both copies.
        let scanned = join_filter_rows(&conn, format, &sql.replace("{t}", &source), "PRF")?;
        assert_eq!(scanned, 510);

        // Rebuild with different keys. Preserve a required predicate on the same column.
        let filtered = "SELECT payload FROM {t} JOIN build USING (k) WHERE k < 0 ORDER BY payload";
        conn.query(&format!(
            "PREPARE probe AS {}",
            filtered.replace("{t}", &source)
        ))?;
        for pass in 0..2 {
            if pass == 1 {
                conn.query("UPDATE build SET k = k // 2")?;
            }
            let expected = rows(&conn, &filtered.replace("{t}", "native"))?;
            let actual = rows(&conn, "EXECUTE probe")?;
            assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
        }
        conn.query("INSERT INTO build VALUES (NULL)")?;
        assert_same(
            &conn,
            &source,
            "SELECT payload FROM {t} p JOIN build b ON p.k IS NOT DISTINCT FROM b.k ORDER BY payload",
        )?;
        conn.query("DELETE FROM build")?;
    }
    Ok(())
}

#[test]
fn join_bounds_apply_only_to_the_whole_input() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let d = dir.path().display();
    for start in [0, 100] {
        conn.query(&format!(
            "COPY (SELECT i AS k FROM range({start}, {start}+10) t(i)) TO '{d}/{start}.parquet' (FORMAT parquet)"
        ))?;
    }
    let join = |left: &str| {
        format!(
            "SELECT l.k FROM scandal_parquet({left}) l JOIN scandal_parquet('{d}/100.parquet') r USING (k) ORDER BY l.k"
        )
    };
    let disjoint = join(&format!("'{d}/0.parquet'"));
    let plan = rows(&conn, &format!("EXPLAIN {disjoint}"))?;
    assert!(format!("{plan:?}").contains("Empty Result"), "{plan:?}");
    conn.query(&format!("PREPARE disjoint AS {disjoint}"))?;
    assert!(rows(&conn, "EXECUTE disjoint")?.is_empty());
    let both = join(&format!("['{d}/0.parquet','{d}/100.parquet']"));
    let expected = rows(&conn, "SELECT i FROM range(100,110) t(i)")?;
    assert_eq!(
        format!("{:?}", rows(&conn, &both)?),
        format!("{expected:?}")
    );
    std::fs::copy(dir.path().join("100.parquet"), dir.path().join("0.parquet"))?;
    assert_eq!(
        format!("{:?}", rows(&conn, "EXECUTE disjoint")?),
        format!("{expected:?}")
    );
    Ok(())
}

#[test]
fn prepared_statistics_follow_replaced_files() -> VortexResult<()> {
    let scan = "scandal_parquet";
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let path = dir.path().join("replace.parquet");
    let path = path.display();
    for (step, values) in ["(1), (2)", "(NULL), (90000)", "(NULL), (NULL)", "(7), (8)"]
        .into_iter()
        .enumerate()
    {
        let input = format!("SELECT 0 AS padding, x::INTEGER AS k FROM (VALUES {values}) t(x)");
        conn.query(&format!("COPY ({input}) TO '{path}' (FORMAT parquet)"))?;
        if step == 0 {
            conn.query(&format!(
                "PREPARE filtered AS SELECT k FROM {scan}('{path}') WHERE k > 50000 OR k IS NULL ORDER BY k"
            ))?;
            conn.query(&format!(
                "PREPARE counts AS SELECT COUNT(k), MIN(k), MAX(k) FROM {scan}('{path}')"
            ))?;
        }
        for (name, sql) in [
            (
                "filtered",
                "SELECT k FROM t WHERE k > 50000 OR k IS NULL ORDER BY k",
            ),
            ("counts", "SELECT COUNT(k), MIN(k), MAX(k) FROM t"),
        ] {
            let expected = rows(&conn, &format!("WITH t AS ({input}) {sql}"))?;
            let actual = rows(&conn, &format!("EXECUTE {name}"))?;
            assert_eq!(
                format!("{actual:?}"),
                format!("{expected:?}"),
                "{name} {values}"
            );
        }
    }
    Ok(())
}

#[test]
fn deferred_fetch_preserves_ties_filters_and_file_positions() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    conn.query("SET threads = 4")?;
    for format in ["vortex", "parquet"] {
        let mut files = Vec::new();
        for part in 0..2 {
            let input = file_rows(part);
            let path = dir.path().join(format!("part-{part}.{format}"));
            let path = path.display();
            if format == "parquet" {
                conn.query(&format!(
                    "COPY ({input}) TO '{path}' (ROW_GROUP_SIZE 20000)"
                ))?;
            } else {
                fixture(&conn, &input, &path.to_string())?;
            }
            files.push(input);
            conn.query(&format!(
                "CREATE OR REPLACE TABLE native AS {}",
                files.join(" UNION ALL ")
            ))?;
            let source = format!("scandal_{format}('{}/*.{format}')", dir.path().display());
            check_reduction(&conn, &source, "COUNT(*)", true)?;
            check_aggregate_plan(
                &conn,
                &source,
                "SELECT COUNT(*) FROM {t} WHERE cat = 3",
                true,
            )?;
            check_aggregate_plan(
                &conn,
                &source,
                "SELECT COUNT(*) FROM {t} WHERE id % 3 = 1",
                true,
            )?;
            let top = "SELECT s, val, id FROM {t} WHERE id >= 45000 AND (id % 3)::TINYINT = 1 ORDER BY abs(cat), id DESC LIMIT 10 OFFSET 3";
            let sql = top.replace("{t}", &source);
            let plan = rows(&conn, &format!("EXPLAIN (FORMAT JSON) {sql}"))?;
            // The narrowing cast leaves a residual. DuckDB ranks the computed key.
            let plan = format!("{plan:?}");
            assert!(plan.contains("HASH_JOIN"), "{sql}: {plan}");
            assert!(
                plan.contains("TOP_N") && plan.contains("FILTER"),
                "{sql}: {plan}"
            );
            if part == 0 {
                conn.query("SET debug_verify_serializer = true")?;
                assert_same(&conn, &source, top)?;
                conn.query("SET debug_verify_serializer = false")?;
            }
            for query in [
                top,
                "SELECT id, s FROM {t} WHERE s IS NOT NULL ORDER BY cat DESC, id LIMIT 1",
                "SELECT id, val, s FROM {t} ORDER BY s NULLS FIRST, id DESC LIMIT 9",
            ] {
                assert_same(&conn, &source, query)?;
            }
        }
    }
    Ok(())
}

#[test]
fn prepared_count_reopens_empty_and_nonempty_files() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let path = dir.path().join("changing.parquet");
    let path = path.display();
    for (iteration, count) in [0, 19, 0, 7].into_iter().enumerate() {
        conn.query(&format!(
            "COPY (SELECT * FROM range({count})) TO '{path}' (FORMAT parquet)"
        ))?;
        if iteration == 0 {
            conn.query(&format!(
                "PREPARE q AS SELECT COUNT(*) FROM scandal_parquet('{path}')"
            ))?;
            conn.query(&format!(
                "PREPARE totals AS SELECT COUNT(*), SUM(range) FROM scandal_parquet('{path}')"
            ))?;
        }
        let expected = rows(
            &conn,
            &format!("SELECT COUNT(*), SUM(range) FROM range({count})"),
        )?;
        let actual = rows(&conn, "EXECUTE totals")?;
        assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
        assert!(matches!(rows(&conn, "EXECUTE q")?[0][0], ExtractedValue::BigInt(n) if n == count));
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn common_subplans_share_only_identical_listings() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let root = dir.path().display();
    for (table, sql) in [
        (
            "facts",
            "SELECT nullif(i%97, 0) a, i%13 b FROM range(100000) t(i)",
        ),
        ("extra", "FROM facts WHERE b = 0"),
        ("dim", "SELECT i%97 a, i%9 c FROM range(194) t(i)"),
    ] {
        conn.query(&format!("CREATE TABLE {table} AS {sql}"))?;
        conn.query(&format!(
            "COPY {table} TO '{root}/{table}.parquet' (FORMAT parquet)"
        ))?;
    }
    // File revisions require both mtime and ctime to clear a clock tick.
    std::thread::sleep(Duration::from_secs(1));
    let query = |x: &str, y: &str, dim: &str| {
        let grouped =
            |fact| format!("(SELECT b, sum(c) n FROM {fact} f JOIN {dim} d USING (a) GROUP BY b)");
        format!(
            "SELECT * FROM (SELECT sum(n) FROM {}), (SELECT max(n) FROM {})",
            grouped(x),
            grouped(y)
        )
    };
    let native = |middle| format!("(FROM facts UNION ALL FROM {middle} UNION ALL FROM facts)");
    let files = |middle| {
        format!(
            "scandal_parquet(['{root}/facts.parquet', '{root}/{middle}.parquet', '{root}/facts.parquet'])"
        )
    };
    let dim = format!("scandal_parquet('{root}/dim.parquet')");
    // Equal endpoints, the files sampled at bind, do not make two listings equal.
    for (middle, scans) in [("extra", 2), ("facts", 3)] {
        let sql = query(&files("extra"), &files(middle), &dim);
        let plan = rows(&conn, &format!("EXPLAIN (FORMAT JSON) {sql}"))?;
        let ExtractedValue::Varchar(json) = &plan[0][1] else {
            return Err(vortex_err!("missing physical plan"));
        };
        let found = json.as_str().matches("SCANDAL_PARQUET").count();
        assert_eq!(found, scans, "{middle}: {plan:?}");
        let expected = rows(&conn, &query(&native("extra"), &native(middle), "dim"))?;
        assert_eq!(format!("{:?}", rows(&conn, &sql)?), format!("{expected:?}"));
    }
    Ok(())
}

#[test]
fn common_subplans_distinguish_pushed_filters() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    conn.query(
        "CREATE TABLE native AS SELECT (i - 50)::DECIMAL(15,2) AS balance FROM range(101) t(i)",
    )?;
    let path = dir.path().join("balances.parquet");
    let path = path.display();
    conn.query(&format!("COPY native TO '{path}' (FORMAT parquet)"))?;

    conn.query("SET debug_verify_serializer=true")?;
    // Let the pinned reader trust the version, so only the pushed filters
    // can distinguish these branches to the common-subplan optimizer.
    File::open(path.to_string())?.set_modified(SystemTime::now() - Duration::from_secs(5))?;
    // Reduced TPC-H Q22. DuckDB can share the two aggregates if the scan's serialized
    // identity omits the pushed comparison, returning 25.5 twice instead of 0 and 25.5.
    assert_same(
        &conn,
        &format!("scandal_parquet('{path}')"),
        "SELECT avg(balance) FROM {t} WHERE balance > 0.00
         UNION ALL SELECT avg(balance) FROM {t} ORDER BY 1",
    )?;

    // Equal cardinalities hide accidental reuse unless the branch and its values stay paired.
    let query = "SELECT 1 AS tag, balance FROM {t} WHERE balance BETWEEN -30.00 AND -21.00
                 UNION ALL
                 SELECT 2 AS tag, balance FROM {t} WHERE balance BETWEEN 11.00 AND 20.00
                 ORDER BY tag, balance";
    let sql = query.replace("{t}", &format!("scandal_parquet('{path}')"));
    let tagged = |sql: &str| -> VortexResult<Vec<(i32, i128)>> {
        rows(&conn, sql)?
            .into_iter()
            .map(|row| match row.as_slice() {
                [
                    ExtractedValue::Integer(tag),
                    ExtractedValue::Decimal(15, 2, cents),
                ] => Ok((*tag, *cents)),
                _ => Err(vortex_err!(
                    "expected integer and decimal(15,2), got {row:?}"
                )),
            })
            .collect()
    };
    let expected = tagged(&query.replace("{t}", "native"))?;
    assert_eq!(expected.len(), 20);
    let explain = rows(&conn, &format!("EXPLAIN (FORMAT JSON) {sql}"))?;
    let plan = explain
        .iter()
        .find_map(|row| match row.as_slice() {
            [ExtractedValue::Varchar(key), ExtractedValue::Varchar(json)]
                if key.as_str() == "physical_plan" =>
            {
                Some(json.as_str())
            }
            _ => None,
        })
        .ok_or_else(|| vortex_err!("missing physical plan: {explain:?}"))?;
    assert_eq!(plan.matches("\"Filters\"").count(), 2, "{plan}");
    assert_eq!(tagged(&sql)?, expected, "optimizer enabled");
    conn.query("PRAGMA disable_optimizer")?;
    assert_eq!(tagged(&sql)?, expected, "optimizer disabled");
    Ok(())
}

#[test]
fn remote_footer_reuse_respects_connection_query_and_validator() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    if let Err(e) = conn.query("LOAD httpfs") {
        eprintln!("skipping HTTP table scans: httpfs is not installed ({e})");
        return Ok(());
    }
    conn.query("SET GLOBAL enable_external_file_cache = false")?;
    let server = FileServer::start(dir.path().to_owned())?;
    let replace = |file: &str, n: i64| -> VortexResult<()> {
        let path = dir.path().join(file);
        conn.query(&format!(
            "COPY (SELECT i FROM range({n}) t(i)) TO '{}' (FORMAT parquet)",
            path.display()
        ))?;
        Ok(())
    };
    let check = |client: &ConnectionRef, sql: &str, count: i64, gets: usize| -> VortexResult<()> {
        server.gets.store(0, Ordering::Relaxed);
        server.heads.store(0, Ordering::Relaxed);
        let actual = rows(client, sql)?;
        let expected = rows(client, &format!("SELECT {count}::BIGINT"))?;
        assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
        assert_eq!(server.heads.load(Ordering::Relaxed), 1, "{sql}");
        assert_eq!(server.gets.load(Ordering::Relaxed), gets, "{sql}");
        Ok(())
    };
    let sql = |file: &str| {
        format!(
            "SELECT COUNT(*) FROM scandal_parquet('http://{}/{file}')",
            server.addr
        )
    };
    replace("strong.parquet", 27)?;
    let strong = sql("strong.parquet");
    check(&conn, &strong, 27, 1)?;
    check(&conn, &strong, 27, 0)?;
    let other = db.connect()?;
    check(&other, &strong, 27, 1)?;
    conn.query("BEGIN")?;
    conn.query(&format!("PREPARE bound AS {strong}"))?;
    replace("strong.parquet", 41)?;
    check(&conn, "EXECUTE bound", 41, 1)?;
    conn.query("COMMIT")?;
    // EXECUTE rebound and cached the new footer. Revalidate it with HEAD.
    check(&conn, &strong, 41, 0)?;
    replace("strong.parquet", 53)?;
    check(&conn, &strong, 53, 1)?;
    check(&conn, &strong, 53, 0)?;
    for file in ["weak.parquet", "untagged.parquet"] {
        replace(file, 5)?;
        // The read needs a stable remote version even when cache reuse is disabled.
        let result = conn.query(&sql(file));
        assert!(
            result
                .expect_err("missing strong validator")
                .to_string()
                .contains("stable version")
        );
    }
    Ok(())
}

#[test]
fn scan_selectivity_respects_nulls_dates_and_decimal_units() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    scandal_duckdb::initialize(&db)?;
    let path = dir.path().join("ranges.parquet");
    let path = path.display();
    conn.query("CREATE TABLE native AS SELECT i AS k, DATE '1999-12-01' + i::INT d, (i-500)::DECIMAL(12,2) / 100 AS price_raw, (CASE WHEN i%4 <> 0 THEN i END) AS nullable_key, 'x' || i::VARCHAR AS label FROM range(1000) t(i)")?;
    conn.query("ALTER TABLE native ALTER price_raw TYPE DECIMAL(12,2)")?;
    conn.query(&format!("COPY native TO '{path}' (FORMAT parquet)"))?;
    let source = format!("scandal_parquet('{path}')");
    for (predicate, estimate) in [
        ("d < DATE '1999-12-11'", "~10 rows"),
        ("price_raw >= -0.05 AND price_raw < 0.05", "~10 rows"),
        ("nullable_key IS NOT NULL", "~750 rows"),
        ("label NOT LIKE '%4%5%'", "~800 rows"),
        ("k < 10 OR k >= 990", "~20 rows"),
    ] {
        let sql = format!("SELECT k FROM {{t}} WHERE {predicate} ORDER BY k");
        let explain = format!("EXPLAIN {}", sql.replace("{t}", &source));
        let plan = format!("{:?}", rows(&conn, &explain)?);
        assert!(plan.contains(estimate), "{predicate}: {plan}");
        assert_same(&conn, &source, &sql)?;
    }
    Ok(())
}

#[test]
fn multi_file_count_star_through_view_pushes_aggregate() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for (file, n) in [(0, 100), (1, 250), (2, 400)] {
        let path = dir.path().join(format!("part_{file}.vortex"));
        fixture(
            &conn,
            &format!("SELECT i::BIGINT AS id FROM range({n}) t(i)"),
            &format!("{}", path.display()),
        )?;
    }
    conn.query(&format!(
        "CREATE VIEW hits AS SELECT * FROM scandal_vortex('{}/part_*.vortex')",
        dir.path().display()
    ))?;
    let explain = format!("{:?}", rows(&conn, "EXPLAIN SELECT COUNT(*) FROM hits")?);
    assert!(
        explain.contains("count(*)"),
        "expected pushed count(*) aggregate in plan:\n{explain}"
    );
    assert!(
        !explain.contains("UNGROUPED_AGGREGATE"),
        "expected UNGROUPED_AGGREGATE to be eliminated by pushdown:\n{explain}"
    );
    assert_eq!(
        format!("{:?}", rows(&conn, "SELECT COUNT(*) FROM hits")?),
        format!("{:?}", rows(&conn, "SELECT 750::BIGINT")?)
    );
    Ok(())
}

#[test]
fn multi_file_octet_length_pushes_byte_length() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for (file, prefix) in [(0, "a"), (1, "abcd")] {
        let path = dir.path().join(format!("part_{file}.vortex"));
        fixture(
            &conn,
            &format!(
                "SELECT (i % 7)::INTEGER AS cid, CASE WHEN i % 5 = 0 THEN '' ELSE '{prefix}-' || (i % 13)::VARCHAR END AS url FROM range(200) t(i)"
            ),
            &format!("{}", path.display()),
        )?;
    }
    conn.query(&format!(
        "CREATE VIEW hits AS SELECT * FROM scandal_vortex('{}/part_*.vortex')",
        dir.path().display()
    ))?;
    let sql = "SELECT cid, AVG(strlen(url)) AS l, COUNT(*) AS c FROM hits WHERE url <> '' GROUP BY cid ORDER BY cid";
    let explain = format!("{:?}", rows(&conn, &format!("EXPLAIN {sql}"))?);
    assert!(
        explain.contains("byte_length"),
        "expected pushed byte_length projection in plan:\n{explain}"
    );
    conn.query(
        "CREATE TABLE native AS SELECT (i % 7)::INTEGER AS cid, CASE WHEN i % 5 = 0 THEN '' ELSE 'a-' || (i % 13)::VARCHAR END AS url FROM range(200) t(i) UNION ALL SELECT (i % 7)::INTEGER AS cid, CASE WHEN i % 5 = 0 THEN '' ELSE 'abcd-' || (i % 13)::VARCHAR END AS url FROM range(200) t(i)"
    )?;
    assert_eq!(
        format!("{:?}", rows(&conn, sql)?),
        format!(
            "{:?}",
            rows(
                &conn,
                "SELECT cid, AVG(strlen(url)) AS l, COUNT(*) AS c FROM native WHERE url <> '' GROUP BY cid ORDER BY cid"
            )?
        )
    );
    Ok(())
}

#[test]
fn distinct_estimates_unlock_partial_aggregate_below_join() -> VortexResult<()> {
    let scan = "scandal_parquet";
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let cust = dir.path().join("customer.parquet");
    let orders = dir.path().join("orders.parquet");
    conn.query(&format!(
        "COPY (SELECT i::INTEGER AS c_custkey FROM range(1, 2001) t(i)) TO '{}' (FORMAT parquet)",
        cust.display()
    ))?;
    conn.query(&format!(
        "COPY (SELECT i::INTEGER AS o_orderkey, ((i % 2000) + 1)::INTEGER AS o_custkey \
         FROM range(1, 20001) t(i)) TO '{}' (FORMAT parquet)",
        orders.display()
    ))?;
    let sql = format!(
        "SELECT c_count, COUNT(*) AS custdist FROM (\
            SELECT c_custkey, COUNT(o_orderkey) AS c_count \
            FROM {scan}('{}') LEFT OUTER JOIN {scan}('{}') \
            ON c_custkey = o_custkey \
            GROUP BY c_custkey\
         ) t GROUP BY c_count ORDER BY custdist DESC, c_count DESC",
        cust.display(),
        orders.display()
    );
    let explain = rows(&conn, &format!("EXPLAIN {sql}"))?;
    let plan_text = format!("{explain:?}");
    // At most 2,000 distinct keys in 20,000 rows let DuckDB group the orders
    // before the join, as well as after it and in the outer query.
    let groups = plan_text.matches("Group By").count();
    assert!(groups >= 3, "found {groups}:\n{plan_text}");
    let actual = rows(&conn, &sql)?;
    let expected = rows(&conn, "SELECT 10::BIGINT, 2000::BIGINT")?;
    assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
    Ok(())
}

#[test]
fn grouped_and_distinct_aggregate_pushdown_matches_native() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    write_files(&conn, dir.path())?;

    let vx = format!("scandal_vortex('{}/*.vortex')", dir.path().display());
    let pq = format!("scandal_parquet('{}/*.parquet')", dir.path().display());

    // All-NULL and empty edge cases (kept in a separate directory from the `*.vortex` glob).
    let edge_dir = dir.path().join("edges");
    std::fs::create_dir(&edge_dir).map_err(|e| vortex_err!("mkdir: {e}"))?;
    conn.query("CREATE TABLE all_null AS SELECT i::INTEGER AS g, NULL::INTEGER AS v, NULL::VARCHAR AS s FROM range(0, 50) t(i)")?;
    let all_null_vx = edge_dir.join("all_null.vortex");
    fixture(
        &conn,
        "SELECT * FROM all_null",
        &format!("{}", all_null_vx.display()),
    )?;
    conn.query("CREATE TABLE empty_t (g INTEGER, v INTEGER, s VARCHAR)")?;
    let empty_vx = edge_dir.join("empty.vortex");
    fixture(
        &conn,
        "SELECT * FROM empty_t",
        &format!("{}", empty_vx.display()),
    )?;

    let queries = [
        // Ungrouped COUNT(DISTINCT ...) (ClickBench Q4 / Q5 shape)
        "SELECT COUNT(DISTINCT s) FROM {t}",
        "SELECT COUNT(DISTINCT cat) FROM {t}",
        "SELECT COUNT(DISTINCT id) FROM {t}",
        // SELECT DISTINCT
        "SELECT DISTINCT cat FROM {t} ORDER BY cat",
        "SELECT DISTINCT cat, s FROM {t} ORDER BY cat, s NULLS FIRST LIMIT 25",
        // GROUP BY with COUNT(*), COUNT(col), SUM, MIN, MAX, AVG (signed int & float)
        "SELECT cat, COUNT(*) AS c, COUNT(s) AS cs, SUM(cat) AS sc, MIN(cat) AS mn, MAX(cat) AS mx, AVG(cat) AS av FROM {t} GROUP BY cat ORDER BY cat",
        "SELECT cat, SUM(val) AS sv, MAX(val) AS mv, AVG(val) AS av FROM {t} GROUP BY cat ORDER BY cat",
        // GROUP BY with HAVING + ORDER BY + LIMIT
        "SELECT cat, COUNT(*) AS c FROM {t} WHERE s IS NOT NULL GROUP BY cat HAVING COUNT(*) > 25000 ORDER BY c DESC, cat LIMIT 5",
        // GROUP BY + COUNT(DISTINCT ...) alone and mixed with other aggregates
        "SELECT cat, COUNT(DISTINCT s) AS ds FROM {t} GROUP BY cat ORDER BY cat",
        "SELECT cat, COUNT(*) AS c, SUM(cat) AS sc, AVG(val) AS av, COUNT(DISTINCT s) AS ds FROM {t} GROUP BY cat ORDER BY cat",
        // Projection between aggregate and scan (ClickBench Q27 & Q34 shapes)
        "SELECT cat, AVG(strlen(s)) AS l, COUNT(*) AS c FROM {t} WHERE s IS NOT NULL GROUP BY cat ORDER BY cat",
        "SELECT 1, s, COUNT(*) AS c FROM {t} GROUP BY 1, s ORDER BY c DESC, s NULLS FIRST LIMIT 10",
    ];

    for source in [&vx, &pq] {
        for q in queries {
            assert_same(&conn, source, q)?;
        }
    }

    // The scan can also deduplicate the (cat, s) pairs below COUNT(DISTINCT).
    for (q, expect_pushed, expect_measures) in [
        ("SELECT COUNT(DISTINCT s) FROM {t}", true, false),
        ("SELECT DISTINCT cat FROM {t}", true, false),
        (
            "SELECT cat, COUNT(*), SUM(cat), AVG(val), MIN(cat), MAX(cat) FROM {t} GROUP BY cat",
            true,
            true,
        ),
        (
            "SELECT cat, COUNT(DISTINCT s) FROM {t} GROUP BY cat",
            true,
            false,
        ),
    ] {
        let explain = format!(
            "{:?}",
            rows(&conn, &format!("EXPLAIN {}", q.replace("{t}", &vx)))?
        );
        assert_eq!(
            explain.contains("Grouped Keys"),
            expect_pushed,
            "unexpected Grouped Keys pushdown={expect_pushed} in EXPLAIN for `{q}`:\n{explain}"
        );
        if expect_measures {
            assert!(
                explain.contains("Grouped Measures"),
                "expected Grouped Measures pushdown in EXPLAIN for `{q}`:\n{explain}"
            );
        }
    }

    // All-NULL and empty table parity.
    for (native_t, path) in [("all_null", &all_null_vx), ("empty_t", &empty_vx)] {
        let src = format!("scandal_vortex('{}')", path.display());
        for q in [
            "SELECT COUNT(DISTINCT s) FROM {t}",
            "SELECT COUNT(DISTINCT v) FROM {t}",
            "SELECT g, COUNT(*), COUNT(v), SUM(v), MIN(v), MAX(v), AVG(v) FROM {t} GROUP BY g ORDER BY g",
        ] {
            let expected = rows(&conn, &q.replace("{t}", native_t))?;
            let actual = rows(&conn, &q.replace("{t}", &src))?;
            assert_eq!(
                format!("{actual:?}"),
                format!("{expected:?}"),
                "{native_t} differs on `{q}`"
            );
        }
    }

    Ok(())
}

#[test]
fn grouped_avg_bigint_and_q27_shape_matches_native() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;

    // Use wide i32 counter_id values (beyond compressed_materialization narrowing)
    // and include NULLs, empty strings, all-NULL group, and large i64 values.
    conn.query(
        "CREATE TABLE q27_data AS
         SELECT
             CASE (i % 5)
                 WHEN 0 THEN -2000000000::INTEGER
                 WHEN 1 THEN 0::INTEGER
                 WHEN 2 THEN 123456789::INTEGER
                 WHEN 3 THEN 2000000000::INTEGER
                 ELSE NULL::INTEGER
             END AS counter_id,
             CASE
                 WHEN i % 7 = 0 THEN ''
                 WHEN i % 11 = 0 THEN NULL
                 ELSE repeat('a', (i % 200)::INTEGER)
             END AS url,
             CASE
                 WHEN (i % 5) = 3 THEN NULL::BIGINT
                 WHEN i % 4 = 0 THEN 9223372036854775807::BIGINT
                 WHEN i % 4 = 1 THEN (-9223372036854775807::BIGINT - 1::BIGINT)
                 WHEN i % 4 = 2 THEN 9007199254740993::BIGINT
                 ELSE NULL::BIGINT
             END AS big_v
         FROM range(0, 5000) t(i)",
    )?;
    let q27_vx = dir.path().join("q27.vortex");
    fixture(
        &conn,
        "SELECT * FROM q27_data",
        &format!("{}", q27_vx.display()),
    )?;
    let empty_vx = dir.path().join("q27_empty.vortex");
    conn.query("CREATE TABLE q27_empty (counter_id INTEGER, url VARCHAR, big_v BIGINT)")?;
    fixture(
        &conn,
        "SELECT * FROM q27_empty",
        &format!("{}", empty_vx.display()),
    )?;

    let q27 = "SELECT counter_id, AVG(STRLEN(url)) AS l, COUNT(*) AS c \
               FROM {t} WHERE url <> '' GROUP BY counter_id HAVING COUNT(*) > 50 \
               ORDER BY l DESC NULLS LAST, counter_id NULLS LAST LIMIT 25";
    let q_big = "SELECT counter_id, AVG(big_v) AS av, COUNT(*) AS c \
                 FROM {t} GROUP BY counter_id ORDER BY counter_id NULLS LAST";

    for (native_t, path) in [("q27_data", &q27_vx), ("q27_empty", &empty_vx)] {
        let src = format!("scandal_vortex('{}')", path.display());
        for q in [q27, q_big] {
            let expected = rows(&conn, &q.replace("{t}", native_t))?;
            let actual = rows(&conn, &q.replace("{t}", &src))?;
            assert_eq!(
                format!("{actual:?}"),
                format!("{expected:?}"),
                "{native_t} differs on `{q}`"
            );
        }
    }

    let src = format!("scandal_vortex('{}')", q27_vx.display());
    for q in [q27, q_big] {
        let explain = format!(
            "{:?}",
            rows(&conn, &format!("EXPLAIN {}", q.replace("{t}", &src)))?
        );
        assert!(
            explain.contains("Grouped Keys") && explain.contains("Grouped Measures"),
            "expected Grouped Keys + Grouped Measures pushdown in EXPLAIN for `{q}`:\n{explain}"
        );
    }

    Ok(())
}

#[test]
fn distinct_pushdown_preserves_column_order_and_bindings() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;

    conn.query(
        "CREATE TABLE distinct_t AS
         SELECT
             (i % 7)::INTEGER AS a,
             (i % 11)::INTEGER AS b
         FROM range(0, 500) t(i)",
    )?;
    let vx_path = dir.path().join("distinct_t.vortex");
    fixture(
        &conn,
        "SELECT * FROM distinct_t",
        &format!("{}", vx_path.display()),
    )?;

    let src = format!("scandal_vortex('{}')", vx_path.display());
    for q in [
        "SELECT DISTINCT a FROM {t} WHERE b = 5 ORDER BY a",
        "SELECT DISTINCT b, a FROM {t} ORDER BY b, a",
        "SELECT DISTINCT a + 1 AS x, b FROM {t} ORDER BY x, b",
    ] {
        let expected = rows(&conn, &q.replace("{t}", "distinct_t"))?;
        let actual = rows(&conn, &q.replace("{t}", &src))?;
        assert_eq!(
            format!("{actual:?}"),
            format!("{expected:?}"),
            "distinct mismatch on `{q}`"
        );
    }

    Ok(())
}

#[test]
fn grouped_avg_all_null_under_ieee_floating_point_ops_returns_null() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;

    conn.query("SET ieee_floating_point_ops = true")?;
    conn.query(
        "CREATE TABLE avg_null_t AS
         SELECT
             (i % 3)::INTEGER AS g,
             CASE WHEN (i % 3) = 1 THEN NULL::DOUBLE ELSE (i * 0.5)::DOUBLE END AS f64_v,
             CASE WHEN (i % 3) = 1 THEN NULL::INTEGER ELSE (i % 17)::INTEGER END AS i32_v,
             CASE WHEN (i % 3) = 1 THEN NULL::BIGINT ELSE (i * 10)::BIGINT END AS i64_v
         FROM range(0, 300) t(i)",
    )?;
    let vx_path = dir.path().join("avg_null_t.vortex");
    fixture(
        &conn,
        "SELECT * FROM avg_null_t",
        &format!("{}", vx_path.display()),
    )?;

    let src = format!("scandal_vortex('{}')", vx_path.display());
    for q in [
        "SELECT g, AVG(f64_v) AS av FROM {t} GROUP BY g ORDER BY g",
        "SELECT g, AVG(i32_v) AS av FROM {t} GROUP BY g ORDER BY g",
        "SELECT g, AVG(i64_v) AS av FROM {t} GROUP BY g ORDER BY g",
    ] {
        let expected = rows(&conn, &q.replace("{t}", "avg_null_t"))?;
        let actual = rows(&conn, &q.replace("{t}", &src))?;
        assert_eq!(
            format!("{actual:?}"),
            format!("{expected:?}"),
            "AVG mismatch under ieee_floating_point_ops=true on `{q}`"
        );
    }

    Ok(())
}

#[test]
fn grouped_topn_dynamic_filter_does_not_misindex_physical_columns() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;

    // Physical column 0 (`order_key: INTEGER`) differs in both domain and type from the
    // grouped key columns (`ship_day: SMALLINT`, `flag: VARCHAR`). `ORDER BY ... LIMIT`
    // installs Top-N dynamic filters on output slot 0; rewritten grouped GETs must not
    // apply those filters against physical column 0.
    conn.query(
        "CREATE TABLE topn_grp_t AS
         SELECT
             (i + 1000)::INTEGER AS order_key,
             ((i % 200) - 50)::SMALLINT AS ship_day,
             CASE (i % 3) WHEN 0 THEN 'A' WHEN 1 THEN 'B' ELSE 'C' END AS flag
         FROM range(0, 6000) t(i)",
    )?;
    let vx_path = dir.path().join("topn_grp_t.vortex");
    fixture(
        &conn,
        "SELECT * FROM topn_grp_t",
        &format!("{}", vx_path.display()),
    )?;

    let src = format!("scandal_vortex('{}')", vx_path.display());
    let sql = "SELECT ship_day, flag, COUNT(*) AS c \
               FROM {t} WHERE order_key <= 4000 \
               GROUP BY ship_day, flag \
               ORDER BY ship_day, flag \
               LIMIT 15";
    let expected = rows(&conn, &sql.replace("{t}", "topn_grp_t"))?;
    let actual = rows(&conn, &sql.replace("{t}", &src))?;
    assert_eq!(format!("{actual:?}"), format!("{expected:?}"));

    Ok(())
}

#[test]
fn sparse_join_filters_on_logical_keys() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=2")?;
    for (name, key) in [
        ("strings", "md5(i::VARCHAR)"),
        ("date", "DATE '2000-01-01' + (i * 1000)::INT"),
        ("decimal", "(i * 10000)::DECIMAL(18,2)"),
    ] {
        let path = dir.path().join(format!("{name}.parquet"));
        let path = path.display();
        conn.query(&format!(
            "CREATE OR REPLACE TABLE native AS SELECT i AS payload,
             CASE WHEN i % 127 <> 0 THEN {key} END AS k FROM range(500000) t(i)"
        ))?;
        conn.query(&format!("COPY native TO '{path}' (FORMAT parquet)"))?;
        conn.query("CREATE OR REPLACE TABLE build AS SELECT k FROM native WHERE payload % 37 = 0")?;
        let source = format!("scandal_parquet('{path}')");
        let sql = "SELECT count(*), sum(payload) FROM {t} p JOIN build USING(k)";
        assert_same(&conn, &source, sql)?;
        let marker = "BF";
        let scanned = join_filter_rows(&conn, "parquet", &sql.replace("{t}", &source), marker)?;
        assert!(scanned < 250000, "{name} emitted {scanned} probe rows");
    }
    Ok(())
}

#[test]
fn filter_slots_survive_projection_and_grouping() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let file = dir.path().join("slots.parquet");
    let path = file.display();
    conn.query("CREATE TABLE native AS SELECT i AS payload, i%71 AS b, CASE WHEN i%13<>0 THEN i%79 END AS a FROM range(80000) t(i)")?;
    conn.query(&format!("COPY native TO '{path}' (FORMAT parquet)"))?;
    let source = format!("scandal_parquet('{path}')");
    for sql in [
        "SELECT payload FROM {t} WHERE a<b AND b<40 ORDER BY payload LIMIT 17",
        "SELECT a, sum(payload) FROM {t} WHERE b<a GROUP BY a ORDER BY a LIMIT 9",
        "SELECT * FROM (SELECT b, sum(payload) AS s FROM {t} GROUP BY b) JOIN range(8) r(k) ON b=k ORDER BY b",
        "SELECT * FROM (SELECT a, sum(b) AS s FROM {t} GROUP BY a) JOIN range(30000,40000) r(k) ON s=k ORDER BY a",
    ] {
        assert_same(&conn, &source, sql)?;
    }
    Ok(())
}

#[test]
fn canonical_extrema_ignore_nan_sign_and_keep_all_nan_groups() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let file = dir.path().join("extrema.parquet");
    let path = file.display();
    conn.query(
        "CREATE TABLE native AS SELECT i%3 AS k,
        CASE WHEN k=0 THEN NULL WHEN k=1 OR i%2=1 THEN -'NaN'::DOUBLE ELSE i::DOUBLE END AS x,
        x::FLOAT AS y FROM range(30000) t(i)",
    )?;
    conn.query(&format!(
        "COPY native TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE 2048)"
    ))?;
    let source = format!("scandal_parquet('{path}')");
    check_reduction(&conn, &source, "min(x), max(x), min(y), max(y)", true)?;
    assert_same(
        &conn,
        &source,
        "SELECT k, min(x), max(x), min(y), max(y) FROM {t} GROUP BY k ORDER BY k",
    )
}

#[test]
fn computed_outputs_respect_nulls_guards_and_storage_filters() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let file = dir.path().join("project.parquet");
    let path = file.display();
    conn.query("CREATE TABLE native AS SELECT i, i::DOUBLE AS a, CASE WHEN i%5>0 THEN i::DOUBLE/2 END AS b FROM range(3000) t(i)")?;
    conn.query(&format!("COPY native TO '{path}' (FORMAT parquet)"))?;
    let source = format!("scandal_parquet('{path}')");
    let sql = "SELECT a*b+b AS x, a>b AS flag FROM {t} WHERE a>3";
    let plan = rows(
        &conn,
        &format!("EXPLAIN (FORMAT JSON) {}", sql.replace("{t}", &source)),
    )?;
    let plan = format!("{plan:?}");
    assert!(
        plan.contains("Filters") && !plan.contains("scandal.duckdb.scalar"),
        "{plan}"
    );
    assert_same(&conn, &source, &format!("{sql} ORDER BY x,flag"))?;
    let native = "SELECT a>b AS flag, b IS NULL AS missing FROM {t} WHERE a>3";
    let plan = rows(
        &conn,
        &format!("EXPLAIN (FORMAT JSON) {}", native.replace("{t}", &source)),
    )?;
    assert!(format!("{plan:?}").contains("expr_3"), "{plan:?}");
    assert_same(&conn, &source, &format!("{native} ORDER BY ALL"))?;
    assert_same(
        &conn,
        &source,
        "SELECT CASE WHEN i<128 THEN i::TINYINT END, TRY_CAST(i AS TINYINT) FROM {t} ORDER BY i",
    )?;
    assert!(
        conn.query(&format!("SELECT i::TINYINT FROM {source}"))
            .is_err()
    );
    Ok(())
}

#[test]
fn insertion_order_spans_parallel_batches_and_export_slices() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=4")?;
    conn.query("SET preserve_insertion_order=true")?;
    let file = dir.path().join("ordered.parquet");
    let path = file.display();
    conn.query(&format!("COPY (SELECT i, i%3 AS k FROM range(600000) t(i)) TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE 8192)"))?;
    let before = NATIVE_IO_STATS.scan_workers.load(Ordering::Relaxed);
    conn.query(&format!(
        "CREATE TABLE ordered AS SELECT i FROM scandal_parquet('{path}') WHERE k=1"
    ))?;
    let defects = rows(&conn, "SELECT count(*) FROM ordered WHERE i<>rowid*3+1")?;
    assert_eq!(format!("{defects:?}"), "[[BigInt(0)]]");
    assert!(NATIVE_IO_STATS.scan_workers.load(Ordering::Relaxed) - before > 1);
    Ok(())
}

#[test]
fn nul_in_bound_string() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let file = dir.path().join("literal.parquet");
    conn.query(
        "CREATE TABLE native AS SELECT * FROM (VALUES (0,'a'), (1,'a'||chr(0)||'b')) t(i,s)",
    )?;
    conn.query(&format!("COPY native TO '{}'", file.display()))?;
    assert_same(
        &conn,
        &format!("scandal_parquet('{}')", file.display()),
        "SELECT i, s = ('a' || chr(0) || 'b') FROM {t} ORDER BY i",
    )?;
    Ok(())
}

#[test]
fn only_the_owning_database_counts_cached_storage() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    let other = Database::open_in_memory()?;
    let conn = db.connect()?;
    let peer = other.connect()?;
    let usage = "SELECT memory_usage_bytes FROM duckdb_memory() WHERE tag='EXTENSION'";
    let before = rows(&peer, usage)?;
    let session = db.scan_allocator(VortexSession::empty());
    let allocate = || BufferMut::<u8>::with_capacity_in(524288, session.allocator());
    drop(allocate());
    let after = rows(&conn, usage)?;
    assert!(matches!(after[0][0], ExtractedValue::BigInt(n) if n>=524288));
    assert_eq!(format!("{before:?}"), format!("{:?}", rows(&peer, usage)?));
    let held = allocate();
    assert_eq!(format!("{before:?}"), format!("{:?}", rows(&conn, usage)?));
    drop(conn);
    drop(db);
    drop(held);
    Ok(())
}

#[test]
fn position_equality_join_reads_only_requested_rows() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let path = dir.path().join("join.parquet");
    let path = path.display();
    conn.query(&format!(
        "COPY (SELECT i + 10 AS x FROM range(100000) t(i)) TO '{path}'"
    ))?;
    let table = format!("scandal_parquet('{path}', position='addr') t");
    let keys =
        "(SELECT i::UBIGINT AS p, s FROM (VALUES (6,1),(1,2),(6,3),(NULL,4),(100000,5)) v(i,s)) k";
    let expected = rows(
        &conn,
        "VALUES (16::BIGINT,6::UBIGINT,1), (11,1,2), (16,6,3)",
    )?;
    for from in [
        format!("{table} JOIN {keys}"),
        format!("{keys} JOIN {table}"),
    ] {
        let sql = format!("SELECT x,addr,s FROM {from} ON addr=p ORDER BY s");
        let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {sql}"))?);
        assert!(plan.to_lowercase().contains("take"), "{plan}");
        assert_eq!(format!("{:?}", rows(&conn, &sql)?), format!("{expected:?}"));
    }
    Ok(())
}

#[test]
fn suffix_filter_pushdown_matches_native() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let path = dir.path().join("suffix.parquet");
    let path = path.display();
    conn.query(
        "CREATE TABLE native AS SELECT * FROM (VALUES
            (1, 'alpha_end'),
            (2, 'beta%end'),
            (3, 'gamma\\end'),
            (4, 'delta_END'),
            (5, 'end_not_suffix'),
            (6, 'café_λ'),
            (7, ''),
            (8, 'trailing%'),
            (9, 'trailing\\'),
            (10, NULL)
        ) t(id, s)",
    )?;
    conn.query(&format!("COPY native TO '{path}' (FORMAT parquet)"))?;
    let source = format!("scandal_parquet('{path}')");
    for sql in [
        "SELECT id, s FROM {t} WHERE suffix(s, '_end') ORDER BY id",
        "SELECT id, s FROM {t} WHERE suffix(s, '%end') ORDER BY id",
        "SELECT id, s FROM {t} WHERE suffix(s, '\\end') ORDER BY id",
        "SELECT id, s FROM {t} WHERE suffix(s, 'end') ORDER BY id",
        "SELECT id, s FROM {t} WHERE suffix(s, '') ORDER BY id",
        "SELECT id, s FROM {t} WHERE suffix(s, '%') ORDER BY id",
        "SELECT id, s FROM {t} WHERE suffix(s, '\\') ORDER BY id",
        "SELECT id, s FROM {t} WHERE suffix(s, 'é_λ') ORDER BY id",
    ] {
        assert_same(&conn, &source, sql)?;
    }
    assert!(
        rows(
            &conn,
            &format!("SELECT id, s FROM {source} WHERE suffix(s, NULL) ORDER BY id")
        )?
        .is_empty()
    );
    let plan = format!(
        "{:?}",
        rows(
            &conn,
            &format!("EXPLAIN SELECT id, s FROM {source} WHERE suffix(s, '_end')")
        )?
    );
    assert!(
        plan.contains("like") && !plan.contains("scandal.duckdb.scalar"),
        "expected native like pushdown for suffix, got: {plan}"
    );
    Ok(())
}

#[test]
fn date_join_prf_prunes_zones() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=2")?;
    let path = dir.path().join("date_prf.parquet");
    let path = path.display();
    // Span pre-1970 negative dates and post-1970 positive dates, plus NULLs.
    conn.query(
        "CREATE OR REPLACE TABLE native AS
         SELECT i AS payload,
                CASE WHEN i % 101 = 0 THEN NULL
                     ELSE DATE '1965-01-01' + (i // 100)::INT END AS d
         FROM range(200000) t(i)",
    )?;
    conn.query(&format!(
        "COPY native TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE 10000)"
    ))?;
    // Match only one pre-1970 zone and one post-1970 zone out of 20 row groups.
    conn.query(
        "CREATE OR REPLACE TABLE build AS
         SELECT DATE '1965-01-01' + k::INT AS d FROM (VALUES (5), (1995)) t(k)",
    )?;
    let source = format!("scandal_parquet('{path}')");
    let sql = "SELECT count(*), sum(payload) FROM {t} p JOIN build USING(d)";
    assert_same(&conn, &source, sql)?;
    let analyze = |q: &str| -> VortexResult<String> {
        let plan = rows(&conn, &format!("EXPLAIN (ANALYZE, FORMAT JSON) {q}"))?;
        let Some(ExtractedValue::Varchar(json)) = plan.first().and_then(|row| row.get(1)) else {
            return Err(vortex_err!("missing analyzed plan: {plan:?}"));
        };
        Ok(json.as_str().to_owned())
    };
    let extract_u64 = |json: &str, key: &str| -> VortexResult<u64> {
        let needle = format!("\"{key}\": \"");
        let rest = json
            .split_once(&needle)
            .ok_or_else(|| vortex_err!("missing {key} in plan: {json}"))?
            .1;
        rest.split_once('"')
            .and_then(|(v, _)| v.parse::<u64>().ok())
            .ok_or_else(|| vortex_err!("invalid {key} in plan: {json}"))
    };
    let full_json = analyze(&format!("SELECT count(d), sum(payload) FROM {source}"))?;
    let prf_json = analyze(&sql.replace("{t}", &source))?;
    assert!(prf_json.contains(" IN PRF("), "{prf_json}");
    let full_decoded = extract_u64(&full_json, "bytes_decoded")?;
    let prf_decoded = extract_u64(&prf_json, "bytes_decoded")?;
    assert!(
        prf_decoded * 4 < full_decoded,
        "expected DATE PRF to prune >75% of decoded bytes: prf={prf_decoded}, full={full_decoded}"
    );
    Ok(())
}
