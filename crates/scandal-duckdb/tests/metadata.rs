#![cfg_attr(
    test,
    allow(
        clippy::tests_outside_test_module,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Process-wide read and partial counters need a dedicated test binary.
mod common;
use common::fixture;
use std::fs::File;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, SystemTime};

use scandal_duckdb::{Database, ExtractedValue};
use scandal_duckdb_adapter::extension::native_io::{
    AFTER_PLAN_HIT, BEFORE_SCAN, NATIVE_IO_STATS as IO,
};
use tempfile::tempdir;
use vortex_error::VortexResult;

#[test]
fn one_plan_per_revision_and_one_scalar_per_file() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    let mut observed = vec![];
    for format in ["parquet", "vortex"] {
        let file = dir.path().join(format!("snapshot.{format}"));
        let path = file.display();
        for n in [200_000, 199_999] {
            fixture(
                &conn,
                &format!("SELECT i AS x FROM range({n}) t(i)"),
                &path.to_string(),
            )?;
            File::options()
                .write(true)
                .open(&file)?
                .set_modified(SystemTime::now() - Duration::from_secs(5))?;
            std::thread::sleep(Duration::from_secs(1));
            for (expr, expected) in [("count(*)", n), ("max(x)", n - 1), ("count(*)", n)] {
                let reads = IO.file_reads.load(Relaxed);
                let partials = IO.scan_rows.load(Relaxed);
                let sql = format!("SELECT {expr} FROM scandal_{format}('{path}')");
                let mut values = vec![];
                for chunk in conn.query(&sql)? {
                    for row in 0..chunk.len() {
                        let value = chunk.get_vector(0).get_value(row, chunk.len()).unwrap();
                        let ExtractedValue::BigInt(v) = value.extract() else {
                            panic!("expected BIGINT")
                        };
                        values.push(v);
                    }
                }
                assert_eq!(values, [expected]);
                observed.push((
                    IO.file_reads.load(Relaxed) - reads,
                    IO.scan_rows.load(Relaxed) - partials,
                ));
            }
        }
    }
    for group in observed.as_chunks::<3>().0.iter() {
        assert!(
            group[0].0 > 0 && group[1].0 == 0 && group[2].0 == 0,
            "reads, partials {observed:?}"
        );
    }
    assert!(
        observed.iter().all(|&(_, partials)| partials == 1),
        "{observed:?}"
    );
    wide_footer(&db)?;
    later_files_share_their_own_versioned_footers()?;
    Ok(())
}

fn wide_footer(db: &Database) -> VortexResult<()> {
    let dir = tempdir()?;
    let file = dir.path().join("wide.parquet");
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    let fields = (0..128)
        .map(|i| format!("i::INTEGER AS c{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let path = file.display();
    conn.query(&format!(
        "COPY (SELECT {fields} FROM range(204800) t(i)) TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE 2048)"
    ))?;
    File::options()
        .write(true)
        .open(&file)?
        .set_modified(SystemTime::now() - Duration::from_secs(5))?;
    std::thread::sleep(Duration::from_secs(1));
    conn.query(&format!(
        "CREATE VIEW wide AS SELECT * FROM scandal_parquet('{path}')"
    ))?;
    conn.query("SELECT count(*) FROM wide")?;
    let reads = IO.file_reads.load(Relaxed);
    conn.query("SELECT min(c0), max(c127) FROM wide")?;
    assert_eq!(IO.file_reads.load(Relaxed), reads, "wide footer reread");
    Ok(())
}

fn changed_file(query: &str, cache_hit: bool) -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    let file = dir.path().join("snapshot.parquet");
    let path = file.display();
    conn.query(&format!(
        "COPY (SELECT i AS x FROM range(200000) t(i)) TO '{path}' (FORMAT parquet)"
    ))?;
    File::options()
        .write(true)
        .open(&file)?
        .set_modified(SystemTime::now() - Duration::from_secs(5))?;
    if cache_hit {
        std::thread::sleep(Duration::from_secs(1));
        conn.query(&format!("SELECT count(*) FROM scandal_parquet('{path}')"))?;
        AFTER_PLAN_HIT.set(Some(|name| {
            File::options()
                .write(true)
                .open(name)
                .unwrap()
                .set_len(0)
                .unwrap();
        }));
    } else {
        BEFORE_SCAN.set(Some(|name| {
            std::fs::rename(name, format!("{name}.old")).unwrap();
            std::fs::write(name, b"replacement").unwrap();
        }));
    }
    let sql = query.replace('@', &format!("scandal_parquet('{path}')"));
    let error = conn
        .query(&sql)
        .expect_err("answered from a stale snapshot");
    assert!(error.to_string().contains("changed"), "{error}");
    Ok(())
}

#[test]
fn replacement_before_metadata() -> VortexResult<()> {
    changed_file("SELECT count(*) FROM @", false)
}

#[test]
fn replacement_before_early_stop() -> VortexResult<()> {
    changed_file("SELECT x FROM @ LIMIT 1", false)
}

#[test]
fn change_after_cache_hit() -> VortexResult<()> {
    changed_file("SELECT count(*) FROM @", true)
}

fn later_files_share_their_own_versioned_footers() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    for format in ["parquet", "vortex"] {
        let paths = ["a", "b"].map(|name| dir.path().join(format!("{name}.{format}")));
        let sql = format!(
            "SELECT count(*) FROM scandal_{format}(['{}','{}'])",
            paths[0].display(),
            paths[1].display()
        );
        for (pass, expected) in [3, 3, 4].into_iter().enumerate() {
            for (i, file) in paths.iter().enumerate() {
                if pass == 1 || (pass == 2 && i == 0) {
                    continue;
                }
                let n = i + 1 + pass / 2;
                fixture(
                    &conn,
                    &format!("SELECT i FROM range({n}) t(i)"),
                    &format!("{}", file.display()),
                )?;
                File::options()
                    .write(true)
                    .open(file)?
                    .set_modified(SystemTime::now() - Duration::from_secs(5))?;
            }
            if pass == 0 {
                std::thread::sleep(Duration::from_secs(1));
            }
            let before = IO.file_reads.load(Relaxed);
            let mut values = vec![];
            for chunk in conn.query(&sql)? {
                let value = chunk.get_vector(0).get_value(0, chunk.len()).unwrap();
                let ExtractedValue::BigInt(n) = value.extract() else {
                    panic!("expected count")
                };
                values.push(n);
            }
            assert_eq!(values, [expected]);
            assert_eq!(
                IO.file_reads.load(Relaxed) - before,
                [2, 0, 1][pass],
                "{format}"
            );
        }
    }
    Ok(())
}

#[test]
fn join_bitmap_skips_the_hole_between_build_keys() -> VortexResult<()> {
    let dir = tempdir()?;
    let file = dir.path().join("probe.parquet");
    let path = file.display();
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    conn.query(&format!(
        "COPY (SELECT i AS k FROM range(589824) t(i)) TO '{path}'
         (FORMAT parquet, ROW_GROUP_SIZE 2048)"
    ))?;
    // Neither build endpoint excludes any probe row group by itself.
    conn.query("CREATE TABLE build AS SELECT CASE WHEN i<128 THEN i ELSE i+589568 END k FROM range(256) t(i)")?;
    let start = IO.file_bytes.load(Relaxed);
    let sql =
        format!("SELECT p.k FROM scandal_parquet('{path}') p JOIN build b ON p.k=b.k ORDER BY p.k");
    let mut found = vec![];
    for chunk in conn.query(&sql)? {
        for row in 0..chunk.len() {
            let value = chunk.get_vector(0).get_value(row, chunk.len()).unwrap();
            let ExtractedValue::BigInt(v) = value.extract() else {
                panic!("expected BIGINT")
            };
            found.push(v);
        }
    }
    assert_eq!(found, (0..128).chain(589696..589824).collect::<Vec<_>>());
    let bytes = IO.file_bytes.load(Relaxed) - start;
    assert!(bytes < file.metadata()?.len() / 2, "read {bytes}");
    Ok(())
}
