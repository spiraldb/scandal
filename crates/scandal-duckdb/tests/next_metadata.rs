#![cfg_attr(
    test,
    allow(
        clippy::tests_outside_test_module,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Process-wide read and partial counters need a dedicated test binary.
use std::fs::File;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, SystemTime};

use scandal_duckdb::{Database, ExtractedValue};
use scandal_duckdb_adapter::extension::native_io::NATIVE_IO_STATS as IO;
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
            conn.query(&format!(
                "COPY (SELECT i AS x FROM range({n}) t(i)) TO '{path}' (FORMAT {format})"
            ))?;
            File::options()
                .write(true)
                .open(&file)?
                .set_modified(SystemTime::now() - Duration::from_secs(5))?;
            for (expr, expected) in [("count(*)", n), ("max(x)", n - 1), ("count(*)", n)] {
                let reads = IO.file_reads.load(Relaxed);
                let partials = IO.next_rows.load(Relaxed);
                let sql = format!("SELECT {expr} FROM next_{format}('{path}')");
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
                    IO.next_rows.load(Relaxed) - partials,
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
    conn.query(&format!(
        "CREATE VIEW wide AS SELECT * FROM next_parquet('{path}')"
    ))?;
    conn.query("SELECT count(*) FROM wide")?;
    let reads = IO.file_reads.load(Relaxed);
    conn.query("SELECT min(c0), max(c127) FROM wide")?;
    assert_eq!(IO.file_reads.load(Relaxed), reads, "wide footer reread");
    Ok(())
}
