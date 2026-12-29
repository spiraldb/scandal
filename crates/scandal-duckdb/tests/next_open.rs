#![allow(clippy::tests_outside_test_module)]
//! Single-file EXPLAIN binds are synchronous, so count each filesystem call as one wait.
use std::fs;
use std::path::Path;
use std::sync::atomic::Ordering::Relaxed;

use bytes::Bytes;
use scandal_duckdb::Database;
use scandal_duckdb_adapter::extension::native_io::NATIVE_IO_STATS as IO;
use scandal_next::seam::load;
use tempfile::tempdir;
use vortex::buffer::ByteBuffer;
use vortex_error::VortexResult;

fn counters() -> [u64; 3] {
    let reads = IO.file_reads.load(Relaxed);
    [
        reads,
        IO.file_bytes.load(Relaxed),
        reads + IO.path_requests.load(Relaxed),
    ]
}

#[test]
fn cold_and_warm_table_binds() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    let check = |source: String, budget: [u64; 3]| -> VortexResult<()> {
        for phase in ["cold", "warm"] {
            let before = counters();
            conn.query(&format!("EXPLAIN SELECT * FROM {source}"))?;
            let mut work = counters();
            for (n, start) in work.iter_mut().zip(before) {
                *n -= start;
            }
            eprintln!("{phase} {source} reads, bytes, waits {work:?}");
            assert!(
                work.iter().zip(budget).all(|(n, max)| *n <= max),
                "{phase} {source} reads, bytes, waits {work:?} exceed {budget:?}"
            );
        }
        Ok(())
    };
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let ice = root.join("../scandal-next-iceberg/tests/data/address");
    let hint = fs::metadata(ice.join("metadata/version-hint.text"))?.len();
    let json = fs::metadata(ice.join("metadata/v2.metadata.json"))?.len();
    // Listing, then an open and read for each of the hint and the selected schema.
    check(
        format!("next_iceberg('{}')", ice.display()),
        [2, hint + json, 5],
    )?;
    let lance = root.join("../scandal-next-lance-table/tests/data");
    let manifest = fs::metadata(lance.join("_versions/18446744073709551611.manifest"))?.len();
    // Version 4 records all data lengths and has no deletion file.
    check(
        format!("next_lance('{}', version=4)", lance.display()),
        [1, manifest, 3],
    )?;

    let dir = tempdir()?;
    let path = dir.path().join("records.duckdb");
    conn.query(&format!("ATTACH '{}' AS records", path.display()))?;
    conn.query("CREATE TABLE records.t AS SELECT i FROM range(100) t(i)")?;
    conn.query("DETACH records")?;

    // The catalog's block layout depends on the writer. Resolve its cell directly
    // to count exactly the prefix and metadata blocks needed to bind this table.
    let data = Bytes::from(fs::read(&path)?);
    let session = scandal::session::new_scan_session();
    let (mut reads, mut bytes) = (0, 0);
    load(
        &scandal_next_duckdb::open(0, "t", &session),
        &session,
        |span| {
            reads += 1;
            bytes += u64::from(span.len);
            let start = usize::try_from(span.offset)?;
            Ok(ByteBuffer::from(
                data.slice(start..start + span.len as usize),
            ))
        },
    )?;
    let probes = scandal_next_duckdb::wal_paths(&path.to_string_lossy()).len() as u64;
    check(
        format!("next_duckdb('{}', 't')", path.display()),
        [reads, bytes, 1 + probes + reads],
    )
}
