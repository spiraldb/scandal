#![allow(clippy::tests_outside_test_module)]
//! Count every filesystem call as a wait, an upper bound for concurrent path checks.
use std::fs;
use std::path::Path;
use std::sync::atomic::Ordering::Relaxed;

use bytes::Bytes;
use scandal::seam::load;
use scandal_duckdb::Database;
use scandal_duckdb_adapter::extension::native_io::NATIVE_IO_STATS as IO;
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
    let other = db.connect()?;
    let check = |source: String, budget: [u64; 3]| -> VortexResult<()> {
        for (phase, client) in [
            ("cold", &conn),
            ("warm", &conn),
            ("other", &other),
            ("warm", &conn),
        ] {
            let before = counters();
            client.query(&format!("EXPLAIN SELECT * FROM {source}"))?;
            let mut work = counters();
            for (n, start) in work.iter_mut().zip(before) {
                *n -= start;
            }
            let [reads, bytes, waits] = work;
            eprintln!("{phase} {source} {reads} reads, {bytes} bytes, at most {waits} waits");
            if cfg!(unix) {
                let expected = if phase == "warm" {
                    [0, 0]
                } else {
                    [budget[0], budget[1]]
                };
                assert_eq!([reads, bytes], expected, "{phase} {source}");
            }
            for ((count, max), name) in work
                .into_iter()
                .zip(budget)
                .zip(["reads", "bytes", "waits"])
            {
                assert!(
                    count <= max,
                    "{phase} {source} {count} {name} exceeds {max}"
                );
            }
        }
        Ok(())
    };
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let ice = root.join("../scandal-iceberg/tests/data/address");
    let hint = fs::metadata(ice.join("metadata/version-hint.text"))?.len();
    let json = fs::metadata(ice.join("metadata/v2.metadata.json"))?.len();
    // Listing, then an open and read for each of the hint and the selected schema.
    check(
        format!("scandal_iceberg('{}')", ice.display()),
        [2, hint + json, 5],
    )?;
    let lance = root.join("../scandal-lance-table/tests/data");
    let manifest = fs::metadata(lance.join("_versions/18446744073709551611.manifest"))?.len();
    // Version 4 records all data lengths and has no deletion file.
    check(
        format!("scandal_lance('{}', version=4)", lance.display()),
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
        &scandal_duckdb_format::open(0, "t", &session),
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
    for (call, option) in [
        (
            "scandal_iceberg('unused', ref='name', snapshot_id=1)".into(),
            "snapshot_id",
        ),
        ("scandal_lance('unused', version=NULL)".into(), "version"),
        (
            format!("scandal_duckdb('{}', NULL)", path.display()),
            "table",
        ),
    ] {
        let error = conn.query(&format!("SELECT * FROM {call}")).unwrap_err();
        assert!(
            error.to_string().contains(option),
            "{call} failed with {error}"
        );
    }
    // A fresh local file needs one filesystem timestamp tick for a stable revision.
    std::thread::sleep(std::time::Duration::from_secs(1));
    let probes = scandal_duckdb_format::wal_paths(&path.to_string_lossy()).len() as u64;
    check(
        format!("scandal_duckdb('{}', 't')", path.display()),
        [reads, bytes, 1 + probes + reads],
    )
}
