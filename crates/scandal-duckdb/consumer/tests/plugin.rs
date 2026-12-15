// SPDX-License-Identifier: Apache-2.0

//! A downstream DuckDB plugin. Its only file format is a one-byte sequence seed.
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

mod sequence;
use scandal::format::Directory;
use scandal::io::{
    ByteRead, ObjectId, ObjectIdentity, ObjectRevision, ObjectSpec, PhysicalReadResult,
};
use scandal::plan::{Plan, RowIdLeaf};
use scandal_duckdb_adapter::{
    ConnectionRef, Database, ExtractedValue, ObjectReader, PlanBinding, TableScan,
};
use sequence::{Sequence, SequenceFormat};
use tempfile::tempdir;
use vortex_array::buffer::BufferHandle;

use vortex_error::{VortexResult, vortex_err};

fn values(conn: &ConnectionRef, sql: &str) -> VortexResult<Vec<i64>> {
    let mut values = Vec::new();
    for chunk in conn.query(sql)? {
        for row in 0..chunk.len() {
            let value = chunk.get_vector(0).get_value(row, chunk.len()).unwrap();
            let ExtractedValue::BigInt(value) = value.extract() else {
                return Err(vortex_err!("expected BIGINT"));
            };
            values.push(value);
        }
    }
    Ok(values)
}

#[test]
fn table_function_owns_both_overloads_and_isolates_bindings() -> VortexResult<()> {
    let dir = tempdir()?;
    let path = dir.path().display();
    fs::write(dir.path().join("a.bin"), [10])?;
    fs::write(dir.path().join("b.bin"), [20])?;
    let offset = Arc::new(AtomicU64::new(0));
    let db = Database::open_in_memory()?;
    let state = Arc::clone(&offset);
    db.register_table_scan(
        "seeds",
        TableScan::files("bin", 1, move |input| {
            let delta = input.args[0]
                .parse::<u64>()
                .map_err(|_| vortex_err!("invalid offset"))?;
            Ok(Arc::new(SequenceFormat(
                delta + state.load(Ordering::SeqCst),
            )))
        }),
    )?;
    let conn = db.connect()?;
    let query = |paths: &str, arg: u64| {
        values(
            &conn,
            &format!("SELECT payload FROM seeds({paths}, '{arg}') WHERE id >= 2 ORDER BY 1"),
        )
    };
    assert_eq!(query(&format!("'{path}/*.bin'"), 0)?, [12, 13, 22, 23]);
    assert_eq!(
        query(&format!("['{path}/b.bin', '{path}/a.bin']"), 1)?,
        [13, 14, 23, 24]
    );
    // Same function, args, object and schema. A factory can select a new snapshot per bind.
    offset.store(30, Ordering::SeqCst);
    assert_eq!(query(&format!("'{path}/a.bin'"), 0)?, [42, 43]);
    assert!(
        conn.query(&format!("SELECT * FROM seeds('{path}/a.bin', NULL)"))
            .is_err()
    );
    drop(conn);
    drop(db);
    assert_eq!(Arc::strong_count(&offset), 1);
    Ok(())
}

#[test]
fn unknown_extent_root_survives_reexecution_without_listing_files() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    let root = Arc::new(Plan::Lazy(Arc::new(Sequence::new(11))));
    db.register_table_scan(
        "snapshot",
        TableScan::plan(0, move |_| Ok(Arc::clone(&root).into())),
    )?;
    let conn = db.connect()?;
    conn.query("PREPARE q AS SELECT payload FROM snapshot() WHERE id < 2 ORDER BY 1")?;
    for _ in 0..2 {
        assert_eq!(values(&conn, "EXECUTE q")?, [11, 12]);
    }
    assert_eq!(values(&conn, "SELECT count(*) FROM snapshot()")?, [4]);
    Ok(())
}

#[test]
fn execution_bound_leaves_must_be_built_for_each_run_with_the_declared_schema() -> VortexResult<()>
{
    let db = Database::open_in_memory()?;
    let sequence = Sequence::new(42);
    db.register_table_scan(
        "physical",
        TableScan::plan(1, move |input| {
            let seq = sequence.clone();
            match input.args[0].as_str() {
                "snapshot" => Ok(seq.physical().into()),
                "fresh" => Ok(PlanBinding::for_execution(seq.dtype.clone(), move |_| {
                    Ok(seq.physical())
                })),
                _ => Ok(PlanBinding::for_execution(seq.dtype.clone(), |_| {
                    Ok(RowIdLeaf::new(0, 4).into_plan())
                })),
            }
        }),
    )?;
    let conn = db.connect()?;
    assert_eq!(
        values(&conn, "SELECT payload FROM physical('fresh') WHERE id = 1")?,
        [43]
    );
    for (arg, message) in [("snapshot", "reusable metadata"), ("wrong", "schema")] {
        let result = conn.query(&format!("SELECT id FROM physical('{arg}')"));
        let err = result.expect_err("invalid plan should fail");
        assert!(err.to_string().contains(message), "{err}");
    }
    Ok(())
}

struct Versions;

impl ObjectReader for Versions {
    fn read(
        &self,
        _: ObjectId,
        identity: &ObjectIdentity,
        read: ByteRead,
    ) -> VortexResult<PhysicalReadResult> {
        let seed = match (identity.revision.immutable_token(), identity.scope.as_ref()) {
            (Some("v1"), [1]) => 31u8,
            (Some("v2"), [1]) => 32u8,
            (Some("v1"), [2]) => 41u8,
            _ => return Err(vortex_err!("unknown snapshot")),
        };
        assert_eq!(read, ByteRead::range(0, 1));
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(vec![seed].into()),
            None,
        ))
    }
}

#[test]
fn plan_reader_distinguishes_revision_and_scope_at_one_location() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    db.register_table_scan(
        "versions",
        TableScan::plan(0, |_| {
            let mut directory = Directory::new(Sequence::new(0).dtype);
            for (token, scope) in [("v1", 1), ("v2", 1), ("v1", 2)] {
                let mut spec = ObjectSpec::nvme("catalog-entry", Some(1));
                spec.identity.revision = ObjectRevision::immutable(token);
                spec.identity.scope = Arc::from([scope]);
                directory = directory.unopened(spec, Arc::new(SequenceFormat(0)));
            }
            Ok(PlanBinding::from(directory.into_plan()?).with_reader(Arc::new(Versions)))
        }),
    )?;
    let conn = db.connect()?;
    assert_eq!(
        values(
            &conn,
            "SELECT payload FROM versions() WHERE id = 0 ORDER BY 1"
        )?,
        [31, 32, 41]
    );
    Ok(())
}

#[test]
fn native_reader_rejects_unenforceable_identities_on_a_readable_path() -> VortexResult<()> {
    let dir = tempdir()?;
    let path = dir.path().join("seed.bin");
    fs::write(&path, [17])?;
    let db = Database::open_in_memory()?;
    db.register_table_scan(
        "catalog_seed",
        TableScan::plan(1, move |input| {
            let mut spec = ObjectSpec::nvme(path.to_string_lossy().as_ref(), Some(1));
            match input.args[0].as_str() {
                "path" => {}
                "immutable" => spec.identity.revision = ObjectRevision::immutable("snapshot"),
                "validated" => {
                    spec.identity.revision = ObjectRevision::validated(Some("\"etag\""), None)
                        .expect("a strong ETag is a validator");
                }
                "scoped" => spec.identity.scope = Arc::from([1]),
                _ => return Err(vortex_err!("unknown identity")),
            }
            let directory =
                Directory::new(Sequence::new(0).dtype).unopened(spec, Arc::new(SequenceFormat(0)));
            Ok(directory.into_plan()?.into())
        }),
    )?;
    let conn = db.connect()?;
    let sql = |kind| format!("SELECT payload FROM catalog_seed('{kind}') WHERE id = 0");
    assert_eq!(values(&conn, &sql("path"))?, [17]);
    // The catalog still promises one byte. A failed positional read must
    // report an error and leave the connection usable for the next scan.
    let seed = dir.path().join("seed.bin");
    fs::write(&seed, [])?;
    assert!(conn.query(&sql("path")).is_err());
    fs::write(&seed, [29])?;
    assert_eq!(values(&conn, &sql("path"))?, [29]);
    for kind in ["immutable", "validated", "scoped"] {
        let err = conn.query(&sql(kind)).expect_err("identity was ignored");
        assert!(
            err.to_string().contains("pinned or scoped objects"),
            "{err}"
        );
    }
    Ok(())
}

#[test]
fn prepared_files_observe_replacements_including_the_schema_source() -> VortexResult<()> {
    let dir = tempdir()?;
    let path = dir.path().display();
    let db = Database::open_in_memory()?;
    db.register_table_scan(
        "seeds",
        TableScan::reader("bin", Arc::new(SequenceFormat(0))),
    )?;
    let conn = db.connect()?;
    for seed in [10u8, 30] {
        for (i, file) in ["a.bin", "b.bin"].iter().enumerate() {
            let replacement = dir.path().join("new");
            fs::write(&replacement, [seed + i as u8])?;
            fs::rename(replacement, dir.path().join(file))?;
        }
        if seed == 10 {
            conn.query(&format!(
                "PREPARE q AS SELECT payload FROM seeds('{path}/*.bin') WHERE id = 0 ORDER BY 1"
            ))?;
        }
        assert_eq!(
            values(&conn, "EXECUTE q")?,
            [i64::from(seed), i64::from(seed + 1)]
        );
    }
    Ok(())
}

#[test]
fn callback_panics_are_query_errors_and_the_connection_recovers() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    db.register_table_scan(
        "broken",
        TableScan::plan(1, |input| match input.args[0].as_str() {
            "bind" => panic!("bind failed"),
            "init" => Ok(PlanBinding::for_execution(Sequence::new(0).dtype, |_| {
                panic!("init failed")
            })),
            _ => Ok(Arc::new(Plan::Lazy(Arc::new(Sequence::new(u64::MAX)))).into()),
        }),
    )?;
    db.register_table_scan(
        "broken_cleanup",
        TableScan::plan(0, |_| {
            Ok(Arc::new(Plan::Lazy(Arc::new(Sequence::new(0)))).into())
        })
        .with_worker_cleanup(|| panic!("cleanup failed")),
    )?;
    let conn = db.connect()?;
    for (source, phase) in [
        ("broken('bind')", "bind"),
        ("broken('init')", "init"),
        ("broken('scan')", "scan"),
        ("broken_cleanup()", "cleanup"),
    ] {
        let err = conn
            .query(&format!("SELECT id FROM {source}"))
            .expect_err("callback panic must fail query");
        assert!(
            err.to_string().contains(&format!("{phase} failed")),
            "{err}"
        );
        assert_eq!(values(&conn, "SELECT 42::BIGINT")?, [42]);
    }
    Ok(())
}
