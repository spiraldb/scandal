// SPDX-License-Identifier: Apache-2.0

//! A downstream DuckDB plugin. Its only file format is a one-byte sequence seed.
use std::fs;

mod sequence;
use scandal_duckdb_adapter::{ConnectionRef, Database, ExtractedValue};
use tempfile::tempdir;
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
fn custom_format_uses_the_registered_optimizer() -> VortexResult<()> {
    let dir = tempdir()?;
    let path = dir.path().join("input.seq");
    fs::write(&path, [10])?;
    let db = Database::open_in_memory()?;
    sequence::register(&db)?;
    let conn = db.connect()?;
    let sql = format!(
        "SELECT max(payload) FROM scandal_sequence('{}')",
        path.display()
    );
    for pushed in [true, false] {
        if !pushed {
            conn.query("SET scandal_aggregate_pushdown=false")?;
        }
        let plan = conn
            .query(&format!("EXPLAIN (FORMAT JSON) {sql}"))?
            .into_iter()
            .next()
            .unwrap();
        let text = plan.get_vector(1).get_value(0, plan.len()).unwrap();
        assert_eq!(
            text.as_string().as_str().contains("UNGROUPED_AGGREGATE"),
            !pushed
        );
        assert_eq!(values(&conn, &sql)?, [13]);
    }
    Ok(())
}

#[test]
fn table_function_owns_both_overloads_and_isolates_bindings() -> VortexResult<()> {
    let dir = tempdir()?;
    let path = dir.path().display();
    fs::write(dir.path().join("a.seq"), [10])?;
    fs::write(dir.path().join("b.seq"), [20])?;
    let db = Database::open_in_memory()?;
    sequence::register(&db)?;
    let conn = db.connect()?;
    let query = |paths: &str| {
        values(
            &conn,
            &format!("SELECT payload FROM scandal_sequence({paths}) WHERE id >= 2 ORDER BY 1"),
        )
    };
    assert_eq!(query(&format!("'{path}/*.seq'"))?, [12, 13, 22, 23]);
    assert_eq!(
        query(&format!("['{path}/b.seq', '{path}/a.seq']"))?,
        [12, 13, 22, 23]
    );
    conn.query(&format!(
        "PREPARE q AS SELECT payload FROM scandal_sequence('{path}/a.seq') WHERE id < 2 ORDER BY 1"
    ))?;
    assert_eq!(values(&conn, "EXECUTE q")?, [10, 11]);
    fs::write(dir.path().join("a.seq"), [40])?;
    assert_eq!(values(&conn, "EXECUTE q")?, [40, 41]);
    assert!(
        conn.query("SELECT * FROM scandal_parquet('unused')")
            .is_err()
    );
    Ok(())
}
