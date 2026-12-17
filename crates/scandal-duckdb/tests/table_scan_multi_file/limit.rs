//! DuckDB still owns LIMIT and OFFSET. Only the bounded scan underneath is optional.

use super::{Database, VortexResult, assert_same, rows, tempdir};

#[test]
fn limit_counts_matches_across_files_and_leaves_offset_to_duckdb() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=4")?;
    conn.query(
        "CREATE TABLE native AS SELECT i AS id, (i % 4)::DOUBLE AS tip FROM range(120000) t(i)",
    )?;
    let path = dir.path().display();
    for format in ["parquet", "vortex"] {
        for n in 0..3 {
            conn.query(&format!(
                "COPY (SELECT * FROM native WHERE id // 40000 = {n}) \
                 TO '{path}/{n}.{format}' (FORMAT {format})"
            ))?;
        }
        let source = format!("scandal_{format}('{path}/*.{format}')");
        // Equal-valued matches make the answer independent of parallel delivery order.
        let filtered = "SELECT COUNT(*), SUM(tip) FROM \
                        (SELECT tip FROM {t} WHERE tip = 2 LIMIT 1024)";
        // Only a single bound snapshot exposes row IDs. DuckDB must not
        // turn this prefix into a second scan with a row-ID semi-join.
        let single = format!("scandal_{format}('{path}/0.{format}')");
        for input in [&single, &source] {
            let explain = format!("EXPLAIN (FORMAT JSON) {}", filtered.replace("{t}", input));
            let plan = format!("{:?}", rows(&conn, &explain)?);
            assert!(plan.contains("Scan Limit"), "{plan}");
            assert!(!plan.contains("HASH_JOIN"), "{plan}");
            assert_same(&conn, input, filtered)?;
        }
        // Each file has only 10,000 matches. The final file must still be visited.
        assert_same(
            &conn,
            &source,
            "SELECT COUNT(*), SUM(tip) FROM \
             (SELECT tip FROM {t} WHERE tip = 2 LIMIT 1024 OFFSET 29500)",
        )?;
        for query in [
            "SELECT id FROM {t} ORDER BY id DESC LIMIT 3 OFFSET 1",
            "SELECT COUNT(*) FROM (SELECT id FROM {t} LIMIT 25%)",
            "SELECT COUNT(*) FROM \
             (SELECT id FROM {t} WHERE md5(id::VARCHAR) LIKE 'a%' LIMIT 1024)",
        ] {
            let explain = format!("EXPLAIN (FORMAT JSON) {}", query.replace("{t}", &source));
            let plan = format!("{:?}", rows(&conn, &explain)?);
            assert!(!plan.contains("Scan Limit"), "{query}: {plan}");
            assert_same(&conn, &source, query)?;
        }
        // A limit above a join counts surviving pairs. A join filter
        // delivered to the scan at runtime cannot certify a match.
        assert_same(
            &conn,
            &source,
            "SELECT COUNT(*) FROM (SELECT t.id FROM {t} t \
             JOIN range(110000, 120000) r(i) ON r.i = t.id LIMIT 9000)",
        )?;
        // Separate references to the same view must not share a scan budget.
        assert_same(
            &conn,
            &source,
            "SELECT (SELECT COUNT(*) FROM (SELECT tip FROM {t} WHERE tip = 2 LIMIT 7)), \
                    (SELECT COUNT(*) FROM {t} WHERE tip = 2)",
        )?;
    }
    Ok(())
}
