//! Parity and EXPLAIN checks for ILIKE, arithmetic, grouped SUM(BIGINT)/ANY_VALUE,
//! GROUP BY constant + column (CB-Q34 pattern), and advisory Top-K zone ordering.

use super::{Database, VortexResult, assert_same, rows, tempdir};

#[test]
fn ilike_and_arithmetic_filter_pushdown_parity() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query(
        "CREATE TABLE native AS \
         SELECT i::BIGINT AS a, (i % 13)::BIGINT AS b, \
                (i * 0.25)::DOUBLE AS x, \
                CASE WHEN i % 7 = 0 THEN NULL \
                     WHEN i % 2 = 0 THEN 'Alpha_' || (i % 10)::VARCHAR \
                     ELSE 'beta_' || (i % 10)::VARCHAR END AS s \
         FROM range(20000) t(i)",
    )?;
    let path = dir.path().display();
    for format in ["parquet", "vortex"] {
        conn.query(&format!(
            "COPY native TO '{path}/data.{format}' (FORMAT {format})"
        ))?;
        let source = format!("scandal_{format}('{path}/data.{format}')");

        for query in [
            "SELECT COUNT(*), SUM(a) FROM {t} WHERE s ILIKE 'ALPHA_%'",
            "SELECT COUNT(*), SUM(a) FROM {t} WHERE s NOT ILIKE 'alpha_%'",
            "SELECT COUNT(*), SUM(a) FROM {t} WHERE a + b > 19950",
            "SELECT COUNT(*), SUM(a) FROM {t} WHERE a - b < 50",
            "SELECT COUNT(*), SUM(a) FROM {t} WHERE b * b = 144",
            "SELECT COUNT(*) FROM {t} WHERE x + 1.5 > 4000.0",
        ] {
            let explain = format!("EXPLAIN (FORMAT JSON) {}", query.replace("{t}", &source));
            let plan = format!("{:?}", rows(&conn, &explain)?);
            assert!(
                plan.contains("Filters"),
                "{format} did not push filter for `{query}`: {plan}"
            );
            assert_same(&conn, &source, query)?;
        }
    }
    Ok(())
}

#[test]
fn grouped_wide_sum_any_value_and_group_by_const_parity() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query(
        "CREATE TABLE native AS \
         SELECT (i % 5)::INTEGER AS k, \
                (i * 1000000)::BIGINT AS big, \
                (i % 100)::INTEGER AS small_val, \
                CASE WHEN i % 11 = 0 THEN NULL ELSE 'u' || (i % 17)::VARCHAR END AS s \
         FROM range(25000) t(i)",
    )?;
    let path = dir.path().display();
    for format in ["parquet", "vortex"] {
        conn.query(&format!(
            "COPY native TO '{path}/grouped.{format}' (FORMAT {format})"
        ))?;
        let source = format!("scandal_{format}('{path}/grouped.{format}')");

        // Grouped SUM(BIGINT) via wide_sum (Decimal(38,0) -> HUGEINT).
        let sum_big = "SELECT k, SUM(big) AS s FROM {t} GROUP BY k ORDER BY k";
        let explain = format!("EXPLAIN (FORMAT JSON) {}", sum_big.replace("{t}", &source));
        let plan = format!("{:?}", rows(&conn, &explain)?);
        assert!(plan.contains("Grouped Measures"), "{format}: {plan}");
        assert!(plan.contains("wide_sum"), "{format}: {plan}");
        assert_same(&conn, &source, sum_big)?;

        // Grouped SUM_NO_OVERFLOW.
        let sum_no_ovf = "SELECT k, SUM_NO_OVERFLOW(small_val) AS s FROM {t} GROUP BY k ORDER BY k";
        assert_same(&conn, &source, sum_no_ovf)?;

        // ClickBench Q34 pattern: GROUP BY 1, s (constant expression + column).
        let q34 = "SELECT 1 AS c, s, COUNT(*) AS cnt FROM {t} GROUP BY 1, s ORDER BY cnt DESC, s NULLS LAST LIMIT 10";
        assert_same(&conn, &source, q34)?;
    }
    Ok(())
}

#[test]
fn topk_zone_order_hint_and_null_order_parity() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query(
        "CREATE TABLE native AS \
         SELECT i::BIGINT AS id, \
                CASE WHEN i % 100 = 0 THEN NULL ELSE (i * 0.5)::DOUBLE END AS val \
         FROM range(30000) t(i)",
    )?;
    let path = dir.path().display();
    for format in ["parquet", "vortex"] {
        for n in 0..3 {
            conn.query(&format!(
                "COPY (SELECT * FROM native WHERE id // 10000 = {n}) \
                 TO '{path}/tk_{n}.{format}' (FORMAT {format})"
            ))?;
        }
        let source = format!("scandal_{format}('{path}/tk_*.{format}')");

        for (query, expected_hint) in [
            (
                "SELECT id, val FROM {t} ORDER BY val ASC NULLS FIRST, id ASC LIMIT 5",
                "val ASC NULLS FIRST",
            ),
            (
                "SELECT id, val FROM {t} ORDER BY val ASC NULLS LAST, id ASC LIMIT 5",
                "val ASC NULLS LAST",
            ),
            (
                "SELECT id, val FROM {t} ORDER BY val DESC NULLS FIRST, id ASC LIMIT 5",
                "val DESC NULLS FIRST",
            ),
            (
                "SELECT id, val FROM {t} ORDER BY val DESC NULLS LAST, id ASC LIMIT 5",
                "val DESC NULLS LAST",
            ),
        ] {
            let explain = format!("EXPLAIN (FORMAT JSON) {}", query.replace("{t}", &source));
            let plan = format!("{:?}", rows(&conn, &explain)?);
            assert!(
                plan.contains(expected_hint),
                "{format} missing `{expected_hint}` in explain: {plan}"
            );
            assert_same(&conn, &source, query)?;
        }
    }
    Ok(())
}
