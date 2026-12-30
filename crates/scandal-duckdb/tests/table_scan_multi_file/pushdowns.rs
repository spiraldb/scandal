//! Parity and EXPLAIN checks for float arithmetic, grouped SUM(BIGINT)/SUM_NO_OVERFLOW,
//! GROUP BY constant + column (CB-Q34 pattern), Top-K ordering,
//! zone proofs, and intentionally unpushed ILIKE / integer arithmetic.

use super::{Database, VortexResult, assert_same, rows, tempdir};

#[test]
fn float_arithmetic_pushed_and_ilike_and_checked_int_arithmetic_stay_exact() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query(
        "CREATE TABLE native AS \
         SELECT i::BIGINT AS id, \
                CASE WHEN i % 100 = 0 THEN 1 ELSE 0 END AS flag, \
                CASE WHEN i % 100 = 0 THEN 9223372036854775807::BIGINT ELSE i::BIGINT END AS a, \
                (i * 0.25)::DOUBLE AS x, \
                (i % 7)::DOUBLE AS y, \
                CASE WHEN i % 11 = 0 THEN NULL \
                     WHEN i % 5 = 0 THEN 'İstanbul' \
                     WHEN i % 5 = 1 THEN 'ſ' \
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

        // Infallible float arithmetic pushes cleanly.
        for query in [
            "SELECT COUNT(*) FROM {t} WHERE x + y > 4000.0",
            "SELECT COUNT(*) FROM {t} WHERE x - y < 50.0",
            "SELECT COUNT(*) FROM {t} WHERE y * y = 36.0",
        ] {
            let explain = format!("EXPLAIN (FORMAT JSON) {}", query.replace("{t}", &source));
            let plan = format!("{:?}", rows(&conn, &explain)?);
            assert!(
                plan.contains("Filters"),
                "{format} did not push float arithmetic filter for `{query}`: {plan}"
            );
            assert_same(&conn, &source, query)?;
        }

        // Non-ASCII ILIKE must NOT be pushed (utf8proc_tolower vs Unicode simple case folding).
        // DuckDB may still attach an advisory range bound in `Filters`, so verify `~~*` remains
        // in DuckDB's own FILTER operator above the scan.
        for query in [
            "SELECT COUNT(*), SUM(id) FROM {t} WHERE s ILIKE 'istanbul'",
            "SELECT COUNT(*), SUM(id) FROM {t} WHERE s ILIKE 's'",
        ] {
            let explain = format!("EXPLAIN (FORMAT JSON) {}", query.replace("{t}", &source));
            let plan = format!("{:?}", rows(&conn, &explain)?);
            assert!(
                plan.contains("~~*"),
                "{format} unexpectedly pushed ILIKE for `{query}`: {plan}"
            );
            assert_same(&conn, &source, query)?;
        }

        // Integer checked arithmetic must NOT be pushed so OR short-circuiting and
        // AND guard filter ordering never trip Vortex overflow errors on INT64_MAX.
        for query in [
            "SELECT COUNT(*) FROM {t} WHERE flag = 1 OR a + 10 > 0",
            "SELECT COUNT(*) FROM {t} WHERE a < 100 AND a + 10 > 0",
        ] {
            assert_same(&conn, &source, query)?;
        }

        // Exercise zone proofs (float + LIKE prefix predicates).
        for query in [
            "SELECT COUNT(*) FROM {t} WHERE x > 4500.0 AND s LIKE 'Alpha_%'",
            "SELECT COUNT(*) FROM {t} WHERE s LIKE 'beta_%' AND y >= 3.0",
        ] {
            assert_same(&conn, &source, query)?;
        }
    }
    Ok(())
}

#[test]
fn grouped_wide_sum_and_group_by_const_parity() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query(
        "CREATE TABLE native AS \
         SELECT (i % 5)::INTEGER AS k, \
                CASE WHEN i % 5 = 4 THEN NULL \
                     WHEN i % 5 = 3 THEN 5000000000000000::BIGINT \
                     ELSE (i * 1000000)::BIGINT END AS big, \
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

        // The scan emits wide BIGINT sums, including a group
        // whose sum exceeds i64::MAX (5000 * 5e15 = 2.5e19) and an all-NULL group (k = 4).
        let sum_big = "SELECT k, SUM(big) AS s FROM {t} GROUP BY k ORDER BY k";
        let explain = format!("EXPLAIN (FORMAT JSON) {}", sum_big.replace("{t}", &source));
        let plan = format!("{:?}", rows(&conn, &explain)?);
        assert!(plan.contains("wide_sum"), "{format}: {plan}");
        assert_same(&conn, &source, sum_big)?;

        // Grouped SUM_NO_OVERFLOW on both INTEGER and BIGINT (filtered to avoid overflow).
        let sum_no_ovf_int =
            "SELECT k, SUM_NO_OVERFLOW(small_val) AS s FROM {t} GROUP BY k ORDER BY k";
        let explain_int = format!(
            "EXPLAIN (FORMAT JSON) {}",
            sum_no_ovf_int.replace("{t}", &source)
        );
        let plan_int = format!("{:?}", rows(&conn, &explain_int)?);
        assert!(
            plan_int.contains("Grouped Measures"),
            "{format}: {plan_int}"
        );
        assert_same(&conn, &source, sum_no_ovf_int)?;

        let sum_no_ovf_big =
            "SELECT k, SUM_NO_OVERFLOW(big) AS s FROM {t} WHERE k < 3 GROUP BY k ORDER BY k";
        let explain_big = format!(
            "EXPLAIN (FORMAT JSON) {}",
            sum_no_ovf_big.replace("{t}", &source)
        );
        let plan_big = format!("{:?}", rows(&conn, &explain_big)?);
        assert!(plan_big.contains("wide_sum"), "{format}: {plan_big}");
        assert_same(&conn, &source, sum_no_ovf_big)?;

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
                (i % 7)::INTEGER AS other, \
                ('long search phrase ' || (i % 23)::VARCHAR) AS phrase, \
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

        let grouped = "SELECT other, count(*) FROM {t} WHERE id > 10 GROUP BY other ORDER BY other DESC LIMIT 2 OFFSET 1";
        let explain = format!("EXPLAIN (FORMAT JSON) {}", grouped.replace("{t}", &source));
        let plan = format!("{:?}", rows(&conn, &explain)?);
        assert!(plan.contains("2 + 1, 1 keys"), "{plan}");
        assert_same(&conn, &source, grouped)?;
        let c17 = "SELECT id, phrase, count(*) FROM {t} GROUP BY id, phrase ORDER BY 1, 2 LIMIT 10";
        let explain = format!("EXPLAIN (FORMAT JSON) {}", c17.replace("{t}", &source));
        let plan = format!("{:?}", rows(&conn, &explain)?);
        assert!(plan.contains("10 + 0, 2 keys"), "{plan}");
        assert_same(&conn, &source, c17)?;
        assert_same(
            &conn,
            &source,
            "SELECT other, count(*) FROM {t} GROUP BY other HAVING count(*) < 4286 ORDER BY other LIMIT 2",
        )?;

        for query in [
            "SELECT id, val FROM {t} ORDER BY val ASC NULLS FIRST, id ASC LIMIT 5",
            "SELECT id, val FROM {t} ORDER BY val ASC NULLS LAST, id ASC LIMIT 5",
            "SELECT id, val FROM {t} ORDER BY val DESC NULLS FIRST, id ASC LIMIT 5",
            "SELECT id, val FROM {t} ORDER BY val DESC NULLS LAST, id ASC LIMIT 5",
            // Exercise a filter on an unprojected field.
            "SELECT id, val FROM {t} WHERE other > 3 ORDER BY val ASC NULLS LAST, id ASC LIMIT 5",
        ] {
            let explain = format!("EXPLAIN (FORMAT JSON) {}", query.replace("{t}", &source));
            let plan = format!("{:?}", rows(&conn, &explain)?);
            assert!(
                plan.contains("5 + 0, 2 keys"),
                "{format} missing Top N in explain: {plan}"
            );
            assert_same(&conn, &source, query)?;
        }
    }
    Ok(())
}
