//! Parity and EXPLAIN checks for float arithmetic, grouped SUM(BIGINT)/SUM_NO_OVERFLOW,
//! GROUP BY constant + column (CB-Q34 pattern), Top-K ordering,
//! zone proofs, ILIKE and checked integer arithmetic.

use super::{
    Database, ExtractedValue, NATIVE_IO_STATS, Ordering, VortexResult, assert_same, fixture, rows,
    tempdir, vortex_err,
};

#[test]
fn decimal_bounds_exclude_files_before_reading_values() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let path = dir.path().display();
    conn.query("SET threads=1")?;
    for i in 0..2 {
        conn.query(&format!("COPY (SELECT (i + {i} * 100)::DECIMAL(8,2) AS d, i::VARCHAR AS s FROM range(16) t(i)) TO '{path}/{i}.parquet'"))?;
    }
    for predicate in [
        "d::DECIMAL(12,3) > 50.001",
        "d::DOUBLE > 50.001",
        "d > 50 OR (d = 50 AND prefix(s, '1'))",
    ] {
        let sql = format!("SELECT d FROM scandal_parquet('{path}/*.parquet') WHERE {predicate}");
        assert_eq!(rows(&conn, &sql)?.len(), 16);
        let result = rows(&conn, &format!("EXPLAIN ANALYZE {sql}"))?;
        let ExtractedValue::Varchar(plan) = &result[0][1] else {
            return Err(vortex_err!("missing analyzed plan"));
        };
        for metric in ["files_excluded: 1 ", "rows_delivered: 16 "] {
            assert!(plan.as_str().contains(metric), "{sql}: {}", plan.as_str());
        }
    }
    let sql =
        format!("SELECT d FROM scandal_parquet('{path}/*.parquet') WHERE d::DECIMAL(4,2) < 0");
    let error = rows(&conn, &sql).unwrap_err().to_string();
    assert!(error.contains("Conversion Error"), "{error}");
    Ok(())
}

// Neighbours of 2^53 in the last decimal place round to different doubles.
#[test]
fn decimals_cast_to_double_as_duckdb_rounds_them() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for (p, base) in [
        (15, 999_999_999_999_990_i64),
        (16, 9_007_199_254_740_990),
        (18, 999_999_999_999_999_990),
    ] {
        for s in [2, 7] {
            let path = dir.path().join(format!("{p}_{s}.parquet"));
            let path = path.display();
            conn.query(&format!(
                "COPY (SELECT (text[:-{s} - 1] || '.' || right(text, {s}))::DECIMAL({p},{s}) AS d \
                 FROM (SELECT ({base} + i)::VARCHAR AS text FROM range(10) t(i))) TO '{path}'"
            ))?;
            conn.query(&format!(
                "CREATE OR REPLACE VIEW native AS FROM read_parquet('{path}')"
            ))?;
            let source = format!("scandal_parquet('{path}')");
            for query in [
                "SELECT d::DOUBLE FROM {t} ORDER BY d",
                "SELECT d::DOUBLE AS k, count(*) FROM {t} GROUP BY k ORDER BY k",
                "SELECT min(d::DOUBLE), max(d::DOUBLE) FROM {t}",
                "SELECT d FROM {t} WHERE d::DOUBLE = (SELECT d::DOUBLE FROM native ORDER BY d LIMIT 1 OFFSET 3) ORDER BY d",
            ] {
                assert_same(&conn, &source, query)?;
            }
            for row in rows(&conn, "SELECT d::DOUBLE::VARCHAR FROM native")? {
                let ExtractedValue::Varchar(x) = &row[0] else {
                    return Err(vortex_err!("missing text"));
                };
                let x = x.as_str();
                assert_same(
                    &conn,
                    &source,
                    &format!("SELECT count(*) FROM {{t}} WHERE d::DOUBLE = {x}::DOUBLE"),
                )?;
            }
        }
    }
    Ok(())
}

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
        fixture(
            &conn,
            "SELECT * FROM native",
            &format!("{path}/data.{format}"),
        )?;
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

        // Non-ASCII ILIKE uses DuckDB case folding inside the scan.
        for query in [
            "SELECT COUNT(*), SUM(id) FROM {t} WHERE s ILIKE 'istanbul'",
            "SELECT COUNT(*), SUM(id) FROM {t} WHERE s ILIKE 's'",
        ] {
            let explain = format!("EXPLAIN (FORMAT JSON) {}", query.replace("{t}", &source));
            let plan = format!("{:?}", rows(&conn, &explain)?);
            assert!(
                plan.contains("scandal.duckdb.scalar"),
                "{format} did not push ILIKE for `{query}`: {plan}"
            );
            assert_same(&conn, &source, query)?;
        }

        // Neither the OR branch nor the AND guard may overflow on INT64_MAX.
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
        fixture(
            &conn,
            "SELECT * FROM native",
            &format!("{path}/grouped.{format}"),
        )?;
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
            fixture(
                &conn,
                &format!("SELECT * FROM native WHERE id // 10000 = {n}"),
                &format!("{path}/tk_{n}.{format}"),
            )?;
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

#[test]
fn aliases_preserve_column_bindings() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let path = dir.path().join("bindings.parquet");
    conn.query(&format!(
        "COPY (SELECT i AS a, i%5 AS b, [i,i+1] AS xs, [i+10] AS ys,
                      {{'key':i%3}} AS details
               FROM range(25) t(i)) TO '{}' (FORMAT PARQUET)",
        path.display()
    ))?;
    for (reader, view) in [("read_parquet", "native"), ("scandal_parquet", "scanned")] {
        conn.query(&format!(
            "CREATE VIEW {view} AS SELECT a AS b,b AS a,xs AS ys,ys AS xs,details
             FROM {reader}('{}')",
            path.display()
        ))?;
    }
    for (source, id, key, list, details) in [
        ("@ AS t(b,a,ys,xs,details)", "b", "a", "ys", "details"),
        ("@ AS t(uid,k,items,other,d)", "uid", "k", "items", "d"),
        (
            "@ AS t(uid,file_row_number,items,other,d)",
            "uid",
            "file_row_number",
            "items",
            "d",
        ),
        (
            "(SELECT a AS b,b AS a,xs AS ys,ys AS xs,details FROM @)",
            "b",
            "a",
            "ys",
            "details",
        ),
        ("#", "b", "a", "ys", "details"),
    ] {
        let query = |sql: &str, reader: &str, view: &str| {
            let file = format!("{reader}('{}')", path.display());
            let from = source.replace('@', &file).replace('#', view);
            sql.replace('$', &from)
        };
        for sql in [
            format!("SELECT count(*) FROM $ WHERE {key}=1"),
            format!("SELECT {id}, {key}*2, {details}.KEY FROM $ ORDER BY 1"),
            format!("SELECT {key},sum({id}) FROM $ GROUP BY 1 ORDER BY 1"),
            format!("SELECT sum({key}*2) FROM $"),
            format!("SELECT {id} FROM $ JOIN (VALUES (1),(2)) v(j) ON {key}=j ORDER BY 1"),
            format!("SELECT {id} FROM $ ORDER BY {key} DESC,{id} LIMIT 4"),
            format!("SELECT {key},unnest({list}) AS item FROM $ ORDER BY 1,2"),
        ] {
            let actual = query(&sql, "scandal_parquet", "scanned");
            let expected = query(&sql, "read_parquet", "native");
            assert_eq!(
                format!("{:?}", rows(&conn, &actual)?),
                format!("{:?}", rows(&conn, &expected)?),
                "{actual}"
            );
        }
    }
    let physical = dir.path().join("physical.parquet");
    conn.query(&format!(
        "COPY (SELECT i AS id, 7-i AS file_row_number FROM range(8) t(i)) TO '{}' (FORMAT PARQUET)",
        physical.display()
    ))?;
    let sql = format!(
        "SELECT id FROM scandal_parquet('{}') WHERE file_row_number=1",
        physical.display()
    );
    let expected = rows(&conn, &sql.replace("scandal_parquet", "read_parquet"))?;
    assert_eq!(format!("{:?}", rows(&conn, &sql)?), format!("{expected:?}"));
    let plan = rows(
        &conn,
        &format!(
            "EXPLAIN SELECT k,sum(uid) FROM scandal_parquet('{}') AS t(uid,k,items,other,d) GROUP BY k",
            path.display()
        ),
    )?;
    assert!(format!("{plan:?}").contains("Grouped Keys"), "{plan:?}");
    Ok(())
}

#[test]
fn all_null_files_are_excluded_from_the_footer() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    conn.query(
        "CREATE TABLE native AS SELECT i AS id, NULL::INTEGER AS x, NULL::VARCHAR AS method, \
         1000::INTEGER AS number FROM range(4096) t(i)",
    )?;
    let path = dir.path().display();
    for format in ["parquet", "vortex"] {
        for i in 0..2 {
            fixture(
                &conn,
                &format!("SELECT * FROM native WHERE id % 2 = {i}"),
                &format!("{path}/{i}.{format}"),
            )?;
        }
        let source = format!("scandal_{format}('{path}/*.{format}')");
        for filter in [
            "x = 1",
            "x <> 1",
            "x < 1",
            "x <= 1",
            "x > 1",
            "x >= 1",
            "x BETWEEN 1 AND 2",
            "x IN (1, 3, 5)",
            "method LIKE 'G%T'",
            "method ILIKE 'g%t'",
            "NOT (method ILIKE 'g%t')",
            "NOT (x IS NULL)",
            "CAST(x AS TINYINT) = 1",
            "NOT (CAST(x AS TINYINT) = 1)",
            "x = 1 OR method ILIKE 'g%t'",
            "id % 3 = 1 AND x = 1",
            "CAST(number AS TINYINT) < 0 AND method = 'GET'",
        ] {
            let sql = format!("EXPLAIN ANALYZE SELECT id FROM {source} WHERE {filter}");
            let result = rows(&conn, &sql)?;
            let ExtractedValue::Varchar(plan) = &result[0][1] else {
                return Err(vortex_err!("missing analyzed plan"));
            };
            // Zero reads alone also permits evaluating a synthesized null column.
            for metric in ["files_excluded: 2 ", "reads: 0 ", "rows_delivered: 0 "] {
                assert!(plan.as_str().contains(metric), "{sql}: {}", plan.as_str());
            }
        }
        // DuckDB evaluates the first argument before the second can supply NULL.
        for table in ["native", &source] {
            let sql = format!("SELECT id FROM {table} WHERE CAST(number AS TINYINT) + x = 1");
            let error = rows(&conn, &sql).unwrap_err().to_string();
            assert!(error.contains("Conversion Error"), "{sql}: {error}");
        }
        for filter in [
            "x IS NULL",
            "x IS DISTINCT FROM 1",
            "COALESCE(x, 1) = 1",
            "COALESCE(method, 'GET') ILIKE 'g%t'",
            "method ILIKE 'g%t' OR id % 3 = 1",
        ] {
            assert_same(
                &conn,
                &source,
                &format!("SELECT id FROM {{t}} WHERE {filter} ORDER BY id"),
            )?;
        }
    }
    Ok(())
}

#[test]
fn mixed_distinct_rewrites_each_filter_term_before_pushdown() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query(
        "CREATE TABLE native AS SELECT i::DECIMAL(7,2) AS price, i::VARCHAR AS phone, \
         i AS id FROM range(300) t(i)",
    )?;
    let file = dir.path().join("terms.parquet");
    conn.query(&format!(
        "COPY native TO '{}' (FORMAT PARQUET)",
        file.display()
    ))?;
    let source = format!("scandal_parquet('{}')", file.display());
    let explain = |query: &str| -> VortexResult<String> {
        let sql = format!("EXPLAIN (FORMAT JSON) {}", query.replace("{t}", &source));
        Ok(format!("{:?}", rows(&conn, &sql)?))
    };
    let query = "SELECT avg(price), count(DISTINCT price) FROM {t} \
                 WHERE price BETWEEN 122 AND 122 + 10 OR substring(phone,1,2) IN ('13','31','42')";
    let plan = explain(query)?;
    assert!(
        plan.contains("Grouped Keys") && plan.contains("decimal128(13200"),
        "{plan}"
    );
    assert!(
        plan.contains("scandal.duckdb.scalar")
            && plan.contains(" IN (")
            && !plan.contains("in_list"),
        "{plan}"
    );
    assert_same(&conn, &source, query)?;
    let measure = "SELECT sum(CASE WHEN id < 100 THEN length(phone) ELSE length(reverse(phone)) END), \
                   count(DISTINCT price) FROM {t}";
    let plan = explain(measure)?;
    assert_eq!(plan.matches("scandal.duckdb.scalar").count(), 1, "{plan}");
    assert!(plan.contains("opts=CASE"), "{plan}");
    assert_same(&conn, &source, measure)?;
    assert_same(
        &conn,
        &source,
        "SELECT count(*), count(DISTINCT price) FROM {t} \
         WHERE id < 120 + 8 AND CAST(id AS TINYINT) > 0",
    )?;
    Ok(())
}

#[test]
fn zipped_lists_remap_each_output_and_filter_after_padding() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query(
        "CREATE TABLE native AS SELECT * FROM (VALUES
        (1, [1,2,NULL], [10]), (2, NULL, [20,21]), (3, [], []),
        (4, [4], NULL), (5, [5,6], [50,60])) t(id,xs,ys)",
    )?;
    let path = dir.path().join("zipped.parquet");
    conn.query(&format!(
        "COPY native TO '{}' (FORMAT PARQUET)",
        path.display()
    ))?;
    let source = format!("scandal_parquet('{}')", path.display());
    let sql = "SELECT id, unnest(xs) AS x, unnest(ys) AS y FROM {t}";
    let explain = format!("EXPLAIN (FORMAT JSON) {}", sql.replace("{t}", &source));
    let plan = format!("{:?}", rows(&conn, &explain)?);
    assert!(plan.contains("xs, ys"), "{plan}");
    for query in [
        format!("{sql} ORDER BY 1,2,3"),
        format!("SELECT y, id, x FROM ({sql}) WHERE x IS NULL OR y > 10 ORDER BY 2,1,3"),
        format!("SELECT SUM(y), COUNT(*) FROM ({sql}) WHERE x IS NULL"),
        "SELECT id, unnest(xs), unnest(ys) FROM {t} WHERE xs IS NOT NULL ORDER BY 1,2,3".to_owned(),
    ] {
        assert_same(&conn, &source, &query)?;
    }
    Ok(())
}

#[test]
fn having_requires_one_complete_count_scan() -> VortexResult<()> {
    // Isolate the process-wide scan counter from concurrent integration tests.
    const CHILD: &str = "SCANDAL_HAVING_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "pushdowns::having_requires_one_complete_count_scan",
            ])
            .env(CHILD, "1")
            .status()?;
        assert!(status.success());
        return Ok(());
    }
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    conn.query("CREATE TABLE native(k BIGINT)")?;
    conn.query("INSERT INTO native VALUES (-5000000000), (5000000000), (5000000000)")?;
    let path = format!("{}/counts.parquet", dir.path().display());
    fixture(&conn, "SELECT * FROM native", &path)?;
    let source = format!("scandal_parquet('{path}')");
    for (input, pushed) in [
        ("{t}", true),
        ("(SELECT k FROM {t} UNION ALL SELECT k FROM {t}) u", false),
    ] {
        let sql =
            format!("SELECT k, count(*) FROM {input} GROUP BY k HAVING count(*) > 1 ORDER BY k");
        let explain = format!("EXPLAIN (FORMAT JSON) {}", sql.replace("{t}", &source));
        let plan = format!("{:?}", rows(&conn, &explain)?);
        assert_eq!(plan.contains("Group Having"), pushed, "{plan}");
        assert!(plan.contains("FILTER"), "{plan}");
        let emitted = &NATIVE_IO_STATS.scan_rows;
        let before = emitted.load(Ordering::Relaxed);
        assert_same(&conn, &source, &sql)?;
        if pushed {
            // The singleton must be discarded before DuckDB merges partials.
            assert_eq!(emitted.load(Ordering::Relaxed) - before, 1);
        }
    }
    Ok(())
}
