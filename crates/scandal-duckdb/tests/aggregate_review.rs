#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::tests_outside_test_module,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
#[path = "../../scandal/tests/support/host_aggregates.rs"]
mod cases;

use scandal_duckdb::{ConnectionRef, Database, ExtractedValue};
use std::path::PathBuf;
use tempfile::tempdir;
use vortex_error::{VortexResult, vortex_err};

fn run(conn: &ConnectionRef, sql: &str) -> cases::Answer {
    let result = conn.query(sql).map_err(|e| e.to_string())?;
    let n = result.column_count() as usize;
    let types = (0..n)
        .map(|i| format!("{:?}", result.column_type(i)))
        .collect::<Vec<_>>();
    let mut rows = vec![];
    for chunk in result {
        for row in 0..chunk.len() {
            rows.push(
                (0..n)
                    .map(|col| {
                        match chunk
                            .get_vector(col)
                            .get_value(row, chunk.len())
                            .unwrap()
                            .extract()
                        {
                            ExtractedValue::Double(0.) => "0".to_string(),
                            ExtractedValue::Double(x) if !sql.contains("avg(d") => {
                                format!("{x:.12e}")
                            }
                            value => format!("{value:?}"),
                        }
                    })
                    .collect::<Vec<_>>(),
            );
        }
    }
    rows.sort();
    Ok((types.join(","), rows))
}

/// DuckDB adds unscaled DECIMAL(38, s) values in signed HUGEINT
/// (-2^127..=2^127-1). A partial or final DECIMAL must additionally
/// have absolute value below 10^38. Different addition orders may hit
/// either boundary before cancellation. Successful results must agree.
fn compare(id: usize, sql: &str, native: cases::Answer, next: cases::Answer) -> bool {
    if let (Err(error), Ok(_)) | (Ok(_), Err(error)) = (&native, &next)
        && (sql.contains("sum(d") || sql.contains("avg(d"))
        && (error.contains("Overflow in HUGEINT addition")
            || error.contains("AVG sum overflow")
            || error.contains("does not fit in precision of decimal(38,"))
    {
        return true;
    }
    cases::compare(id, sql, native, next)
}

fn check_decimals(conn: &ConnectionRef, seed: usize, files: &[PathBuf]) -> usize {
    let mut failures = 0;
    let paths = files
        .iter()
        .map(|p| format!("'{}'", p.display()))
        .collect::<Vec<_>>()
        .join(",");
    for sql in cases::DECIMAL_QUERIES {
        let query = |reader| sql.replace("from t", &format!("from {reader}_parquet([{paths}])"));
        let actual = query("scandal");
        let plan = run(conn, &format!("explain (format json) {actual}")).unwrap();
        let plan = plan.1[0].join("");
        assert!(
            plan.contains("Grouped Measures") || plan.contains("Aggregations"),
            "seed {seed}: {actual} {plan}"
        );
        if !compare(seed, sql, run(conn, &query("read")), run(conn, &actual)) {
            failures += 1;
        }
    }
    failures
}

#[test]
fn decimal_totals() -> VortexResult<()> {
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for workers in [1, 4] {
        conn.query(&format!("SET threads={workers}"))?;
        for parts in [1, 2, 4] {
            for scenario in 0..4 {
                let dir = tempdir()?;
                let (_, files) = cases::overflow(dir.path(), scenario, parts);
                if parts == 1 && scenario == 0 {
                    // The native reader can fail on the second value. Check
                    // cancellation independently while the total is still one state.
                    let sql = format!(
                        "select sum(d) from scandal_parquet('{}')",
                        files[0].display()
                    );
                    let (_, rows) = run(&conn, &sql).map_err(|e| vortex_err!("{e}"))?;
                    assert_eq!(rows, [["Decimal(38, 2, 0)"]]);
                }
                assert_eq!(
                    check_decimals(&conn, scenario, &files),
                    0,
                    "parts {parts}, workers {workers}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn generated_aggregates() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    let mut failures = 0;
    let mut errors = 0;
    let seeds = cases::seeds();
    let mut comparisons = 0;
    for seed in seeds {
        let path = dir.path().join(format!("{seed}-a.parquet"));
        drop(cases::input(seed, &path));
        let (_, files) = cases::files(seed, dir.path());
        failures += check_decimals(&conn, seed, &files);
        comparisons += cases::DECIMAL_QUERIES.len();
        let first = path.display();
        let other = dir.path().join(format!("{seed}-b.parquet"));
        conn.query(&format!(
            "COPY (SELECT * REPLACE (NULL::BIGINT AS i) FROM read_parquet('{first}') LIMIT 1) TO '{}' (FORMAT PARQUET)",
            other.display()
        ))?;
        let mut queries = cases::queries(seed, true);
        queries.extend([
            "select cast(i as tinyint) from t where i < 128".into(),
            "select strlen(s) from t where s <> 'x'".into(),
            "select i from t where i < 128 and cast(i as tinyint) = k".into(),
            "select count(*) from files where i is null".into(),
        ]);
        for (j, sql) in queries.iter().enumerate() {
            let query = |reader| {
                sql.replace("from t", &format!("from {reader}_parquet('{first}')"))
                    .replace(
                        "from files",
                        &format!("from {reader}_parquet(['{first}', '{}'])", other.display()),
                    )
            };
            let native = run(&conn, &query("read"));
            let next = run(&conn, &query("scandal"));
            comparisons += 1;
            errors += usize::from(native.is_err() && next.is_err());
            if !compare(seed * queries.len() + j, sql, native, next) {
                failures += 1;
            }
        }
    }
    eprintln!("{comparisons} comparisons, {errors} both errored");
    assert_eq!(failures, 0);
    Ok(())
}

#[test]
fn same_size_refresh_with_preserved_mtime() -> VortexResult<()> {
    let dir = tempdir()?;
    let path = dir.path().join("refreshed.parquet");
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let query = |reader| -> VortexResult<Vec<String>> {
        let mut values = vec![];
        for chunk in conn.query(&format!(
            "select max(x), sum(x) from {reader}_parquet('{}')",
            path.display()
        ))? {
            for i in 0..2 {
                values.push(format!(
                    "{:?}",
                    chunk
                        .get_vector(i)
                        .get_value(0, chunk.len())
                        .unwrap()
                        .extract()
                ));
            }
        }
        Ok(values)
    };
    for x in [10, 20] {
        cases::replace(&path, x);
        std::fs::File::options()
            .write(true)
            .open(&path)?
            .set_modified(std::time::UNIX_EPOCH)?;
        assert_eq!(query("scandal")?, query("read")?, "x={x}");
    }
    Ok(())
}

#[test]
fn decimal_rounding() -> VortexResult<()> {
    let dir = tempdir()?;
    let path = dir.path().join("cents.parquet");
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("set threads=1")?;
    conn.query(&format!("copy (select 7 k, if(j=0,0.21,0)::decimal(9,2) d from range(6) v(j)) to '{}' (format parquet)",path.display()))?;
    let run = |reader| -> VortexResult<Vec<String>> {
        let mut values = vec![];
        for chunk in conn.query(&format!("select avg(d)::varchar, round(avg(d),2)::varchar from {reader}_parquet('{}') group by k order by k", path.display()))? {
            for i in 0..chunk.len() {
                for col in 0..2 {
                    values.push(chunk.get_vector(col).get_value(i,chunk.len()).unwrap().as_string().to_string());
                }
            }
        }
        Ok(values)
    };
    let native = run("read")?;
    let actual = run("scandal")?;
    assert_eq!(native, actual);
    Ok(())
}

#[test]
fn exact_averages_after_serialization() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("set threads=1")?;
    conn.query("set debug_verify_serializer=true")?;
    for p in 1..=38 {
        let path = dir.path().join(format!("avg{p}.parquet"));
        let (_, select) = cases::averages(p, &path);
        for group in ["", " group by k order by k"] {
            let sql = format!(
                "select {select} from scandal_parquet('{}'){group}",
                path.display()
            );
            let rows = |sql: &str| -> VortexResult<Vec<String>> {
                let result = conn.query(sql)?;
                let n = result.column_count() as usize;
                let mut rows = vec![];
                for chunk in result {
                    for row in 0..chunk.len() {
                        for col in 0..n {
                            rows.push(format!(
                                "{:?}",
                                chunk
                                    .get_vector(col)
                                    .get_value(row, chunk.len())
                                    .unwrap()
                                    .extract()
                            ));
                        }
                    }
                }
                Ok(rows)
            };
            let plan = rows(&format!("explain (format json) {sql}"))?.join("");
            let marker = if group.is_empty() {
                "Aggregations"
            } else {
                "Grouped Measures"
            };
            assert!(plan.contains(marker), "{plan}");
            assert_eq!(
                rows(&sql)?,
                rows(&sql.replace("scandal_parquet", "read_parquet"))?,
                "{sql}"
            );
        }
    }
    Ok(())
}

#[test]
fn decimal_above_precision_within_i128() -> VortexResult<()> {
    let dir = tempdir()?;
    let (_, files) = cases::overflow(dir.path(), 4, 1);
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for measure in ["min(d+d)", "max(d+d)", "sum(d+d)", "count(d+d)"] {
        let query = |reader| {
            run(
                &conn,
                &format!(
                    "select {measure} from {reader}_parquet('{}')",
                    files[0].display()
                ),
            )
        };
        let native = query("read");
        let actual = query("scandal");
        assert!(
            native.is_err() && actual.is_err(),
            "{measure} {native:?} {actual:?}"
        );
    }
    Ok(())
}
