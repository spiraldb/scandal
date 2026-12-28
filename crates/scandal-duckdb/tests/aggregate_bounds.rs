#![cfg_attr(
    test,
    allow(
        clippy::tests_outside_test_module,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Check the rewritten host aggregate and the SQL result together.
use scandal_duckdb::{Database, ExtractedValue};
use tempfile::tempdir;
use vortex_error::VortexResult;

#[test]
fn partial_merges_use_only_proven_widths() -> VortexResult<()> {
    let dir = tempdir()?;
    let path = dir.path().join("bounded.parquet");
    let path = path.display();
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    conn.query(&format!(
        "COPY (SELECT i%2 AS k, (i%3-1)::DECIMAL(9,2) AS v, \
         900000000000000000::DECIMAL(18,0) AS w FROM range(20000) t(i)) \
         TO '{path}' (FORMAT parquet)"
    ))?;
    for (measure, expected, merge) in [
        ("sum(v)", ["-1.00", "0.00"], "sum(#"),
        ("count(*)", ["10000"; 2], "scandal_merge_count("),
        ("sum(w)", ["9000000000000000000000"; 2], "sum(#"),
    ] {
        let sql = format!(
            "SELECT k, ({measure})::VARCHAR FROM next_parquet('{path}') GROUP BY k ORDER BY k"
        );
        // The original scan cannot merge grouped decimal partials in arbitrary
        // order. DuckDB must still be able to plan and execute those groups.
        for query in [&sql, &sql.replace("next_parquet", "scandal_parquet")] {
            let mut result = Vec::new();
            for chunk in conn.query(query)? {
                for row in 0..chunk.len() {
                    let cell = chunk.get_vector(1).get_value(row, chunk.len()).unwrap();
                    let ExtractedValue::Varchar(text) = cell.extract() else {
                        panic!("expected value")
                    };
                    result.push(text.as_str().to_owned());
                }
            }
            assert_eq!(result, expected, "{query}");
        }
        let mut plan = String::new();
        for chunk in conn.query(&format!("EXPLAIN {sql}"))? {
            for i in 0..chunk.len() {
                let cell = chunk.get_vector(1).get_value(i, chunk.len()).unwrap();
                if let ExtractedValue::Varchar(text) = cell.extract() {
                    plan.push_str(text.as_str());
                }
            }
        }
        // Decimal partials are DECIMAL(38, scale) even for narrow inputs.
        assert!(
            plan.contains("Grouped Keys") && plan.contains(merge),
            "{measure} {plan}"
        );
    }
    Ok(())
}

#[test]
fn partial_merge_preserves_distinct_nulls_and_prefixes() -> VortexResult<()> {
    let dir = tempdir()?;
    let path = dir.path().join("input.parquet");
    let path = path.display();
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    conn.query(&format!(
        "COPY (SELECT i%2 AS k, nullif(i%3, 1) AS v, 9000000000000000000::BIGINT AS w, \
         (i%7)::VARCHAR AS s, i+42 AS file_row_number \
         FROM range(200000) t(i)) TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE 2048)"
    ))?;
    conn.query(&format!("CREATE VIEW t AS FROM next_parquet('{path}')"))?;
    let mut missed = vec![];
    for (sql, marker) in [
        ("SELECT k, sum(w) FROM t GROUP BY k", "Grouped Keys"),
        (
            "SELECT k, count(DISTINCT v), count(*), min(w) FROM t GROUP BY k",
            "Grouped Keys",
        ),
        (
            "SELECT count(DISTINCT v), count(*), min(w) FROM t WHERE v>0",
            "Grouped Keys",
        ),
        (
            "SELECT count(DISTINCT v), count(*), sum(w) FROM t WHERE k>20",
            "Grouped Keys",
        ),
        (
            "SELECT sum(w), count(*) FROM (FROM t LIMIT 2051)",
            "Aggregations",
        ),
        (
            "SELECT k, count(*) FROM (FROM t LIMIT 2051) GROUP BY k",
            "Grouped Keys",
        ),
        ("SELECT sum(k+v), count(*) FROM t", "Aggregations"),
        (
            "SELECT s, min(s), count(*), count(DISTINCT v) FROM t WHERE s LIKE '%1%' AND s NOT LIKE 'a%' AND s <> '' GROUP BY s",
            "Grouped Keys",
        ),
        ("SELECT DISTINCT v FROM (FROM t LIMIT 2051)", "Grouped Keys"),
        (
            "SELECT count(*), min(file_row_number) FROM (FROM t LIMIT 2051 OFFSET 1000)",
            "Aggregations",
        ),
        (
            "SELECT k, max(file_row_number) FROM t GROUP BY k",
            "Grouped Keys",
        ),
    ] {
        let mut plan = String::new();
        for chunk in conn.query(&format!("EXPLAIN {sql}"))? {
            for i in 0..chunk.len() {
                let cell = chunk.get_vector(1).get_value(i, chunk.len()).unwrap();
                if let ExtractedValue::Varchar(text) = cell.extract() {
                    plan.push_str(text.as_str());
                }
            }
        }
        if !plan.contains(marker) {
            missed.push(format!("{sql}\n{plan}"));
        }
        let native = sql.replace("FROM t", &format!("FROM read_parquet('{path}')"));
        for chunk in conn.query(&format!(
            "({sql} EXCEPT ALL {native}) UNION ALL ({native} EXCEPT ALL {sql})"
        ))? {
            assert_eq!(chunk.len(), 0, "{sql}\n{plan}");
        }
    }
    assert!(missed.is_empty(), "{}", missed.join("\n"));
    Ok(())
}

#[test]
fn directory_extent_bounds_partial_counts_and_small_sums() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for file in 0..2 {
        let path = dir.path().join(format!("{file}.parquet"));
        conn.query(&format!(
            "COPY (SELECT i%3 k, CASE WHEN i%3<>0 THEN (-32768)::SMALLINT END v \
             FROM range(1000) t(i)) TO '{}' (FORMAT parquet)",
            path.display()
        ))?;
    }
    let path = dir.path().join("*.parquet");
    for (measure, merge) in [
        ("sum(v)", "sum_no_overflow("),
        ("avg(v)", "scandal_merge_avg("),
        ("count(v)", "scandal_merge_count("),
        ("sum(v::INTEGER)", "sum(#"),
    ] {
        let sql = format!(
            "SELECT k, {measure} FROM next_parquet('{}') GROUP BY k",
            path.display()
        );
        let native = sql.replace("next_parquet", "read_parquet");
        let mut plan = String::new();
        for chunk in conn.query(&format!("EXPLAIN {sql}"))? {
            for row in 0..chunk.len() {
                let cell = chunk.get_vector(1).get_value(row, chunk.len()).unwrap();
                if let ExtractedValue::Varchar(text) = cell.extract() {
                    plan.push_str(text.as_str());
                }
            }
        }
        assert!(plan.contains("Grouped Keys"), "{sql}\n{plan}");
        assert!(plan.contains(merge), "{sql}\n{plan}");
        for chunk in conn.query(&format!(
            "({sql} EXCEPT ALL {native}) UNION ALL ({native} EXCEPT ALL {sql})"
        ))? {
            assert_eq!(chunk.len(), 0, "{sql}\n{plan}");
        }
    }
    Ok(())
}
