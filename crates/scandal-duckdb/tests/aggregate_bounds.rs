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
    for (measure, expected, narrow) in [
        ("sum(v)", ["-1.00", "0.00"], true),
        ("count(*)", ["10000"; 2], true),
        ("sum(w)", ["9000000000000000000000"; 2], false),
    ] {
        let sql = format!("SELECT k, ({measure})::VARCHAR FROM next_parquet('{path}') GROUP BY k ORDER BY k");
        let mut result = Vec::new();
        for chunk in conn.query(&sql)? {
            for row in 0..chunk.len() {
                let cell = chunk.get_vector(1).get_value(row, chunk.len()).unwrap();
                let ExtractedValue::Varchar(text) = cell.extract() else { panic!("expected value") };
                result.push(text.as_str().to_owned());
            }
        }
        assert_eq!(result, expected);
        let mut plan = String::new();
        for chunk in conn.query(&format!("EXPLAIN {sql}"))? {
            for i in 0..chunk.len() {
                let cell = chunk.get_vector(1).get_value(i, chunk.len()).unwrap();
                if let ExtractedValue::Varchar(text) = cell.extract() {
                    plan.push_str(text.as_str());
                }
            }
        }
        assert_eq!(plan.contains("sum_no_overflow"), narrow, "{measure} {plan}");
    }
    Ok(())
}
