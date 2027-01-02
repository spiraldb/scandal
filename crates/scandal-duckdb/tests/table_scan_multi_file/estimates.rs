use super::fixture;
use super::{ArrayRef, ArrowWriter, Database, File, Path, RecordBatch, rows, tempdir};
use arrow_array::{Int32Array, StructArray};
use arrow_schema::{DataType, Field};
use std::sync::Arc;

#[rstest::rstest]
#[case::projection(
    "SELECT cx FROM (SELECT CAST(x AS TINYINT) cx, y, z FROM @) WHERE y % 2 = 0 AND cx = z"
)]
#[case::guard("SELECT x FROM @ WHERE y % 2 = 0 AND CAST(x AS TINYINT) = y")]
#[case::guarded_projection(
    "SELECT cx FROM (SELECT CAST(x AS TINYINT) cx, y, z FROM @) WHERE sign(y) = 0 AND cx = z"
)]
#[case::guarded_comparison("SELECT x FROM @ WHERE sign(y) = 0 AND CAST(x AS TINYINT) = y")]
#[case::two_pushed("SELECT x FROM @ WHERE y = 0 AND CAST(x AS TINYINT) = y")]
#[case::raw("SELECT CAST(x AS TINYINT) FROM @ WHERE x<100")]
#[case::length("SELECT strlen(b) FROM @ WHERE b <> 'no'")]
fn residuals(#[case] sql: &str) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let path = dir.path().display();
    let (start, y_type) = if sql.contains("cx") {
        (1, "INT")
    } else {
        (0, "BIGINT")
    };
    for format in ["parquet", "vortex"] {
        fixture(
            &conn,
            &format!(
                "SELECT x::BIGINT x,y::{y_type} y,1::TINYINT z,b FROM (VALUES ({start},0,'ok'),(1000,1,'no')) t(x,y,b)"
            ),
            &format!("{path}/t.{format}"),
        )?;
    }
    let query = |scan: &str, format: &str| {
        rows(
            &conn,
            &sql.replace('@', &format!("{scan}('{path}/t.{format}')")),
        )
    };
    // DuckDB can evaluate the cast before the modulo. When it throws,
    // it must be DuckDB's own conversion error, never a scan-time overflow.
    let native = query("read_parquet", "parquet");
    if !sql.contains('%') {
        assert!(
            matches!(&native, Ok(rows) if rows.len() == 1),
            "{sql}: {native:?}"
        );
    }
    for (scan, format) in [("scandal_parquet", "parquet"), ("scandal_vortex", "vortex")] {
        match (&native, query(scan, format)) {
            (Err(reference), Err(error)) => {
                assert!(reference.to_string().contains("Conversion Error"));
                assert!(error.to_string().contains("Conversion Error"), "{error}");
            }
            (Ok(reference), Ok(actual)) => {
                assert_eq!(format!("{actual:?}"), format!("{reference:?}"))
            }
            (expected, actual) => {
                return Err(format!("{sql} on {scan}: {actual:?}, expected {expected:?}").into());
            }
        }
    }
    Ok(())
}

fn write(path: &Path, nullable: bool) -> Result<(), Box<dyn std::error::Error>> {
    let child = Arc::new(Field::new("a", DataType::Int32, false));
    let nested = StructArray::new(
        vec![child].into(),
        vec![Arc::new(Int32Array::from(vec![1]))],
        nullable.then(|| vec![false].into()),
    );
    let scalar = Int32Array::from(vec![(!nullable).then_some(1)]);
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("x", Arc::new(scalar) as ArrayRef, nullable),
        ("s", Arc::new(nested), nullable),
    ])?;
    let mut writer = ArrowWriter::try_new(File::create(path)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

#[rstest::rstest]
fn directory(
    #[values("x IS NULL", "s IS NULL", "true")] predicate: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    write(&dir.path().join("a.parquet"), false)?;
    write(&dir.path().join("b.parquet"), true)?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let projection = if predicate == "true" {
        "x,s IS NULL"
    } else {
        "count(*)"
    };
    let sql = format!(
        "SELECT {projection} FROM @('{}/*.parquet') WHERE {predicate} ORDER BY ALL",
        dir.path().display()
    );
    let actual = rows(&conn, &sql.replace('@', "scandal_parquet"))?;
    assert_eq!(
        format!("{actual:?}"),
        format!("{:?}", rows(&conn, &sql.replace('@', "read_parquet"))?)
    );
    Ok(())
}

#[test]
fn replay() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("x.parquet");
    write(&path, false)?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET debug_verify_serializer=true")?;
    conn.query(&format!("PREPARE q AS WITH t AS NOT MATERIALIZED (SELECT * FROM scandal_parquet('{}')) SELECT count(*) FROM t WHERE x IS NULL",path.display()))?;
    write(&path, true)?;
    let actual = rows(&conn, "EXECUTE q")?;
    assert_eq!(
        format!("{actual:?}"),
        format!("{:?}", rows(&conn, "SELECT 1::BIGINT")?)
    );
    Ok(())
}

#[rstest::rstest]
#[case::ordinality(
    "SELECT * FROM (VALUES (1,2),(5,5)) v(x,y)",
    "SELECT x,y,ord FROM @ WITH ORDINALITY AS t(x,y,ord) WHERE x=y",
    "SELECT 5,5,2::BIGINT"
)]
#[case::mapping(
    "SELECT * FROM (VALUES (1,'ok',1),(2,'no',3)) v(a,b,c)",
    "SELECT b FROM @ WHERE a=c",
    "SELECT 'ok'"
)]
fn mapped_output(
    #[case] input: &str,
    #[case] query: &str,
    #[case] expected: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let path = dir.path().display();
    conn.query(&format!(
        "COPY ({input}) TO '{path}/t.parquet' (FORMAT parquet)"
    ))?;
    let actual = rows(
        &conn,
        &query.replace('@', &format!("scandal_parquet('{path}/t.parquet')")),
    )?;
    assert_eq!(
        format!("{actual:?}"),
        format!("{:?}", rows(&conn, expected)?)
    );
    Ok(())
}

#[test]
fn typed_bounds_across_join_and_nullable_constant() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let file = dir.path().join("bounds.parquet");
    conn.query(&format!(
        "COPY (SELECT * FROM (VALUES (1, 12.34, DATE '2001-01-01','constant label'),
         (2, 11.11, DATE '2001-02-02', NULL)) t(k,price,day_key,label))
         TO '{}' (FORMAT parquet)",
        file.display()
    ))?;
    let sql = format!(
        "SELECT k,label FROM scandal_parquet('{}') JOIN (VALUES (1,1),(2,1)) v(id,n) ON k=id
         WHERE (price>500 OR n=1) AND day_key>=DATE '2001-01-01' ORDER BY k",
        file.display()
    );
    let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {sql}"))?);
    assert!(!plan.contains("500"), "{plan}");
    let expected = rows(&conn, "VALUES (1,'constant label'), (2,NULL)")?;
    assert_eq!(format!("{:?}", rows(&conn, &sql)?), format!("{expected:?}"));
    Ok(())
}

#[rstest::rstest]
#[case("SUM(CASE WHEN x<=100 AND CAST(x AS TINYINT)=10 THEN v ELSE 0 END)")]
#[case("COUNT(*) FILTER (WHERE x<=100 AND CAST(x AS TINYINT)=10)")]
fn guarded_measure(#[case] measure: &str) -> Result<(), Box<dyn std::error::Error>> {
    let reader = "scandal_parquet";
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let file = dir.path().join("t.parquet");
    conn.query(&format!("COPY (SELECT * FROM (VALUES (1,10::BIGINT,5),(1,1000,7)) t(k,x,v)) TO '{}' (FORMAT PARQUET)",file.display()))?;
    let sql = format!(
        "SELECT k,{measure} FROM {reader}('{}') GROUP BY k",
        file.display()
    );
    let expected = rows(&conn, &sql.replace(reader, "read_parquet"));
    let actual = rows(&conn, &sql);
    match expected {
        Ok(expected) => assert_eq!(format!("{:?}", actual?), format!("{expected:?}")),
        Err(e) => {
            assert!(measure.contains("FILTER") && e.to_string().contains("Conversion Error"));
            assert!(actual.unwrap_err().to_string().contains("Conversion Error"));
        }
    }
    Ok(())
}
#[test]
fn directory_bounds_cover_all_partition_values() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for y in 1998..=2000 {
        let path = dir.path().join(format!("year={y}"));
        std::fs::create_dir(&path)?;
        conn.query(&format!(
            "COPY (SELECT i FROM range(100) t(i)) TO '{}/a.parquet' (FORMAT PARQUET)",
            path.display()
        ))?;
    }
    let source = format!(
        "scandal_parquet('{}/*/*.parquet', hive_partitioning=true, filename='src')",
        dir.path().display()
    );
    let explain = |suffix: &str| {
        rows(&conn, &format!("EXPLAIN SELECT i FROM {source} {suffix}")).map(|r| format!("{r:?}"))
    };
    let plan = explain("WHERE year=1999")?;
    assert!(plan.contains("~100 rows"), "{plan}");
    for year in [1997, 2001] {
        let outside = dir.path().join(format!("{year}.parquet"));
        conn.query(&format!(
            "COPY (SELECT {year}::BIGINT AS y) TO '{}' (FORMAT PARQUET)",
            outside.display()
        ))?;
        let plan = explain(&format!(
            "JOIN read_parquet('{}') ON year=y",
            outside.display()
        ))?;
        assert!(plan.contains("Empty Result"), "{plan}");
    }
    Ok(())
}

#[test]
fn iceberg_summary_without_opening_the_manifest_list() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("v2.metadata.json");
    let metadata =
        include_str!("../../../scandal-iceberg/tests/data/address/metadata/v2.metadata.json");
    std::fs::write(
        &path,
        metadata.replace(
            r#""snapshot-id": 10"#,
            r#""snapshot-id": 10, "summary": {"total-records":"107","total-position-deletes":"7"}"#,
        ),
    )?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    // Only the metadata exists here. Planning cannot depend on opening the list.
    let plan = rows(
        &conn,
        &format!(
            "EXPLAIN SELECT x FROM scandal_iceberg('{}')",
            path.display()
        ),
    )?;
    assert!(format!("{plan:?}").contains("~100 rows"), "{plan:?}");
    Ok(())
}

#[test]
fn absorbed_filter_reports_the_surviving_join_key_domain() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempdir()?;
    let path = dir.path().display();
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query(&format!(
        "COPY (SELECT i k, i%10 flag FROM range(100) t(i)) TO '{path}/dim.parquet'"
    ))?;
    for part in 0..2 {
        conn.query(&format!(
            "COPY (SELECT i%100 fk FROM range(1000) t(i)) TO '{path}/fact{part}.parquet'"
        ))?;
    }
    let sql = format!(
        "SELECT fk FROM scandal_parquet('{path}/fact*.parquet')
         JOIN scandal_parquet('{path}/dim.parquet') ON fk=k WHERE flag=3"
    );
    let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {sql}"))?);
    assert!(
        plan.contains("~10 rows") && plan.contains("~200 rows"),
        "{plan}"
    );
    assert_eq!(rows(&conn, &sql)?.len(), 200);

    // The selected keys are contained in the two fact files, although
    // the unfiltered lookup table covers a much larger domain.
    conn.query(&format!(
        "COPY (SELECT i k, i // 10 bucket FROM range(1000) t(i)) TO '{path}/wide.parquet'"
    ))?;
    let wide = sql
        .replace("dim.parquet", "wide.parquet")
        .replace("flag", "bucket");
    let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {wide}"))?);
    assert!(plan.contains("~200 rows"), "{plan}");
    assert_eq!(rows(&conn, &wide)?.len(), 200);
    Ok(())
}

#[test]
fn listing_estimate_uses_the_ends_without_pruning_the_middle()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().display();
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    for (part, count) in [10, 1000, 30].into_iter().enumerate() {
        conn.query(&format!(
            "COPY (SELECT i FROM range({count}) t(i)) TO '{path}/{part}.parquet'"
        ))?;
    }
    let sql = format!("SELECT i FROM scandal_parquet('{path}/*.parquet')");
    for readers in [0, 1] {
        conn.query(&format!("SET async_threads={readers}"))?;
        let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {sql}"))?);
        assert!(plan.contains("~60 rows"), "{plan}");
        assert_eq!(rows(&conn, &format!("{sql} WHERE i=501"))?.len(), 1);
    }
    Ok(())
}

#[test]
fn nullable_join_keys_after_exact_and_residual_filters() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().display();
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET debug_verify_serializer=true")?;
    conn.query("CREATE TABLE keys AS SELECT * FROM (VALUES (NULL), (1), (2), (9)) t(k)")?;
    for i in 0..2 {
        conn.query(&format!(
            "COPY (SELECT * FROM (VALUES (NULL, 2), (1, 3), (2, 1), (3, 4)) t(fk, v))
             TO '{path}/{i}.parquet'"
        ))?;
    }
    let scan = format!("scandal_parquet('{path}/*.parquet')");
    let compare = |sql: &str| -> Result<(), Box<dyn std::error::Error>> {
        let actual = rows(&conn, &sql.replace('@', &scan))?;
        let reference = rows(&conn, &sql.replace('@', &scan.replace("scandal_", "read_")))?;
        assert_eq!(format!("{actual:?}"), format!("{reference:?}"), "{sql}");
        Ok(())
    };
    let explain = |sql: &str| {
        let sql = format!("EXPLAIN (FORMAT JSON) {}", sql.replace('@', &scan));
        rows(&conn, &sql).map(|plan| match &plan[0][1] {
            super::ExtractedValue::Varchar(json) => json.to_string(),
            _ => panic!("unexpected plan {plan:?}"),
        })
    };
    // The null test costs one row in the scan and nothing above it.
    let plan = explain(&format!(
        "SELECT fk FROM scandal_parquet('{path}/0.parquet') WHERE fk IS NOT NULL"
    ))?;
    assert!(
        !plan.contains("FILTER")
            && plan.matches("Estimated Cardinality").count() == 1
            && plan.contains(r#""Estimated Cardinality": "3""#),
        "{plan}"
    );
    let exists = "SELECT k FROM keys WHERE EXISTS (SELECT * FROM @ WHERE k=fk AND v>1) ORDER BY k";
    let plan = explain(exists)?;
    assert!(
        plan.contains("HASH_JOIN") && !plan.contains("NOT DISTINCT FROM"),
        "{plan}"
    );
    for sql in [
        exists,
        "SELECT k FROM keys WHERE NOT EXISTS (SELECT * FROM @ WHERE k=fk) ORDER BY k",
        "SELECT k FROM keys ANTI JOIN @ ON k IS NOT DISTINCT FROM fk ORDER BY k",
        "SELECT count(*) FROM keys WHERE k NOT IN (SELECT fk FROM @)",
        "SELECT k FROM keys WHERE k NOT IN (SELECT fk FROM @ WHERE fk<v) ORDER BY k",
        "SELECT k, fk FROM keys JOIN @ ON k IS NOT DISTINCT FROM fk ORDER BY ALL",
        "SELECT k, fk FROM keys JOIN @ ON k IS NOT DISTINCT FROM fk WHERE fk<v ORDER BY ALL",
        "SELECT k, fk FROM keys JOIN @ ON k IS NOT DISTINCT FROM fk WHERE fk IS NULL OR fk<v ORDER BY ALL",
    ] {
        compare(sql)?;
    }
    // A host expression can accept a null from either side of the join.
    let residual = "SELECT k, fk FROM keys JOIN @ ON k IS NOT DISTINCT FROM fk
                    WHERE coalesce(fk % 2, 1) + floor(random())=1 ORDER BY ALL";
    let plan = explain(residual)?;
    assert!(plan.contains("FILTER"), "{plan}");
    compare(residual)?;

    conn.query(&format!(
        "PREPARE nullable AS SELECT k, fk FROM keys JOIN {scan} ON k IS NOT DISTINCT FROM fk
         WHERE $1 OR fk<v ORDER BY ALL"
    ))?;
    for pass in [false, true, false, true] {
        let actual = rows(&conn, &format!("EXECUTE nullable({pass})"))?;
        assert_eq!(actual.len(), if pass { 6 } else { 2 });
    }
    Ok(())
}

#[test]
fn extended_bounds_survive_wide_values_and_nan() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let file = dir.path().join("typed.parquet");
    conn.query(&format!(
        "COPY (SELECT i, (100000000000000000000 + i)::DECIMAL(30,0) AS w,
         TIMESTAMP '2020-01-01' + i * INTERVAL 1 SECOND AS ts,
         CASE WHEN i = 1 THEN 'NaN'::DOUBLE ELSE 3.0 END AS f,
         CASE WHEN i = 1 THEN struct_pack(x := i) END AS s FROM range(2) t(i))
         TO '{}' (FORMAT parquet)",
        file.display()
    ))?;
    let sql = format!(
        "SELECT i FROM scandal_parquet('{}') JOIN (VALUES (0,1),(1,1)) v(id,n) ON i=id
         WHERE (w < 90000000000000000000 OR n=1) AND (ts > TIMESTAMP '2022-01-01' OR n=1)
         AND (f > 4 OR s.x IS NULL) ORDER BY i",
        file.display()
    );
    let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {sql}"))?);
    assert!(
        !plan.contains("9000000000") && !plan.contains("2022-01-01"),
        "{plan}"
    );
    assert_eq!(
        format!("{:?}", rows(&conn, &sql)?),
        format!("{:?}", rows(&conn, "SELECT * FROM range(2)")?)
    );
    Ok(())
}

#[test]
fn partitioned_aggregate_uses_each_files_key() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET threads=4")?;
    let path = dir.path().display();
    conn.query(&format!("COPY (SELECT i + (i%3) * 1048576 AS i, ('part_' || (i % 3)) AS k FROM range(180000) t(i)) TO '{path}/parts' (FORMAT parquet, PARTITION_BY(k), ROW_GROUP_SIZE 4096)"))?;
    let sql = format!(
        "SELECT k, bit_or(i) FROM scandal_parquet('{path}/parts/*/*.parquet') GROUP BY k ORDER BY k"
    );
    let plan = format!("{:?}", rows(&conn, &format!("EXPLAIN {sql}"))?);
    assert!(plan.to_lowercase().contains("partitioned"), "{plan}");
    let expected = rows(&conn, &sql.replace("scandal_parquet", "read_parquet"))?;
    assert_eq!(format!("{:?}", rows(&conn, &sql)?), format!("{expected:?}"));
    Ok(())
}

#[test]
fn mixed_distinct_preserves_filter_order() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    let file = dir.path().join("guard.parquet");
    conn.query(&format!(
        "COPY (SELECT * FROM (VALUES (1,10,'a'),(0,200,'b')) t(flag,x,s)) TO '{}' (FORMAT PARQUET)",
        file.display()
    ))?;
    for query in [
        "SELECT count(DISTINCT s),count(*) FROM (SELECT * FROM @ WHERE flag=1) WHERE x::TINYINT>0",
        "SELECT lower(s),count(DISTINCT flag),count(*) FROM (SELECT * FROM @ WHERE flag=1) WHERE x::TINYINT>0 GROUP BY 1",
        "SELECT count(DISTINCT s),count(*) FROM @ WHERE flag=1 AND x::TINYINT>0",
        "SELECT s,count(*) FROM (SELECT * FROM @ WHERE flag=1) WHERE x::TINYINT>0 GROUP BY 1",
    ] {
        let sql = query.replace('@', &format!("scandal_parquet('{}')", file.display()));
        let expected = rows(&conn, &sql.replace("scandal_parquet", "read_parquet"))?;
        assert_eq!(
            format!("{:?}", rows(&conn, &sql)?),
            format!("{expected:?}"),
            "{sql}"
        );
    }
    Ok(())
}
