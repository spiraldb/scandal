//! Compare the same generated expression with DuckDB after materialization.
use super::{Database, ExtractedValue, VortexResult, rows, tempdir};
use scandal::format::{FileFormat, Formats};
use scandal::plan::{Cell, Children, ColumnPlan, Plan, Span};
use std::sync::Arc;
use vortex::array::arrays::{ConstantArray, DictArray, PrimitiveArray, RunEnd, VarBinViewArray};
use vortex::array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex::dtype::{DType, Nullability, StructFields};
use vortex::session::VortexSession;

#[derive(Debug)]
struct Encoded(Arc<Plan>);

impl FileFormat for Encoded {
    fn name(&self) -> &str {
        "encoded"
    }
    fn extensions(&self) -> &[&str] {
        &["encoded"]
    }
    fn open(&self, _: Span, _: &VortexSession) -> Cell<Arc<Plan>> {
        Cell::ready(Arc::clone(&self.0))
    }
}

fn group(values: Vec<ArrayRef>) -> VortexResult<Arc<Plan>> {
    let dtype = DType::Struct(
        StructFields::new(
            ["x", "s"].into_iter().collect(),
            values.iter().map(|v| v.dtype().clone()).collect(),
        ),
        Nullability::NonNullable,
    );
    let columns = values
        .into_iter()
        .map(ColumnPlan::resident)
        .collect::<Vec<_>>();
    Ok(Arc::new(Plan::group(
        columns[0].rows(),
        dtype,
        Children::resident(columns),
    )?))
}

fn same(expected: ExtractedValue, actual: ExtractedValue, sql: &str) {
    match (expected, actual) {
        (ExtractedValue::Null, ExtractedValue::Null) => (),
        (ExtractedValue::Float(a), ExtractedValue::Float(b)) => {
            assert_eq!(a.to_bits(), b.to_bits(), "{sql}")
        }
        (ExtractedValue::Double(a), ExtractedValue::Double(b)) => {
            assert_eq!(a.to_bits(), b.to_bits(), "{sql}")
        }
        (
            ExtractedValue::Decimal(precision, scale, a),
            ExtractedValue::Decimal(width, digits, b),
        ) => {
            assert_eq!((precision, scale, a), (width, digits, b), "{sql}")
        }
        (ExtractedValue::Date(a), ExtractedValue::Date(b)) => assert_eq!(a, b, "{sql}"),
        (ExtractedValue::Timestamp(a), ExtractedValue::Timestamp(b)) => assert_eq!(a, b, "{sql}"),
        (ExtractedValue::Boolean(a), ExtractedValue::Boolean(b)) => assert_eq!(a, b, "{sql}"),
        (ExtractedValue::Integer(a), ExtractedValue::Integer(b)) => assert_eq!(a, b, "{sql}"),
        (ExtractedValue::BigInt(a), ExtractedValue::BigInt(b)) => assert_eq!(a, b, "{sql}"),
        (ExtractedValue::HugeInt(a), ExtractedValue::HugeInt(b)) => assert_eq!(a, b, "{sql}"),
        (ExtractedValue::Varchar(a), ExtractedValue::Varchar(b)) => assert_eq!(a, b, "{sql}"),
        (a, b) => panic!("{sql}: {a:?} vs {b:?}"),
    }
}

#[test]
fn scalar_expressions_on_encoded_columns() -> VortexResult<()> {
    let dir = tempdir()?;
    let file = dir.path().join("t.encoded");
    std::fs::write(&file, b"fixture")?;
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut seed = 925u32;
    let mut draw = || {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed
    };
    let words = [
        "Alpha",
        "İstanbul",
        "ſ",
        "ß",
        "",
        "Café",
        "ABCDEFghijklmnopqrstuvwxyz",
        "new",
    ];
    let n = 2053;
    let ints = PrimitiveArray::from_option_iter(
        (0..n).map(|i| (i % 13 != 0).then(|| (draw() % 100000) as i32 - 50000)),
    )
    .into_array();
    let strings = VarBinViewArray::from_iter_nullable_str(
        (0..n).map(|i| (i % 7 != 0).then(|| words[draw() as usize % words.len()])),
    )
    .into_array();
    let values = [ints, strings];
    let mut groups = vec![group(values.to_vec())?];
    let codes =
        PrimitiveArray::from_option_iter((0..3 * n).map(|i| (i % 11 != 0).then(|| draw() % n)))
            .into_array();
    let ends = PrimitiveArray::from_iter((1..=n).map(|i| i * 3)).into_array();
    let mut dictionaries = Vec::new();
    let mut runs = Vec::new();
    for v in &values {
        dictionaries.push(DictArray::try_new(codes.clone(), v.clone())?.into_array());
        runs.push(RunEnd::try_new(ends.clone(), v.clone(), &mut ctx)?.into_array());
    }
    groups.push(group(dictionaries)?);
    groups.push(group(runs)?);
    for i in [0, 1] {
        let cols = values
            .iter()
            .map(|v| Ok(ConstantArray::new(v.execute_scalar(i, &mut ctx)?, 71).into_array()))
            .collect::<VortexResult<_>>()?;
        groups.push(group(cols)?);
    }
    let fixture = Encoded(Arc::new(Plan::concat(groups[0].dtype().clone(), groups)?));
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    db.register_formats(session, Formats::new().file(fixture))?;
    let conn = db.connect()?;
    conn.query("SET threads=1")?;
    let scan = format!("scandal_encoded('{}')", file.display());
    conn.query(&format!("CREATE TEMP TABLE plain AS SELECT * FROM {scan}"))?;
    conn.query(&format!("CREATE VIEW encoded AS SELECT * FROM {scan}"))?;
    let check = |sql: &str| -> VortexResult<()> {
        let want = rows(&conn, &sql.replace('@', "plain"))?;
        let actual = rows(&conn, &sql.replace('@', &scan))?;
        assert_eq!(want.len(), actual.len(), "{sql}");
        for (expected, actual) in want.into_iter().zip(actual) {
            assert_eq!(expected.len(), actual.len(), "{sql}");
            for (a, b) in expected.into_iter().zip(actual) {
                same(a, b, sql);
            }
        }
        Ok(())
    };
    for _ in 0..6 {
        let k = draw() % 89 + 1;
        let float_fn = ["sin", "atan", "cos"][draw() as usize % 3];
        let unit = ["hour", "day", "second"][draw() as usize % 3];
        let text_fn = ["lower", "upper", "reverse"][draw() as usize % 3];
        let sql = format!(
            "SELECT {text_fn}(s), {float_fn}(x/{k}.0), x::FLOAT * -0.0::FLOAT,
                    round(x::DECIMAL(16,3)/{k}, 2)::DECIMAL(16,2),
                    date_trunc('{unit}',make_timestamp(x*{k}::BIGINT)),
                    x+{k}, count(*) FROM @ GROUP BY ALL ORDER BY ALL"
        );
        let plan = rows(&conn, &format!("EXPLAIN {}", sql.replace('@', &scan)))?;
        assert!(
            format!("{plan:?}").contains("Grouped Keys"),
            "{sql}: {plan:?}"
        );
        check(&sql)?;
        check(&format!(
            "SELECT lower(s),sum(x+{k}) FROM @ WHERE x%{k} > 0 AND regexp_matches(s,'[a-z]') GROUP BY lower(s) ORDER BY 1"
        ))?;
    }
    check("SELECT s COLLATE nocase = 'alpha',count(*) FROM @ GROUP BY 1 ORDER BY 1")?;
    let grouped = "SELECT lower(s), sum(abs(x)) FROM @ WHERE regexp_matches(s,'[a-z]') GROUP BY lower(s) ORDER BY 1";
    let plan = rows(&conn, &format!("EXPLAIN {}", grouped.replace('@', &scan)))?;
    let plan = format!("{plan:?}");
    assert!(
        plan.contains("Grouped Keys") && plan.contains("regexp_matches") && plan.contains("abs("),
        "{plan}"
    );
    check(grouped)?;
    // The integer list sum is HUGEINT. Keep it inside DuckDB's tree and
    // pass the exactly representable BIGINT result across the boundary.
    let lambda = "SELECT coalesce(lower(s),'missing'), list_sum(list_transform([x,x+1],lambda g:g+x))::BIGINT, count(*) FROM @ GROUP BY ALL ORDER BY ALL";
    let plan = rows(
        &conn,
        &format!("EXPLAIN {}", lambda.replace('@', "encoded")),
    )?;
    let plan = format!("{plan:?}");
    assert!(
        plan.contains("Grouped Keys") && plan.contains("list_transform"),
        "{plan}"
    );
    check(lambda)?;
    let projection = "SELECT v IS NULL, v FROM (SELECT lower(s) AS v FROM @)";
    let plan = rows(
        &conn,
        &format!("EXPLAIN {}", projection.replace('@', &scan)),
    )?;
    assert!(
        !format!("{plan:?}").contains("scandal.duckdb.scalar"),
        "{plan:?}"
    );
    check(projection)?;
    let volatile = rows(
        &conn,
        "EXPLAIN SELECT count(*) FROM encoded WHERE x + random() > 0",
    )?;
    assert!(!format!("{volatile:?}").contains("scandal.duckdb.scalar"));
    check(
        "SELECT lower(s), count(*) FROM @ WHERE x < 128 AND x >= -128 AND abs(x::TINYINT::INT) < 32 GROUP BY lower(s) ORDER BY 1",
    )?;
    Ok(())
}

#[test]
fn scalar_boundaries_preserve_types_and_errors() -> VortexResult<()> {
    let dir = tempdir()?;
    let file = dir.path().join("scalar.parquet");
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query(&format!(
        "COPY (SELECT i AS x FROM range(4) t(i)) TO '{}' (FORMAT PARQUET)",
        file.display()
    ))?;
    for sql in [
        "SELECT to_json(x),count(*) FROM @ GROUP BY 1 ORDER BY 1",
        "SELECT min(to_json(x)) FROM @",
        "SELECT count(*) FROM @ WHERE [to_json(x)] IS NOT NULL",
        "SELECT count(*) FROM @ WHERE struct_pack(a := to_json(x)) IS NOT NULL",
        "SELECT count(*) FROM @ WHERE (CASE WHEN x>0 THEN NULL ELSE NULL END) IS NULL",
        "SELECT count(*) FROM @ WHERE struct_pack(a := NULL,b := x) IS NOT NULL",
        "SELECT count(*) FROM @ WHERE (CASE WHEN x>0 THEN [NULL] ELSE [] END) IS NOT NULL",
    ] {
        let input = |reader| sql.replace('@', &format!("{reader}('{}')", file.display()));
        let native = rows(&conn, &input("read_parquet"))?;
        let scan = rows(&conn, &input("scandal_parquet"))?;
        assert_eq!(format!("{native:?}"), format!("{scan:?}"), "{sql}");
    }
    let sql = format!(
        "SELECT count(*) FROM scandal_parquet('{}') WHERE (x+200)::TINYINT=0",
        file.display()
    );
    let plan = rows(&conn, &format!("EXPLAIN {sql}"))?;
    assert!(
        format!("{plan:?}").contains("scandal.duckdb.scalar"),
        "{plan:?}"
    );
    let error = rows(&conn, &sql).unwrap_err().to_string();
    assert!(
        error.contains("Conversion Error")
            && !error.contains("Invalid Input Error")
            && !error.contains("exception_type"),
        "{error}"
    );
    Ok(())
}

#[test]
fn list_reductions_below_arithmetic_keep_null_and_wide_results() -> VortexResult<()> {
    let dir = tempdir()?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    conn.query("SET debug_verify_serializer=true")?;
    conn.query(
        "CREATE TABLE native AS SELECT i, v::UBIGINT[] AS v FROM (VALUES
         (1, NULL), (2, []), (3, [NULL]), (4, [NULL, 2, 0, 2]),
         (5, [18446744073709551615, 1])) t(i,v)",
    )?;
    let path = dir.path().display();
    conn.query(&format!(
        "COPY native TO '{path}/lists.parquet' (FORMAT parquet)"
    ))?;
    let scan = format!("scandal_parquet('{path}/lists.parquet')");
    conn.query(&format!("CREATE VIEW forwarded AS SELECT v, i FROM {scan}"))?;
    for query in [
        "SELECT i, list_sum(list_transform(v, lambda x: x IS NOT NULL)) AS n FROM forwarded",
        "SELECT i, sum(list_sum(v)) AS total FROM forwarded GROUP BY i",
    ] {
        let plan = rows(&conn, &format!("EXPLAIN (FORMAT JSON) {query}"))?;
        assert!(
            format!("{plan:?}").contains("scandal.list_reduce"),
            "{plan:?}"
        );
        super::assert_same(
            &conn,
            "forwarded",
            &format!("{} ORDER BY i", query.replace("forwarded", "{t}")),
        )?;
    }
    for sql in [
        "SELECT i, list_sum(v), list_count(v), list_sum(list_transform(v, lambda g:g IS NOT NULL)),
         list_sum(list_transform(v, lambda g:g=2)) FROM {t} ORDER BY i",
        "SELECT i, list_sum(v)::DOUBLE / (2 * list_sum(list_transform(v,lambda g:g IS NOT NULL)))
         FROM {t} ORDER BY i",
        "SELECT i, sum(list_sum(v)) FROM {t} GROUP BY i ORDER BY i",
        "SELECT sum(list_sum(v)) FROM {t}",
    ] {
        let plan = rows(
            &conn,
            &format!("EXPLAIN (FORMAT JSON) {}", sql.replace("{t}", &scan)),
        )?;
        assert!(
            format!("{plan:?}").contains("scandal.list_reduce"),
            "{plan:?}"
        );
        super::assert_same(&conn, &scan, sql)?;
    }
    Ok(())
}
