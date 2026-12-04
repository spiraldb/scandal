use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    BooleanArray, Date32Array, Int64Array, LargeStringArray, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use duckdb::Connection;
use parquet::arrow::ArrowWriter;
use scandal_duckdb::register_scandal_functions;
use tempfile::tempdir;
use vortex::VortexSessionDefault;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinArray};
use vortex_array::dtype::FieldNames;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_file::WriteOptionsSessionExt;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

fn tpch_path(name: &str) -> Option<String> {
    let p = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()?
        .parent()?
        .join("target/bench-data/tpch_sf1")
        .join(name);
    if p.exists() {
        Some(p.to_string_lossy().into_owned())
    } else {
        None
    }
}

#[test]
fn duckdb_scandal_parquet_and_vortex_parity_on_tpch_lineitem() {
    let Some(pq_path) = tpch_path("parquet/lineitem.parquet") else {
        eprintln!(
            "skipping tpch parity: target/bench-data/tpch_sf1/parquet/lineitem.parquet not found"
        );
        return;
    };
    let Some(vx_path) = tpch_path("vortex/lineitem.vortex") else {
        eprintln!(
            "skipping tpch parity: target/bench-data/tpch_sf1/vortex/lineitem.vortex not found"
        );
        return;
    };

    let conn = Connection::open_in_memory().expect("open duckdb");
    conn.execute_batch("PRAGMA threads=8;")
        .expect("set threads");
    register_scandal_functions(&conn).expect("register scandal functions");

    // 1. Unfiltered SELECT COUNT(*) (tests COLUMN_IDENTIFIER_ROW_ID filtering)
    let ref_total: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) FROM read_parquet('{pq_path}')"),
            [],
            |r| r.get(0),
        )
        .expect("ref count(*)");
    let pq_total: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) FROM scandal_parquet('{pq_path}')"),
            [],
            |r| r.get(0),
        )
        .expect("pq count(*)");
    let vx_total: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) FROM scandal_vortex('{vx_path}')"),
            [],
            |r| r.get(0),
        )
        .expect("vx count(*)");
    assert_eq!(pq_total, ref_total);
    assert_eq!(vx_total, ref_total);

    // 2. Q6-style selective aggregate + reversed-order projection
    let sql_for = |tbl_expr: &str| {
        format!(
            "SELECT COUNT(*), CAST(SUM(l_extendedprice * l_discount) AS BIGINT) \
             FROM {tbl_expr} \
             WHERE l_shipdate >= 8766 \
               AND l_shipdate < 9131 \
               AND l_discount BETWEEN 0.05 AND 0.07 \
               AND l_quantity < 24"
        )
    };

    let (ref_cnt, ref_sum): (i64, i64) = conn
        .query_row(&sql_for(&format!("read_parquet('{pq_path}')")), [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .expect("read_parquet q6");

    let (pq_cnt, pq_sum): (i64, Option<i64>) = conn
        .query_row(
            &sql_for(&format!("scandal_parquet('{pq_path}')")),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .expect("scandal_parquet q6");

    let (vx_cnt, vx_sum): (i64, Option<i64>) = conn
        .query_row(&sql_for(&format!("scandal_vortex('{vx_path}')")), [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .expect("scandal_vortex q6");

    assert!(ref_cnt > 0);
    assert_eq!(pq_cnt, ref_cnt);
    assert_eq!(vx_cnt, ref_cnt);
    assert_eq!(pq_sum, Some(ref_sum));
    assert_eq!(vx_sum, Some(ref_sum));

    // 3. Reversed-order projection + GROUP BY parity
    let rev_sql = |tbl_expr: &str| {
        format!(
            "SELECT l_shipdate, l_linestatus, l_returnflag, COUNT(*) \
             FROM {tbl_expr} \
             WHERE l_orderkey <= 5000 \
             GROUP BY l_shipdate, l_linestatus, l_returnflag \
             ORDER BY l_shipdate, l_linestatus, l_returnflag \
             LIMIT 20"
        )
    };
    let collect_rev = |sql: &str| -> Vec<(i32, String, String, i64)> {
        let mut stmt = conn.prepare(sql).expect("prepare");
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .expect("query");
        rows.map(|r| r.expect("row")).collect()
    };
    let ref_rev = collect_rev(&rev_sql(&format!("read_parquet('{pq_path}')")));
    let pq_rev = collect_rev(&rev_sql(&format!("scandal_parquet('{pq_path}')")));
    let vx_rev = collect_rev(&rev_sql(&format!("scandal_vortex('{vx_path}')")));
    assert!(!ref_rev.is_empty());
    assert_eq!(pq_rev, ref_rev);
    assert_eq!(vx_rev, ref_rev);
}

#[test]
fn duckdb_scandal_nulls_bool_date32_utf8_large_utf8_parity() {
    let dir = tempdir().expect("tempdir");
    let pq_file = dir.path().join("types.parquet");
    let vx_file = dir.path().join("types.vortex");

    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
        Field::new("flag", DataType::Boolean, true),
        Field::new("dt", DataType::Date32, true),
        Field::new("ls", DataType::LargeUtf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![
                Some("alpha"),
                None,
                Some("gamma"),
                Some("delta"),
            ])),
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                None,
                Some(false),
                Some(true),
            ])),
            Arc::new(Date32Array::from(vec![
                Some(19000),
                Some(19001),
                None,
                Some(19003),
            ])),
            Arc::new(LargeStringArray::from(vec![
                Some("L-alpha"),
                Some("L-beta"),
                None,
                Some("L-delta"),
            ])),
        ],
    )
    .expect("record batch");

    {
        let f = std::fs::File::create(&pq_file).expect("create pq");
        let mut w = ArrowWriter::try_new(f, Arc::clone(&schema), None).expect("writer");
        w.write(&batch).expect("write");
        w.close().expect("close");
    }
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");
        let _g = rt.enter();
        let sess = VortexSession::default().with_tokio();
        vortex_file::register_default_encodings(&sess);
        let vx_arr: ArrayRef = StructArray::new(
            FieldNames::from(["id", "flag", "dt", "s", "ls"]),
            vec![
                PrimitiveArray::from_iter([1i64, 2, 3, 4]).into_array(),
                BoolArray::from_iter([Some(true), None, Some(false), Some(true)]).into_array(),
                PrimitiveArray::from_option_iter([Some(19000i32), Some(19001), None, Some(19003)])
                    .into_array(),
                VarBinArray::from_iter(
                    [Some("alpha"), None, Some("gamma"), Some("delta")],
                    vortex_array::dtype::DType::Utf8(vortex_array::dtype::Nullability::Nullable),
                )
                .into_array(),
                VarBinArray::from_iter(
                    [Some("L-alpha"), Some("L-beta"), None, Some("L-delta")],
                    vortex_array::dtype::DType::Utf8(vortex_array::dtype::Nullability::Nullable),
                )
                .into_array(),
            ],
            4,
            Validity::NonNullable,
        )
        .into_array();
        rt.block_on(async {
            let mut f = tokio::fs::File::create(&vx_file).await.expect("create vx");
            sess.write_options()
                .write(&mut f, vx_arr.to_array_stream())
                .await
                .expect("write vx");
        });
    }

    let conn = Connection::open_in_memory().expect("open duckdb");
    register_scandal_functions(&conn).expect("register");

    let query = |tbl: &str| {
        let sql = format!("SELECT ls, s, CAST(dt AS VARCHAR), flag, id FROM {tbl} ORDER BY id");
        let mut stmt = conn.prepare(&sql).expect("prepare");
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, Option<String>>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<bool>>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            })
            .expect("query");
        rows.map(|r| r.expect("row")).collect::<Vec<_>>()
    };

    let pq_cnt: i64 = conn
        .query_row(
            &format!(
                "SELECT COUNT(*) FROM scandal_parquet('{}')",
                pq_file.display()
            ),
            [],
            |r| r.get(0),
        )
        .expect("utf8-first count(*)");
    assert_eq!(pq_cnt, 4);

    let ref_rows = query(&format!("read_parquet('{}')", pq_file.display()));
    let pq_rows = query(&format!("scandal_parquet('{}')", pq_file.display()));
    let vx_rows = query(&format!("scandal_vortex('{}')", vx_file.display()));
    assert_eq!(pq_rows, ref_rows);
    for (vx, rf) in vx_rows.iter().zip(ref_rows.iter()) {
        assert_eq!((&vx.0, &vx.1, vx.3, vx.4), (&rf.0, &rf.1, rf.3, rf.4));
    }
}
