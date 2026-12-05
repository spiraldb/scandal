use std::path::{Path, PathBuf};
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

fn find_tpch_dir() -> Option<PathBuf> {
    let bench_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()?
        .parent()?
        .join("target/bench-data");
    for candidate in ["tpch_sf1", "tpch_sf1_v3"] {
        let dir = bench_root.join(candidate);
        if dir.join("parquet/lineitem.parquet").exists()
            && dir.join("vortex/lineitem.vortex").exists()
        {
            return Some(dir);
        }
    }
    None
}

#[test]
fn duckdb_scandal_parquet_vortex_and_duckdb_parity_on_tpch_lineitem() {
    let Some(tpch_dir) = find_tpch_dir() else {
        eprintln!("skipping tpch parity: target/bench-data/tpch_sf1* not found");
        return;
    };
    let pq_path = tpch_dir
        .join("parquet/lineitem.parquet")
        .to_string_lossy()
        .into_owned();
    let vx_path = tpch_dir
        .join("vortex/lineitem.vortex")
        .to_string_lossy()
        .into_owned();

    let db_file = tpch_dir.join("tpch_sf1.duckdb");
    let has_db = db_file.exists();
    let db_path = db_file.to_string_lossy().into_owned();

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

    if has_db {
        let db_total: i64 = conn
            .query_row(
                &format!("SELECT COUNT(*) FROM scandal_duckdb('{db_path}', 'lineitem')"),
                [],
                |r| r.get(0),
            )
            .expect("scandal_duckdb count(*)");
        assert_eq!(db_total, ref_total);
    }

    // 2. Q6-style selective aggregate + pushed filter parity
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

    if has_db {
        let (db_cnt, db_sum): (i64, Option<i64>) = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*), CAST(SUM(l_extendedprice * l_discount) AS BIGINT) \
                     FROM scandal_duckdb('{db_path}', 'lineitem', \
                     filter := 'l_shipdate >= 8766 AND l_shipdate < 9131 AND l_discount >= 0.05 AND l_discount <= 0.07 AND l_quantity < 24')"
                ),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .expect("scandal_duckdb q6");
        assert_eq!(db_cnt, ref_cnt);
        assert_eq!(db_sum, Some(ref_sum));
    }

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

    if has_db {
        let db_rev = collect_rev(&rev_sql(&format!(
            "scandal_duckdb('{db_path}', 'lineitem', filter := 'l_orderkey <= 5000')"
        )));
        assert_eq!(db_rev, ref_rev);
    }
}

#[test]
fn duckdb_scandal_duckdb_multi_row_group_codecs_filters_and_live_deletes_parity() {
    let dir = tempdir().expect("tempdir");
    let db_file = dir.path().join("vtab_parity.duckdb");
    let db_path = db_file.to_string_lossy().into_owned();

    let conn = Connection::open(&db_file).expect("open on-disk duckdb");
    conn.execute_batch("PRAGMA threads=4;")
        .expect("set threads");
    register_scandal_functions(&conn).expect("register scandal functions");

    // 260,000 rows -> 3 DuckDB RowGroups (122,880 + 122,880 + 14,240), exercising:
    // BitPacking, ALP floats, DECIMAL(12,2), DATE, BOOLEAN, short inline VARCHAR,
    // FSST/Dictionary VARCHAR, > 5 KiB overflow strings, and NULL bitmaps!
    conn.execute_batch(
        "CREATE TABLE orders_audit AS
         SELECT
             i::BIGINT AS id,
             CASE WHEN i % 11 = 0 THEN NULL ELSE (i % 50)::INTEGER END AS tier,
             CASE WHEN i % 13 = 0 THEN NULL ELSE (i % 2 = 0) END AS active,
             CASE WHEN i % 17 = 0 THEN NULL ELSE (DATE '1994-01-01' + (i % 730)::INTEGER) END AS ship_dt,
             CASE WHEN i % 19 = 0 THEN NULL
                  WHEN i % 23 = 0 THEN -0.0::DOUBLE
                  ELSE (i % 1000) * 1.25::DOUBLE END AS amount,
             CASE WHEN i % 29 = 0 THEN NULL ELSE ((i % 9000) * 0.15)::DECIMAL(12, 2) END AS price,
             CASE WHEN i % 7 = 0 THEN NULL
                  WHEN i % 3 = 0 THEN 'ALPHA'
                  WHEN i % 3 = 1 THEN 'BETA'
                  ELSE 'GAMMA' END AS code,
             CASE WHEN i % 31 = 0 THEN NULL
                  WHEN i % 2500 = 1 THEN repeat('OVERFLOW_PAYLOAD_', 350) || i::VARCHAR
                  ELSE 'note_entry_for_row_' || (i % 400)::VARCHAR END AS note
         FROM range(0, 260000) t(i);
         CHECKPOINT;",
    )
    .expect("populate 3-RG duckdb table");

    // 1. Unfiltered COUNT(*)
    let native_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM orders_audit", [], |r| r.get(0))
        .expect("native count");
    let scandal_cnt: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) FROM scandal_duckdb('{db_path}', 'orders_audit')"),
            [],
            |r| r.get(0),
        )
        .expect("scandal_duckdb count");
    assert_eq!(scandal_cnt, 260_000);
    assert_eq!(scandal_cnt, native_cnt);

    // 2. Reversed-order multi-type projection + GROUP BY parity across all 3 RowGroups
    type GroupRow = (
        Option<String>,
        Option<bool>,
        i64,
        Option<i64>,
        i64,
        Option<i64>,
    );
    let agg_sql = |tbl: &str| {
        format!(
            "SELECT
                 code,
                 active,
                 COUNT(*) AS cnt,
                 SUM(id)::BIGINT AS sum_id,
                 COUNT(ship_dt) AS cnt_dt,
                 MAX(LENGTH(note))::BIGINT AS max_note_len
             FROM {tbl}
             GROUP BY code, active
             ORDER BY code NULLS FIRST, active NULLS FIRST"
        )
    };
    let collect_groups = |c: &Connection, sql: &str| -> Vec<GroupRow> {
        let mut stmt = c.prepare(sql).expect("prepare group sql");
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })
            .expect("query group sql");
        rows.map(|r| r.expect("group row")).collect()
    };

    let expected_groups = collect_groups(&conn, &agg_sql("orders_audit"));
    let actual_groups = collect_groups(
        &conn,
        &agg_sql(&format!("scandal_duckdb('{db_path}', 'orders_audit')")),
    );
    assert_eq!(actual_groups, expected_groups);

    // Verify DECIMAL(12, 2), DATE, and DOUBLE aggregates match exactly as well.
    let (exp_price_cents, exp_amt, exp_max_dt): (i64, i64, String) = conn
        .query_row(
            "SELECT
                 CAST(ROUND(SUM(price) * 100) AS BIGINT),
                 CAST(ROUND(SUM(amount) * 100) AS BIGINT),
                 CAST(MAX(ship_dt) AS VARCHAR)
             FROM orders_audit",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .expect("native decimal/date/double");
    let (act_price_cents, act_amt, act_max_dt): (i64, i64, String) = conn
        .query_row(
            &format!(
                "SELECT
                     CAST(ROUND(SUM(price) * 100) AS BIGINT),
                     CAST(ROUND(SUM(amount) * 100) AS BIGINT),
                     CAST(MAX(ship_dt) AS VARCHAR)
                 FROM scandal_duckdb('{db_path}', 'orders_audit')"
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .expect("scandal_duckdb decimal/date/double");
    assert_eq!(act_price_cents, exp_price_cents);
    assert_eq!(act_amt, exp_amt);
    assert_eq!(act_max_dt, exp_max_dt);

    // 3. Selective RowGroup-pruning filter (`id >= 250000 AND code = 'GAMMA'`)
    let exp_filtered: Vec<(i64, Option<i32>, Option<String>)> = {
        let mut s = conn
            .prepare(
                "SELECT id, tier, note FROM orders_audit
                 WHERE id >= 250000 AND code = 'GAMMA' AND tier <= 5
                 ORDER BY id",
            )
            .expect("prep native filter");
        s.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .expect("q")
            .map(|r| r.expect("r"))
            .collect()
    };
    let act_filtered: Vec<(i64, Option<i32>, Option<String>)> = {
        let mut s = conn
            .prepare(&format!(
                "SELECT id, tier, note FROM scandal_duckdb('{db_path}', 'orders_audit',
                     filter := 'id >= 250000 AND code = ''GAMMA'' AND tier <= 5')
                 ORDER BY id"
            ))
            .expect("prep scandal filter");
        s.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .expect("q")
            .map(|r| r.expect("r"))
            .collect()
    };
    assert!(!exp_filtered.is_empty());
    assert_eq!(act_filtered, exp_filtered);

    // 4. Live in-place `DELETE` + `CHECKPOINT`: proves checksummed `DatabaseHeader::iteration`
    //    cache invalidation AND `DuckDbDeleteSource` RowVersionManager delete-vector parity!
    conn.execute_batch(
        "DELETE FROM orders_audit WHERE id % 9 = 0 OR (id >= 120000 AND id < 130000);
         CHECKPOINT;",
    )
    .expect("delete + checkpoint");

    let expected_after_delete = collect_groups(&conn, &agg_sql("orders_audit"));
    let actual_after_delete = collect_groups(
        &conn,
        &agg_sql(&format!("scandal_duckdb('{db_path}', 'orders_audit')")),
    );
    assert_ne!(expected_after_delete, expected_groups);
    assert_eq!(actual_after_delete, expected_after_delete);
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
