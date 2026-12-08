#![allow(clippy::tests_outside_test_module)]

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    BooleanArray, Date32Array, Float32Array, Float64Array, Int64Array, LargeStringArray,
    RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use scandal_duckdb::{
    ConnectionRef, Database, ExtractedValue, QueryResult, register_scandal_functions,
};
use tempfile::tempdir;
use vortex::VortexSessionDefault;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinArray};
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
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

fn collect_rows(result: QueryResult) -> VortexResult<Vec<Vec<ExtractedValue>>> {
    let mut rows = Vec::new();
    for chunk in result {
        let len = chunk.len();
        let ncols = chunk.column_count();
        for row_idx in 0..len {
            let mut row = Vec::with_capacity(ncols);
            for col_idx in 0..ncols {
                let val = chunk
                    .get_vector(col_idx)
                    .get_value(row_idx, len)
                    .map_or(ExtractedValue::Null, |v| v.extract());
                row.push(val);
            }
            rows.push(row);
        }
    }
    Ok(rows)
}

fn query_single_row(conn: &ConnectionRef, sql: &str) -> VortexResult<Vec<ExtractedValue>> {
    let rows = collect_rows(conn.query(sql)?)?;
    rows.into_iter()
        .next()
        .ok_or_else(|| vortex_err!("expected 1 row for query: {sql}"))
}

fn as_i64(val: &ExtractedValue) -> VortexResult<i64> {
    match val {
        ExtractedValue::BigInt(v) => Ok(*v),
        ExtractedValue::Integer(v) => Ok(i64::from(*v)),
        ExtractedValue::HugeInt(v) => {
            i64::try_from(*v).map_err(|_| vortex_err!("hugeint {v} overflows i64"))
        }
        other => vortex_bail!("expected i64, got {other:?}"),
    }
}

fn as_opt_i64(val: &ExtractedValue) -> VortexResult<Option<i64>> {
    match val {
        ExtractedValue::Null => Ok(None),
        other => Ok(Some(as_i64(other)?)),
    }
}

fn as_i32(val: &ExtractedValue) -> VortexResult<i32> {
    match val {
        ExtractedValue::Integer(v) | ExtractedValue::Date(v) => Ok(*v),
        other => vortex_bail!("expected i32/date, got {other:?}"),
    }
}

fn as_opt_i32(val: &ExtractedValue) -> VortexResult<Option<i32>> {
    match val {
        ExtractedValue::Null => Ok(None),
        other => Ok(Some(as_i32(other)?)),
    }
}

fn as_opt_bool(val: &ExtractedValue) -> VortexResult<Option<bool>> {
    match val {
        ExtractedValue::Null => Ok(None),
        ExtractedValue::Boolean(b) => Ok(Some(*b)),
        other => vortex_bail!("expected Option<bool>, got {other:?}"),
    }
}

fn as_string(val: &ExtractedValue) -> VortexResult<String> {
    match val {
        ExtractedValue::Varchar(s) => Ok(s.as_str().to_owned()),
        other => vortex_bail!("expected VARCHAR, got {other:?}"),
    }
}

fn as_opt_string(val: &ExtractedValue) -> VortexResult<Option<String>> {
    match val {
        ExtractedValue::Null => Ok(None),
        ExtractedValue::Varchar(s) => Ok(Some(s.as_str().to_owned())),
        other => vortex_bail!("expected Option<VARCHAR>, got {other:?}"),
    }
}

fn query_i64(conn: &ConnectionRef, sql: &str) -> VortexResult<i64> {
    let row = query_single_row(conn, sql)?;
    as_i64(&row[0])
}

#[test]
fn duckdb_scandal_parquet_vortex_and_duckdb_parity_on_tpch_lineitem() -> VortexResult<()> {
    let Some(tpch_dir) = find_tpch_dir() else {
        eprintln!("skipping tpch parity: target/bench-data/tpch_sf1* not found");
        return Ok(());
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

    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    conn.query("PRAGMA threads=8;")?;
    register_scandal_functions(&conn)?;

    // 1. Unfiltered SELECT COUNT(*) (tests COLUMN_IDENTIFIER_ROW_ID filtering)
    let ref_total = query_i64(
        &conn,
        &format!("SELECT COUNT(*) FROM read_parquet('{pq_path}')"),
    )?;
    let pq_total = query_i64(
        &conn,
        &format!("SELECT COUNT(*) FROM scandal_parquet('{pq_path}')"),
    )?;
    let vx_total = query_i64(
        &conn,
        &format!("SELECT COUNT(*) FROM scandal_vortex('{vx_path}')"),
    )?;
    assert_eq!(pq_total, ref_total);
    assert_eq!(vx_total, ref_total);

    if has_db {
        let db_total = query_i64(
            &conn,
            &format!("SELECT COUNT(*) FROM scandal_duckdb('{db_path}', 'lineitem')"),
        )?;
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
    let query_cnt_sum = |sql: &str| -> VortexResult<(i64, Option<i64>)> {
        let row = query_single_row(&conn, sql)?;
        Ok((as_i64(&row[0])?, as_opt_i64(&row[1])?))
    };

    let (ref_cnt, ref_sum) = query_cnt_sum(&sql_for(&format!("read_parquet('{pq_path}')")))?;
    let (pq_cnt, pq_sum) = query_cnt_sum(&sql_for(&format!("scandal_parquet('{pq_path}')")))?;
    let (vx_cnt, vx_sum) = query_cnt_sum(&sql_for(&format!("scandal_vortex('{vx_path}')")))?;

    assert!(ref_cnt > 0);
    assert_eq!(pq_cnt, ref_cnt);
    assert_eq!(vx_cnt, ref_cnt);
    assert_eq!(pq_sum, ref_sum);
    assert_eq!(vx_sum, ref_sum);

    if has_db {
        let (db_cnt, db_sum) = query_cnt_sum(&format!(
            "SELECT COUNT(*), CAST(SUM(l_extendedprice * l_discount) AS BIGINT) \
             FROM scandal_duckdb('{db_path}', 'lineitem', \
             filter := 'l_shipdate >= 8766 AND l_shipdate < 9131 AND l_discount >= 0.05 AND l_discount <= 0.07 AND l_quantity < 24')"
        ))?;
        assert_eq!(db_cnt, ref_cnt);
        assert_eq!(db_sum, ref_sum);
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
    let collect_rev = |sql: &str| -> VortexResult<Vec<(i32, String, String, i64)>> {
        collect_rows(conn.query(sql)?)?
            .iter()
            .map(|r| {
                Ok((
                    as_i32(&r[0])?,
                    as_string(&r[1])?,
                    as_string(&r[2])?,
                    as_i64(&r[3])?,
                ))
            })
            .collect()
    };
    let ref_rev = collect_rev(&rev_sql(&format!("read_parquet('{pq_path}')")))?;
    let pq_rev = collect_rev(&rev_sql(&format!("scandal_parquet('{pq_path}')")))?;
    let vx_rev = collect_rev(&rev_sql(&format!("scandal_vortex('{vx_path}')")))?;
    assert!(!ref_rev.is_empty());
    assert_eq!(pq_rev, ref_rev);
    assert_eq!(vx_rev, ref_rev);

    if has_db {
        let db_rev = collect_rev(&rev_sql(&format!(
            "scandal_duckdb('{db_path}', 'lineitem', filter := 'l_orderkey <= 5000')"
        )))?;
        assert_eq!(db_rev, ref_rev);
    }
    Ok(())
}

#[test]
fn duckdb_scandal_duckdb_multi_row_group_codecs_filters_and_live_deletes_parity() -> VortexResult<()>
{
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db_file = dir.path().join("vtab_parity.duckdb");
    let db_path = db_file.to_string_lossy().into_owned();

    let db = Database::open(&db_file)?;
    let conn = db.connect()?;
    conn.query("PRAGMA threads=4;")?;
    register_scandal_functions(&conn)?;

    // 260,000 rows -> 3 DuckDB RowGroups (122,880 + 122,880 + 14,240), exercising:
    // BitPacking, ALP floats, DECIMAL(12,2), DATE, BOOLEAN, short inline VARCHAR,
    // FSST/Dictionary VARCHAR, > 5 KiB overflow strings, and NULL bitmaps!
    conn.query(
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
         FROM range(0, 260000) t(i);",
    )?;
    conn.query("CHECKPOINT;")?;

    // 1. Unfiltered COUNT(*)
    let native_cnt = query_i64(&conn, "SELECT COUNT(*) FROM orders_audit")?;
    let scandal_cnt = query_i64(
        &conn,
        &format!("SELECT COUNT(*) FROM scandal_duckdb('{db_path}', 'orders_audit')"),
    )?;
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
    let collect_groups = |c: &ConnectionRef, sql: &str| -> VortexResult<Vec<GroupRow>> {
        collect_rows(c.query(sql)?)?
            .iter()
            .map(|r| {
                Ok((
                    as_opt_string(&r[0])?,
                    as_opt_bool(&r[1])?,
                    as_i64(&r[2])?,
                    as_opt_i64(&r[3])?,
                    as_i64(&r[4])?,
                    as_opt_i64(&r[5])?,
                ))
            })
            .collect()
    };

    let expected_groups = collect_groups(&conn, &agg_sql("orders_audit"))?;
    let actual_groups = collect_groups(
        &conn,
        &agg_sql(&format!("scandal_duckdb('{db_path}', 'orders_audit')")),
    )?;
    assert_eq!(actual_groups, expected_groups);

    // Verify DECIMAL(12, 2), DATE, and DOUBLE aggregates match exactly as well.
    let query_dec_agg = |tbl: &str| -> VortexResult<(i64, i64, String)> {
        let row = query_single_row(
            &conn,
            &format!(
                "SELECT
                     CAST(ROUND(SUM(price) * 100) AS BIGINT),
                     CAST(ROUND(SUM(amount) * 100) AS BIGINT),
                     CAST(MAX(ship_dt) AS VARCHAR)
                 FROM {tbl}"
            ),
        )?;
        Ok((as_i64(&row[0])?, as_i64(&row[1])?, as_string(&row[2])?))
    };
    let (exp_price_cents, exp_amt, exp_max_dt) = query_dec_agg("orders_audit")?;
    let (act_price_cents, act_amt, act_max_dt) =
        query_dec_agg(&format!("scandal_duckdb('{db_path}', 'orders_audit')"))?;
    assert_eq!(act_price_cents, exp_price_cents);
    assert_eq!(act_amt, exp_amt);
    assert_eq!(act_max_dt, exp_max_dt);

    // 3. Selective RowGroup-pruning filter (`id >= 250000 AND code = 'GAMMA'`)
    type FilteredRow = (i64, Option<i32>, Option<String>);
    let collect_filtered = |sql: &str| -> VortexResult<Vec<FilteredRow>> {
        collect_rows(conn.query(sql)?)?
            .iter()
            .map(|r| Ok((as_i64(&r[0])?, as_opt_i32(&r[1])?, as_opt_string(&r[2])?)))
            .collect()
    };
    let exp_filtered = collect_filtered(
        "SELECT id, tier, note FROM orders_audit
         WHERE id >= 250000 AND code = 'GAMMA' AND tier <= 5
         ORDER BY id",
    )?;
    let act_filtered = collect_filtered(&format!(
        "SELECT id, tier, note FROM scandal_duckdb('{db_path}', 'orders_audit',
             filter := 'id >= 250000 AND code = ''GAMMA'' AND tier <= 5')
         ORDER BY id"
    ))?;
    assert!(!exp_filtered.is_empty());
    assert_eq!(act_filtered, exp_filtered);

    // 4. Live in-place `DELETE` + `CHECKPOINT`: proves checksummed `DatabaseHeader::iteration`
    //    cache invalidation AND `DuckDbDeleteSource` RowVersionManager delete-vector parity!
    conn.query("DELETE FROM orders_audit WHERE id % 9 = 0 OR (id >= 120000 AND id < 130000);")?;
    conn.query("CHECKPOINT;")?;

    let expected_after_delete = collect_groups(&conn, &agg_sql("orders_audit"))?;
    let actual_after_delete = collect_groups(
        &conn,
        &agg_sql(&format!("scandal_duckdb('{db_path}', 'orders_audit')")),
    )?;
    assert_ne!(expected_after_delete, expected_groups);
    assert_eq!(actual_after_delete, expected_after_delete);
    Ok(())
}

#[test]
fn duckdb_scandal_nulls_bool_date32_utf8_large_utf8_parity() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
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
    .map_err(|e| vortex_err!("record batch: {e}"))?;

    {
        let f = File::create(&pq_file).map_err(|e| vortex_err!("create pq: {e}"))?;
        let mut w = ArrowWriter::try_new(f, Arc::clone(&schema), None)
            .map_err(|e| vortex_err!("writer: {e}"))?;
        w.write(&batch).map_err(|e| vortex_err!("write: {e}"))?;
        w.close().map_err(|e| vortex_err!("close: {e}"))?;
    }
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| vortex_err!("rt: {e}"))?;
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
                    DType::Utf8(Nullability::Nullable),
                )
                .into_array(),
                VarBinArray::from_iter(
                    [Some("L-alpha"), Some("L-beta"), None, Some("L-delta")],
                    DType::Utf8(Nullability::Nullable),
                )
                .into_array(),
            ],
            4,
            Validity::NonNullable,
        )
        .into_array();
        rt.block_on(async {
            let mut f = tokio::fs::File::create(&vx_file)
                .await
                .map_err(|e| vortex_err!("create vx: {e}"))?;
            sess.write_options()
                .write(&mut f, vx_arr.to_array_stream())
                .await?;
            VortexResult::Ok(())
        })?;
    }

    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    register_scandal_functions(&conn)?;

    type MixedRow = (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<bool>,
        i64,
    );
    let query = |tbl: &str| -> VortexResult<Vec<MixedRow>> {
        let sql = format!("SELECT ls, s, CAST(dt AS VARCHAR), flag, id FROM {tbl} ORDER BY id");
        collect_rows(conn.query(&sql)?)?
            .iter()
            .map(|r| {
                Ok((
                    as_opt_string(&r[0])?,
                    as_opt_string(&r[1])?,
                    as_opt_string(&r[2])?,
                    as_opt_bool(&r[3])?,
                    as_i64(&r[4])?,
                ))
            })
            .collect()
    };

    let pq_cnt = query_i64(
        &conn,
        &format!(
            "SELECT COUNT(*) FROM scandal_parquet('{}')",
            pq_file.display()
        ),
    )?;
    assert_eq!(pq_cnt, 4);

    let ref_rows = query(&format!("read_parquet('{}')", pq_file.display()))?;
    let pq_rows = query(&format!("scandal_parquet('{}')", pq_file.display()))?;
    let vx_rows = query(&format!("scandal_vortex('{}')", vx_file.display()))?;
    assert_eq!(pq_rows, ref_rows);
    for (vx, rf) in vx_rows.iter().zip(ref_rows.iter()) {
        assert_eq!((&vx.0, &vx.1, vx.3, vx.4), (&rf.0, &rf.1, rf.3, rf.4));
    }
    Ok(())
}

#[test]
fn duckdb_scandal_float_nan_canonical_filter_parity() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let pq_file = dir.path().join("floats.parquet");
    let vx_file = dir.path().join("floats.vortex");
    let db_file = dir.path().join("floats.duckdb");

    let ids: Vec<i64> = (0..10).collect();
    let f32_vals: Vec<Option<f32>> = vec![
        Some(f32::NEG_INFINITY),
        Some(-1.0),
        Some(-0.0),
        Some(0.0),
        Some(5.0),
        Some(10.0),
        Some(25.0),
        Some(f32::INFINITY),
        Some(f32::NAN),
        None,
    ];
    let f64_vals: Vec<Option<f64>> = vec![
        Some(f64::NEG_INFINITY),
        Some(-1.0),
        Some(-0.0),
        Some(0.0),
        Some(5.0),
        Some(10.0),
        Some(25.0),
        Some(f64::INFINITY),
        Some(f64::NAN),
        None,
    ];

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("x32", DataType::Float32, true),
        Field::new("x64", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Float32Array::from(f32_vals.clone())),
            Arc::new(Float64Array::from(f64_vals.clone())),
        ],
    )
    .map_err(|e| vortex_err!("record batch: {e}"))?;
    {
        let f = File::create(&pq_file).map_err(|e| vortex_err!("create pq: {e}"))?;
        let mut w = ArrowWriter::try_new(f, Arc::clone(&schema), None)
            .map_err(|e| vortex_err!("writer: {e}"))?;
        w.write(&batch).map_err(|e| vortex_err!("write: {e}"))?;
        w.close().map_err(|e| vortex_err!("close: {e}"))?;
    }
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| vortex_err!("rt: {e}"))?;
        let _g = rt.enter();
        let sess = VortexSession::default().with_tokio();
        vortex_file::register_default_encodings(&sess);
        let vx_arr: ArrayRef = StructArray::new(
            FieldNames::from(["id", "x32", "x64"]),
            vec![
                PrimitiveArray::from_iter(ids).into_array(),
                PrimitiveArray::from_option_iter(f32_vals).into_array(),
                PrimitiveArray::from_option_iter(f64_vals).into_array(),
            ],
            10,
            Validity::NonNullable,
        )
        .into_array();
        rt.block_on(async {
            let mut f = tokio::fs::File::create(&vx_file)
                .await
                .map_err(|e| vortex_err!("create vx: {e}"))?;
            sess.write_options()
                .write(&mut f, vx_arr.to_array_stream())
                .await?;
            VortexResult::Ok(())
        })?;
    }

    let db = Database::open(&db_file)?;
    let conn = db.connect()?;
    register_scandal_functions(&conn)?;
    conn.query(&format!(
        "CREATE TABLE floats AS SELECT * FROM read_parquet('{}'); CHECKPOINT;",
        pq_file.display()
    ))?;

    let collect_ids = |sql: &str| -> VortexResult<Vec<i64>> {
        collect_rows(conn.query(sql)?)?
            .iter()
            .map(|r| as_i64(&r[0]))
            .collect()
    };

    // DuckDB SQL float semantics (`FloatOrder::Canonical`): NaN == NaN and NaN > +Inf > 10.0,
    // so `WHERE col > 10.0` MUST include both +Inf (id=7) and NaN (id=8).
    for (sql_pred, push_pred) in [
        ("x64 > 10.0", "x64 > 10.0"),
        ("x64 >= 10.0", "x64 >= 10.0"),
        ("x64 < 10.0", "x64 < 10.0"),
        ("x64 != 10.0", "x64 != 10.0"),
        ("x64 = 0.0", "x64 = 0.0"),
        ("x64 = 'NaN'::DOUBLE", "x64 = NaN"),
        ("x32 > 10.0", "x32 > 10.0"),
        ("x32 = 'NaN'::FLOAT", "x32 = NaN"),
    ] {
        let expected = collect_ids(&format!(
            "SELECT id FROM floats WHERE {sql_pred} ORDER BY id"
        ))?;
        let pq_ids = collect_ids(&format!(
            "SELECT id FROM scandal_parquet('{}', filter := '{push_pred}') ORDER BY id",
            pq_file.display()
        ))?;
        let vx_ids = collect_ids(&format!(
            "SELECT id FROM scandal_vortex('{}', filter := '{push_pred}') ORDER BY id",
            vx_file.display()
        ))?;
        let db_ids = collect_ids(&format!(
            "SELECT id FROM scandal_duckdb('{}', 'floats', filter := '{push_pred}') ORDER BY id",
            db_file.display()
        ))?;
        assert_eq!(pq_ids, expected, "parquet mismatch on `{push_pred}`");
        assert_eq!(vx_ids, expected, "vortex mismatch on `{push_pred}`");
        assert_eq!(db_ids, expected, "duckdb mismatch on `{push_pred}`");
        if push_pred.ends_with("> 10.0") {
            assert!(
                expected.contains(&8),
                "DuckDB canonical order must include NaN (id=8) for `{sql_pred}`"
            );
        }
    }
    Ok(())
}

#[test]
fn duckdb_scandal_shared_runtime_warm_cache_and_zero_memory_leak() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("{e}"))?;
    let pq_file = dir.path().join("cache_test.parquet");

    let n = 4096usize;
    let ids: Vec<i64> = (0..n as i64).collect();
    let vals: Vec<i64> = (0..n as i64).map(|i| i * 3).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let file = File::create(&pq_file).map_err(|e| vortex_err!("{e}"))?;
    let mut writer = ArrowWriter::try_new(file, schema, None).map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;

    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    register_scandal_functions(&conn)?;

    // Early drop / cancel: LIMIT 1 should release all in-flight scan reservations;
    // only S3FifoCache-resident blocks remain until `clear_runtime_caches()`.
    {
        let res = conn.query(&format!(
            "SELECT id, val FROM scandal_parquet('{}') LIMIT 1",
            pq_file.display()
        ))?;
        let rows = collect_rows(res)?;
        assert_eq!(rows.len(), 1);
    }
    let evicted = scandal_duckdb::clear_runtime_caches();
    assert!(
        evicted > 0 || scandal_duckdb::shared_accountant().reserved_bytes() == 0,
        "early LIMIT 1 drop + cache clear must release cached/in-flight reservations"
    );

    // Cold full scan followed by warm full scan.
    let cold_row = query_single_row(
        &conn,
        &format!(
            "SELECT COUNT(*), SUM(val) FROM scandal_parquet('{}')",
            pq_file.display()
        ),
    )?;
    assert_eq!(as_i64(&cold_row[0])?, n as i64);

    let hits_before = scandal_duckdb::runtime_block_cache_stats()
        .map(|s| s.hits)
        .unwrap_or(0);
    let warm_row = query_single_row(
        &conn,
        &format!(
            "SELECT COUNT(*), SUM(val) FROM scandal_parquet('{}')",
            pq_file.display()
        ),
    )?;
    assert_eq!(as_i64(&warm_row[0])?, n as i64);
    assert_eq!(as_i64(&warm_row[1])?, as_i64(&cold_row[1])?);
    let hits_after = scandal_duckdb::runtime_block_cache_stats()
        .map(|s| s.hits)
        .unwrap_or(0);
    assert!(
        hits_after > hits_before,
        "warm scan must hit shared S3FifoCache (before={hits_before}, after={hits_after})"
    );
    let evicted_after = scandal_duckdb::clear_runtime_caches();
    assert!(
        evicted_after > 0 || scandal_duckdb::shared_accountant().reserved_bytes() == 0,
        "warm scan + cache clear must release cached/in-flight reservations"
    );
    Ok(())
}

#[test]
fn duckdb_scandal_http_warm_cache_zero_extra_gets() -> VortexResult<()> {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let dir = tempdir().map_err(|e| vortex_err!("{e}"))?;
    let pq_file = dir.path().join("http_cache.parquet");
    let n = 4096usize;
    let ids: Vec<i64> = (0..n as i64).collect();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(ids))])
        .map_err(|e| vortex_err!("{e}"))?;
    let file = File::create(&pq_file).map_err(|e| vortex_err!("{e}"))?;
    let mut writer = ArrowWriter::try_new(file, schema, None).map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;

    let payload = Arc::new(std::fs::read(&pq_file).map_err(|e| vortex_err!("{e}"))?);
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| vortex_err!("{e}"))?;
    let addr = listener.local_addr().map_err(|e| vortex_err!("{e}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| vortex_err!("{e}"))?;

    let get_count = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let server_payload = Arc::clone(&payload);
    let server_gets = Arc::clone(&get_count);
    let server_stop = Arc::clone(&stop);

    let handle = std::thread::spawn(move || {
        while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    drop(stream.set_nonblocking(false));
                    let mut buf = [0u8; 4096];
                    let Ok(read_len) = stream.read(&mut buf) else {
                        continue;
                    };
                    let req = String::from_utf8_lossy(&buf[..read_len]);
                    let first_line = req.lines().next().unwrap_or("");
                    let is_head = first_line.starts_with("HEAD ");
                    if !is_head {
                        server_gets.fetch_add(1, Ordering::Relaxed);
                    }
                    let mut range_start = 0usize;
                    let mut range_end = server_payload.len().saturating_sub(1);
                    let mut is_range = false;
                    for line in req.lines() {
                        let lower = line.to_ascii_lowercase();
                        if let Some(rest) = lower.strip_prefix("range: bytes=")
                            && let Some((s, e)) = rest.trim().split_once('-')
                            && let (Ok(start), Ok(end)) = (s.parse::<usize>(), e.parse::<usize>())
                        {
                            range_start = start.min(server_payload.len());
                            range_end = end.min(server_payload.len().saturating_sub(1));
                            is_range = true;
                        }
                    }
                    let slice = if is_head || range_start > range_end {
                        &[][..]
                    } else {
                        &server_payload[range_start..=range_end]
                    };
                    let header = if is_head {
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                            server_payload.len()
                        )
                    } else if is_range {
                        format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nConnection: close\r\n\r\n",
                            slice.len(),
                            range_start,
                            range_end,
                            server_payload.len()
                        )
                    } else {
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            slice.len()
                        )
                    };
                    drop(stream.write_all(header.as_bytes()));
                    if !is_head {
                        drop(stream.write_all(slice));
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                Err(_) => break,
            }
        }
    });

    let url = format!("http://{addr}/http_cache.parquet");
    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    register_scandal_functions(&conn)?;

    let cold = query_single_row(
        &conn,
        &format!("SELECT COUNT(*), SUM(id) FROM scandal_parquet('{url}')"),
    )?;
    assert_eq!(as_i64(&cold[0])?, n as i64);
    let cold_gets = get_count.swap(0, Ordering::Relaxed);
    assert!(cold_gets > 0, "cold HTTP scan must issue GET requests");

    let warm = query_single_row(
        &conn,
        &format!("SELECT COUNT(*), SUM(id) FROM scandal_parquet('{url}')"),
    )?;
    assert_eq!(as_i64(&warm[0])?, n as i64);
    assert_eq!(as_i64(&warm[1])?, as_i64(&cold[1])?);
    let warm_gets = get_count.load(Ordering::Relaxed);
    assert!(
        warm_gets < cold_gets,
        "warm HTTP scan must hit S3FifoCache with fewer GETs than cold (cold={cold_gets}, warm={warm_gets})"
    );
    scandal_duckdb::clear_runtime_caches();

    stop.store(true, Ordering::Relaxed);
    drop(handle.join());
    Ok(())
}

#[test]
fn duckdb_scandal_multi_format_limit_join_and_aggregate_parity() -> VortexResult<()> {
    let dir = tempdir().map_err(|e| vortex_err!("{e}"))?;
    let pq_file = dir.path().join("parity.parquet");
    let vx_file = dir.path().join("parity.vortex");
    let db_file = dir.path().join("parity.duckdb");

    let n = 1000usize;
    let ids: Vec<i64> = (0..n as i64).collect();
    let cats: Vec<i64> = (0..n as i64).map(|i| i % 5).collect();
    let vals: Vec<i64> = (0..n as i64).map(|i| i * 7).collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("cat", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(cats.clone())),
            Arc::new(Int64Array::from(vals.clone())),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let file = File::create(&pq_file).map_err(|e| vortex_err!("{e}"))?;
    let mut writer = ArrowWriter::try_new(file, schema, None).map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;

    let vx_session = VortexSession::default().with_tokio();
    let vx_struct = StructArray::try_new(
        FieldNames::from(["id", "cat", "val"]),
        vec![
            PrimitiveArray::from_iter(ids).into_array(),
            PrimitiveArray::from_iter(cats).into_array(),
            PrimitiveArray::from_iter(vals).into_array(),
        ],
        n,
        Validity::NonNullable,
    )?;
    let rt = tokio::runtime::Runtime::new().map_err(|e| vortex_err!("{e}"))?;
    rt.block_on(async {
        let mut f = tokio::fs::File::create(&vx_file).await?;
        vx_session
            .write_options()
            .write(&mut f, vx_struct.into_array().to_array_stream())
            .await
    })?;

    {
        let native_db = Database::open(&db_file)?;
        let native_conn = native_db.connect()?;
        native_conn.query(&format!(
            "CREATE TABLE parity AS SELECT * FROM read_parquet('{}')",
            pq_file.display()
        ))?;
        native_conn.query("CHECKPOINT")?;
    }

    let db = Database::open_in_memory()?;
    let conn = db.connect()?;
    register_scandal_functions(&conn)?;
    conn.query(&format!(
        "CREATE TEMP TABLE native_parity AS SELECT * FROM read_parquet('{}')",
        pq_file.display()
    ))?;
    conn.query(
        "CREATE TEMP TABLE dim_cats AS SELECT 1 AS cat, 'one' AS label UNION ALL SELECT 3, 'three'",
    )?;

    let sources = [
        (
            "parquet",
            format!("scandal_parquet('{}')", pq_file.display()),
        ),
        ("vortex", format!("scandal_vortex('{}')", vx_file.display())),
        (
            "duckdb",
            format!("scandal_duckdb('{}', 'parity')", db_file.display()),
        ),
    ];

    // 1. `row_limit := 25` pushdown across all 3 formats.
    let limit_sources = [
        (
            "parquet",
            format!("scandal_parquet('{}', row_limit := 25)", pq_file.display()),
        ),
        (
            "vortex",
            format!("scandal_vortex('{}', row_limit := 25)", vx_file.display()),
        ),
        (
            "duckdb",
            format!(
                "scandal_duckdb('{}', 'parity', row_limit := 25)",
                db_file.display()
            ),
        ),
    ];
    for (fmt, src) in &limit_sources {
        let row = query_single_row(&conn, &format!("SELECT COUNT(*) FROM {src}"))?;
        assert_eq!(as_i64(&row[0])?, 25, "{fmt} limit := 25 row count mismatch");
    }

    // 2. ORDER BY + LIMIT parity.
    let expected_topk =
        collect_rows(conn.query("SELECT id, val FROM native_parity ORDER BY val DESC LIMIT 10")?)?;
    for (fmt, src) in &sources {
        let actual = collect_rows(conn.query(&format!(
            "SELECT id, val FROM {src} ORDER BY val DESC LIMIT 10"
        ))?)?;
        assert_eq!(
            format!("{actual:?}"),
            format!("{expected_topk:?}"),
            "{fmt} ORDER BY + LIMIT mismatch"
        );
    }

    // 3. JOIN parity.
    let expected_join = collect_rows(conn.query(
        "SELECT d.label, COUNT(*), SUM(p.val) FROM native_parity p JOIN dim_cats d ON p.cat = d.cat GROUP BY d.label ORDER BY d.label",
    )?)?;
    for (fmt, src) in &sources {
        let actual = collect_rows(conn.query(&format!(
            "SELECT d.label, COUNT(*), SUM(p.val) FROM {src} p JOIN dim_cats d ON p.cat = d.cat GROUP BY d.label ORDER BY d.label",
        ))?)?;
        assert_eq!(
            format!("{actual:?}"),
            format!("{expected_join:?}"),
            "{fmt} JOIN + GROUP BY mismatch"
        );
    }

    // 4. Aggregates (COUNT, SUM, MIN, MAX) parity.
    let expected_agg = query_single_row(
        &conn,
        "SELECT COUNT(*), SUM(val), MIN(id), MAX(id) FROM native_parity WHERE cat >= 2",
    )?;
    for (fmt, src) in &sources {
        let actual = query_single_row(
            &conn,
            &format!("SELECT COUNT(*), SUM(val), MIN(id), MAX(id) FROM {src} WHERE cat >= 2"),
        )?;
        assert_eq!(
            format!("{actual:?}"),
            format!("{expected_agg:?}"),
            "{fmt} aggregate mismatch"
        );
    }

    Ok(())
}
