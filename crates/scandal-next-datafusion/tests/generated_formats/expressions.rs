//! SQL expression and ordering regressions against in-memory Arrow batches.
use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal_next_datafusion::{NextTable, register_rules};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

use super::{Result, write_vortex};

fn context() -> SessionContext {
    let builder = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(4))
        .with_default_features();
    SessionContext::new_with_state(register_rules(builder).build())
}

fn parquet(batch: &RecordBatch, group: usize, dict: bool) -> Result<Vec<u8>> {
    let props = WriterProperties::builder()
        .set_dictionary_enabled(dict)
        .set_bloom_filter_enabled(true)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(group))
        .set_data_page_row_count_limit(group / 2)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))?;
    writer.write(batch)?;
    Ok(writer.into_inner()?)
}

async fn readers(
    dir: &Path,
    name: &str,
    batch: &RecordBatch,
    group: usize,
) -> Result<Vec<SessionContext>> {
    let mut readers = vec![];
    for (file, bytes) in [
        ("dict.parquet", parquet(batch, group, true)?),
        ("plain.parquet", parquet(batch, group, false)?),
        ("zone.vortex", write_vortex(batch, group).await?.to_vec()),
    ] {
        let path = dir.join(file);
        std::fs::write(&path, bytes)?;
        let ctx = context();
        ctx.register_table(
            name,
            Arc::new(NextTable::open([path], scandal_next_formats::defaults()).await?),
        )?;
        readers.push(ctx);
    }
    Ok(readers)
}

async fn assert_sql_parity(oracle: &SessionContext, ctx: &SessionContext, sql: &str) -> Result<()> {
    let expected = oracle.sql(sql).await?.collect().await?;
    let actual = ctx.sql(sql).await?.collect().await?;
    if expected.iter().all(|b| b.num_rows() == 0) {
        assert!(actual.iter().all(|b| b.num_rows() == 0), "{sql}");
        return Ok(());
    }
    assert_eq!(
        pretty_format_batches(&actual)?.to_string(),
        pretty_format_batches(&expected)?.to_string(),
        "{sql}"
    );
    Ok(())
}
fn build_fact_batch(start_id: i64, count: usize) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region_id", DataType::Int32, false),
        Field::new("amount", DataType::Float64, false),
        Field::new("pname", DataType::Utf8, false),
        Field::new("note", DataType::Utf8, true),
        Field::new("active", DataType::Boolean, false),
    ]));

    let mut ids = Vec::with_capacity(count);
    let mut regions = Vec::with_capacity(count);
    let mut amounts = Vec::with_capacity(count);
    let mut pnames = Vec::with_capacity(count);
    let mut notes = Vec::with_capacity(count);
    let mut actives = Vec::with_capacity(count);

    for offset in 0..count {
        let id = start_id + (offset as i64);
        ids.push(id);
        let reg = i32::try_from(id % 10).unwrap_or(0);
        regions.push(reg);
        amounts.push((id % 200) as f64 * 1.25);

        let color = match id % 5 {
            0 => "forest_green_bolt",
            1 => "ocean_blue_gear",
            2 => "crimson_red_valve",
            3 => "emerald_green_pipe",
            _ => "bad_defective_hinge",
        };
        pnames.push(format!("item_{}_{}", id % 20, color));

        if id % 7 == 0 {
            notes.push(None);
        } else {
            notes.push(Some(format!("note_bucket_{}", id % 4)));
        }
        actives.push(id % 3 != 0);
    }

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int32Array::from(regions)),
            Arc::new(Float64Array::from(amounts)),
            Arc::new(StringArray::from(pnames)),
            Arc::new(StringArray::from(notes)),
            Arc::new(BooleanArray::from(actives)),
        ],
    )?)
}

#[tokio::test]
async fn open_expression_pushdown_like_ilike_cast_case_colcmp_parity() -> Result<()> {
    let tmp = TempDir::new()?;
    let batch = build_fact_batch(1, 2_000)?;
    let oracle = SessionContext::new();
    oracle.register_batch("facts", batch.clone())?;
    let queries: &[&str] = &[
        "SELECT id,pname FROM facts WHERE pname LIKE 'item_1%' ORDER BY id",
        // Case-insensitive `ILIKE` + `NOT ILIKE`
        "SELECT id, pname FROM facts WHERE pname ILIKE '%GREEN%' ORDER BY id",
        "SELECT id, note FROM facts WHERE note NOT ILIKE '%URGENT%' ORDER BY id",
        // `CASE WHEN` pushed into Vortex open expressions
        "SELECT id, amount FROM facts WHERE CASE WHEN region_id < 3 THEN amount > 150.0 ELSE active END ORDER BY id",
        // Column-vs-column + arithmetic + `CAST`
        "SELECT id, region_id FROM facts WHERE CAST(region_id AS BIGINT) * 100 >= id ORDER BY id",
        // Literal membership and nullable `NOT IN`.
        "SELECT id FROM facts WHERE region_id IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9) AND id < 50 ORDER BY id",
        "SELECT id, note FROM facts WHERE note NOT IN ('urgent-0', 'normal-1') AND id < 100 ORDER BY id",
    ];

    for ctx in readers(tmp.path(), "facts", &batch, 500).await? {
        let plan = ctx.sql(queries[1]).await?.create_physical_plan().await?;
        let explain = displayable(plan.as_ref()).indent(true).to_string();
        assert!(
            explain.contains("NextExec") && !explain.contains("FilterExec"),
            "{explain}"
        );
        for sql in queries {
            assert_sql_parity(&oracle, &ctx, sql).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn reverse_and_duplicate_projection_and_float_nan_parity() -> Result<()> {
    let tmp = TempDir::new()?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("f", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50, 60])),
            Arc::new(Int64Array::from(vec![100, 200, 300, 400, 500, 600])),
            Arc::new(Float64Array::from(vec![
                -0.0,
                0.0,
                5.0,
                10.0,
                f64::NAN,
                -f64::NAN,
            ])),
        ],
    )?;

    let oracle = SessionContext::new();
    oracle.register_batch("edge", batch.clone())?;
    let queries: &[&str] = &[
        // Reverse projection on two identical-type (`Int64`) columns!
        "SELECT b, a FROM edge ORDER BY a",
        "SELECT f, b, a FROM edge WHERE a >= 20 ORDER BY a",
        // Float `NaN` & `±0.0` comparisons against Arrow.
        "SELECT a, b FROM edge WHERE f > 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f >= 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f < 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f <= 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f = 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f != 5.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f = 0.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f != 0.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f < 0.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f <= 0.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f > 0.0 ORDER BY a",
        "SELECT a, b FROM edge WHERE f >= 0.0 ORDER BY a",
    ];

    for ctx in readers(tmp.path(), "edge", &batch, 3).await? {
        for sql in queries {
            assert_sql_parity(&oracle, &ctx, sql).await?;
        }
        let prov = ctx.table_provider("edge").await?;
        let plan = prov.scan(&ctx.state(), Some(&[1, 0, 1]), &[], None).await?;
        let dup_batches = collect(plan, ctx.task_ctx()).await?;
        let mut triples = Vec::new();
        for rb in &dup_batches {
            let c0 = rb.column(0).as_primitive::<Int64Type>();
            let c1 = rb.column(1).as_primitive::<Int64Type>();
            let c2 = rb.column(2).as_primitive::<Int64Type>();
            for r in 0..rb.num_rows() {
                triples.push((c0.value(r), c1.value(r), c2.value(r)));
            }
        }
        triples.sort_unstable();

        assert_eq!(
            triples,
            (1..=6)
                .map(|i| (i * 100, i * 10, i * 100))
                .collect::<Vec<_>>()
        );
    }
    Ok(())
}

type FloatBitRow = (i32, Option<u64>, Option<u32>);

fn extract_float_bit_rows(batches: &[RecordBatch]) -> Vec<FloatBitRow> {
    let mut rows = Vec::new();
    for rb in batches {
        let ids = rb.column(0).as_primitive::<Int32Type>();
        let f64s = rb.column(1).as_primitive::<Float64Type>();
        let f32s = rb.column(2).as_primitive::<Float32Type>();
        for r in 0..rb.num_rows() {
            let id = ids.value(r);
            let b64 = (!f64s.is_null(r)).then(|| f64s.value(r).to_bits());
            let b32 = (!f32s.is_null(r)).then(|| f32s.value(r).to_bits());
            rows.push((id, b64, b32));
        }
    }
    rows.sort_unstable_by_key(|&(id, _, _)| id);
    rows
}

#[tokio::test]
async fn float_signed_zero_nan_inf_null_bit_exact_differential_parity() -> Result<()> {
    let tmp = TempDir::new()?;
    let f64s = [
        Some(-0.0),
        Some(0.0),
        Some(-1.5),
        Some(1.5),
        Some(f64::NEG_INFINITY),
        Some(f64::INFINITY),
        Some(f64::from_bits(0x7FF8_0000_0000_0001)),
        Some(f64::from_bits(0xFFF8_0000_0000_0001)),
        None,
        Some(42.25),
    ];
    let f32s = [
        Some(-0.0),
        Some(0.0),
        Some(-1.5),
        Some(1.5),
        Some(f32::NEG_INFINITY),
        Some(f32::INFINITY),
        Some(f32::from_bits(0x7FC0_0001)),
        Some(f32::from_bits(0xFFC0_0001)),
        None,
        Some(42.25),
    ];
    // Homogeneous negative zero, positive zero, mixed positive/NaN, all-null and mixed zones.
    let indices = (0..72).map(|i| match i / 8 {
        0 => 0,
        1 => 1,
        2 => {
            if i % 2 == 0 {
                3
            } else {
                6
            }
        }
        3 => 8,
        _ => (i - 32) % 10,
    });
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from_iter_values(0..72)) as ArrayRef,
        ),
        (
            "f64_col",
            Arc::new(Float64Array::from_iter(indices.clone().map(|i| f64s[i]))),
        ),
        (
            "f32_col",
            Arc::new(Float32Array::from_iter(indices.map(|i| f32s[i]))),
        ),
    ])?;
    let oracle = SessionContext::new();
    oracle.register_batch("flt", batch.clone())?;
    let ops = ["=", "!=", "<", "<=", ">", ">="];
    let f64_lits = [
        "CAST(0.0 AS DOUBLE)",
        "CAST('-0.0' AS DOUBLE)",
        "CAST(1.5 AS DOUBLE)",
        "CAST(-1.5 AS DOUBLE)",
        "CAST('NaN' AS DOUBLE)",
        "CAST('-Infinity' AS DOUBLE)",
        "CAST('Infinity' AS DOUBLE)",
    ];
    let f32_lits = [
        "CAST(0.0 AS FLOAT)",
        "CAST('-0.0' AS FLOAT)",
        "CAST(1.5 AS FLOAT)",
        "CAST(-1.5 AS FLOAT)",
        "CAST('NaN' AS FLOAT)",
        "CAST('-Infinity' AS FLOAT)",
        "CAST('Infinity' AS FLOAT)",
    ];

    let mut sql_cases = Vec::new();
    for op in ops {
        for lit in f64_lits {
            sql_cases.push(format!(
                "SELECT id, f64_col, f32_col FROM flt WHERE f64_col {op} {lit}"
            ));
        }
        for lit in f32_lits {
            sql_cases.push(format!(
                "SELECT id, f64_col, f32_col FROM flt WHERE f32_col {op} {lit}"
            ));
        }
    }
    // Also cover `IN`, `NOT IN`, `IS NULL`, `IS NOT NULL`, `BETWEEN`, `OR`, `CASE`, and col-vs-col!
    sql_cases.extend([
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col IN (CAST(0.0 AS DOUBLE), CAST(1.5 AS DOUBLE))".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col IN (CAST('-0.0' AS DOUBLE), CAST('NaN' AS DOUBLE))".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col NOT IN (CAST(0.0 AS DOUBLE), CAST(1.5 AS DOUBLE))".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f32_col IN (CAST(0.0 AS FLOAT), CAST('-Infinity' AS FLOAT))".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f32_col NOT IN (CAST('-0.0' AS FLOAT))".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col IS NULL".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col IS NOT NULL".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE f64_col BETWEEN CAST(-0.0 AS DOUBLE) AND CAST(1.5 AS DOUBLE)".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE CASE WHEN f64_col = 0.0 THEN true ELSE f64_col > 10.0 END".to_string(),
        "SELECT id, f64_col, f32_col FROM flt WHERE CAST(f32_col AS DOUBLE) = f64_col".to_string(),
    ]);

    let readers = readers(tmp.path(), "flt", &batch, 8).await?;
    for sql in sql_cases {
        let expected = extract_float_bit_rows(&oracle.sql(&sql).await?.collect().await?);
        for ctx in &readers {
            let actual = extract_float_bit_rows(&ctx.sql(&sql).await?.collect().await?);
            assert_eq!(actual, expected, "{sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn all_null_primary_zones_must_preserve_secondary_order() -> Result<()> {
    let dir = TempDir::new()?;
    let mut paths = Vec::new();
    for value in [10_i64, 1] {
        let batch = RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(Int64Array::new_null(2)) as arrow_array::ArrayRef,
            ),
            (
                "b",
                Arc::new(Int64Array::from(vec![value; 2])) as arrow_array::ArrayRef,
            ),
        ])?;
        let path = dir.path().join(format!("{value}.parquet"));
        std::fs::write(&path, parquet(&batch, 2, true)?)?;
        paths.push(path);
    }

    let ctx = context();
    let table = NextTable::open(paths, scandal_next_formats::defaults()).await?;
    ctx.register_table("tbl", Arc::new(table))?;
    for order in ["ASC NULLS FIRST", "DESC NULLS LAST"] {
        let out = ctx
            .sql(&format!(
                "SELECT a,b FROM tbl ORDER BY a {order}, b ASC LIMIT 2"
            ))
            .await?
            .collect()
            .await?;
        let values: Vec<_> = out
            .iter()
            .flat_map(|b| {
                b.column(1)
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(values, [1, 1]);
    }
    Ok(())
}

#[tokio::test]
async fn shadowed_substr_uses_registered_udf() -> Result<()> {
    let tmp = TempDir::new()?;
    let path = tmp.path().join("strings.parquet");
    let batch = RecordBatch::try_from_iter([(
        "s",
        Arc::new(StringArray::from(vec!["ab", "abc"])) as arrow_array::ArrayRef,
    )])?;

    std::fs::write(&path, parquet(&batch, 2, true)?)?;
    let native = SessionContext::new();
    native.register_batch("t", batch)?;
    let scandal = context();
    scandal.register_table(
        "t",
        Arc::new(NextTable::open([path], scandal_next_formats::defaults()).await?),
    )?;
    for name in ["substr", "substring"] {
        // Return the entire string regardless of the requested length.
        let udf = datafusion::logical_expr::create_udf(
            name,
            vec![DataType::Utf8View, DataType::Int64, DataType::Int64],
            DataType::Utf8View,
            datafusion::logical_expr::Volatility::Immutable,
            Arc::new(|args| Ok(args[0].clone())),
        );
        native.register_udf(udf.clone());
        scandal.register_udf(udf);
        // Unquoted SUBSTR is special SQL syntax that bypasses the UDF registry.
        let sql = format!("SELECT s FROM t WHERE \"{name}\"(s, 1, 2) = 'ab' ORDER BY s");

        let expected = native.sql(&sql).await?.collect().await?;
        assert_eq!(expected.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_sql_parity(&native, &scandal, &sql).await?;
    }
    Ok(())
}

#[tokio::test]
async fn default_rules_empty_tables_and_all_null_columns_parity_vortex_parquet() -> Result<()> {
    let mut null_tags = ListBuilder::new(StringBuilder::new());
    for _ in 0..40 {
        null_tags.append(false);
    }
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..40)) as ArrayRef,
        ),
        ("k_str", Arc::new(StringArray::new_null(40))),
        ("v_i64", Arc::new(Int64Array::new_null(40))),
        ("v_f64", Arc::new(Float64Array::new_null(40))),
        ("tags", Arc::new(null_tags.finish())),
    ])?;
    for batch in [RecordBatch::new_empty(batch.schema()), batch] {
        let dir = TempDir::new()?;
        let oracle = SessionContext::new();
        oracle.register_batch("t", batch.clone())?;
        for ctx in readers(dir.path(), "t", &batch, 16).await? {
            for sql in [
                "SELECT COUNT(*), COUNT(v_i64), MIN(v_i64), MAX(v_i64), SUM(v_i64), AVG(v_i64), MIN(k_str), MAX(k_str), MIN(v_f64), MAX(v_f64), SUM(v_f64), AVG(v_f64) FROM t",
                "SELECT DISTINCT k_str FROM t",
                "SELECT k_str, COUNT(*), COUNT(v_i64), MIN(v_i64), MAX(v_i64), SUM(v_i64), AVG(v_i64) FROM t GROUP BY k_str",
                "SELECT id, UNNEST(tags) AS tag FROM t",
                "SELECT id, v_i64 FROM t ORDER BY v_i64 DESC NULLS LAST, id ASC LIMIT 5",
                "SELECT id, v_i64 FROM t ORDER BY v_i64 ASC NULLS FIRST, id ASC LIMIT 5",
            ] {
                assert_sql_parity(&oracle, &ctx, sql).await?;
            }
        }
    }
    Ok(())
}
