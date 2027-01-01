use super::*;
use arrow_array::Float64Array;
use arrow_schema::SortOptions;
use datafusion::catalog::TableProvider;
use datafusion::physical_expr::{AcrossPartitions, PhysicalSortExpr};
use datafusion::physical_optimizer::pushdown_sort::PushdownSort;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use parquet::file::metadata::SortingColumn;
use std::path::PathBuf;

fn file(dir: &TempDir, name: &str, keys: ArrayRef, nulls: Option<bool>) -> PathBuf {
    let path = dir.path().join(format!("{name}.parquet"));
    let batch = RecordBatch::try_from_iter_with_nullable([("k", keys, true)]).unwrap();
    let props = WriterProperties::builder()
        .set_sorting_columns(nulls.map(|nulls_first| {
            vec![SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first,
            }]
        }))
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        batch.schema(),
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    path
}

async fn check(table: ScandalTable, first: bool, sorted: bool, expected: &[Option<i64>]) {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(3)
            .with_batch_size(2),
    );
    let files = Arc::clone(&table.0.files);
    let io = files.io();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let nulls = if first { "FIRST" } else { "LAST" };
    let plan = ctx
        .sql(&format!("SELECT k FROM t ORDER BY k NULLS {nulls}"))
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert_eq!(text.contains("SortExec"), !sorted, "{text}");
    assert_eq!(files.io(), io);
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(keys(&batches), expected, "{text}");
}

fn keys(batches: &[RecordBatch]) -> Vec<Option<i64>> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
        })
        .collect()
}

#[tokio::test]
async fn global_topk_merges_ordered_scan_partitions() -> datafusion::common::Result<()> {
    let dir = TempDir::new()?;
    let path = file(
        &dir,
        "sorted",
        Arc::new(Int64Array::from_iter_values(0..12)),
        Some(true),
    );
    let table = ScandalTable::open([path], scandal_formats::defaults()).await?;
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(3)
            .with_batch_size(2),
    );
    let scan = table.scan(&ctx.state(), None, &[], None).await?;
    let key = PhysicalSortExpr::new_default(col("k", &scan.schema())?);
    let input = Arc::new(CoalescePartitionsExec::new(scan));
    let sort = SortExec::new([key].into(), input).with_fetch(Some(5));
    let plan = PushdownSort::new().optimize(Arc::new(sort), &ConfigOptions::default())?;
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(plan.is::<SortPreservingMergeExec>(), "{text}");
    assert_eq!(plan.fetch(), Some(5));
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_eq!(keys(&batches), [0, 1, 2, 3, 4].map(Some), "{text}");
    Ok(())
}

#[tokio::test]
async fn sorted_runs_need_ordered_boundaries_including_nulls() {
    let dir = TempDir::new().unwrap();
    let keys = |name, values: Vec<Option<i64>>, first| {
        file(&dir, name, Arc::new(Int64Array::from(values)), first)
    };
    let (a, b, c) = (Some(1), Some(2), Some(3));
    for first in [true, false] {
        let left = keys(
            "left",
            if first { vec![None, a, b] } else { vec![a, b] },
            Some(first),
        );
        let right = keys(
            "right",
            if first { vec![b, c] } else { vec![b, c, None] },
            Some(first),
        );
        let expected = if first {
            vec![None, a, b, b, c]
        } else {
            vec![a, b, b, c, None]
        };
        for (paths, sorted) in [([&left, &right], true), ([&right, &left], false)] {
            let table = ScandalTable::open(paths, scandal_formats::defaults())
                .await
                .unwrap();
            check(table, first, sorted, &expected).await;
        }
        // Non-null ranges fit but the second run of nulls breaks the order.
        let other = keys(
            "other",
            if first {
                vec![None, b, c]
            } else {
                vec![a, b, None]
            },
            Some(first),
        );
        let paths = if first {
            [&left, &other]
        } else {
            [&other, &right]
        };
        let table = ScandalTable::open(paths, scandal_formats::defaults())
            .await
            .unwrap();
        let mut expected = expected;
        expected.insert(if first { 0 } else { 5 }, None);
        check(table, first, false, &expected).await;
    }
}

#[tokio::test]
async fn a_declaration_orders_each_file_and_deletes_preserve_it() {
    let dir = TempDir::new().unwrap();
    let path = file(
        &dir,
        "k",
        Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        None,
    );
    let mut table = ScandalTable::open([&path], scandal_formats::defaults())
        .await
        .unwrap()
        .with_sort_order("k", SortOptions::default())
        .unwrap();
    let inner = Arc::get_mut(&mut table.0).unwrap();
    inner.plan = Arc::new(
        Plan::deleting(
            Arc::clone(&inner.plan),
            Cell::ready(RowSet::from_indices(vec![0, 2]).unwrap()),
        )
        .unwrap(),
    );
    check(table, true, true, &[Some(2), Some(4)]).await;
}

#[tokio::test]
async fn nan_cannot_be_excluded_by_numeric_boundaries() {
    let dir = TempDir::new().unwrap();
    let first = file(
        &dir,
        "first",
        Arc::new(Float64Array::from(vec![1., f64::NAN])),
        None,
    );
    let last = file(
        &dir,
        "last",
        Arc::new(Float64Array::from(vec![2., 3.])),
        None,
    );
    let table = ScandalTable::open([first, last], scandal_formats::defaults())
        .await
        .unwrap()
        .with_sort_order("k", SortOptions::default())
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let plan = ctx
        .sql("SELECT k FROM t ORDER BY k NULLS FIRST")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert!(
        displayable(plan.as_ref())
            .indent(false)
            .to_string()
            .contains("SortExec")
    );
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    let values = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    assert_eq!(values[..3], [1., 2., 3.]);
    assert!(values[3].is_nan());
}

#[tokio::test]
async fn exact_equalities_are_uniform_across_partitions() {
    let dir = TempDir::new().unwrap();
    let table = export_table(&dir).await;
    let ctx = SessionContext::new();
    for (filter, constant) in [
        (
            datafusion::prelude::col("b").eq(datafusion::prelude::lit(42_i64)),
            true,
        ),
        (
            datafusion::prelude::col("b").gt(datafusion::prelude::lit(42_i64)),
            false,
        ),
    ] {
        let scan = table
            .scan(&ctx.state(), None, &[filter], None)
            .await
            .unwrap();
        let key = col("b", &scan.schema()).unwrap();
        assert_eq!(
            scan.properties().eq_properties.is_expr_constant(&key),
            constant.then_some(AcrossPartitions::Uniform(Some(ScalarValue::Int64(Some(
                42
            )))))
        );
    }
}

#[tokio::test]
async fn signed_zeros_are_distinct_sort_keys_even_under_equality() {
    let dir = TempDir::new().unwrap();
    let path = file(
        &dir,
        "zeros",
        Arc::new(Float64Array::from(vec![0., -0.])),
        None,
    );
    let table = ScandalTable::open([path], scandal_formats::defaults())
        .await
        .unwrap();
    let ctx = SessionContext::new();
    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Float64));
    let encoded = table
        .clone()
        .with_arrow_schema(Arc::new(Schema::new(vec![Field::new(
            "k", dictionary, true,
        )])))
        .unwrap();
    let filter = datafusion::prelude::col("k").eq(datafusion::prelude::lit(0.0_f64));
    let predicate = crate::translate_logical_expr(&filter, &table.schema(), &table.0.session)
        .into_predicate()
        .unwrap();
    let properties = encoded
        .properties(encoded.schema(), Some, &[predicate])
        .unwrap();
    let key = col("k", &encoded.schema()).unwrap();
    assert_eq!(properties.is_expr_constant(&key), None);

    ctx.register_table("t", Arc::new(table)).unwrap();
    let rows = ctx
        .sql("SELECT k FROM t WHERE k = 0.0 ORDER BY k")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let bits = rows
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .values()
                .iter()
                .map(|v| v.to_bits())
        })
        .collect::<Vec<_>>();
    assert_eq!(bits, [(-0.0f64).to_bits(), 0.0f64.to_bits()]);
}

#[tokio::test]
async fn snapshot_objects_do_not_define_file_boundaries() {
    let dir = TempDir::new().unwrap();
    lance_fixture::stage(dir.path()).unwrap();
    let ctx = SessionContext::new();
    let table = ScandalTable::open_table(
        &ctx.state(),
        dir.path().to_str().unwrap(),
        "lance",
        &Default::default(),
        scandal_formats::defaults(),
    )
    .await
    .unwrap();
    assert!(
        table
            .with_sort_order("key_id", SortOptions::default())
            .is_err()
    );
}

#[tokio::test]
async fn position_order_and_estimates_follow_the_selected_rows() -> datafusion::common::Result<()> {
    let dir = TempDir::new()?;
    let table = export_table(&dir).await.with_position("p").await?;
    let state = crate::register_rules(
        SessionStateBuilder::new()
            .with_config(
                SessionConfig::new()
                    .with_target_partitions(1)
                    .with_batch_size(2),
            )
            .with_default_features(),
    )
    .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.register_table("t", Arc::new(table))?;
    let plan = ctx
        .sql("select p, b from t where p in (4, 19, 2, 4) order by p")
        .await?
        .create_physical_plan()
        .await?;
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(!text.contains("SortExec"), "{text}");
    assert!(text.contains("estimated_rows=Exact(3)"), "{text}");
    let batches = collect(plan, ctx.task_ctx()).await?;
    let got = batches
        .iter()
        .flat_map(|b| {
            b.column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    assert_eq!(got, [2, 4, 19]);
    let plan = ctx
        .sql("select b from t order by b desc limit 5")
        .await?
        .create_physical_plan()
        .await?;
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(
        text.contains("top_n=5") && text.contains("estimated_rows=Exact(5)"),
        "{text}"
    );
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
    Ok(())
}
