use crate::rules::AggregatePushdownRule;
use crate::rules::aggregate::AggregateSource;
use crate::{TranslatedFilter, translate_physical_expr};
use datafusion::common::{ScalarValue, config::ConfigOptions};
use datafusion::functions_aggregate::min_max::max_udaf;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_expr::expressions::{binary, col, lit};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_optimizer::limit_pushdown::LimitPushdown;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::filter::FilterExecBuilder;
use datafusion::physical_plan::sorts::sort::SortExec;
use scandal::kernel::RowSet;
use scandal::plan::{Cell, Directory, Plan};

use std::sync::Arc;

use arrow_array::{ArrayRef, Decimal128Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::catalog::TableProvider;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase,
};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use tempfile::TempDir;

use crate::ScandalTable;
use crate::exec::ScandalExec;

mod filters;
mod order;
mod reads;

pub(crate) async fn export_table(dir: &TempDir) -> ScandalTable {
    let path = dir.path().join("t.parquet");
    let batch = RecordBatch::try_from_iter([(
        "b",
        Arc::new(Int64Array::from_iter_values(0..70_000)) as ArrayRef,
    )])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    ScandalTable::open([path], scandal_formats::defaults())
        .await
        .unwrap()
}

#[tokio::test]
async fn arrow_slices_keep_the_session_size_and_the_last_partial_batch() {
    let dir = TempDir::new().unwrap();
    let exec = ScandalExec::try_new(export_table(&dir).await, vec![0], vec![], None, 1).unwrap();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(997));
    let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
    let mut values = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        assert!(batch.num_rows() <= 997);
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        values.extend_from_slice(column.values());
    }
    values.sort_unstable();
    assert_eq!(values, (0..70_000).collect::<Vec<_>>());
}

/// The rows were scanned, and one partition could not convert its share.
#[tokio::test]
async fn every_partition_hears_of_a_failed_export() {
    let dir = TempDir::new().unwrap();
    let mut table = export_table(&dir).await;
    // No integer is a list.
    let list = DataType::new_list(DataType::Utf8, false);
    let schema = Arc::new(Schema::new(vec![Field::new("b", list, false)]));
    Arc::get_mut(&mut table.0).unwrap().schema = schema;
    let exec = ScandalExec::try_new(table, vec![0], vec![], None, 2).unwrap();
    let task = SessionContext::new().task_ctx();
    let mut streams = [0, 1].map(|p| exec.execute(p, Arc::clone(&task)).unwrap());
    assert!(streams[0].next().await.unwrap().is_err());
    assert!(streams[1].next().await.unwrap().is_err());
}

/// A filtered key alone fits the byte budget for a broadcast join, even though the
/// estimated row count exceeds DataFusion's fallback threshold.
#[tokio::test]
async fn narrow_build_side_can_be_collected() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("keys.parquet");
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from_iter_values(0..1_000_000)) as ArrayRef,
        ),
        (
            "v",
            Arc::new(Int64Array::from_iter_values(0..1_000_000)) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(8));
    ctx.register_table(
        "t",
        Arc::new(
            ScandalTable::open([path], scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    let plan = ctx
        .sql("SELECT b.v FROM t a JOIN t b ON a.k = b.k WHERE a.v = 17")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let plan = displayable(plan.as_ref()).indent(false).to_string();
    assert!(plan.contains("HashJoinExec: mode=CollectLeft"), "{plan}");
}

#[tokio::test]
async fn topn_preserves_winner_order_across_files() {
    let dir = TempDir::new().unwrap();
    let paths = [0, 1].map(|file| {
        let path = dir.path().join(format!("{file}.parquet"));
        let batch = RecordBatch::try_from_iter(["k", "a", "b", "c", "d"].map(|name| {
            let values = (0..70_000).map(|i| i * 2 + file);
            (
                name,
                Arc::new(Int64Array::from_iter_values(values)) as ArrayRef,
            )
        }))
        .unwrap();
        // Enough independent blocks for ten winners to skip most of them.
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4_096))
            .set_dictionary_enabled(false)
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
    });
    let state = crate::register_rules(SessionStateBuilder::new().with_default_features());
    let ctx = SessionContext::new_with_state(state.build());
    ctx.register_table(
        "single_file",
        Arc::new(
            ScandalTable::open([paths[0].clone()], scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    ctx.register_table(
        "t",
        Arc::new(
            ScandalTable::open(paths, scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    for (query, pushed) in [
        (
            "SELECT k, count(*) FROM t GROUP BY k ORDER BY k DESC LIMIT 3 OFFSET 2",
            true,
        ),
        (
            "SELECT k, count(*) FROM t GROUP BY k HAVING count(*) > 1 ORDER BY k LIMIT 3",
            false,
        ),
        (
            "SELECT k, count(*) FROM t GROUP BY k ORDER BY count(*) DESC LIMIT 3",
            false,
        ),
        ("SELECT k, a FROM t ORDER BY k DESC LIMIT 1", true),
        ("SELECT * FROM t ORDER BY k DESC LIMIT 1025", true),
        ("SELECT * FROM t WHERE a > 10 ORDER BY k DESC LIMIT 1", true),
        (
            "SELECT * FROM single_file WHERE a > 10 ORDER BY k DESC LIMIT 1",
            true,
        ),
        (
            "SELECT * FROM t WHERE random() > 0.5 ORDER BY k LIMIT 10",
            false,
        ),
    ] {
        let plan = ctx
            .sql(query)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let text = displayable(plan.as_ref()).indent(false).to_string();
        assert_eq!(text.contains("top_n="), pushed, "{text}");
        assert!(text.contains("SortExec"), "{text}");
        if pushed {
            assert!(!text.contains("dynamic=["), "{text}");
        }
    }
    let plan = ctx
        .sql("SELECT * FROM t WHERE k < 130000 ORDER BY k DESC LIMIT 10")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(text.contains("top_n=10"), "{text}");
    let result = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(result.len(), 1);
    for column in result[0].columns() {
        let ids = column.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(
            ids.values().as_ref(),
            (129990..130000).rev().collect::<Vec<i64>>()
        );
    }
}

#[tokio::test]
async fn equal_heap_keys_leave_the_tie_break_to_the_host() {
    let dir = TempDir::new().unwrap();
    let paths = [0, 1, 2].map(|file| {
        let path = dir.path().join(format!("{file}.parquet"));
        let batch = |key, start| {
            RecordBatch::try_from_iter([
                ("k", Arc::new(Int64Array::from(vec![key; 4])) as ArrayRef),
                (
                    "id",
                    Arc::new(Int64Array::from_iter_values(start..start + 4)) as ArrayRef,
                ),
            ])
            .unwrap()
        };
        let late = batch(9, file * 8);
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), late.schema(), None)
                .unwrap();
        writer.write(&late).unwrap();
        writer.flush().unwrap();
        writer.write(&batch(1, file * 8 + 4)).unwrap();
        writer.close().unwrap();
        path
    });
    let table = ScandalTable::open(paths, scandal_formats::defaults())
        .await
        .unwrap();
    let state = crate::register_rules(SessionStateBuilder::new().with_default_features());
    let ctx = SessionContext::new_with_state(state.build());
    ctx.register_table("t", Arc::new(table)).unwrap();
    for order in ["k", "k, id DESC"] {
        let sql = format!("SELECT id FROM t ORDER BY {order} LIMIT 5");
        let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        let mut ids: Vec<_> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        if order == "k" {
            ids.sort_unstable();
            ids.dedup();
            assert_eq!(ids.len(), 5);
            assert!(ids.iter().all(|id| id % 8 >= 4));
        } else {
            assert_eq!(ids, [23, 22, 21, 20, 15]);
        }
    }
}

#[tokio::test]
async fn a_limit_on_final_groups_allows_local_reduction() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("groups.parquet");
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from_iter_values((0..140_000).map(|i| i % 10))) as ArrayRef,
        ),
        (
            "s",
            Arc::new(StringArray::from_iter_values(
                ["a", "b"].into_iter().cycle().take(140_000),
            )),
        ),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let config = SessionConfig::new().with_target_partitions(2);
    let state = crate::register_rules(
        SessionStateBuilder::new()
            .with_config(config)
            .with_default_features(),
    );
    let ctx = SessionContext::new_with_state(state.build());
    ctx.register_table(
        "t",
        Arc::new(
            ScandalTable::open([path], scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    for order in ["", "ORDER BY 1, 2"] {
        let sql = format!("SELECT k, s, count(*) FROM t GROUP BY k, s {order} LIMIT 3");
        let plan = ctx
            .sql(&sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let text = displayable(plan.as_ref()).indent(false).to_string();
        assert!(
            text.contains("emit=group_by") && text.contains("FinalPartitioned"),
            "{text}"
        );
        assert_eq!(
            text.contains("top_n=3, keys=2"),
            !order.is_empty(),
            "{text}"
        );
        let result = collect(plan, ctx.task_ctx()).await.unwrap();
        assert_eq!(result.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        for batch in result {
            let counts = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert!(counts.iter().all(|count| count == Some(14_000)));
        }
    }
}

#[tokio::test]
async fn reduce_exact_physical_filters() -> datafusion::common::Result<()> {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("positions.parquet");
    let batch = RecordBatch::try_from_iter([(
        "k",
        Arc::new(Int64Array::from_iter_values((0..100_000).rev())) as ArrayRef,
    )])?;
    let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    let table = ScandalTable::open([path], scandal_formats::defaults()).await?;
    let task = SessionContext::new().task_ctx();
    let mut missed = vec![];
    let loose = binary(
        col("k", &batch.schema())?,
        Operator::Gt,
        lit(10i64),
        &batch.schema(),
    )?;
    let TranslatedFilter::Exact(bound) =
        translate_physical_expr(&loose, &[0], &batch.schema(), &table.0.session)
    else {
        panic!("integer bound")
    };
    let advisory = TranslatedFilter::Inexact(bound).into_predicate().unwrap();
    let mut table = table;
    for (project, residual, deletes) in [
        (false, false, false),
        (true, false, false),
        (true, true, false),
        (true, true, true),
    ] {
        if deletes {
            // Delete two matching rows including the maximum.
            let inner = Arc::get_mut(&mut table.0).unwrap();
            inner.plan = Arc::new(
                Plan::deleting(
                    inner.plan.clone(),
                    Cell::ready(RowSet::from_ranges([0..1, 49_999..50_000])),
                )
                .unwrap(),
            );
        }
        let filters = if residual {
            vec![advisory.clone()]
        } else {
            vec![]
        };
        let scan = ScandalExec::try_new(table.clone(), vec![0], filters, None, 1)?;
        let schema = scan.schema();
        let predicate = binary(col("k", &schema)?, Operator::Gt, lit(49999i64), &schema)?;
        let input = Arc::new(
            FilterExecBuilder::new(predicate, Arc::new(scan))
                .apply_projection(project.then(|| vec![0]))?
                .build()?,
        );
        let schema = input.schema();
        let name = "k";
        let max = AggregateExprBuilder::new(max_udaf(), vec![col(name, &schema)?])
            .schema(schema.clone())
            .alias("m")
            .build()?;
        let plan = AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![]),
            vec![Arc::new(max)],
            vec![None],
            input,
            schema,
        )?;
        let rule = AggregatePushdownRule::<ScandalExec>::default();
        let plan = rule.optimize(Arc::new(plan), &ConfigOptions::default())?;
        let text = displayable(plan.as_ref()).indent(false).to_string();
        if !text.contains("emit=aggregate") {
            missed.push(text);
        }
        let result = collect(plan, task.clone()).await?;
        let scalar = ScalarValue::try_from_array(result[0].column(0), 0)?;
        assert_eq!(
            scalar,
            ScalarValue::Int64(Some(if deletes { 99_998 } else { 99_999 }))
        );
    }
    assert!(missed.is_empty(), "{missed:?}");
    Ok(())
}

#[tokio::test]
async fn restore_fetch_guards_the_next_subtree() -> datafusion::common::Result<()> {
    let dir = TempDir::new()?;
    let scan = ScandalExec::try_new(export_table(&dir).await, vec![0], vec![], None, 2)?;
    let mut plan: Arc<dyn ExecutionPlan> =
        Arc::new(CoalescePartitionsExec::new(Arc::new(scan)).with_fetch(Some(1)));
    let state = crate::register_rules(SessionStateBuilder::new().with_default_features()).build();
    for rule in state.physical_optimizers() {
        if rule.name() == "scandal_restore_fetch" {
            plan = rule.optimize(plan, &ConfigOptions::default())?;
        }
        if rule.name() == "FilterPushdown(Post)" {
            let guard = plan.downcast_ref::<LocalLimitExec>().unwrap();
            assert!(guard.input().is::<CoalescePartitionsExec>());
            assert_eq!(guard.fetch(), 1);
            return Ok(());
        }
    }
    panic!("missing post pass")
}

#[tokio::test]
async fn local_fetch_must_not_become_a_shared_limit_or_widen_an_existing_one()
-> datafusion::common::Result<()> {
    let dir = TempDir::new()?;
    let table = export_table(&dir).await;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(10));

    // 1. Multi-partition: LocalLimitExec(10) on 4 partitions under GlobalLimitExec(20)
    // must yield min(20, 4 * 10) = 20 rows, not 10.
    let scan = Arc::new(ScandalExec::try_new(
        table.clone(),
        vec![0],
        vec![],
        None,
        4,
    )?);
    let plan: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(
        Arc::new(CoalescePartitionsExec::new(Arc::new(LocalLimitExec::new(
            scan, 10,
        )))),
        0,
        Some(20),
    ));
    let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::default())?;
    let batches = collect(optimized, ctx.task_ctx()).await?;
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 20);

    // 2. Single-partition with existing limit=5: a looser LocalLimitExec(20) or with_fetch(None)
    // must not widen or erase the 5-row scan limit.
    let limited = Arc::new(ScandalExec::try_new(table, vec![0], vec![], Some(5), 1)?);
    assert!(limited.with_fetch(None).is_none());
    let plan: Arc<dyn ExecutionPlan> = Arc::new(LocalLimitExec::new(limited, 20));
    let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::default())?;
    let batches = collect(optimized, ctx.task_ctx()).await?;
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 5);
    Ok(())
}

#[tokio::test]
async fn dynamic_filters_are_not_duplicated_or_kept_with_topn() -> datafusion::common::Result<()> {
    let dir = TempDir::new()?;
    let table = export_table(&dir).await;
    let state = crate::register_rules(SessionStateBuilder::new().with_default_features()).build();
    let config = ConfigOptions::default();

    let scan = table.scan(&state, None, &[], None).await?;
    let schema = scan.schema();
    let b = col("b", &schema)?;
    let dyn_expr: Arc<dyn PhysicalExpr> = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::clone(&b)],
        binary(Arc::clone(&b), Operator::Gt, lit(10i64), &schema)?,
    ));

    // 1. Pre-phase FilterPushdown must not attach dynamic filters to ScandalExec before later
    // rules (such as PushTopN) have finalized the plan tree.
    let filter_plan: Arc<dyn ExecutionPlan> =
        Arc::new(FilterExecBuilder::new(dyn_expr, Arc::clone(&scan)).build()?);
    let after_pre = FilterPushdown::new().optimize(filter_plan, &config)?;
    let pre_text = displayable(after_pre.as_ref()).indent(false).to_string();
    assert!(
        !pre_text.contains("dynamic=["),
        "Pre-phase FilterPushdown must not attach dynamic filters:\n{pre_text}"
    );

    // 2. Repeated Post-phase FilterPushdown passes (e.g. from SortExec's TopK dynamic filter or
    // AggregateExec's dynamic filter) must not duplicate an already attached dynamic filter,
    // and PushTopN must not keep both top_n and dynamic on ScandalExec.
    let sort_plan: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(
            [datafusion::physical_expr::PhysicalSortExpr::new_default(b)].into(),
            scan,
        )
        .with_fetch(Some(5)),
    );
    let after_post1 = FilterPushdown::new_post_optimization().optimize(sort_plan, &config)?;
    let after_post2 = FilterPushdown::new_post_optimization().optimize(after_post1, &config)?;
    let child = after_post2.children()[0];
    let pushed = child.downcast_ref::<ScandalExec>().unwrap();
    assert_eq!(pushed.dynamic_filters().len(), 1);

    let mut replanned = after_post2;
    for rule in state.physical_optimizers() {
        if rule.name() == "scandal_topn" {
            replanned = rule.optimize(replanned, &config)?;
        }
    }
    let sort_text = displayable(replanned.as_ref()).indent(false).to_string();
    assert!(
        !sort_text.contains("top_n=") && sort_text.contains("dynamic=["),
        "ScandalExec kept both top_n and dynamic filter:\n{sort_text}"
    );
    Ok(())
}

#[tokio::test]
async fn decimal_sums_do_not_require_manifest_counts() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("prices.parquet");
    let prices = Decimal128Array::from(vec![100, 200, 300])
        .with_precision_and_scale(15, 2)
        .unwrap();
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(Int64Array::from(vec![1, 1, 1])) as ArrayRef),
        ("price", Arc::new(prices) as ArrayRef),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    for bounded in [false, true] {
        let mut table = ScandalTable::open([path.clone()], scandal_formats::defaults())
            .await
            .unwrap();
        let inner = Arc::get_mut(&mut table.0).unwrap();
        let mut plan = Directory::plan(
            inner.plan.dtype().clone(),
            vec![Cell::ready(Arc::clone(&inner.plan))],
        );
        if bounded {
            plan = plan
                .with_counts(vec![scandal::plan::Count::unknown(3)])
                .unwrap();
        }
        inner.plan = Arc::new(plan);
        let builder = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(2))
            .with_default_features();
        let ctx = SessionContext::new_with_state(crate::register_rules(builder).build());
        ctx.register_table("t", Arc::new(table)).unwrap();
        let plan = ctx
            .sql("select k, sum(price) from t group by k")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let text = displayable(plan.as_ref()).indent(false).to_string();
        assert!(text.contains("emit=group_by"), "{text}");
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let sums = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .unwrap()
                    .iter()
            })
            .collect::<Vec<_>>();
        assert_eq!(sums, [Some(600)]);
    }
}

#[tokio::test]
async fn sources_partition_zones_precede_discovery() {
    let dir = TempDir::new().unwrap();
    export_table(&dir).await;
    let source = dir.path().join("t.parquet");
    for i in 0..100 {
        let folder = dir.path().join(format!("part={i}"));
        std::fs::create_dir(&folder).unwrap();
        std::fs::hard_link(&source, folder.join("part.parquet")).unwrap();
    }
    let state = crate::register_rules(SessionStateBuilder::new().with_default_features()).build();
    let ctx = SessionContext::new_with_state(state);
    let pattern = format!("{}/*/*.parquet", dir.path().display());
    let table = ScandalTable::open_partitioned(
        &ctx.state(),
        [pattern],
        &[("part".into(), arrow_schema::DataType::Int64)],
        Some("path"),
        scandal_formats::defaults(),
    )
    .await
    .unwrap();
    let files = Arc::clone(&table.0.files);
    let scan = table
        .scan(&ctx.state(), Some(&[0, 1]), &[], None)
        .await
        .unwrap();
    let schema = scan.schema();
    let part = col("part", &schema).unwrap();
    let hint = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::clone(&part)],
        binary(part, Operator::Eq, lit(0i64), &schema).unwrap(),
    ));
    let pushed = scan
        .handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            ChildPushdownResult {
                parent_filters: vec![ChildFilterPushdownResult {
                    filter: hint.clone(),
                    child_results: vec![],
                }],
                self_filters: vec![],
            },
            &ConfigOptions::default(),
        )
        .unwrap()
        .updated_node
        .unwrap();
    let pushed = Arc::new(FilterExecBuilder::new(hint, pushed).build().unwrap());
    let rows = collect(pushed, ctx.task_ctx()).await.unwrap();
    assert_eq!(rows.iter().map(|r| r.num_rows()).sum::<usize>(), 70000);
    assert_eq!(
        // The scan opens the first, and planning had also opened the last.
        (0..100)
            .filter(|&i| files.0.version(i).is_some())
            .collect::<Vec<_>>(),
        [0, 99]
    );
    ctx.register_table("parts", Arc::new(table)).unwrap();
    let rows = ctx
        .sql("select part, path, b from parts where part = 0")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(|r| r.num_rows()).sum::<usize>(), 70000);
    let joined = ctx
        .sql("select part, path, b from parts join (values (0)) as k(part) using (part)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(joined.iter().map(|r| r.num_rows()).sum::<usize>(), 70000);
    assert_eq!(
        // The scan opens the first, and planning had also opened the last.
        (0..100)
            .filter(|&i| files.0.version(i).is_some())
            .collect::<Vec<_>>(),
        [0, 99]
    );
}

#[tokio::test]
async fn explain_scan_work() {
    let dir = TempDir::new().unwrap();
    let mut paths = vec![];
    for i in 0..2 {
        let start = i * 32768;
        paths.push(dir.path().join(format!("{i}.parquet")));
        let file = std::fs::File::create(paths.last().unwrap()).unwrap();
        let batch = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(start..start + 32768)) as ArrayRef,
        )])
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(16384))
            .set_data_page_row_count_limit(8192)
            .set_dictionary_enabled(false)
            .build();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_table(
        "t",
        Arc::new(
            ScandalTable::open(paths, scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    for suffix in ["", " LIMIT 3"] {
        let sql = format!("EXPLAIN ANALYZE SELECT x FROM t WHERE x < 100{suffix}");
        let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        let plan = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0);
        let expected = if suffix.is_empty() {
            [
                "files_opened=2",
                "files_excluded=1",
                "zones_stats=3",
                "rows_delivered=100",
                "reads=1",
            ]
        } else {
            [
                "files_opened=1",
                "files_excluded=0",
                "zones_stats=1",
                "rows_delivered=3",
                "limit=3",
            ]
        };
        // Match the work to the chosen granularity, page or row group.
        let work = if plan.contains("zones_index=") {
            assert!(plan.contains("zones_index=1"), "{plan}");
            ["bytes_decoded=65.54 K", "values_tested=8.19 K"]
        } else {
            ["bytes_decoded=131.1 K", "values_tested=16.38 K"]
        };
        for text in expected.into_iter().chain(work).chain([
            "files=2",
            "pages_decoded=1",
            "decode_ns=",
            "read_ns=",
            "store_hits=0",
        ]) {
            assert!(plan.contains(text), "missing {text} in {plan}");
        }
    }
}

#[path = "../../scandal-lance-table/tests/data/mod.rs"]
mod lance_fixture;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lance_snapshot() {
    let dir = TempDir::new().unwrap();
    lance_fixture::stage(dir.path()).unwrap();
    let ctx = SessionContext::new();
    crate::register_table_functions(&ctx, scandal_formats::defaults()).unwrap();
    let source = format!("scandal_lance('{}')", dir.path().display());
    let sql = format!("SELECT derived FROM {source} ORDER BY key_id");
    let pinned = ctx.sql(&sql).await.unwrap();
    lance_fixture::publish(dir.path()).unwrap();
    let old = format!(
        "SELECT count(*) FROM scandal_lance('{}', 4)",
        dir.path().display()
    );
    for (frame, expected) in [
        (pinned, vec![3, 6, 9, 12]),
        (ctx.sql(&old).await.unwrap(), vec![4]),
        (
            ctx.sql(&format!("SELECT 1 FROM {source}")).await.unwrap(),
            vec![1, 1],
        ),
        (ctx.sql(&sql).await.unwrap(), vec![3, 9]),
        (
            ctx.sql(&format!("SELECT count(*) FROM {source}"))
                .await
                .unwrap(),
            vec![2],
        ),
    ] {
        let batches = frame.collect().await.unwrap();
        let values: Vec<_> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .map(Option::unwrap)
            })
            .collect();
        assert_eq!(values, expected);
    }
}

#[tokio::test]
async fn lance_snapshot_without_extent() {
    let dir = TempDir::new().unwrap();
    lance_fixture::stage(dir.path()).unwrap();
    let ctx = SessionContext::new();
    crate::register_table_functions(&ctx, scandal_formats::defaults()).unwrap();
    let path = dir.path().to_str().unwrap();
    lance_fixture::replace(dir.path(), "legacy").unwrap();
    let table = ScandalTable::open_table(
        &ctx.state(),
        path,
        "lance",
        &Default::default(),
        scandal_formats::defaults(),
    )
    .await
    .unwrap();
    let stats = table.scan_statistics(&[], &Schema::empty(), &[], false, None);
    assert_eq!(stats.num_rows, datafusion::common::stats::Precision::Absent);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lance_snapshot_empty_survives_pruning() {
    let dir = TempDir::new().unwrap();
    lance_fixture::stage(dir.path()).unwrap();
    lance_fixture::replace(dir.path(), "empty").unwrap();
    let ctx = SessionContext::new();
    crate::register_table_functions(&ctx, scandal_formats::defaults()).unwrap();
    let sql = format!(
        "SELECT key_id FROM scandal_lance('{}')",
        dir.path().display()
    );
    let pinned = ctx.sql(&sql).await.unwrap();
    std::fs::remove_file(dir.path().join("_versions/18446744073709551611.manifest")).unwrap();
    assert!(
        pinned
            .collect()
            .await
            .unwrap()
            .iter()
            .all(|b| b.num_rows() == 0)
    );
}

#[tokio::test]
async fn repeated_key_ranges_choose_the_grouped_semi_join_build() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    let mut snapshots = Vec::new();
    for (table, rows) in [("customers", 32), ("orders", 1024), ("lines", 4096)] {
        let paths = [0, 1].map(|part| {
            let path = dir.path().join(format!("{table}{part}.parquet"));
            let range = part * rows..(part + 1) * rows;
            let array = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
            let batch = match table {
                "orders" => RecordBatch::try_from_iter([
                    (
                        "customer_id",
                        array(range.clone().map(|i| i % 64).collect::<Vec<_>>()),
                    ),
                    ("order_id", array(range.collect())),
                ]),
                "lines" => RecordBatch::try_from_iter([
                    ("line_order", array(range.clone().map(|i| i / 4).collect())),
                    ("quantity", array(range.collect())),
                ]),
                _ => RecordBatch::try_from_iter([("id", array(range.collect()))]),
            }
            .unwrap();
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(256))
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
        });
        let source = ScandalTable::open(paths, scandal_formats::defaults())
            .await
            .unwrap();
        snapshots.push((source.clone(), source.files().io()));
        ctx.register_table(table, Arc::new(source)).unwrap();
    }
    let plan = ctx.sql(
        "SELECT id, order_id, quantity FROM customers, orders, lines
         WHERE order_id IN (SELECT line_order FROM lines GROUP BY line_order HAVING sum(quantity)>300)
         AND id=customer_id AND order_id=line_order",
    ).await.unwrap().create_physical_plan().await.unwrap();
    let plan = displayable(plan.as_ref()).indent(false).to_string();
    assert!(plan.contains("join_type=RightSemi"), "{plan}");
    for (source, io) in snapshots {
        assert_eq!(source.files().io(), io);
    }
}
