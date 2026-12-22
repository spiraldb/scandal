use std::error::Error;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Int64Type};
use arrow_array::{Array, ArrayRef, Date32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::common::config::ConfigOptions;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::{Volatility, create_udaf};
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::col;
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, lit};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::filter_pushdown::{ChildPushdownResult, FilterPushdownPhase};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::SortingColumn;
use parquet::file::properties::WriterProperties;

use super::AggregatePushdownRule;
use crate::{
    ScandalAggExec, ScandalExec, ScandalGroupByExec, ScandalTableConfig, ScandalTableProvider,
};

type Plan = Arc<dyn ExecutionPlan>;
type TestResult<T> = Result<T, Box<dyn Error>>;

async fn scan(ctx: &SessionContext, swapped: bool) -> TestResult<Plan> {
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3, 3])) as ArrayRef,
        ),
        (
            "a",
            Arc::new(Int64Array::from(vec![Some(8), None, Some(8), None])),
        ),
        (
            "b",
            Arc::new(Int64Array::from(vec![Some(5), Some(4), None, Some(6)])),
        ),
    ])?;
    scan_batch(ctx, batch, swapped).await
}

async fn scan_batch(ctx: &SessionContext, batch: RecordBatch, swapped: bool) -> TestResult<Plan> {
    let physical = if swapped {
        batch.project(&[0, 2, 1])?
    } else {
        batch.clone()
    };
    let mut writer = ArrowWriter::try_new(Vec::new(), physical.schema(), None)?;
    writer.write(&physical)?;
    let path = Path::from("data.parquet");
    let store = Arc::new(InMemory::new());
    store.put(&path, writer.into_inner()?.into()).await?;
    let provider = ScandalTableProvider::try_from_object_store(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        store,
        vec![path],
        ScandalTableConfig::default().with_arrow_schema(batch.schema()),
    )
    .await?;
    Ok(provider.scan(&ctx.state(), None, &[], None).await?)
}

fn aggregate(
    input: Plan,
    schema: &SchemaRef,
    mode: AggregateMode,
    aggs: Vec<Arc<AggregateFunctionExpr>>,
) -> TestResult<Plan> {
    let filters = vec![None; aggs.len()];
    Ok(Arc::new(AggregateExec::try_new(
        mode,
        PhysicalGroupBy::new_single(vec![]),
        aggs,
        filters,
        input,
        Arc::clone(schema),
    )?))
}

#[tokio::test]
async fn duplicate_empty_grouping_sets_keep_their_grouping_ids() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let input = scan(&ctx, false).await?;
    let schema = input.schema();
    let count = AggregateExprBuilder::new(count_udaf(), vec![col("id", &schema)?])
        .schema(Arc::clone(&schema))
        .alias("n")
        .build()?;
    let plan = AggregateExec::try_new(
        AggregateMode::Single,
        PhysicalGroupBy::new(vec![], vec![], vec![vec![], vec![]], true),
        vec![Arc::new(count)],
        vec![None],
        input,
        schema,
    )?;
    let optimized =
        AggregatePushdownRule::new().optimize(Arc::new(plan), &ConfigOptions::default())?;
    assert!(optimized.is::<AggregateExec>());
    let rows = collect(optimized, ctx.task_ctx()).await?;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    Ok(())
}

#[tokio::test]
async fn fetch_limits_rows_before_aggregation_and_states_before_final() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let input = scan(&ctx, false).await?;
    let schema = input.schema();
    let limited =
        |plan: Plan| -> Plan { Arc::new(CoalescePartitionsExec::new(plan).with_fetch(Some(1))) };
    let rule = AggregatePushdownRule::new();
    let config = ConfigOptions::default();
    for distinct in [false, true] {
        let aggs = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("id", &schema)?])
                .schema(Arc::clone(&schema))
                .with_distinct(distinct)
                .alias("n")
                .build()?,
        )];
        let single = aggregate(
            limited(Arc::clone(&input)),
            &schema,
            AggregateMode::Single,
            aggs.clone(),
        )?;
        let optimized = rule.optimize(single, &config)?;
        assert!(optimized.is::<AggregateExec>());
        let rows = collect(optimized, ctx.task_ctx()).await?;
        assert_eq!(rows[0].column(0).as_primitive::<Int64Type>().value(0), 1);

        let partial = aggregate(
            Arc::clone(&input),
            &schema,
            AggregateMode::Partial,
            aggs.clone(),
        )?;
        // Scalar partials preserve cardinality even without a known consumer.
        let pushed = rule.optimize(Arc::clone(&partial), &config)?;
        assert_eq!(pushed.is::<ScandalAggExec>(), !distinct);
        let final_plan = aggregate(limited(partial), &schema, AggregateMode::Final, aggs)?;
        let optimized = rule.optimize(final_plan, &config)?;
        assert!(optimized.is::<AggregateExec>());
        let coalesce = optimized.children()[0];
        assert_eq!(coalesce.fetch(), Some(1));
        assert!(coalesce.children()[0].is::<AggregateExec>());
    }
    Ok(())
}

#[tokio::test]
async fn distinct_streams_only_into_an_uninterrupted_final_merge() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    // More keys than a single streamed state can hold. A limit of one is
    // harmless on a native partial but truncates a stream of partials.
    let ids = Int64Array::from_iter_values(0..20_000);
    let batch = RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef)])?;
    let input = scan_batch(&ctx, batch, false).await?;
    let schema = input.schema();
    let aggs = vec![Arc::new(
        AggregateExprBuilder::new(count_udaf(), vec![col("id", &schema)?])
            .schema(Arc::clone(&schema))
            .with_distinct(true)
            .alias("n")
            .build()?,
    )];
    let partial = aggregate(input, &schema, AggregateMode::Partial, aggs.clone())?;
    let rule = AggregatePushdownRule::new();
    let config = ConfigOptions::default();
    let standalone = rule.optimize(Arc::clone(&partial), &config)?;
    assert!(standalone.is::<AggregateExec>());
    let rows = collect(standalone, ctx.task_ctx()).await?;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);

    let local: Plan = Arc::new(LocalLimitExec::new(Arc::clone(&partial), 1));
    let global: Plan = Arc::new(GlobalLimitExec::new(Arc::clone(&partial), 0, Some(1)));
    let coalesced: Plan = Arc::new(CoalescePartitionsExec::new(partial));
    for (child, streamed) in [(local, false), (global, false), (coalesced, true)] {
        let plan = aggregate(child, &schema, AggregateMode::Final, aggs.clone())?;
        let optimized = rule.optimize(plan, &config)?;
        assert!(optimized.is::<AggregateExec>());
        let inner = optimized.children()[0].children()[0];
        assert_eq!(inner.is::<ScandalAggExec>(), streamed);
        let rows = collect(optimized, ctx.task_ctx()).await?;
        assert_eq!(
            rows[0].column(0).as_primitive::<Int64Type>().value(0),
            20_000
        );
    }
    Ok(())
}

#[tokio::test]
async fn streamed_states_bind_each_measure_to_the_table() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let input = scan(&ctx, true).await?;
    let schema = input.schema();
    let measure = |fun, name: &str, distinct, alias: &str| -> TestResult<_> {
        Ok(Arc::new(
            AggregateExprBuilder::new(fun, vec![col(name, &schema)?])
                .schema(Arc::clone(&schema))
                .with_distinct(distinct)
                .alias(alias)
                .build()?,
        ))
    };
    let id = measure(count_udaf(), "id", true, "ids")?;
    let rule = AggregatePushdownRule::new();
    for (measure, expected) in [
        (measure(count_udaf(), "a", true, "distinct_a")?, 1),
        (measure(count_udaf(), "a", false, "count_a")?, 2),
        (measure(min_udaf(), "a", false, "min_a")?, 8),
        (measure(max_udaf(), "a", false, "max_a")?, 8),
        (measure(sum_udaf(), "a", false, "sum_a")?, 16),
    ] {
        let single = aggregate(
            Arc::clone(&input),
            &schema,
            AggregateMode::Single,
            vec![Arc::clone(&id), measure],
        )?;
        let optimized = rule.optimize(single, &ConfigOptions::default())?;
        assert!(optimized.children()[0].is::<ScandalAggExec>());
        let rows = collect(optimized, ctx.task_ctx()).await?;
        assert_eq!(rows[0].column(0).as_primitive::<Int64Type>().value(0), 3);
        assert_eq!(
            rows[0].column(1).as_primitive::<Int64Type>().value(0),
            expected
        );
    }
    Ok(())
}

#[tokio::test]
async fn same_named_udaf_keeps_its_own_accumulator() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let input = scan(&ctx, false).await?;
    let schema = input.schema();
    // This function accepts the same input and state as built-in SUM but
    // computes MAX. Both groups have maximum 3 and a different sum.
    let custom = create_udaf(
        "sum",
        vec![DataType::Int64],
        Arc::new(DataType::Int64),
        Volatility::Immutable,
        Arc::new(|args| max_udaf().accumulator(args)),
        Arc::new(vec![DataType::Int64]),
    );
    let measure = Arc::new(
        AggregateExprBuilder::new(Arc::new(custom), vec![col("id", &schema)?])
            .schema(Arc::clone(&schema))
            .alias("result")
            .build()?,
    );
    for grouped in [false, true] {
        let keys = if grouped {
            vec![(col("a", &schema)?, "a".to_owned())]
        } else {
            vec![]
        };
        let plan = AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(keys),
            vec![Arc::clone(&measure)],
            vec![None],
            Arc::clone(&input),
            Arc::clone(&schema),
        )?;
        let optimized =
            AggregatePushdownRule::new().optimize(Arc::new(plan), &ConfigOptions::default())?;
        let rows = collect(optimized, ctx.task_ctx()).await?;
        let values: Vec<_> = rows
            .iter()
            .flat_map(|batch| {
                batch
                    .column(usize::from(grouped))
                    .as_primitive::<Int64Type>()
                    .iter()
            })
            .collect();
        assert_eq!(values, vec![Some(3); if grouped { 2 } else { 1 }]);
    }
    Ok(())
}

#[tokio::test]
async fn self_originated_agg_dynamic_filter_is_stripped_while_external_is_kept() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let input = scan(&ctx, false).await?;
    let schema = input.schema();
    let aggs = vec![
        Arc::new(
            AggregateExprBuilder::new(min_udaf(), vec![col("id", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("min_id")
                .build()?,
        ),
        Arc::new(
            AggregateExprBuilder::new(max_udaf(), vec![col("id", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("max_id")
                .build()?,
        ),
    ];
    let config = ConfigOptions::default();
    let rule = AggregatePushdownRule::new();

    // 1. Self-originated dynamic filter from AggregateExec(Partial) is stripped
    // and lowered into ScandalAggExec.
    let partial_template = aggregate(
        Arc::clone(&input),
        &schema,
        AggregateMode::Partial,
        aggs.clone(),
    )?;
    let self_filters = partial_template.dynamic_expressions_produced();
    assert!(
        !self_filters.is_empty(),
        "DataFusion AggregateExec(Partial) should produce a dynamic filter for min/max"
    );
    let scandal_with_self = input
        .handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            ChildPushdownResult {
                parent_filters: self_filters
                    .iter()
                    .map(|f| {
                        datafusion::physical_plan::filter_pushdown::ChildFilterPushdownResult {
                            filter: Arc::clone(f),
                            child_results: vec![],
                        }
                    })
                    .collect(),
                self_filters: vec![],
            },
            &config,
        )?
        .updated_node
        .unwrap_or_else(|| Arc::clone(&input));
    let partial_with_self = partial_template.replace_children(
        vec![scandal_with_self],
        datafusion::physical_plan::execution_plan::ReplaceChildrenOptions::new(
            datafusion::physical_plan::execution_plan::ChildrenPropertiesMode::Recompute,
        ),
    )?;
    let optimized_self = rule.optimize(partial_with_self, &config)?;
    assert!(
        optimized_self.is::<ScandalAggExec>(),
        "self-originated dynamic filter should be stripped, got {}",
        optimized_self.name()
    );

    // 2. External dynamic filter (e.g. from HashJoinExec) is NOT stripped.
    let ext_filter: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
        DynamicFilterPhysicalExpr::new(vec![col("id", &schema)?], lit(true)),
    );
    let scandal_with_ext = input
        .handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            ChildPushdownResult {
                parent_filters: vec![
                    datafusion::physical_plan::filter_pushdown::ChildFilterPushdownResult {
                        filter: ext_filter,
                        child_results: vec![],
                    },
                ],
                self_filters: vec![],
            },
            &config,
        )?
        .updated_node
        .unwrap_or_else(|| Arc::clone(&input));
    let partial_with_ext = aggregate(scandal_with_ext, &schema, AggregateMode::Partial, aggs)?;
    let optimized_ext = rule.optimize(partial_with_ext, &config)?;
    assert!(
        optimized_ext.is::<AggregateExec>(),
        "external dynamic filter must block AggregatePushdownRule, got {}",
        optimized_ext.name()
    );
    Ok(())
}

#[tokio::test]
async fn multikey_integer_group_by_pushes_down_and_string_int_stays_native() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let batch = RecordBatch::try_from_iter([
        (
            "k1",
            Arc::new(Int64Array::from(vec![
                Some(1),
                Some(1),
                Some(2),
                None,
                Some(1),
                Some(2),
            ])) as ArrayRef,
        ),
        (
            "k2",
            Arc::new(Int64Array::from(vec![
                Some(10),
                Some(10),
                Some(20),
                Some(10),
                None,
                Some(20),
            ])),
        ),
        (
            "s",
            Arc::new(StringArray::from(vec!["a", "a", "b", "c", "a", "b"])),
        ),
        (
            "v",
            Arc::new(Int64Array::from(vec![
                Some(5),
                Some(7),
                Some(3),
                Some(9),
                Some(2),
                None,
            ])),
        ),
    ])?;
    let input = scan_batch(&ctx, batch, false).await?;
    let schema = input.schema();
    let rule = AggregatePushdownRule::new();
    let config = ConfigOptions::default();

    // 1. Multi-key integer GROUP BY (k1, k2) -> pushed down to ScandalGroupByExec with exact parity.
    let gby_int = PhysicalGroupBy::new_single(vec![
        (col("k1", &schema)?, "k1".to_string()),
        (col("k2", &schema)?, "k2".to_string()),
    ]);
    let aggs_int: Vec<Arc<AggregateFunctionExpr>> = vec![
        Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![lit(1_i64)])
                .schema(Arc::clone(&schema))
                .alias("cnt")
                .build()?,
        ),
        Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum_v")
                .build()?,
        ),
    ];
    let baseline = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        gby_int.clone(),
        aggs_int.clone(),
        vec![None; aggs_int.len()],
        Arc::clone(&input),
        Arc::clone(&schema),
    )?);
    let optimized = rule.optimize(Arc::clone(&baseline) as Plan, &config)?;
    let final_agg = optimized
        .downcast_ref::<AggregateExec>()
        .ok_or("expected Final AggregateExec wrapper")?;
    assert_eq!(*final_agg.mode(), AggregateMode::Final);
    assert!(
        final_agg.input().is::<ScandalGroupByExec>(),
        "expected ScandalGroupByExec beneath Final, got {}",
        final_agg.input().name()
    );
    let collect_rows = |plan: Plan| {
        let task = ctx.task_ctx();
        async move {
            let batches = collect(plan, task).await?;
            let mut rows = Vec::new();
            for b in batches {
                let k1 = b.column(0).as_primitive::<Int64Type>();
                let k2 = b.column(1).as_primitive::<Int64Type>();
                let cnt = b.column(2).as_primitive::<Int64Type>();
                let sum = b.column(3).as_primitive::<Int64Type>();
                for i in 0..b.num_rows() {
                    rows.push((
                        (!k1.is_null(i)).then(|| k1.value(i)),
                        (!k2.is_null(i)).then(|| k2.value(i)),
                        cnt.value(i),
                        (!sum.is_null(i)).then(|| sum.value(i)),
                    ));
                }
            }
            rows.sort();
            Ok::<_, Box<dyn Error>>(rows)
        }
    };
    assert_eq!(
        collect_rows(optimized).await?,
        collect_rows(baseline).await?
    );

    // 2. Multi-key string+int GROUP BY (s, k1) -> stays on native DataFusion AggregateExec.
    let gby_str_int = PhysicalGroupBy::new_single(vec![
        (col("s", &schema)?, "s".to_string()),
        (col("k1", &schema)?, "k1".to_string()),
    ]);
    let str_plan = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        gby_str_int,
        aggs_int,
        vec![None; 2],
        input,
        schema,
    )?);
    let str_optimized = rule.optimize(str_plan, &config)?;
    assert!(
        str_optimized.is::<AggregateExec>() && str_optimized.children()[0].is::<ScandalExec>(),
        "string+int multi-key GROUP BY should stay on native DataFusion AggregateExec"
    );
    Ok(())
}

#[tokio::test]
async fn ordered_grouped_aggregate_is_not_rewritten_to_unordered_scan() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let batch = RecordBatch::try_from_iter([
        (
            "k1",
            Arc::new(Int64Array::from(vec![1, 1, 2, 2, 3])) as ArrayRef,
        ),
        ("k2", Arc::new(Int64Array::from(vec![10, 20, 10, 10, 30]))),
    ])?;
    let props = WriterProperties::builder()
        .set_sorting_columns(Some(vec![SortingColumn {
            column_idx: 0,
            descending: false,
            nulls_first: false,
        }]))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))?;
    writer.write(&batch)?;
    let path = Path::from("sorted.parquet");
    let store = Arc::new(InMemory::new());
    store.put(&path, writer.into_inner()?.into()).await?;
    let provider = ScandalTableProvider::try_from_object_store(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        store,
        vec![path],
        ScandalTableConfig::default().with_arrow_schema(batch.schema()),
    )
    .await?;
    let input = provider.scan(&ctx.state(), None, &[], None).await?;
    let schema = input.schema();
    let gby = PhysicalGroupBy::new_single(vec![
        (col("k1", &schema)?, "k1".to_string()),
        (col("k2", &schema)?, "k2".to_string()),
    ]);
    let cnt = Arc::new(
        AggregateExprBuilder::new(count_udaf(), vec![lit(1_i64)])
            .schema(Arc::clone(&schema))
            .alias("cnt")
            .build()?,
    );
    let agg = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        gby,
        vec![cnt],
        vec![None],
        input,
        schema,
    )?);
    assert!(
        agg.properties().output_ordering().is_some(),
        "precondition: AggregateExec over sorted scan should preserve output ordering"
    );
    let optimized = AggregatePushdownRule::new()
        .optimize(Arc::clone(&agg) as Plan, &ConfigOptions::default())?;
    assert!(
        optimized.is::<AggregateExec>() && optimized.properties().output_ordering().is_some(),
        "ordered AggregateExec must not be rewritten to unordered ScandalGroupByExec"
    );
    let batches = collect(optimized, ctx.task_ctx()).await?;
    let k1s: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Int64Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert!(
        k1s.windows(2).all(|w| w[0] <= w[1]),
        "expected k1 ASC order, got {k1s:?}"
    );
    Ok(())
}

#[tokio::test]
async fn multikey_partial_date32_distinct_two_partitions() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    let batch = RecordBatch::try_from_iter([
        (
            "d",
            Arc::new(Date32Array::from(vec![
                Some(19_000),
                Some(19_000),
                Some(19_001),
                None,
                Some(19_000),
            ])) as ArrayRef,
        ),
        (
            "k",
            Arc::new(Int64Array::from(vec![
                Some(1),
                Some(1),
                Some(2),
                Some(1),
                None,
            ])),
        ),
    ])?;
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
    writer.write(&batch)?;
    let path = Path::from("dates.parquet");
    let store = Arc::new(InMemory::new());
    store.put(&path, writer.into_inner()?.into()).await?;
    let provider = ScandalTableProvider::try_from_object_store(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        store,
        vec![path],
        ScandalTableConfig::default().with_arrow_schema(batch.schema()),
    )
    .await?;
    let input = provider.scan(&ctx.state(), None, &[], None).await?;
    let schema = input.schema();
    let gby = PhysicalGroupBy::new_single(vec![
        (col("d", &schema)?, "d".to_string()),
        (col("k", &schema)?, "k".to_string()),
    ]);
    let partial = Arc::new(AggregateExec::try_new(
        AggregateMode::Partial,
        gby.clone(),
        vec![],
        vec![],
        input,
        Arc::clone(&schema),
    )?);
    let optimized = AggregatePushdownRule::new().optimize(partial, &ConfigOptions::default())?;
    assert!(
        optimized.is::<ScandalGroupByExec>(),
        "expected multi-key partial DISTINCT to push down to ScandalGroupByExec, got {}",
        optimized.name()
    );
    let final_gby = PhysicalGroupBy::new_single(vec![
        (col("d", &schema)?, "d".to_string()),
        (col("k", &schema)?, "k".to_string()),
    ]);
    let final_agg = Arc::new(AggregateExec::try_new(
        AggregateMode::Final,
        final_gby,
        vec![],
        vec![],
        Arc::new(CoalescePartitionsExec::new(optimized)),
        schema,
    )?);
    let batches = collect(final_agg, ctx.task_ctx()).await?;
    let mut rows = Vec::new();
    for b in batches {
        let d = b.column(0).as_primitive::<Date32Type>();
        let k = b.column(1).as_primitive::<Int64Type>();
        for i in 0..b.num_rows() {
            rows.push((
                (!d.is_null(i)).then(|| d.value(i)),
                (!k.is_null(i)).then(|| k.value(i)),
            ));
        }
    }
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (None, Some(1)),
            (Some(19_000), None),
            (Some(19_000), Some(1)),
            (Some(19_001), Some(2)),
        ]
    );
    Ok(())
}
