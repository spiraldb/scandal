use std::error::Error;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, lit};
use datafusion::physical_plan::filter_pushdown::{ChildPushdownResult, FilterPushdownPhase};
use datafusion::catalog::TableProvider;
use datafusion::common::config::ConfigOptions;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::{Volatility, create_udaf};
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::col;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use parquet::arrow::ArrowWriter;

use super::AggregatePushdownRule;
use crate::{ScandalAggExec, ScandalTableConfig, ScandalTableProvider};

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
async fn self_originated_agg_dynamic_filter_is_stripped_while_external_is_kept() -> TestResult<()>
{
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
    let partial_with_ext = aggregate(
        scandal_with_ext,
        &schema,
        AggregateMode::Partial,
        aggs,
    )?;
    let optimized_ext = rule.optimize(partial_with_ext, &config)?;
    assert!(
        optimized_ext.is::<AggregateExec>(),
        "external dynamic filter must block AggregatePushdownRule, got {}",
        optimized_ext.name()
    );
    Ok(())
}
