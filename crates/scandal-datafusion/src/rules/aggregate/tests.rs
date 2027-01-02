use std::error::Error;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int16Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::common::config::ConfigOptions;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::min_max::max_udaf;
use datafusion::logical_expr::{Operator, Volatility, create_udaf};
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::{CastExpr, binary, col, lit};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::union::UnionExec;
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use parquet::arrow::ArrowWriter;
use scandal::scan::Wanted;

use super::{AggregatePushdownRule, AggregateSource};
use crate::ScandalTable;
use crate::exec::{ScanEmit, ScandalAggExpr, ScandalExec};

type Plan = Arc<dyn ExecutionPlan>;
type TestResult<T> = Result<T, Box<dyn Error>>;

async fn scan(ctx: &SessionContext) -> TestResult<Plan> {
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
    scan_batch(ctx, batch).await
}

async fn scan_batch(ctx: &SessionContext, batch: RecordBatch) -> TestResult<Plan> {
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
    writer.write(&batch)?;
    let path = Path::from("data.parquet");
    let store = Arc::new(InMemory::new());
    store.put(&path, writer.into_inner()?.into()).await?;
    let url = "test://table/data.parquet";
    ctx.register_object_store(ListingTableUrl::parse(url)?.get_url(), store);
    let provider = ScandalTable::open_in(&ctx.state(), [url], scandal_formats::defaults()).await?;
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
    let input = scan(&ctx).await?;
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
    let optimized = AggregatePushdownRule::<ScandalExec>::default()
        .optimize(Arc::new(plan), &ConfigOptions::default())?;
    assert!(optimized.is::<AggregateExec>());
    let rows = collect(optimized, ctx.task_ctx()).await?;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    Ok(())
}

#[tokio::test]
async fn distinct_streams_only_into_an_uninterrupted_final_merge() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    // A limit of one can truncate a stream of partial states.
    let ids = Int64Array::from_iter_values(0..20_000);
    let batch = RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef)])?;
    let input = scan_batch(&ctx, batch).await?;
    let schema = input.schema();
    let aggs = vec![Arc::new(
        AggregateExprBuilder::new(count_udaf(), vec![col("id", &schema)?])
            .schema(Arc::clone(&schema))
            .with_distinct(true)
            .alias("n")
            .build()?,
    )];
    let partial = || -> TestResult<Plan> {
        aggregate(
            Arc::clone(&input).reset_state()?,
            &schema,
            AggregateMode::Partial,
            aggs.clone(),
        )
    };
    let rule = AggregatePushdownRule::<ScandalExec>::default();
    let config = ConfigOptions::default();
    let standalone = rule.optimize(partial()?, &config)?;
    assert!(standalone.is::<AggregateExec>());
    let rows = collect(standalone, ctx.task_ctx()).await?;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);

    let local: Plan = Arc::new(LocalLimitExec::new(partial()?, 1));
    let global: Plan = Arc::new(GlobalLimitExec::new(partial()?, 0, Some(1)));
    let coalesced: Plan = Arc::new(CoalescePartitionsExec::new(partial()?));
    for (child, streamed) in [(local, false), (global, false), (coalesced, true)] {
        let plan = aggregate(child, &schema, AggregateMode::Final, aggs.clone())?;
        let optimized = rule.optimize(plan, &config)?;
        assert!(optimized.is::<AggregateExec>());
        let inner = optimized.children()[0].children()[0];
        assert_eq!(
            inner
                .downcast_ref::<ScandalExec>()
                .is_some_and(|scan| matches!(scan.emit(), ScanEmit::Aggregate(_))),
            streamed
        );
        let rows = collect(optimized, ctx.task_ctx()).await?;
        assert_eq!(
            rows[0].column(0).as_primitive::<Int64Type>().value(0),
            20_000
        );
    }
    Ok(())
}

#[tokio::test]
async fn same_named_udaf_keeps_its_own_accumulator() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let input = scan(&ctx).await?;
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
            Arc::clone(&input).reset_state()?,
            Arc::clone(&schema),
        )?;
        let optimized = AggregatePushdownRule::<ScandalExec>::default()
            .optimize(Arc::new(plan), &ConfigOptions::default())?;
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
async fn count_unwraps_infallible_widening_cast_only() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let batch = RecordBatch::try_from_iter([
        (
            "w",
            Arc::new(Int16Array::from(vec![Some(1), None, Some(-3), Some(4)])) as ArrayRef,
        ),
        (
            "big",
            Arc::new(Int64Array::from(vec![
                Some(1),
                Some(100_000),
                None,
                Some(2),
            ])),
        ),
    ])?;
    let input = scan_batch(&ctx, batch).await?;
    let schema = input.schema();
    let rule = AggregatePushdownRule::<ScandalExec>::default();
    let config = ConfigOptions::default();
    let safe_opts = arrow_cast::CastOptions {
        safe: true,
        ..Default::default()
    };

    // 1. Widening Int16 -> Int64 cast (CB-Q29 shape, safe or checked) unwraps to CountCol.
    let widen_checked: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
        Arc::new(CastExpr::new(col("w", &schema)?, DataType::Int64, None));
    let widen_safe: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(CastExpr::new(
        col("w", &schema)?,
        DataType::Int64,
        Some(safe_opts.clone()),
    ));
    let widen_aggs = vec![
        Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![widen_checked])
                .schema(Arc::clone(&schema))
                .alias("cnt_w_checked")
                .build()?,
        ),
        Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![widen_safe])
                .schema(Arc::clone(&schema))
                .alias("cnt_w_safe")
                .build()?,
        ),
    ];
    let baseline = aggregate(
        Arc::clone(&input).reset_state()?,
        &schema,
        AggregateMode::Single,
        widen_aggs,
    )?;
    let optimized = rule.optimize(Arc::clone(&baseline), &config)?;
    let agg_exec = optimized
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScanEmit::Aggregate")?;
    let ScanEmit::Aggregate(output) = agg_exec.emit() else {
        return Err("expected widening counts".into());
    };
    for agg in output.aggs() {
        assert!(
            matches!(agg, ScandalAggExpr::CountCol { .. }),
            "expected widening COUNT(CAST(Int16 AS Int64)) to lower to CountCol, got {agg:?}"
        );
    }
    let expected = collect(baseline, ctx.task_ctx()).await?;
    let actual = collect(optimized, ctx.task_ctx()).await?;
    assert_eq!(actual[0].column(0).as_primitive::<Int64Type>().value(0), 3);
    assert_eq!(actual[0].column(1).as_primitive::<Int64Type>().value(0), 3);
    assert_eq!(
        expected[0].column(0).as_primitive::<Int64Type>().value(0),
        3
    );

    // 2. Narrowing Int64 -> Int16 cast with safe=true turns overflowing 100_000 into NULL,
    //    so it must NOT unwrap to CountCol (result must be 2, not 3).
    let narrow_safe: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(CastExpr::new(
        col("big", &schema)?,
        DataType::Int16,
        Some(safe_opts),
    ));
    let narrow_base = aggregate(
        Arc::clone(&input).reset_state()?,
        &schema,
        AggregateMode::Single,
        vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![narrow_safe])
                .schema(Arc::clone(&schema))
                .alias("cnt_big_safe")
                .build()?,
        )],
    )?;
    let narrow_opt = rule.optimize(Arc::clone(&narrow_base), &config)?;
    assert!(
        !narrow_opt
            .downcast_ref::<ScandalExec>()
            .is_some_and(|scan| matches!(scan.emit(), ScanEmit::Aggregate(_))),
        "safe narrowing COUNT(CAST(Int64 AS Int16)) must not unwrap to CountCol"
    );
    let narrow_actual = collect(narrow_opt, ctx.task_ctx()).await?;
    assert_eq!(
        narrow_actual[0]
            .column(0)
            .as_primitive::<Int64Type>()
            .value(0),
        2
    );

    // 3. Checked narrowing Int64 -> Int16 cast must stay CountExpr (not unwrapped to CountCol).
    let narrow_checked: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
        Arc::new(CastExpr::new(col("big", &schema)?, DataType::Int16, None));
    let checked_base = aggregate(
        input,
        &schema,
        AggregateMode::Single,
        vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![narrow_checked])
                .schema(Arc::clone(&schema))
                .alias("cnt_big_checked")
                .build()?,
        )],
    )?;
    let checked_opt = rule.optimize(checked_base, &config)?;
    let checked_agg = checked_opt
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScanEmit::Aggregate for checked narrowing CountExpr")?;
    let ScanEmit::Aggregate(output) = checked_agg.emit() else {
        return Err("expected checked count".into());
    };
    assert!(
        matches!(output.aggs()[0], ScandalAggExpr::CountExpr { .. }),
        "checked narrowing COUNT(CAST) must stay CountExpr, got {:?}",
        output.aggs()
    );
    Ok(())
}

#[tokio::test]
async fn having_count_needs_every_contribution_to_the_group() -> TestResult<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let rule = AggregatePushdownRule::<ScandalExec>::default();
    for branches in [1, 2] {
        let input = scan(&ctx).await?;
        let schema = input.schema();
        let count = Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![lit(1i64)])
                .schema(Arc::clone(&schema))
                .alias("n")
                .build()?,
        );
        let grouped = |mode, input: Plan| -> TestResult<Plan> {
            Ok(Arc::new(AggregateExec::try_new(
                mode,
                PhysicalGroupBy::new_single(vec![(col("id", &input.schema())?, "id".into())]),
                vec![Arc::clone(&count)],
                vec![None],
                input,
                Arc::clone(&schema),
            )?))
        };
        let plan = if branches == 1 {
            grouped(AggregateMode::Single, input)?
        } else {
            let union = UnionExec::try_new(vec![
                grouped(AggregateMode::Partial, input)?,
                grouped(AggregateMode::Partial, scan(&ctx).await?)?,
            ])?;
            grouped(
                AggregateMode::Final,
                Arc::new(CoalescePartitionsExec::new(union)),
            )?
        };
        // Each scan has two rows for id=3. Only the union reaches four.
        let expected = 2i64 * branches;
        let predicate = binary(
            col("n", &plan.schema())?,
            Operator::GtEq,
            lit(expected),
            &plan.schema(),
        )?;
        let plan = Arc::new(FilterExecBuilder::new(predicate, plan).build()?);
        let plan = rule.optimize(plan, &ConfigOptions::default())?;
        let filter = plan.downcast_ref::<FilterExec>().unwrap();
        let merge = filter.input().downcast_ref::<AggregateExec>().unwrap();
        let leaves = if branches == 1 {
            vec![merge.input()]
        } else {
            merge.input().children()[0].children()
        };
        assert_eq!(i64::try_from(leaves.len()).unwrap(), branches);
        for leaf in leaves {
            let query = leaf.downcast_ref::<ScandalExec>().unwrap().query()?;
            assert_eq!(matches!(query.wanted, Wanted::Having(_)), branches == 1);
        }
        let rows = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let row = rows.iter().find(|batch| batch.num_rows() == 1).unwrap();
        assert_eq!(row.column(0).as_primitive::<Int64Type>().value(0), 3);
        assert_eq!(row.column(1).as_primitive::<Int64Type>().value(0), expected);
    }
    Ok(())
}
