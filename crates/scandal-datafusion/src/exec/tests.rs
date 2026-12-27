use std::any::Any;
use std::sync::Arc;

use crate::expr::PushedPredicate;
use arrow_array::{ArrayRef, Date32Array, Decimal128Array, Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SortOptions};
use datafusion::catalog::TableProvider as _;
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::{Operator, Volatility, create_udf};
use datafusion::physical_expr::expressions::{
    BinaryExpr, DynamicFilterPhysicalExpr, col as physical_col, lit as physical_lit,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_coop::EnsureCooperative;
use datafusion::physical_plan::aggregates::AggregateMode;
use datafusion::physical_plan::execution_plan::SchedulingType;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, PushedDown,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scandal::io::CoalesceConfig;
use scandal::kernel::ObjectLatencyProfile;
use scandal::plan::FieldOrdinal;
use scandal_tokio::ScanRuntimeBuilder;
use vortex::functions::expr::is_null;
use vortex_expr::{get_item, root};
use vortex_session::{SessionExt, SessionVar};

use super::ScandalExec;
use crate::{ScandalAggExpr, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider};

#[tokio::test]
async fn scan_cardinality_uses_input_columns_and_leaves_residuals_to_datafusion()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("payload", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("day", DataType::Date32, false),
        Field::new("amount", DataType::Decimal128(12, 2), false),
        Field::new("maybe", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![9_i64; 1000])),
            Arc::new(Int64Array::from_iter_values(0_i64..1000)),
            Arc::new(Date32Array::from_iter_values(-500..500)),
            Arc::new(Decimal128Array::from_iter_values(-500..500).with_precision_and_scale(12, 2)?),
            Arc::new(Int64Array::from_iter(
                (0..1000).map(|i| (i >= 10).then_some(i)),
            )),
        ],
    )?;
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    let store = Arc::new(InMemory::new());
    let entry = ScandalObjectEntry::with_size("keys.parquet", u64::try_from(bytes.len())?);
    store.put(entry.path(), bytes.into()).await?;
    let provider = ScandalTableProvider::try_from_object_store(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        store,
        [entry],
        ScandalTableConfig::new(),
    )
    .await?;
    let ctx = SessionContext::new();
    // Without the `vortex` converter feature, IS NULL stays residual above the
    // scan (1000 rows); with `vortex`, IS NULL pushes natively (10 rows).
    let residual = provider
        .scan(&ctx.state(), Some(&[0]), &[col("maybe").is_null()], None)
        .await?;
    let expected_rows = if cfg!(feature = "vortex") { 10 } else { 1000 };
    assert_eq!(
        residual
            .statistics_from_inputs(&[], &StatisticsArgs::new())?
            .num_rows,
        Precision::Inexact(expected_rows)
    );
    let plain = provider.scan(&ctx.state(), None, &[], None).await?;
    let scan = (plain.as_ref() as &dyn Any)
        .downcast_ref::<ScandalExec>()
        .ok_or("expected scan")?;
    let pushed = scan.clone_with_table_filters(
        vec![PushedPredicate::new(
            is_null(get_item("maybe", root())),
            vec![FieldOrdinal(4)],
        )],
        vec![],
    );
    assert_eq!(
        pushed
            .statistics_from_inputs(&[], &StatisticsArgs::new())?
            .num_rows,
        Precision::Inexact(10)
    );
    let batches = collect(Arc::new(pushed), ctx.task_ctx()).await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);

    let low = col("k").gt_eq(lit(3_i64));
    let high = col("k").lt(lit(13_i64));
    for filters in [
        vec![low.clone(), high.clone()],
        vec![low.and(high)],
        vec![col("day").lt(lit(ScalarValue::Date32(Some(-490))))],
        vec![col("amount").gt_eq(lit(ScalarValue::Decimal128(Some(490), 12, 2)))],
        vec![col("maybe").lt(lit(20_i64))],
        vec![col("k").lt(lit(5_i64)).or(col("k").gt_eq(lit(995_i64)))],
    ] {
        let plan = provider
            .scan(&ctx.state(), Some(&[0]), &filters, None)
            .await?;
        let stats = plan.statistics_from_inputs(&[], &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Inexact(10), "{filters:?}");
        assert_eq!(stats.total_byte_size, Precision::Inexact(80));
        let scan = (plan.as_ref() as &dyn Any)
            .downcast_ref::<ScandalExec>()
            .ok_or("expected scan")?;
        let residuals = scan
            .pushed_predicates()
            .iter()
            .cloned()
            .map(PushedPredicate::with_residual)
            .collect();
        let residual = scan.clone_with_table_filters(residuals, vec![]);
        assert!(residual.has_inexact_pushed_filter());
        assert_eq!(
            residual
                .statistics_from_inputs(&[], &StatisticsArgs::new())?
                .num_rows,
            Precision::Inexact(1000)
        );
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
    }
    Ok(())
}

#[tokio::test]
async fn static_and_live_filters_share_the_lazy_directory_budget()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))],
    )?;
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), None)?;
    writer.write(&batch)?;
    writer.close()?;
    let size = u64::try_from(bytes.len())?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let entries = [
        ScandalObjectEntry::with_size("a.parquet", size),
        ScandalObjectEntry::with_size("b.parquet", size),
    ];
    let config = ScandalTableConfig::new()
        .with_exact_lazy_schema(true)
        .with_lazy_footer_concurrency(1);
    let provider = ScandalTableProvider::try_from_lazy_files(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        schema,
        Arc::clone(&store),
        entries.clone(),
        config.clone(),
    )?;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    let plan = provider
        .scan(&ctx.state(), None, &[col("id").gt(lit(1_i64))], None)
        .await?;
    let exec = (plan.as_ref() as &dyn Any)
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScandalExec")?;

    let id = physical_col("id", exec.table_schema())?;
    let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::clone(&id)],
        Arc::new(BinaryExpr::new(
            Arc::clone(&id),
            Operator::Lt,
            physical_lit(4_i64),
        )),
    ));
    let live = Arc::new(exec.clone_with_table_filters(
        exec.pushed_predicates().to_vec(),
        vec![Arc::clone(&dynamic) as Arc<dyn PhysicalExpr>],
    ));

    // The initial cooperative yield binds the run before any footer GET.
    let mut streams = Vec::new();
    for source in [exec, live.as_ref()] {
        let mut first = source.execute(0, ctx.task_ctx())?;
        assert!(futures::poll!(first.next()).is_pending());
        let run = source.streams.execution.current().ok_or("missing scan")?;
        let scan = run.state.scan();
        assert!(Arc::ptr_eq(scan.plan(), source.table().plan()));
        assert_eq!(source.output_partitions, 2);
        assert_eq!(scan.options().max_expansion_permits_per_scan, 1);
        assert_eq!(scan.options().target_pending_expansions_per_worker, 1);
        streams.push(futures::stream::select(
            first,
            source.execute(1, ctx.task_ctx())?,
        ));
    }
    dynamic.update(Arc::new(BinaryExpr::new(
        id,
        Operator::Lt,
        physical_lit(3_i64),
    )))?;
    for entry in &entries {
        store.put(entry.path(), bytes.clone().into()).await?;
    }
    let mut streams = streams.into_iter();
    let batches = streams
        .next()
        .ok_or("missing static scan")?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    let batches = streams
        .next()
        .ok_or("missing dynamic scan")?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    for batch in batches {
        assert_eq!(
            batch.column(0).as_ref(),
            &Int64Array::from(vec![2_i64; batch.num_rows()])
        );
    }

    let wrong = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let provider = ScandalTableProvider::try_from_lazy_files(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        wrong,
        store,
        entries,
        config,
    )?;
    let plan = provider.scan(&ctx.state(), None, &[], None).await?;
    let exec = (plan.as_ref() as &dyn Any)
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScandalExec")?;
    let ranked = exec.clone_with_zone_sort_order(FieldOrdinal(0), SortOptions::default());
    assert!(ranked.zone_sort_order().is_some());
    // An unavailable region could hold the winner. Even a best-first scan
    // must report the failure instead of returning a successful subset.
    for input in [plan, Arc::new(ranked)] {
        let Err(err) = collect(input, ctx.task_ctx()).await else {
            return Err("expected a lazy file type mismatch".into());
        };
        assert!(
            err.to_string()
                .contains("does not match the directory's type")
        );
    }
    Ok(())
}

#[tokio::test]
async fn lazy_reductions_keep_dynamic_and_static_filters_in_partial_zones()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))],
    )?;
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), None)?;
    writer.write(&batch)?;
    writer.close()?;
    let size = u64::try_from(bytes.len())?;
    let store = Arc::new(InMemory::new());
    let entries = [
        ScandalObjectEntry::with_size("a.parquet", size),
        ScandalObjectEntry::with_size("b.parquet", size),
    ];
    for entry in &entries {
        store.put(entry.path(), bytes.clone().into()).await?;
    }
    let provider = ScandalTableProvider::try_from_lazy_files(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        Arc::clone(&schema),
        store,
        entries,
        ScandalTableConfig::new()
            .with_exact_lazy_schema(true)
            .with_lazy_footer_concurrency(1),
    )?;
    let ctx = SessionContext::new();
    let plan = provider
        .scan(&ctx.state(), None, &[col("id").gt(lit(1_i64))], None)
        .await?;
    let exec = (plan.as_ref() as &dyn Any)
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScandalExec")?;

    // Neither predicate alone can exclude the zone. COUNT(*) must evaluate
    // both predicates even though it has no aggregate input columns.
    let id = physical_col("id", &schema)?;
    let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::clone(&id)],
        Arc::new(BinaryExpr::new(id, Operator::Lt, physical_lit(3_i64))),
    ));
    let source = exec.clone_with_table_filters(exec.pushed_predicates().to_vec(), vec![dynamic]);
    let aggregate = source.with_aggregate(
        AggregateMode::Single,
        vec![ScandalAggExpr::CountStar],
        Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            false,
        )])),
        1,
    );
    let batches = collect(Arc::new(aggregate), ctx.task_ctx()).await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0].column(0).as_ref(),
        &Int64Array::from(vec![2_i64])
    );

    let grouped = source.with_group_by(
        vec![get_item("id", root())],
        vec![Some(FieldOrdinal(0))],
        Arc::from([FieldOrdinal(0)]),
        vec![ScandalAggExpr::CountStar],
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("count", DataType::Int64, false),
        ])),
        2,
    );
    let batches = collect(Arc::new(grouped), ctx.task_ctx()).await?;
    let mut total = 0_i64;
    for batch in batches {
        assert_eq!(
            batch.column(0).as_ref(),
            &Int64Array::from(vec![2_i64; batch.num_rows()])
        );
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected counts")?;
        total += counts.values().iter().sum::<i64>();
    }
    assert_eq!(total, 2);
    Ok(())
}

#[tokio::test]
async fn metadata_aggregate_merges_partials_across_physical_types()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let paths = [
        dir.path().join("wide.parquet"),
        dir.path().join("narrow.parquet"),
    ];
    let values: [ArrayRef; 2] = [
        Arc::new(Int64Array::from(vec![9_i64, 7])),
        Arc::new(Int32Array::from(vec![3_i32, -4])),
    ];
    for (path, column) in paths.iter().zip(values) {
        let batch = RecordBatch::try_from_iter([("id", column)])?;
        let mut writer = ArrowWriter::try_new(std::fs::File::create(path)?, batch.schema(), None)?;
        writer.write(&batch)?;
        writer.close()?;
    }
    let provider = ScandalTableProvider::try_from_local_paths(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        paths,
        ScandalTableConfig::new().with_cache_metadata(false),
    )
    .await?;
    let ctx = SessionContext::new();
    let plan = provider.scan(&ctx.state(), None, &[], None).await?;
    let exec = (plan.as_ref() as &dyn Any)
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScandalExec")?;
    let aggregate = exec
        .clone_with_table_filters(vec![], vec![])
        .with_aggregate(
            AggregateMode::Single,
            vec![ScandalAggExpr::Min {
                col: FieldOrdinal(0),
                data_type: DataType::Int64,
            }],
            Arc::new(Schema::new(vec![Field::new("min", DataType::Int64, true)])),
            1,
        );
    let batches = collect(Arc::new(aggregate), ctx.task_ctx()).await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0].column(0).as_ref(),
        &Int64Array::from(vec![-4_i64])
    );
    Ok(())
}

#[tokio::test]
async fn coalescing_gap_does_not_replan_the_scan() -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))],
    )?;
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let entry = ScandalObjectEntry::with_size("same.parquet", bytes.len() as u64);
    store.put(entry.path(), bytes.into()).await?;
    let ctx = SessionContext::new();
    let mut observations = Vec::new();
    for distance in [255 * 1024, 256 * 1024] {
        let provider = ScandalTableProvider::try_from_object_store(
            Arc::new(scandal_parquet::ParquetFormat::new(
                scandal_parquet::ParquetSession::new(),
            )),
            Arc::clone(&store),
            [entry.clone()],
            ScandalTableConfig::new()
                .with_coalesce(CoalesceConfig::new(distance, 16 * 1024 * 1024)),
        )
        .await?;
        let plan = provider.scan(&ctx.state(), None, &[], None).await?;
        let exec = (plan.as_ref() as &dyn Any)
            .downcast_ref::<ScandalExec>()
            .ok_or("expected ScandalExec")?;
        let opened = exec.open_plan_with_zone_cols(&[])?;
        // Reusable metadata binds only the files the scan expands.
        assert_eq!(opened.io.scheduler().object_rtt_ns_hint(), 0);
        let parts = opened.expanded_parts().await?;
        assert_eq!(
            opened.io.scheduler().object_rtt_ns_hint(),
            ObjectLatencyProfile::object_store().rtt_ns,
        );
        let state = exec.init_columns_state(&ctx.task_ctx())?;
        observations.push((
            parts.len(),
            state.scan().options().max_expansion_permits_per_scan,
        ));
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    }
    assert_eq!(observations[0], observations[1]);
    Ok(())
}

async fn two_row_scan() -> Result<(SessionContext, ScandalExec), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![11_i64, 12]))],
    )?;
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), None)?;
    writer.write(&batch)?;
    writer.close()?;
    let store = Arc::new(InMemory::new());
    let entry = ScandalObjectEntry::with_size("late.parquet", u64::try_from(bytes.len())?);
    store.put(entry.path(), bytes.into()).await?;
    let provider = ScandalTableProvider::try_from_lazy_files(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        schema,
        store,
        [entry],
        ScandalTableConfig::new().with_exact_lazy_schema(true),
    )?;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let plan = provider.scan(&ctx.state(), None, &[], None).await?;
    let exec = (plan.as_ref() as &dyn Any)
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScandalExec")?
        .fresh_clone();
    drop(plan);
    drop(provider);
    Ok((ctx, exec))
}

#[tokio::test]
async fn standalone_segments_charge_the_task_but_shared_segments_keep_their_owner()
-> Result<(), Box<dyn std::error::Error>> {
    let (ctx, exec) = two_row_scan().await?;
    let unlimited = exec.init_columns_state(&ctx.task_ctx())?;
    assert!(unlimited.io.scheduler().budget().is_none());
    let env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(65536)))
        .build_arc()?;
    let task = TaskContext::default().with_runtime(env);
    let pool = task.memory_pool();
    let before = pool.reserved();
    let standalone = exec.init_columns_state(&task)?;
    let permit = standalone
        .io
        .scheduler()
        .budget()
        .and_then(|budget| budget.try_reserve_resident_bytes(4096))
        .ok_or("standalone reservation")?;
    assert_eq!(pool.reserved(), before + 4096);
    drop(permit);
    assert_eq!(pool.reserved(), before);
    let runtime = ScanRuntimeBuilder::new()
        .with_memory_budget_bytes(65536)
        .build();
    let shared = exec
        .with_runtime(Arc::clone(&runtime))
        .init_columns_state(&task)?;
    let _permit = shared
        .io
        .scheduler()
        .budget()
        .and_then(|budget| budget.try_reserve_resident_bytes(4096))
        .ok_or("runtime reservation")?;
    assert_eq!(pool.reserved(), before);
    Ok(())
}

#[tokio::test]
async fn output_size_preserves_duplicate_and_empty_projections()
-> Result<(), Box<dyn std::error::Error>> {
    let (_, exec) = two_row_scan().await?;
    let task = Arc::new(
        TaskContext::default().with_session_config(SessionConfig::new().with_batch_size(1)),
    );
    for projection in [vec![0, 0], vec![]] {
        let width = projection.len();
        let plan = exec.clone_with_projection_and_row_address(projection, false)?;
        let batches = collect(Arc::new(plan), Arc::clone(&task)).await?;
        assert_eq!(batches.len(), 2);
        for batch in batches {
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(batch.num_columns(), width);
            if width == 2 {
                assert_eq!(batch.column(0), batch.column(1));
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn parent_filter_pushdown_respects_fetch() -> Result<(), Box<dyn std::error::Error>> {
    let (ctx, exec) = two_row_scan().await?;
    let id = physical_col("id", exec.table_schema())?;
    let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::clone(&id),
        Operator::Gt,
        physical_lit(11_i64),
    ));
    let live: Arc<dyn PhysicalExpr> = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![id],
        Arc::clone(&predicate),
    ));

    for (phase, filter) in [
        (FilterPushdownPhase::Pre, predicate),
        (FilterPushdownPhase::Post, live),
    ] {
        for fetch in [Some(1), None] {
            let scan = exec.with_fetch(fetch).ok_or("expected fetch support")?;
            let result = scan.handle_child_pushdown_result(
                phase,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter: Arc::clone(&filter),
                        child_results: vec![],
                    }],
                    self_filters: vec![],
                },
                &ConfigOptions::default(),
            )?;
            // A dynamic filter must keep the residual even when the scan accepts it.
            let pushed = fetch.is_none() && matches!(phase, FilterPushdownPhase::Pre);
            assert!(matches!(
                result.filters.as_slice(),
                [PushedDown::Yes] | [PushedDown::No]
            ));
            assert_eq!(
                matches!(result.filters.as_slice(), [PushedDown::Yes]),
                pushed
            );
            assert_eq!(result.updated_node.is_some(), fetch.is_none());
            let input = result.updated_node.unwrap_or(scan);
            let plan: Arc<dyn ExecutionPlan> = if pushed {
                input
            } else {
                Arc::new(FilterExec::try_new(Arc::clone(&filter), input)?)
            };
            // FETCH 1 selects 11, which the parent rejects. Filtering first would return 12.
            let batches = collect(plan, ctx.task_ctx()).await?;
            let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
            assert_eq!(rows, usize::from(fetch.is_none()));
            for batch in batches {
                assert_eq!(
                    batch.column(0).as_ref(),
                    &Int64Array::from(vec![12_i64; batch.num_rows()])
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn late_runtime_binding_outlives_the_provider_and_resets_after_execution()
-> Result<(), Box<dyn std::error::Error>> {
    let (ctx, mut exec) = two_row_scan().await?;
    let runtimes = [
        ScanRuntimeBuilder::new().build(),
        ScanRuntimeBuilder::new().build(),
    ];
    for rt in &runtimes {
        let source = Arc::new(exec.with_runtime(Arc::clone(rt)));
        let output = collect(Arc::<ScandalExec>::clone(&source), ctx.task_ctx()).await?;
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert!(rt.pump().metrics().physical_gets > 0);
        assert_eq!(rt.io_router().registered_count(), 1);
        exec = Arc::try_unwrap(source).map_err(|_| "partition retained the execution")?;
    }
    assert_eq!(runtimes[0].io_router().registered_count(), 0);
    drop(exec);
    assert_eq!(runtimes[1].io_router().registered_count(), 0);
    Ok(())
}

#[tokio::test]
async fn static_and_dynamic_filter_pushdown_preserves_static_conjunct()
-> Result<(), Box<dyn std::error::Error>> {
    let (_ctx, exec) = two_row_scan().await?;
    let id = physical_col("id", exec.table_schema())?;
    let static_pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::clone(&id),
        Operator::Gt,
        physical_lit(0_i64),
    ));
    let dyn_pred: Arc<dyn PhysicalExpr> =
        Arc::new(DynamicFilterPhysicalExpr::new(vec![id], physical_lit(true)));
    let combined: Arc<dyn PhysicalExpr> =
        Arc::new(BinaryExpr::new(static_pred, Operator::And, dyn_pred));
    let child_result = ChildPushdownResult {
        parent_filters: vec![ChildFilterPushdownResult {
            filter: combined,
            child_results: vec![],
        }],
        self_filters: vec![],
    };
    let config = ConfigOptions::default();
    let prop =
        exec.handle_child_pushdown_result(FilterPushdownPhase::Post, child_result, &config)?;
    assert!(matches!(prop.filters.as_slice(), [PushedDown::No]));
    let updated = prop
        .updated_node
        .ok_or("expected updated node with static and dynamic filters")?;
    let updated_exec = (updated.as_ref() as &dyn Any)
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScandalExec")?;
    assert_eq!(updated_exec.pushed_predicates.len(), 1);
    assert_eq!(updated_exec.dynamic_filters.len(), 1);
    Ok(())
}

#[test]
fn default_scandal_session_reuses_cached_session_and_new_session_is_isolated() {
    #[derive(Debug)]
    struct Marker;
    impl SessionVar for Marker {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
    }

    let fresh = crate::new_scandal_session();
    fresh.get_or_insert_with(|| Marker);

    let s1 = crate::default_scandal_session();
    let s2 = crate::default_scandal_session();
    assert!(s1.get_opt::<Marker>().is_none());
    assert!(s2.get_opt::<Marker>().is_none());
    // Both clones share the same cached session registries.
    assert!(fresh.get_opt::<Marker>().is_some());
}

#[tokio::test]
async fn scandal_project_partial_filter_pushdown_keeps_pushable_sibling()
-> Result<(), Box<dyn std::error::Error>> {
    let (_ctx, exec) = two_row_scan().await?;
    let id = physical_col("id", exec.table_schema())?;
    let projected = ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::clone(&id), "k"),
            ProjectionExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::clone(&id),
                    Operator::Gt,
                    physical_lit(10_i64),
                )),
                "computed",
            ),
        ],
        Arc::new(exec),
    )?;
    let scandal_proj = ScandalExec::try_from_projection(&projected)?
        .ok_or("expected ScanEmit::Project for computed projection")?;
    let scandal_proj = scandal_proj
        .downcast_ref::<ScandalExec>()
        .ok_or("expected a scan")?;
    assert!(scandal_proj.is_project());
    assert_eq!(
        scandal_proj.properties().scheduling_type,
        SchedulingType::Cooperative
    );

    let out_schema = scandal_proj.schema();
    // Filter 0: pushable through alias `k -> id`.
    let pushable: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        physical_col("k", &out_schema)?,
        Operator::Gt,
        physical_lit(11_i64),
    ));
    // Filter 1: dynamic filter on `k` (pushable as advisory).
    let dyn_pushable: Arc<dyn PhysicalExpr> = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![physical_col("k", &out_schema)?],
        physical_lit(true),
    ));
    // Filter 2: volatile expression (`random() > 0.0` via custom volatile UDF)
    // is rejected by ProjectionExec::gather_filters_for_pushdown (PushedDown::No).
    let volatile_udf = create_udf(
        "test_volatile",
        vec![],
        DataType::Boolean,
        Volatility::Volatile,
        Arc::new(|_| unreachable!()),
    );
    let volatile_filter: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        "test_volatile",
        Arc::new(volatile_udf),
        vec![],
        Arc::new(Field::new("v", DataType::Boolean, false)),
        Arc::new(ConfigOptions::default()),
    ));
    let incoming = ChildPushdownResult {
        parent_filters: vec![
            ChildFilterPushdownResult {
                filter: volatile_filter,
                child_results: vec![],
            },
            ChildFilterPushdownResult {
                filter: pushable,
                child_results: vec![],
            },
            ChildFilterPushdownResult {
                filter: dyn_pushable,
                child_results: vec![],
            },
        ],
        self_filters: vec![],
    };
    let prop = scandal_proj.handle_child_pushdown_result(
        FilterPushdownPhase::Post,
        incoming,
        &ConfigOptions::default(),
    )?;
    assert!(
        matches!(
            prop.filters.as_slice(),
            [PushedDown::No, PushedDown::Yes, PushedDown::No]
        ),
        "expected [No, Yes, No], got {:?}",
        prop.filters
    );
    let updated = prop
        .updated_node
        .ok_or("expected updated node preserving pushable filters")?;
    let proj_node = (updated.as_ref() as &dyn Any)
        .downcast_ref::<ScandalExec>()
        .filter(|s| s.is_project())
        .ok_or("expected ScanEmit::Project updated in place")?;
    assert_eq!(proj_node.pushed_predicates().len(), 1);
    assert_eq!(proj_node.dynamic_filters().len(), 1);
    Ok(())
}

#[tokio::test]
async fn scandal_exec_populates_equivalence_constants_from_exact_predicates()
-> Result<(), Box<dyn std::error::Error>> {
    let (_ctx, exec) = two_row_scan().await?;
    let id = physical_col("id", exec.table_schema())?;
    let eq_pred: Arc<dyn PhysicalExpr> =
        Arc::new(BinaryExpr::new(id, Operator::Eq, physical_lit(11_i64)));
    let prop = exec.handle_child_pushdown_result(
        FilterPushdownPhase::Pre,
        ChildPushdownResult {
            parent_filters: vec![ChildFilterPushdownResult {
                filter: eq_pred,
                child_results: vec![],
            }],
            self_filters: vec![],
        },
        &ConfigOptions::default(),
    )?;
    let updated = prop.updated_node.ok_or("expected updated ScandalExec")?;
    let constants = updated.properties().eq_properties.constants();
    assert_eq!(constants.len(), 1);
    assert_eq!(
        constants[0].across_partitions,
        datafusion::physical_expr::AcrossPartitions::Uniform(Some(ScalarValue::Int64(Some(11))))
    );
    Ok(())
}

#[tokio::test]
async fn scandal_project_exec_supports_fetch_and_topk_zone_order()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::rules::TopKZoneOrderRule;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::sorts::sort::SortExec;

    let (ctx, exec) = two_row_scan().await?;
    let id = physical_col("id", exec.table_schema())?;
    let projected = ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::clone(&id), "k"),
            ProjectionExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::clone(&id),
                    Operator::Gt,
                    physical_lit(1_i64),
                )),
                "k_above_1",
            ),
        ],
        Arc::new(exec),
    )?;
    let scandal_proj = ScandalExec::try_from_projection(&projected)?
        .ok_or("expected ScanEmit::Project for comparison")?;

    // 1. `with_fetch` / `fetch` work in place on single-partition ScanEmit::Project.
    let limited = scandal_proj
        .with_fetch(Some(1))
        .ok_or("expected with_fetch on ScanEmit::Project")?;
    assert_eq!(limited.fetch(), Some(1));
    let batches = collect(limited, ctx.task_ctx()).await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);

    // 2. TopKZoneOrderRule attaches zone_sort_order directly onto ScanEmit::Project.
    let sort_schema = scandal_proj.schema();
    let ordering = LexOrdering::new([PhysicalSortExpr {
        expr: physical_col("k", &sort_schema)?,
        options: SortOptions {
            descending: true,
            nulls_first: false,
        },
    }])
    .ok_or("missing sort expr")?;
    let sort: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(
            ordering,
            Arc::clone(&scandal_proj) as Arc<dyn ExecutionPlan>,
        )
        .with_fetch(Some(1)),
    );
    let optimized = TopKZoneOrderRule::new().optimize(sort, &ConfigOptions::default())?;
    let hinted_proj = (optimized.children()[0].as_ref() as &dyn Any)
        .downcast_ref::<ScandalExec>()
        .filter(|s| s.is_project())
        .ok_or("expected ScanEmit::Project beneath SortExec")?;
    assert_eq!(
        hinted_proj.zone_sort_order(),
        Some((
            FieldOrdinal(0),
            SortOptions {
                descending: true,
                nulls_first: false,
            }
        ))
    );
    Ok(())
}

#[tokio::test]
async fn cooperative_scheduling_and_post_export_small_batch_coalescing()
-> Result<(), Box<dyn std::error::Error>> {
    // 10 row groups of 16 rows each, with a selective filter matching 2 rows per RG (20 total).
    // With batch_size = 16, post-export coalescing merges the 10 tiny 2-row batches
    // into 2 batches (16 + 4 rows) instead of emitting 10 tiny batches, while a LIMIT
    // scan bypasses coalescing for immediate delivery.
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(16))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(props))?;
    for rg in 0..10_i64 {
        let vals: Vec<i64> = (0..16)
            .map(|i| if i < 2 { rg * 100 + i } else { -1 })
            .collect();
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vals))])?;
        writer.write(&batch)?;
        writer.flush()?;
    }
    let dir = tempfile::TempDir::new()?;
    let path = dir.path().join("filtered_rgs.parquet");
    std::fs::write(&path, writer.into_inner()?)?;
    let provider = ScandalTableProvider::try_from_local_path(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        &path,
        ScandalTableConfig::default(),
    )
    .await?;

    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(1)
            .with_batch_size(16),
    );
    let plan = provider
        .scan(&ctx.state(), None, &[col("id").gt_eq(lit(0_i64))], None)
        .await?;
    assert_eq!(
        plan.properties().scheduling_type,
        SchedulingType::Cooperative
    );
    // EnsureCooperative must not wrap cooperative ScandalExec in CooperativeExec.
    let coop_checked =
        EnsureCooperative::new().optimize(Arc::clone(&plan), &ConfigOptions::default())?;
    assert_eq!(coop_checked.name(), "ScandalExec");

    let batches = collect(plan, ctx.task_ctx()).await?;
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 20);
    assert!(
        batches.len() <= 3,
        "expected post-export coalescing to merge 10 tiny 2-row batches into <=3, got {} batches",
        batches.len()
    );

    // With LIMIT, coalescing is bypassed for immediate low-latency delivery.
    let limited = provider
        .scan(&ctx.state(), None, &[col("id").gt_eq(lit(0_i64))], Some(5))
        .await?;
    let lim_batches = collect(limited, ctx.task_ctx()).await?;
    assert_eq!(
        lim_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        5
    );

    // Under a tight finite GreedyMemoryPool, external BatchCoalescer is disabled
    // so ScanWorker's live-pull/OOM contract holds without spurious OOM.
    let tight_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(4096)))
        .build_arc()?;
    let tight_task = Arc::new(
        TaskContext::default()
            .with_session_config(
                SessionConfig::new()
                    .with_target_partitions(1)
                    .with_batch_size(16),
            )
            .with_runtime(tight_env),
    );
    let budgeted_plan = provider
        .scan(&ctx.state(), None, &[col("id").gt_eq(lit(0_i64))], None)
        .await?;
    let budgeted_batches = collect(budgeted_plan, tight_task).await?;
    assert_eq!(
        budgeted_batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        20
    );
    Ok(())
}

#[test]
fn variable_width_schema_statistics_keeps_total_byte_size_absent_for_join_selection() {
    use super::Cardinality;
    use datafusion::common::stats::Precision;
    use rustc_hash::FxHashMap;

    use crate::provider::build_schema_statistics;

    // TPC-H Q12 shape: variable-width Utf8 projections leave `total_byte_size` `Precision::Absent`
    // (matching DataFusion's `ParquetSource`) so `JoinSelection` compares row counts rather than
    // pre-projection `FilterExec` byte-size estimates that include filter-only columns.
    let orders_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_orderpriority", DataType::Utf8, false),
    ]);
    let orders_stats = build_schema_statistics(
        &orders_schema,
        None,
        Cardinality::Exact(1_500_000),
        &FxHashMap::default(),
        false,
    );
    assert_eq!(orders_stats.num_rows, Precision::Exact(1_500_000));
    assert_eq!(orders_stats.total_byte_size, Precision::Absent);

    let lineitem_filtered_stats = build_schema_statistics(
        &Schema::new(vec![
            Field::new("l_orderkey", DataType::Int64, false),
            Field::new("l_shipdate", DataType::Date32, false),
            Field::new("l_commitdate", DataType::Date32, false),
            Field::new("l_receiptdate", DataType::Date32, false),
            Field::new("l_shipmode", DataType::Utf8, false),
        ]),
        None,
        Cardinality::Estimate(1_200_243),
        &FxHashMap::default(),
        false,
    );
    assert_eq!(
        lineitem_filtered_stats.num_rows,
        Precision::Inexact(1_200_243)
    );
    assert_eq!(lineitem_filtered_stats.total_byte_size, Precision::Absent);

    // Fixed-width schemas continue to report exact uncompressed byte sizes.
    let fixed_schema = Schema::new(vec![
        Field::new("k_order", DataType::Int64, false),
        Field::new("k_supp", DataType::Int64, false),
    ]);
    let fixed_stats = build_schema_statistics(
        &fixed_schema,
        None,
        Cardinality::Exact(80_000),
        &FxHashMap::default(),
        false,
    );
    assert_eq!(fixed_stats.total_byte_size, Precision::Exact(1_280_000));
}

mod partitions;
