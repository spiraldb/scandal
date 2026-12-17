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
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, DynamicFilterPhysicalExpr, col as physical_col, lit as physical_lit,
};
use datafusion::physical_plan::aggregates::AggregateMode;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, PushedDown,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use scandal::io::CoalesceConfig;
use scandal::kernel::ObjectLatencyProfile;
use scandal::plan::FieldOrdinal;
use scandal_tokio::ScanRuntimeBuilder;
use vortex::functions::expr::is_null;
use vortex_expr::{get_item, root};

use super::ScandalExec;
use crate::{
    ScandalAggExec, ScandalAggExpr, ScandalGroupByExec, ScandalObjectEntry, ScandalTableConfig,
    ScandalTableProvider,
};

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
    // The basic adapter retains IS NULL above the scan. A host with a native
    // converter can push it. Only the latter should cost the 10 matching rows.
    let residual = provider
        .scan(&ctx.state(), Some(&[0]), &[col("maybe").is_null()], None)
        .await?;
    assert_eq!(
        residual
            .statistics_from_inputs(&[], &StatisticsArgs::new())?
            .num_rows,
        Precision::Inexact(1000)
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
    let source =
        Arc::new(exec.clone_with_table_filters(exec.pushed_predicates().to_vec(), vec![dynamic]));
    let aggregate = ScandalAggExec::new(
        Arc::clone(&source),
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

    let grouped = ScandalGroupByExec::new(
        source,
        get_item("id", root()),
        Some(FieldOrdinal(0)),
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
    let aggregate = ScandalAggExec::new(
        Arc::new(exec.clone_with_table_filters(vec![], vec![])),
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
        let state = exec.init_shared_state(&ctx.task_ctx())?;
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
    let unlimited = exec.init_shared_state(&ctx.task_ctx())?;
    assert!(unlimited.io.scheduler().budget().is_none());
    let env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(65536)))
        .build_arc()?;
    let task = TaskContext::default().with_runtime(env);
    let pool = task.memory_pool();
    let before = pool.reserved();
    let standalone = exec.init_shared_state(&task)?;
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
        .init_shared_state(&task)?;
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
    let schema = exec.schema();
    let static_pred: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
        Arc::new(datafusion::physical_expr::expressions::BinaryExpr::new(
            Arc::new(datafusion::physical_expr::expressions::Column::new("id", 0)),
            datafusion::logical_expr::Operator::Gt,
            Arc::new(datafusion::physical_expr::expressions::Literal::new(
                datafusion::scalar::ScalarValue::Int64(Some(0)),
            )),
        ));
    let dyn_pred: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
        datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr::new(
            vec![Arc::new(
                datafusion::physical_expr::expressions::Column::new("id", 0),
            )],
            Arc::new(datafusion::physical_expr::expressions::Literal::new(
                datafusion::scalar::ScalarValue::Boolean(Some(true)),
            )),
        ),
    );
    let combined: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
        Arc::new(datafusion::physical_expr::expressions::BinaryExpr::new(
            static_pred,
            datafusion::logical_expr::Operator::And,
            dyn_pred,
        ));
    let child_result = datafusion::physical_plan::filter_pushdown::ChildPushdownResult {
        parent_filters: vec![
            datafusion::physical_plan::filter_pushdown::PushedDownPredicate::supported(combined),
        ],
        self_filters: vec![],
    };
    let config = datafusion::config::ConfigOptions::default();
    let prop = exec.handle_child_pushdown_result(
        datafusion::physical_plan::filter_pushdown::FilterPushdownPhase::Post,
        child_result,
        &config,
    )?;
    assert_eq!(
        prop.parent_filters,
        vec![datafusion::physical_plan::filter_pushdown::PushedDown::No]
    );
    let updated = prop
        .updated_node
        .ok_or("expected updated node with static and dynamic filters")?;
    let updated_exec = updated
        .as_any()
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScandalExec")?;
    assert_eq!(updated_exec.pushed_predicates.len(), 1);
    assert_eq!(updated_exec.dynamic_filters.len(), 1);
    let _ = schema;
    Ok(())
}

mod partitions;
