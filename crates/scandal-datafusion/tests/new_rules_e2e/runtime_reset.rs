//! Native join filters are shared across serial resets, but never across unrelated plans.

use std::error::Error;
use std::fs;
use std::slice;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{ExecutionPlan, collect, execute_stream};
use datafusion::prelude::SessionContext;
use futures::{TryStreamExt, stream};
use parking_lot::RwLock;
use scandal_datafusion::{
    RuntimeBloomAttachment, ScandalAggExec, ScandalExec, ScandalFormat, ScandalGroupByExec,
    ScandalTableConfig, ScandalTableProvider,
};
use tempfile::TempDir;

use super::{
    build_non_monotonic_uuid_fact_batch, build_uuid_dim_batch, collect_nodes_of_type,
    deterministic_uuid_bytes, format_batches_canonical, format_hex_16, make_scandal_ctx,
    write_parquet_bytes,
};

type TestResult<T> = Result<T, Box<dyn Error>>;
const ZONE_ROWS: usize = 4096;
const MATCHES: usize = 8;
const JOIN: &str =
    "SELECT f.amount, d.d_label FROM dim d JOIN facts f ON d.d_uuid_bin = f.uuid_bin";

/// Snapshot the build input at execution so reset must replace the previous key set.
#[derive(Debug)]
struct Build {
    schema: SchemaRef,
    batch: RwLock<RecordBatch>,
}

impl PartitionStream for Build {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let batch = self.batch.read().clone();
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream::iter([Ok(batch)]),
        ))
    }
}

async fn fixture() -> TestResult<(TempDir, SessionContext, Arc<Build>)> {
    let ctx = make_scandal_ctx(1);
    // Keep the streaming source on the build side despite unknown statistics.
    ctx.sql("SET datafusion.optimizer.join_reordering = false")
        .await?;
    // Yield a proper prefix of the matches before cancellation.
    ctx.sql("SET datafusion.execution.batch_size = 4").await?;
    let dir = TempDir::new()?;
    let path = dir.path().join("probe.parquet");
    let facts = build_non_monotonic_uuid_fact_batch(8, ZONE_ROWS)?;
    fs::write(
        &path,
        write_parquet_bytes(&facts, ZONE_ROWS, &["uuid_bin", "uuid_hex"])?,
    )?;
    let provider = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Parquet,
        &path,
        ScandalTableConfig::default(),
    )
    .await?;
    ctx.register_table("facts", Arc::new(provider))?;
    let (schema, batch) = build_uuid_dim_batch(2, ZONE_ROWS, MATCHES, 0)?;
    let build = Arc::new(Build {
        schema: Arc::clone(&schema),
        batch: RwLock::new(batch),
    });
    let dim = StreamingTable::try_new(schema, vec![Arc::<Build>::clone(&build)])?;
    ctx.register_table("dim", Arc::new(dim))?;
    Ok((dir, ctx, build))
}

fn membership(plan: &Arc<dyn ExecutionPlan>) -> TestResult<Arc<RuntimeBloomAttachment>> {
    let joins = collect_nodes_of_type::<HashJoinExec>(plan);
    assert_eq!(joins.len(), 1);
    assert_eq!(joins[0].dynamic_expressions_produced().len(), 1);
    let scans = collect_nodes_of_type::<ScandalExec>(plan);
    assert_eq!(scans.len(), 1);
    assert!(!scans[0].dynamic_filters().is_empty());
    let index = scans[0].runtime_bloom().ok_or("missing membership index")?;
    assert_eq!(index.telemetry(), Default::default());
    Ok(Arc::clone(index))
}

fn expected(zone: usize) -> Vec<String> {
    // The dimension fixture selects rows 10, 17, ... in exactly one row group.
    (0..MATCHES)
        .map(|k| format!("{}|match_{k}", zone * 1000 + 10 + 7 * k))
        .collect()
}

fn check_rows(batches: &[RecordBatch], zone: usize) -> TestResult<()> {
    let mut rows = format_batches_canonical(batches)?;
    rows.sort();
    assert_eq!(rows, expected(zone));
    Ok(())
}

async fn prefix(stream: &mut SendableRecordBatchStream) -> TestResult<RecordBatch> {
    while let Some(batch) = stream.try_next().await? {
        if batch.num_rows() > 0 {
            assert!(batch.num_rows() < MATCHES);
            let oracle = expected(2);
            let rows = format_batches_canonical(slice::from_ref(&batch))?;
            assert!(rows.iter().all(|r| oracle.contains(r)));
            return Ok(batch);
        }
    }
    Err("join produced no matches".into())
}

#[tokio::test]
async fn cancelled_join_resets_build_keys_and_membership_counters() -> TestResult<()> {
    let (_dir, ctx, build) = fixture().await?;
    let plan = ctx.sql(JOIN).await?.create_physical_plan().await?;
    let original = membership(&plan)?;
    let mut stream = execute_stream(Arc::clone(&plan), ctx.task_ctx())?;
    prefix(&mut stream).await?;
    // DataFusion resets the join's dynamic filter in place. End its old execution first.
    drop(stream);
    let cancelled = original.telemetry();
    assert!(cancelled.index_probes > 0);

    *build.batch.write() = build_uuid_dim_batch(5, ZONE_ROWS, MATCHES, 0)?.1;
    let reset = reset_plan_states(plan)?;
    let replay = membership(&reset)?;
    let rows = collect(reset, ctx.task_ctx()).await?;
    check_rows(&rows, 5)?;
    assert!(replay.telemetry().zones_pruned_by_index > 0);
    assert_eq!(original.telemetry(), cancelled);
    Ok(())
}

#[tokio::test]
async fn independent_joins_keep_overlapping_build_snapshots_isolated() -> TestResult<()> {
    let (_dir, ctx, build) = fixture().await?;
    let first = ctx.sql(JOIN).await?.create_physical_plan().await?;
    let second = ctx.sql(JOIN).await?.create_physical_plan().await?;
    let join_filter = |plan: &Arc<dyn ExecutionPlan>| {
        collect_nodes_of_type::<HashJoinExec>(plan)[0]
            .dynamic_expressions_produced()
            .pop()
            .ok_or("missing join filter")
    };
    let first_index = membership(&first)?;
    let filter = join_filter(&first)?;
    assert!(!Arc::ptr_eq(&filter, &join_filter(&second)?));
    let mut stream = execute_stream(first, ctx.task_ctx())?;
    let head = prefix(&mut stream).await?;
    let filter = filter
        .downcast_ref::<DynamicFilterPhysicalExpr>()
        .ok_or("join filter is not dynamic")?;
    let snapshot = filter.current()?;
    let paused = first_index.telemetry();
    assert!(paused.index_probes > 0);

    // Run the independently planned query while the first stream still has rows.
    *build.batch.write() = build_uuid_dim_batch(5, ZONE_ROWS, MATCHES, 0)?.1;
    let second_index = membership(&second)?;
    let rows = collect(second, ctx.task_ctx()).await?;
    check_rows(&rows, 5)?;
    assert!(Arc::ptr_eq(&snapshot, &filter.current()?));
    let finished = second_index.telemetry();
    assert!(finished.zones_pruned_by_index > 0);

    let mut rows = vec![head];
    rows.extend(stream.try_collect::<Vec<_>>().await?);
    check_rows(&rows, 2)?;
    assert!(first_index.telemetry().zones_pruned_by_index > 0);
    assert_eq!(second_index.telemetry(), finished);
    Ok(())
}

#[tokio::test]
async fn embedded_aggregate_scans_reset_membership_state() -> TestResult<()> {
    let (_dir, ctx, _) = fixture().await?;
    let k1 = format_hex_16(&deterministic_uuid_bytes(2, 10, ZONE_ROWS));
    let k2 = format_hex_16(&deterministic_uuid_bytes(5, 17, ZONE_ROWS));
    for suffix in ["", " GROUP BY amount"] {
        let sql = format!("SELECT count(*) FROM facts WHERE uuid_hex IN ('{k1}', '{k2}'){suffix}");
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let attachment =
            |plan: &Arc<dyn ExecutionPlan>| -> TestResult<Arc<RuntimeBloomAttachment>> {
                let source = if suffix.is_empty() {
                    Arc::clone(
                        collect_nodes_of_type::<ScandalAggExec>(plan)
                            .first()
                            .ok_or("missing aggregate")?
                            .source(),
                    )
                } else {
                    Arc::clone(
                        collect_nodes_of_type::<ScandalGroupByExec>(plan)
                            .first()
                            .ok_or("missing grouped aggregate")?
                            .source(),
                    )
                };
                Ok(Arc::clone(source.runtime_bloom().ok_or("missing index")?))
            };
        let original = attachment(&plan)?;
        let first = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        let reset = reset_plan_states(plan)?;
        let fresh = attachment(&reset)?;
        assert!(!Arc::ptr_eq(&original, &fresh));
        assert_eq!(fresh.telemetry(), Default::default());
        let second = collect(reset, ctx.task_ctx()).await?;
        let expected = if suffix.is_empty() {
            vec!["2"]
        } else {
            vec!["1", "1"]
        };
        assert_eq!(format_batches_canonical(&first)?, expected);
        assert_eq!(format_batches_canonical(&second)?, expected);
    }
    Ok(())
}
