use std::any::Any;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::catalog::TableProvider as _;
use datafusion::common::DataFusionError;
use datafusion::common::stats::Precision;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateMode;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::limit::LocalLimitExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::ArrowWriter;
use scandal::plan::FieldOrdinal;
use scandal_tokio::ScanRuntimeBuilder;
use tokio::sync::{Notify, Semaphore};
use tokio::time::timeout;
use vortex_expr::{get_item, root};

use crate::{
    ScandalAggExec, ScandalAggExpr, ScandalExec, ScandalObjectEntry, ScandalTableConfig,
    ScandalTableProvider,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Debug)]
struct GatedStore {
    inner: InMemory,
    gate_second_only: bool,
    started: Notify,
    blocked: Semaphore,
}

impl GatedStore {
    async fn wait_for_read(&self, stream: &mut SendableRecordBatchStream) -> TestResult {
        // The pump can run on another runtime. Wait for an actual GET from a
        // lazy worker, so the drop cannot race with execution initialization.
        tokio::select! {
            result = timeout(Duration::from_secs(10), self.started.notified()) => result?,
            item = stream.try_next() => {
                let _ = item?;
                return Err("partition completed before its first GET".into());
            }
        }
        Ok(())
    }
}

impl fmt::Display for GatedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("gated memory store")
    }
}

#[async_trait]
impl ObjectStore for GatedStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if !options.head && (!self.gate_second_only || location.as_ref() == "b.parquet") {
            self.started.notify_one();
            // Closing the semaphore opens the gate for all present and future reads.
            let _ = self.blocked.acquire().await;
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

async fn lazy_source() -> TestResult<(SessionContext, Arc<ScandalExec>)> {
    let (ctx, source, store) = gated_source(false).await?;
    store.blocked.close();
    Ok((ctx, source))
}

async fn gated_source(
    gate_second_only: bool,
) -> TestResult<(SessionContext, Arc<ScandalExec>, Arc<GatedStore>)> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let store = Arc::new(GatedStore {
        inner: InMemory::new(),
        gate_second_only,
        started: Notify::new(),
        blocked: Semaphore::new(0),
    });
    let mut entries = Vec::new();
    // Both files straddle the predicate so even COUNT(*) needs data.
    for (name, ids) in [
        ("a.parquet", vec![1_i64, 2, 3]),
        ("b.parquet", vec![0, 4, 5]),
    ] {
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(ids))])?;
        let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), None)?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        let entry = ScandalObjectEntry::with_size(name, u64::try_from(bytes.len())?);
        store.put(entry.path(), bytes.into()).await?;
        entries.push(entry);
    }
    let provider = ScandalTableProvider::try_from_lazy_files(
        Arc::new(scandal_parquet::ParquetFormat::new(
            scandal_parquet::ParquetSession::new(),
        )),
        schema,
        Arc::<GatedStore>::clone(&store),
        entries,
        ScandalTableConfig::new()
            .with_exact_lazy_schema(true)
            .with_lazy_footer_concurrency(1),
    )?;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    let plan = provider
        .scan(&ctx.state(), None, &[col("id").gt(lit(1_i64))], None)
        .await?;
    let source = (plan.as_ref() as &dyn Any)
        .downcast_ref::<ScandalExec>()
        .ok_or("expected ScandalExec")?;
    assert_eq!(source.output_partitions, 2);
    Ok((ctx, Arc::new(source.fresh_clone()), store))
}

async fn values(mut stream: SendableRecordBatchStream) -> TestResult<Vec<i64>> {
    let mut result = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64 output")?;
        for value in column {
            result.push(value.ok_or("unexpected null")?);
        }
    }
    Ok(result)
}

#[tokio::test]
async fn partitions_share_rows_once_even_when_one_starts_after_eof() -> TestResult {
    let (ctx, source) = lazy_source().await?;
    let first = ctx.task_ctx();
    let second = ctx.task_ctx();
    assert!(!Arc::ptr_eq(&first, &second));
    let zero = source.execute(0, Arc::clone(&first))?;
    let one = source.execute(1, Arc::clone(&second))?;
    let (mut rows, rest) = futures::try_join!(values(zero), values(one))?;
    rows.extend(rest);
    rows.sort_unstable();
    assert_eq!(rows, [2, 3, 4, 5]);

    // A temporarily idle execution still owns the unseen partition.
    let mut rows = values(source.execute(1, second)?).await?;
    rows.extend(values(source.execute(0, first)?).await?);
    rows.sort_unstable();
    assert_eq!(rows, [2, 3, 4, 5]);
    Ok(())
}

#[tokio::test]
async fn dropping_an_unpolled_sibling_keeps_the_active_scan_running() -> TestResult {
    let (ctx, source, store) = gated_source(false).await?;
    let mut survivor = source.execute(0, ctx.task_ctx())?;
    let sibling = source.execute(1, ctx.task_ctx())?;
    store.wait_for_read(&mut survivor).await?;
    drop(sibling);
    store.blocked.close();
    let mut rows = values(survivor).await?;
    rows.sort_unstable();
    assert_eq!(rows, [2, 3, 4, 5]);
    Ok(())
}

#[tokio::test]
async fn an_unpolled_sibling_recovers_the_dropped_workers_rows() -> TestResult {
    let (ctx, source, store) = gated_source(false).await?;
    let mut active = source.execute(0, ctx.task_ctx())?;
    let survivor = source.execute(1, ctx.task_ctx())?;
    store.wait_for_read(&mut active).await?;
    drop(active);
    store.blocked.close();
    let mut rows = values(survivor).await?;
    rows.sort_unstable();
    assert_eq!(rows, [2, 3, 4, 5]);
    Ok(())
}

#[tokio::test]
async fn a_live_sibling_prevents_replaying_a_finished_partition() -> TestResult {
    let (ctx, source) = lazy_source().await?;
    let zero = source.execute(0, ctx.task_ctx())?;
    assert!(source.execute(0, ctx.task_ctx()).is_err());
    let one = source.execute(1, ctx.task_ctx())?;
    let mut rows = values(zero).await?;
    assert!(source.execute(0, ctx.task_ctx()).is_err());
    rows.extend(values(one).await?);
    rows.sort_unstable();
    assert_eq!(rows, [2, 3, 4, 5]);
    Ok(())
}

async fn gated_count() -> TestResult<(SessionContext, ScandalAggExec, Arc<GatedStore>)> {
    let (ctx, source, store) = gated_source(false).await?;
    let aggregate = ScandalAggExec::new(
        source,
        AggregateMode::Partial,
        vec![ScandalAggExpr::CountStar],
        Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            false,
        )])),
        2,
    );
    Ok((ctx, aggregate, store))
}

async fn abandon_partial_count() -> TestResult<(SessionContext, ScandalAggExec)> {
    let (ctx, aggregate, store) = gated_count().await?;
    let mut abandoned = aggregate.execute(0, ctx.task_ctx())?;
    store.wait_for_read(&mut abandoned).await?;
    drop(abandoned);
    store.blocked.close();
    Ok((ctx, aggregate))
}

#[tokio::test]
async fn abandoned_partial_count_fails_late_partition_then_replays() -> TestResult {
    let (ctx, aggregate) = abandon_partial_count().await?;
    // A late sibling cannot safely contribute to a partial count after
    // another worker has abandoned its reduction.
    if let Ok(mut late) = aggregate.execute(1, ctx.task_ctx()) {
        assert!(late.try_next().await.is_err());
    }
    replay_count(&ctx, &aggregate).await
}

#[tokio::test]
async fn partial_count_restarts_after_abandoning_the_only_started_partition() -> TestResult {
    let (ctx, aggregate) = abandon_partial_count().await?;
    replay_count(&ctx, &aggregate).await
}

async fn replay_count(ctx: &SessionContext, aggregate: &ScandalAggExec) -> TestResult {
    // Repeating partition zero while idle begins a fresh execution. A late
    // partition one must still join it after zero has consumed all the rows.
    for (partition, expected) in [(None, 2), (Some(0), 1), (Some(1), 1)] {
        let args = StatisticsArgs::new().with_partition(partition);
        let stats = aggregate.statistics_from_inputs(&[], &args)?;
        assert_eq!(stats.num_rows, Precision::Exact(expected));
    }
    assert_eq!(values(aggregate.execute(0, ctx.task_ctx())?).await?, [4]);
    assert_eq!(values(aggregate.execute(1, ctx.task_ctx())?).await?, [0]);
    Ok(())
}

#[tokio::test]
async fn dropped_reduction_fails_an_already_claimed_sibling_then_replays() -> TestResult {
    let (ctx, aggregate, store) = gated_count().await?;
    let mut active = aggregate.execute(0, ctx.task_ctx())?;
    let mut sibling = aggregate.execute(1, ctx.task_ctx())?;
    store.wait_for_read(&mut active).await?;
    drop(active);
    store.blocked.close();
    assert!(sibling.try_next().await.is_err());
    drop(sibling);
    replay_count(&ctx, &aggregate).await
}

#[tokio::test]
async fn late_reduction_shares_the_original_read_failure() -> TestResult {
    let (ctx, aggregate, store) = gated_count().await?;
    let mut active = aggregate.execute(0, ctx.task_ctx())?;
    store.wait_for_read(&mut active).await?;
    for name in ["a.parquet", "b.parquet"] {
        store.inner.delete(&ObjectPath::from(name)).await?;
    }
    store.blocked.close();
    let Err(DataFusionError::Shared(first)) = active.try_next().await else {
        return Err("missing file should fail the reduction".into());
    };
    drop(active);
    let Err(DataFusionError::Shared(late)) = aggregate.execute(1, ctx.task_ctx()) else {
        return Err("late partition reopened the failed reduction".into());
    };
    assert!(Arc::ptr_eq(&first, &late));
    Ok(())
}

#[tokio::test]
async fn tiny_first_batch_is_delivered_before_parking_on_the_second_file() -> TestResult {
    let (ctx, source, store) = gated_source(true).await?;
    let mut first = source.execute(0, ctx.task_ctx())?;
    let remaining = source.execute(1, ctx.task_ctx())?;
    let batch = timeout(Duration::from_secs(3), first.try_next())
        .await??
        .ok_or("missing first file")?;
    assert_eq!(batch.column(0).as_ref(), &Int64Array::from(vec![2, 3]));
    drop(first);
    store.blocked.close();
    assert_eq!(values(remaining).await?, [4, 5]);
    Ok(())
}

#[tokio::test]
async fn local_limit_can_finish_before_an_unseen_partition_starts() -> TestResult {
    let (ctx, source) = lazy_source().await?;
    let mut scan = source.fresh_clone();
    scan.limit = Some(1);
    let limit = LocalLimitExec::new(Arc::new(scan), 1);
    assert_eq!(values(limit.execute(0, ctx.task_ctx())?).await?.len(), 1);
    assert!(values(limit.execute(1, ctx.task_ctx())?).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn reset_after_cancellation_accepts_the_other_partition_first() -> TestResult {
    let (ctx, source, store) = gated_source(false).await?;
    let runtime = ScanRuntimeBuilder::new().build();
    let source = Arc::new(source.fresh_clone().with_runtime(Arc::clone(&runtime)));
    let mut first = source.execute(0, ctx.task_ctx())?;
    store.wait_for_read(&mut first).await?;
    drop(first);
    assert_eq!(runtime.pump().active_transport_users(), 0);
    let reset = reset_plan_states(Arc::<ScandalExec>::clone(&source))?;
    assert!(source.resource_snapshot().is_none());
    store.blocked.close();
    let mut rows = values(reset.execute(1, ctx.task_ctx())?).await?;
    rows.extend(values(reset.execute(0, ctx.task_ctx())?).await?);
    rows.sort_unstable();
    assert_eq!(rows, [2, 3, 4, 5]);
    Ok(())
}

#[tokio::test]
async fn late_partial_preserves_empty_state_validity_per_aggregate() -> TestResult {
    let (ctx, source) = lazy_source().await?;
    let id = FieldOrdinal(0);
    let partial = ScandalAggExec::new(
        source,
        AggregateMode::Partial,
        vec![
            ScandalAggExpr::CountStar,
            ScandalAggExpr::Min {
                col: id,
                data_type: DataType::Int64,
            },
            ScandalAggExpr::Max {
                col: id,
                data_type: DataType::Int64,
            },
            ScandalAggExpr::Sum {
                col: id,
                data_type: DataType::Int64,
            },
            ScandalAggExpr::AvgPartial {
                expr: get_item("id", root()),
                cols: Arc::from([id]),
                non_null: true,
                sum_data_type: DataType::Float64,
            },
        ],
        Arc::new(Schema::new(vec![
            Field::new("count", DataType::Int64, false),
            Field::new("min", DataType::Int64, true),
            Field::new("max", DataType::Int64, true),
            Field::new("sum", DataType::Int64, true),
            Field::new("avg_count", DataType::UInt64, true),
            Field::new("avg_sum", DataType::Float64, true),
        ])),
        2,
    );
    let first = partial
        .execute(0, ctx.task_ctx())?
        .try_next()
        .await?
        .ok_or("missing result")?;
    assert_eq!(first.column(3).as_ref(), &Int64Array::from(vec![14]));
    let empty = partial
        .execute(1, ctx.task_ctx())?
        .try_next()
        .await?
        .ok_or("missing identity")?;
    assert_eq!(empty.column(0).as_ref(), &Int64Array::from(vec![0]));
    assert!(empty.columns()[1..].iter().all(|column| column.is_null(0)));
    Ok(())
}

#[tokio::test]
async fn unpushed_local_limit_preserves_remaining_work_for_late_partitions() -> TestResult {
    let (ctx, source, store) = gated_source(true).await?;
    let limit = LocalLimitExec::new(source, 1);
    let first = timeout(
        Duration::from_secs(5),
        values(limit.execute(0, ctx.task_ctx())?),
    )
    .await??;
    assert_eq!(first, [2]);
    store.blocked.close();
    assert_eq!(values(limit.execute(1, ctx.task_ctx())?).await?, [4]);
    Ok(())
}
