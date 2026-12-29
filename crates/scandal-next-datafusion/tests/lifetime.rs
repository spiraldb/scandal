#![cfg_attr(
    test,
    allow(
        clippy::expect_used,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Partitions that are cancelled, dropped, or moved to another runtime, and scans that fail.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::common::Result;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::{FutureExt, StreamExt};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scandal_next_datafusion::NextTable;
use tempfile::TempDir;
use tokio::runtime::{Builder, Runtime};

const PATIENCE: Duration = Duration::from_secs(5);

/// One plain column `b`, without evidence of any kind.
fn write(dir: &Path, values: Vec<i64>, group: usize) -> PathBuf {
    let path = dir.join("t.parquet");
    let batch = RecordBatch::try_from_iter([("b", Arc::new(Int64Array::from(values)) as ArrayRef)])
        .unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_offset_index_disabled(true)
        .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
        .set_max_row_group_row_count(Some(group))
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

async fn plan(
    path: &Path,
    sql: &str,
    partitions: usize,
) -> (SessionContext, Arc<dyn ExecutionPlan>) {
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(partitions));
    ctx.register_table(
        "t",
        Arc::new(
            NextTable::open([path], scandal_next_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(plan.output_partitioning().partition_count(), partitions);
    (ctx, plan)
}

/// Rows up to the end or the first error.
async fn drain(stream: &mut SendableRecordBatchStream) -> Result<usize> {
    let mut rows = 0;
    while let Some(batch) = tokio::time::timeout(PATIENCE, stream.next())
        .await
        .expect("the stream hangs")
    {
        rows += batch?.num_rows();
    }
    Ok(rows)
}

/// One task, so completing its read makes one piece of work, which the first partition does not come back for.
#[tokio::test]
async fn a_partition_that_is_not_polled_again_holds_up_nobody() {
    let dir = TempDir::new().unwrap();
    let path = write(dir.path(), (0..70_000).collect(), 70_000);
    for _ in 0..50 {
        let (ctx, plan) = plan(&path, "SELECT b FROM t", 2).await;
        let mut kept = plan.execute(0, ctx.task_ctx()).unwrap();
        let mut other = plan.execute(1, ctx.task_ctx()).unwrap();
        let early = kept
            .next()
            .now_or_never()
            .map_or(0, |batch| batch.unwrap().unwrap().num_rows());
        assert_eq!(early + drain(&mut other).await.unwrap(), 70_000);
        drop(kept);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_partition_hears_of_a_failed_read() {
    let dir = TempDir::new().unwrap();
    let path = write(dir.path(), (0..400_000).collect(), 50_000);
    let (ctx, plan) = plan(&path, "SELECT b FROM t", 4).await;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(1_000_000)
        .unwrap();
    let mut streams: Vec<_> = (0..3)
        .map(|p| plan.execute(p, ctx.task_ctx()).unwrap())
        .collect();
    let ends = futures::future::join_all(streams.iter_mut().map(drain)).await;
    assert!(ends.iter().all(Result::is_err), "{ends:?}");
    // Also the one that starts when all is over.
    assert!(
        drain(&mut plan.execute(3, ctx.task_ctx()).unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_revision_change_after_output_still_fails_the_scan() {
    let dir = TempDir::new().unwrap();
    let path = write(dir.path(), (0..70_000).collect(), 70_000);
    let (ctx, plan) = plan(&path, "SELECT b FROM t", 1).await;
    let mut stream = plan.execute(0, ctx.task_ctx()).unwrap();
    assert!(stream.next().await.unwrap().unwrap().num_rows() > 0);
    // Leave every byte readable, even if a helper already served the last packet.
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let error = drain(&mut stream).await.unwrap_err().to_string();
    assert!(error.contains("t.parquet"), "{error}");
}

fn runtime() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

#[test]
fn a_scan_can_move_to_another_runtime() {
    let dir = TempDir::new().unwrap();
    let path = write(dir.path(), (0..70_000).collect(), 70_000);
    let (first, second) = (runtime(), runtime());
    let (ctx, plan) = first.block_on(plan(&path, "SELECT b FROM t", 1));
    let mut stream = first.block_on(async { plan.execute(0, ctx.task_ctx()).unwrap() });
    first.shutdown_background();
    assert_eq!(second.block_on(drain(&mut stream)).unwrap(), 70_000);
}

/// A runtime that has shut down drops what it is given to run. Whoever polls next elsewhere reads instead.
#[test]
fn a_reader_that_never_runs_is_replaced() {
    let dir = TempDir::new().unwrap();
    let path = write(dir.path(), (0..70_000).collect(), 70_000);
    let (first, second) = (runtime(), runtime());
    let (ctx, plan) = first.block_on(plan(&path, "SELECT b FROM t", 1));
    let over = first.handle().clone();
    let mut stream = first.block_on(async { plan.execute(0, ctx.task_ctx()).unwrap() });
    first.shutdown_background();
    let end = second.block_on(async {
        let early = {
            let _entered = over.enter();
            stream.next().now_or_never()
        };
        match early {
            Some(batch) => batch.unwrap().map(|batch| batch.num_rows()),
            None => drain(&mut stream).await,
        }
    });
    assert!(matches!(end, Ok(70_000)), "{end:?}");
}

/// The sort knows `100 / b < 100` after the ones, and only the filter below it knows that `b` is not zero.
#[tokio::test]
async fn advice_does_not_run_before_its_guard() {
    let dir = TempDir::new().unwrap();
    let path = write(
        dir.path(),
        [vec![1; 200_000], vec![0; 200_000]].concat(),
        20_000,
    );
    let (ctx, plan) = plan(
        &path,
        "SELECT b FROM t WHERE md5(cast(b AS varchar)) <> md5('0') ORDER BY 100 / b LIMIT 1",
        1,
    )
    .await;
    let batches = tokio::time::timeout(PATIENCE, collect(plan, ctx.task_ctx()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

#[tokio::test]
async fn replaying_a_partition_requires_a_reset_even_after_a_gap() {
    let dir = TempDir::new().unwrap();
    let path = write(dir.path(), (0..400_000).collect(), 50_000);
    let (ctx, plan) = plan(&path, "SELECT b FROM t", 2).await;
    let mut only = plan.execute(0, ctx.task_ctx()).unwrap();
    let taken = only.next().await.unwrap().unwrap().num_rows();
    drop(only);
    let error = plan.execute(0, ctx.task_ctx()).err().unwrap();
    assert!(error.to_string().contains("reset_state"), "{error}");
    let again = collect(
        reset_plan_states(Arc::clone(&plan)).unwrap(),
        ctx.task_ctx(),
    )
    .await
    .unwrap();
    assert_eq!(
        again.iter().map(RecordBatch::num_rows).sum::<usize>(),
        400_000
    );
    let mut late = plan.execute(1, ctx.task_ctx()).unwrap();
    assert_eq!(taken + drain(&mut late).await.unwrap(), 400_000);
}

/// Partitions may run one after another. The first takes everything.
#[tokio::test]
async fn a_partition_that_starts_after_the_end_is_empty() {
    let dir = TempDir::new().unwrap();
    let path = write(dir.path(), (0..400_000).collect(), 50_000);
    let (ctx, plan) = plan(&path, "SELECT b FROM t", 2).await;
    assert_eq!(
        drain(&mut plan.execute(0, ctx.task_ctx()).unwrap())
            .await
            .unwrap(),
        400_000
    );
    assert_eq!(
        drain(&mut plan.execute(1, ctx.task_ctx()).unwrap())
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn a_cursor_partition_leaves_remaining_batches_to_others() {
    let dir = TempDir::new().unwrap();
    let path = write(dir.path(), (0..70_000).collect(), 70_000);
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(2)
            .with_batch_size(256),
    );
    let table = NextTable::open([path], scandal_next_formats::defaults())
        .await
        .unwrap();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let plan = ctx
        .sql("SELECT b FROM t")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let mut first = plan.execute(0, ctx.task_ctx()).unwrap();
    let batch = first.next().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 256);
    drop(first);
    let mut peer = plan.execute(1, ctx.task_ctx()).unwrap();
    assert!(plan.execute(0, ctx.task_ctx()).is_err());
    // The two takes can walk alternating spans. Verify the entire
    // handoff, including the tail, without imposing a partition order.
    let values = |b: &RecordBatch| {
        b.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    };
    let mut rows = values(&batch);
    while let Some(next) = tokio::time::timeout(PATIENCE, peer.next()).await.unwrap() {
        let next = next.unwrap();
        assert!((1..=256).contains(&next.num_rows()));
        rows.extend(values(&next));
    }
    rows.sort_unstable();
    assert_eq!(rows, (0..70_000).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_late_partition_can_take_over_before_any_output() {
    let dir = TempDir::new().unwrap();
    let path = write(dir.path(), (0..70_000).collect(), 50_000);
    let (ctx, plan) = plan(&path, "SELECT b FROM t", 2).await;
    drop(plan.execute(0, ctx.task_ctx()).unwrap());
    let mut late = plan.execute(1, ctx.task_ctx()).unwrap();
    assert_eq!(drain(&mut late).await.unwrap(), 70_000);
}

#[tokio::test]
async fn a_new_bind_reuses_only_unchanged_files() -> Result<()> {
    let dir = TempDir::new().unwrap();
    let first = dir.path().join("first.parquet");
    std::fs::rename(write(dir.path(), vec![0], 1), &first)?;
    let second = write(dir.path(), vec![1], 1);
    let store = scandal_next::values::Store::new(usize::MAX);

    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    for (step, expected) in [
        (0, vec![0, 1]),
        (1, vec![0, 1]),
        (2, vec![0, 2]),
        (3, vec![3, 4, 2]),
    ] {
        if step == 2 {
            let modified = second.metadata()?.modified()?;
            write(dir.path(), vec![2], 1);
            std::fs::File::options()
                .write(true)
                .open(&second)?
                .set_modified(modified)?;
        } else if step == 3 {
            let other = TempDir::new_in(dir.path()).unwrap();
            std::fs::rename(write(other.path(), vec![3, 4], 2), &first)?;
        }
        // Change both local object numbers on the second bind.
        let paths = if step == 1 {
            [&second, &first]
        } else {
            [&first, &second]
        };
        let table = Arc::new(
            NextTable::open_with_store(paths, Arc::clone(&store), scandal_next_formats::defaults())
                .await?,
        );
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::<NextTable>::clone(&table))?;
        let mut rows = Vec::new();
        for batch in ctx.sql("SELECT b FROM t").await?.collect().await? {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            rows.extend_from_slice(values.values());
        }
        rows.sort_unstable();
        let mut expected = expected;
        expected.sort_unstable();
        assert_eq!(rows, expected);
        if step == 1 {
            // Two occurrences still contribute two sets of rows. The
            // physical footer can serve both positions under its own key.
            let duplicate = Arc::new(
                NextTable::open_with_store(
                    [&first, &first],
                    Arc::clone(&store),
                    scandal_next_formats::defaults(),
                )
                .await?,
            );
            let other = SessionContext::new();
            other.register_table("t", Arc::<NextTable>::clone(&duplicate))?;
            let chunks = other.sql("SELECT b FROM t").await?.collect().await?;
            let mut copies = Vec::new();
            for chunk in chunks {
                let column = chunk
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                copies.extend_from_slice(column.values());
            }
            assert_eq!(copies, [0, 0]);
            assert_eq!(duplicate.files().io().0, 0);
        }
        // Small files fit entirely in their trailers.
        // The overwrite restores mtime. Its fresh ctime must prevent
        // admission even though the file is old by the other clock.
        if step < 3 {
            assert_eq!(table.files().io().0, [2, 0, 1][step]);
        } else {
            assert!(table.files().io().0 >= 1);
        }
    }
    std::fs::File::options()
        .write(true)
        .open(&second)?
        .set_len(0)?;
    // Planning reads the last footer of a listing.
    assert!(
        NextTable::open_with_store([first, second], store, scandal_next_formats::defaults())
            .await
            .is_err()
    );
    Ok(())
}
