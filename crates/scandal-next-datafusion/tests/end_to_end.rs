//! Against rows held in memory by DataFusion.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::datasource::MemTable;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scandal_next_datafusion::{NextExec, NextTable};
use tempfile::TempDir;

/// `a` ascends, `b` is spread out and is zero or null in places.
fn batch(from: i64, rows: i64) -> RecordBatch {
    let a = Int64Array::from_iter_values(from..from + rows);
    let b: Int64Array = (from..from + rows).map(|i| (i % 11 != 0).then_some(i * 7919 % 1000)).collect();
    let s = StringArray::from_iter_values((from..from + rows).map(|i| format!("s{}", i % 97)));
    RecordBatch::try_from_iter_with_nullable([("a", Arc::new(a) as ArrayRef, false), ("b", Arc::new(b), true), ("s", Arc::new(s), false)]).unwrap()
}

fn write(dir: &TempDir, files: usize, rows: i64) -> (Vec<PathBuf>, Vec<RecordBatch>) {
    let batches: Vec<_> = (0..files as i64).map(|i| batch(i * rows, rows)).collect();
    let paths = batches.iter().enumerate().map(|(i, batch)| {
        let path = dir.path().join(format!("{i}.parquet"));
        let props = WriterProperties::builder().set_max_row_group_row_count(Some(20_000)).set_data_page_row_count_limit(1_000).set_write_batch_size(500).build();
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        path
    }).collect();
    (paths, batches)
}

async fn contexts(files: usize, rows: i64, partitions: usize) -> (TempDir, SessionContext, SessionContext) {
    let dir = TempDir::new().unwrap();
    let (paths, batches) = write(&dir, files, rows);
    let config = SessionConfig::new().with_target_partitions(partitions);
    let (ours, theirs) = (SessionContext::new_with_config(config.clone()), SessionContext::new_with_config(config));
    ours.register_table("t", Arc::new(NextTable::open(paths).await.unwrap())).unwrap();
    theirs.register_table("t", Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap())).unwrap();
    (dir, ours, theirs)
}

async fn text(ctx: &SessionContext, sql: &str) -> String {
    let run = async { ctx.sql(sql).await.unwrap().collect().await.unwrap() };
    let batches = tokio::time::timeout(Duration::from_secs(60), run).await.unwrap_or_else(|_| panic!("{sql} hangs"));
    pretty_format_batches(&batches).unwrap().to_string()
}

const QUERIES: &[&str] = &[
    "SELECT * FROM t ORDER BY a",
    "SELECT s, a FROM t WHERE a BETWEEN 19990 AND 41000 ORDER BY a",
    "SELECT count(*) FROM t WHERE b > 500",
    "SELECT count(*), sum(b) FROM t WHERE b IS NULL OR s = 's5'",
    // Exact for one filter and nothing for the other.
    "SELECT a FROM t WHERE b < 10 AND md5(s) < '8' ORDER BY a",
    // The second filter fails on rows that the first one rejects.
    "SELECT a FROM t WHERE b <> 0 AND 1000 / b > 300 ORDER BY a",
    "SELECT a FROM t WHERE md5(s) < '8' AND b <> 0 AND 1000 / b > 300 ORDER BY a",
    "SELECT count(*) FROM (SELECT a FROM t LIMIT 777)",
    "SELECT count(*) FROM (SELECT a FROM t WHERE b > 500 LIMIT 777)",
    "SELECT count(*) FROM (SELECT a FROM t WHERE md5(s) < '8' LIMIT 777)",
    "SELECT a, b FROM t ORDER BY b DESC NULLS LAST, a LIMIT 10",
    "SELECT a, b FROM t ORDER BY b NULLS FIRST, a DESC LIMIT 10",
    "SELECT count(*), sum(x.a) FROM t x JOIN (SELECT a FROM t WHERE b = 3) y ON x.a = y.a",
    "SELECT count(*) FROM t x LEFT ANTI JOIN (SELECT a FROM t WHERE b = 3) y ON x.a = y.a",
    // The limit comes before the sort, so the filter of the sort must not reach the scan.
    "SELECT count(*) FROM (SELECT a FROM (SELECT a FROM t LIMIT 5000) ORDER BY a DESC LIMIT 100)",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_are_equal() {
    for (files, rows, partitions) in [(1, 90_000, 1), (3, 50_000, 4), (3, 50_000, 16)] {
        let (_dir, ours, theirs) = contexts(files, rows, partitions).await;
        for sql in QUERIES {
            assert_eq!(text(&ours, sql).await, text(&theirs, sql).await, "{sql} on {partitions} partitions");
        }
    }
}

/// If a poll blocked, nothing else could run on the only thread.
#[tokio::test(flavor = "current_thread")]
async fn one_thread_is_enough() {
    let (_dir, ours, theirs) = contexts(3, 50_000, 8).await;
    for sql in QUERIES {
        assert_eq!(text(&ours, sql).await, text(&theirs, sql).await, "{sql}");
    }
}

fn leaf(plan: &Arc<dyn ExecutionPlan>) -> &NextExec {
    plan.downcast_ref::<NextExec>().unwrap_or_else(|| leaf(plan.children()[0]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_stream_leaves_its_rows_to_others() {
    let (_dir, ctx, _) = contexts(3, 100_000, 4).await;
    let plan = ctx.sql("SELECT a, s FROM t").await.unwrap().create_physical_plan().await.unwrap();
    assert_eq!(plan.output_partitioning().partition_count(), 4);
    let streams: Vec<_> = (0..4).map(|p| plan.execute(p, ctx.task_ctx()).unwrap()).collect();
    assert!(plan.execute(0, ctx.task_ctx()).is_err());
    let mut streams = streams.into_iter();
    let mut first = streams.next().unwrap();
    let mut rows = first.next().await.unwrap().unwrap().num_rows();
    drop(first);
    // Never polled.
    drop(streams.next());
    for mut stream in streams {
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
    }
    assert_eq!(rows, 300_000);
    // All streams are gone, so the plan can run again.
    let rows: usize = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap().iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 300_000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_stream_cancels_the_scan() {
    let (_dir, ctx, _) = contexts(3, 400_000, 2).await;
    let plan = ctx.sql("SELECT a, b, s FROM t").await.unwrap().create_physical_plan().await.unwrap();
    let mut streams: Vec<_> = (0..2).map(|p| plan.execute(p, ctx.task_ctx()).unwrap()).collect();
    streams[0].next().await.unwrap().unwrap();
    drop(streams);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stopped = leaf(&plan).stats().unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let later = leaf(&plan).stats().unwrap();
    assert_eq!(stopped.reads, later.reads);
    let all = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
    assert_eq!(all.iter().map(RecordBatch::num_rows).sum::<usize>(), 1_200_000);
    let full = leaf(&plan).stats().unwrap();
    assert!(stopped.bytes_read < full.bytes_read, "{} of {}", stopped.bytes_read, full.bytes_read);
}
