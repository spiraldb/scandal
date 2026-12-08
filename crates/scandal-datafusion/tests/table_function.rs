//! `scandal_*` table functions: path resolution (directory, glob, single file, object store URL)
//! and one concatenated scan over every matched file.
#![allow(clippy::tests_outside_test_module)]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use datafusion::common::Result as DFResult;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;
use scandal_datafusion::{ScandalExec, register_scandal_table_functions};
use tempfile::TempDir;

/// Three files of 1,000 rows: `id` runs `0..3000` across them in path order.
const FILES: [&str; 3] = ["a.parquet", "b.parquet", "c.parquet"];
const ROWS_PER_FILE: i64 = 1_000;

fn parquet_bytes(start: i64) -> DFResult<Bytes> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let ids = Int64Array::from_iter_values(start..start + ROWS_PER_FILE);
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids)])?;
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(Bytes::from(buf))
}

/// `(count(*), sum(id), count of id >= 2500)` plus the number of `ScandalExec`s in the plan.
async fn scan_summary(ctx: &SessionContext, source: &str) -> DFResult<(i64, i64, i64, usize)> {
    let df = ctx
        .sql(&format!(
            "SELECT count(*), sum(id), count(*) FILTER (WHERE id >= 2500) FROM {source}"
        ))
        .await?;
    let plan = df.clone().create_physical_plan().await?;
    let mut execs = 0;
    plan.apply(|node: &Arc<dyn ExecutionPlan>| {
        if (node.as_ref() as &dyn std::any::Any).is::<ScandalExec>() {
            execs += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let batches = df.collect().await?;
    let col = |i: usize| batches[0].column(i).as_primitive::<Int64Type>().value(0);
    Ok((col(0), col(1), col(2), execs))
}

fn expected(files: i64) -> (i64, i64, i64) {
    let n = files * ROWS_PER_FILE;
    (n, n * (n - 1) / 2, (n - 2_500).max(0))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_directory_glob_and_file_concat_into_one_scan() -> DFResult<()> {
    let dir = TempDir::new()?;
    for (i, name) in FILES.iter().enumerate() {
        std::fs::write(
            dir.path().join(name),
            parquet_bytes(i as i64 * ROWS_PER_FILE)?,
        )?;
    }
    // Not Parquet: a directory or glob must skip it by extension.
    std::fs::write(dir.path().join("notes.txt"), b"not a parquet file")?;

    let ctx = SessionContext::new();
    register_scandal_table_functions(&ctx);
    let root = dir.path().display();

    let (n, sum, filtered) = expected(3);
    assert_eq!(
        scan_summary(&ctx, &format!("scandal_parquet('{root}/')")).await?,
        (n, sum, filtered, 1),
        "directory"
    );
    assert_eq!(
        scan_summary(&ctx, &format!("scandal_parquet('{root}/*.parquet')")).await?,
        (n, sum, filtered, 1),
        "glob"
    );
    let (n, sum, filtered) = expected(1);
    assert_eq!(
        scan_summary(&ctx, &format!("scandal_parquet('{root}/a.parquet')")).await?,
        (n, sum, filtered, 1),
        "single file"
    );

    let missing = ctx
        .sql(&format!("SELECT * FROM scandal_parquet('{root}/missing/')"))
        .await;
    assert!(
        missing
            .as_ref()
            .is_err_and(|err| err.to_string().contains("no parquet files")),
        "an empty directory must fail planning"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_store_prefix_resolves_through_the_session() -> DFResult<()> {
    let store = Arc::new(InMemory::new());
    for (i, name) in FILES.iter().enumerate() {
        let bytes = parquet_bytes(i as i64 * ROWS_PER_FILE)?;
        store
            .put(
                &ObjectPath::from(format!("tables/ids/{name}")),
                PutPayload::from_bytes(bytes),
            )
            .await?;
    }
    let ctx = SessionContext::new();
    ctx.register_object_store(ObjectStoreUrl::parse("memory://bucket")?.as_ref(), store);
    register_scandal_table_functions(&ctx);

    let (n, sum, filtered) = expected(3);
    assert_eq!(
        scan_summary(&ctx, "scandal_parquet('memory://bucket/tables/ids/')").await?,
        (n, sum, filtered, 1)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn current_thread_runtime_fails_planning_instead_of_hanging() -> DFResult<()> {
    let dir = TempDir::new()?;
    std::fs::write(dir.path().join("a.parquet"), parquet_bytes(0)?)?;
    let ctx = SessionContext::new();
    register_scandal_table_functions(&ctx);
    let planned = ctx
        .sql(&format!(
            "SELECT * FROM scandal_parquet('{}/')",
            dir.path().display()
        ))
        .await;
    assert!(
        planned
            .as_ref()
            .is_err_and(|err| err.to_string().contains("multi-threaded Tokio runtime")),
        "a current-thread runtime must be rejected"
    );
    Ok(())
}
