use std::any::Any;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion::catalog::TableProvider as _;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;

use super::ScandalExec;
use crate::{ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider};

#[tokio::test]
async fn exact_lazy_directory_opens_files_only_in_workers() -> Result<(), Box<dyn std::error::Error>>
{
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
        ScandalFormat::Parquet,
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

    // No object exists yet. Planning parts would already have failed on the first footer.
    {
        let state = exec.init_shared_state().await?;
        let guard = state.scan.lock();
        let scan = guard.as_ref().ok_or("missing scan")?;
        assert!(Arc::ptr_eq(scan.plan(), exec.table().plan()));
        // Two partitions must still defer file opens when they share one footer slot.
        assert_eq!(exec.output_partitions, 2);
        assert_eq!(scan.options().max_scan_lazy_scouts, 1);
        assert!(state.announce_scope.lock().is_none());
    }
    for entry in &entries {
        store.put(&entry.path, bytes.clone().into()).await?;
    }
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);

    let wrong = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let provider = ScandalTableProvider::try_from_lazy_files(
        ScandalFormat::Parquet,
        wrong,
        store,
        entries,
        config,
    )?;
    let plan = provider.scan(&ctx.state(), None, &[], None).await?;
    let Err(err) = collect(plan, ctx.task_ctx()).await else {
        return Err("expected a lazy file type mismatch".into());
    };
    assert!(
        err.to_string()
            .contains("does not match the directory's type")
    );
    Ok(())
}
