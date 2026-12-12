use std::any::Any;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion::catalog::TableProvider as _;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, DynamicFilterPhysicalExpr, col as physical_col, lit as physical_lit,
};
use datafusion::physical_plan::aggregates::AggregateMode;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use scandal::plan::FieldId;

use super::ScandalExec;
use crate::{
    ScandalAggExec, ScandalAggExpr, ScandalFormat, ScandalObjectEntry, ScandalTableConfig,
    ScandalTableProvider,
};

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

#[tokio::test]
async fn aggregate_keeps_dynamic_and_static_filters_in_partial_zone()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))],
    )?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ids.parquet");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path)?, Arc::clone(&schema), None)?;
    writer.write(&batch)?;
    writer.close()?;

    let provider = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Parquet,
        path,
        ScandalTableConfig::new(),
    )
    .await?;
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
    let aggregate = ScandalAggExec::new(
        Arc::new(source),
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
        &Int64Array::from(vec![1_i64])
    );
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
        ScandalFormat::Parquet,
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
            col: FieldId(0),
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

#[derive(Debug)]
struct BrokenSequence;

impl scandal::plan::PlanSequence for BrokenSequence {
    fn region_count(&self) -> usize {
        3
    }
    fn row_count(&self) -> u64 {
        3
    }
    fn dtype(&self) -> &vortex_array::dtype::DType {
        const { &vortex_array::dtype::DType::Null }
    }
    fn child_row_range(&self, index: usize) -> std::ops::Range<u64> {
        index as u64..index as u64 + 1
    }
    fn materialize(
        &self,
        index: usize,
        _: Option<&scandal::plan::ScanQuery>,
    ) -> vortex_error::VortexResult<Arc<scandal::plan::Plan>> {
        if index == 1 {
            vortex_error::vortex_bail!("winner unavailable");
        }
        Ok(scandal::plan::ConstantLeaf::null(self.dtype().clone(), 1).into_plan())
    }
}

#[test]
fn topk_cannot_sort_only_the_successfully_materialized_children() {
    let root = Arc::new(scandal::plan::Plan::Sequence(Arc::new(BrokenSequence)));
    assert!(super::announce::topk_units(&root).is_err());
}
