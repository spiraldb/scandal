use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use parquet::arrow::ArrowWriter;
use tempfile::TempDir;

use crate::NextTable;
use crate::exec::NextExec;
use crate::table::Inner;

/// The rows were scanned, and one partition could not convert its share.
#[tokio::test]
async fn every_partition_hears_of_a_failed_export() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("t.parquet");
    let batch = RecordBatch::try_from_iter([("b", Arc::new(Int64Array::from_iter_values(0..70_000)) as ArrayRef)]).unwrap();
    let mut writer = ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let table = NextTable::open([path]).await.unwrap().0;
    // No integer is a list.
    let list = DataType::new_list(DataType::Utf8, false);
    let schema = Arc::new(Schema::new(vec![Field::new("b", list, false)]));
    let table = NextTable(Arc::new(Inner { files: Arc::clone(&table.files), plan: Arc::clone(&table.plan), schema, session: table.session.clone() }));
    let exec = NextExec::try_new(table, vec![0], vec![], None, 2).unwrap();
    let task = SessionContext::new().task_ctx();
    let mut streams = [0, 1].map(|p| exec.execute(p, Arc::clone(&task)).unwrap());
    assert!(streams[0].next().await.unwrap().is_err());
    assert!(streams[1].next().await.unwrap().is_err());
}
