use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use parquet::arrow::ArrowWriter;
use tempfile::TempDir;

use crate::NextTable;
use crate::exec::NextExec;

/// The rows were scanned, and one partition could not convert its share.
#[tokio::test]
async fn every_partition_hears_of_a_failed_export() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("t.parquet");
    let batch = RecordBatch::try_from_iter([("b", Arc::new(Int64Array::from_iter_values(0..70_000)) as ArrayRef)]).unwrap();
    let mut writer = ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut table = NextTable::open([path]).await.unwrap();
    // No integer is a list.
    let list = DataType::new_list(DataType::Utf8, false);
    let schema = Arc::new(Schema::new(vec![Field::new("b", list, false)]));
    Arc::get_mut(&mut table.0).unwrap().schema = schema;
    let exec = NextExec::try_new(table, vec![0], vec![], None, 2).unwrap();
    let task = SessionContext::new().task_ctx();
    let mut streams = [0, 1].map(|p| exec.execute(p, Arc::clone(&task)).unwrap());
    assert!(streams[0].next().await.unwrap().is_err());
    assert!(streams[1].next().await.unwrap().is_err());
}

/// A filtered key alone fits the byte budget for a broadcast join, even though the
/// estimated row count exceeds DataFusion's fallback threshold.
#[tokio::test]
async fn narrow_build_side_can_be_collected() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("keys.parquet");
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(Int64Array::from_iter_values(0..1_000_000)) as ArrayRef),
        ("v", Arc::new(Int64Array::from_iter_values(0..1_000_000)) as ArrayRef),
    ]).unwrap();
    let mut writer = ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(8));
    ctx.register_table("t", Arc::new(NextTable::open([path]).await.unwrap())).unwrap();
    let plan = ctx.sql("SELECT b.v FROM t a JOIN t b ON a.k = b.k WHERE a.v = 17")
        .await.unwrap().create_physical_plan().await.unwrap();
    let plan = displayable(plan.as_ref()).indent(false).to_string();
    assert!(plan.contains("HashJoinExec: mode=CollectLeft"), "{plan}");
}

#[tokio::test]
async fn row_fetch_restores_winner_order_across_files() {
    let dir = TempDir::new().unwrap();
    let paths = [0, 1].map(|file| {
        let path = dir.path().join(format!("{file}.parquet"));
        let batch = RecordBatch::try_from_iter(["k", "a", "b", "c", "d"].map(|name| {
            let values = (0..70_000).map(|i| i * 2 + file);
            (name, Arc::new(Int64Array::from_iter_values(values)) as ArrayRef)
        })).unwrap();
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        path
    });
    let state = crate::register_rules(SessionStateBuilder::new().with_default_features());
    let ctx = SessionContext::new_with_state(state.build());
    ctx.register_table("t", Arc::new(NextTable::open(paths).await.unwrap())).unwrap();
    let plan = ctx.sql("SELECT * FROM t WHERE k < 130000 ORDER BY k DESC LIMIT 10")
        .await.unwrap().create_physical_plan().await.unwrap();
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(text.contains("ScandalProbeHydrateExec"), "{text}");
    let result = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(result.len(), 1);
    for column in result[0].columns() {
        let ids = column.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ids.values().as_ref(), (129990..130000).rev().collect::<Vec<i64>>());
    }
}

#[tokio::test]
async fn a_limit_on_final_groups_allows_local_reduction() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("groups.parquet");
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(Int64Array::from_iter_values((0..140_000).map(|i| i % 10))) as ArrayRef),
        ("s", Arc::new(StringArray::from_iter_values(["a", "b"].into_iter().cycle().take(140_000)))),
    ]).unwrap();
    let mut writer = ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let config = SessionConfig::new().with_target_partitions(2);
    let state = crate::register_rules(SessionStateBuilder::new().with_config(config).with_default_features());
    let ctx = SessionContext::new_with_state(state.build());
    ctx.register_table("t", Arc::new(NextTable::open([path]).await.unwrap())).unwrap();
    for order in ["", "ORDER BY k, s"] {
        let sql = format!("SELECT k, s, count(*) FROM t GROUP BY k, s {order} LIMIT 3");
        let plan = ctx.sql(&sql).await.unwrap().create_physical_plan().await.unwrap();
        let text = displayable(plan.as_ref()).indent(false).to_string();
        assert!(text.contains("emit=group_by") && text.contains("FinalPartitioned"), "{text}");
        let result = collect(plan, ctx.task_ctx()).await.unwrap();
        assert_eq!(result.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        for batch in result {
            let counts = batch.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
            assert!(counts.iter().all(|count| count == Some(14_000)));
        }
    }
}
