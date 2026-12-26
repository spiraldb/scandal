#[path = "../../scandal-next/tests/support/host_aggregates.rs"]
mod cases;

use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use scandal_next_datafusion::{NextTable, register_rules};
use tempfile::tempdir;

async fn query(ctx: &SessionContext, sql: &str, pushed: &mut usize) -> cases::Answer {
    let plan = ctx.sql(sql).await.map_err(|e|e.to_string())?
        .create_physical_plan().await.map_err(|e|e.to_string())?;
    let desc = displayable(plan.as_ref()).indent(false).to_string();
    *pushed += usize::from(desc.contains("emit=aggregate") || desc.contains("emit=group_by"));
    let types = plan.schema().fields().iter().map(|f|format!("{:?}",f.data_type()).replace("Utf8View","Utf8")).collect::<Vec<_>>();
    let mut rows = vec![];
    for batch in collect(plan, ctx.task_ctx()).await.map_err(|e|e.to_string())? {
        for row in 0..batch.num_rows() {
            rows.push(batch.columns().iter().map(|a| {
                match ScalarValue::try_from_array(a,row).unwrap() {
                    ScalarValue::Float64(Some(x)) => format!("{x:.12e}"),
                    value => format!("{value:?}").replace("Utf8View(", "Utf8("),
                }
            }).collect::<Vec<_>>());
        }
    }
    rows.sort();
    Ok((types.join(","), rows))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_aggregates() {
    let dir = tempdir().unwrap();
    let mut failures = 0;
    let mut errors = 0;
    let mut pushed = 0;
    for seed in 0..100 {
        let path = dir.path().join(format!("{seed}.parquet"));
        let batch = cases::input(seed, &path);
        let config = SessionConfig::new().with_target_partitions(if seed%2 == 0 { 1 } else { 4 });
        let native = SessionContext::new_with_config(config.clone());
        let next = SessionContext::new_with_state(register_rules(
            SessionStateBuilder::new().with_config(config).with_default_features()).build());
        native.register_table("t", Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap())).unwrap();
        next.register_table("t", Arc::new(NextTable::open([path]).await.unwrap())).unwrap();
        for (j,sql) in cases::queries(seed, false).iter().enumerate() {
            let expected = query(&native,sql,&mut 0).await;
            let actual = query(&next,sql,&mut pushed).await;
            errors += usize::from(expected.is_err() && actual.is_err());
            if !cases::compare(seed*50+j, sql, expected, actual) { failures += 1; }
        }
    }
    eprintln!("5000 comparisons, {errors} both errored, {pushed} pushed");
    assert_eq!(failures, 0);
}

#[tokio::test]
async fn in_place_refresh_must_not_mix_snapshots() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("refreshed.parquet");
    cases::replace(&path,10);
    let next = SessionContext::new_with_state(register_rules(
        SessionStateBuilder::new().with_default_features()).build());
    next.register_table("t", Arc::new(NextTable::open([&path]).await.unwrap())).unwrap();
    cases::replace(&path,20);
    let native = SessionContext::new();
    native.register_parquet("t",path.to_str().unwrap(),ParquetReadOptions::default()).await.unwrap();
    let sql = "select max(x),sum(x) from t";
    let (_,fresh) = query(&native,sql,&mut 0).await.unwrap();
    if let Ok((_,rows)) = query(&next,sql,&mut 0).await {
        assert!(rows == [["Int64(11)","Int64(210000)"]] || rows == fresh, "{rows:?}, fresh {fresh:?}");
    }
}
