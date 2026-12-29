#![cfg_attr(
    test,
    allow(
        clippy::tests_outside_test_module,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use parquet::arrow::ArrowWriter;
use scandal_datafusion::{ScandalFormat, ScandalTableConfig, ScandalTableProvider};
use scandal_next_datafusion::{NextTable, register_rules};
use tempfile::tempdir;

#[tokio::test]
async fn fallible_filters_match_datafusion() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let path = dir.path().join("conditions.parquet");
    let batch = RecordBatch::try_from_iter([
        (
            "x",
            Arc::new(Int64Array::from_iter_values((0..8192).map(|i| i % 3))) as ArrayRef,
        ),
        (
            "s",
            Arc::new(StringArray::from_iter_values(
                (0..8192).map(|i| if i % 3 == 0 { "bad" } else { "2" }),
            )),
        ),
    ])?;
    let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    let ctx = SessionContext::new_with_state(
        register_rules(SessionStateBuilder::new().with_default_features()).build(),
    );
    ctx.register_batch("native", batch)?;
    ctx.register_table(
        "present",
        Arc::new(
            ScandalTableProvider::try_from_local_paths(
                ScandalFormat::Parquet,
                [path.clone()],
                ScandalTableConfig::default(),
            )
            .await?,
        ),
    )?;
    ctx.register_table(
        "next_scan",
        Arc::new(NextTable::open([path], scandal_next_formats::defaults()).await?),
    )?;
    for (condition, fails) in [
        ("1 / x > 0", true),
        ("CAST(s AS INTEGER) > 0", true),
        ("CASE WHEN x = 0 THEN false ELSE 1 / x > 0 END", false),
        (
            "CASE WHEN s = 'bad' THEN false ELSE CAST(s AS INTEGER) > 0 END",
            false,
        ),
    ] {
        let mut reference = None;
        for table in ["native", "present", "next_scan"] {
            let sql = format!("SELECT count(*) AS n FROM {table} WHERE {condition}");
            let result = ctx.sql(&sql).await?.collect().await;
            assert_eq!(result.is_err(), fails, "{sql} {result:?}");
            if !fails {
                let rows = pretty_format_batches(&result?)?.to_string();
                assert_eq!(reference.get_or_insert(rows.clone()), &rows, "{sql}");
            }
        }
    }
    Ok(())
}
