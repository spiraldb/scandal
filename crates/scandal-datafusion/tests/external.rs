#![cfg_attr(
    test,
    allow(
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
use std::fs::File;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::common::Result;
use datafusion::prelude::SessionContext;
use parquet::arrow::ArrowWriter;
use scandal_datafusion::register_table_functions;

#[tokio::test]
async fn external_tables_share_the_format_registry() -> Result<()> {
    let ctx = SessionContext::new();
    let formats = scandal_formats::defaults();
    register_table_functions(&ctx, formats.clone())?;
    for (name, _) in formats.functions().unwrap() {
        assert!(
            ctx.table_factory(&format!("SCANDAL_{}", name.to_uppercase()))
                .is_some()
        );
    }
    let dir = tempfile::tempdir()?;
    for id in [1, 2] {
        let part = dir.path().join(format!("part={id}"));
        std::fs::create_dir(&part)?;
        let batch = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(vec![id, id + 1])) as ArrayRef,
        )])?;
        let mut writer = ArrowWriter::try_new(
            File::create(part.join("data.parquet"))?,
            batch.schema(),
            None,
        )?;
        writer.write(&batch)?;
        writer.close()?;
    }
    let root = dir.path().display();
    ctx.sql(&format!("create external table t stored as scandal_parquet partitioned by (part bigint) location '{root}/' options ('filename' 'path', 'position' 'p')")).await?;
    let batches = ctx
        .sql("select x from t where part=1 and p=1 and path like '%part=1/data.parquet'")
        .await?
        .collect()
        .await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(
        batches
            .iter()
            .find(|b| b.num_rows() > 0)
            .unwrap()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
    assert!(ctx.sql(&format!("create external table bad stored as scandal_parquet location '{root}/' options ('typo' 'x')")).await.is_err());
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../scandal-iceberg/tests/data/address"
    );
    ctx.sql(&format!("create external table snap stored as scandal_iceberg location '{path}' options ('snapshot_id' '10')")).await?;
    let batches = ctx
        .sql("select x from snap where x=14")
        .await?
        .collect()
        .await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    Ok(())
}
