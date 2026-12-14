//! Disjoint zone ranges order the zones, but a single zone may emit several runs.

use std::error::Error;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};
use datafusion::physical_expr::expressions::Column;
use datafusion::prelude::SessionContext;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal_datafusion::{ScandalFormat, ScandalTableConfig, ScandalTableProvider};
use tempfile::TempDir;
use vortex_array::IntoArray;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_buffer::ByteBufferMut;
use vortex_error::VortexError;
use vortex_file::WriteOptionsSessionExt;
use vortex_io::runtime::single::block_on;
use vortex_io::session::RuntimeSessionExt;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;

use super::{
    ScandalExec, SortExec, SortPreservingMergeExec, collect_nodes_of_type, make_scandal_ctx,
    make_vortex_writer_session, plan_contains,
};

async fn check_order(
    format: ScandalFormat,
    paths: Vec<PathBuf>,
    sql: &str,
    expected: &[i64],
) -> Result<(), Box<dyn Error>> {
    let provider = ScandalTableProvider::try_from_local_paths(
        format,
        paths,
        ScandalTableConfig::default().with_cache_metadata(true),
    )
    .await?;
    let ctx = make_scandal_ctx(1);
    ctx.register_table("t", Arc::new(provider))?;
    let first = keys(&ctx, &format!("{sql} LIMIT 1")).await?;
    let full = keys(&ctx, sql).await?;
    let reverse = sql.replace(" ASC", " DESC");
    let backwards = keys(&ctx, &reverse).await?;
    assert!(backwards.iter().rev().eq(expected.iter()), "{reverse}");
    assert_eq!(first, &expected[..1], "{sql} LIMIT 1");
    assert_eq!(full.len(), expected.len(), "{sql}");
    for (row, (got, want)) in full.iter().zip(expected).enumerate() {
        assert_eq!(got, want, "{sql} at row {row}");
    }
    Ok(())
}

async fn keys(ctx: &SessionContext, sql: &str) -> Result<Vec<i64>, Box<dyn Error>> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let scans = collect_nodes_of_type::<ScandalExec>(&plan);
    assert!(
        scans.len() == 1
            && scans[0].order_mode() != scandal::operator::scan::OrderMode::Unordered
            && !plan_contains::<SortExec>(&plan)
            && !plan_contains::<SortPreservingMergeExec>(&plan),
        "expected segmented sort for {sql}: {}",
        datafusion::physical_plan::displayable(plan.as_ref()).indent(true)
    );
    // A later Top-K hint cannot reorder the certified physical input.
    let hinted = scans[0].clone_with_zone_sort_and_partitions(
        scandal::plan::FieldId(0),
        arrow_schema::SortOptions::default(),
        3,
    );
    assert!(hinted.zone_sort_order().is_none());
    assert_eq!(hinted.order_mode(), scans[0].order_mode());
    assert_eq!(hinted.output_partitions(), 1);
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
    let mut out = Vec::new();
    for batch in batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64")?;
        assert_eq!(column.null_count(), 0, "{sql}");
        out.extend_from_slice(column.values());
    }
    Ok(out)
}

fn write_flat(path: &Path, keys: impl Iterator<Item = i64>) -> Result<(), Box<dyn Error>> {
    let k = PrimitiveArray::from_iter(keys).into_array();
    let table = StructArray::from_fields(&[("k", k)])?.into_array();
    let bytes = block_on(|handle| async move {
        let session = make_vortex_writer_session().with_handle(handle);
        let mut out = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(Arc::new(FlatLayoutStrategy::default()))
            .write(&mut out, table.to_array_stream())
            .await?;
        Ok::<_, VortexError>(out.freeze())
    })?;
    fs::write(path, bytes.as_slice())?;
    Ok(())
}

#[tokio::test]
async fn vortex_footer_ranges_do_not_order_batches_within_a_file() -> Result<(), Box<dyn Error>> {
    let tmp = TempDir::new()?;
    let a = tmp.path().join("a.vortex");
    let b = tmp.path().join("b.vortex");
    // Each half is sorted, but the first 8192-row batch starts at 8193.
    write_flat(&a, (8193..=16384).chain(1..=8192))?;
    write_flat(&b, 16385..=32768)?;
    check_order(
        ScandalFormat::Vortex,
        vec![a, b],
        "SELECT k FROM t ORDER BY k ASC",
        &(1..=32768).collect::<Vec<_>>(),
    )
    .await
}

#[tokio::test]
async fn parquet_row_group_ranges_do_not_order_filtered_runs() -> Result<(), Box<dyn Error>> {
    let tmp = TempDir::new()?;
    let path = tmp.path().join("runs.parquet");
    // Only f has page statistics. Pruning its middle page leaves two ascending
    // runs in the first row group, with the smallest key in the second run.
    let mut k = vec![9, 10, 11, 12, 5, 6, 7, 8, 1, 2, 3, 4];
    k.extend(13..=24);
    let mut f = vec![1, 1, 1, 1, 0, 0, 0, 0, 1, 1, 1, 1];
    f.resize(24, 0);
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(Int64Array::from(k)) as ArrayRef),
        ("f", Arc::new(Int64Array::from(f)) as ArrayRef),
    ])?;
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_column_statistics_enabled(ColumnPath::from("k"), EnabledStatistics::Chunk)
        .set_max_row_group_row_count(Some(12))
        .set_data_page_row_count_limit(4)
        .set_write_batch_size(4)
        .build();
    let mut writer = ArrowWriter::try_new(File::create(&path)?, batch.schema(), Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    check_order(
        ScandalFormat::Parquet,
        vec![path],
        "SELECT k FROM t WHERE f = 1 ORDER BY k ASC",
        &[1, 2, 3, 4, 9, 10, 11, 12],
    )
    .await
}

#[tokio::test]
async fn ordered_projection_remaps_every_key_and_rejects_a_missing_key()
-> Result<(), Box<dyn Error>> {
    let tmp = TempDir::new()?;
    let path = tmp.path().join("ties.parquet");
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from(vec![2, 1, 2, 1, 4, 3, 4, 3])) as ArrayRef,
        ),
        (
            "tie",
            Arc::new(Int64Array::from(vec![8, 5, 6, 7, 1, 4, 3, 2])) as ArrayRef,
        ),
    ])?;
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_max_row_group_row_count(Some(4))
        .build();
    let mut writer = ArrowWriter::try_new(File::create(&path)?, batch.schema(), Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    let provider = ScandalTableProvider::try_from_local_paths(
        ScandalFormat::Parquet,
        vec![path],
        ScandalTableConfig::default().with_cache_metadata(true),
    )
    .await?;
    let ctx = make_scandal_ctx(1);
    ctx.register_table("t", Arc::new(provider))?;
    let plan = ctx
        .sql("SELECT k, tie FROM t ORDER BY k ASC, tie DESC")
        .await?
        .create_physical_plan()
        .await?;
    let scans = collect_nodes_of_type::<ScandalExec>(&plan);
    assert_eq!(scans.len(), 1);
    assert!(
        scans[0]
            .clone_with_projection_and_row_address(vec![0], false)
            .is_err()
    );
    let projected = scans[0].clone_with_projection_and_row_address(vec![1, 0], false)?;
    let ordering = projected
        .output_ordering()
        .ok_or("lost physical sort order")?;
    let slots = ordering
        .iter()
        .map(|key| {
            let col = (key.expr.as_ref() as &dyn std::any::Any)
                .downcast_ref::<Column>()
                .ok_or("expected column")?;
            Ok::<_, &'static str>((col.index(), key.options.descending))
        })
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(slots, [(1, false), (0, true)]);
    let batches = datafusion::physical_plan::collect(Arc::new(projected), ctx.task_ctx()).await?;
    let mut rows = Vec::new();
    for batch in &batches {
        let col = |i| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected i64")
        };
        rows.extend(
            col(0)?
                .values()
                .iter()
                .copied()
                .zip(col(1)?.values().iter().copied()),
        );
    }
    assert_eq!(
        rows,
        [
            (7, 1),
            (5, 1),
            (8, 2),
            (6, 2),
            (4, 3),
            (2, 3),
            (3, 4),
            (1, 4)
        ]
    );
    Ok(())
}
