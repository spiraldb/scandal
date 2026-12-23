//! Exercise DataFusion's actual merge accumulator and inspect its input separately.

use rustc_hash::FxHashSet;
use std::error::Error;
use std::fs;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use scandal_datafusion::{ScandalExec, ScandalFormat, ScandalTableConfig, ScandalTableProvider};
use tempfile::TempDir;

use super::{
    collect_nodes_of_type, format_batches_canonical, make_scandal_ctx, make_vortex_writer_session,
    write_parquet_bytes, write_vortex_bytes,
};

type TestResult<T> = Result<T, Box<dyn Error>>;
const COUNTS: &str = "SELECT COUNT(DISTINCT a), COUNT(DISTINCT b), COUNT(*) FROM t";
const MIXED: &str =
    "SELECT COUNT(DISTINCT a), COUNT(DISTINCT b), COUNT(*), COUNT(a), MIN(a), MAX(b) FROM t";

fn input() -> TestResult<RecordBatch> {
    // Both domains exceed one 65,536-key window, then repeat. Summing per-batch
    // cardinalities is incorrect, as is accumulating only the first or last window.
    let rows = 0_i64..262_157;
    let a = Int64Array::from_iter(
        rows.clone()
            .map(|i| (i % 17 != 0 && i % 99_991 != 0).then_some(i % 70_001 - 35_000)),
    );
    let b = Int64Array::from_iter_values(rows.map(|i| i % 80_021));
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, false),
        ])),
        vec![Arc::new(a), Arc::new(b)],
    )?)
}

async fn check_states(ctx: &SessionContext, batch: &RecordBatch) -> TestResult<()> {
    let plan = ctx.sql(COUNTS).await?.create_physical_plan().await?;
    let scans: Vec<_> = collect_nodes_of_type::<ScandalExec>(&plan)
        .into_iter()
        .filter(|s| s.is_aggregate())
        .collect();
    let [scan] = scans.as_slice() else {
        return Err(format!(
            "Missing partial scan: {}",
            displayable(plan.as_ref()).indent(true)
        )
        .into());
    };
    assert!(scan.streams_partials());
    assert_eq!(scan.output_partitions(), 1);
    let partials = collect(Arc::clone(scan) as _, ctx.task_ctx()).await?;
    check_partials(&partials, batch)
}

fn check_partials(partials: &[RecordBatch], batch: &RecordBatch) -> TestResult<()> {
    assert!(partials.len() >= 3);
    // Overlapping sets can hide a missing or duplicated window. COUNT(*) cannot.
    let rows: i64 = partials
        .iter()
        .map(|partial| partial.column(2).as_primitive::<Int64Type>().value(0))
        .sum();
    assert_eq!(rows, i64::try_from(batch.num_rows())?);
    for col in 0..2 {
        let mut union = FxHashSet::default();
        let mut keys = 0;
        for partial in partials {
            assert_eq!(partial.num_rows(), 1);
            let list = partial.column(col).as_list::<i32>();
            assert!(!list.is_null(0));
            let values = list.value(0);
            let values = values.as_primitive::<Int64Type>();
            assert_eq!(values.null_count(), 0);
            assert!(values.len() <= 65_536 * 2);
            keys += values.len();
            union.extend(values.values().iter().copied());
        }
        let expected = batch.column(col).as_primitive::<Int64Type>();
        assert_eq!(union, expected.iter().flatten().collect::<FxHashSet<_>>());
        assert!(keys > union.len(), "sets should overlap across flushes");
    }
    Ok(())
}

#[tokio::test]
async fn streamed_distinct_only_abandoned_workers_fail_siblings() -> TestResult<()> {
    let batch = input()?;
    let dir = TempDir::new()?;
    let path = dir.path().join("t.parquet");
    fs::write(&path, write_parquet_bytes(&batch, 16_384, &[])?)?;
    let ctx = make_scandal_ctx(2);
    let provider = ScandalTableProvider::try_from_local_paths(
        ScandalFormat::Parquet,
        [path],
        ScandalTableConfig::new(),
    )
    .await?;
    ctx.register_table("t", Arc::new(provider))?;
    let plan = ctx.sql(COUNTS).await?.create_physical_plan().await?;
    let scans: Vec<_> = collect_nodes_of_type::<ScandalExec>(&plan)
        .into_iter()
        .filter(|s| s.is_aggregate())
        .collect();
    let [scan] = scans.as_slice() else {
        return Err("expected one partial scan".into());
    };
    assert!(scan.streams_partials());
    assert_eq!(scan.output_partitions(), 2);

    let mut active = scan.execute(0, ctx.task_ctx())?;
    let mut sibling = scan.execute(1, ctx.task_ctx())?;
    assert!(active.try_next().await?.is_some());
    drop(active);
    assert!(sibling.try_next().await.is_err());
    drop(sibling);

    // Replay the same plan. This time only the unpolled ticket is abandoned.
    let mut survivor = scan.execute(0, ctx.task_ctx())?;
    let unpolled = scan.execute(1, ctx.task_ctx())?;
    let first = survivor.try_next().await?.ok_or("missing replay partial")?;
    drop(unpolled);
    let mut partials = vec![first];
    while let Some(partial) = survivor.try_next().await? {
        partials.push(partial);
    }
    check_partials(&partials, &batch)
}

#[tokio::test]
async fn streamed_distinct_unions_overlapping_sets_and_preserves_scalar_states() -> TestResult<()> {
    let batch = input()?;
    let native = SessionContext::new();
    native.register_batch("t", batch.clone())?;
    let dir = TempDir::new()?;
    for (format, name, bytes) in [
        (
            ScandalFormat::Parquet,
            "t.parquet",
            write_parquet_bytes(&batch, 16_384, &[])?,
        ),
        (
            ScandalFormat::Vortex,
            "t.vortex",
            write_vortex_bytes(&make_vortex_writer_session(), &batch, 16_384)?,
        ),
    ] {
        let path = dir.path().join(name);
        fs::write(&path, bytes)?;
        let provider = Arc::new(
            ScandalTableProvider::try_from_local_paths(format, [path], ScandalTableConfig::new())
                .await?,
        );
        for partitions in [1, 4] {
            let ctx = make_scandal_ctx(partitions);
            ctx.register_table("t", Arc::clone(&provider) as _)?;
            if partitions == 1 {
                check_states(&ctx, &batch).await?;
            }
            for sql in [
                COUNTS.to_owned(),
                "SELECT COUNT(DISTINCT a), COUNT(*) FROM t".to_owned(),
                "SELECT COUNT(DISTINCT a), COUNT(DISTINCT b), SUM(a) FROM t".to_owned(),
                MIXED.to_owned(),
                format!("{MIXED} WHERE b = 0"),
                format!("{MIXED} WHERE b < 0"),
            ] {
                let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
                let scans: Vec<_> = collect_nodes_of_type::<ScandalExec>(&plan)
                    .into_iter()
                    .filter(|s| s.is_aggregate())
                    .collect();
                let finals = collect_nodes_of_type::<AggregateExec>(&plan);
                assert!(
                    matches!(scans.as_slice(), [scan] if scan.streams_partials())
                        && finals.iter().any(|agg| *agg.mode() == AggregateMode::Final),
                    "{name} {sql}: {}",
                    displayable(plan.as_ref()).indent(true)
                );
                if partitions > 1 && sql == COUNTS {
                    assert!(
                        scans[0].output_partitions() > 1,
                        "{name} should exercise a parallel final merge"
                    );
                }
                let actual = collect(plan, ctx.task_ctx()).await?;
                let expected = native.sql(&sql).await?.collect().await?;
                assert_eq!(
                    format_batches_canonical(&actual)?,
                    format_batches_canonical(&expected)?,
                    "{name} {partitions} {sql}"
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn streamed_distinct_declines_unsupported_calls() -> TestResult<()> {
    let dir = TempDir::new()?;
    let path = dir.path().join("t.parquet");
    fs::write(&path, write_parquet_bytes(&input()?, 16_384, &[])?)?;
    let ctx = make_scandal_ctx(1);
    let provider = ScandalTableProvider::try_from_local_paths(
        ScandalFormat::Parquet,
        [path],
        ScandalTableConfig::new(),
    )
    .await?;
    ctx.register_table("t", Arc::new(provider))?;
    for sql in [
        "SELECT COUNT(DISTINCT a + 1), COUNT(DISTINCT b) FROM t",
        "SELECT COUNT(DISTINCT CAST(a AS INT)), COUNT(DISTINCT b) FROM t",
        "SELECT COUNT(DISTINCT a), COUNT(DISTINCT b) FILTER (WHERE b > 5) FROM t",
        "SELECT COUNT(DISTINCT a), COUNT(DISTINCT b) FROM t GROUP BY a % 3",
    ] {
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        assert!(
            collect_nodes_of_type::<ScandalExec>(&plan)
                .into_iter()
                .all(|s| !s.is_aggregate()),
            "{sql}"
        );
    }
    Ok(())
}
