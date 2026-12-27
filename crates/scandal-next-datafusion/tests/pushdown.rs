#![cfg_attr(
    test,
    allow(
        clippy::clone_on_ref_ptr,
        clippy::expect_used,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Projection and dynamic-filter pushdown parity against DataFusion's native answer.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, ListArray, RecordBatch, StringArray};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::projection::ProjectionExpr;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scandal_next_datafusion::{NextExec, NextTable, register_rules};
use tempfile::TempDir;

fn probe_batch(from: i64, rows: i64) -> RecordBatch {
    let k: Int64Array = (from..from + rows)
        .map(|i| (i % 13 != 0).then_some(i))
        .collect();
    let x: Int64Array = (from..from + rows)
        .map(|i| (i % 7 != 0).then_some(i * 3))
        .collect();
    let s = StringArray::from_iter(
        (from..from + rows).map(|i| (i % 17 != 0).then(|| format!("val_{}", i % 53))),
    );
    let xs =
        ListArray::from_iter_primitive::<Int64Type, _, _>((from..from + rows).map(|i| {
            match i % 9 {
                0 => None,
                1 => Some(vec![]),
                2 => Some(vec![Some(i % 5), None]),
                _ => Some(vec![Some(i % 5), Some((i + 2) % 7)]),
            }
        }));
    RecordBatch::try_from_iter_with_nullable([
        ("k", Arc::new(k) as ArrayRef, true),
        ("x", Arc::new(x), true),
        ("s", Arc::new(s), true),
        ("xs", Arc::new(xs), true),
    ])
    .unwrap()
}

fn write_probe_files(
    dir: &TempDir,
    files: usize,
    rows_per_file: i64,
) -> (Vec<PathBuf>, Vec<RecordBatch>) {
    let batches: Vec<_> = (0..files as i64)
        .map(|f| probe_batch(f * rows_per_file, rows_per_file))
        .collect();
    let paths = batches
        .iter()
        .enumerate()
        .map(|(i, batch)| {
            let path = dir.path().join(format!("probe_{i}.parquet"));
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(4_000))
                .set_data_page_row_count_limit(1_000)
                .set_write_batch_size(500)
                .build();
            let mut writer = ArrowWriter::try_new(
                std::fs::File::create(&path).unwrap(),
                batch.schema(),
                Some(props),
            )
            .unwrap();
            writer.write(batch).unwrap();
            writer.close().unwrap();
            path
        })
        .collect();
    (paths, batches)
}

fn build_batch() -> RecordBatch {
    let bk = Int64Array::from(vec![
        Some(93_001),
        Some(93_002),
        Some(93_013),
        Some(94_500),
        None,
        Some(-50),
        Some(500_000),
    ]);
    let bv = Int64Array::from(vec![
        Some(10),
        None,
        Some(30),
        Some(40),
        Some(50),
        Some(60),
        Some(70),
    ]);
    RecordBatch::try_from_iter_with_nullable([
        ("bk", Arc::new(bk) as ArrayRef, true),
        ("bv", Arc::new(bv), true),
    ])
    .unwrap()
}

fn write_build_file(dir: &TempDir) -> (PathBuf, RecordBatch) {
    let batch = build_batch();
    let path = dir.path().join("build.parquet");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    (path, batch)
}

fn probe_scan(plan: &Arc<dyn ExecutionPlan>, marker: &str) -> Arc<dyn ExecutionPlan> {
    fn find(plan: &Arc<dyn ExecutionPlan>, marker: &str) -> Option<Arc<dyn ExecutionPlan>> {
        if plan.is::<NextExec>() && format!("{plan:?}").contains(marker) {
            return Some(Arc::clone(plan));
        }
        plan.children().into_iter().find_map(|c| find(c, marker))
    }
    find(plan, marker).unwrap_or_else(|| {
        panic!(
            "missing probe NextExec with {marker} in:\n{}",
            displayable(plan.as_ref()).indent(true)
        )
    })
}

async fn run_formatted(ctx: &SessionContext, sql: &str) -> String {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn computed_projection_pushes_with_dynamic_filter_limit_and_residual() {
    let dir = TempDir::new().unwrap();
    let (probe_paths, probe_batches) = write_probe_files(&dir, 3, 32_000);
    let (build_path, build_data) = write_build_file(&dir);

    for partitions in [1, 4] {
        let config = SessionConfig::new().with_target_partitions(partitions);
        let state = register_rules(
            SessionStateBuilder::new()
                .with_config(config.clone())
                .with_default_features(),
        )
        .build();
        let ours = SessionContext::new_with_state(state);
        let oracle = SessionContext::new_with_config(config);

        let probe_table = NextTable::open(probe_paths.clone()).await.unwrap();
        let build_table = NextTable::open([build_path.clone()]).await.unwrap();
        ours.register_table("p", Arc::new(probe_table)).unwrap();
        ours.register_table("b", Arc::new(build_table)).unwrap();

        oracle
            .register_table(
                "p",
                Arc::new(
                    MemTable::try_new(probe_batches[0].schema(), vec![probe_batches.clone()])
                        .unwrap(),
                ),
            )
            .unwrap();
        oracle
            .register_table(
                "b",
                Arc::new(
                    MemTable::try_new(build_data.schema(), vec![vec![build_data.clone()]]).unwrap(),
                ),
            )
            .unwrap();

        // Direct `try_swapping_with_projection` on a `NextExec` that ALREADY carries a dynamic
        // filter (`!self.dynamic.is_empty()`): take the join's probe `NextExec(dynamic=[...])`,
        // wrap it in `ProjectionExec(k + x AS total)`, and verify `try_swapping_with_projection`
        // fuses `emit=project` while preserving `dynamic=[DynamicFilter]` and reading both `k` and `x`.
        let join_plan = ours
            .sql("SELECT p.k, p.x FROM b JOIN p ON b.bk = p.k")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let dyn_arc = probe_scan(&join_plan, "dynamic=[DynamicFilter");
        let proj = ProjectionExec::try_new(
            vec![ProjectionExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("k", 0)),
                    datafusion::logical_expr::Operator::Plus,
                    Arc::new(Column::new("x", 1)),
                )),
                "total",
            )],
            Arc::clone(&dyn_arc),
        )
        .unwrap();
        let swapped = dyn_arc
            .try_swapping_with_projection(&proj)
            .unwrap()
            .expect("projection must swap into NextExec despite existing dynamic filter");
        let swapped_text = displayable(swapped.as_ref()).indent(false).to_string();
        assert!(
            swapped_text.contains("emit=project")
                && swapped_text.contains("dynamic=[DynamicFilter"),
            "expected emit=project + dynamic filter on swapped scan:\n{swapped_text}"
        );
        let _ = datafusion::physical_plan::collect(Arc::clone(&join_plan), ours.task_ctx())
            .await
            .unwrap();
        let swapped_batches =
            datafusion::physical_plan::collect(Arc::clone(&swapped), ours.task_ctx())
                .await
                .unwrap();
        let swapped_rows: usize = swapped_batches.iter().map(RecordBatch::num_rows).sum();
        assert!(
            swapped_rows > 0 && swapped_rows < 32_000,
            "expected dynamic filter on swapped scan to prune row groups, got {swapped_rows} rows"
        );

        // Inner LIMIT on probe subquery with computed projection:
        // on 1 partition `ProjectionExec` directly wraps `NextExec(limit=500)` and fuses `emit=project`;
        // dynamic filter must NOT cross the inner limit.
        let inner_limit_sql = "SELECT b.bv, p_sub.cmp, p_sub.key_alias FROM b JOIN \
            (SELECT (x > 100 AND s IS NOT NULL) AS cmp, k AS key_alias FROM p LIMIT 500) p_sub \
            ON b.bk = p_sub.key_alias ORDER BY p_sub.key_alias";
        let inner_limit_plan = ours
            .sql(inner_limit_sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let inner_limit_text = displayable(inner_limit_plan.as_ref())
            .indent(false)
            .to_string();
        assert!(
            inner_limit_text.contains("limit=500")
                && (partitions > 1 || inner_limit_text.contains("emit=project"))
                && !inner_limit_text.lines().any(|line| {
                    line.contains("NextExec") && line.contains("dynamic=[DynamicFilter")
                }),
            "dynamic filter must not cross inner limit:\n{inner_limit_text}"
        );
        if partitions == 1 {
            assert_eq!(
                run_formatted(&ours, inner_limit_sql).await,
                run_formatted(&oracle, inner_limit_sql).await,
                "{inner_limit_sql}"
            );
        } else {
            let ordered_inner_limit_sql = "SELECT b.bv, p_sub.cmp, p_sub.key_alias FROM b JOIN \
                (SELECT (x > 100 AND s IS NOT NULL) AS cmp, k AS key_alias FROM p WHERE k >= 92800 ORDER BY k LIMIT 500) p_sub \
                ON b.bk = p_sub.key_alias ORDER BY p_sub.key_alias";
            assert_eq!(
                run_formatted(&ours, ordered_inner_limit_sql).await,
                run_formatted(&oracle, ordered_inner_limit_sql).await,
                "{ordered_inner_limit_sql}"
            );
        }

        // Residual / unsupported filter + limit: must NOT cut rows early.
        let residual_limit_sql = "SELECT cmp, k FROM (SELECT x > 100 AS cmp, k, s FROM p WHERE k > 90000 AND md5(s) < '8') ORDER BY k LIMIT 15";
        let residual_plan = ours
            .sql(residual_limit_sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let residual_text = displayable(residual_plan.as_ref())
            .indent(false)
            .to_string();
        assert!(
            residual_text.contains("FilterExec")
                && !residual_text
                    .lines()
                    .any(|l| l.contains("NextExec") && l.contains("limit=")),
            "scan below residual filter must not cut rows early:\n{residual_text}"
        );
        assert_eq!(
            run_formatted(&ours, residual_limit_sql).await,
            run_formatted(&oracle, residual_limit_sql).await,
            "{residual_limit_sql}"
        );

        // Inexact pushed filter (`has_residual == true`): narrowing projection keeping the residual's
        // column `d` swaps below `FilterExec` into `NextExec(emit=project)`, and `limit` is refused
        // below the inexact filter.
        let dec_data = oracle
            .sql(
                "SELECT cast(k as bigint) AS k, cast(x as bigint) AS x, \
                 cast(d as decimal(38, 2)) AS d \
                 FROM (VALUES (1, 200, 10), (2, 50, 20), (3, 300, 30), (4, 400, 40)) v(k, x, d)",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let dec_path = dir.path().join(format!("dec_{partitions}.parquet"));
        let mut dec_writer = ArrowWriter::try_new(
            std::fs::File::create(&dec_path).unwrap(),
            dec_data[0].schema(),
            None,
        )
        .unwrap();
        for batch in &dec_data {
            dec_writer.write(batch).unwrap();
        }
        dec_writer.close().unwrap();
        ours.register_table(
            "dec_t",
            Arc::new(NextTable::open([dec_path]).await.unwrap()),
        )
        .unwrap();
        oracle
            .register_table(
                "dec_t",
                Arc::new(MemTable::try_new(dec_data[0].schema(), vec![dec_data]).unwrap()),
            )
            .unwrap();

        let inexact_sql =
            "SELECT k + x AS total, d FROM dec_t WHERE CAST(d AS DOUBLE) >= 1e20 ORDER BY total";
        let inexact_plan = ours
            .sql(inexact_sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let inexact_text = displayable(inexact_plan.as_ref()).indent(false).to_string();
        assert!(
            inexact_text.contains("emit=project") && inexact_text.contains("FilterExec"),
            "expected emit=project below inexact residual FilterExec:\n{inexact_text}"
        );
        assert_eq!(
            run_formatted(&ours, inexact_sql).await,
            run_formatted(&oracle, inexact_sql).await,
            "{inexact_sql}"
        );

        let inexact_limit_sql = "SELECT count(*) FROM (SELECT k + x AS total, d FROM dec_t WHERE CAST(d AS DOUBLE) >= 1e20 LIMIT 2)";
        let inexact_limit_plan = ours
            .sql(inexact_limit_sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let inexact_limit_text = displayable(inexact_limit_plan.as_ref())
            .indent(false)
            .to_string();
        assert!(
            inexact_limit_text.contains("FilterExec")
                && !inexact_limit_text
                    .lines()
                    .any(|l| l.contains("NextExec") && l.contains("limit=")),
            "inexact filter with limit must not push limit into scan:\n{inexact_limit_text}"
        );
        assert_eq!(
            run_formatted(&ours, inexact_limit_sql).await,
            run_formatted(&oracle, inexact_limit_sql).await,
            "{inexact_limit_sql}"
        );
    }
}
