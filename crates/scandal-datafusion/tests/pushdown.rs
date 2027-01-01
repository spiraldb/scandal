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
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scandal_datafusion::{
    ScandalExec, ScandalTable, register_rules, register_rules_with_aggregates,
};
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
        if plan.is::<ScandalExec>() && format!("{plan:?}").contains(marker) {
            return Some(Arc::clone(plan));
        }
        plan.children().into_iter().find_map(|c| find(c, marker))
    }
    find(plan, marker).unwrap_or_else(|| {
        panic!(
            "missing probe ScandalExec with {marker} in:\n{}",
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

        let probe_table = ScandalTable::open(probe_paths.clone(), scandal_formats::defaults())
            .await
            .unwrap();
        let build_table = ScandalTable::open([build_path.clone()], scandal_formats::defaults())
            .await
            .unwrap();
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

        // Direct `try_swapping_with_projection` on a `ScandalExec` that ALREADY carries a dynamic
        // filter (`!self.dynamic.is_empty()`): take the join's probe `ScandalExec(dynamic=[...])`,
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
            .expect("projection must swap into ScandalExec despite existing dynamic filter");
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
        // on 1 partition `ProjectionExec` directly wraps `ScandalExec(limit=500)` and fuses `emit=project`;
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
                    line.contains("ScandalExec") && line.contains("dynamic=[DynamicFilter")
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
                    .any(|l| l.contains("ScandalExec") && l.contains("limit=")),
            "scan below residual filter must not cut rows early:\n{residual_text}"
        );
        assert_eq!(
            run_formatted(&ours, residual_limit_sql).await,
            run_formatted(&oracle, residual_limit_sql).await,
            "{residual_limit_sql}"
        );

        // Inexact pushed filter (`has_residual == true`): narrowing projection keeping the residual's
        // column `d` swaps below `FilterExec` into `ScandalExec(emit=project)`, and `limit` is refused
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
            Arc::new(
                ScandalTable::open([dec_path], scandal_formats::defaults())
                    .await
                    .unwrap(),
            ),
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
                    .any(|l| l.contains("ScandalExec") && l.contains("limit=")),
            "inexact filter with limit must not push limit into scan:\n{inexact_limit_text}"
        );
        assert_eq!(
            run_formatted(&ours, inexact_limit_sql).await,
            run_formatted(&oracle, inexact_limit_sql).await,
            "{inexact_limit_sql}"
        );

        // Hash-join dynamic filter remapping through pushed projection (`emit=project`):
        // - without limit, with outer limit, with nulls (`IS NOT DISTINCT FROM`), renamed &
        //   reordered columns, same column projected twice, computed join key, and
        //   mixed plain + computed join keys across two joins.
        let full_plan = ours
            .sql("SELECT x > 10 AS cmp, k FROM p")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let _ = collect(Arc::clone(&full_plan), ours.task_ctx())
            .await
            .unwrap();
        let full_stats = probe_scan(&full_plan, "emit=project")
            .downcast_ref::<ScandalExec>()
            .unwrap()
            .stats()
            .unwrap();
        assert_eq!(full_stats.files_visited, 3);

        let projected_cases: &[(&str, bool)] = &[
            (
                "SELECT b.bv, p_sub.cmp, p_sub.key_alias \
                 FROM b JOIN (SELECT x > 100 AS cmp, k AS key_alias FROM p) p_sub \
                 ON b.bk = p_sub.key_alias \
                 ORDER BY p_sub.key_alias",
                true,
            ),
            (
                "SELECT b.bv, p_sub.k1, p_sub.cmp, p_sub.k2 \
                 FROM b JOIN (SELECT k AS k1, x > 100 AS cmp, k AS k2 FROM p) p_sub \
                 ON b.bk = p_sub.k2 \
                 ORDER BY p_sub.k1",
                true,
            ),
            (
                "SELECT b.bv, p_sub.cmp, p_sub.key_alias \
                 FROM b JOIN (SELECT x > 100 AS cmp, k AS key_alias FROM p) p_sub \
                 ON b.bk = p_sub.key_alias \
                 ORDER BY p_sub.key_alias LIMIT 2",
                true,
            ),
            (
                "SELECT b.bk, b.bv, count(*) AS n, count(p_sub.cmp) AS non_null_cmp \
                 FROM b JOIN (SELECT x > 100 AS cmp, k AS key_alias FROM p) p_sub \
                 ON b.bk IS NOT DISTINCT FROM p_sub.key_alias \
                 GROUP BY b.bk, b.bv ORDER BY b.bk NULLS FIRST",
                false,
            ),
            (
                "SELECT b.bk, p_sub.shifted \
                 FROM b JOIN (SELECT k + x AS shifted FROM p) p_sub \
                 ON b.bk = p_sub.shifted \
                 ORDER BY b.bk",
                false,
            ),
            (
                "SELECT b.bv, p_sub.cmp, p_sub.key_alias \
                 FROM b \
                 JOIN (SELECT x > 100 AS cmp, k AS key_alias FROM p) p_sub \
                 ON b.bk = p_sub.key_alias \
                 JOIN (VALUES (true), (false)) AS c(ck) \
                 ON p_sub.cmp = c.ck \
                 ORDER BY p_sub.key_alias",
                true,
            ),
        ];

        for &(sql, expect_pruned) in projected_cases {
            let plan = ours
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let text = displayable(plan.as_ref()).indent(false).to_string();
            assert!(text.contains("emit=project"), "{sql}\n{text}");
            if expect_pruned || sql.contains("p_sub.shifted") {
                assert!(
                    text.lines().any(|line| line.contains("emit=project")
                        && line.contains("dynamic=[DynamicFilter")),
                    "expected dynamic filter on projected scan for {sql}:\n{text}"
                );
            }

            let batches = collect(Arc::clone(&plan), ours.task_ctx()).await.unwrap();
            let actual = pretty_format_batches(&batches).unwrap().to_string();
            let expected = run_formatted(&oracle, sql).await;
            assert_eq!(
                actual, expected,
                "mismatch on {partitions} partitions for:\n{sql}"
            );

            if expect_pruned {
                let stats = probe_scan(&plan, "emit=project")
                    .downcast_ref::<ScandalExec>()
                    .unwrap()
                    .stats()
                    .unwrap();
                assert!(
                    stats.reads < full_stats.reads
                        && stats.bytes_read < full_stats.bytes_read
                        && stats.pages_decoded < full_stats.pages_decoded,
                    "expected row groups/files skipped for {sql}: {stats:?} vs full {full_stats:?}"
                );
                #[cfg(feature = "counts")]
                assert!(
                    stats.rows_decoded.iter().sum::<u64>() < 32_000,
                    "expected most row groups skipped for {sql}, decoded {:?}",
                    stats.rows_decoded
                );
            }
        }

        // Unnest with a hash join: dynamic filter arrives on parent key `k` and skips groups/files,
        // while a dynamic filter on the unnested element `elem` is left out.
        let full_unnest_plan = ours
            .sql("SELECT k, unnest(xs) AS elem FROM p")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let _ = collect(Arc::clone(&full_unnest_plan), ours.task_ctx())
            .await
            .unwrap();
        let full_unnest_stats = probe_scan(&full_unnest_plan, "emit=unnest")
            .downcast_ref::<ScandalExec>()
            .unwrap()
            .stats()
            .unwrap();

        let unnest_cases: &[(&str, bool)] = &[
            (
                "SELECT b.bv, u.elem, u.k_alias, u.k_dup \
                 FROM b JOIN (SELECT unnest(xs) AS elem, k AS k_alias, k AS k_dup FROM p) u \
                 ON b.bk = u.k_alias \
                 ORDER BY u.k_alias, u.elem NULLS FIRST",
                true,
            ),
            (
                "SELECT keys.ek, count(*) \
                 FROM (VALUES (1), (3)) AS keys(ek) \
                 JOIN (SELECT k, unnest(xs) AS elem FROM p WHERE k >= 95990) u \
                 ON keys.ek = u.elem \
                 GROUP BY keys.ek ORDER BY keys.ek",
                false,
            ),
        ];

        for &(sql, expect_dynamic_on_parent) in unnest_cases {
            let plan = ours
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let text = displayable(plan.as_ref()).indent(false).to_string();
            assert!(text.contains("emit=unnest"), "{sql}\n{text}");
            let has_dyn = text.lines().any(|line| {
                line.contains("emit=unnest") && line.contains("dynamic=[DynamicFilter")
            });
            assert_eq!(
                has_dyn, expect_dynamic_on_parent,
                "unexpected dynamic filter attachment for {sql}:\n{text}"
            );

            let batches = collect(Arc::clone(&plan), ours.task_ctx()).await.unwrap();
            let actual = pretty_format_batches(&batches).unwrap().to_string();
            let expected = run_formatted(&oracle, sql).await;
            assert_eq!(
                actual, expected,
                "unnest mismatch on {partitions} partitions:\n{sql}"
            );

            if expect_dynamic_on_parent {
                let stats = probe_scan(&plan, "emit=unnest")
                    .downcast_ref::<ScandalExec>()
                    .unwrap()
                    .stats()
                    .unwrap();
                assert!(
                    stats.reads < full_unnest_stats.reads
                        && stats.bytes_read < full_unnest_stats.bytes_read
                        && stats.pages_decoded < full_unnest_stats.pages_decoded,
                    "expected row groups/files skipped on unnest join: {stats:?} vs full {full_unnest_stats:?}"
                );
                #[cfg(feature = "counts")]
                assert!(
                    stats.rows_decoded.iter().sum::<u64>() < 32_000,
                    "expected most row groups skipped on unnest join, decoded {:?}",
                    stats.rows_decoded
                );
            }
        }
    }
}

#[test]
fn topk_rule_is_registered_at_most_once() {
    for (enabled, repeats) in [(false, 1), (true, 1), (true, 2)] {
        let mut builder = SessionStateBuilder::new().with_default_features();
        for _ in 0..repeats {
            builder = register_rules_with_aggregates(builder, enabled);
        }
        let state = builder.build();
        let count = state
            .physical_optimizers()
            .iter()
            .filter(|rule| rule.name() == "scandal_topn")
            .count();
        assert_eq!(count, 1, "enabled={enabled}, repeats={repeats}");
    }
}

#[path = "pushdown/nested.rs"]
mod nested;
#[path = "pushdown/payload.rs"]
mod payload;
#[path = "pushdown/stats.rs"]
mod stats;

#[tokio::test]
async fn tuple_join_probes_literal_pairs_inside_the_scan() {
    let dir = TempDir::new().unwrap();
    let (paths, _) = write_probe_files(&dir, 1, 4_000);
    let state = register_rules(
        SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(1))
            .with_default_features(),
    );
    let ctx = SessionContext::new_with_state(state.build());
    let probe = ScandalTable::open(paths, scandal_formats::defaults())
        .await
        .unwrap();
    ctx.register_table("p", Arc::new(probe)).unwrap();

    // x = 3*k. The two crossed pairs pass both single-column membership
    // tests. Duplicate build keys affect the join, never the probe count.
    let plan = ctx
        .sql(
            "SELECT p.k FROM (VALUES (1,3), (1,3), (15,60), (20,45), (2999,8997), (NULL,NULL)) b(k,x)
             JOIN p ON b.k = p.k AND b.x = p.x",
        )
        .await.unwrap().create_physical_plan().await.unwrap();
    let result = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
    assert_eq!(result.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    let scan = probe_scan(&plan, "");
    let stats = scan.downcast_ref::<ScandalExec>().unwrap().stats().unwrap();
    assert_eq!(stats.rows_delivered, 2);
}

#[tokio::test]
async fn list_reductions_consume_integer_children_before_cast_or_transform() {
    let dir = TempDir::new().unwrap();
    let (paths, batches) = write_probe_files(&dir, 1, 64);
    let mut config = SessionConfig::new().with_target_partitions(1);
    config.options_mut().sql_parser.dialect = datafusion::common::config::Dialect::DuckDB;
    let state = register_rules(
        SessionStateBuilder::new()
            .with_config(config)
            .with_default_features(),
    );
    let ctx = SessionContext::new_with_state(state.build());
    ctx.register_batch("reference", batches[0].clone()).unwrap();
    let table = ScandalTable::open(paths, scandal_formats::defaults())
        .await
        .unwrap();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let sql = "SELECT list_sum(xs) AS total,
                      list_sum(list_transform(xs, lambda g: g IS NOT NULL)) AS present,
                      list_sum(list_transform(xs, lambda g: g = 2)) AS matches
               FROM t ORDER BY 1,2,3";
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert_eq!(text.matches("scandal.list_reduce").count(), 3, "{text}");
    assert_eq!(
        run_formatted(&ctx, sql).await,
        run_formatted(&ctx, &sql.replace("FROM t", "FROM reference")).await,
    );
}
