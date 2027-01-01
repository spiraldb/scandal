#![cfg_attr(
    test,
    allow(
        clippy::clone_on_ref_ptr,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Against rows held in memory by DataFusion.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::ListArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::ScalarValue;
use datafusion::common::stats::Precision;
use datafusion::datasource::MemTable;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal_datafusion::{ScandalExec, ScandalTable};
use tempfile::TempDir;
use vortex_datafusion::{VortexFormat, VortexFormatFactory};
use vortex_io::session::RuntimeSessionExt;

/// `a` ascends, `b` is spread out and is zero or null in places.
fn batch(from: i64, rows: i64) -> RecordBatch {
    let a = Int64Array::from_iter_values(from..from + rows);
    let b: Int64Array = (from..from + rows)
        .map(|i| (i % 11 != 0).then_some(i * 7919 % 1000))
        .collect();
    let s = StringArray::from_iter_values((from..from + rows).map(|i| format!("s{}", i % 97)));
    RecordBatch::try_from_iter_with_nullable([
        ("a", Arc::new(a) as ArrayRef, false),
        ("b", Arc::new(b), true),
        ("s", Arc::new(s), false),
    ])
    .unwrap()
}

fn write(dir: &TempDir, files: usize, rows: i64) -> (Vec<PathBuf>, Vec<RecordBatch>) {
    let batches: Vec<_> = (0..files as i64).map(|i| batch(i * rows, rows)).collect();
    let paths = batches
        .iter()
        .enumerate()
        .map(|(i, batch)| {
            let path = dir.path().join(format!("{i}.parquet"));
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(20_000))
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

async fn contexts(
    files: usize,
    rows: i64,
    partitions: usize,
) -> (TempDir, SessionContext, SessionContext) {
    let dir = TempDir::new().unwrap();
    let (paths, batches) = write(&dir, files, rows);
    let config = SessionConfig::new().with_target_partitions(partitions);
    let (ours, theirs) = (
        SessionContext::new_with_config(config.clone()),
        SessionContext::new_with_config(config),
    );
    ours.register_table(
        "t",
        Arc::new(
            ScandalTable::open(paths, scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    theirs
        .register_table(
            "t",
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
        )
        .unwrap();
    (dir, ours, theirs)
}

async fn text(ctx: &SessionContext, sql: &str) -> String {
    let run = async {
        ctx.sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    let batches = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap_or_else(|_| panic!("{sql} hangs"));
    pretty_format_batches(&batches).unwrap().to_string()
}

const QUERIES: &[&str] = &[
    "SELECT * FROM t ORDER BY a",
    "SELECT s, a FROM t WHERE a BETWEEN 19990 AND 41000 ORDER BY a",
    "SELECT count(*) FROM t WHERE b > 500",
    "SELECT count(*), sum(b) FROM t WHERE b IS NULL OR s = 's5'",
    // Exact for one filter and nothing for the other.
    "SELECT a FROM t WHERE b < 10 AND md5(s) < '8' ORDER BY a",
    "SELECT count(*) FROM (SELECT a FROM t LIMIT 777)",
    "SELECT count(*) FROM (SELECT a FROM t WHERE b > 500 LIMIT 777)",
    "SELECT count(*) FROM (SELECT a FROM t WHERE md5(s) < '8' LIMIT 777)",
    "SELECT a, b FROM t ORDER BY b DESC NULLS LAST, a LIMIT 10",
    "SELECT a, b FROM t ORDER BY b NULLS FIRST, a DESC LIMIT 10",
    "SELECT count(*), sum(x.a) FROM t x JOIN (SELECT a FROM t WHERE b = 3) y ON x.a = y.a",
    "SELECT count(*) FROM t x LEFT ANTI JOIN (SELECT a FROM t WHERE b = 3) y ON x.a = y.a",
    // The limit comes before the sort, so the filter of the sort must not reach the scan.
    "SELECT count(*) FROM (SELECT a FROM (SELECT a FROM t LIMIT 5000) ORDER BY a DESC LIMIT 100)",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_are_equal() {
    for (files, rows, partitions) in [(1, 90_000, 1), (3, 50_000, 4), (3, 50_000, 16)] {
        let (_dir, ours, theirs) = contexts(files, rows, partitions).await;
        for sql in QUERIES {
            let expected = text(&theirs, sql).await;
            assert_eq!(
                text(&ours, sql).await,
                expected,
                "{sql} on {partitions} partitions"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregate_partitions_merge_across_files() {
    let dir = TempDir::new().unwrap();
    let (paths, batches) = write(&dir, 3, 80_000);
    let config = SessionConfig::new().with_target_partitions(4);
    let state = scandal_datafusion::register_rules(
        SessionStateBuilder::new()
            .with_config(config.clone())
            .with_default_features(),
    );
    let ours = SessionContext::new_with_state(state.build());
    let native = SessionContext::new_with_config(config);
    ours.register_table(
        "t",
        Arc::new(
            ScandalTable::open(paths, scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    native
        .register_table(
            "t",
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
        )
        .unwrap();
    for (sql, marker) in [
        (
            "SELECT count(DISTINCT b), count(DISTINCT a), min(a), sum(b) FROM t",
            "emit=aggregate",
        ),
        (
            "SELECT s, count(b), avg(a), sum(b) FROM t GROUP BY s ORDER BY s",
            "emit=group_by",
        ),
        // b moves from projected slot 0 to table slot 1 when the
        // partial replaces the scan. The join still checks every key.
        (
            "SELECT k, n FROM (VALUES (7), (321)) AS keys(k) \
             JOIN (SELECT b, count(*) n FROM t GROUP BY b) g ON k=b ORDER BY k",
            "dynamic=[DynamicFilter",
        ),
        (
            "SELECT a, b, a + b FROM t ORDER BY a LIMIT 5",
            "ProjectionExec",
        ),
    ] {
        let plan = ours
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan = displayable(plan.as_ref()).indent(false).to_string();
        assert!(plan.contains(marker), "{sql}\n{plan}");
        if marker == "dynamic=[DynamicFilter" {
            assert!(
                plan.lines()
                    .any(|l| l.contains("emit=group_by") && l.contains(marker)),
                "{plan}"
            );
        }
        if marker == "ProjectionExec" {
            assert!(!plan.contains("emit=project"), "{plan}");
        }
        assert_eq!(text(&ours, sql).await, text(&native, sql).await, "{sql}");
    }
}

/// If a poll blocked, nothing else could run on the only thread.
#[tokio::test(flavor = "current_thread")]
async fn one_thread_is_enough() {
    let (_dir, ours, theirs) = contexts(3, 50_000, 8).await;
    for sql in QUERIES {
        let expected = text(&theirs, sql).await;
        assert_eq!(text(&ours, sql).await, expected, "{sql}");
    }
}

fn leaf(plan: &Arc<dyn ExecutionPlan>) -> &ScandalExec {
    plan.downcast_ref::<ScandalExec>()
        .unwrap_or_else(|| leaf(plan.children()[0]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_stream_leaves_its_rows_to_others() {
    let (_dir, ctx, _) = contexts(3, 100_000, 4).await;
    let plan = ctx
        .sql("SELECT a, s FROM t")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(plan.output_partitioning().partition_count(), 4);
    let streams: Vec<_> = (0..4)
        .map(|p| plan.execute(p, ctx.task_ctx()).unwrap())
        .collect();
    assert!(plan.execute(0, ctx.task_ctx()).is_err());
    let mut streams = streams.into_iter();
    let mut first = streams.next().unwrap();
    let mut rows = first.next().await.unwrap().unwrap().num_rows();
    drop(first);
    // Never polled.
    drop(streams.next());
    for mut stream in streams {
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
    }
    assert_eq!(rows, 300_000);
    let rows: usize = collect(reset_plan_states(plan).unwrap(), ctx.task_ctx())
        .await
        .unwrap()
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(rows, 300_000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_stream_can_finish_after_the_plan_is_dropped() {
    let (_dir, ctx, _) = contexts(3, 400_000, 3).await;
    let plan = ctx
        .sql("SELECT a, b, s FROM t")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let mut streams: Vec<_> = (0..2)
        .map(|p| plan.execute(p, ctx.task_ctx()).unwrap())
        .collect();
    let mut rows = streams[0].next().await.unwrap().unwrap().num_rows();
    drop(streams);
    let mut late = plan.execute(2, ctx.task_ctx()).unwrap();
    drop(plan);
    while let Some(batch) = late.next().await {
        rows += batch.unwrap().num_rows();
    }
    assert_eq!(rows, 1_200_000);
}

/// What runs inside ScanDAL versus what remains in DataFusion.
#[tokio::test]
async fn work_moves_into_the_scan() {
    let (_dir, ctx, _) = contexts(1, 1_000, 1).await;
    for (sql, projection, predicate, above) in [
        (
            "SELECT b FROM t WHERE a > 5 AND s = 's1' LIMIT 3",
            "[b]",
            r#"filters=[($.a > 5i64), ($.s = "s1")], limit=3"#,
            None,
        ),
        (
            "SELECT b FROM t WHERE a > 5 AND md5(s) < '8' LIMIT 3",
            "[b, s]",
            "filters=[($.a > 5i64)]",
            Some("FilterExec: md5"),
        ),
        (
            "SELECT b FROM t ORDER BY a DESC LIMIT 3",
            "[a, b]",
            "dynamic=[DynamicFilter [ empty ]]",
            Some("TopK(fetch=3)"),
        ),
    ] {
        let plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let text = displayable(plan.as_ref()).indent(false).to_string();
        let scan = text.lines().last().unwrap().trim();
        assert!(scan.starts_with("ScandalExec:"), "{text}");
        assert!(scan.contains("partitions=1"), "{text}");
        assert!(scan.contains(&format!("projection={projection}")), "{text}");
        assert!(scan.contains(predicate), "{text}");
        assert_eq!(
            above.is_some(),
            text.contains("FilterExec") || text.contains("SortExec"),
            "{text}"
        );
        assert!(above.is_none_or(|above| text.contains(above)), "{text}");
    }
}

#[tokio::test]
async fn outer_filter_cannot_cross_a_fused_fetch() -> datafusion::common::Result<()> {
    // md5 keeps a FilterExec above the scan. Only the second row group
    // contains the join key, well beyond the first three matching rows.
    let (_dir, ctx, _) = contexts(1, 40_000, 1).await;
    let inner = "SELECT a FROM t WHERE md5(s) <> '' LIMIT 3";
    assert_eq!(
        text(&ctx, inner).await,
        text(&ctx, "SELECT * FROM (VALUES (0), (1), (2)) AS p(a)").await
    );
    let sql = format!("SELECT a FROM (VALUES (30000)) b(k) JOIN ({inner}) p ON k = a");
    let state =
        scandal_datafusion::register_rules(SessionStateBuilder::new_from_existing(ctx.state()));
    for ctx in [ctx, SessionContext::new_with_state(state.build())] {
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let text = displayable(plan.as_ref()).indent(false).to_string();
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert!(batches.iter().all(|batch| batch.num_rows() == 0), "{text}");
        assert!(
            text.lines()
                .any(|line| line.contains("FilterExec") && line.contains("fetch=3")),
            "{text}"
        );
        assert!(!text.contains("dynamic=["), "{text}");
    }
    Ok(())
}

#[tokio::test]
async fn join_filter_reaches_only_the_unlimited_union_branch() -> datafusion::common::Result<()> {
    let (_dir, ctx, memory) = contexts(1, 40_000, 1).await;
    memory
        .sql("SET datafusion.optimizer.enable_dynamic_filter_pushdown = false")
        .await?;
    let sql = "SELECT a FROM (VALUES (30000), (30001)) b(k) JOIN (
                  (SELECT a FROM t WHERE md5(s) <> '' LIMIT 3)
                  UNION ALL SELECT a FROM t
               ) p ON k = a ORDER BY a DESC";
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let display = displayable(plan.as_ref()).indent(false).to_string();
    assert!(display.contains("UnionExec"), "{display}");
    assert_eq!(display.matches("dynamic=[").count(), 1, "{display}");
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_eq!(
        pretty_format_batches(&batches)?.to_string(),
        text(&memory, sql).await,
        "{display}"
    );
    Ok(())
}

/// The second filter fails on rows that the first one rejects. DataFusion on its own fails here too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filter_guards_the_next() {
    let (_dir, ours, theirs) = contexts(3, 50_000, 4).await;
    let expected = text(
        &theirs,
        "SELECT a FROM t WHERE 1000 / nullif(b, 0) > 300 ORDER BY a",
    )
    .await;
    assert_eq!(
        text(
            &ours,
            "SELECT a FROM t WHERE b <> 0 AND 1000 / b > 300 ORDER BY a"
        )
        .await,
        expected
    );
}

#[tokio::test]
async fn planning_reads_only_the_listing_ends() {
    let dir = TempDir::new().unwrap();
    let (paths, batches) = write(&dir, 3, 20_001);
    let single = ScandalTable::open(&paths[..1], scandal_formats::defaults())
        .await
        .unwrap();
    let schema_io = single.files().io();
    drop(single);
    let table = ScandalTable::open(paths, scandal_formats::defaults())
        .await
        .unwrap();
    let before = table.files().io();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(table.clone())).unwrap();
    let plan = ctx
        .sql("SELECT b, a FROM t")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let stats = StatisticsContext::new()
        .compute(plan.as_ref(), &StatisticsArgs::new())
        .unwrap();
    assert_eq!(before.0, 2 * schema_io.0);
    assert_eq!(stats.num_rows, Precision::Inexact(60_003));
    assert_eq!(stats.column_statistics[0].null_count, Precision::Absent);
    assert_eq!(stats.column_statistics[1].max_value, Precision::Absent);
    for sql in ["SELECT a FROM t WHERE a > 100", "SELECT a FROM t LIMIT 5"] {
        let plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let scan = leaf(&plan);
        let stats = StatisticsContext::new()
            .compute(scan, &StatisticsArgs::new())
            .unwrap();
        assert_ne!(
            stats.column_statistics[0].min_value.is_exact(),
            Some(true),
            "{sql}"
        );
        let partition = StatisticsArgs::new().with_partition(Some(0));
        let stats = StatisticsContext::new().compute(scan, &partition).unwrap();
        assert_eq!(stats.num_rows, Precision::Absent);
    }
    assert_eq!(table.files().io(), before);
    let expected = SessionContext::new();
    expected
        .register_table(
            "t",
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
        )
        .unwrap();
    let sql = "SELECT count(*), count(b), min(a), max(a) FROM t";
    assert_eq!(text(&ctx, sql).await, text(&expected, sql).await);
    assert!(table.files().io().0 > before.0);
}

#[tokio::test]
async fn duckdb_with_wal_is_refused() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test.duckdb");
    // Even a readable file must be refused at format selection, before parsing.
    let (paths, _) = write(&dir, 1, 100);
    std::fs::rename(&paths[0], &path).unwrap();
    std::fs::write(dir.path().join("test.duckdb.wal"), []).unwrap();
    assert!(
        ScandalTable::open([path], scandal_formats::defaults())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn uncertain_bounds_cannot_answer_aggregates() {
    let dir = TempDir::new().unwrap();
    let strings = StringArray::from(vec![Some("abcdef"), None, Some("z")]);
    let floats = Float64Array::from(vec![1., f64::NAN, 2.]);
    let finite = Float64Array::from(vec![1., 2., 3.]);
    let batch = RecordBatch::try_from_iter([
        ("s", Arc::new(strings) as ArrayRef),
        ("f", Arc::new(floats)),
        ("finite", Arc::new(finite)),
    ])
    .unwrap();
    let paths = [EnabledStatistics::Chunk, EnabledStatistics::None].map(|mode| {
        let path = dir.path().join(format!("{mode:?}.parquet"));
        let props = WriterProperties::builder()
            .set_statistics_enabled(mode)
            .set_statistics_truncate_length(Some(2))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            batch.schema(),
            Some(props),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        path
    });
    for n in 1..=2 {
        let table = ScandalTable::open(&paths[..n], scandal_formats::defaults())
            .await
            .unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(table)).unwrap();
        let plan = ctx
            .sql("SELECT * FROM t")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let stats = StatisticsContext::new()
            .compute(plan.as_ref(), &StatisticsArgs::new())
            .unwrap();
        let [s, f, finite] = stats.column_statistics.as_slice() else {
            panic!()
        };
        if n == 1 {
            assert_eq!(
                finite.max_value,
                Precision::Exact(ScalarValue::Float64(Some(3.)))
            );
        } else {
            assert_eq!(finite.max_value, Precision::Absent);
        }
        assert_ne!(s.min_value.is_exact(), Some(true));
        assert_ne!(f.max_value.is_exact(), Some(true));
        assert_eq!(
            s.null_count,
            if n == 1 {
                Precision::Exact(1)
            } else {
                Precision::Absent
            }
        );
    }
}

#[tokio::test]
async fn mixed_projection_and_filtered_unnest() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("lists.parquet");
    let lists = ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(vec![Some(1), Some(2), None]),
        Some(vec![]),
        None,
        Some(vec![Some(2), Some(5), Some(6)]),
    ]);
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
        ),
        (
            "s",
            Arc::new(StringArray::from(vec![
                Some("a repeated out of line value"),
                None,
                Some("x"),
                Some("a repeated out of line value"),
            ])),
        ),
        ("xs", Arc::new(lists)),
        (
            "ys",
            Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([
                Some(vec![Some(8)]),
                None,
                Some(vec![Some(1), None]),
                Some(vec![]),
            ])),
        ),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let state =
        scandal_datafusion::register_rules(SessionStateBuilder::new().with_default_features());
    let ctx = SessionContext::new_with_state(state.build());
    ctx.register_table(
        "t",
        Arc::new(
            ScandalTable::open([path], scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    let oracle = SessionContext::new();
    oracle.register_batch("t", batch).unwrap();
    let slice = "SELECT id, s, xs FROM t WHERE id BETWEEN 3 AND 4 ORDER BY id";
    assert_eq!(text(&ctx, slice).await, text(&oracle, slice).await);
    for (sql, marker) in [
        (
            "SELECT id > 1 AS s, md5(s) AS h FROM t ORDER BY 1, 2",
            "emit=project",
        ),
        (
            "SELECT id + 1, CAST(id AS DOUBLE) FROM t ORDER BY 1",
            "ProjectionExec",
        ),
        (
            "SELECT count(DISTINCT id), min(id), count(*) FROM t",
            "emit=aggregate",
        ),
        (
            "SELECT s, count(*), sum(id) FROM t GROUP BY s ORDER BY s",
            "emit=group_by",
        ),
        (
            "SELECT sum(id), count(id), avg(id) FROM t WHERE id < 0",
            "emit=aggregate",
        ),
        ("SELECT sum(octet_length(s)) FROM t", "emit=aggregate"),
        (
            "SELECT id, x FROM (SELECT id, unnest(xs) AS x FROM t) WHERE x > 1 AND x > id ORDER BY id, x",
            "element_filter=Some",
        ),
        ("SELECT id, unnest(xs) FROM t ORDER BY 1, 2", "emit=unnest"),
        (
            "SELECT id, unnest(xs), unnest(ys) FROM t ORDER BY 1, 2, 3",
            "emit=unnest",
        ),
        (
            "SELECT * FROM (SELECT id, unnest(xs) AS x, unnest(ys) AS y FROM t) WHERE x IS NULL OR y > 2 ORDER BY 1, 2, 3",
            "emit=unnest",
        ),
    ] {
        let plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan = displayable(plan.as_ref()).indent(false).to_string();
        assert!(plan.contains(marker), "{sql}\n{plan}");
        if marker == "ProjectionExec" {
            assert!(!plan.contains("emit=project"), "{plan}");
        }
        assert_eq!(text(&ctx, sql).await, text(&oracle, sql).await, "{sql}");
    }
}

#[tokio::test]
async fn next_typed_partials() {
    let dir = TempDir::new().unwrap();
    let native = SessionContext::new();
    let data = native.sql("SELECT k, cast(p as decimal(15,2)) p, cast(d as decimal(15,2)) d, cast(t as timestamp) t
        FROM (VALUES (0,10.23,0.02,'1969-12-31 23:59:59.999999'),
                     (0,-4.00,NULL,'1970-01-01 00:01:00'),
                     (1,NULL,NULL,NULL)) v(k,p,d,t)").await.unwrap().collect().await.unwrap();
    let path = dir.path().join("typed.parquet");
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        data[0].schema(),
        None,
    )
    .unwrap();
    for batch in &data {
        writer.write(batch).unwrap();
    }
    writer.close().unwrap();
    native
        .register_table(
            "t",
            Arc::new(MemTable::try_new(data[0].schema(), vec![data]).unwrap()),
        )
        .unwrap();
    let state =
        scandal_datafusion::register_rules(SessionStateBuilder::new().with_default_features());
    let ours = SessionContext::new_with_state(state.build());
    ours.register_table(
        "t",
        Arc::new(
            ScandalTable::open(vec![path], scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    let mut missing = vec![];
    for sql in [
        "SELECT k, sum(p*(1-d)) FROM t GROUP BY k ORDER BY k",
        "SELECT k, sum(p), sum(p*(1-d)), sum(p*(1-d)*(1+d)), avg(p), avg(d), count(*) FROM t GROUP BY k ORDER BY k",
        "SELECT extract(minute from t), count(*) FROM t GROUP BY 1 ORDER BY 1",
        "SELECT date_trunc('minute',t), count(*) FROM t GROUP BY 1 ORDER BY 1",
    ] {
        let plan = ours
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        if !displayable(plan.as_ref())
            .indent(false)
            .to_string()
            .contains("emit=group_by")
        {
            missing.push(sql);
        }
        assert_eq!(text(&ours, sql).await, text(&native, sql).await, "{sql}");
    }
    assert!(missing.is_empty(), "{missing:?}");
}

#[tokio::test]
async fn reductions_keep_their_input_domain() {
    let dir = TempDir::new().unwrap();
    let (paths, batches) = write(&dir, 2, 80_000);
    let mut missed = vec![];
    for partitions in [1, 4] {
        let config = SessionConfig::new().with_target_partitions(partitions);
        let state = scandal_datafusion::register_rules(
            SessionStateBuilder::new()
                .with_config(config.clone())
                .with_default_features(),
        );
        let ours = SessionContext::new_with_state(state.build());
        let native = SessionContext::new_with_config(config);
        ours.register_table(
            "t",
            Arc::new(
                ScandalTable::open(paths.clone(), scandal_formats::defaults())
                    .await
                    .unwrap(),
            ),
        )
        .unwrap();
        native
            .register_table(
                "t",
                Arc::new(MemTable::try_new(batches[0].schema(), vec![batches.clone()]).unwrap()),
            )
            .unwrap();
        for (sql, marker) in [
            (
                "SELECT sum(a), max(a), count(*) FROM (SELECT a FROM t LIMIT 80003)",
                "emit=aggregate",
            ),
            (
                "SELECT sum(a), count(*) FROM (SELECT a FROM t LIMIT 80003 OFFSET 100)",
                "emit=aggregate",
            ),
            (
                "SELECT s, sum(a) FROM (SELECT a, s FROM t LIMIT 40003) GROUP BY s ORDER BY s",
                "emit=group_by",
            ),
            (
                "SELECT s, count(DISTINCT b), sum(a), avg(b), count(*) FROM t GROUP BY s ORDER BY s",
                "emit=group_by",
            ),
            (
                "SELECT s, count(DISTINCT a+b), count(*), count(DISTINCT b) FROM t GROUP BY s ORDER BY s",
                "emit=group_by",
            ),
            (
                "SELECT count(DISTINCT a+b), count(*), count(DISTINCT b) FROM t",
                "emit=aggregate",
            ),
            (
                "SELECT count(DISTINCT s), sum(a), count(b) FROM t",
                "emit=group_by",
            ),
            (
                "SELECT count(*), avg(a), count(DISTINCT b) FROM t WHERE a < 0",
                "emit=",
            ),
        ] {
            let plan = ours
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let plan = displayable(plan.as_ref()).indent(false).to_string();
            if !plan.contains(marker) {
                missed.push(format!("{sql}\n{plan}"));
            }
            assert_eq!(text(&ours, sql).await, text(&native, sql).await, "{sql}");
        }
    }
    assert!(missed.is_empty(), "{}", missed.join("\n"));
}

#[tokio::test]
async fn a_local_heap_can_reject_the_rest_of_its_first_group() {
    let dir = TempDir::new().unwrap();
    let (paths, _) = write(&dir, 1, 20_000);
    let config = SessionConfig::new().with_target_partitions(1);
    let state = scandal_datafusion::register_rules(
        SessionStateBuilder::new()
            .with_config(config)
            .with_default_features(),
    );
    let ctx = SessionContext::new_with_state(state.build());
    let table = ScandalTable::open(paths, scandal_formats::defaults())
        .await
        .unwrap();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let plan = ctx
        .sql("SELECT a FROM t WHERE a >= 17 ORDER BY a LIMIT 3 OFFSET 2")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let output = collect(plan.clone(), ctx.task_ctx()).await.unwrap();
    let keys = output.iter().flat_map(|batch| {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .iter()
            .copied()
    });
    assert_eq!(keys.collect::<Vec<_>>(), [19, 20, 21]);
    let sent = leaf(&plan).metrics().unwrap().output_rows().unwrap();
    assert_eq!(sent, 5, "{}", displayable(plan.as_ref()).indent(false));
}

#[tokio::test]
async fn middle_files_are_pinned_only_when_requested() {
    let dir = TempDir::new().unwrap();
    let (paths, _) = write(&dir, 3, 100);
    let saved = dir.path().join("saved");
    std::fs::rename(&paths[1], &saved).unwrap();
    let table = ScandalTable::open(&paths, scandal_formats::defaults())
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let sql = "SELECT a FROM t";
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    std::fs::rename(&saved, &paths[1]).unwrap();
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        300
    );
    std::fs::write(&paths[1], []).unwrap();
    let result = ctx.sql(sql).await.unwrap().collect().await.unwrap_err();
    assert!(result.to_string().contains("changed"), "{result}");
}

#[tokio::test]
async fn null_group_with_raw_state_names_matches_native_readers() {
    let dir = TempDir::new().unwrap();
    let sql = "SELECT k0, avg(a0) AS a0, sum(a1) AS a1 FROM t GROUP BY k0 ORDER BY k0";
    for format in ["parquet", "vortex"] {
        let path = dir.path().join(format!("groups.{format}"));
        let session = scandal_datafusion::new_scandal_session().with_tokio();
        let mut builder = SessionStateBuilder::new().with_default_features();
        builder.file_formats().as_mut().unwrap().push(Arc::new(
            VortexFormatFactory::new_with_session(session.clone()),
        ));
        let native = SessionContext::new_with_state(builder.build());
        let copy = format!(
            "COPY (SELECT * FROM (VALUES (1,NULL,NULL),(1,NULL,NULL),(2,2,3),(2,4,5)) \
             AS t(k0,a0,a1)) TO '{}' STORED AS {format}",
            path.display()
        );
        native.sql(&copy).await.unwrap().collect().await.unwrap();
        if format == "parquet" {
            native
                .register_parquet("t", path.to_str().unwrap(), Default::default())
                .await
                .unwrap();
        } else {
            let options = ListingOptions::new(Arc::new(VortexFormat::new(session)))
                .with_file_extension(".vortex");
            let config =
                ListingTableConfig::new(ListingTableUrl::parse(path.to_string_lossy()).unwrap())
                    .with_listing_options(options)
                    .infer_schema(&native.state())
                    .await
                    .unwrap();
            native
                .register_table("t", Arc::new(ListingTable::try_new(config).unwrap()))
                .unwrap();
        }
        let ours = SessionContext::new_with_state(
            scandal_datafusion::register_rules(SessionStateBuilder::new().with_default_features())
                .build(),
        );
        ours.register_table(
            "t",
            Arc::new(
                ScandalTable::open([path], scandal_formats::defaults())
                    .await
                    .unwrap(),
            ),
        )
        .unwrap();
        let plan = ours
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let explain = displayable(plan.as_ref()).indent(false).to_string();
        assert!(explain.contains("emit=group_by"), "{format}: {explain}");
        let batches = collect(plan, ours.task_ctx()).await.unwrap();
        assert_eq!(
            pretty_format_batches(&batches).unwrap().to_string(),
            text(&native, sql).await,
            "{format}"
        );
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        let first = batches.iter().find(|b| b.num_rows() > 0).unwrap();
        assert!(
            first.column(1).is_null(0) && first.column(2).is_null(0),
            "{format}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sources_directory_and_glob() {
    let dir = TempDir::new().unwrap();
    write(&dir, 3, 15);
    let path = dir.path().display();
    let ctx = SessionContext::new();
    scandal_datafusion::register_table_functions(&ctx, scandal_formats::defaults()).unwrap();
    ctx.register_parquet("native", path.to_string(), Default::default())
        .await
        .unwrap();
    let expected = text(&ctx, "select sum(a) as val, count(b) as n from native").await;
    for pattern in [path.to_string(), format!("{path}/*.parquet")] {
        assert_eq!(
            text(
                &ctx,
                &format!("select sum(a) as val, count(b) as n from scandal_parquet('{pattern}')")
            )
            .await,
            expected
        );
    }
    let error = ctx
        .sql(&format!(
            "select * from scandal_parquet('{path}/absent*.parquet')"
        ))
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("absent*.parquet"), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sources_union_by_name() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    scandal_datafusion::register_table_functions(&ctx, scandal_formats::defaults()).unwrap();
    let base = dir.path().display();
    for (i, select) in [
        "42::int AS id, 'a' AS v",
        "'b' AS v, 9000000000::bigint AS id, 3 AS n",
    ]
    .iter()
    .enumerate()
    {
        ctx.sql(&format!(
            "copy (select {select}) to '{base}/{i}.parquet' stored as parquet"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    }
    let plan = ctx
        .sql(&format!("select id from scandal_parquet('{base}')"))
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let stats = StatisticsContext::new()
        .compute(leaf(&plan), &StatisticsArgs::new())
        .unwrap();
    assert_eq!(stats.num_rows, Precision::Exact(2));
    let expected = text(&ctx, "select * from (values (42::bigint,'a',null::int),(9000000000,'b',3)) as t(id,v,n) order by id").await;
    let actual = text(
        &ctx,
        &format!("select id,v,n from scandal_parquet('{base}') order by id"),
    )
    .await;
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sources_sql_formats() {
    let dir = TempDir::new().unwrap();
    let session = scandal_datafusion::new_scandal_session().with_tokio();
    let mut builder = SessionStateBuilder::new().with_default_features();
    builder
        .file_formats()
        .as_mut()
        .unwrap()
        .push(Arc::new(VortexFormatFactory::new_with_session(session)));
    let ctx = SessionContext::new_with_state(builder.build());
    scandal_datafusion::register_table_functions(&ctx, scandal_formats::defaults()).unwrap();
    let path = dir.path().join("t.vortex");
    ctx.sql(&format!(
        "copy (select 42 as id) to '{}' stored as vortex",
        path.display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    let expected = text(&ctx, "select 42 as id").await;
    assert_eq!(
        text(
            &ctx,
            &format!("select id from scandal_vortex('{}')", path.display())
        )
        .await,
        expected
    );
    let path = dir.path().join("t.duckdb");
    let cli = std::env::var("DUCKDB_BIN").unwrap_or_else(|_| "duckdb".into());
    assert!(
        std::process::Command::new(cli)
            .arg(&path)
            .args(["-c", "create table t as select 42 as id; checkpoint"])
            .status()
            .unwrap()
            .success()
    );
    let sql = format!("select id from scandal_duckdb('{}','t')", path.display());
    assert_eq!(text(&ctx, &sql).await, expected);
    std::fs::write(path.with_extension("duckdb.wal"), [1]).unwrap();
    assert!(
        ctx.sql(&sql)
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("CHECKPOINT")
    );
}

#[tokio::test]
async fn sources_first_schema_resolves_later_fields_lazily() {
    let dir = TempDir::new().unwrap();
    let paths = ["a.parquet", "b.parquet"].map(|p| dir.path().join(p));
    let ctx = SessionContext::new();
    for (path, select) in paths
        .iter()
        .zip(["1::bigint id, 2::int n, 'a' v", "'b' v, 7::int id"])
    {
        ctx.sql(&format!(
            "copy (select {select}) to '{}' stored as parquet",
            path.display()
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    }
    let table = ScandalTable::open(paths, scandal_formats::defaults())
        .await
        .unwrap();
    ctx.register_table("files", Arc::new(table)).unwrap();
    let expected = text(
        &ctx,
        "select * from (values (1,2,'a'),(7,null,'b')) as t(id,n,v) order by id",
    )
    .await;
    assert_eq!(
        text(&ctx, "select id,n,v from files order by id").await,
        expected
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sources_partition_shadows_exact_name() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    let base = dir.path().display();
    std::fs::create_dir(dir.path().join("yr=24")).unwrap();
    ctx.sql(&format!(r#"copy (select 1 as yr, 2 as "YR", 3 as x) to '{base}/yr=24/one.parquet' stored as parquet"#))
        .await.unwrap().collect().await.unwrap();
    let keys = vec![("yr".to_string(), arrow_schema::DataType::Int64)];
    ctx.register_parquet(
        "native",
        base.to_string(),
        datafusion::prelude::ParquetReadOptions::default().table_partition_cols(keys.clone()),
    )
    .await
    .unwrap();
    let ours = ScandalTable::open_partitioned(
        &ctx.state(),
        [base.to_string()],
        &keys,
        None,
        scandal_formats::defaults(),
    )
    .await
    .unwrap();
    ctx.register_table("ours", Arc::new(ours)).unwrap();
    assert_eq!(
        text(&ctx, "select * from ours").await,
        text(&ctx, "select * from native").await
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_function_arguments_name_the_options() {
    let ctx = SessionContext::new();
    scandal_datafusion::register_table_functions(&ctx, scandal_formats::defaults()).unwrap();
    for (call, option) in [
        (
            "scandal_iceberg('path','unknown',1)",
            "snapshot_id, ref, timestamp",
        ),
        ("scandal_lance('path','bad')", "version"),
        ("scandal_lance('path','version','4')", "version"),
        ("scandal_lance('path',-1)", "version"),
        ("scandal_iceberg('path','snapshot_id','42')", "snapshot_id"),
        ("scandal_iceberg('path','ref',123)", "ref"),
        ("scandal_duckdb('path',1)", "table"),
    ] {
        let err = ctx
            .sql(&format!("select * from {call}"))
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains(option), "{call}: {err}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_address() {
    let ctx = SessionContext::new();
    scandal_datafusion::register_table_functions(&ctx, scandal_formats::defaults()).unwrap();
    let base = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../scandal-iceberg/tests/data/address"
    );
    for (query, answer) in [
        (
            "select x,z,part from scandal_iceberg('@')",
            "select 14::bigint x,13 z,7 part",
        ),
        (
            "select old from scandal_iceberg('@/metadata/v2.metadata.json',9) order by old",
            "select * from (values (12),(14)) t(old)",
        ),
        (
            "select sum(old) as n from scandal_iceberg('@','prior')",
            "select 26::bigint n",
        ),
        (
            "select sum(old) as n from scandal_iceberg('@','timestamp',150)",
            "select 26::bigint n",
        ),
        (
            "select count(*) as n from scandal_iceberg('@') where part=8",
            "select 0::bigint n",
        ),
    ] {
        assert_eq!(
            text(&ctx, &query.replace('@', base)).await,
            text(&ctx, answer).await,
            "{query}"
        );
    }
}

/// A local limit can drop its input before the next partition starts. Keep
/// each whole batch and drain the last stream so the oracle sees every row.
async fn staggered(
    plan: &Arc<dyn ExecutionPlan>,
    ctx: &SessionContext,
    case: usize,
) -> Vec<RecordBatch> {
    let count = plan.output_partitioning().partition_count();
    assert!(count > 1);
    let mut batches = vec![];
    for p in 0..count {
        let mut stream = plan.execute(p, ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap_or_else(|e| panic!("case {case}, partition {p}: {e}")));
            if p + 1 < count {
                break;
            }
        }
    }
    batches
}

/// Independent plans sharing both the runtime and the versioned object store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_streams() {
    let cases = std::env::var("SCANDAL_CASE_COUNT")
        .map(|s| s.parse::<usize>().unwrap())
        .unwrap_or(32);
    let dir = TempDir::new().unwrap();
    let (paths, _) = write(&dir, 4, 512);
    // Local revisions are eligible for sharing after a whole second.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let store = scandal::values::Store::with_workers(1 << 20, 4);
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    let jobs: Vec<_> = (0..8).map(|client| {
        let ctx = ctx.clone();
        let store = store.clone();
        let paths = paths.clone();
        tokio::spawn(async move {
            let table = ScandalTable::open_in_with_store(
                &ctx.state(), paths.into_iter().map(|p| p.display().to_string()), store, scandal_formats::defaults()).await.unwrap();
            ctx.register_table(format!("t{client}"), Arc::new(table)).unwrap();
            for case in (client..cases).step_by(8) {
                let seed = (case as u64).wrapping_mul(6364136223846793005).wrapping_add(1);
                let lo = (seed >> 32) % 2048;
                let hi = lo + seed % 1024;
                let cutoff = (seed >> 16) % 1001;
                let sql = format!("select a from t{client} where a between {lo} and {hi} and (b is null or b < {cutoff})");
                let frame = ctx.sql(&sql).await.unwrap();
                let batches = if case % 2 == 0 {
                    let plan = frame.create_physical_plan().await.unwrap();
                    staggered(&plan, &ctx, case).await
                } else {
                    frame.collect().await.unwrap()
                };
                let mut actual = vec![];
                for batch in batches {
                    actual.extend_from_slice(batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values());
                }
                actual.sort_unstable();
                let expected:Vec<i64> = (lo..=hi.min(2047))
                    .filter(|x| x%11 == 0 || x*7919%1000 < cutoff)
                    .map(|x| x as i64).collect();
                assert_eq!(actual, expected, "case {case}");
            }
        })
    }).collect();
    for job in jobs {
        job.await.unwrap();
    }
    assert!(store.hits() > 0);
}

#[tokio::test]
async fn directory_nullability_includes_later_files() {
    let dir = TempDir::new().unwrap();
    let mut paths = Vec::new();
    for nullable in [false, true] {
        let x = Int64Array::from(vec![(!nullable).then_some(1)]);
        let l = ListArray::from_iter_primitive::<Int64Type, _, _>([
            (!nullable).then_some(vec![Some(1)])
        ]);
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("x", Arc::new(x) as ArrayRef, nullable),
            ("l", Arc::new(l), nullable),
        ])
        .unwrap();
        let path = dir.path().join(format!("{}.parquet", paths.len()));
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None)
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        paths.push(path);
    }
    let ctx = SessionContext::new();
    ctx.register_table(
        "t",
        Arc::new(
            ScandalTable::open(paths, scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    for field in ["l", "x"] {
        assert_eq!(
            text(
                &ctx,
                &format!("SELECT count(*) n FROM t WHERE {field} IS NULL")
            )
            .await,
            text(&ctx, "SELECT 1 AS n").await
        );
    }
    assert_eq!(
        text(
            &ctx,
            "SELECT x,l IS NULL AS missing FROM t ORDER BY x NULLS LAST"
        )
        .await,
        text(
            &ctx,
            "SELECT * FROM (VALUES (1,false),(NULL,true)) t(x,missing)"
        )
        .await
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_statistics_use_records_and_keep_deletes_uncertain() {
    let ctx = SessionContext::new();
    scandal_datafusion::register_table_functions(&ctx, scandal_formats::defaults()).unwrap();
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../scandal-iceberg/tests/data/address/metadata/v2.metadata.json"
    );
    for (selector, count) in [(",9", Precision::Exact(2)), ("", Precision::Inexact(2))] {
        let sql = format!("SELECT * FROM scandal_iceberg('{path}'{selector})");
        let plan = ctx
            .sql(&sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let stats = StatisticsContext::new()
            .compute(leaf(&plan), &StatisticsArgs::new())
            .unwrap();
        assert_eq!(stats.num_rows, count);
        if selector.is_empty() {
            let part = &stats.column_statistics[3];
            let seven = Precision::Inexact(ScalarValue::Int32(Some(7)));
            assert_eq!(part.min_value, seven);
            assert_eq!(part.max_value, seven);
            // No manifest metric distinguishes a stored value from a schema default.
            assert_eq!(stats.column_statistics[2].max_value, Precision::Absent);
        }
    }
}

#[tokio::test]
async fn partition_statistics_need_no_sibling_footer() {
    let dir = TempDir::new().unwrap();
    let (paths, _) = write(&dir, 2, 10);
    let mut locations = vec![];
    for (year, path) in [1999, 2000].into_iter().zip(paths) {
        let base = dir.path().join(format!("year={year}"));
        std::fs::create_dir(&base).unwrap();
        let file = base.join("a.parquet");
        std::fs::rename(path, &file).unwrap();
        locations.push(file.to_string_lossy().into_owned());
    }
    let ctx = SessionContext::new();
    let table = ScandalTable::open_partitioned(
        &ctx.state(),
        locations,
        &[("year".to_string(), arrow_schema::DataType::Int64)],
        None,
        scandal_formats::defaults(),
    )
    .await
    .unwrap();
    let before = table.files().io();
    ctx.register_table("p", Arc::new(table.clone())).unwrap();
    let plan = ctx
        .sql("SELECT year FROM p WHERE year=1999")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let stats = StatisticsContext::new()
        .compute(leaf(&plan), &StatisticsArgs::new())
        .unwrap();
    assert_eq!(stats.num_rows, Precision::Inexact(10));
    let year = &stats.column_statistics[0];
    assert_eq!(
        year.min_value,
        Precision::Inexact(ScalarValue::Int64(Some(1999)))
    );
    assert_eq!(
        year.max_value,
        Precision::Inexact(ScalarValue::Int64(Some(2000)))
    );
    assert_eq!(table.files().io(), before);
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
}

#[tokio::test]
async fn a_listing_shows_a_column_of_any_file() {
    let dir = TempDir::new().unwrap();
    for i in 0..3 {
        let value = Arc::new(Int64Array::from(vec![i])) as ArrayRef;
        let mut columns = vec![("id", Arc::clone(&value))];
        if i == 1 {
            columns.push(("middle_only", value));
        }
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let file = std::fs::File::create(dir.path().join(format!("{i}.parquet"))).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    let table = ScandalTable::open([dir.path()], scandal_formats::defaults())
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let batches = ctx
        .sql("SELECT id, middle_only FROM t WHERE middle_only IS NOT NULL")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delta_snapshot() {
    let ctx = SessionContext::new();
    scandal_datafusion::register_table_functions(&ctx, scandal_formats::defaults()).unwrap();
    let base = concat!(env!("CARGO_MANIFEST_DIR"), "/../scandal-delta/tests/data");
    let query = format!(
        "select old, part from scandal_delta('{base}', 'version', 0) where old=13
         union all select old, part from scandal_delta('{base}')"
    );
    assert_eq!(
        text(&ctx, &query).await,
        text(&ctx, "select 13 as old, 7 as part").await
    );
}
