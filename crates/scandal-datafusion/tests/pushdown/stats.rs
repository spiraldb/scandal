use super::*;
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::common::stats::Precision;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

#[tokio::test]
async fn estimates_follow_pushdowns() {
    let dir = TempDir::new().unwrap();
    let (paths, _) = write_probe_files(&dir, 1, 2000);
    let table = ScandalTable::open(paths, scandal_formats::defaults())
        .await
        .unwrap();
    let io = table.files().io();
    let base = table.statistics().unwrap();
    assert_eq!(base.num_rows, Precision::Exact(2000));
    assert_eq!(
        base.column_statistics[0].min_value,
        Precision::Exact(ScalarValue::Int64(Some(1)))
    );
    assert_eq!(table.files().io(), io);
    let table = Arc::new(table);
    for partitions in [1, 3] {
        let state = register_rules(
            SessionStateBuilder::new()
                .with_default_features()
                .with_config(SessionConfig::new().with_target_partitions(partitions)),
        );
        let ctx = SessionContext::new_with_state(state.build());
        ctx.register_table("t", table.clone()).unwrap();
        for (sql, marker) in [
            ("SELECT x > 42 AS flag, k AS key FROM t", "emit=project"),
            ("SELECT sum(x) FROM t WHERE k > 13", "emit=aggregate"),
            ("SELECT k, count(*) FROM t GROUP BY k", "emit=group_by"),
            ("SELECT k, unnest(xs) FROM t", "emit=unnest"),
        ] {
            let plan = ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let scan = probe_scan(&plan, marker);
            let stats = StatisticsContext::new();
            let total = stats
                .compute(scan.as_ref(), &StatisticsArgs::new())
                .unwrap();
            let part = stats
                .compute(
                    scan.as_ref(),
                    &StatisticsArgs::new().with_partition(Some(0)),
                )
                .unwrap();
            if marker == "emit=project" {
                assert_eq!(total.num_rows, base.num_rows);
                assert_eq!(total.column_statistics[1], base.column_statistics[0]);
                assert_eq!(
                    part.num_rows,
                    if partitions == 1 {
                        base.num_rows
                    } else {
                        Precision::Absent
                    }
                );
            } else if matches!(marker, "emit=group_by" | "emit=unnest") {
                // Partial groups may repeat. A list can be empty or have
                // many elements. Only the parent bounds survive both.
                assert_eq!(total.num_rows, Precision::Absent);
                let key = &total.column_statistics[0];
                assert_eq!(
                    key.min_value,
                    Precision::Inexact(ScalarValue::Int64(Some(1)))
                );
                assert_eq!(
                    key.max_value,
                    Precision::Inexact(ScalarValue::Int64(Some(1999)))
                );
                assert_eq!(key.null_count, Precision::Absent);
            } else {
                let n = scan.properties().partitioning.partition_count();
                assert_eq!(total.num_rows, Precision::Exact(n));
                assert_eq!(part.num_rows, Precision::Exact(1));
                let result = collect(scan, ctx.task_ctx()).await.unwrap();
                assert_eq!(result.iter().map(RecordBatch::num_rows).sum::<usize>(), n);
            }
        }
    }
}

#[tokio::test]
async fn having_count_uses_one_scan_across_files_and_partitions() {
    let dir = TempDir::new().unwrap();
    // Each file contributes 1,000 rows to both winners. Key 8 lands exactly
    // on the strict threshold after merging, and the other keys occur once.
    let mut paths = Vec::new();
    for file in 0..2 {
        let keys = Int64Array::from_iter(
            std::iter::repeat_n(Some(7), 1_000)
                .chain(std::iter::repeat_n(None, 1_000))
                .chain(std::iter::repeat_n(Some(8), 750))
                .chain((0..10_000).map(|i| Some(10 + file * 10_000 + i))),
        );
        let batch = RecordBatch::try_from_iter([("k", Arc::new(keys) as ArrayRef)]).unwrap();
        let path = dir.path().join(format!("counts_{file}.parquet"));
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None)
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        paths.push(path);
    }
    let table = Arc::new(
        ScandalTable::open(paths, scandal_formats::defaults())
            .await
            .unwrap(),
    );
    for partitions in [1, 3] {
        let state = register_rules(
            SessionStateBuilder::new()
                .with_default_features()
                .with_config(SessionConfig::new().with_target_partitions(partitions)),
        );
        let ctx = SessionContext::new_with_state(state.build());
        ctx.register_table("t", table.clone()).unwrap();
        let plan = ctx
            .sql("SELECT k, count(*) FROM t GROUP BY k HAVING count(*) > 1500")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let scan = probe_scan(&plan, "having=");
        assert_eq!(scan.properties().partitioning.partition_count(), partitions);
        let text = displayable(plan.as_ref()).indent(false).to_string();
        assert!(text.contains("FilterExec"), "{text}");
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let mut groups = Vec::new();
        for batch in &batches {
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let counts = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            groups.extend(keys.iter().zip(counts.iter()));
        }
        groups.sort_unstable();
        assert_eq!(
            groups,
            [(None, Some(2000)), (Some(7), Some(2000))],
            "{text}"
        );
    }
}
