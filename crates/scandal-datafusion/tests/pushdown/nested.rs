use super::*;
use arrow_array::StructArray;
use arrow_schema::{DataType, Field};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};

#[tokio::test]
async fn struct_paths_read_only_requested_leaves() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("nested.parquet");
    let values = Arc::new(Int64Array::from_iter_values(0..8192)) as ArrayRef;
    let nullable = Arc::new(Int64Array::from_iter(
        (0..8192).map(|i| (i % 7 != 0).then_some(i)),
    )) as ArrayRef;
    let pair = |name, child: ArrayRef| {
        let sibling = Arc::new(StringArray::from_iter_values(
            (0..8192).map(|i| format!("{i:0128}")),
        )) as ArrayRef;
        Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new(
                    name,
                    child.data_type().clone(),
                    child.null_count() > 0,
                )),
                child,
            ),
            (
                Arc::new(Field::new("unused", sibling.data_type().clone(), false)),
                sibling,
            ),
        ])) as ArrayRef
    };
    let batch = RecordBatch::try_from_iter([
        ("s", pair("a", nullable)),
        ("deep", pair("inner", pair("b", values))),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        batch.schema(),
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let state = register_rules(
        SessionStateBuilder::new()
            .with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(1)),
    );
    let ctx = SessionContext::new_with_state(state.build());
    ctx.register_batch("reference", batch).unwrap();
    let table = ScandalTable::open([&path], scandal_formats::defaults())
        .await
        .unwrap();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let distinct = "SELECT count(*) AS total, count(DISTINCT deep.inner.b) AS ids,
                           count(s.a) AS present FROM t WHERE deep.inner.b > 0";
    for (sql, pages) in [
        ("SELECT s.a AS result FROM t WHERE s.a > 8188", 1),
        ("SELECT deep.inner.b AS result FROM t WHERE s.a > 8188", 2),
        (
            "SELECT sum(deep.inner.b) AS result FROM t WHERE s.a > 8188",
            2,
        ),
        ("SELECT deep.inner AS result FROM t WHERE s.a > 8188", 3),
        (distinct, 2),
    ] {
        let plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let scan = probe_scan(&plan, "");
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
        let expected = run_formatted(&ctx, &sql.replace("FROM t", "FROM reference")).await;
        assert_eq!(
            pretty_format_batches(&batches).unwrap().to_string(),
            expected,
            "{sql}"
        );
        let stats = scan.downcast_ref::<ScandalExec>().unwrap().stats().unwrap();
        if sql == distinct {
            // Almost every row has a unique key. A singleton list per key
            // would make the final DISTINCT merge visit all 8,191 lists.
            let plan = displayable(plan.as_ref()).indent(false).to_string();
            assert!(plan.contains("emit=aggregate"), "{plan}");
            assert!(stats.rows_delivered < 8191, "{stats:?}");
        }
        assert_eq!(
            stats.pages_decoded,
            pages,
            "{} {stats:?}",
            displayable(plan.as_ref()).indent(false)
        );
        assert!(
            stats.bytes_read < path.metadata().unwrap().len() / 2,
            "{sql} {stats:?}"
        );
    }
}

#[tokio::test]
async fn repeated_projection_skips_unobserved_line_fields() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("repeated.parquet");
    let list = |values: ArrayRef, lengths: &[usize]| {
        Arc::new(ListArray::new(
            Arc::new(Field::new("item", values.data_type().clone(), true)),
            OffsetBuffer::from_lengths(lengths.iter().copied()),
            values,
            None,
        )) as ArrayRef
    };
    let frames = Arc::new(StructArray::from((
        vec![
            (
                Arc::new(Field::new("n", DataType::Int64, true)),
                Arc::new(Int64Array::from(vec![Some(7), None, Some(9)])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("label", DataType::Utf8, false)),
                Arc::new(StringArray::from(vec![
                    "a".repeat(131072),
                    "b".repeat(131072),
                    "c".repeat(131072),
                ])) as ArrayRef,
            ),
        ],
        NullBuffer::from(vec![true, false, true])
            .into_inner()
            .into_inner(),
    )));
    let lines = list(frames, &[2, 0, 1]);
    let locations = Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("address", DataType::Int64, false)),
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("lines", lines.data_type().clone(), false)),
            lines,
        ),
    ]));
    let locations = list(locations, &[1, 2]);
    let grouped = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("locs", locations.data_type().clone(), false)),
        Arc::clone(&locations),
    )]));
    let batch = RecordBatch::try_from_iter([
        ("locations", locations),
        ("groups_of_locations", list(grouped, &[0, 2])),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let state = register_rules(SessionStateBuilder::new().with_default_features());
    let ctx = SessionContext::new_with_state(state.build());
    ctx.register_batch("reference", batch).unwrap();
    let table = ScandalTable::open([path], scandal_formats::defaults())
        .await
        .unwrap();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let mut reads = Vec::new();
    let direct = "SELECT unnest(locations) AS loc FROM t";
    let grouped = "SELECT unnest(grp.locs) AS loc
                   FROM (SELECT unnest(groups_of_locations) AS grp FROM t)";
    for (source, fields) in [
        (direct, "frame.n"),
        (direct, "frame.n, frame"),
        (direct, "frame.label"),
        (grouped, "frame.n AS number"),
        (grouped, "frame.n AS number, frame"),
    ] {
        let sql = format!(
            "SELECT address, {fields} FROM (SELECT loc.address AS address, unnest(loc.lines) AS frame FROM ({source})) ORDER BY 1, 2"
        );
        let plan = ctx
            .sql(&sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let scan = probe_scan(&plan, "emit=unnest");
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
        let expected = run_formatted(&ctx, &sql.replace("FROM t", "FROM reference")).await;
        assert_eq!(
            pretty_format_batches(&batches).unwrap().to_string(),
            expected
        );
        reads.push(
            scan.downcast_ref::<ScandalExec>()
                .unwrap()
                .stats()
                .unwrap()
                .bytes_read,
        );
    }
    assert!(reads[0] < reads[1], "{reads:?}");
    assert!(reads[3] < reads[4], "{reads:?}");
}

#[tokio::test]
async fn residual_filter_reuses_the_projected_reduction() {
    let dir = TempDir::new().unwrap();
    let (paths, batches) = write_probe_files(&dir, 1, 32);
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
    for sql in [
        "SELECT * FROM (SELECT list_sum(xs) / 2 AS rate, k FROM t)
         WHERE rate < 1 OR rate > 2 ORDER BY k, rate",
        "SELECT * FROM (SELECT 1.0 - CAST(list_sum(xs) AS DOUBLE)
           / (2 * list_sum(list_transform(xs, lambda g: g IS NOT NULL))) AS rate, k, xs FROM t)
         WHERE rate > 0.9 OR rate < 0.1 ORDER BY k, rate, xs",
    ] {
        let plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let text = displayable(plan.as_ref()).indent(false).to_string();
        let filter = text
            .lines()
            .find(|line| line.contains("FilterExec:"))
            .unwrap();
        assert_eq!(filter.matches("rate@0").count(), 2, "{text}");
        assert_eq!(
            run_formatted(&ctx, sql).await,
            run_formatted(&ctx, &sql.replace("FROM t", "FROM reference")).await
        );
    }
    // The second comparison still needs an input absent from the select list.
    let sql = "SELECT rate, k FROM (SELECT list_sum(xs) / 2 AS rate, k, x FROM t)
               WHERE rate < 1 OR rate > x ORDER BY k, rate";
    assert_eq!(
        run_formatted(&ctx, sql).await,
        run_formatted(&ctx, &sql.replace("FROM t", "FROM reference")).await
    );
}
