use super::*;
use arrow_array::StructArray;
use arrow_schema::Field;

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
    let distinct =
        "SELECT count(*), count(DISTINCT deep.inner.b), count(s.a) FROM t WHERE deep.inner.b > 0";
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
