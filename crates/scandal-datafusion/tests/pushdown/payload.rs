use super::*;

#[tokio::test]
async fn wide_top_n_decodes_payload_only_for_winning_groups() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("wide.parquet");
    // No bounds to skip a group. Each successive group beats every earlier key.
    let batch = RecordBatch::try_from_iter((0..17).map(|i| {
        let values = Int64Array::from_iter_values((0..65536).rev().map(|k| k + i));
        (format!("c{i}"), Arc::new(values) as ArrayRef)
    }))
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(8192))
        .set_dictionary_enabled(false)
        .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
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
    let table = ScandalTable::open([&path], scandal_formats::defaults())
        .await
        .unwrap();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let plan = ctx
        .sql("SELECT * FROM t ORDER BY c0 LIMIT 10")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let scan = probe_scan(&plan, "top_n=10");
    let result = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(
        result[0].column(16).as_ref(),
        &Int64Array::from_iter_values(16..26)
    );
    let stats = scan.downcast_ref::<ScandalExec>().unwrap().stats().unwrap();
    // Eight key pages and one page per payload column. Coalescing and
    // speculative reads may fetch bytes beyond the required pages.
    assert_eq!(stats.pages_decoded, 8 + 16, "{stats:?}");
    assert!(
        stats.bytes_read < path.metadata().unwrap().len(),
        "{stats:?}"
    );
}
