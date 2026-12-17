use super::*;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::kernel::LateMaterializationMode;

#[test]
fn sparse_projection_fetches_dictionary_only_for_selected_encoded_pages() -> VortexResult<()> {
    const PAGE: usize = 128;
    const ROWS: usize = 10 * PAGE;
    let early = 2 * PAGE + 7;
    let late = 9 * PAGE;
    let mut flags = vec![0_i64; ROWS];
    flags[early] = 2;
    flags[late] = 1;
    let payload: Vec<_> = (0_i64..ROWS as i64).map(|i| i * 17 + 3).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("flag", DataType::Int64, false),
        Field::new("payload", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(flags)),
            Arc::new(Int64Array::from(payload.clone())),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    // Unique i64 values fill the dictionary after four pages.
    let props = WriterProperties::builder()
        .set_dictionary_enabled(true)
        .set_column_dictionary_enabled(ColumnPath::from("flag"), false)
        .set_dictionary_page_size_limit(4 * PAGE * 8)
        .set_encoding(Encoding::PLAIN)
        .set_data_page_row_count_limit(PAGE)
        .set_write_batch_size(PAGE)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut raw = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut raw, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(raw);
    let meta = Arc::new(
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&bytes)
            .map_err(pq_err)?,
    );
    let chunk = meta.row_group(0).column(1);
    assert!(!is_all_dictionary_encoded(chunk));
    let dict_start = chunk
        .dictionary_page_offset()
        .ok_or_else(|| vortex_err!("missing dictionary"))? as u64;
    let dict_end = chunk.data_page_offset() as u64;
    let session = ParquetSession::new();
    for (flag, expected) in [
        (1_i64, vec![payload[late]]),
        (2, vec![payload[early]]),
        (0, vec![payload[early], payload[late]]),
    ] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let object = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("mixed"),
            16,
            None,
            Some(bytes.len() as u64),
        ));
        let driver = MemoryObjectDriver::new();
        driver.insert(object, bytes.clone());
        let plan = ParquetPlanBuilder::new(session.clone(), object)
            .with_target_morsel_rows(Some(ROWS as u64))
            .build(Arc::clone(&meta))?;
        let col = bound::col("flag", plan.dtype().clone());
        let pred = if flag == 0 {
            bound::gt_eq(col, bound::lit(1_i64))
        } else {
            bound::eq(col, bound::lit(flag))
        };
        let request = ScanRequest::project_columns(
            plan.dtype(),
            Some(pred),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;
        let scan = Scan::builder_with_scheduler(
            plan,
            request,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_late_materialization_mode(LateMaterializationMode::AlwaysLate)
        .start();
        let mut worker = scan.worker();
        let mut ctx = session.create_execution_ctx();
        let mut got = Vec::new();
        let mut dict_bytes = 0;
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                }
                ScanWorkerProgress::Batch(batch) => {
                    let array = batch.execute::<StructArray>(&mut ctx)?;
                    let values = array
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    got.extend_from_slice(values.as_slice::<i64>());
                }
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
            for (read, ack) in scheduler.issue_reads(None, 32) {
                if let ByteRead::Range {
                    byte_offset,
                    len_bytes,
                    ..
                } = read.read
                {
                    let end = byte_offset + u64::from(len_bytes);
                    dict_bytes += end
                        .min(dict_end)
                        .saturating_sub(byte_offset.max(dict_start));
                }
                ack.complete(
                    driver
                        .execute_read_sync(&read)
                        .ok_or_else(|| vortex_err!("expected an in-memory read"))?,
                );
            }
        }
        assert_eq!(got, expected);
        assert_eq!(
            dict_bytes,
            if flag == 1 { 0 } else { dict_end - dict_start },
            "flag {flag}"
        );
    }
    Ok(())
}
