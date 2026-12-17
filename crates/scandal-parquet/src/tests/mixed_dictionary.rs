use super::*;
use parquet::file::metadata::ParquetMetaData;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::ObjectId;
use scandal::kernel::LateMaterializationMode;
use scandal::plan::{LeafNode, ProjectionReads, ReadBuffers};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use crate::ParquetColumnChunk;

const PAGE: usize = 128;
const ROWS: usize = 10 * PAGE;
const EARLY: usize = 2 * PAGE + 7;
const LATE: usize = 9 * PAGE;

fn mixed_dictionary_file() -> VortexResult<(Bytes, Arc<ParquetMetaData>, Vec<i64>)> {
    let mut flags = vec![0_i64; ROWS];
    flags[EARLY] = 2;
    flags[LATE] = 1;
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
    Ok((bytes, meta, payload))
}

#[test]
fn sparse_filter_and_projection_reads_respect_cached_ranges() -> VortexResult<()> {
    let (bytes, meta, _) = mixed_dictionary_file()?;
    let chunk = meta.row_group(0).column(1);
    let pages = meta
        .page_index()
        .and_then(|index| index.offset_index(0, 1))
        .ok_or_else(|| vortex_err!("missing payload offset index"))?
        .page_locations();
    assert_eq!(pages.len(), ROWS / PAGE);
    let sparse = RowSet::from_indices(
        pages
            .iter()
            .map(|p| p.first_row_index.cast_unsigned() + 1)
            .collect(),
    )?;
    let leaf = ParquetColumnChunk::new(
        ObjectId(0),
        bytes.len() as u64,
        ROWS as u64,
        0..ROWS as u64,
        chunk.clone(),
        chunk.column_descr_ptr(),
        Some(Arc::from(pages.as_slice())),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        Arc::default(),
    );
    let mut full = Vec::new();
    leaf.reads(&RowSet::from_range(0..ROWS as u64), &mut full);
    assert_eq!(full.len(), 1);
    let mut projected = Vec::new();
    assert_eq!(
        leaf.projection_reads(&sparse, &ReadBuffers::empty(), &mut projected),
        ProjectionReads::Complete
    );
    assert_eq!(projected, full);
    let mut filtered = Vec::new();
    leaf.filter_reads(&sparse, &ReadBuffers::empty(), &mut filtered);
    assert_eq!(filtered, full);

    let mut split = Vec::new();
    leaf.reads(&sparse, &mut split);
    assert_eq!(split.len(), 2);
    let start = chunk
        .dictionary_page_offset()
        .ok_or_else(|| vortex_err!("missing dictionary"))?
        .cast_unsigned();
    let end = chunk.data_page_offset().cast_unsigned();
    assert_eq!(split[0].target.read.response_range(None), Some(start..end));
    let offset = usize::try_from(start).map_err(|e| vortex_err!("{e}"))?;
    let prefix = bytes.slice(offset..offset + split[0].target.read.len());
    let resident = ReadBuffers::from_entries(vec![(
        split[0].target,
        BufferHandle::new_host(ByteBuffer::from(prefix)),
    )]);
    projected.clear();
    assert_eq!(
        leaf.projection_reads(&sparse, &resident, &mut projected),
        ProjectionReads::Complete
    );
    assert_eq!(projected, split);
    filtered.clear();
    leaf.filter_reads(&sparse, &resident, &mut filtered);
    assert_eq!(filtered, split);

    let offset = usize::try_from(end).map_err(|e| vortex_err!("{e}"))?;
    let data = bytes.slice(offset..offset + split[1].target.read.len());
    let resident = ReadBuffers::from_entries(vec![(
        split[1].target,
        BufferHandle::new_host(ByteBuffer::from(data)),
    )]);
    filtered.clear();
    leaf.filter_reads(&sparse, &resident, &mut filtered);
    assert_eq!(filtered, split);

    // Filters need the dictionary up front even when projection can defer it.
    let gapped = RowSet::from_indices(vec![EARLY as u64, LATE as u64])?;
    projected.clear();
    assert_eq!(
        leaf.projection_reads(&gapped, &ReadBuffers::empty(), &mut projected),
        ProjectionReads::Revisit
    );
    filtered.clear();
    leaf.filter_reads(&gapped, &ReadBuffers::empty(), &mut filtered);
    assert_eq!(filtered[0], split[0]);
    assert_eq!(filtered[1..], projected);
    Ok(())
}

#[test]
fn sparse_projection_fetches_dictionary_only_for_selected_encoded_pages() -> VortexResult<()> {
    let (bytes, meta, payload) = mixed_dictionary_file()?;
    let chunk = meta.row_group(0).column(1);
    assert!(!is_all_dictionary_encoded(chunk));
    let dict_start = chunk
        .dictionary_page_offset()
        .ok_or_else(|| vortex_err!("missing dictionary"))? as u64;
    let dict_end = chunk.data_page_offset() as u64;
    let session = ParquetSession::new();
    for (flag, expected) in [
        (1_i64, vec![payload[LATE]]),
        (2, vec![payload[EARLY]]),
        // Both dictionary and plain pages, with a gap between them.
        (3, vec![payload[EARLY], payload[LATE]]),
        // Sparse rows but no missing pages. Decode from one chunk buffer.
        (
            0,
            payload
                .iter()
                .enumerate()
                .filter_map(|(i, &v)| (i != EARLY && i != LATE).then_some(v))
                .collect(),
        ),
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
        let pred = if flag == 3 {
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
