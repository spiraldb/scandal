use super::*;
use parquet::file::metadata::ParquetMetaData;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::ObjectId;
use scandal::kernel::{LateMaterializationMode, ObjectLatencyProfile};
use scandal::plan::{LeafNode, ReadBuffers, ReadDiscovery};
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
    assert_eq!(
        leaf.reads(
            &RowSet::from_range(0..ROWS as u64),
            &ReadBuffers::empty(),
            &mut full
        )?,
        ReadDiscovery::Complete
    );
    assert_eq!(full.len(), 1);
    let mut sparse_unbuffered = Vec::new();
    assert_eq!(
        leaf.reads(&sparse, &ReadBuffers::empty(), &mut sparse_unbuffered)?,
        ReadDiscovery::Complete
    );
    assert_eq!(sparse_unbuffered, full);

    let split_ranges = leaf.planned_ranges(&sparse)?;
    assert_eq!(split_ranges.len(), 2);
    let start = chunk
        .dictionary_page_offset()
        .ok_or_else(|| vortex_err!("missing dictionary"))?
        .cast_unsigned();
    let end = chunk.data_page_offset().cast_unsigned();
    assert_eq!(split_ranges[0], start..end);
    let dict_target = scandal::io::ReadTarget::new(
        ObjectId(0),
        ByteRead::range(
            start,
            u32::try_from(end - start).map_err(|e| vortex_err!("{e}"))?,
        ),
    );
    let data_target = scandal::io::ReadTarget::new(
        ObjectId(0),
        ByteRead::range(
            split_ranges[1].start,
            u32::try_from(split_ranges[1].end - split_ranges[1].start)
                .map_err(|e| vortex_err!("{e}"))?,
        ),
    );
    let split = vec![
        scandal::io::IoRequest::new(
            dict_target,
            scandal::io::IoIntent::Fetch(scandal::io::FetchPriority::Normal),
        ),
        scandal::io::IoRequest::new(
            data_target,
            scandal::io::IoIntent::Fetch(scandal::io::FetchPriority::Normal),
        ),
    ];

    let offset = usize::try_from(start).map_err(|e| vortex_err!("{e}"))?;
    let prefix = bytes.slice(offset..offset + dict_target.read.len());
    let resident = ReadBuffers::from_entries(vec![(
        dict_target,
        BufferHandle::new_host(ByteBuffer::from(prefix.clone())),
    )]);
    let mut buffered = Vec::new();
    assert_eq!(
        leaf.reads(&sparse, &resident, &mut buffered)?,
        ReadDiscovery::Complete
    );
    assert_eq!(buffered, split);

    let offset = usize::try_from(end).map_err(|e| vortex_err!("{e}"))?;
    let data = bytes.slice(offset..offset + data_target.read.len());
    let resident = ReadBuffers::from_entries(vec![(
        data_target,
        BufferHandle::new_host(ByteBuffer::from(data)),
    )]);
    buffered.clear();
    assert_eq!(
        leaf.reads(&sparse, &resident, &mut buffered)?,
        ReadDiscovery::Complete
    );
    assert_eq!(buffered, split);

    // A gapped selection offers the prefix without making it a dependency.
    let gapped = RowSet::from_indices(vec![EARLY as u64, LATE as u64])?;
    let mut deferred = Vec::new();
    assert_eq!(
        leaf.reads(&gapped, &ReadBuffers::empty(), &mut deferred)?,
        ReadDiscovery::Conditional(dict_target)
    );
    assert!(!deferred.contains(&split[0]));
    let mut warm = Vec::new();
    let resident = ReadBuffers::from_entries(vec![(
        dict_target,
        BufferHandle::new_host(ByteBuffer::from(prefix)),
    )]);
    assert_eq!(
        leaf.reads(&gapped, &resident, &mut warm)?,
        ReadDiscovery::Complete
    );
    assert_eq!(
        warm.iter().filter(|req| req.target == dict_target).count(),
        1
    );
    Ok(())
}

fn measure_dictionary_reads(
    scan: &Scan,
    driver: &MemoryObjectDriver,
    dict_start: u64,
    dict_end: u64,
    mut visit: impl FnMut(vortex_array::ArrayRef) -> VortexResult<()>,
) -> VortexResult<(usize, u64)> {
    let mut worker = scan.worker();
    let mut waves = 0;

    let mut dict_bytes = 0u64;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
            ScanWorkerProgress::Batch(batch) => {
                visit(batch)?;
            }
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
        }
        let issued = scan.scheduler().issue_reads(None, 32);
        waves += usize::from(!issued.as_slice().is_empty());
        for (read, ack) in issued {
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
    Ok((waves, dict_bytes))
}

#[test]
fn sparse_projection_prices_conditional_dictionary_reads_by_latency() -> VortexResult<()> {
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
        for remote in [false, true] {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
            let profile = if remote {
                ObjectLatencyProfile::object_store()
            } else {
                ObjectLatencyProfile::nvme()
            };
            let object = scheduler.register(
                ObjectSpec::new(
                    ObjectIdentity::unique("mixed"),
                    16,
                    None,
                    Some(bytes.len() as u64),
                )
                .with_latency_profile(profile),
            );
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
            // Fix the row set on the remote path so filter fusion cannot prefetch
            // the whole payload before the selected pages are known.
            let plan = if remote {
                let rows = match flag {
                    1 => RowSet::from_indices(vec![LATE as u64])?,
                    2 => RowSet::from_indices(vec![EARLY as u64])?,
                    3 => RowSet::from_indices(vec![EARLY as u64, LATE as u64])?,
                    _ => continue,
                };
                Arc::new(Plan::selected(plan, scandal::RowRestriction::Include(rows)))
            } else {
                plan
            };
            let request = ScanRequest::project_columns(
                plan.dtype(),
                (!remote).then_some(pred),
                ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            )?;
            let scan = Scan::builder_with_scheduler(
                plan,
                request,
                Arc::clone(&scheduler),
                ScanOrder::RowOrdered,
            )?
            .with_late_materialization_mode(LateMaterializationMode::Adaptive)
            .start();
            let mut ctx = session.create_execution_ctx();
            let mut got = Vec::new();
            let (waves, dict_bytes) =
                measure_dictionary_reads(&scan, &driver, dict_start, dict_end, |batch| {
                    let array = batch.execute::<StructArray>(&mut ctx)?;
                    let values = array
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    got.extend_from_slice(values.as_slice::<i64>());
                    Ok(())
                })?;
            assert_eq!(got, expected);
            assert_eq!(
                dict_bytes,
                if flag == 1 && !remote {
                    0
                } else {
                    dict_end - dict_start
                },
                "flag {flag}, remote {remote}"
            );
            if remote {
                assert_eq!(
                    waves, 1,
                    "selected pages and optional dictionary share the first wave"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn split_data_run_declares_the_dictionary_without_revisiting() -> VortexResult<()> {
    let (_, meta, _) = mixed_dictionary_file()?;
    let chunk = meta.row_group(0).column(1);
    let mut pages = meta
        .page_index()
        .and_then(|idx| idx.offset_index(0, 1))
        .ok_or_else(|| vortex_err!("missing payload offset index"))?
        .page_locations()
        .clone();
    // Grow the last page in metadata only. No giant allocation is needed.
    let len = crate::metadata::MAX_SINGLE_READ_BYTES + 1;
    let last = pages
        .last_mut()
        .ok_or_else(|| vortex_err!("missing last page"))?;
    last.compressed_page_size = i32::try_from(len)?;
    let end = u64::try_from(last.offset)? + len;
    let dict = u64::try_from(
        chunk
            .dictionary_page_offset()
            .ok_or_else(|| vortex_err!("missing dictionary"))?,
    )?;
    let chunk = chunk
        .clone()
        .into_builder()
        .set_total_compressed_size(i64::try_from(end - dict)?)
        .build()
        .map_err(pq_err)?;
    let leaf = ParquetColumnChunk::new(
        ObjectId(0),
        end,
        ROWS as u64,
        0..ROWS as u64,
        chunk.clone(),
        chunk.column_descr_ptr(),
        Some(Arc::from(pages)),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        Arc::default(),
    );
    let mut requests = Vec::new();
    let rows = RowSet::from_range(LATE as u64..LATE as u64 + 1);
    assert_eq!(
        leaf.reads(&rows, &ReadBuffers::empty(), &mut requests)?,
        ReadDiscovery::Complete
    );
    let ranges: Vec<_> = requests
        .iter()
        .map(|r| r.target.read.response_range(None))
        .collect::<Option<_>>()
        .ok_or_else(|| vortex_err!("expected range reads"))?;
    assert_eq!(
        ranges,
        [
            dict..u64::try_from(chunk.data_page_offset())?,
            end - len..end - 1,
            end - 1..end
        ]
    );
    Ok(())
}

#[test]
fn parquet_column_chunk_reads_propagates_corrupt_range_errors() -> VortexResult<()> {
    let (bytes, meta, _) = mixed_dictionary_file()?;
    let chunk = meta.row_group(0).column(1);
    let pages = meta
        .page_index()
        .and_then(|index| index.offset_index(0, 1))
        .ok_or_else(|| vortex_err!("missing payload offset index"))?
        .page_locations();
    // Truncated file_len makes every page byte range fall out of bounds.
    let corrupt_leaf = ParquetColumnChunk::new(
        ObjectId(0),
        16,
        ROWS as u64,
        0..ROWS as u64,
        chunk.clone(),
        chunk.column_descr_ptr(),
        Some(Arc::from(pages.as_slice())),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        Arc::default(),
    );
    let mut out = Vec::new();
    let Err(err) = corrupt_leaf.reads(
        &RowSet::from_indices(vec![EARLY as u64, LATE as u64])?,
        &ReadBuffers::empty(),
        &mut out,
    ) else {
        vortex_bail!("out-of-bounds page ranges must return Err rather than empty reads");
    };
    assert!(!err.to_string().is_empty());
    assert!(out.is_empty());
    assert!(bytes.len() > 16);
    Ok(())
}

#[test]
fn sparse_filter_prices_dictionary_even_without_a_payload() -> VortexResult<()> {
    let (bytes, meta, payload) = mixed_dictionary_file()?;
    let chunk = meta.row_group(0).column(1);
    let dict_start = chunk
        .dictionary_page_offset()
        .ok_or_else(|| vortex_err!("missing dictionary"))? as u64;
    let dict_end = chunk.data_page_offset() as u64;
    let session = ParquetSession::new();
    for (row, mode, expected_waves) in [
        (LATE, LateMaterializationMode::Adaptive, 1),
        (LATE, LateMaterializationMode::AlwaysLate, 1),
        (EARLY, LateMaterializationMode::AlwaysLate, 2),
        (EARLY, LateMaterializationMode::Adaptive, 1),
    ] {
        let local = row == LATE && mode == LateMaterializationMode::Adaptive;
        let profile = if local {
            ObjectLatencyProfile::nvme()
        } else {
            ObjectLatencyProfile::object_store()
        };
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let object = scheduler.register(
            ObjectSpec::new(
                ObjectIdentity::unique("mixed-filter"),
                16,
                None,
                Some(bytes.len() as u64),
            )
            .with_latency_profile(profile),
        );
        let driver = MemoryObjectDriver::new();
        driver.insert(object, bytes.clone());
        let plan = ParquetPlanBuilder::new(session.clone(), object)
            .with_skip_runtime_zone_index(true)
            .with_target_morsel_rows(Some(ROWS as u64))
            .build(Arc::clone(&meta))?;
        let pred = bound::eq(
            bound::col("payload", plan.dtype().clone()),
            bound::lit(payload[row]),
        );
        // Fix the selection and leave no output fields. The only possible
        // second wave is the dictionary required by the page header.
        let rows = RowSet::from_range(row as u64..row as u64 + 1);
        let plan = Arc::new(Plan::selected(plan, scandal::RowRestriction::Include(rows)));
        let request = ScanRequest::project_columns(
            plan.dtype(),
            Some(pred),
            ColumnSelection::from_indices(Vec::new()),
        )?;
        let scan = Scan::builder_with_scheduler(
            plan,
            request,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_late_materialization_mode(mode)
        .start();
        let mut matched_rows = 0;
        let (waves, dict_bytes) =
            measure_dictionary_reads(&scan, &driver, dict_start, dict_end, |batch| {
                matched_rows += batch.len();
                Ok(())
            })?;
        assert_eq!(matched_rows, 1);
        assert_eq!(waves, expected_waves, "row {row}, mode {mode:?}");
        assert_eq!(
            dict_bytes,
            if row == LATE {
                0
            } else {
                dict_end - dict_start
            }
        );
    }
    Ok(())
}

#[test]
fn fused_payload_scan_fetches_dictionary_when_skipping_page_0_onto_dict_page() -> VortexResult<()> {
    // Pages 0..1 have flag=0, pages 2..3 (dict-encoded!) and 4..8 (PLAIN) have flag=1 (~70% live),
    // ensuring Adaptive late-materialization fuses payload into Wave 1 and enters `try_chain_morsel_decode`.
    let mut flags = vec![0_i64; ROWS];
    for f in &mut flags[2 * PAGE..9 * PAGE] {
        *f = 1;
    }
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
    assert!(!is_all_dictionary_encoded(meta.row_group(0).column(1)));

    // Run two consecutive morsels so EWMA warms up to ~70% selectivity and Wave-1 fusion activates
    // on the second morsel, directly exercising `try_chain_morsel_decode`.
    let session = ParquetSession::new();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let object = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("mixed-fused"),
        16,
        None,
        Some(bytes.len() as u64),
    ));
    let driver = MemoryObjectDriver::new();
    driver.insert(object, bytes);
    let single = ParquetPlanBuilder::new(session.clone(), object)
        .with_target_morsel_rows(Some(ROWS as u64))
        .build(Arc::clone(&meta))?;
    let plan = Plan::from_partitions(single.dtype().clone(), vec![Arc::clone(&single), single]);
    let pred = bound::eq(bound::col("flag", plan.dtype().clone()), bound::lit(1_i64));
    let request = ScanRequest::project_columns(
        plan.dtype(),
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan =
        Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?
            .with_late_materialization_mode(LateMaterializationMode::Adaptive)
            .start();
    let mut worker = scan.worker();
    let mut ctx = session.create_execution_ctx();
    let mut got = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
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
        let _ = driver.drive_sync(&scheduler, 32)?;
    }
    let mut expected = payload[2 * PAGE..9 * PAGE].to_vec();
    expected.extend_from_slice(&payload[2 * PAGE..9 * PAGE]);
    assert_eq!(got, expected);
    Ok(())
}

#[test]
fn unnest_with_mixed_dictionary_parent_and_element_fetches_dictionary_on_revisit()
-> VortexResult<()> {
    use scandal::plan::{
        Emit, FieldMask, FieldPath, FieldSource, ListMapping, UnnestNullHandling, UnnestSpec,
    };
    use vortex_array::dtype::{FieldNames, StructFields};
    use vortex_array::{ArrayRef, IntoArray as _};

    #[derive(Debug)]
    struct StaticOffsetsLeaf(ArrayRef);
    impl LeafNode for StaticOffsetsLeaf {
        fn row_count(&self) -> u64 {
            self.0.len() as u64
        }
        fn dtype(&self) -> &DType {
            self.0.dtype()
        }
        fn reads(
            &self,
            _: &RowSet,
            _: &ReadBuffers,
            _: &mut Vec<scandal::io::IoRequest>,
        ) -> VortexResult<ReadDiscovery> {
            Ok(ReadDiscovery::Complete)
        }
        fn decode(
            &self,
            rows: &RowSet,
            _: &ReadBuffers,
            _: &mut scandal::plan::DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let idx = PrimitiveArray::from_iter(rows.to_runs_vec().into_iter().flatten());
            self.0.clone().take(idx.into_array())
        }
    }

    #[derive(Debug)]
    struct SimpleFields {
        dtype: DType,
        children: Vec<Arc<Plan>>,
    }
    impl FieldSource for SimpleFields {
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            use scandal::plan::FieldMaskExt as _;
            Ok(masks
                .resolve_struct_indices(&self.dtype)
                .into_iter()
                .map(|i| (i, Arc::clone(&self.children[i])))
                .collect())
        }
    }

    let (bytes, meta, payload) = mixed_dictionary_file()?;
    let session = ParquetSession::new();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let object = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("mixed-unnest"),
        16,
        None,
        Some(bytes.len() as u64),
    ));
    let driver = MemoryObjectDriver::new();
    driver.insert(object, bytes.clone());

    let make_col = |col_idx: usize| -> VortexResult<Arc<Plan>> {
        let chunk = meta.row_group(0).column(col_idx);
        let pages = meta
            .page_index()
            .and_then(|index| index.offset_index(0, col_idx))
            .ok_or_else(|| vortex_err!("missing offset index for col {col_idx}"))?
            .page_locations();
        Ok(Arc::new(Plan::Leaf(Arc::new(ParquetColumnChunk::new(
            object,
            bytes.len() as u64,
            ROWS as u64,
            0..ROWS as u64,
            chunk.clone(),
            chunk.column_descr_ptr(),
            Some(Arc::from(pages.as_slice())),
            DType::Primitive(PType::I64, Nullability::NonNullable),
            Arc::default(),
        )))))
    };

    let offsets_arr = PrimitiveArray::from_iter(0_u64..=(ROWS as u64)).into_array();
    let offsets_plan = Arc::new(Plan::Leaf(Arc::new(StaticOffsetsLeaf(offsets_arr))));
    let elem_struct_dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["val"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let elem_struct_plan = Arc::new(Plan::Struct {
        row_count: ROWS as u64,
        fields: Arc::new(SimpleFields {
            dtype: elem_struct_dtype.clone(),
            children: vec![make_col(1)?],
        }),
    });
    let list_dtype = DType::List(
        Arc::new(elem_struct_dtype.clone()),
        Nullability::NonNullable,
    );
    let list_plan = Arc::new(Plan::List {
        dtype: list_dtype.clone(),
        row_count: ROWS as u64,
        mapping: ListMapping::Offsets(offsets_plan),
        validity: None,
        elements: elem_struct_plan,
    });
    let root_dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["flag", "parent_payload", "items"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dtype,
            ],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: ROWS as u64,
        fields: Arc::new(SimpleFields {
            dtype: root_dtype.clone(),
            children: vec![make_col(0)?, make_col(1)?, list_plan],
        }),
    });

    // Parent filter `flag == 2` selects row EARLY (dict-encoded page 2, skipping page 0);
    // element filter `val == payload[EARLY]` exercises `finish_unnest_elem_filter_io` Revisit;
    // projection of `parent_payload` + `items.val` exercises `finish_unnest_project_io` Revisit!
    let list_path = FieldPath::from_name("items");
    let elem_filter = bound::eq(
        bound::col("val", elem_struct_dtype),
        bound::lit(payload[EARLY]),
    );
    let vrow_dt = UnnestSpec::virtual_row_dtype(&root_dtype, &list_path, UnnestNullHandling::Drop)?;
    let proj = scandal::plan::pack(
        [
            ("parent_payload", scandal::plan::col("parent_payload")),
            (
                "elem_val",
                scandal::plan::get_item("val", scandal::plan::col("items")),
            ),
        ],
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    let spec = UnnestSpec::new(list_path, proj).with_element_filter(elem_filter);
    let parent_filter = bound::eq(bound::col("flag", root_dtype), bound::lit(2_i64));
    let request = ScanRequest::new(Some(parent_filter), Emit::unnest(spec));
    let scan =
        Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?
            .start();
    let mut worker = scan.worker();
    let mut ctx = session.create_execution_ctx();
    let mut got = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
            ScanWorkerProgress::Batch(batch) => {
                let array = batch.execute::<StructArray>(&mut ctx)?;
                let p = array
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                let e = array
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                for (&pv, &ev) in p.as_slice::<i64>().iter().zip(e.as_slice::<i64>()) {
                    got.push((pv, ev));
                }
            }
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
        }
        let _ = driver.drive_sync(&scheduler, 32)?;
    }
    assert_eq!(got, vec![(payload[EARLY], payload[EARLY])]);
    Ok(())
}
