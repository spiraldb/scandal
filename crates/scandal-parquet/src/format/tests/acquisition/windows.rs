//! Scheduling a projected page once must still allow finer predicate proofs.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt32Array, UInt64Array};
use bytes::Bytes;
use futures::future::BoxFuture;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::format::ScanHints;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::ByteRead;
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, ColumnSelection, DeleteSource, Emit, FieldOrdinal,
    IntegerSum, IoContext, LazyNode, NumericalAggregateOpts, Plan, RowSet, SumWidth, bound,
};
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{Trace, open_file};
use crate::metadata::pq_err;
use crate::tests::run_sans_io;

#[test]
fn unused_wide_column_cannot_split_a_demanded_page() -> VortexResult<()> {
    // Each payload page crosses multiple filter pages. The large string column
    // would cut every payload page if its resident index drove scheduling.
    let rows = 0..1_536_u64;
    let keep = |row: u64| (row / 192).is_multiple_of(2) || row % 2 == 1;
    let strings = "x".repeat(96);
    let batch = RecordBatch::try_from_iter([
        (
            "filter",
            Arc::new(UInt32Array::from_iter_values(
                rows.clone().map(|row| u32::from(keep(row))),
            )) as ArrayRef,
        ),
        (
            "payload",
            Arc::new(UInt64Array::from_iter_values(rows.clone())) as ArrayRef,
        ),
        (
            "unused",
            Arc::new(StringArray::from_iter_values(
                rows.clone().map(|_| &strings),
            )) as ArrayRef,
        ),
    ])
    .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(512)
        .set_column_data_page_size_limit(ColumnPath::from("filter"), 750)
        .set_column_data_page_size_limit(ColumnPath::from("unused"), 38_000)
        .set_write_batch_size(64)
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(out);
    let (scheduler, object, file) = open_file(&bytes, ObjectLatencyProfile::in_memory(), true)?;
    let indexes = file
        .metadata()
        .page_index()
        .ok_or_else(|| vortex_err!("missing index"))?;
    let pages = |col| {
        indexes
            .offset_index(0, col)
            .map(|index| index.page_locations())
            .ok_or_else(|| vortex_err!("missing column index"))
    };
    for (col, step) in [(0, 192), (1, 512), (2, 384)] {
        let starts = pages(col)?
            .iter()
            .map(|p| p.first_row_index)
            .collect::<Vec<_>>();
        assert_eq!(starts, (0..1_536).step_by(step).collect::<Vec<_>>());
    }
    let filter = bound::eq(
        bound::col("filter", file.dtype().clone()),
        bound::lit(1_u32),
    );
    let request = ScanRequest::project_columns(
        file.dtype(),
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?
    .with_hints(ScanHints {
        target_morsel_rows: Some(256),
        ..ScanHints::default()
    });
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file.clone()))),
        request,
        scheduler,
        ScanOrder::RowOrdered,
    )?;
    let trace = Trace::drive(&scan, object, bytes, |_| {})?;
    assert_eq!(
        trace.payload,
        rows.filter(|&row| keep(row)).collect::<Vec<_>>()
    );
    let (start, len) = file.metadata().row_group(0).column(2).byte_range();
    assert!(!trace.touches(start..start + len));
    for (i, page) in pages(0)?.iter().enumerate() {
        let start = u64::try_from(page.offset)?;
        assert_eq!(
            trace.touches(start..start + u64::try_from(page.compressed_page_size)?),
            i % 2 == 1
        );
    }
    for page in pages(1)? {
        let offset = u64::try_from(page.offset)?;
        let reads = trace
            .reads
            .iter()
            .filter(|read| read.contains(&offset))
            .count();
        assert_eq!(
            reads, 1,
            "repeated payload read at {offset}, {:?}",
            trace.reads
        );
    }
    Ok(())
}

#[test]
fn discharged_group_skips_cold_indexes_but_preserves_requested_cuts() -> VortexResult<()> {
    let bytes = super::write_keys(UInt64Array::from_iter_values(0..128), 64)?;
    for coarse in [true, false] {
        let (scheduler, object, file) = open_file(
            &bytes,
            if coarse {
                ObjectLatencyProfile::object_store()
            } else {
                ObjectLatencyProfile::in_memory()
            },
            false,
        )?;
        let dtype = file.dtype();
        let request = ScanRequest::project_columns(
            dtype,
            Some(bound::gt_eq(
                bound::col("id", dtype.clone()),
                bound::lit(32_u64),
            )),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?
        .with_hints(ScanHints {
            target_morsel_rows: (!coarse).then_some(16),
            ..ScanHints::default()
        });
        let scan = Scan::builder_with_scheduler(
            Arc::new(Plan::Lazy(Arc::new(file.clone()))),
            request,
            scheduler,
            ScanOrder::RowOrdered,
        )?
        .with_options(
            scandal::operator::scan::ScanOptions::new()
                .with_evidence_policy(scandal::operator::scan::EvidencePolicy::WaitForEvidence),
        )
        .start();
        let trace = Trace::drive(&scan, object, bytes.clone(), |_| {})?;
        assert_eq!(trace.payload, (32..128).collect::<Vec<_>>());
        for (id, group) in file.metadata().row_groups().iter().enumerate() {
            let key = group.column(0);
            let stats = key
                .column_index_range()
                .ok_or_else(|| vortex_err!("missing key stats"))?;
            assert_eq!(
                trace.touches(stats),
                id == 0,
                "group {id} key stats, coarse={coarse}"
            );
            let offsets = group
                .column(1)
                .offset_index_range()
                .ok_or_else(|| vortex_err!("missing payload offsets"))?;
            assert_eq!(
                trace.touches(offsets),
                id == 0 || !coarse,
                "group {id} payload offsets"
            );
            if id == 1 {
                let offsets = key
                    .offset_index_range()
                    .ok_or_else(|| vortex_err!("missing key offsets"))?;
                assert!(!trace.touches(offsets));
            }
        }
    }

    // Under Adaptive on high-TTFB S3, mandatory projected OffsetIndex needs (target_morsel_rows)
    // are still honored even on a tiny row group.
    let (scheduler, object, file) = open_file(&bytes, ObjectLatencyProfile::object_store(), false)?;
    let dtype = file.dtype();
    let request = ScanRequest::project_columns(
        dtype,
        Some(bound::gt_eq(
            bound::col("id", dtype.clone()),
            bound::lit(32_u64),
        )),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?
    .with_hints(ScanHints {
        target_morsel_rows: Some(16),
        ..ScanHints::default()
    });
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file.clone()))),
        request,
        scheduler,
        ScanOrder::RowOrdered,
    )?;
    let trace = Trace::drive(&scan, object, bytes, |_| {})?;
    assert_eq!(trace.payload, (32..128).collect::<Vec<_>>());
    let payload_offsets = file
        .metadata()
        .row_group(0)
        .column(1)
        .offset_index_range()
        .ok_or_else(|| vortex_err!("missing payload offsets"))?;
    assert!(
        trace.touches(payload_offsets),
        "mandatory projected OffsetIndex must still be fetched on S3 under Adaptive"
    );

    // P1-3 regression: when the filter column's OffsetIndex is already cached in `base_pi`
    // while its ColumnIndex and a projected column's OffsetIndex (`batch.later`) are cold,
    // high-TTFB S3 ROI gating may skip the cold ColumnIndex (`batch.proofs`) but must still
    // fetch the mandatory projected OffsetIndex from `batch.later`.
    let single_rg = super::write_keys(UInt64Array::from_iter_values(0..64), 64)?;
    let (scheduler, object, file) =
        open_file(&single_rg, ObjectLatencyProfile::object_store(), false)?;
    let dtype = file.dtype();
    let warm_key_offsets = ScanRequest::project_columns(
        dtype,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?
    .with_hints(ScanHints {
        target_morsel_rows: Some(16),
        ..ScanHints::default()
    });
    let warm_scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file.clone()))),
        warm_key_offsets,
        Arc::clone(&scheduler),
        ScanOrder::RowOrdered,
    )?;
    let _ = Trace::drive(&warm_scan, object, single_rg.clone(), |_| {})?;

    let filtered = ScanRequest::project_columns(
        dtype,
        Some(bound::gt_eq(
            bound::col("id", dtype.clone()),
            bound::lit(32_u64),
        )),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?
    .with_hints(ScanHints {
        target_morsel_rows: Some(16),
        ..ScanHints::default()
    });
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file.clone()))),
        filtered,
        scheduler,
        ScanOrder::RowOrdered,
    )?;
    let trace = Trace::drive(&scan, object, single_rg, |_| {})?;
    assert_eq!(trace.payload, (32..64).collect::<Vec<_>>());
    let rg0 = file.metadata().row_group(0);
    let key_stats = rg0
        .column(0)
        .column_index_range()
        .ok_or_else(|| vortex_err!("missing key column index"))?;
    let payload_offsets = rg0
        .column(1)
        .offset_index_range()
        .ok_or_else(|| vortex_err!("missing payload offsets"))?;
    assert!(
        !trace.touches(key_stats),
        "cold filter ColumnIndex on tiny S3 row group should be skipped by ROI gate"
    );
    assert!(
        trace.touches(payload_offsets),
        "mandatory deferred payload OffsetIndex (`batch.later`) must still be fetched"
    );
    Ok(())
}

#[derive(Debug)]
struct DeleteFirstRow;

impl DeleteSource for DeleteFirstRow {
    fn fetch_deleted<'a>(
        &'a self,
        live: &'a RowSet,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move { Ok(live.intersect(&RowSet::from_range(0..1))) })
    }
}

#[test]
fn group_minimum_retires_before_computed_sum_reads_offsets() -> VortexResult<()> {
    check_group_minimum(false)?;
    check_group_minimum(true)
}

fn check_group_minimum(delete_first: bool) -> VortexResult<()> {
    let bytes = super::write_keys(UInt64Array::from_iter_values(1..129), 64)?;
    let (scheduler, object, file) = open_file(&bytes, ObjectLatencyProfile::in_memory(), false)?;
    let dtype = file.dtype();
    let minimum = AggRequest::expr(
        bound::col("id", dtype.clone()),
        Min.bind(NumericalAggregateOpts::default()),
    );
    let input = bound::checked_add(bound::col("payload", dtype.clone()), bound::lit(1_u64));
    let total = AggRequest::expr(input, IntegerSum.bind(SumWidth::Wrapping));
    let request = ScanRequest::new(None, Emit::scalar_aggregate(vec![minimum, total]))
        .with_reorderable_aggregates(|_| true)
        .with_hints(ScanHints {
            target_morsel_rows: Some(16),
            ..Default::default()
        });
    // Start at the group sequence so a file-level minimum cannot mask the
    // visibility proof needed before deferred page acquisition.
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let mut file_request = request.clone();
    if delete_first {
        file_request = file_request.with_deletes(Arc::new(DeleteFirstRow));
    }
    let expansion = file_request.for_expansion(&crate::ParquetSession::new());
    let (plan, reads, _) = run_sans_io(&scheduler, &bytes, file.plan_file(&expansion, &mut io))?;
    assert_eq!(reads, 0);
    let scan = Scan::open_with_scheduler(
        plan.plan,
        request,
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?;
    let mut worker = scan.worker();
    let driver = MemoryObjectDriver::new();
    driver.insert(object, bytes);
    let mut trace = Trace::default();
    for _ in 0..512 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {
                for (read, ack) in scheduler.issue_reads(None, usize::MAX) {
                    let ByteRead::Range {
                        byte_offset,
                        len_bytes,
                        ..
                    } = read.read
                    else {
                        vortex_bail!("unexpected suffix read")
                    };
                    trace
                        .reads
                        .push(byte_offset..byte_offset + u64::from(len_bytes));
                    ack.complete(
                        driver
                            .execute_read_sync(&read)
                            .ok_or_else(|| vortex_err!("missing read"))?,
                    );
                }
            }
            ScanWorkerProgress::Batch(_) => vortex_bail!("unexpected scalar batch"),
            ScanWorkerProgress::Done => {
                let result = worker.finish_aggregates()?;
                let first = if delete_first { 2 } else { 1 };
                assert_eq!(u64::try_from(&result[0])?, first);
                assert_eq!(u64::try_from(&result[1])?, (first..=128_u64).sum::<u64>());
                for group in file.metadata().row_groups() {
                    let (start, size) = group.column(0).byte_range();
                    if !delete_first {
                        assert!(!trace.touches(start..start + size));
                    }
                    let offsets = |i| {
                        group
                            .column(i)
                            .offset_index_range()
                            .ok_or_else(|| vortex_err!("missing offsets"))
                    };
                    assert_eq!(trace.touches(offsets(0)?), delete_first);
                    assert!(trace.touches(offsets(1)?));
                }
                return Ok(());
            }
        }
    }
    vortex_bail!("aggregate scan stalled")
}

#[test]
fn filtered_count_consumes_footer_proofs_before_any_page_read() -> VortexResult<()> {
    // The first group fails, the second satisfies. The worker needs
    // neither the deferred page index nor a payload from either group.
    for (stats, resident) in [
        (EnabledStatistics::Chunk, false),
        (EnabledStatistics::Page, false),
        (EnabledStatistics::Page, true),
    ] {
        let bytes = super::write_keys_with_stats(UInt64Array::from_iter_values(0..128), 64, stats)?;
        let (scheduler, _, file) =
            open_file(&bytes, ObjectLatencyProfile::object_store(), resident)?;
        let filter = bound::gt_eq(bound::col("id", file.dtype().clone()), bound::lit(64_u64));
        let request = ScanRequest::new(
            Some(filter),
            Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        );
        let scan = Scan::open_with_scheduler(
            Arc::new(Plan::Lazy(Arc::new(file))),
            request,
            Arc::clone(&scheduler),
            ScanOrder::Unordered,
        )?;
        let mut worker = scan.worker();
        for _ in 0..512 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    assert!(
                        scheduler.issue_reads(None, usize::MAX).next().is_none(),
                        "unexpected storage dependency, resident={resident}"
                    );
                }
                ScanWorkerProgress::Batch(_) => vortex_bail!("unexpected count batch"),
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(u64::try_from(&worker.finish_aggregates()?[0])?, 64);
    }
    Ok(())
}
