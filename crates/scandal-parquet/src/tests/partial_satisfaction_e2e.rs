//! Slice 4A E2E Proof #1 (Parquet): 10-page partial-morsel satisfaction (`ConjunctSatisfaction::Partial`)
//! and projected-filter coalescing over a real Parquet v2 file with `ColumnIndex` + `OffsetIndex`.
//!
//! Layout (`1` RowGroup of `2,560` rows, `10` data pages of `256` rows each, `1` single 10-page
//! morsel `0..2560` via `with_target_morsel_rows(Some(2560))`):
//! - Pages `0..9` (`0..2304`): `filter_col` in `100..356` (`min >= 100 >= 50` -> 100% satisfied!).
//! - Page `9` (`2304..2560`): `filter_col` in `0..256` (`0..50` fails, `50..256` matches -> boundary!).
//!
//! Verifies:
//! 1. Unprojected filter column (`SELECT payload_col WHERE filter_col >= 50`):
//!    `ConjunctSatisfaction::Partial(0..2304)` skips physical I/O and page decode on ALL 9 interior
//!    `filter_col` pages (`0` overlaps with pages `0..9`) and reads ONLY boundary page `9`!
//! 2. Projected-filter coalescing (`SELECT filter_col, payload_col WHERE filter_col >= 50`):
//!    `filter_col` is read & cached ONCE across `active_rows` (`1` physical GET per page, NEVER
//!    double-fetching boundary page `9` for filter + projection) and sliced in-memory for boundary
//!    predicate evaluation.

use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use crate::{ParquetIoPump, ParquetPlanBuilder, ParquetSession};
use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, PhysicalRead,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext, bound};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

const PAGES: usize = 10;
const PAGE_ROWS: usize = 256;
const TOTAL_ROWS: usize = PAGES * PAGE_ROWS;

fn ranges_overlap(a: &Range<u64>, b: &Range<u64>) -> bool {
    a.start < b.end && b.start < a.end
}

fn drive_open<T, F: std::future::Future<Output = VortexResult<T>>>(
    scheduler: &IoScheduler,
    file_bytes: &Bytes,
    fut: F,
) -> VortexResult<T> {
    let mut pinned = Box::pin(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..2_048 {
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(res) => return res,
            Poll::Pending => {
                let _ = ParquetIoPump::pump_in_memory(scheduler, file_bytes);
            }
        }
    }
    vortex_bail!("open_pruned did not resolve within 2048 pump iterations")
}

fn make_uncoalesced_scheduler(
    file_bytes: &Bytes,
    name: &'static str,
) -> (Arc<IoScheduler>, ObjectId) {
    let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let spec = ObjectSpec::new(ObjectIdentity::named(name), 16, None, Some(file_len));
    let obj_id = scheduler.register(spec);
    (scheduler, obj_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ten_page_parquet_partial_satisfaction_skips_9_interior_pages_and_coalesces_projected_filter()
    -> VortexResult<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("filter_col", DataType::Int64, false),
            Field::new("payload_col", DataType::Int64, false),
        ]));

        let props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_max_row_group_row_count(Some(TOTAL_ROWS))
            .set_data_page_row_count_limit(PAGE_ROWS)
            .set_write_batch_size(PAGE_ROWS)
            .build();

        let mut expected_filter = Vec::new();
        let mut expected_payload = Vec::new();
        let mut batches = Vec::with_capacity(PAGES);
        for p in 0..PAGES {
            let mut f_vals = Vec::with_capacity(PAGE_ROWS);
            let mut p_vals = Vec::with_capacity(PAGE_ROWS);
            for r in 0..PAGE_ROWS {
                let global_row = i64::try_from(p * PAGE_ROWS + r).unwrap_or(0);
                let f_val = if p < 9 {
                    100 + i64::try_from(r).unwrap_or(0)
                } else {
                    i64::try_from(r).unwrap_or(0)
                };
                let p_val = global_row * 10;
                f_vals.push(f_val);
                p_vals.push(p_val);
                if f_val >= 50 {
                    expected_filter.push(f_val);
                    expected_payload.push(p_val);
                }
            }
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(f_vals)) as ArrowArrayRef,
                    Arc::new(Int64Array::from(p_vals)) as ArrowArrayRef,
                ],
            )
            .map_err(|e| vortex_err!("RecordBatch::try_new failed: {e}"))?;
            batches.push(batch);
        }
        assert_eq!(expected_payload.len(), 2_510);

        let mut raw = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(props))
            .map_err(|e| vortex_err!("ArrowWriter::try_new failed: {e}"))?;
        for batch in &batches {
            writer
                .write(batch)
                .map_err(|e| vortex_err!("ArrowWriter::write failed: {e}"))?;
        }
        writer
            .close()
            .map_err(|e| vortex_err!("ArrowWriter::close failed: {e}"))?;
        let pq_bytes = Bytes::from(raw);
        let file_len = u64::try_from(pq_bytes.len()).unwrap_or(0);

        // Extract exact physical byte ranges of `filter_col` (column 0) across all 10 pages!
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&pq_bytes)
            .map_err(|e| vortex_err!("ParquetMetaDataReader failed: {e}"))?;
        let page_idx = meta
            .page_index()
            .ok_or_else(|| vortex_err!("missing page_index"))?;
        let filter_off_idx = page_idx
            .offset_index(0, 0)
            .ok_or_else(|| vortex_err!("missing offset_index(0, 0)"))?;
        let filter_page_locs = filter_off_idx.page_locations();
        vortex_ensure!(
            filter_page_locs.len() == PAGES,
            "expected {PAGES} data pages on filter_col, got {}",
            filter_page_locs.len()
        );
        let filter_page_ranges: Vec<Range<u64>> = filter_page_locs
            .iter()
            .map(|loc| {
                let start = u64::try_from(loc.offset).unwrap_or(0);
                let len = u64::try_from(loc.compressed_page_size).unwrap_or(0);
                start..(start + len)
            })
            .collect();
        let interior_filter_pages = &filter_page_ranges[0..9];
        let boundary_filter_page = &filter_page_ranges[9];

        // =========================================================================
        // Case 1: Unprojected filter column (`SELECT payload_col WHERE filter_col >= 50`)
        // Single 10-page morsel (`target_morsel_rows = TOTAL_ROWS = 2560`)!
        // =========================================================================
        let pq_session1 = ParquetSession::new();
        let (sched1, obj1) = make_uncoalesced_scheduler(&pq_bytes, "ten_page_unproj.parquet");
        let drv1 = MemoryObjectDriver::new();
        drv1.insert(obj1, pq_bytes.clone());

        // Probe schema via a lightweight metadata open or compile directly after open_pruned:
        let needed_all = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]);
        let plan1 = {
            let scope = sched1.scope();
            let mut open_sess = scope.session();
            let mut node_io = IoContext::new(&scope, &mut open_sess);
            // Build conjunct over `{ filter_col: i64, payload_col: i64 }`:
            let probe_dt = vortex_array::dtype::DType::Struct(
                vortex_array::dtype::StructFields::new(
                    vortex_array::dtype::FieldNames::from(["filter_col", "payload_col"]),
                    vec![
                        vortex_array::dtype::DType::Primitive(
                            vortex_array::dtype::PType::I64,
                            vortex_array::dtype::Nullability::NonNullable,
                        ),
                        vortex_array::dtype::DType::Primitive(
                            vortex_array::dtype::PType::I64,
                            vortex_array::dtype::Nullability::NonNullable,
                        ),
                    ],
                ),
                vortex_array::dtype::Nullability::NonNullable,
            );
            let pred_probe = bound::gt_eq(
                bound::col("filter_col", probe_dt.clone()),
                bound::lit(50_i64),
            );
            let request_probe = ScanRequest::project_columns(
                &probe_dt,
                Some(pred_probe),
                ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            )?;
            let builder = ParquetPlanBuilder::new(pq_session1.clone(), obj1)
                .with_tail_prefetch(512)
                .with_target_morsel_rows(Some(TOTAL_ROWS as u64));
            drive_open(
                &sched1,
                &pq_bytes,
                builder.open_pruned(
                    file_len,
                    &needed_all,
                    request_probe.for_expansion(&pq_session1).open_conjuncts(),
                    &mut node_io,
                ),
            )?
        };

        let schema_dt = plan1.dtype().clone();
        let pred1 = bound::gt_eq(
            bound::col("filter_col", schema_dt.clone()),
            bound::lit(50_i64),
        );
        let request1 = ScanRequest::project_columns(
            &schema_dt,
            Some(pred1),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;

        let scan1 =
            Scan::open_with_scheduler(plan1, request1, Arc::clone(&sched1), ScanOrder::RowOrdered)?;
        let mut worker1 = scan1.worker();
        let mut scan1_read_ranges: Vec<Range<u64>> = Vec::new();
        let mut scan1_batches = Vec::new();
        loop {
            match worker1.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker1.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(arr) => scan1_batches.push(arr),
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
            let mut prs: Vec<PhysicalRead> = Vec::new();
            sched1.take_reads(32, &mut prs);
            for pr in prs {
                if let ByteRead::Range {
                    byte_offset: offset,
                    len_bytes: len,
                    ..
                } = pr.read
                {
                    scan1_read_ranges.push(offset..(offset + u64::from(len)));
                }
                let id = pr.id;
                if let Some(r) = drv1.execute_read_sync(&pr) {
                    sched1.complete(id, r);
                }
            }
        }

        for (p_idx, forbidden) in interior_filter_pages.iter().enumerate() {
            let hit = scan1_read_ranges
                .iter()
                .any(|rr| ranges_overlap(rr, forbidden));
            assert!(
                !hit,
                "Unprojected filter_col interior page {p_idx} ({forbidden:?}) MUST NOT be read! Reads: {scan1_read_ranges:?}"
            );
        }
        let boundary_reads1 = scan1_read_ranges
            .iter()
            .filter(|rr| ranges_overlap(rr, boundary_filter_page))
            .count();
        assert_eq!(
            boundary_reads1, 1,
            "Boundary page 9 of filter_col must be read exactly once!"
        );

        let mut exec_ctx = pq_session1.create_execution_ctx();
        let mut got_payload1 = Vec::new();
        for b in scan1_batches {
            let st = b.execute::<StructArray>(&mut exec_ctx)?;
            let p = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            got_payload1.extend_from_slice(p.as_slice::<i64>());
        }
        assert_eq!(got_payload1, expected_payload);

        // =========================================================================
        // Case 2: Projected-filter coalescing (`SELECT filter_col, payload_col WHERE filter_col >= 50`)
        // `filter_col` IS projected -> read & cached ONCE across `active_rows` (`1` physical GET on
        // boundary page 9, NEVER fetched twice!) and sliced in-memory for page 9 evaluation!
        // =========================================================================
        let pq_session2 = ParquetSession::new();
        let (sched2, obj2) = make_uncoalesced_scheduler(&pq_bytes, "ten_page_proj.parquet");
        let drv2 = MemoryObjectDriver::new();
        drv2.insert(obj2, pq_bytes.clone());

        let pred2 = bound::gt_eq(
            bound::col("filter_col", schema_dt.clone()),
            bound::lit(50_i64),
        );
        let request2 = ScanRequest::project_columns(
            &schema_dt,
            Some(pred2),
            ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]),
        )?;

        let plan2 = {
            let scope = sched2.scope();
            let mut open_sess = scope.session();
            let mut node_io = IoContext::new(&scope, &mut open_sess);
            let expansion = request2.for_expansion(&pq_session2);
            let builder = ParquetPlanBuilder::new(pq_session2, obj2)
                .with_tail_prefetch(512)
                .with_target_morsel_rows(Some(TOTAL_ROWS as u64));
            drive_open(
                &sched2,
                &pq_bytes,
                builder.open_pruned(
                    file_len,
                    &needed_all,
                    expansion.open_conjuncts(),
                    &mut node_io,
                ),
            )?
        };

        let scan2 =
            Scan::open_with_scheduler(plan2, request2, Arc::clone(&sched2), ScanOrder::RowOrdered)?;
        let mut worker2 = scan2.worker();
        let mut scan2_read_ranges: Vec<Range<u64>> = Vec::new();
        let mut scan2_batches = Vec::new();
        loop {
            match worker2.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker2.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(arr) => scan2_batches.push(arr),
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
            let mut prs: Vec<PhysicalRead> = Vec::new();
            sched2.take_reads(32, &mut prs);
            for pr in prs {
                if let ByteRead::Range {
                    byte_offset: offset,
                    len_bytes: len,
                    ..
                } = pr.read
                {
                    scan2_read_ranges.push(offset..(offset + u64::from(len)));
                }
                let id = pr.id;
                if let Some(r) = drv2.execute_read_sync(&pr) {
                    sched2.complete(id, r);
                }
            }
        }

        for (p_idx, p_range) in filter_page_ranges.iter().enumerate() {
            let count = scan2_read_ranges
                .iter()
                .filter(|rr| ranges_overlap(rr, p_range))
                .count();
            assert_eq!(
                count, 1,
                "Projected-filter coalescing must read filter_col page {p_idx} ONCE (not twice!), got {count}"
            );
        }

        let mut got_filter2 = Vec::new();
        let mut got_payload2 = Vec::new();
        for b in scan2_batches {
            let st = b.execute::<StructArray>(&mut exec_ctx)?;
            let f = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            let p = st
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            got_filter2.extend_from_slice(f.as_slice::<i64>());
            got_payload2.extend_from_slice(p.as_slice::<i64>());
        }
        assert_eq!(got_filter2, expected_filter);
        assert_eq!(got_payload2, expected_payload);

        Ok(())
    }
}
