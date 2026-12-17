//! Keep the IN list size and enclosing range fixed while varying page coverage.
#![allow(clippy::tests_outside_test_module)]

use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::{
    EvidencePolicy, Scan, ScanOptions, ScanOrder, ScanRequest, ScanWorkerProgress,
};
use scandal::plan::{ColumnSelection, IoContext, LazyNode, Plan, col, in_list_of};
use scandal_parquet::pages::trim_thread_local_page_caches;
use scandal_parquet::{ParquetFile, ParquetIoPump, ParquetSession};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

const PAGES: usize = 64;
const WIDTH: usize = 512;

fn fixture() -> VortexResult<Bytes> {
    let ids = Int32Array::from_iter_values(0..i32::try_from(PAGES * WIDTH)?);
    let batch = RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef)])
        .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(WIDTH)
        .set_write_batch_size(WIDTH)
        .build();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props))
        .map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    Ok(Bytes::from(bytes))
}

fn open(spec: &ObjectSpec, bytes: &Bytes) -> VortexResult<ParquetFile> {
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = io.scope();
    let mut session = scope.session();
    let mut context = IoContext::new(&scope, &mut session);
    let mut future = std::pin::pin!(ParquetFile::open_with_page_indexes(
        spec,
        ParquetSession::new(),
        &mut context,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..1024 {
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            return result;
        }
        ParquetIoPump::pump_in_memory(&io, bytes);
    }
    vortex_bail!("open stalled")
}

fn scan(bytes: &Bytes, coverage: usize, round: Option<usize>) -> VortexResult<()> {
    let spec = ObjectSpec::new(
        ObjectIdentity::unique("membership.parquet"),
        16,
        None,
        Some(u64::try_from(bytes.len())?),
    );
    let file = open(&spec, bytes)?;
    let meta = Arc::clone(file.metadata());
    assert_eq!(meta.num_row_groups(), 1);
    let index = meta
        .page_index()
        .ok_or_else(|| vortex_err!("missing page index"))?;
    assert!(index.column_index(0, 0).is_some());
    let pages = index
        .offset_index(0, 0)
        .ok_or_else(|| vortex_err!("missing offsets"))?
        .page_locations();
    assert_eq!(pages.len(), PAGES);
    let mut expected = Vec::new();
    let mut wanted = [false; PAGES];
    for i in 0..coverage {
        let page = i * (PAGES - 1) / (coverage - 1);
        wanted[page] = true;
        // Include both file endpoints, including when there is one hit per page.
        let hits = PAGES / coverage;
        let start = if page == PAGES - 1 {
            PAGES * WIDTH - hits
        } else {
            page * WIDTH
        };
        for id in start..start + hits {
            expected.push(i32::try_from(id)?);
        }
    }
    let filter = in_list_of(
        col("id"),
        DType::Primitive(PType::I32, Nullability::NonNullable),
        expected.iter().copied().map(Scalar::from).collect(),
    )?
    .bind(file.dtype())?;
    let request = ScanRequest::project_columns(file.dtype(), Some(filter), ColumnSelection::all())?;
    let plan = Arc::new(Plan::Lazy(Arc::new(file)));
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let driver = MemoryObjectDriver::new();
    driver.insert(io.register(spec), bytes.clone());
    let mut ranges = Vec::new();
    let mut rows = Vec::new();
    trim_thread_local_page_caches();
    let start = Instant::now();
    let scan = Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::RowOrdered)?
        .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::WaitForEvidence))
        .start();
    let mut worker = scan.worker();
    let mut ctx = scan.session().create_execution_ctx();
    for step in 0..10_000 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute_with(&mut ctx))?,
            ScanWorkerProgress::Batch(batch) => {
                let fields = batch.execute::<StructArray>(&mut ctx)?;
                let ids = fields
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                rows.extend_from_slice(ids.as_slice::<i32>());
            }
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {}
        }
        assert!(step < 9999, "scan stalled");
        for (read, ack) in io.issue_reads(None, usize::MAX) {
            let ByteRead::Range {
                byte_offset,
                len_bytes,
                ..
            } = read.read
            else {
                vortex_bail!("unexpected suffix after open")
            };
            ranges.push(byte_offset..byte_offset + u64::from(len_bytes));
            ack.complete(
                driver
                    .execute_read_sync(&read)
                    .ok_or_else(|| vortex_err!("missing object"))?,
            );
        }
    }
    let elapsed = start.elapsed().as_nanos();
    assert_eq!(rows, expected);
    let mut touched = [false; PAGES];
    for (i, page) in pages.iter().enumerate() {
        assert_eq!(usize::try_from(page.first_row_index)?, i * WIDTH);
        let offset = u64::try_from(page.offset)?;
        let end = offset + u64::try_from(page.compressed_page_size)?;
        touched[i] = ranges.iter().any(|r| r.start < end && r.end > offset);
    }
    if let Some(round) = round {
        let hits = touched.iter().filter(|&&v| v).count();
        println!(
            "{coverage},{round},{hits},{},{},{elapsed}",
            ranges.len(),
            driver.total_bytes()
        );
    } else {
        assert_eq!(touched, wanted, "coverage {coverage}");
    }
    Ok(())
}

#[test]
fn sparse_membership_skips_pages_inside_the_literal_range() -> VortexResult<()> {
    let bytes = fixture()?;
    for coverage in [2, 16, 64] {
        scan(&bytes, coverage, None)?;
    }
    Ok(())
}

#[test]
#[ignore = "paired local CPU timings"]
fn sparse_membership_scaling() -> VortexResult<()> {
    let bytes = fixture()?;
    println!("coverage,round,pages,reads,bytes,total_ns");
    for round in 0..=5 {
        for coverage in [2, 16, 64] {
            scan(&bytes, coverage, Some(round))?;
        }
    }
    Ok(())
}
