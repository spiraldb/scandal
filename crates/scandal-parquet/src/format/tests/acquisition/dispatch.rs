//! Hold the first CPU result after storage completion, before the issuer
//! can resume the only row group and publish any pruning decision.

use std::sync::Arc;

use arrow_array::UInt64Array;
use scandal::format::{IndexProbeCounters, IndexProbeSnapshot};
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::ByteRead;
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::{
    EvidencePolicy, Scan, ScanOptions, ScanOrder, ScanRequest, ScanWorkerProgress,
};
use scandal::plan::{ColumnSelection, FieldOrdinal, LazyNode, Plan, bound};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{PROBE, cold_file, write_keys};
use crate::ParquetSession;

#[test]
fn cancelled_bloom_decode_cannot_publish_a_probe_or_unlock_pages() -> VortexResult<()> {
    // One absent odd key lies inside the row group's exact bounds.
    let keys = UInt64Array::from_iter_values((0..64_u64).map(|i| PROBE - 5 + 2 * i));
    let bytes = write_keys(keys, 64)?;
    let (scheduler, object, file) = cold_file(&bytes, ObjectLatencyProfile::in_memory())?;
    let bloom = file
        .metadata()
        .row_group(0)
        .column(0)
        .bloom_filter_offset()
        .ok_or_else(|| vortex_err!("missing Bloom filter"))?;
    let bloom = u64::try_from(bloom)?;
    let filter = bound::eq(bound::col("id", file.dtype().clone()), bound::lit(PROBE));
    let request = ScanRequest::project_columns(
        file.dtype(),
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let counters = Arc::new(IndexProbeCounters::default());
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file))),
        request,
        Arc::clone(&scheduler),
        ScanOrder::RowOrdered,
    )?
    .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::WaitForEvidence))
    .with_index_probes(Arc::clone(&counters))
    .with_session(ParquetSession::new())
    .start();
    let driver = MemoryObjectDriver::new();
    driver.insert(object, bytes);
    let mut worker = scan.worker();
    let mut fetched = false;
    let mut reads = Vec::new();
    for _ in 0..128 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) if fetched => {
                let held = work.execute();
                assert_eq!(counters.snapshot(), IndexProbeSnapshot::default());
                assert_eq!(scheduler.take_reads(32, &mut reads), 0);
                scan.cancel();
                worker.complete(held)?;
                assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
                assert_eq!(counters.snapshot(), IndexProbeSnapshot::default());
                assert_eq!(scheduler.take_reads(32, &mut reads), 0);
                assert_eq!(scheduler.in_flight_bytes(), 0);
                return Ok(());
            }
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            _ => vortex_bail!("completed without issuing the Bloom decode"),
        }
        scheduler.take_reads(32, &mut reads);
        for read in reads.drain(..) {
            assert!(!fetched, "unexpected read before decoding the Bloom filter");
            assert!(
                matches!(read.read, ByteRead::Range { byte_offset, .. } if byte_offset == bloom)
            );
            let id = read.id;
            let result = driver
                .execute_read_sync(&read)
                .ok_or_else(|| vortex_err!("missing Parquet object"))?;
            scheduler.complete(id, result);
            fetched = true;
        }
    }
    vortex_bail!("worker stalled while waiting for Bloom decode")
}
