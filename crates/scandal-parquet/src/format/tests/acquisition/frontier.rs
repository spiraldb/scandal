//! Re-run with `cargo +ohm test -p scandal-parquet paired_bloom -- --nocapture`.
//! Counts exclude the footer and any explicitly preloaded page indexes.

use std::sync::Arc;

use arrow_array::UInt64Array;
use bytes::Bytes;
use scandal::io::ObjectSpec;
use scandal::kernel::{LateMaterializationMode, ObjectLatencyProfile};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{EvidencePolicy, Scan, ScanOptions, ScanOrder};
use scandal::plan::{ColumnSelection, FieldOrdinal, LazyNode, Plan, bound};
use vortex_error::{VortexResult, vortex_err};

use super::{PROBE, Timing, Trace, open_file, write_keys};
use crate::ParquetSession;

fn run(
    bytes: &Bytes,
    resident: bool,
    timing: Timing,
    probe: u64,
    policy: EvidencePolicy,
) -> VortexResult<Trace> {
    let (scheduler, object, file) =
        open_file(bytes, ObjectLatencyProfile::object_store(), resident)?;
    let metadata = Arc::clone(file.metadata());
    let filter = bound::eq(bound::col("id", file.dtype().clone()), bound::lit(probe));
    let request = ScanRequest::project_columns(
        file.dtype(),
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    // Hold payload scheduling fixed. Otherwise remote scans can also speculate
    // on the payload, obscuring the price of a racing filter read.
    let options = ScanOptions::new()
        .with_evidence_policy(policy)
        .with_late_materialization_mode(LateMaterializationMode::AlwaysLate);
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file))),
        request,
        scheduler,
        ScanOrder::RowOrdered,
    )?
    .with_options(options)
    .with_session(ParquetSession::new())
    .start();
    let trace = Trace::drive_timed(&scan, object, bytes.clone(), timing, |_| {})?;
    let present = probe == PROBE + 1;
    eprintln!(
        "resident={resident} timing={timing:?} present={present} {policy:?} requests={} bytes={} before_first_completion={}",
        trace.reads.len(),
        trace.bytes(),
        trace.before_first_completion,
    );

    let key = metadata.row_group(0).column(0);
    let bloom = u64::try_from(
        key.bloom_filter_offset()
            .ok_or_else(|| vortex_err!("missing Bloom filter"))?,
    )?;
    let (start, size) = key.byte_range();
    let index = key
        .column_index_range()
        .ok_or_else(|| vortex_err!("missing column index"))?;
    let acquire = match policy {
        EvidencePolicy::WaitForEvidence => true,
        EvidencePolicy::SkipOptionalEvidence => false,
        EvidencePolicy::Adaptive => resident,
    };
    let race = resident && timing != Timing::Immediate && policy == EvidencePolicy::Adaptive;
    let needs_data = !acquire || present;
    assert_eq!(trace.touches(bloom..bloom + 1), acquire);
    assert_eq!(
        trace.touches(index),
        !resident && needs_data && policy == EvidencePolicy::WaitForEvidence
    );
    assert_eq!(trace.touches(start..start + size), needs_data || race);
    let (payload, len) = metadata.row_group(0).column(1).byte_range();
    assert_eq!(trace.touches(payload..payload + len), present);
    if resident && acquire {
        assert!(trace.reads[0].contains(&bloom));
        assert_eq!(trace.before_first_completion, if race { 2 } else { 1 });
        if race {
            assert_eq!(trace.reads[1], start..start + size);
        }
    }
    Ok(trace)
}

#[test]
fn paired_bloom_acquisition_measures_physical_dispatch() -> VortexResult<()> {
    // Interleave 64 distinct even keys so every 16-row page brackets both probes.
    // The present key occurs exactly once per 64 rows, always at offset eight.
    let keys = UInt64Array::from_iter_values(
        (0..1024_u64).map(|i| PROBE - 63 + 2 * ((i % 16) * 4 + (i / 16) % 4)),
    );
    let bytes = write_keys(keys, 1024)?;
    let hits = (8..1024_u64).step_by(64).collect::<Vec<_>>();
    for (resident, delayed) in [(false, false), (true, false), (true, true)] {
        for (probe, expected) in [(PROBE, &[][..]), (PROBE + 1, hits.as_slice())] {
            let trial = |policy| -> VortexResult<Trace> {
                let timing = if delayed {
                    Timing::Delayed
                } else {
                    Timing::Immediate
                };
                let trace = run(&bytes, resident, timing, probe, policy)?;
                assert_eq!(trace.payload, expected, "{policy:?}");
                Ok(trace)
            };
            let read = trial(EvidencePolicy::SkipOptionalEvidence)?;
            let wait = trial(EvidencePolicy::WaitForEvidence)?;
            let adaptive = trial(EvidencePolicy::Adaptive)?;
            if resident && delayed {
                let first = run(
                    &bytes,
                    true,
                    Timing::PageFirst,
                    probe,
                    EvidencePolicy::Adaptive,
                )?;
                assert_eq!(first.payload, expected);
                // Exactly one Bloom plus the same key and payload reads as bypass.
                assert_eq!(&first.reads[1..], read.reads.as_slice());
            }
            if expected.is_empty() {
                assert_eq!(wait.reads.len(), 1);
                assert!(wait.bytes() < read.bytes());
            } else if resident {
                assert_eq!(wait.reads.len(), adaptive.reads.len());
                assert!(wait.bytes() > read.bytes());
            } else {
                // Cold bypass and S3 tiny-group Adaptive skip both cold Bloom and cold page indexes;
                // WaitForEvidence fetches both, making matching payload cheaper.
                assert!(wait.reads.len() > adaptive.reads.len());
                assert!(wait.bytes() < read.bytes());
            }
            if !resident {
                // High-TTFB S3 Adaptive skips tiny-payload cold page indexes consistently with
                // cold Bloom probes, matching SkipOptionalEvidence without an extra RTT.
                assert_eq!(adaptive.reads, read.reads);
                assert_eq!(adaptive.bytes(), read.bytes());
            } else if delayed && expected.is_empty() {
                assert!(adaptive.bytes() > read.bytes());
            } else {
                assert_eq!(adaptive.bytes(), wait.bytes());
                assert_eq!(adaptive.reads.len(), wait.reads.len());
            }
        }
    }
    Ok(())
}

#[test]
fn coalesced_indexes_survive_worker_handoff_and_release_with_scan() -> VortexResult<()> {
    let bytes = write_keys(UInt64Array::from_iter_values((0..256).map(|i| i % 64)), 64)?;
    let spec = ObjectSpec::nvme("nearby.parquet", Some(u64::try_from(bytes.len())?));
    let (scheduler, object, file) = super::open_spec(&bytes, spec, false)?;
    let initial = scheduler.resource_snapshot();
    let indexes = file
        .metadata()
        .row_groups()
        .iter()
        .map(|group| {
            group
                .column(0)
                .column_index_range()
                .ok_or_else(|| vortex_err!("missing column index"))
        })
        .collect::<VortexResult<Vec<_>>>()?;
    let request = ScanRequest::project_columns(
        file.dtype(),
        Some(bound::gt_eq(
            bound::col("id", file.dtype().clone()),
            bound::lit(32_u64),
        )),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file))),
        request,
        Arc::clone(&scheduler),
        ScanOrder::RowOrdered,
    )?;
    let trace = Trace::drive_timed(&scan, object, bytes, Timing::Handoff, |_| {})?;
    assert_eq!(
        trace.payload,
        (0..256).filter(|i| i % 64 >= 32).collect::<Vec<_>>()
    );
    let covering = trace
        .reads
        .iter()
        .filter(|r| indexes.iter().any(|i| r.contains(&i.start)))
        .collect::<Vec<_>>();
    assert_eq!(covering.len(), 1, "{:?}", trace.reads);
    assert!(indexes.iter().all(|i| covering[0].contains(&i.start)));
    drop(scan);
    assert_eq!(scheduler.resource_snapshot(), initial);
    Ok(())
}
