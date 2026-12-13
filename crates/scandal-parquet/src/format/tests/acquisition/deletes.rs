//! A file-local deletion vector and a Bloom miss use different coordinates.

use std::sync::Arc;

use futures::future::BoxFuture;
use scandal::compile::ScanProgram;
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{EvidencePolicy, Scan, ScanOptions, ScanOrder};
use scandal::plan::{
    ColMask, DeleteSource, FieldId, LazyNode, NodeIo, Plan, PreloadedDeletes, RowSet, bound,
};
use vortex_error::VortexResult;

use super::{PROBE, Trace, cold_file, write_file};

#[derive(Debug)]
struct Deleted(RowSet);

impl DeleteSource for Deleted {
    fn preloaded(&self) -> PreloadedDeletes<'_> {
        PreloadedDeletes::Excluded(&self.0)
    }

    fn fetch_deleted<'a>(
        &'a self,
        live: &'a RowSet,
        _io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move { Ok(live.intersect(&self.0)) })
    }
}

#[test]
fn membership_keeps_original_delete_offsets_and_empty_vectors_do_no_extra_io() -> VortexResult<()> {
    let bytes = write_file()?;
    let mut baseline = None;
    // The match is row 3 of the second group. Row 3 in the rejected
    // first group should never be mistaken for that row.
    for deletes in [
        None,
        Some(RowSet::empty()),
        Some(RowSet::from_range(3..4)),
        Some(RowSet::from_range(67..68)),
    ] {
        let (scheduler, object, file) = cold_file(&bytes, ObjectLatencyProfile::in_memory())?;
        let metadata = Arc::clone(file.metadata());
        let filter = bound::eq(bound::col("id", file.dtype().clone()), bound::lit(PROBE));
        let program = ScanProgram::compile(
            file.dtype(),
            Some(filter),
            ColMask::from_indices(vec![FieldId(1)]),
        )?;
        let mut request = ScanRequest::from(Arc::new(program));
        let deleted = deletes
            .as_ref()
            .is_some_and(|mask| mask == &RowSet::from_range(67..68));
        if let Some(rows) = deletes {
            request = request.with_deletes(Arc::new(Deleted(rows)));
        }
        let scan = Scan::builder_with_scheduler(
            Arc::new(Plan::Lazy(Arc::new(file))),
            request,
            scheduler,
            ScanOrder::RowOrdered,
        )?
        .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::WaitForEvidence))
        .with_session(crate::ParquetSession::new())
        .start();
        let mut trace = Trace::drive(&scan, object, bytes.clone(), |_| {})?;
        if deleted {
            assert!(trace.payload.is_empty());
        } else {
            assert_eq!(trace.payload, [67]);
            trace.check_reads(&metadata, true)?;
            trace
                .reads
                .sort_unstable_by_key(|range| (range.start, range.end));
            assert_eq!(
                baseline.get_or_insert_with(|| trace.reads.clone()),
                &trace.reads
            );
        }
    }
    Ok(())
}
