//! A completed conjunct survives suspension and can make later probes unnecessary.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use scandal::compile::Blueprint;
use scandal::format::ScanRequest;
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectSpec, ReadTarget};
use scandal::plan::{
    BoundExpression, EvidenceCost, EvidenceSource, IndexEvidence, IoCx, Plan, RowSet, ZoneBounds,
    and, gt, lit, not_eq, root,
};
use scandal::scan::{EvidencePolicy, OrderMode, Scan, ScanOptions};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_error::VortexResult;

use super::{DataPage, Host, ID, PAGE_BYTES, Page, drive, run_trace, with_fallback};

#[derive(Debug)]
struct TwoIndexes {
    positive: BoundExpression,
    positive_byte: ReadTarget,
    // The index for value != 3 can be resident or require an independent read.
    other_byte: Option<ReadTarget>,
    positive_calls: AtomicUsize,
    other_calls: AtomicUsize,
}

impl EvidenceSource for TwoIndexes {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: 1,
            row_count: 1,
        }
    }

    fn index_cost(&self, predicate: &BoundExpression) -> Option<EvidenceCost> {
        Some(
            if predicate == &self.positive || self.other_byte.is_some() {
                EvidenceCost::IoIndex { estimated_bytes: 1 }
            } else {
                EvidenceCost::InMemory
            },
        )
    }

    fn eval_index<'a>(
        &'a self,
        predicate: &'a BoundExpression,
        rows: Range<u64>,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        let positive = predicate == &self.positive;
        let target = if positive {
            assert_eq!(
                self.other_calls.load(Ordering::Relaxed),
                usize::from(self.other_byte.is_none()),
                "resident candidates must be available before remote I/O"
            );
            self.positive_calls.fetch_add(1, Ordering::Relaxed);
            Some(self.positive_byte)
        } else {
            self.other_calls.fetch_add(1, Ordering::Relaxed);
            self.other_byte
        };
        Box::pin(async move {
            if let Some(target) = target {
                let buffers = io.fetch([target]).await?;
                let bits = buffers.get(&target).expect("membership byte");
                if positive && bits.as_host().as_slice()[0] == 0 {
                    return Ok(IndexEvidence::Candidates(RowSet::empty()));
                }
            }
            // A possible match still requires the residual, including for value 3.
            Ok(IndexEvidence::Candidates(RowSet::from_range(rows)))
        })
    }
}

fn trial(host: Host, manifest: bool, resident_first: bool, value: u8) -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let target = |path, len| {
        let object = io.register(ObjectSpec::object_storage(path, Some(u64::from(len))));
        ReadTarget::new(object, ByteRead::range(0, len))
    };
    let index = target("s3://fixture/positive", 1);
    let page = target("s3://fixture/page", PAGE_BYTES);
    let positive = gt(root(), lit(0_u64));
    let other = not_eq(root(), lit(3_u64));
    let evidence = Arc::new(TwoIndexes {
        positive: positive.bind(&ID)?,
        positive_byte: index,
        other_byte: (!resident_first).then(|| target("s3://fixture/other", 1)),
        positive_calls: AtomicUsize::new(0),
        other_calls: AtomicUsize::new(0),
    });
    let filter = if resident_first {
        and(other, positive)
    } else {
        and(positive, other)
    };
    let blueprint = Blueprint::project_all(&ID, Some(filter.bind(&ID)?));
    assert_eq!(blueprint.conjuncts().len(), 2);
    let decodes = Arc::new(AtomicUsize::new(0));
    let first = Arc::new(Plan::Indexed {
        evidence: Arc::<TwoIndexes>::clone(&evidence),
        data: Arc::new(Plan::Leaf(Arc::new(Page {
            data: DataPage(page),
            extra: None,
            decodes: Arc::clone(&decodes),
        }))),
    });
    let scan = Scan::builder_with_scheduler(
        with_fallback(first, manifest),
        ScanRequest::new(Arc::new(blueprint)),
        Arc::clone(&io),
        OrderMode::RowOrdered,
    )
    .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::AlwaysWait))
    .with_row_limit(1)
    .start();
    let trace = run_trace(
        host,
        drive(scan.worker(), io, index, page, value, false, false),
    )?;
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut ids = Vec::new();
    for batch in trace.batches {
        ids.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
    }
    let expected = [u64::from(value), 1]
        .into_iter()
        .find(|&id| id > 0 && id != 3);
    assert_eq!(ids, expected.into_iter().collect::<Vec<_>>());
    assert_eq!(evidence.positive_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        evidence.other_calls.load(Ordering::Relaxed),
        usize::from(resident_first)
    );
    assert_eq!(trace.probes, 1);
    assert_eq!(trace.pages, usize::from(value > 0));
    assert_eq!(trace.stalls, 1 + trace.pages);
    assert_eq!(decodes.load(Ordering::Relaxed) > 0, value > 0);
    let io = scan.admission().scheduler;
    assert_eq!(io.retained_bytes, 0);
    assert_eq!(
        (io.queued_reads, io.submitted_reads, io.submitted_bytes),
        (0, 0, 0)
    );
    Ok(())
}

#[test]
fn stop_on_empty_candidates_and_resume_without_reprobing() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for manifest in [false, true] {
            trial(host, manifest, false, 0)?;
            for value in [0, 2, 3] {
                trial(host, manifest, true, value)?;
            }
        }
    }
    Ok(())
}
