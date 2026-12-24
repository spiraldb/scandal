//! A completed conjunct survives suspension and can make later probes unnecessary.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;

use futures::future::BoxFuture;
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoScheduler, ObjectSpec, PhysicalRead,
    PhysicalReadResult, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{
    EvidenceEvent, EvidencePolicy, Scan, ScanOptions, ScanOrder, ScanWorkerProgress,
};
use scandal::plan::Emit;
use scandal::plan::{
    BoundExpression, EvidenceCost, FieldMask, FieldMaskExt, FieldOrdinal, FieldSource,
    IndexEvidence, IoContext, Plan, RowSet, SecondaryIndex, and, col, gt, lit, not_eq, root,
};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use super::{DataPage, Host, ID, PAGE_BYTES, Page, PositiveIndex, drive, run_trace, with_fallback};

#[derive(Debug)]
struct TwoIndexes {
    positive: BoundExpression,
    positive_byte: ReadTarget,
    // The second index can be resident or require an independent read.
    other_byte: Option<ReadTarget>,
    positive_calls: Arc<AtomicUsize>,
    other_calls: Arc<AtomicUsize>,
}

#[derive(Debug)]
struct BoundTwoIndex {
    positive: bool,
    target: Option<ReadTarget>,
    other_byte_is_none: bool,
    positive_calls: Arc<AtomicUsize>,
    other_calls: Arc<AtomicUsize>,
}

impl SecondaryIndex for TwoIndexes {
    fn bind_index(
        &self,
        predicate: &BoundExpression,
    ) -> Option<Box<dyn scandal::plan::BoundIndex>> {
        let positive = predicate == &self.positive;
        let target = if positive {
            Some(self.positive_byte)
        } else {
            self.other_byte
        };
        Some(Box::new(BoundTwoIndex {
            positive,
            target,
            other_byte_is_none: self.other_byte.is_none(),
            positive_calls: Arc::clone(&self.positive_calls),
            other_calls: Arc::clone(&self.other_calls),
        }))
    }
}

impl scandal::plan::BoundIndex for BoundTwoIndex {
    fn cost(&self) -> Option<EvidenceCost> {
        Some(match self.target {
            Some(target) => EvidenceCost::RequiresIo {
                estimated_bytes: target.read.len(),
            },
            None => EvidenceCost::InMemory,
        })
    }

    fn eval<'a>(
        &'a self,
        rows: Range<u64>,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        if self.positive {
            assert_eq!(
                self.other_calls.load(Ordering::Relaxed),
                usize::from(self.other_byte_is_none),
                "resident candidates must be available before remote I/O"
            );
            self.positive_calls.fetch_add(1, Ordering::Relaxed);
        } else {
            self.other_calls.fetch_add(1, Ordering::Relaxed);
        }
        let target = self.target;
        Box::pin(async move {
            if let Some(target) = target {
                let buffers = io.fetch([target]).await?;
                let bits = buffers.get(&target).expect("membership byte");
                if bits.as_host().as_slice()[0] == 0 {
                    return Ok(IndexEvidence::Candidates(RowSet::empty()));
                }
            }
            // A possible match still requires the residual, including for value 3.
            Ok(IndexEvidence::Candidates(RowSet::from_range(rows)))
        })
    }
}

fn trial(
    host: Host,
    manifest: bool,
    resident_first: bool,
    value: u8,
    policy: EvidencePolicy,
) -> VortexResult<()> {
    let race = policy == EvidencePolicy::Adaptive;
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
        positive_calls: Arc::new(AtomicUsize::new(0)),
        other_calls: Arc::new(AtomicUsize::new(0)),
    });
    let filter = if resident_first {
        and(other, positive)
    } else {
        and(positive, other)
    };
    let request = ScanRequest::new(Some(filter.bind(&ID)?), Emit::project_all(&ID));
    let expansion = request.for_expansion(&vortex_session::VortexSession::empty());
    assert_eq!(expansion.open_conjuncts().len(), 2);
    let decodes = Arc::new(AtomicUsize::new(0));
    let first = Arc::new(Plan::indexed(
        Arc::new(Plan::Leaf(Arc::new(Page {
            data: DataPage(page),
            extra: None,
            decodes: Arc::clone(&decodes),
        }))),
        Arc::<TwoIndexes>::clone(&evidence),
    ));
    let scan = Scan::builder_with_scheduler(
        with_fallback(first, manifest),
        request,
        Arc::clone(&io),
        ScanOrder::RowOrdered,
    )?
    .with_options(ScanOptions::new().with_evidence_policy(policy))
    .with_row_limit(1)
    .start();
    let trace = run_trace(
        host,
        drive(scan.worker(), io, index, page, value, race, false),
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
    assert_eq!(trace.stalls, 1 + if race { 0 } else { trace.pages });
    assert_eq!(decodes.load(Ordering::Relaxed) > 0, value > 0);
    let io = scan.resource_snapshot().scheduler;
    assert_eq!(io.reclaimable_host_bytes, 0);
    assert_eq!(
        (
            io.queued_logical_reads,
            io.in_flight_reads,
            io.in_flight_bytes
        ),
        (0, 0, 0)
    );
    Ok(())
}

#[test]
fn stop_on_empty_candidates_and_resume_without_reprobing() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for manifest in [false, true] {
            trial(host, manifest, false, 0, EvidencePolicy::WaitForEvidence)?;
            // A committed filter page retires the second probe. Value 3
            // still fails the residual and returns the fallback row.
            trial(host, manifest, false, 3, EvidencePolicy::Adaptive)?;
            for value in [0, 2, 3] {
                trial(host, manifest, true, value, EvidencePolicy::WaitForEvidence)?;
            }
        }
    }
    Ok(())
}

#[derive(Debug)]
struct TwoKeys {
    dtype: DType,
    keys: [Arc<Plan>; 2],
    lowerings: Arc<AtomicUsize>,
}

impl FieldSource for TwoKeys {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn resident_field_plan(&self, field: FieldOrdinal) -> Option<Arc<Plan>> {
        Some(Arc::clone(&self.keys[field.0]))
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        self.lowerings.fetch_add(1, Ordering::Relaxed);
        Ok(masks
            .resolve_struct_indices(&self.dtype)
            .into_iter()
            .map(|idx| (idx, Arc::clone(&self.keys[idx])))
            .collect())
    }
}

fn dispatch(io: &IoScheduler, expected: ReadTarget) -> PhysicalRead {
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(2, &mut reads), 1);
    let read = reads.pop().expect("one physical read");
    assert_eq!((read.object, read.read), (expected.object, expected.read));
    read
}

fn respond(io: &IoScheduler, read: PhysicalRead, value: u8) {
    let bytes = ByteBuffer::from(vec![value; read.read.len()]);
    io.complete(
        read.id,
        Ok(PhysicalReadResult::new(BufferHandle::new_host(bytes), None)),
    );
}

struct Pair {
    scan: Scan,
    io: Arc<IoScheduler>,
    rx: mpsc::Receiver<EvidenceEvent>,
    evidence: Arc<TwoIndexes>,
    pages: [ReadTarget; 2],
    decodes: Arc<AtomicUsize>,
    lowerings: Arc<AtomicUsize>,
}

fn pair(cheap_first: bool) -> VortexResult<Pair> {
    pair_with_field_index(cheap_first, false)
}

fn pair_with_field_index(cheap_first: bool, field_index: bool) -> VortexResult<Pair> {
    let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let target = |path, len| {
        let object = io.register(ObjectSpec::object_storage(path, Some(u64::from(len))));
        ReadTarget::new(object, ByteRead::range(0, len))
    };
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["expensive", "cheap"]),
            vec![ID.clone(), ID.clone()],
        ),
        Nullability::NonNullable,
    );
    let cheap = gt(col("cheap"), lit(0_u64));
    let expensive = gt(col("expensive"), lit(0_u64));
    let index = target("s3://fixture/cheap-index", 1);
    let other = target("s3://fixture/expensive-index", 2);
    let evidence = Arc::new(TwoIndexes {
        positive: cheap.bind(&dtype)?,
        positive_byte: index,
        other_byte: Some(other),
        positive_calls: Arc::new(AtomicUsize::new(0)),
        other_calls: Arc::new(AtomicUsize::new(0)),
    });
    let filter = if cheap_first {
        and(cheap, expensive)
    } else {
        and(expensive, cheap)
    };
    let request = ScanRequest::new(Some(filter.bind(&dtype)?), Emit::project_all(&dtype));
    let expansion = request.for_expansion(&vortex_session::VortexSession::empty());
    assert_eq!(expansion.open_conjuncts().len(), 2);
    assert_eq!(
        expansion.open_conjuncts()[0].eval == evidence.positive,
        cheap_first
    );

    let page = target("s3://fixture/cheap-page", PAGE_BYTES);
    let decodes = Arc::new(AtomicUsize::new(0));
    let other_page = target("s3://fixture/expensive-page", PAGE_BYTES);
    let mut keys = [other_page, page].map(|read| {
        Arc::new(Plan::Leaf(Arc::new(Page {
            data: DataPage(read),
            extra: None,
            decodes: Arc::clone(&decodes),
        })))
    });
    if field_index {
        keys[0] = Arc::new(Plan::indexed(
            Arc::clone(&keys[0]),
            Arc::new(PositiveIndex(target("s3://fixture/field-index", 1))),
        ));
    }
    let lowerings = Arc::new(AtomicUsize::new(0));
    let plan = Arc::new(Plan::indexed(
        Arc::new(Plan::Struct {
            row_count: 1,
            fields: Arc::new(TwoKeys {
                dtype,
                keys,
                lowerings: Arc::clone(&lowerings),
            }),
        }),
        Arc::<TwoIndexes>::clone(&evidence),
    ));
    let (tx, rx) = mpsc::channel();
    let scan = Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::RowOrdered)?
        .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::Adaptive))
        .with_evidence_observer(move |event| tx.send(event).expect("live observer"))
        .start();
    Ok(Pair {
        scan,
        io,
        rx,
        evidence,
        pages: [page, other_page],
        decodes,
        lowerings,
    })
}

#[test]
fn dropping_a_handed_back_queue_releases_probe_and_page() -> VortexResult<()> {
    let Pair { scan, io, rx, .. } = pair(false)?;
    let mut worker = scan.worker();
    assert!(matches!(
        super::step_inline(&mut worker)?,
        ScanWorkerProgress::Blocked(_)
    ));
    assert!(matches!(
        super::step_inline(&mut worker)?,
        ScanWorkerProgress::Blocked(_)
    ));
    assert!(
        rx.try_iter()
            .any(|event| matches!(event, EvidenceEvent::Prefetched { .. }))
    );
    drop(worker);
    assert!(io.active_sessions() > 0);
    drop(scan);
    assert_eq!(io.active_sessions(), 0);
    assert_eq!(io.resource_snapshot(), Default::default());
    Ok(())
}

#[test]
fn abandoned_probe_cannot_justify_a_second_remote_probe() -> VortexResult<()> {
    check_abandoned_probe(pair(true)?, false)?;
    for queued in [false, true] {
        check_abandoned_probe(pair_with_field_index(true, true)?, queued)?;
    }
    Ok(())
}

fn check_abandoned_probe(pair: Pair, queued: bool) -> VortexResult<()> {
    let mut worker = pair.scan.worker();
    assert!(matches!(
        super::step_inline(&mut worker)?,
        ScanWorkerProgress::Blocked(_)
    ));
    let probe = if queued {
        // A peer dispatches only the page. The abandoned root request
        // leaves a stale queue ticket until the next global drain.
        let peer = pair.io.scope();
        let mut session = peer.session();
        let _ = session.submit(pair.pages[0], IoIntent::Fetch(FetchPriority::Normal));
        peer.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(
            pair.io.take_reads_for_session(session.id(), 2, &mut reads),
            1
        );
        assert!(matches!(
            super::step_inline(&mut worker)?,
            ScanWorkerProgress::Blocked(_)
        ));
        respond(&pair.io, reads.remove(0), 0);
        None
    } else {
        let probe = dispatch(&pair.io, pair.evidence.positive_byte);
        assert!(matches!(
            super::step_inline(&mut worker)?,
            ScanWorkerProgress::Blocked(_)
        ));
        respond(&pair.io, dispatch(&pair.io, pair.pages[0]), 0);
        Some(probe)
    };
    for _ in 0..16 {
        let step = worker.step()?;
        assert_eq!(pair.evidence.other_calls.load(Ordering::Relaxed), 0);
        match step {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
            ScanWorkerProgress::Blocked(waiter) => {
                let mut reads = Vec::new();
                pair.io.take_reads(2, &mut reads);
                assert!(!reads.is_empty() || waiter.has_advanced());
                for read in reads {
                    assert_eq!(
                        read.object, pair.pages[1].object,
                        "an abandoned root probe must not justify a field probe"
                    );
                    respond(&pair.io, read, 2);
                }
            }
            ScanWorkerProgress::Done => {
                if let Some(probe) = probe {
                    assert!(pair.io.retire_if_unused(probe.id));
                    respond(&pair.io, probe, 1);
                }
                assert_eq!(pair.io.take_reads(2, &mut Vec::new()), 0);
                return Ok(());
            }
            ScanWorkerProgress::Batch(_) => {
                panic!("the first residual should have rejected the row")
            }
        }
    }
    panic!("the stale probe held up residual execution")
}

fn two_keys(host: Host, cheap_first: bool, cheap_matches: bool) -> VortexResult<()> {
    let Pair {
        scan,
        io,
        rx,
        evidence,
        pages: [page, other_page],
        decodes,
        lowerings,
    } = pair(cheap_first)?;
    let index = evidence.positive_byte;
    let other = evidence.other_byte.expect("second cold probe");
    let mut worker = scan.worker();
    let (probe, expected) = if cheap_matches {
        (other, other_page)
    } else {
        (index, page)
    };
    run_trace(host, async move {
        if cheap_matches {
            // Finish before the grace turn. No page is dispatched for this probe.
            let ScanWorkerProgress::Blocked(waiter) = super::step_inline(&mut worker)? else {
                panic!("expected the cheap probe");
            };
            respond(&io, dispatch(&io, index), 1);
            waiter.wait().await;
        }
        let ScanWorkerProgress::Blocked(_) = super::step_inline(&mut worker)? else {
            panic!("expected the negative probe");
        };
        let pending = dispatch(&io, probe);
        let ScanWorkerProgress::Blocked(waiter) = super::step_inline(&mut worker)? else {
            panic!("expected overlap while the negative probe is pending");
        };
        let speculative = dispatch(&io, expected);
        respond(&io, pending, 0);
        respond(&io, speculative, 0);
        waiter.wait().await;
        assert!(matches!(
            super::step_inline(&mut worker)?,
            ScanWorkerProgress::Done
        ));
        Ok(())
    })?;
    assert_eq!(evidence.positive_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        evidence.other_calls.load(Ordering::Relaxed),
        usize::from(cheap_matches)
    );
    assert_eq!(decodes.load(Ordering::Relaxed), 0);
    assert_eq!(lowerings.load(Ordering::Relaxed), 0);
    let scheduler = scan.resource_snapshot().scheduler;
    assert_eq!(
        (
            scheduler.queued_logical_reads,
            scheduler.in_flight_reads,
            scheduler.reclaimable_host_bytes
        ),
        (0, 0, 0)
    );

    let events = rx.try_iter().collect::<Vec<_>>();
    let id = events
        .iter()
        .find_map(|event| match *event {
            EvidenceEvent::Planned {
                id,
                index: Some(EvidenceCost::RequiresIo { estimated_bytes }),
                ..
            } if estimated_bytes == probe.read.len() => Some(id),
            _ => None,
        })
        .expect("planned the negative probe");
    let mut raced = Vec::new();
    for event in events {
        match event {
            EvidenceEvent::Repriced {
                id: decision,
                cost_snapshot,
                ..
            } if decision == id => {
                assert_eq!(cost_snapshot.candidate, Some(expected));
                raced.push("repriced");
            }
            EvidenceEvent::Armed {
                id: decision,
                target,
            } if decision == id => {
                assert_eq!(target, expected);
                raced.push("armed");
            }
            EvidenceEvent::Prefetched {
                id: decision,
                target,
            } => {
                assert_eq!((decision, target), (id, expected));
                raced.push("prefetched");
            }
            _ => {}
        }
    }
    if cheap_matches {
        assert_eq!(raced, ["repriced", "armed", "prefetched"]);
    } else {
        assert_eq!(raced, ["armed", "prefetched"]);
    }
    Ok(())
}

#[test]
fn cheaper_probe_races_its_own_page_in_either_conjunct_order() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for cheap_first in [false, true] {
            two_keys(host, cheap_first, false)?;
        }
    }
    Ok(())
}

#[test]
fn positive_probe_reprices_and_races_only_the_remaining_key() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for cheap_first in [false, true] {
            two_keys(host, cheap_first, true)?;
        }
    }
    Ok(())
}

/// One proof can retire the subtree while another field's format future
/// still has published requests. Keep the scan and its scope alive.
#[test]
fn sibling_rejection_withdraws_the_other_fields_demand() -> VortexResult<()> {
    for (dispatched, shared) in [(false, false), (false, true), (true, false), (true, true)] {
        let io = Arc::new(IoScheduler::default());
        let target = |name| {
            ReadTarget::new(
                io.register(ObjectSpec::nvme(name, Some(1))),
                ByteRead::range(0, 1),
            )
        };
        let dtype = DType::Struct(
            StructFields::new(FieldNames::from(["x", "y"]), vec![ID.clone(), ID.clone()]),
            Nullability::NonNullable,
        );
        let filter = and(gt(col("x"), lit(0_u64)), gt(col("y"), lit(0_u64))).bind(&dtype)?;
        let request = ScanRequest::new(Some(filter), Emit::project_all(&dtype));
        let indexes = ["left-index", "right-index"].map(target);
        let keys = std::array::from_fn(|i| {
            let payload = target(["left-page", "right-page"][i]);
            Arc::new(Plan::indexed(
                Arc::new(Plan::Leaf(Arc::new(DataPage(payload)))),
                Arc::new(PositiveIndex(indexes[i])),
            ))
        });
        let plan = Arc::new(Plan::Struct {
            row_count: 1,
            fields: Arc::new(TwoKeys {
                dtype,
                keys,
                lowerings: Arc::default(),
            }),
        });
        let scan =
            Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::Unordered)?
                .with_options(
                    ScanOptions::new().with_evidence_policy(EvidencePolicy::WaitForEvidence),
                )
                .start();
        let mut worker = scan.worker();
        assert!(matches!(
            super::step_inline(&mut worker)?,
            ScanWorkerProgress::Blocked(_)
        ));
        let mut reads = Vec::new();
        assert_eq!(io.resource_snapshot().queued_logical_reads, 2);
        let n = if dispatched { 2 } else { 1 };
        assert_eq!(io.take_reads(n, &mut reads), n);
        // Either index may win. Attach to the other one before the
        // rejecting completion can revoke the worker's demand.
        let winner = reads.remove(0);
        let index = indexes
            .iter()
            .position(|t| t.object == winner.object)
            .expect("index");
        let sibling = indexes[1 - index];
        let scope = io.scope();
        let mut peer = scope.session();
        let subscription = shared.then(|| {
            let id = peer.submit(sibling, IoIntent::Fetch(FetchPriority::Normal));
            scope.flush(&mut peer);
            id
        });
        drop(worker);
        let mut worker = scan.worker();
        respond(&io, winner, 0);
        assert!(matches!(
            super::step_inline(&mut worker)?,
            ScanWorkerProgress::Done
        ));
        assert_eq!(
            io.take_reads(2, &mut reads),
            usize::from(shared && !dispatched)
        );
        assert_eq!(reads.len(), usize::from(shared || dispatched));
        if let Some(read) = reads.pop() {
            assert_eq!((read.object, read.read), (sibling.object, sibling.read));
            assert_eq!(io.retire_if_unused(read.id), !shared);
            assert_eq!(io.in_flight_bytes(), 1);
            respond(&io, read, 1);
        }
        if let Some(id) = subscription {
            let mut done = Vec::new();
            assert_eq!(peer.poll_completions(&mut done), 1);
            assert_eq!(done[0].request_id, id);
            let bytes = done[0].result.as_ref().expect("surviving subscriber");
            assert_eq!(bytes.as_host().as_slice(), &[1]);
        }
        assert_eq!(io.take_reads(2, &mut reads), 0);
        assert_eq!(io.in_flight_bytes(), 0);
    }
    Ok(())
}
