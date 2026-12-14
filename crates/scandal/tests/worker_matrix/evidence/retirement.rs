//! A complete page can resolve the residual while its optional probe is outstanding.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoScheduler, ObjectSpec, PhysicalReadId,
    PhysicalReadResult, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorker, ScanWorkerProgress};
use scandal::plan::{Plan, gt, lit, root};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use super::{DataPage, Host, ID, PAGE_BYTES, Page, PositiveIndex, run_trace};

struct Race {
    scan: Scan,
    io: Arc<IoScheduler>,
    index: ReadTarget,
    page: ReadTarget,
    probe: PhysicalReadId,
    payload: PhysicalReadId,
    decodes: Arc<AtomicUsize>,
}

impl Race {
    fn start() -> VortexResult<Self> {
        Self::start_with_peer(false)
    }

    fn start_with_peer(shared_page: bool) -> VortexResult<Self> {
        let io = Arc::new(IoScheduler::new(IoLimits::new(4097, 2), None));
        let target = |path, len| {
            let object = io.register(ObjectSpec::object_storage(path, Some(u64::from(len))));
            ReadTarget::new(object, ByteRead::range(0, len))
        };
        let index = target("s3://fixture/index", 1);
        let page = target("s3://fixture/page", PAGE_BYTES);
        let decodes = Arc::new(AtomicUsize::new(0));
        let plan = Arc::new(Plan::Indexed {
            index: Arc::new(PositiveIndex(index)),
            data: Arc::new(Plan::Leaf(Arc::new(Page {
                data: DataPage(page),
                extra: None,
                decodes: Arc::clone(&decodes),
            }))),
        });
        let filter = gt(root(), lit(0_u64)).bind(&ID)?;
        let request = ScanRequest::new(Some(filter), scandal::plan::Emit::project_all(&ID));
        let scan =
            Scan::open_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::RowOrdered)?;
        let mut producer = scan.worker();
        // Complete pricing jobs, stopping at the first storage wait. The
        // probe alone must be queued when a peer gets to claim the page.
        assert!(matches!(
            super::step_inline(&mut producer)?,
            ScanWorkerProgress::Blocked(_)
        ));
        let priced = io.resource_snapshot();
        assert_eq!(priced.queued_logical_reads, 1);
        assert_eq!(priced.queued_logical_bytes, 1);
        let scope = io.scope();
        let mut reads = Vec::new();
        let mut peer = scope.session();
        if shared_page {
            // Another consumer starts the same page after pricing. Neither
            // a byte nor a slot remains available for a second prefetch.
            let _ = peer.submit(page, IoIntent::Fetch(FetchPriority::Normal));
            scope.flush(&mut peer);
            assert_eq!(io.take_reads(2, &mut reads), 2);
            assert_eq!(io.prefetch_headroom_bytes(), 0);
        }
        assert!(matches!(
            super::step_inline(&mut producer)?,
            ScanWorkerProgress::Blocked(_)
        ));
        if !shared_page {
            assert_eq!(io.take_reads(2, &mut reads), 2);
        }
        // Only the worker can keep the subscription alive from here.
        drop(peer);
        drop(scope);
        let issued = |target: ReadTarget| {
            reads
                .iter()
                .find(|r| r.object == target.object && r.read == target.read)
                .expect("exact physical request")
                .id
        };
        assert_eq!(io.resource_snapshot().in_flight_bytes, 4097);
        drop(producer);
        Ok(Self {
            scan,
            io,
            index,
            page,
            probe: issued(index),
            payload: issued(page),
            decodes,
        })
    }

    fn deliver(&self, id: PhysicalReadId, value: u8) {
        let len = if id == self.probe {
            1
        } else {
            PAGE_BYTES as usize
        };
        let bytes = BufferHandle::new_host(ByteBuffer::from(vec![value; len]));
        self.io
            .complete(id, Ok(PhysicalReadResult::new(bytes, None)));
    }

    fn finish(
        &self,
        worker: &mut ScanWorker,
        expected: &[u64],
        mut retry: bool,
    ) -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(self.scan.session().clone());
        let mut ids = Vec::new();
        for _ in 0..32 {
            let batch = match worker.step()? {
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Batch(batch) => Some(batch),
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute()?)?;
                    continue;
                }
                ScanWorkerProgress::Blocked(waiter) => {
                    let mut reads = Vec::new();
                    if self.io.take_reads(2, &mut reads) == 0 {
                        assert!(waiter.has_advanced(), "waiting for a retired probe");
                        continue;
                    }
                    assert!(retry, "unexpected duplicate GET");
                    retry = false;
                    assert_eq!(reads.len(), 1);
                    assert_eq!(reads[0].object, self.page.object);
                    assert_eq!(reads[0].read, self.page.read);
                    assert_ne!(reads[0].id, self.payload);
                    self.deliver(reads[0].id, 2);
                    continue;
                }
                ScanWorkerProgress::Done => {
                    assert!(!retry, "required page was never retried");
                    assert_eq!(ids, expected);
                    assert_eq!(self.io.take_reads(2, &mut Vec::new()), 0);
                    assert_eq!(self.io.resource_snapshot().reclaimable_host_bytes, 0);
                    return Ok(());
                }
            };
            if let Some(batch) = batch {
                ids.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
            }
        }
        panic!("worker failed to finish");
    }
}

#[test]
fn cancelling_with_a_parked_worker_releases_both_interests_immediately() -> VortexResult<()> {
    for resident in [false, true] {
        let race = Race::start()?;
        let mut worker = race.scan.worker();
        assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
        if resident {
            race.deliver(race.payload, 2);
            assert_eq!(
                race.io.resource_snapshot().reclaimable_host_bytes,
                PAGE_BYTES as usize
            );
        }
        race.scan.cancel();
        assert!(race.io.retire_if_unused(race.probe));
        assert_eq!(race.io.resource_snapshot().reclaimable_host_bytes, 0);
        if !resident {
            assert!(race.io.retire_if_unused(race.payload));
            race.deliver(race.payload, 2);
        }
        race.deliver(race.probe, 1);
        assert_eq!(race.io.resource_snapshot(), Default::default());
        assert_eq!(race.decodes.load(Ordering::Relaxed), 0);
        drop(worker);
    }
    Ok(())
}

#[test]
fn page_resolves_residual_after_handoff_without_waiting_for_probe() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for (value, shared) in [(2, false), (0, false), (2, true)] {
            run_trace(host, async move {
                let race = Race::start()?;
                let io = &race.io;
                let scope = io.scope();
                let mut peer = scope.session();
                let subscription = shared.then(|| {
                    let id = peer.submit(race.index, IoIntent::Fetch(FetchPriority::Normal));
                    scope.flush(&mut peer);
                    id
                });
                let mut worker = race.scan.worker();
                let ScanWorkerProgress::Blocked(waiter) = worker.step()? else {
                    panic!("both reads still pending");
                };
                assert!(!io.retire_if_unused(race.probe));
                assert!(!io.retire_if_unused(race.payload));
                let epoch = io.orphan_epoch();
                race.deliver(race.payload, value);
                waiter.wait().await;
                let expected: &[u64] = if value == 0 { &[] } else { &[2] };
                race.finish(&mut worker, expected, false)?;
                assert_eq!(race.decodes.load(Ordering::Relaxed), 1);
                assert_eq!(io.retire_if_unused(race.probe), !shared);
                assert_eq!(io.resource_snapshot().in_flight_reads, 1);
                assert_eq!(io.in_flight_bytes(), 1);
                if let Some(id) = subscription {
                    race.deliver(race.probe, 1);
                    let mut done = Vec::new();
                    assert_eq!(peer.poll_completions(&mut done), 1);
                    assert_eq!(done[0].request_id, id);
                    let bytes = done[0].result.as_ref().expect("peer retained its probe");
                    assert_eq!(bytes.as_host().as_slice(), &[1]);
                } else {
                    assert_ne!(io.orphan_epoch(), epoch);
                    io.complete(race.probe, Err(Arc::new(vortex_err!("cancelled probe"))));
                }
                assert_eq!(io.in_flight_bytes(), 0);
                assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
                assert_eq!(io.take_reads(2, &mut Vec::new()), 0);
                Ok(())
            })?;
        }
    }
    Ok(())
}

#[test]
fn failed_optional_page_is_retried_only_if_the_proof_requires_data() -> VortexResult<()> {
    for positive in [false, true] {
        let race = Race::start()?;
        let mut worker = race.scan.worker();
        race.io.complete(
            race.payload,
            Err(Arc::new(vortex_err!("optional page failed"))),
        );
        assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
        assert_eq!(race.io.take_reads(2, &mut Vec::new()), 0);
        assert!(!race.io.retire_if_unused(race.probe));
        race.deliver(race.probe, u8::from(positive));
        let expected: &[u64] = if positive { &[2] } else { &[] };
        race.finish(&mut worker, expected, positive)?;
        assert_eq!(race.decodes.load(Ordering::Relaxed), usize::from(positive));
        assert_eq!(race.io.in_flight_bytes(), 0);
    }
    Ok(())
}

#[test]
fn exact_rejection_wins_when_both_completions_are_ready() -> VortexResult<()> {
    let race = Race::start()?;
    race.deliver(race.payload, 0);
    race.deliver(race.probe, 0);
    race.finish(&mut race.scan.worker(), &[], false)?;
    assert_eq!(race.decodes.load(Ordering::Relaxed), 0);
    assert_eq!(race.io.in_flight_bytes(), 0);
    Ok(())
}

#[test]
fn a_ready_probe_error_cannot_be_masked_by_a_resident_page() -> VortexResult<()> {
    let race = Race::start()?;
    race.deliver(race.payload, 2);
    race.io
        .complete(race.probe, Err(Arc::new(vortex_err!("probe failed"))));
    let mut worker = race.scan.worker();
    assert!(matches!(worker.step(), Err(error) if error.to_string().contains("probe failed")));
    assert_eq!(race.decodes.load(Ordering::Relaxed), 0);
    assert_eq!(race.io.resource_snapshot(), Default::default());
    Ok(())
}

#[test]
fn a_peer_can_start_the_page_between_pricing_and_dispatch() -> VortexResult<()> {
    let race = Race::start_with_peer(true)?;
    let mut worker = race.scan.worker();
    let ScanWorkerProgress::Blocked(waiter) = worker.step()? else {
        panic!("probe and shared page still pending");
    };
    assert!(!race.io.retire_if_unused(race.payload));
    race.deliver(race.payload, 2);
    assert!(waiter.has_advanced(), "the page must wake the new worker");
    race.finish(&mut worker, &[2], false)?;
    assert!(race.io.retire_if_unused(race.probe));
    race.deliver(race.probe, 1);
    assert_eq!(race.io.resource_snapshot(), Default::default());
    Ok(())
}
