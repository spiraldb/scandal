//! Only a live pull can convert a temporary refusal into a format error.
mod faults;
mod progress;
mod shared;
use super::*;
use crate::scan::{ScanWorkerProgress, WorkerExecutor};
use crate::sync::WaitQueue;
use crate::{HostMemoryAccountant, SegmentBudget};
use std::task::{Wake, Waker};
#[derive(Debug, Default)]
struct Ceiling(AtomicUsize, usize);
impl HostMemoryAccountant for Ceiling {
    fn try_grow(&self, n: usize) -> VortexResult<()> {
        self.0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                v.checked_add(n).filter(|n| *n <= self.1)
            })
            .map(|_| ())
            .map_err(|_| vortex_error::vortex_err!("one input"))
    }
    fn shrink(&self, n: usize) {
        assert!(self.0.fetch_sub(n, Ordering::SeqCst) >= n);
    }
}

struct Buffered;
impl WorkerExecutor for Buffered {
    fn has_buffered_output(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct OpenChild(Arc<Plan>, ReadTarget);
impl LazyNode for OpenChild {
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(1)
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            let child = io.child_scope();
            let mut session = child.session();
            IoContext::new(&child, &mut session).fetch([self.1]).await?;
            Ok(self.0.clone())
        })
    }
}

#[test]
fn a_nested_wait_belongs_only_to_the_live_pull_after_handoff() -> VortexResult<()> {
    for (buffered, release) in [(true, false), (false, false), (false, true)] {
        let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 4));
        let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool)));
        let target = ReadTarget::new(
            io.register(ObjectSpec::nvme("footer", Some(4))),
            ByteRead::range(0, 4),
        );
        let plan = Arc::new(Plan::Lazy(Arc::new(OpenChild(
            TrackingLeaf::new(PrimitiveArray::from_iter([10_i64]).into_array()).0,
            target,
        ))));
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(plan.dtype()));
        let scan =
            Scan::builder_with_scheduler(plan, request, io.clone(), ScanOrder::Unordered)?.start();
        let mut owner = scan.worker();
        let mut peer = scan.worker();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        ceiling.try_grow(4)?;
        if buffered {
            assert!(matches!(
                owner.drive(&mut ctx, &mut Buffered)?,
                ScanWorkerProgress::Blocked(_)
            ));
        } else {
            assert!(matches!(
                owner.step_inline()?,
                ScanWorkerProgress::Blocked(_)
            ));
            owner.pause();
        }
        assert!(matches!(
            peer.step_inline()?,
            ScanWorkerProgress::Blocked(_)
        ));
        for _ in 0..3 {
            assert_eq!(io.issue_reads(None, 1).len(), 0);
            assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
        }
        drop(owner);
        assert_eq!(io.issue_reads(None, 1).len(), 0);
        assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
        let ScanWorkerProgress::Blocked(wait) = peer.step_inline()? else {
            panic!("lost nested wait")
        };
        if release {
            ceiling.shrink(4);
            let (read, ack) = io.issue_reads(None, 1).next().expect("resumed input");
            assert_eq!(read.object, target.object);
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(4)),
                None,
            )));
            assert!(wait.has_advanced());
            assert!(matches!(peer.step_inline()?, ScanWorkerProgress::Batch(_)));
            assert!(matches!(peer.step_inline()?, ScanWorkerProgress::Done));
        } else {
            assert_eq!(io.issue_reads(None, 1).len(), 0);
            assert!(wait.has_advanced());
            let error = peer
                .step()
                .expect_err("a live pull observes a permanent refusal");
            assert!(error.to_string().contains("one input"), "{error}");
            ceiling.shrink(4);
        }
        assert!(!io.has_pending_io());
        assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[derive(Debug)]
struct Export(ReadTarget, DType);
impl LeafNode for Export {
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn dtype(&self) -> &DType {
        &self.1
    }
    fn row_count(&self) -> u64 {
        4
    }
    fn reads(
        &self,
        _: &RowSet,
        _: &crate::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        out.push(IoRequest::new(
            self.0,
            IoIntent::Fetch(FetchPriority::Normal),
        ));
        Ok(crate::plan::ReadDiscovery::Complete)
    }
    fn decode(
        &self,
        _: &RowSet,
        bufs: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let bytes = bufs.get(&self.0).unwrap().as_host().clone();
        Ok(PrimitiveArray::new(bytes, Validity::NonNullable).into_array())
    }
}

#[test]
fn metadata_can_overlap_output_but_cannot_fail_while_output_owns_the_grant() -> VortexResult<()> {
    for headroom in [false, true] {
        let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), if headroom { 8 } else { 4 }));
        let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool)));
        let key = |name| {
            ReadTarget::new(
                io.register(ObjectSpec::nvme(name, Some(4))),
                ByteRead::range(0, 4),
            )
        };
        let payload = key("payload");
        let footer = key("metadata");
        let dtype = DType::Primitive(PType::U8, Nullability::NonNullable);
        let first = Arc::new(Plan::Leaf(Arc::new(Export(payload, dtype.clone()))));
        let next = TrackingLeaf::new(PrimitiveArray::from_iter([7_u8]).into_array()).0;
        let last = Arc::new(Plan::Lazy(Arc::new(OpenChild(next, footer))));
        let root = Plan::from_partitions(dtype.clone(), vec![first, last]);
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
        let scan =
            Scan::builder_with_scheduler(root, request, io.clone(), ScanOrder::RowOrdered)?.start();
        let mut worker = scan.worker();
        assert!(matches!(
            worker.step_inline()?,
            ScanWorkerProgress::Blocked(_)
        ));
        let (read, ack) = io
            .issue_reads(Some(worker.session_id()), 1)
            .next()
            .expect("payload staged");
        assert_eq!(read.object, payload.object);
        let complete = || {
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(4)),
                None,
            ))
        };
        ack.complete(complete());
        let ScanWorkerProgress::Batch(first) = worker.step_inline()? else {
            panic!("expected first output")
        };
        assert_eq!(first.len(), 4);
        assert_eq!(ceiling.0.load(Ordering::SeqCst), 4);
        assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
        let mut held = Some(first);
        if !headroom {
            for _ in 0..3 {
                assert_eq!(io.issue_reads(None, 1).len(), 0);
                assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
            }
            drop(held.take());
        }
        let (read, ack) = io
            .issue_reads(None, 1)
            .next()
            .expect("eager discovery survives");
        assert_eq!(read.object, footer.object);
        assert_eq!(
            ceiling.0.load(Ordering::SeqCst),
            if headroom { 8 } else { 4 }
        );
        ack.complete(complete());
        drop(held);
        assert!(matches!(worker.step_inline()?,ScanWorkerProgress::Batch(a) if a.len()==1));
        assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Done));
        assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[derive(Debug)]
struct ColdZone(ReadTarget, AtomicUsize);
impl ZoneSource for ColdZone {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 4,
            row_count: 4,
        }
    }
    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [crate::plan::ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        Box::pin(async move {
            self.1.fetch_add(1, Ordering::SeqCst);
            let bytes = io
                .submit_fetch([self.0], FetchPriority::Pioneer)
                .wait()
                .await?;
            let max_val = if bytes[0].as_host().as_slice()[0] != 0 {
                1_i32
            } else {
                10_i32
            };
            let st = ZoneStats {
                min: Some(Scalar::from(0_i32)),
                max: Some(Scalar::from(max_val)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            };
            let bounds = self.zone_bounds();
            let col_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
            requests
                .iter()
                .map(|req| {
                    ZoneStats::bind_stat_array(
                        &[Some(st.clone())],
                        &bounds,
                        &col_dt,
                        req.agg,
                        req.stat_dtype,
                    )
                })
                .collect()
        })
    }
}

struct Drain(Arc<IoScheduler>, AtomicUsize);
impl Wake for Drain {
    fn wake(self: Arc<Self>) {
        self.1.fetch_add(1, Ordering::SeqCst);
        assert_eq!(self.0.issue_reads(None, 1).len(), 0);
    }
}

#[test]
fn cold_element_proofs_resume_without_restarting_or_borrowing_a_buffered_pull() -> VortexResult<()>
{
    let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 4));
    let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool)));
    let target = ReadTarget::new(
        io.register(ObjectSpec::nvme("proof", Some(4))),
        ByteRead::range(0, 4),
    );
    let proof = Arc::new(ColdZone(target, AtomicUsize::new(0)));
    let (root, program, reads, decodes) = super::pruned_pages::element_view(4, proof.clone())?;
    let scan = Scan::builder_with_scheduler(
        root,
        ScanRequest::from_program(program),
        io.clone(),
        ScanOrder::RowOrdered,
    )?
    .start();
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    ceiling.try_grow(4)?;
    let driver = Arc::new(Drain(io.clone(), AtomicUsize::new(0)));
    let _reg = io
        .driver_waiter()
        .register_scoped(Waker::from(driver.clone()))
        .unwrap();
    assert!(matches!(
        worker.drive(&mut ctx, &mut Buffered)?,
        ScanWorkerProgress::Blocked(_)
    ));
    assert_eq!(driver.1.load(Ordering::SeqCst), 1);
    assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
    assert_eq!(proof.1.load(Ordering::SeqCst), 1);
    ceiling.shrink(4);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.object, target.object);
    ack.complete(Ok(PhysicalReadResult::new(
        BufferHandle::new_host(ByteBuffer::full(1, 4)),
        None,
    )));
    loop {
        match worker.step_inline()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Done => break,
            other => panic!("expected Done after cold proof completed, got {other:?}"),
        }
    }
    assert_eq!(proof.1.load(Ordering::SeqCst), 1);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    assert_eq!(decodes.load(Ordering::SeqCst), 0);
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn dormant_claims_preserve_one_discovery_across_worker_turnover() -> VortexResult<()> {
    // The host ledger and the returned rows are independent oracles. The
    // original Scan stays live throughout, even after all consumers leave.
    for resume in [false, true] {
        for issued in [false, true] {
            let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 4));
            let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
            let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool)));
            let target = ReadTarget::new(
                io.register(ObjectSpec::nvme("footer", Some(4))),
                ByteRead::range(0, 4),
            );
            let plan = Arc::new(Plan::Lazy(Arc::new(OpenChild(
                TrackingLeaf::new(PrimitiveArray::from_iter([42_i64]).into_array()).0,
                target,
            ))));
            let request = ScanRequest::new(None, crate::plan::Emit::project_all(plan.dtype()));
            let scan = Arc::new(
                Scan::builder_with_scheduler(plan, request, io.clone(), ScanOrder::Unordered)?
                    .start(),
            );
            let pending = scan.acquire_lease();
            let mut owner = scan.try_worker(1).unwrap();
            assert!(matches!(
                owner.step_inline()?,
                ScanWorkerProgress::Blocked(_)
            ));
            assert!(scan.try_worker(1).is_none());
            let dispatch = || io.issue_reads(None, 1).next().expect("missing footer").1;
            let ack = issued.then(dispatch);
            drop(owner);
            for _ in 0..8 {
                let mut peer = scan.try_worker(1).expect("capacity returned");
                assert!(matches!(
                    peer.step_inline()?,
                    ScanWorkerProgress::Blocked(_)
                ));
            }
            assert_eq!(
                io.resource_snapshot().queued_logical_reads,
                usize::from(!issued)
            );
            assert_eq!(ceiling.0.load(Ordering::SeqCst), if issued { 4 } else { 0 });
            let mut replacement = resume.then(|| scan.try_worker(1).unwrap());
            drop(pending);
            assert_eq!(scan.is_cancelled(), !resume);
            let ack = ack.or_else(|| resume.then(dispatch));
            if let Some(ack) = ack {
                assert_eq!(ceiling.0.load(Ordering::SeqCst), 4, "early physical refund");
                ack.complete(Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::zeroed(4)),
                    None,
                )));
            }
            if let Some(worker) = &mut replacement {
                assert!(
                    matches!(worker.step_inline()?, ScanWorkerProgress::Batch(array) if array.len()==1)
                );
                assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Done));
            }
            drop(replacement);
            assert!(!io.has_pending_io());
            assert_eq!(io.in_flight_bytes(), 0);
            assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
            assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
            assert_eq!(scan.is_cancelled(), !resume);
        }
    }
    Ok(())
}

#[test]
fn a_pull_cannot_refuse_detached_payload_until_republished() -> VortexResult<()> {
    let budget = SegmentBudget::new(4).with_accountant(Arc::new(Ceiling::default()));
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let pages = vec![
        progress::payload(&io, "left"),
        progress::payload(&io, "right"),
    ];
    let root = Plan::from_partitions(pages[0].dtype().clone(), pages);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(root.dtype()));
    let scan =
        Scan::builder_with_scheduler(root, request, io.clone(), ScanOrder::Unordered)?.start();
    let mut left = scan.worker();
    let mut right = scan.worker();
    assert!(matches!(left.step()?, ScanWorkerProgress::Blocked(_)));
    assert!(matches!(right.step()?, ScanWorkerProgress::Blocked(_)));
    assert_eq!(left.registration.deque.len(), 1);
    assert_eq!(right.registration.deque.len(), 1);
    left.pause();
    right.pause();
    let sponsor = || {
        let wait = budget.input_wait(&Arc::new(WaitQueue::new()));
        assert!(left.registration.steal_pool.sponsor(&wait));
        wait
    };
    sponsor().invalidate();
    let mut detached = left.registration.deque.drain_all();
    let peer = sponsor();
    assert_eq!(io.issue_reads(Some(left.session_id()), 1).len(), 0);
    assert_eq!(io.resource_snapshot().queued_logical_reads, 2);
    peer.invalidate();
    right.registration.deque.push_back(detached.pop().unwrap());
    let _live = sponsor();
    assert_eq!(io.issue_reads(Some(left.session_id()), 1).len(), 0);
    assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
    drop((left, right, scan));
    assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
    Ok(())
}
