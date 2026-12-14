//! Progress rights and physical bytes have different retirement points.
use super::faults::Panic;
use super::*;
use crate::budget::{BudgetAcquire, BudgetIntent};
use crate::plan::{AsyncLeafNode, FieldMask};
use crate::scan::steal::StealableTask;
use crate::scan::worker::dispatch::PLANNING_QUANTUM;
use crate::scan::{ComputeWork, ScanWorker};
use std::panic::{AssertUnwindSafe, catch_unwind};

pub(super) fn payload(io: &IoScheduler, name: &'static str) -> Arc<Plan> {
    let target = ReadTarget::new(
        io.register(ObjectSpec::nvme(name, Some(4))),
        ByteRead::range(0, 4),
    );
    Arc::new(Plan::Leaf(Arc::new(Export(
        target,
        DType::Primitive(PType::U8, Nullability::NonNullable),
    ))))
}

pub(super) fn load(
    io: &Arc<IoScheduler>,
    name: &'static str,
) -> VortexResult<(Arc<Scan>, ScanWorker, ComputeWork)> {
    load_plan(io, payload(io, name))
}

fn load_plan(
    io: &Arc<IoScheduler>,
    plan: Arc<Plan>,
) -> VortexResult<(Arc<Scan>, ScanWorker, ComputeWork)> {
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(plan.dtype()));
    let scan = Arc::new(
        Scan::builder_with_scheduler(plan, request, io.clone(), ScanOrder::Unordered)?.start(),
    );
    let mut worker = scan.worker();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(PhysicalReadResult::new(
        BufferHandle::new_host(ByteBuffer::zeroed(4)),
        None,
    )));
    let ScanWorkerProgress::Compute(task) = worker.step()? else {
        panic!("missing offload")
    };
    Ok((scan, worker, task))
}

struct Retry(Arc<Scan>, AtomicUsize);
impl Wake for Retry {
    fn wake(self: Arc<Self>) {
        self.0.cancel();
        self.1.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn terminal_runs_revoke_only_their_own_progress_before_outstanding_buffers_return()
-> VortexResult<()> {
    let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 8));
    let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())));
    let (left, _left_worker, task) = load(&io, "left")?;
    let (right, mut owner, next) = load(&io, "right")?;
    let result = next.execute()?;
    let acquire = || pool.try_acquire_checked(4, BudgetIntent::UnrankedDemand);
    assert!(matches!(acquire()?, BudgetAcquire::Blocked(_)));
    left.cancel();
    let BudgetAcquire::Blocked(wait) = acquire()? else {
        panic!("right is still active")
    };
    let retry = Arc::new(Retry(right.clone(), AtomicUsize::new(0)));
    let _listener = wait.register_scoped(Waker::from(retry.clone())).unwrap();
    right.cancel();
    assert!(wait.has_advanced());
    assert_eq!(retry.1.load(Ordering::SeqCst), 1);
    assert!(
        acquire().is_err(),
        "no remaining consumer can refund memory"
    );
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 8);
    drop(task);
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 4);
    owner.complete(result)?;
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn stealing_the_only_continuation_transfers_progress_with_its_input() -> VortexResult<()> {
    for steal in [false, true] {
        let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 4));
        let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())));
        let root = payload(&io, "continuation");
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(root.dtype()));
        let scan =
            Scan::builder_with_scheduler(root, request, io.clone(), ScanOrder::Unordered)?.start();
        let mut owner = scan.worker();
        let mut peer = scan.worker();
        assert!(matches!(
            owner.step_inline()?,
            ScanWorkerProgress::Blocked(_)
        ));
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(4)),
            None,
        )));
        // Force a cooperative yield immediately after claiming the payload.
        let turn = owner.begin_turn();
        owner.pause();
        assert!(owner.poll_slots()?);
        let work = owner.pick_ready_compute().unwrap();
        owner
            .registration
            .deque
            .push_back(StealableTask::ReadyCompute {
                work,
                estimated_bytes: 4,
            });
        owner.continue_compute(turn);
        let acquire = || pool.try_acquire_checked(4, BudgetIntent::UnrankedDemand);
        let BudgetAcquire::Blocked(wait) = acquire()? else {
            panic!("live continuation")
        };
        if steal {
            let ScanWorkerProgress::Batch(batch) = peer.step_inline()? else {
                panic!("missing stolen input")
            };
            assert_eq!(batch.len(), 4);
            assert!(wait.has_advanced());
            assert!(acquire().is_err());
            assert_eq!(ceiling.0.load(Ordering::SeqCst), 4);
            drop(batch);
        } else {
            owner.pause();
            assert!(wait.has_advanced());
            assert!(acquire().is_err());
            assert!(matches!(owner.step_inline()?, ScanWorkerProgress::Batch(_)));
        }
        assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

struct Race {
    scan: Scan,
    first: ScanWorker,
    peer: ScanWorker,
    held: ComputeWork,
    pool: SegmentBudget,
    ceiling: Arc<Ceiling>,
}

fn race() -> VortexResult<Race> {
    let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 8));
    let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())));
    let a = payload(&io, "a");
    let root = Plan::from_partitions(a.dtype().clone(), vec![a, payload(&io, "b")]);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(root.dtype()));
    let scan = Scan::builder_with_scheduler(root, request, io.clone(), ScanOrder::Unordered)?
        .with_expected_workers(2)
        .with_row_limit(1)
        .start();
    let mut first = scan.worker();
    let mut peer = scan.worker();
    assert!(matches!(first.step()?, ScanWorkerProgress::Blocked(_)));
    assert!(matches!(peer.step()?, ScanWorkerProgress::Blocked(_)));
    for (_, ack) in io.issue_reads(None, 2) {
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(4)),
            None,
        )));
    }
    let ScanWorkerProgress::Compute(held) = first.step()? else {
        panic!("missing first offload")
    };
    Ok(Race {
        scan,
        first,
        peer,
        held,
        pool,
        ceiling,
    })
}

struct Interrupted<'a> {
    first: &'a mut ScanWorker,
    held: Option<ComputeWork>,
    delivered: Option<ArrayRef>,
}

impl WorkerExecutor for Interrupted<'_> {
    fn before_compute(&mut self) -> VortexResult<()> {
        self.first.complete(self.held.take().unwrap().execute()?)?;
        self.delivered = Some(self.first.expect_batch()?);
        panic!("speculation interrupted after peer delivery")
    }
}

#[test]
fn a_speculative_unwind_cannot_revoke_a_peer_delivery() -> VortexResult<()> {
    let Race {
        scan,
        mut first,
        mut peer,
        held,
        ceiling,
        ..
    } = race()?;
    let mut exec = Interrupted {
        first: &mut first,
        held: Some(held),
        delivered: None,
    };
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    assert!(catch_unwind(AssertUnwindSafe(|| peer.drive(&mut ctx, &mut exec))).is_err());
    assert_eq!(exec.delivered.unwrap().len(), 1);
    assert!(matches!(first.step_inline()?, ScanWorkerProgress::Done));
    assert!(matches!(peer.step_inline()?, ScanWorkerProgress::Done));
    drop((first, peer));
    assert!(scan.is_drained()?);
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn a_peer_limit_retires_speculation_before_late_acknowledgment() -> VortexResult<()> {
    let Race {
        scan,
        mut first,
        mut peer,
        held,
        pool,
        ceiling,
    } = race()?;
    let ScanWorkerProgress::Compute(winner) = peer.step()? else {
        panic!("missing peer offload")
    };
    let acquire = || pool.try_acquire_checked(4, BudgetIntent::UnrankedDemand);
    let BudgetAcquire::Blocked(wait) = acquire()? else {
        panic!("expected live input")
    };
    let delivered = {
        peer.complete(winner.execute()?)?;
        peer.expect_batch()?
    };
    assert_eq!(delivered.len(), 1);
    assert!(wait.has_advanced());
    assert!(acquire().is_err());
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 8);
    let late = held.execute()?;
    let _listener = pool
        .waiter()
        .register_scoped(Waker::from(Arc::new(Panic)))
        .unwrap();
    assert!(catch_unwind(AssertUnwindSafe(|| first.complete(late))).is_err());
    assert!(matches!(first.step_inline()?, ScanWorkerProgress::Done));
    assert!(!scan.is_cancelled());
    drop(delivered);
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    Ok(())
}

#[derive(Debug)]
struct AsyncLeafExport(Export);

impl AsyncLeafNode for AsyncLeafExport {
    fn row_count(&self) -> u64 {
        self.0.row_count()
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn execute<'a>(
        &'a self,
        _: &'a RowSet,
        _: &'a [FieldMask],
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        Box::pin(async move {
            let bufs = io.fetch([self.0.0]).await?;
            let bytes = bufs.get(&self.0.0).unwrap().as_host().clone();
            drop(bufs);
            let bytes = io.compute(move |_| Ok(bytes)).await?;
            Ok(PrimitiveArray::new(bytes, Validity::NonNullable).into_array())
        })
    }
}

#[test]
fn async_leaf_offload_protects_the_array_without_a_raw_buffer() -> VortexResult<()> {
    let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 4));
    let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())));
    let target = ReadTarget::new(
        io.register(ObjectSpec::nvme("async-leaf", Some(4))),
        ByteRead::range(0, 4),
    );
    let plan = Arc::new(Plan::AsyncLeaf(Arc::new(AsyncLeafExport(Export(
        target,
        DType::Primitive(PType::U8, Nullability::NonNullable),
    )))));
    let (scan, mut owner, format) = load_plan(&io, plan)?;
    let acquire = || pool.try_acquire_checked(4, BudgetIntent::UnrankedDemand);
    assert_eq!(format.delivery_row_start(), None);
    owner.complete(format.execute()?)?;
    assert!(matches!(acquire()?, BudgetAcquire::Blocked(_)));
    let ScanWorkerProgress::Compute(task) = owner.step()? else {
        panic!("expected payload decode after terminal reader");
    };
    assert!(matches!(acquire()?, BudgetAcquire::Blocked(_)));
    let result = task.execute()?;
    let BudgetAcquire::Blocked(wait) = acquire()? else {
        panic!("still held")
    };
    scan.cancel();
    assert!(wait.has_advanced());
    assert!(acquire().is_err());
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 4);
    drop(result);
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    Ok(())
}

struct ReserveOnWake(SegmentBudget, AtomicUsize);

impl Wake for ReserveOnWake {
    fn wake(self: Arc<Self>) {
        // A transient wait is fine. A permanent error here would fail
        // another request just before capacity becomes available.
        let _ = self
            .0
            .try_acquire_checked(4, BudgetIntent::UnrankedDemand)
            .expect("early hard refusal");
        self.1.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn final_worker_retires_progress_only_after_returned_payload_is_refunded() -> VortexResult<()> {
    for managed in [false, true] {
        let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 4));
        let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())));
        let root = payload(&io, "returned");
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(root.dtype()));
        let scan = Arc::new(
            Scan::builder_with_scheduler(root, request, io.clone(), ScanOrder::Unordered)?.start(),
        );
        let resume_lease = scan.acquire_lease();
        let mut owner = scan.worker();
        assert!(matches!(
            owner.step_inline()?,
            ScanWorkerProgress::Blocked(_)
        ));
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(4)),
            None,
        )));
        let turn = owner.begin_turn();
        owner.pause();
        assert!(owner.poll_slots()?);
        owner.continue_compute(turn);
        let observer = Arc::new(ReserveOnWake(pool.clone(), AtomicUsize::new(0)));
        let BudgetAcquire::Blocked(wait) =
            pool.try_acquire_checked(4, BudgetIntent::UnrankedDemand)?
        else {
            panic!("live input")
        };
        if managed {
            drop(resume_lease);
            let _reg = wait.register_scoped(Waker::from(observer.clone())).unwrap();
            drop(owner);
        } else {
            // The last worker returned its input while the run was still
            // resumable. A finishing host operation keeps a consumer alive.
            let pending = owner
                .registration
                .defer(owner.begin_turn().unwrap())
                .unwrap();
            drop(owner);
            let _reg = wait.register_scoped(Waker::from(observer.clone())).unwrap();
            drop(resume_lease);
            drop(pending);
        }
        assert_eq!(observer.1.load(Ordering::SeqCst), 1);
        assert!(scan.is_cancelled());
        assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[test]
fn a_full_quantum_of_handoffs_keeps_the_claimed_input_runnable() -> VortexResult<()> {
    let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 4));
    let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())));
    let payload = payload(&io, "payload");
    let dtype = payload.dtype().clone();
    let hot = TrackingLeaf::new(PrimitiveArray::from_iter([8_u8]).into_array()).0;
    let mut children = vec![payload];
    children.extend(std::iter::repeat_n(hot, PLANNING_QUANTUM * 4));
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let scan = Scan::builder_with_scheduler(
        Plan::from_partitions(dtype, children),
        request,
        io.clone(),
        ScanOrder::Unordered,
    )?
    .start();
    let mut owner = scan.worker();
    let mut producers = Vec::new();
    for _ in 0..4 {
        owner.advance_subtrees(&mut 1)?;
        if owner.flush_io_if_dirty() {
            break;
        }
    }
    let (_, ack) = io.issue_reads(None, 1).next().expect("payload");
    for _ in 0..PLANNING_QUANTUM {
        let mut peer = scan.worker();
        for _ in 0..4 {
            peer.advance_subtrees(&mut 1)?;
            if peer.dependencies().ready_compute_count != 0 {
                break;
            }
        }
        assert_ne!(peer.dependencies().ready_compute_count, 0);
        producers.push(peer);
    }
    drop(producers);
    ack.complete(Ok(PhysicalReadResult::new(
        BufferHandle::new_host(ByteBuffer::zeroed(4)),
        None,
    )));
    assert!(matches!(owner.step_inline()?, ScanWorkerProgress::Yield));
    let BudgetAcquire::Blocked(wait) = pool.try_acquire_checked(4, BudgetIntent::UnrankedDemand)?
    else {
        panic!("missing continuation")
    };
    owner.pause();
    assert!(wait.has_advanced());
    assert!(
        pool.try_acquire_checked(4, BudgetIntent::UnrankedDemand)
            .is_err()
    );
    scan.cancel();
    drop(owner);
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn a_dormant_partition_owns_the_remaining_ordered_cuts() -> VortexResult<()> {
    for resume in [true, false] {
        let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 4));
        let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool)));
        let root = payload(&io, "cuts");
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(root.dtype()));
        let scan = Arc::new(
            Scan::builder_with_scheduler(root, request, io.clone(), ScanOrder::RowOrdered)?
                .start_segmented_output([1, 2, 1].into_iter())?,
        );
        let pending = scan.acquire_lease();
        let mut first = scan.worker();
        assert!(matches!(
            first.step_inline()?,
            ScanWorkerProgress::Blocked(_)
        ));
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::from(vec![10u8, 11, 12, 13])),
            None,
        )));
        assert!(matches!(first.step_inline()?,ScanWorkerProgress::Batch(a) if a.len()==1));
        drop(first);
        assert!(!scan.shared_work_exhausted());
        assert_eq!(ceiling.0.load(Ordering::SeqCst), 4);
        if resume {
            let mut peer = scan.worker();
            drop(pending);
            let mut ctx = ExecutionCtx::new(scan.session().clone());
            for expected in [&[11u8, 12][..], &[13][..]] {
                let ScanWorkerProgress::Batch(a) = peer.step_inline()? else {
                    panic!("lost ordered cut")
                };
                assert_eq!(
                    a.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u8>(),
                    expected
                );
            }
            assert!(matches!(peer.step_inline()?, ScanWorkerProgress::Done));
        } else {
            drop(pending);
        }
        assert_eq!(scan.is_cancelled(), !resume);
        assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    }
    Ok(())
}
