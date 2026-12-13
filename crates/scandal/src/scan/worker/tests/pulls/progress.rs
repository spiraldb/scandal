//! Progress rights and physical bytes have different retirement points.
use super::*;
use crate::budget::{BudgetAcquire, BudgetIntent};
use crate::scan::steal::StealableSlot;
use crate::scan::{ComputeWork, Worker};

fn payload(io: &IoScheduler, name: &'static str) -> Arc<Plan> {
    let target = ReadTarget::new(
        io.register(ObjectSpec::nvme(name, Some(4))),
        ByteRead::range(0, 4),
    );
    Arc::new(Plan::Leaf(Arc::new(Export(
        target,
        DType::Primitive(PType::U8, Nullability::NonNullable),
    ))))
}

fn load(
    io: &Arc<IoScheduler>,
    name: &'static str,
) -> VortexResult<(Arc<Scan>, Worker, ComputeWork)> {
    let plan = payload(io, name);
    let spec = ScanSpec::new(Arc::new(Blueprint::project_all(plan.dtype(), None)));
    let scan = Arc::new(
        Scan::builder_with_scheduler(plan, spec, io.clone(), OrderMode::Unordered)?.start(),
    );
    let mut worker = scan.worker();
    assert!(matches!(worker.poll()?, Step::Blocked(_)));
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ReadResult::new(
        BufferHandle::new_host(ByteBuffer::zeroed(4)),
        None,
    )));
    let Step::Compute(task) = worker.poll()? else {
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
    let acquire = || pool.try_acquire_checked(4, BudgetIntent::BackgroundDemand);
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
    assert!(owner.complete(result)?.is_none());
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
        let spec = ScanSpec::new(Arc::new(Blueprint::project_all(root.dtype(), None)));
        let scan =
            Scan::builder_with_scheduler(root, spec, io.clone(), OrderMode::Unordered)?.start();
        let mut owner = scan.worker();
        let mut peer = scan.worker();
        assert!(matches!(owner.step()?, Progress::Blocked(_)));
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        ack.complete(Ok(ReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(4)),
            None,
        )));
        // Force a cooperative yield immediately after claiming the payload.
        let turn = owner.begin_turn();
        owner.pause();
        assert!(owner.poll_slots()?);
        let work = owner.pick_ready_compute().unwrap();
        owner
            .shared
            .deque
            .push_back(StealableSlot::ReadyCompute { work, est_bytes: 4 });
        owner.continue_compute(turn);
        let acquire = || pool.try_acquire_checked(4, BudgetIntent::BackgroundDemand);
        let BudgetAcquire::Blocked(wait) = acquire()? else {
            panic!("live continuation")
        };
        if steal {
            let Progress::Batch(batch) = peer.step()? else {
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
            assert!(matches!(owner.step()?, Progress::Batch(_)));
        }
        assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[test]
fn a_peer_limit_retires_speculation_before_late_acknowledgment() -> VortexResult<()> {
    let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 8));
    let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())));
    let a = payload(&io, "a");
    let root = Plan::from_partitions(a.dtype().clone(), vec![a, payload(&io, "b")]);
    let spec = ScanSpec::new(Arc::new(Blueprint::project_all(root.dtype(), None)));
    let scan = Scan::builder_with_scheduler(root, spec, io.clone(), OrderMode::Unordered)?
        .with_expected_workers(2)
        .with_row_limit(1)
        .start();
    let mut first = scan.worker();
    let mut peer = scan.worker();
    assert!(matches!(first.poll()?, Step::Blocked(_)));
    assert!(matches!(peer.poll()?, Step::Blocked(_)));
    for (_, ack) in io.issue_reads(None, 2) {
        ack.complete(Ok(ReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(4)),
            None,
        )));
    }
    let Step::Compute(held) = first.poll()? else {
        panic!("missing first offload")
    };
    let Step::Compute(winner) = peer.poll()? else {
        panic!("missing peer offload")
    };
    let acquire = || pool.try_acquire_checked(4, BudgetIntent::BackgroundDemand);
    let BudgetAcquire::Blocked(wait) = acquire()? else {
        panic!("expected live input")
    };
    let delivered = peer.complete(winner.execute()?)?.unwrap();
    assert_eq!(delivered.len(), 1);
    assert!(wait.has_advanced());
    assert!(acquire().is_err());
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 8);
    drop(held);
    assert!(matches!(first.step()?, Progress::Done));
    assert!(!scan.is_cancelled());
    drop(delivered);
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    Ok(())
}
