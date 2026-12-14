//! Final ownership and callbacks that reenter or unwind.
use super::*;
use crate::budget::BudgetIntent;
use crate::scan::ScanWorker;
use std::panic::{AssertUnwindSafe, catch_unwind};

struct Reserve(SegmentBudget, usize, AtomicUsize);

impl Wake for Reserve {
    fn wake(self: Arc<Self>) {
        let _ = self
            .0
            .try_acquire_checked(self.1, BudgetIntent::UnrankedDemand)
            .expect("temporary shortfall during teardown");
        self.2.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn bare_handle_and_workers_can_retire_in_either_order() -> VortexResult<()> {
    for handle_first in [true, false] {
        let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 8));
        let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())));
        let left = progress::payload(&io, "left");
        let plan = Plan::from_partitions(
            left.dtype().clone(),
            vec![left, progress::payload(&io, "right")],
        );
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(plan.dtype()));
        let scan = Scan::builder_with_scheduler(plan, request, io.clone(), ScanOrder::Unordered)?
            .with_expected_workers(2)
            .start();
        let mut workers = [scan.worker(), scan.worker()];
        for worker in &mut workers {
            assert!(matches!(
                worker.step_inline()?,
                ScanWorkerProgress::Blocked(_)
            ));
        }
        for (_, ack) in io.issue_reads(None, 2) {
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(4)),
                None,
            )));
        }
        let claim = |worker: &mut ScanWorker| -> VortexResult<()> {
            let turn = worker.begin_turn();
            worker.pause();
            assert!(worker.poll_slots()?);
            worker.continue_compute(turn);
            Ok(())
        };
        for worker in &mut workers {
            claim(worker)?;
        }
        assert_eq!(ceiling.0.load(Ordering::SeqCst), 8);
        let check = Arc::new(Reserve(pool.clone(), 8, AtomicUsize::new(0)));
        let subscribe = || {
            let _ = pool.try_acquire_checked(8, BudgetIntent::UnrankedDemand);
            pool.waiter()
                .register_scoped(Waker::from(check.clone()))
                .unwrap()
        };
        if handle_first {
            drop(scan);
            let _listener = subscribe();
            drop(workers);
        } else {
            drop(workers);
            let _listener = subscribe();
            drop(scan);
        }
        assert_eq!(check.2.load(Ordering::SeqCst), 1);
        assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

pub(super) struct Panic;
impl Wake for Panic {
    fn wake(self: Arc<Self>) {
        panic!("injected unwind during delivery")
    }
}

#[test]
fn a_panicking_completion_wake_cannot_publish_a_truncated_success() -> VortexResult<()> {
    let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 4));
    let pool = SegmentBudget::new(16).with_accountant(ceiling.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool)));
    let (scan, mut owner, task) = progress::load(&io, "offload")?;
    let result = task.execute()?;
    let ScanWorkerProgress::Blocked(wait) = owner.step()? else {
        panic!("missing completion wait")
    };
    let _listener = wait.register_scoped(Waker::from(Arc::new(Panic))).unwrap();
    assert!(catch_unwind(AssertUnwindSafe(|| owner.complete(result))).is_err());
    drop(owner);
    // Completion publishes but never claims output. Even an unwinding wake
    // leaves the entire unclaimed batch available for the next worker.
    let mut replacement = scan.worker();
    assert_eq!(replacement.expect_batch()?.len(), 4);
    assert!(matches!(replacement.step()?, ScanWorkerProgress::Done));
    assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn a_rejected_completion_cannot_poison_the_receiver_on_unwind() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::default());
    let (_source, mut owner, foreign) = progress::load(&io, "foreign")?;
    let (target, mut receiver, own) = progress::load(&io, "own")?;
    let foreign = foreign.execute()?;
    let own = own.execute()?;
    let ScanWorkerProgress::Blocked(wait) = owner.step()? else {
        panic!("expected parked compute_issuer")
    };
    let _listener = wait.register_scoped(Waker::from(Arc::new(Panic))).unwrap();
    assert!(catch_unwind(AssertUnwindSafe(|| receiver.complete(foreign))).is_err());
    assert!(owner.step().is_err());
    assert!(!target.is_cancelled());
    assert_eq!(
        {
            receiver.complete(own)?;
            receiver.expect_batch()?
        }
        .len(),
        4
    );
    Ok(())
}
