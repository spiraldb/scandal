//! Independent observations at the host boundary. A pulled descriptor
//! can be duplicated by a driver. Its acknowledgement cannot.

use std::future::pending;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Barrier};
use std::task::{Context, Wake, Waker};
use std::thread;

use crate::budget::SegmentBudget;
use crate::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec,
    ReadTarget,
};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use super::PhysicalReadResult;

#[test]
fn unwind_settles_the_current_read_and_unconsumed_tail() {
    for panic_at in 0..4 {
        let budget = SegmentBudget::new(128);
        let io = Arc::new(IoScheduler::new(
            IoLimits::new(128, 4),
            Some(budget.clone()),
        ));
        let scope = io.scope();
        let mut session = scope.session();
        let obj = io.register(ObjectSpec::new(
            ObjectIdentity::named("four"),
            4,
            None,
            None,
        ));
        for i in 0..4 {
            let _ = session.submit(
                ReadTarget::new(obj, ByteRead::range(i * 32, 32)),
                IoIntent::Fetch(FetchPriority::Normal),
            );
        }
        scope.flush(&mut session);
        let panic = catch_unwind(AssertUnwindSafe(|| {
            let reads = io.issue_reads(Some(session.id()), 4);
            assert_eq!(reads.len(), 4);
            for (i, (_, ack)) in reads.enumerate() {
                assert_ne!(i, panic_at, "injected driver panic");
                let bytes = BufferHandle::new_host(ByteBuffer::full(1, 32));
                ack.complete(Ok(PhysicalReadResult::new(bytes, None)));
            }
        }));
        assert!(panic.is_err());
        let mut completions = Vec::new();
        assert_eq!(session.poll_completions(&mut completions), 4);
        assert_eq!(
            completions.iter().filter(|c| c.result.is_ok()).count(),
            panic_at
        );
        assert_eq!(io.in_flight_reads(), 0);
        assert_eq!(io.in_flight_bytes(), 0);
        assert!(!io.has_pending_io());
        drop(completions);
        assert_eq!(budget.total_bytes(), 0);
    }
}

#[test]
fn detached_worker_keeps_the_original_slot_through_replacement() {
    let budget = SegmentBudget::new(128);
    let io = Arc::new(IoScheduler::new(
        IoLimits::new(128, 2),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let mut session = scope.session();
    let spec = || ObjectSpec::new(ObjectIdentity::named("reopen"), 1, None, Some(32));
    let original = io.register(spec());
    let request = |id| ReadTarget::new(id, ByteRead::range(0, 32));
    let _ = session.submit(request(original), IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut session);
    let (read, ack) = io.issue_owned_reads(None, 1).next().unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let worker_gate = Arc::clone(&barrier);
    let task = thread::spawn(move || {
        worker_gate.wait();
        drop(ack);
    });
    assert!(io.unregister(original));
    let reopened = io.register(spec());
    let _ = session.submit(request(reopened), IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut session);
    let mut completion = Vec::new();
    assert_eq!(session.poll_completions(&mut completion), 1);
    assert!(completion[0].result.is_err());
    assert_eq!(io.in_flight_reads(), 1);
    assert_eq!(budget.total_bytes(), 32);
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    barrier.wait();
    task.join().unwrap();
    let (next, owner) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(next.object, reopened);
    let result = || {
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(1, 32)),
            None,
        ))
    };
    io.complete(read.id, result());
    assert_eq!(io.in_flight_reads(), 1);
    assert_eq!(budget.total_bytes(), 32);
    owner.complete(result());
    assert_eq!(session.poll_completions(&mut completion), 1);
    assert!(completion[1].result.is_ok());
    drop(completion);
    assert_eq!(budget.total_bytes(), 0);
}

#[test]
fn cancellation_stops_the_driver_before_the_acknowledgement() {
    struct Transport<'a>(&'a IoScheduler);

    impl Drop for Transport<'_> {
        fn drop(&mut self) {
            assert_eq!(self.0.in_flight_bytes(), 32);
        }
    }

    let scheduler = Arc::new(IoScheduler::default());
    let scope = scheduler.scope();
    let mut session = scope.session();
    let id = scheduler.register(ObjectSpec::nvme("ordered-cancel", Some(32)));
    let _ = session.submit(
        ReadTarget::new(id, ByteRead::range(0, 32)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    scope.flush(&mut session);
    let mut driving = Box::pin(scheduler.drive_reads(1, |_| async {
        let _transport = Transport(&scheduler);
        pending().await
    }));
    assert!(
        driving
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(scheduler.in_flight_bytes(), 32);
    drop(driving);
    assert_eq!(scheduler.in_flight_bytes(), 0);
    let mut received = Vec::new();
    assert_eq!(session.poll_completions(&mut received), 1);
    assert!(received[0].result.is_err());
}

#[test]
fn cancellation_keeps_retiring_the_tail_when_a_wake_panics() {
    struct Fault;
    impl Wake for Fault {
        fn wake(self: Arc<Self>) {
            panic!("injected wake failure");
        }
    }

    let budget = SegmentBudget::new(128);
    let io = Arc::new(IoScheduler::new(
        IoLimits::new(128, 4),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let mut session = scope.session();
    let obj = io.register(ObjectSpec::new(
        ObjectIdentity::named("wake"),
        4,
        None,
        None,
    ));
    for i in 0..4 {
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(i * 32, 32)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
    }
    scope.flush(&mut session);
    let batch = io.issue_owned_reads(None, 4);
    assert_eq!(batch.len(), 4);
    let _registration = scope
        .inbox_waiter(&mut session)
        .register_scoped(Waker::from(Arc::new(Fault)))
        .unwrap();
    assert!(catch_unwind(AssertUnwindSafe(|| drop(batch))).is_err());
    assert_eq!(io.in_flight_reads(), 0);
    assert_eq!(io.in_flight_bytes(), 0);
    assert_eq!(budget.total_bytes(), 0);
    let mut results = Vec::new();
    assert_eq!(session.poll_completions(&mut results), 4);
    assert!(results.iter().all(|r| r.result.is_err()));
}
