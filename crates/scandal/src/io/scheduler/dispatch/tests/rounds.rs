//! A drain is a bounded visit, even when host callbacks change demand.
use crate::budget::{HostMemoryAccountant, SegmentBudget};
use crate::io::{
    ByteRead, IoIntent, IoLimits, IoScheduler, IoScope, ObjectIdentity, ObjectSpec, Priority,
    ReadBatch, ReadBatchBuilder, ReadTarget,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;
use vortex_error::{VortexResult, vortex_err};

#[test]
fn replenishing_the_first_stripe_cannot_monopolize_a_shared_object_slot() {
    for scoped in [false, true] {
        let io = Arc::new(IoScheduler::new(IoLimits::new(256, 2), None));
        let obj = io.register(ObjectSpec::new(
            ObjectIdentity::named("rotation"),
            1,
            None,
            None,
        ));
        let scope = io.scope();
        let mut session = scope.session();
        let target = |i: u64| ReadTarget::new(obj, ByteRead::range(i << 22, 32));
        let intent = IoIntent::Fetch(Priority::Demand);
        for i in 0..2 {
            let _ = session.submit(target(i), intent);
        }
        scope.flush(&mut session);
        for i in 0..6 {
            let mut out = Vec::new();
            let issued = if scoped {
                io.take_reads_for_session(session.id(), 2, &mut out)
            } else {
                io.take_reads(2, &mut out)
            };
            assert_eq!(issued, 1);
            let read = out.pop().unwrap();
            let current = ReadTarget::new(obj, ByteRead::range(((i % 2) << 22) + 32 * (i / 2), 32));
            assert_eq!(read.read, current.read);
            // Another target in the same stripe is queued while its only
            // physical slot is occupied, then both stripes become eligible.
            let _ = session.submit(
                ReadTarget::new(obj, ByteRead::range(((i % 2) << 22) + 32 * (i / 2 + 1), 32)),
                intent,
            );
            scope.flush(&mut session);
            io.complete(read.id, Err(Arc::new(vortex_err!("retired"))));
        }
    }
}

#[test]
fn a_waiting_pioneer_does_not_hide_a_smaller_request_in_its_stripe() {
    for scoped in [false, true] {
        let budget = SegmentBudget::new(100).with_host_io_reservation(true);
        let active = budget.try_force_acquire(50).unwrap();
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let object = io.register(ObjectSpec::new(
            ObjectIdentity::named("blocked"),
            2,
            None,
            Some(256),
        ));
        let scope = io.scope();
        let mut session = scope.session();
        let first = ReadTarget::new(object, ByteRead::range(0, 60));
        let second = ReadTarget::new(object, ByteRead::range(128, 10));
        let _ = session.submit(first, IoIntent::Fetch(Priority::Pioneer));
        let _ = session.submit(second, IoIntent::Fetch(Priority::Demand));
        scope.flush(&mut session);
        let mut out = Vec::new();
        let n = if scoped {
            io.take_reads_for_session(session.id(), 1, &mut out)
        } else {
            io.take_reads(1, &mut out)
        };
        assert_eq!(n, 1);
        assert_eq!(out[0].read, second.read);
        assert_eq!(io.admission().queued_bytes, 60);
        drop(active);
        assert_eq!(io.take_reads(1, &mut out), 1);
        assert_eq!(out[1].read, first.read);
        for read in out {
            io.complete(read.id, Err(Arc::new(vortex_err!("retired"))));
        }
        assert_eq!(budget.total_bytes(), 0);
    }
}

#[derive(Debug, Default)]
struct Limited(AtomicUsize);
impl HostMemoryAccountant for Limited {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        if bytes > 8 {
            self.0.fetch_add(1, Ordering::Relaxed);
            return Err(vortex_err!("oversize"));
        }
        Ok(())
    }
    fn shrink(&self, _: usize) {}
}

struct Retry {
    scope: IoScope,
    target: ReadTarget,
    submitted: Mutex<Option<ReadBatch>>,
}
impl Retry {
    fn submit(&self) -> ReadBatch {
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(self.target);
        self.scope
            .submit_batch(&mut self.scope.session(), b, Priority::Demand)
    }
}
impl Wake for Retry {
    fn wake(self: Arc<Self>) {
        let batch = self.submit();
        *self.submitted.lock() = Some(batch);
    }
}

#[test]
fn callback_created_work_cannot_extend_an_admission_turn() {
    let host = Arc::new(Limited::default());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(SegmentBudget::new(1024).with_accountant(host.clone())),
    ));
    let target = |name, n| {
        ReadTarget::new(
            io.register(ObjectSpec::nvme(name, None)),
            ByteRead::range(0, n),
        )
    };
    let retry = Arc::new(Retry {
        scope: io.scope(),
        target: target("denied", 64),
        submitted: Mutex::default(),
    });
    let first = retry.submit();
    let _registration = first
        .waiter()
        .unwrap()
        .register_scoped(retry.clone().into())
        .unwrap();
    let small = target("small", 8);
    let mut session = retry.scope.session();
    let _ = session.submit(small, IoIntent::Fetch(Priority::Demand));
    retry.scope.flush(&mut session);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    assert_eq!(reads[0].object, small.object);
    assert_eq!(host.0.load(Ordering::Relaxed), 1);
    assert!(
        retry
            .submitted
            .lock()
            .as_ref()
            .is_some_and(|b| !b.is_ready())
    );
    assert_eq!(io.admission().queued_bytes, 64);
    io.complete(reads[0].id, Err(Arc::new(vortex_err!("finished"))));
    drop(retry.submitted.lock().take());
    assert!(!io.has_pending_io());
}

#[test]
fn a_frozen_turn_still_sees_a_sibling_after_priority_changes() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let obj = io.register(ObjectSpec::new(
        ObjectIdentity::named("mixed"),
        2,
        None,
        None,
    ));
    let mut a = scope.session();
    let mut b = scope.session();
    let target = |offset| ReadTarget::new(obj, ByteRead::range(offset, 8));
    let _ = a.submit(target(0), IoIntent::Fetch(Priority::Pioneer));
    let _ = b.submit(target(32), IoIntent::Fetch(Priority::Demand));
    scope.flush(&mut a);
    scope.flush(&mut b);
    let turn = io.ready.candidates();
    let mut reads = Vec::new();
    assert_eq!(io.take_reads_for_session(a.id(), 1, &mut reads), 1);
    assert_eq!(turn.as_slice(), &[(obj, 0)]);
    assert_eq!(io.take_reads_for_session(b.id(), 1, &mut reads), 1);
    assert_eq!(reads[1].read, target(32).read);
    for read in reads {
        io.complete(read.id, Err(Arc::new(vortex_err!("finished"))));
    }
    assert!(!io.has_pending_io());
}
