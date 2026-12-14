//! A drain admits only continuously eligible stripe memberships.
use crate::budget::SegmentBudget;
use crate::io::scheduler::tests::Host;
use crate::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec,
    ReadBatchBuilder, ReadTarget,
};
use std::sync::Arc;
use std::sync::atomic::Ordering;

#[test]
fn pricing_cannot_spend_a_withdrawn_siblings_turn_on_its_replacement() {
    let host = Arc::new(Host::default());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(SegmentBudget::new(1024).with_accountant(host.clone())),
    ));
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::unique("replacement"),
        3,
        None,
        Some(256),
    ));
    let owner = Arc::new(io.scope());
    let scope = Arc::clone(&owner);
    let submit = move |offset| {
        let mut builder = ReadBatchBuilder::default();
        builder.add_fetch(ReadTarget::new(object, ByteRead::range(offset, 8)));
        scope.submit_batch(&mut scope.session(), builder, FetchPriority::Normal)
    };
    let first = submit(0);
    let second = submit(64);
    let (tx, rx) = std::sync::mpsc::channel();
    *host.on_grant.lock() = Some(Box::new(move || {
        drop(second);
        tx.send(submit(128)).unwrap();
    }));
    let mut reads = io.issue_reads(None, 2);
    assert_eq!(reads.len(), 1);
    let (read, ack) = reads.next().unwrap();
    assert_eq!(read.read, ByteRead::range(0, 8));
    let replacement = rx.try_recv().unwrap();
    let (next, next_ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(next.read, ByteRead::range(128, 8));
    drop((first, replacement, ack, next_ack));
    assert!(!io.needs_driver());
    assert_eq!(host.charged.load(Ordering::Relaxed), 0);
}

#[test]
fn memory_blocked_pioneer_does_not_wake_its_own_driver() {
    let budget = SegmentBudget::new(100).with_host_io_reservation(true);
    let active = budget.try_force_acquire(50).unwrap();
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let object = io.register(ObjectSpec::nvme("memory wait", Some(64)));
    let scope = io.scope();
    let mut session = scope.session();
    let _ = session.submit(
        ReadTarget::new(object, ByteRead::range(0, 60)),
        IoIntent::Fetch(FetchPriority::Pioneer),
    );
    scope.flush(&mut session);
    let memory = budget.waiter();
    for _ in 0..2 {
        let parked = io.driver_waiter();
        assert_eq!(io.issue_reads(None, 1).len(), 0);
        assert!(!parked.has_advanced());
        assert!(!memory.has_advanced());
    }
    drop(active);
    assert!(memory.has_advanced());
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read, ByteRead::range(0, 60));
    drop(ack);
    assert_eq!(budget.total_bytes(), 0);
}
