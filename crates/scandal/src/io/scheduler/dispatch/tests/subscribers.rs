use std::sync::Arc;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;
use vortex_error::vortex_err;

use super::pressure::target;
use crate::budget::SegmentBudget;
use crate::io::scheduler::IoScheduler;
use crate::io::scheduler::tests::Host;
use crate::io::types::{ByteRead, FetchPriority, IoIntent, IoLimits, ReadHint, ReadTarget};
use crate::io::{DispatchPriority, MemoryPlacement, ObjectSpec, ReadBatch, ReadBatchStep};

#[test]
fn only_live_subscribers_can_seed_and_borrow_credit() {
    for (intent, expected) in [
        (IoIntent::Hint(ReadHint::Announce), None),
        (
            IoIntent::Hint(ReadHint::Prefetch),
            Some(DispatchPriority::Speculative),
        ),
        (
            IoIntent::Fetch(FetchPriority::Normal),
            Some(DispatchPriority::Demand),
        ),
    ] {
        let sched = Arc::new(IoScheduler::new(IoLimits::new(4, 2), None));
        let key = target(&sched, "shared", 4);
        let base = sched.scope();
        let mut reader = base.session();
        let _ = reader.submit(key, intent);
        base.flush(&mut reader);
        let optional = base.speculative_child();
        let mut speculative = optional.session();
        let _ = speculative.submit(key, IoIntent::Fetch(FetchPriority::Normal));
        optional.flush(&mut speculative);
        let leader = sched.scope();
        let mut pioneer = leader.session();
        let _ = pioneer.submit(key, IoIntent::Fetch(FetchPriority::Pioneer));
        leader.flush(&mut pioneer);
        leader.clear();
        optional.clear();

        let mut reads = Vec::new();
        match expected {
            Some(priority) => {
                assert_eq!(sched.take_reads(1, &mut reads), 1);
                assert_eq!(reads[0].priority, priority);
            }
            None => assert_eq!(sched.take_reads(1, &mut reads), 0),
        }
    }
}

#[test]
fn neighbor_losing_its_required_subscriber_invalidates_the_grant() {
    let host = Arc::new(Host::default());
    let budget = SegmentBudget::new(100).with_accountant(host.clone());
    let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let seed = target(&sched, "shared", 40);
    let neighbor = ReadTarget::new(seed.object, ByteRead::range(40, 40));
    let scope = sched.scope();
    let sibling = Arc::new(sched.scope());
    let speculative = scope.speculative_child();
    let mut primary = scope.session();
    let mut required = sibling.session();
    let mut optional = speculative.session();
    let _primary = ReadBatch::subscribe_at(
        &mut primary,
        seed,
        MemoryPlacement::Host,
        FetchPriority::Pioneer,
    );
    scope.flush(&mut primary);

    let _required = ReadBatch::subscribe_at(
        &mut required,
        neighbor,
        MemoryPlacement::Host,
        FetchPriority::Normal,
    );
    sibling.flush(&mut required);
    let _ = optional.submit(neighbor, IoIntent::Fetch(FetchPriority::Normal));
    speculative.flush(&mut optional);

    // The neighbor still wants the same bytes, but the 80-byte grant now
    // exceeds the speculative ceiling of 75. Reprice before committing.
    let observer = Arc::clone(&host);
    let sibling = Arc::clone(&sibling);
    *host.on_grant.lock() = Some(Box::new(move || {
        assert_eq!(observer.charged.load(Ordering::Relaxed), 80);
        sibling.clear();
    }));
    let mut reads = Vec::new();
    assert_eq!(sched.take_reads(1, &mut reads), 0);
    assert_eq!(host.charged.load(Ordering::Relaxed), 0);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    assert_eq!(reads[0].read, seed.read);
    assert_eq!(host.charged.load(Ordering::Relaxed), 40);
}

#[test]
fn racing_pioneers_cannot_both_reserve_their_optional_neighbors() {
    let host = Arc::new(Host::default());
    let budget = SegmentBudget::new(100).with_accountant(host.clone());
    let sched = Arc::new(IoScheduler::new(IoLimits::new(8, 2), Some(budget)));
    let scope = sched.scope();
    let speculative = scope.speculative_child();
    let mut primary = scope.session();
    let mut optional = speculative.session();
    let mut waves = Vec::new();
    for name in ["first", "second"] {
        let seed = target(&sched, name, 4);
        let neighbor = ReadTarget::new(seed.object, ByteRead::range(4, 4));
        waves.push(ReadBatch::subscribe_at(
            &mut primary,
            seed,
            MemoryPlacement::Host,
            FetchPriority::Pioneer,
        ));
        scope.flush(&mut primary);
        let _ = optional.submit(neighbor, IoIntent::Fetch(FetchPriority::Normal));
    }
    speculative.flush(&mut optional);

    // Both offers see an idle window. Commit the second while the first
    // driver is outside its shard lock obtaining the enlarged grant.
    let winner = Arc::new(Mutex::new(Vec::new()));
    let output = Arc::clone(&winner);
    let driver = Arc::clone(&sched);
    let (tx, rx) = std::sync::mpsc::channel();
    *host.on_grant.lock() = Some(Box::new(move || {
        assert_eq!(driver.take_reads(1, &mut output.lock()), 1);
        tx.send(driver.driver_waiter()).unwrap();
    }));
    let mut reads = Vec::new();
    assert_eq!(sched.take_reads(1, &mut reads), 0);
    assert!(
        rx.try_recv().unwrap().has_advanced(),
        "rollback restored a runnable seed"
    );
    let first = winner.lock().pop().expect("nested dispatch");
    assert_eq!(first.read, ByteRead::range(0, 8));
    assert_eq!(sched.in_flight_bytes(), 8);
    assert_eq!(host.charged.load(Ordering::Relaxed), 8);

    // Only the indispensable seed may bypass the now-full window.
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    assert_ne!(reads[0].object, first.object);
    assert_eq!(reads[0].read, ByteRead::range(0, 4));
    assert_eq!(sched.in_flight_bytes(), 12);
}

#[test]
fn shared_failure_reaches_all_fetches_and_neither_hint() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let optional = scope.speculative_child();
    let joining = scope.subscribing_child();
    let page = target(&io, "shared-failure", 32);
    let mut required = scope.session();
    let mut early = optional.session();
    let mut late = joining.session();
    let mut reads = Vec::new();

    // A join-only miss is local to that caller. It cannot initiate I/O.
    let miss = late.submit(page, IoIntent::Fetch(FetchPriority::Pioneer));
    joining.flush(&mut late);
    assert_eq!(io.take_reads(1, &mut reads), 0);
    let mut refused = Vec::new();
    assert_eq!(late.poll_completions(&mut refused), 1);
    assert_eq!(refused[0].request_id, miss);
    assert!(refused[0].result.is_err());

    let wake = ReadBatch::subscribe(&mut early, page, MemoryPlacement::Host);
    let first = early.submit(page, IoIntent::Fetch(FetchPriority::Pioneer));
    optional.flush(&mut early);
    for hint in [ReadHint::Announce, ReadHint::Prefetch] {
        let _ = required.submit(page, IoIntent::Hint(hint));
    }
    let second = required.submit(page, IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut required);
    assert_eq!(io.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].priority, DispatchPriority::Demand);

    let third = late.submit(page, IoIntent::Fetch(FetchPriority::Pioneer));
    joining.flush(&mut late);
    let error = Arc::new(vortex_err!("transport failure"));
    io.complete(reads[0].id, Err(Arc::clone(&error)));
    for (session, id) in [
        (&mut early, first),
        (&mut required, second),
        (&mut late, third),
    ] {
        let mut responses = Vec::new();
        assert_eq!(session.poll_completions(&mut responses), 1);
        assert_eq!(responses[0].request_id, id);
        assert!(matches!(&responses[0].result, Err(err) if Arc::ptr_eq(err, &error)));
    }
    assert!(matches!(wake.poll(), ReadBatchStep::Ready(Err(err)) if Arc::ptr_eq(&err, &error)));
    assert_eq!(io.take_reads(1, &mut reads), 0);
}

#[test]
fn dispatch_keeps_fifo_across_both_sources_of_speculation() {
    let io = Arc::new(IoScheduler::default());
    let mut spec = ObjectSpec::nvme("order", Some(5));
    spec.coalesce = None;
    let object = io.register(spec);
    let page = |offset| ReadTarget::new(object, ByteRead::range(offset, 1));
    let scope = io.scope();
    let mut direct = scope.session();
    let optional = scope.speculative_child();
    let mut early = optional.session();

    let _ = direct.submit(page(0), IoIntent::Hint(ReadHint::Announce));
    let _ = direct.submit(page(1), IoIntent::Hint(ReadHint::Prefetch));
    scope.flush(&mut direct);
    let notification = ReadBatch::subscribe(&mut early, page(2), MemoryPlacement::Host);
    optional.flush(&mut early);
    let _ = direct.submit(page(3), IoIntent::Fetch(FetchPriority::Normal));
    let _ = direct.submit(page(4), IoIntent::Fetch(FetchPriority::Pioneer));
    scope.flush(&mut direct);

    let mut reads = Vec::new();
    for (offset, priority) in [
        (4, DispatchPriority::Pioneer),
        (3, DispatchPriority::Demand),
        (1, DispatchPriority::Speculative),
        (2, DispatchPriority::Speculative),
    ] {
        assert_eq!(io.take_reads(1, &mut reads), 1);
        let read = reads.pop().unwrap();
        assert_eq!((read.read, read.priority), (page(offset).read, priority));
        io.complete(read.id, Err(Arc::new(vortex_err!("failed page"))));
    }
    assert_eq!(io.take_reads(1, &mut reads), 0);
    assert!(matches!(notification.poll(), ReadBatchStep::Ready(Err(_))));
}
