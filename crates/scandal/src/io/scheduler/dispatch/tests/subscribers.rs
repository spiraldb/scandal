use std::sync::Arc;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;

use super::pressure::target;
use crate::budget::SegmentBudget;
use crate::io::scheduler::IoScheduler;
use crate::io::scheduler::tests::Host;
use crate::io::types::{ByteRead, IoIntent, IoLimits, Priority, ReadTarget};
use crate::io::{MemoryPlacement, ReadBatch};

#[test]
fn only_live_subscribers_can_seed_and_borrow_credit() {
    for intent in [
        IoIntent::Announce,
        IoIntent::Prefetch,
        IoIntent::Fetch(Priority::Demand),
    ] {
        let sched = Arc::new(IoScheduler::new(IoLimits::new(4, 2), None));
        let key = target(&sched, "shared", 4);
        let base = sched.scope();
        let mut reader = base.session();
        let _ = reader.submit(key, intent);
        base.flush(&mut reader);
        let optional = base.speculative_child();
        let mut speculative = optional.session();
        let _ = speculative.submit(key, IoIntent::Fetch(Priority::Demand));
        optional.flush(&mut speculative);
        let leader = sched.scope();
        let mut pioneer = leader.session();
        let _ = pioneer.submit(key, IoIntent::Fetch(Priority::Pioneer));
        leader.flush(&mut pioneer);
        leader.clear();
        optional.clear();

        let mut reads = Vec::new();
        match intent.seed_priority() {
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
    let _primary =
        ReadBatch::subscribe_at(&mut primary, seed, MemoryPlacement::Host, Priority::Pioneer);
    scope.flush(&mut primary);

    let _required = ReadBatch::subscribe_at(
        &mut required,
        neighbor,
        MemoryPlacement::Host,
        Priority::Demand,
    );
    sibling.flush(&mut required);
    let _ = optional.submit(neighbor, IoIntent::Fetch(Priority::Demand));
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
            Priority::Pioneer,
        ));
        scope.flush(&mut primary);
        let _ = optional.submit(neighbor, IoIntent::Fetch(Priority::Demand));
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
