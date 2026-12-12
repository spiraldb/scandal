use crate::io::scheduler::tests::Host;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use crate::budget::SegmentBudget;
use crate::io::object::ObjectSpec;
use crate::io::scheduler::IoScheduler;
use crate::io::types::{
    ByteRead, DeviceId, IoIntent, IoLimits, MemoryPlacement, Priority, ReadResult, ReadTarget,
};

fn scheduler() -> (Arc<IoScheduler>, SegmentBudget) {
    let budget = SegmentBudget::new(100).with_host_io_reservation(true);
    let sched = IoScheduler::new(IoLimits::unlimited(), Some(budget.clone()));
    (Arc::new(sched), budget)
}

fn target(sched: &IoScheduler, name: &'static str, len: u32) -> ReadTarget {
    let object = sched.register(ObjectSpec::nvme(name, None));
    ReadTarget::new(object, ByteRead::range(0, len))
}

#[test]
fn blocked_pioneer_yields_to_smaller_demand_on_another_object() {
    let (sched, budget) = scheduler();
    let active = budget.try_force_acquire(50).expect("initial claim");
    let evictions = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&evictions);
    budget.set_aux_evictor(Arc::new(move |_| {
        calls.fetch_add(1, Ordering::Relaxed);
        0
    }));
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let pioneer = target(&sched, "large", 60);
    let demand = target(&sched, "small", 10);
    let _ = session.submit(pioneer, IoIntent::Fetch(Priority::Pioneer));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(2, &mut reads), 0);

    let _ = session.submit(demand, IoIntent::Fetch(Priority::Demand));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].object, demand.object);
    assert_eq!(budget.in_use_bytes(), 60);

    drop(active);
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    assert_eq!(reads[1].object, pioneer.object);
    assert_eq!(budget.in_use_bytes(), 70);
    assert_eq!(evictions.load(Ordering::Relaxed), 0);
}

#[test]
fn queued_prefetch_can_upgrade_past_the_speculative_ceiling() {
    let (sched, budget) = scheduler();
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let a = target(&sched, "a", 48);
    let b = target(&sched, "b", 48);
    let _ = session.submit(a, IoIntent::Prefetch);
    let _ = session.submit(b, IoIntent::Prefetch);
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].priority, Priority::Prefetch);
    assert_eq!(budget.in_use_bytes(), 48);
    // A declined hint remains available for coalescing or promotion.
    assert_eq!(sched.admission().queued_reads, 0);

    let pending = if reads[0].object == a.object { b } else { a };
    let _ = session.submit(pending, IoIntent::Fetch(Priority::Demand));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    assert_eq!(reads[1].object, pending.object);
    assert_eq!(reads[1].priority, Priority::Demand);
    assert_eq!(budget.in_use_bytes(), 96);
}

#[test]
fn demand_reclaims_another_objects_cache_before_using_progress_credit() {
    let (sched, budget) = scheduler();
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let _ = session.submit(target(&sched, "cached", 50), IoIntent::Prefetch);
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    let bytes = BufferHandle::new_host(ByteBuffer::full(0, 50));
    sched.complete(reads[0].id, Ok(ReadResult::new(bytes, None)));
    assert_eq!(budget.cached_bytes(), 50);

    let demand = target(&sched, "demand", 80);
    let _ = session.submit(demand, IoIntent::Fetch(Priority::Demand));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    assert_eq!(reads[1].object, demand.object);
    assert_eq!(budget.cached_bytes(), 0);
    assert_eq!(budget.in_use_bytes(), 80);
}

#[test]
fn independent_placements_make_progress_concurrently() {
    let (sched, budget) = scheduler();
    let device = DeviceId(7);
    budget.set_device_limit(device, 100);
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let fetch = IoIntent::Fetch(Priority::Demand);
    let _ = session.submit(target(&sched, "host", 30), fetch);
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    let _ = session.submit_placed(
        target(&sched, "gpu", 110),
        fetch,
        MemoryPlacement::Device(device),
    );
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    assert_eq!(budget.in_use_bytes(), 30);
    assert_eq!(budget.device_in_use_bytes(device), 110);
    for read in reads {
        sched.complete(
            read.id,
            Err(Arc::new(vortex_error::vortex_err!("cancelled"))),
        );
    }
    assert_eq!(budget.in_use_bytes(), 0);
    assert_eq!(budget.device_in_use_bytes(device), 0);
}

#[test]
fn first_device_limit_includes_an_unfinished_physical_read() {
    let (sched, budget) = scheduler();
    let device = DeviceId(7);
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    for name in ["first", "second"] {
        let _ = session.submit_placed(
            target(&sched, name, 60),
            IoIntent::Fetch(Priority::Demand),
            MemoryPlacement::Device(device),
        );
    }
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    budget.set_device_limit(device, 60);
    assert_eq!(budget.device_in_use_bytes(device), 60);
    assert_eq!(sched.take_reads(1, &mut reads), 0);
    let cancel = |id| sched.complete(id, Err(Arc::new(vortex_error::vortex_err!("cancelled"))));
    cancel(reads[0].id);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    cancel(reads[1].id);
    assert_eq!(budget.device_in_use_bytes(device), 0);
}

#[test]
fn release_while_a_blocked_stripe_is_parked_wakes_a_late_driver() {
    let host = Arc::new(Host::default());
    let budget = SegmentBudget::new(100).with_accountant(host.clone());
    let sched = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let active = budget.try_force_acquire(50).expect("initial grant");
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let _ = session.submit(
        target(&sched, "parked", 60),
        IoIntent::Fetch(Priority::Pioneer),
    );
    let _ = session.submit(
        target(&sched, "smaller", 10),
        IoIntent::Fetch(Priority::Demand),
    );
    scope.flush(&mut session);
    let driver = Arc::new(Mutex::new(None));
    let observer = Arc::clone(&driver);
    let callback = Arc::clone(&sched);
    *host.on_grant.lock() = Some(Box::new(move || {
        drop(active);
        assert_eq!(callback.take_reads(1, &mut Vec::new()), 0);
        *observer.lock() = Some(callback.driver_waiter());
    }));
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    assert!(driver.lock().as_ref().is_some_and(|w| w.has_advanced()));
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    assert_eq!(budget.in_use_bytes(), 70);
}
