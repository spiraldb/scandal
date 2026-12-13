use crate::io::scheduler::tests::Host;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use crate::budget::SegmentBudget;
use crate::io::object::ObjectSpec;
use crate::io::read_batch::{ReadBatchBuilder, ReadBatchStep};
use crate::io::scheduler::IoScheduler;
use crate::io::types::{
    ByteRead, DeviceId, IoIntent, IoLimits, MemoryPlacement, Priority, ReadResult, ReadTarget,
};

fn scheduler() -> (Arc<IoScheduler>, SegmentBudget) {
    let budget = SegmentBudget::new(100).with_host_io_reservation(true);
    let sched = IoScheduler::new(IoLimits::unlimited(), Some(budget.clone()));
    (Arc::new(sched), budget)
}

pub(super) fn target(sched: &IoScheduler, name: &'static str, len: u32) -> ReadTarget {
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
fn a_late_driver_can_take_the_blocked_stripe_during_a_sibling_grant() {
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
        let mut other = Vec::new();
        assert_eq!(callback.take_reads(1, &mut other), 1);
        *observer.lock() = other.pop();
    }));
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    let concurrent = driver.lock().take().expect("concurrent driver");
    assert_eq!(concurrent.priority, Priority::Pioneer);
    assert_eq!(reads[0].priority, Priority::Demand);
    assert_eq!(sched.take_reads(1, &mut reads), 0);
    assert_eq!(budget.in_use_bytes(), 70);
    for id in [concurrent.id, reads[0].id] {
        sched.complete(
            id,
            Err(Arc::new(vortex_error::vortex_err!("injected cancellation"))),
        );
    }
    assert_eq!(budget.total_bytes(), 0);
}

#[test]
fn optional_metadata_rejection_settles_inbox_and_direct_builder() {
    for (window, pressure_before_flush) in [(16, false), (0, true), (0, false)] {
        let budget = SegmentBudget::new(100).with_host_io_reservation(true);
        let sched = Arc::new(IoScheduler::new(
            IoLimits::new(window, 1),
            Some(budget.clone()),
        ));
        let scope = sched.scope().speculative_child().child();
        let mut session = scope.session();
        let metadata = target(&sched, "metadata", 32);
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(metadata);
        let batch = builder.submit_into(&mut session, Priority::Pioneer);
        let request = session.submit(metadata, IoIntent::Fetch(Priority::Demand));
        let claim = || budget.try_force_acquire(50).expect("concurrent use");
        let _early = pressure_before_flush.then(claim);
        let waiter = scope.inbox_waiter(&mut session);
        let _late = (!pressure_before_flush && window == 0).then(claim);
        assert_eq!(sched.take_reads(1, &mut Vec::new()), 0);
        assert!(waiter.has_advanced());
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        let mut done = Vec::new();
        assert_eq!(session.poll_completions(&mut done), 1);
        assert_eq!(done[0].request_id, request);
        assert!(done[0].result.is_err());
        assert_eq!(sched.admission().queued_reads, 0);
        scope.clear();
        assert_eq!(session.poll_completions(&mut done), 0);
    }
}

#[test]
fn shared_metadata_borrows_progress_only_while_required() {
    for withdraw in [false, true] {
        let (sched, budget) = scheduler();
        let scope = sched.scope().speculative_child().child();
        let mut optional = scope.session();
        let metadata = target(&sched, "shared", 32);
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(metadata);
        let batch = scope.submit_batch(&mut optional, builder, Priority::Pioneer);

        let _busy = budget.try_force_acquire(50).expect("concurrent use");
        let sibling = sched.scope();
        let mut payload = sibling.session();
        // Ordinary payload lookahead still has a required completion.
        let _ = payload.submit(metadata, IoIntent::Fetch(Priority::Prefetch));
        sibling.flush(&mut payload);
        let mut reads = Vec::new();
        if withdraw {
            sibling.clear();
            assert_eq!(sched.take_reads(1, &mut reads), 0);
            assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        } else {
            assert_eq!(sched.take_reads(1, &mut reads), 1);
            assert_eq!(reads[0].priority, Priority::Demand);
            let bytes = BufferHandle::new_host(ByteBuffer::full(0, 32));
            sched.complete(reads[0].id, Ok(ReadResult::new(bytes, None)));
            assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
            let mut done = Vec::new();
            assert_eq!(payload.poll_completions(&mut done), 1);
            assert!(done[0].result.is_ok());
        }
    }
}

#[test]
fn optional_metadata_joins_in_flight_without_another_grant() {
    let (sched, budget) = scheduler();
    let scope = sched.scope().speculative_child().child();
    let mut session = scope.session();
    let metadata = target(&sched, "in-flight", 48);
    let mut builder = ReadBatchBuilder::with_capacity(1);
    builder.add_fetch(metadata);
    let batch = scope.submit_batch(&mut session, builder, Priority::Pioneer);
    let mut reads = Vec::new();
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    assert_eq!(reads[0].priority, Priority::Prefetch);
    assert_eq!(budget.in_use_bytes(), 48);
    let _ = session.submit(metadata, IoIntent::Fetch(Priority::Demand));
    scope.flush(&mut session);
    assert_eq!(session.poll_completions(&mut Vec::new()), 0);
    let bytes = BufferHandle::new_host(ByteBuffer::full(0, 48));
    sched.complete(reads[0].id, Ok(ReadResult::new(bytes, None)));
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
    let mut done = Vec::new();
    assert_eq!(session.poll_completions(&mut done), 1);
    assert!(done[0].result.is_ok());
    assert_eq!(sched.take_reads(1, &mut reads), 0);
}

#[test]
fn optional_neighbor_cannot_borrow_pioneer_credit() {
    for (cap, width) in [(4, 4), (0, 40)] {
        let budget = SegmentBudget::new(100).with_host_io_reservation(true);
        let sched = Arc::new(IoScheduler::new(
            IoLimits::new(cap, 2),
            Some(budget.clone()),
        ));
        let object = sched.register(ObjectSpec::nvme("shared-file", None));
        let scope = sched.scope();
        let speculative = scope.speculative_child();
        let mut primary = scope.session();
        let mut optional = speculative.session();
        let key = ByteRead::range(0, width);
        let _ = primary.submit(
            ReadTarget::new(object, key),
            IoIntent::Fetch(Priority::Pioneer),
        );
        let _ = optional.submit(
            ReadTarget::new(object, ByteRead::range(u64::from(width), width)),
            IoIntent::Fetch(Priority::Pioneer),
        );
        scope.flush(&mut primary);
        speculative.flush(&mut optional);
        let mut reads = Vec::new();
        assert_eq!(sched.take_reads(1, &mut reads), 1);
        assert_eq!(reads[0].read, key);
        assert_eq!(budget.in_use_bytes(), width as usize);
        speculative.clear();
        let bytes = BufferHandle::new_host(ByteBuffer::full(0, width as usize));
        sched.complete(reads[0].id, Ok(ReadResult::new(bytes, None)));
        let mut done = Vec::new();
        assert_eq!(primary.poll_completions(&mut done), 1);
        assert!(done[0].result.is_ok());
    }
}
