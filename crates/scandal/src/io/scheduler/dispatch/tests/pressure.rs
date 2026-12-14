use crate::io::scheduler::tests::Host;
use parking_lot::Mutex;
use std::sync::Arc;

use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use crate::budget::SegmentBudget;
use crate::io::object::ObjectSpec;
use crate::io::read_batch::{ReadBatchBuilder, ReadBatchStep};
use crate::io::scheduler::IoScheduler;
use crate::io::types::{
    ByteRead, DeviceId, DispatchPriority, FetchPriority, IoIntent, IoLimits, MemoryPlacement,
    PhysicalReadResult, ReadHint, ReadTarget,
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
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let pioneer = target(&sched, "large", 60);
    let demand = target(&sched, "small", 10);
    let _ = session.submit(pioneer, IoIntent::Fetch(FetchPriority::Pioneer));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(2, &mut reads), 0);

    let _ = session.submit(demand, IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].object, demand.object);
    assert_eq!(budget.active_bytes(), 60);

    drop(active);
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    assert_eq!(reads[1].object, pioneer.object);
    assert_eq!(budget.active_bytes(), 70);
}

#[test]
fn queued_prefetch_can_upgrade_past_the_speculative_ceiling() {
    let (sched, budget) = scheduler();
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let a = target(&sched, "a", 48);
    let b = target(&sched, "b", 48);
    let _ = session.submit(a, IoIntent::Hint(ReadHint::Prefetch));
    let _ = session.submit(b, IoIntent::Hint(ReadHint::Prefetch));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].priority, DispatchPriority::Speculative);
    assert_eq!(budget.active_bytes(), 48);
    // A declined hint remains available for coalescing or promotion.
    assert_eq!(sched.resource_snapshot().queued_logical_reads, 0);

    let pending = if reads[0].object == a.object { b } else { a };
    let _ = session.submit(pending, IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    assert_eq!(reads[1].object, pending.object);
    assert_eq!(reads[1].priority, DispatchPriority::Demand);
    assert_eq!(budget.active_bytes(), 96);
}

#[test]
fn demand_reclaims_another_objects_cache_before_using_progress_credit() {
    let (sched, budget) = scheduler();
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let _ = session.submit(
        target(&sched, "cached", 50),
        IoIntent::Hint(ReadHint::Prefetch),
    );
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    let bytes = BufferHandle::new_host(ByteBuffer::full(0, 50));
    sched.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
    assert_eq!(budget.resident_bytes(), 50);

    let demand = target(&sched, "demand", 80);
    let _ = session.submit(demand, IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    assert_eq!(reads[1].object, demand.object);
    assert_eq!(budget.resident_bytes(), 0);
    assert_eq!(budget.active_bytes(), 80);
}

#[test]
fn independent_placements_make_progress_concurrently() {
    let (sched, budget) = scheduler();
    let device = DeviceId(7);
    budget.set_device_limit(device, 100);
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let fetch = IoIntent::Fetch(FetchPriority::Normal);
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
    assert_eq!(budget.active_bytes(), 30);
    assert_eq!(budget.device_active_bytes(device), 110);
    for read in reads {
        sched.complete(
            read.id,
            Err(Arc::new(vortex_error::vortex_err!("cancelled"))),
        );
    }
    assert_eq!(budget.active_bytes(), 0);
    assert_eq!(budget.device_active_bytes(device), 0);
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
            IoIntent::Fetch(FetchPriority::Normal),
            MemoryPlacement::Device(device),
        );
    }
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    budget.set_device_limit(device, 60);
    assert_eq!(budget.device_active_bytes(device), 60);
    assert_eq!(sched.take_reads(1, &mut reads), 0);
    let cancel = |id| sched.complete(id, Err(Arc::new(vortex_error::vortex_err!("cancelled"))));
    cancel(reads[0].id);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    cancel(reads[1].id);
    assert_eq!(budget.device_active_bytes(device), 0);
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
        IoIntent::Fetch(FetchPriority::Pioneer),
    );
    let _ = session.submit(
        target(&sched, "smaller", 10),
        IoIntent::Fetch(FetchPriority::Normal),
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
    assert_eq!(concurrent.priority, DispatchPriority::Pioneer);
    assert_eq!(reads[0].priority, DispatchPriority::Demand);
    assert_eq!(sched.take_reads(1, &mut reads), 0);
    assert_eq!(budget.active_bytes(), 70);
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
        let batch = builder.submit_into(&mut session, FetchPriority::Pioneer);
        let request = session.submit(metadata, IoIntent::Fetch(FetchPriority::Normal));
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
        assert_eq!(sched.resource_snapshot().queued_logical_reads, 0);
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
        let batch = scope.submit_batch(&mut optional, builder, FetchPriority::Pioneer);

        let _busy = budget.try_force_acquire(50).expect("concurrent use");
        let sibling = sched.scope();
        let mut payload = sibling.session();
        // Legacy fetches with prefetch priority counted as normal demand.
        // They must still fund a shared read above the speculative ceiling.
        let _ = payload.submit(metadata, IoIntent::Fetch(FetchPriority::Normal));
        sibling.flush(&mut payload);
        let mut reads = Vec::new();
        if withdraw {
            sibling.clear();
            assert_eq!(sched.take_reads(1, &mut reads), 0);
            assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        } else {
            assert_eq!(sched.take_reads(1, &mut reads), 1);
            assert_eq!(reads[0].priority, DispatchPriority::Demand);
            let bytes = BufferHandle::new_host(ByteBuffer::full(0, 32));
            sched.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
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
    let batch = scope.submit_batch(&mut session, builder, FetchPriority::Pioneer);
    let mut reads = Vec::new();
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    assert_eq!(reads[0].priority, DispatchPriority::Speculative);
    assert_eq!(budget.active_bytes(), 48);
    let _ = session.submit(metadata, IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut session);
    assert_eq!(session.poll_completions(&mut Vec::new()), 0);
    let bytes = BufferHandle::new_host(ByteBuffer::full(0, 48));
    sched.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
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
            IoIntent::Fetch(FetchPriority::Pioneer),
        );
        let _ = optional.submit(
            ReadTarget::new(object, ByteRead::range(u64::from(width), width)),
            IoIntent::Fetch(FetchPriority::Pioneer),
        );
        scope.flush(&mut primary);
        speculative.flush(&mut optional);
        let mut reads = Vec::new();
        assert_eq!(sched.take_reads(1, &mut reads), 1);
        assert_eq!(reads[0].read, key);
        assert_eq!(budget.active_bytes(), width as usize);
        speculative.clear();
        let bytes = BufferHandle::new_host(ByteBuffer::full(0, width as usize));
        sched.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
        let mut done = Vec::new();
        assert_eq!(primary.poll_completions(&mut done), 1);
        assert!(done[0].result.is_ok());
    }
}
