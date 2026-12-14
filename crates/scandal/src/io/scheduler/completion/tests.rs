//! Force reentry exactly between snapshot and publication.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};

use parking_lot::Mutex;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use crate::budget::SegmentBudget;
use crate::io::object::ObjectSpec;
use crate::io::read_batch::{ReadBatchBuilder, ReadBatchStep};
use crate::io::scheduler::tests::Host;
use crate::io::scheduler::{IoScheduler, ObjectShard};
use crate::io::types::{
    ByteRead, FetchPriority, IoIntent, IoLimits, PhysicalReadResult, ReadTarget,
};

#[test]
fn unregister_retires_the_last_subscriber_after_physical_removal() {
    let io = Arc::new(IoScheduler::default());
    let object = io.register(ObjectSpec::nvme("removed", Some(8)));
    let scope = io.scope();
    let mut session = scope.session();
    let _ = session.submit(
        ReadTarget::new(object, ByteRead::range(0, 8)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    scope.flush(&mut session);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    // Completion owns the transport outside the stripe. Retirement can
    // still own the subscriber after that transport has been refunded.
    let shard = io.shard(object).expect("registered");
    let group = shard
        .sub_shards
        .iter()
        .find_map(|stripe| {
            stripe
                .stripe_demand
                .lock()
                .in_flight
                .drain()
                .next()
                .map(|(_, group)| group)
        })
        .expect("issued group");
    drop(group.reservation.acknowledge(&io, Some(&shard)));
    assert_eq!(io.in_flight_reads(), 0);
    let parked = io.driver_waiter();
    assert!(io.needs_driver());
    assert!(io.unregister(object));
    assert!(!io.needs_driver());
    assert!(parked.has_advanced());
    let mut done = Vec::new();
    assert_eq!(session.poll_completions(&mut done), 1);
    assert!(done[0].result.is_err());
}

#[test]
fn cache_grant_rechecks_registration_and_new_waiters() {
    for unregister in [false, true] {
        let host = Arc::new(Host::default());
        // The 64-byte slab exceeds the cache item limit. A detached
        // 8-byte member creates a real second allocation and callback.
        let budget = SegmentBudget::new(100).with_accountant(Arc::clone(&host) as _);
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let object = scheduler.register(ObjectSpec::nvme("grant", Some(64)));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let target = ReadTarget::new(object, ByteRead::range(0, 8));
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch_retained(target, true);
        builder.add_fetch(ReadTarget::new(object, ByteRead::range(8, 56)));
        let original = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);

        let next = Arc::new(scheduler.scope());
        let late = Arc::new(Mutex::new(next.session()));
        let sched = Arc::clone(&scheduler);
        let joined = Arc::clone(&late);
        let next_scope = Arc::clone(&next);
        *host.on_grant.lock() = Some(Box::new(move || {
            let shard = sched.shard(object).unwrap_or_else(|| unreachable!());
            for sub in &shard.sub_shards {
                assert!(sub.stripe_demand.try_lock().is_some());
            }
            if unregister {
                assert!(sched.unregister(object));
            } else {
                scope.clear();
                let mut other = joined.lock();
                let _ = other.submit(target, IoIntent::Fetch(FetchPriority::Normal));
                next_scope.flush(&mut other);
            }
        }));
        let bytes = BufferHandle::new_host(ByteBuffer::full(7, 64));
        scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
        assert!(host.on_grant.lock().is_none());
        assert!(matches!(original.poll(), ReadBatchStep::Ready(Err(_))));
        assert_eq!(budget.total_bytes(), 0);
        let mut replacements = Vec::new();
        assert_eq!(
            scheduler.take_reads(1, &mut replacements),
            usize::from(!unregister)
        );
        assert_eq!(scheduler.resource_snapshot().reclaimable_host_bytes, 0);
        assert!(scheduler.retained_stripes.is_empty());
        if !unregister {
            assert_eq!(replacements[0].read, target.read);
            scheduler.complete(
                replacements[0].id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(7, 8)),
                    None,
                )),
            );
            assert_eq!(budget.resident_bytes(), 8);
            assert_eq!(host.charged.load(Ordering::Relaxed), 8);
            let mut done = Vec::new();
            assert_eq!(late.lock().poll_completions(&mut done), 1);
            assert!(done[0].result.is_ok());
        }
        assert_eq!(budget.total_bytes(), 0);
        assert_eq!(host.charged.load(Ordering::Relaxed), 0);
    }
}

struct CheckUnlocked {
    shard: Arc<ObjectShard>,
    wakes: AtomicUsize,
}

impl Wake for CheckUnlocked {
    fn wake(self: Arc<Self>) {
        for sub in &self.shard.sub_shards {
            assert!(sub.stripe_demand.try_lock().is_some());
        }
        self.wakes.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn full_cache_preserves_live_slabs_and_supersession_wakes_outside_lock() {
    for capacity in [128, 1024] {
        let budget = SegmentBudget::new(capacity).with_host_io_reservation(false);
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let object = scheduler.register(ObjectSpec::object_storage("waves", Some(192)));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let wake = Arc::new(CheckUnlocked {
            shard: scheduler.shard(object).unwrap_or_else(|| unreachable!()),
            wakes: AtomicUsize::new(0),
        });
        for offset in [0, 64, 128] {
            let mut builder = ReadBatchBuilder::with_capacity(2);
            builder.add_fetch_retained(ReadTarget::new(object, ByteRead::range(offset, 32)), true);
            builder.add_fetch(ReadTarget::new(object, ByteRead::range(offset + 56, 8)));
            let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
            let mut reads = Vec::new();
            assert_eq!(scheduler.take_reads(2, &mut reads), 1);
            let waiter = budget.waiter();
            let _subscription = (offset == 128).then(|| {
                waiter
                    .register_scoped(Waker::from(Arc::clone(&wake)))
                    .expect("park")
            });
            let bytes = BufferHandle::new_host(ByteBuffer::full(9, 64));
            scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
            assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
            assert_eq!(budget.resident_bytes(), if offset == 0 { 64 } else { 128 });
        }
        // A full cache declines the optional third wave. With spare capacity,
        // the newest wave supersedes the first and releases it after unlock.
        let full = capacity == 128;
        assert_eq!(wake.wakes.load(Ordering::Relaxed), usize::from(!full));
        let offset = if full { 0 } else { 128 };
        let target = ReadTarget::new(object, ByteRead::range(offset + 40, 8));
        let _ = session.submit(target, IoIntent::Fetch(FetchPriority::Normal));
        scope.flush(&mut session);
        assert_eq!(session.poll_completions(&mut Vec::new()), 1);
        assert_eq!(scheduler.take_reads(1, &mut Vec::new()), 0);
        drop(scope);
        assert_eq!(budget.resident_bytes(), 0);
    }
}

#[test]
fn sparse_retained_delivery_outlives_the_slab_without_pinning_it() {
    // Exercise a whole slab, a detached member grant, and no cache grant.
    for (capacity, size, cached) in [(1024, 8, 64), (96, 8, 8), (96, 16, 16), (8, 8, 0)] {
        let budget = SegmentBudget::new(capacity).with_host_io_reservation(false);
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let object = scheduler.register(ObjectSpec::object_storage("sparse", Some(64)));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let shared = ReadTarget::new(object, ByteRead::range(64 - u64::from(size), size));
        let mut builder = ReadBatchBuilder::with_capacity(2);
        builder.add_fetch(ReadTarget::new(object, ByteRead::range(0, 48)));
        builder.add_fetch_retained(shared, true);
        let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(2, &mut reads), 1);
        assert_eq!(reads[0].read.len(), 64);
        let parent = ByteBuffer::full(5, 64);
        let start = parent.as_ptr().addr();
        let bytes = BufferHandle::new_host(parent);
        scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
        let ReadBatchStep::Ready(Ok(mut buffers)) = batch.poll() else {
            unreachable!("expected both members");
        };
        assert_eq!(buffers[0].as_host().as_ptr().addr(), start);
        let retained = buffers.swap_remove(1);
        drop(buffers);
        assert_eq!(budget.resident_bytes(), cached);
        assert_eq!(scheduler.resource_snapshot().reclaimable_host_bytes, cached);

        if cached != 0 {
            let _ = session.submit(shared, IoIntent::Fetch(FetchPriority::Normal));
            scope.flush(&mut session);
            let mut done = Vec::new();
            assert_eq!(session.poll_completions(&mut done), 1);
            let Ok(hit) = &done[0].result else {
                unreachable!("expected cache hit");
            };
            if cached == size as usize {
                // The cache and waiter share one detached allocation.
                assert_eq!(hit.as_host().as_ptr(), retained.as_host().as_ptr());
            }
            assert_eq!(scheduler.take_reads(1, &mut Vec::new()), 0);
        }
        drop(scope);
        assert_eq!(budget.resident_bytes(), 0);
        assert_eq!(scheduler.resource_snapshot().reclaimable_host_bytes, 0);
        assert!(scheduler.retained_stripes.is_empty());
        assert!(!(start..start + 64).contains(&retained.as_host().as_ptr().addr()));
        assert_eq!(retained.as_host().as_slice(), vec![5; size as usize]);
    }
}

#[test]
fn shared_segments_without_a_host_budget_stay_bounded_and_leave_delivered_bytes_live() {
    for budget in [None, Some(SegmentBudget::new(usize::MAX))] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), budget));
        let object = scheduler.register(ObjectSpec::nvme("long-scan", None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut first = None;
        // Use the same subshard on successive passes through the object.
        let len = 1 << 20;
        for wave in 0..10_u64 {
            let target = ReadTarget::new(object, ByteRead::range(wave << 28, len));
            let mut builder = ReadBatchBuilder::with_capacity(1);
            builder.add_fetch_retained(target, true);
            let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
            let mut reads = Vec::new();
            assert_eq!(scheduler.take_reads(1, &mut reads), 1);
            let bytes = BufferHandle::new_host(ByteBuffer::full(wave as u8, len as usize));
            scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
            assert!(batch.is_ready());
            if wave == 0 {
                first = Some(batch);
            }
            let retained = scheduler.resource_snapshot().reclaimable_host_bytes;
            // One stripe of exact transfers plus the two most recent waves.
            assert!(retained <= 6 * len as usize);
        }
        // A large segment still has a rotating slot even when exact
        // retention cannot admit it. Its immediate sibling must hit.
        let large = ReadTarget::new(object, ByteRead::range(10 << 28, 5 * len));
        for wave in 0..2 {
            let mut builder = ReadBatchBuilder::with_capacity(1);
            builder.add_fetch_retained(large, true);
            let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
            let mut reads = Vec::new();
            assert_eq!(scheduler.take_reads(1, &mut reads), usize::from(wave == 0));
            if let Some(read) = reads.first() {
                let bytes = BufferHandle::new_host(ByteBuffer::full(5, 5 * len as usize));
                scheduler.complete(read.id, Ok(PhysicalReadResult::new(bytes, None)));
            }
            assert!(batch.is_ready());
        }
        drop(scope);
        assert_eq!(scheduler.resource_snapshot().reclaimable_host_bytes, 0);
        let ReadBatchStep::Ready(Ok(bytes)) = first.expect("first delivery").poll() else {
            panic!("eviction lost an acknowledged read")
        };
        assert_eq!(bytes[0].len(), len as usize);
        assert!(bytes[0].as_host().as_slice().iter().all(|&b| b == 0));
    }
}
