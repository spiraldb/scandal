//! Admission and speculative submits must agree with demand cache hits.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Wake, Waker};

use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};

use crate::budget::SegmentBudget;
use crate::io::object::ObjectSpec;
use crate::io::read_batch::{ReadBatchBuilder, ReadBatchStep};
use crate::io::scheduler::{IoScheduler, ObjectShard};
use crate::io::types::{
    ByteRead, DeviceId, FetchPriority, IoIntent, IoLimits, IoRequest, MemoryPlacement,
    PhysicalReadResult, ReadHint, ReadTarget,
};

struct BudgetWake {
    shard: Arc<ObjectShard>,
    woke: AtomicBool,
}

impl Wake for BudgetWake {
    fn wake(self: Arc<Self>) {
        // A synchronous callback must be able to reenter without deadlocking.
        for stripe in &self.shard.sub_shards {
            assert!(stripe.stripe_demand.try_lock().is_some());
        }
        self.woke.store(true, Ordering::Relaxed);
    }
}

#[test]
fn budget_wakes_after_unlocking_withdrawn_and_consumed_cache_entries() {
    enum Action {
        Clear,
        Release,
        Fetch,
        DropSlab,
    }
    for action in [
        Action::Clear,
        Action::Release,
        Action::Fetch,
        Action::DropSlab,
    ] {
        let budget = SegmentBudget::new(4096);
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let object = scheduler.register(ObjectSpec::object_storage("cache", Some(64)));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let target = ReadTarget::new(object, ByteRead::range(0, 8));
        let fetch = IoIntent::Fetch(FetchPriority::Normal);
        let len = if matches!(action, Action::DropSlab) {
            let _ = session.submit(target, fetch);
            let _ = session.submit(ReadTarget::new(object, ByteRead::range(56, 8)), fetch);
            64
        } else {
            let _ = session.submit(target, IoIntent::Hint(ReadHint::Prefetch));
            8
        };
        scope.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(2, &mut reads), 1);
        let bytes = BufferHandle::new_host(ByteBuffer::full(1, len));
        scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
        assert_eq!(budget.resident_bytes(), len);

        let wake = Arc::new(BudgetWake {
            shard: scheduler.shard(object).unwrap_or_else(|| unreachable!()),
            woke: AtomicBool::new(false),
        });
        let _subscription = budget
            .waiter()
            .register_scoped(Waker::from(Arc::clone(&wake)))
            .expect("park");
        match action {
            Action::Clear => scope.clear(),
            Action::DropSlab => {
                drop(scope);
                assert!(!wake.woke.load(Ordering::Relaxed));
                assert_eq!(session.poll_completions(&mut Vec::new()), 2);
            }
            Action::Release => {
                session.release(target);
                scope.flush(&mut session);
            }
            Action::Fetch => {
                let _ = session.submit(target, fetch);
                scope.flush(&mut session);
                assert_eq!(session.poll_completions(&mut Vec::new()), 1);
            }
        }
        assert!(wake.woke.load(Ordering::Relaxed));
        assert_eq!(budget.resident_bytes(), 0);
    }
}

#[test]
fn later_waves_cannot_supersede_a_directory_before_its_hint_is_used() {
    let budget = SegmentBudget::new(4096);
    let io = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let object = io.register(ObjectSpec::nvme("directory", Some(256)));
    let scope = io.scope();
    let mut issuer = scope.session();
    let mut peer = scope.session();
    let target = |offset| ReadTarget::new(object, ByteRead::range(offset, 24));
    let fetch = IoIntent::Fetch(FetchPriority::Normal);
    // The first wave reads a mandatory index and carries its neighbor.
    // Two later groups in the same scope finish before the peer asks for it.
    scope.announce_metadata(object, std::iter::once(40..64));
    let wave = |session: &mut crate::io::IoSession, offset: u64| {
        session.submit(target(offset), fetch);
        if offset != 0 {
            session.submit(target(offset + 40), fetch);
        }
        scope.flush(session);
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read, ByteRead::range(offset, 64));
        let bytes = BufferHandle::new_host(ByteBuffer::full(9, 64));
        ack.complete(Ok(PhysicalReadResult::new(bytes, None)));
        let expected = if offset == 0 { 1 } else { 2 };
        assert_eq!(session.poll_completions(&mut Vec::new()), expected);
    };
    for offset in [0, 64, 128] {
        wave(&mut issuer, offset);
    }
    assert_eq!(budget.total_bytes(), 192);
    peer.submit(target(40), fetch);
    scope.flush(&mut peer);
    assert!(io.issue_reads(None, 1).next().is_none());
    let mut hits = Vec::new();
    assert_eq!(peer.poll_completions(&mut hits), 1);
    assert_eq!(
        hits[0].result.as_ref().unwrap().as_host().as_slice(),
        &[9; 24]
    );
    drop(hits);

    // Once consumed, the directory rotates out with other previous waves.
    wave(&mut issuer, 192);
    assert_eq!(budget.total_bytes(), 128);
    scope.clear();
    assert_eq!(budget.total_bytes(), 0);
    assert_eq!(io.resource_snapshot(), Default::default());
}

#[test]
fn slab_arriving_before_prefetch_flush_avoids_a_second_read() {
    let scheduler = Arc::new(IoScheduler::default());
    let object = scheduler.register(ObjectSpec::object_storage("gap", Some(72)));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let fetch = IoIntent::Fetch(FetchPriority::Normal);
    let target = |read| ReadTarget::new(object, read);
    let request = |read| IoRequest::new(target(read), fetch);
    for offset in [8, 64] {
        let _ = session.submit(target(ByteRead::range(offset, 8)), fetch);
    }
    scope.flush(&mut session);
    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].read, ByteRead::range(8, 64));

    // The gap has no logical entry. Stage speculation before the physical read completes.
    let gap = ByteRead::range_aligned(17, 16, Alignment::of::<u64>());
    assert!(!scheduler.read_commitment_hint(request(gap)));
    let _ = session.submit(target(gap), IoIntent::Hint(ReadHint::Prefetch));
    let bytes = BufferHandle::new_host(ByteBuffer::from((8_u8..72).collect::<Vec<_>>()));
    scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
    assert_eq!(session.poll_completions(&mut Vec::new()), 2);

    for read in [gap, ByteRead::range(8, 64), ByteRead::suffix(16)] {
        assert!(scheduler.read_commitment_hint(request(read)));
    }
    for read in [
        ByteRead::range(7, 2),
        ByteRead::range(71, 2),
        ByteRead::range(0, 8),
        ByteRead::suffix(65),
    ] {
        assert!(!scheduler.read_commitment_hint(request(read)));
    }
    let device = request(gap).with_placement(MemoryPlacement::Device(DeviceId(0)));
    assert!(!scheduler.read_commitment_hint(device));

    let _ = session.submit(
        target(ByteRead::suffix(16)),
        IoIntent::Hint(ReadHint::Announce),
    );
    scope.flush(&mut session);
    assert_eq!(scheduler.take_reads(1, &mut reads), 0);
    let gap_id = session.submit(target(gap), fetch);
    let _ = session.submit(target(ByteRead::suffix(16)), fetch);
    scope.flush(&mut session);
    let mut hits = Vec::new();
    assert_eq!(session.poll_completions(&mut hits), 2);
    assert_eq!(hits[0].request_id, gap_id);
    for (hit, start) in hits.iter().zip([17_u8, 56]) {
        let buf = hit
            .result
            .as_ref()
            .unwrap_or_else(|_| unreachable!())
            .as_host();
        assert!(buf.iter().copied().eq(start..start + 16));
        if hit.request_id == gap_id {
            assert!(buf.is_aligned(Alignment::of::<u64>()));
        }
    }
    assert_eq!(scheduler.take_reads(1, &mut reads), 0);

    // A neighboring miss still seeds speculation.
    let outside = ByteRead::range(0, 8);
    let _ = session.submit(target(outside), IoIntent::Hint(ReadHint::Prefetch));
    scope.flush(&mut session);
    reads.clear();
    assert_eq!(scheduler.take_reads(1, &mut reads), 1);
    assert_eq!(reads[0].read, outside);
    let bytes = BufferHandle::new_host(ByteBuffer::full(0, 8));
    scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));

    // A single-key scope can hold a slab without any corresponding entry.
    // It must outlive the original consumers, then release the last interest.
    let child = scope.subscribing_child();
    let mut peer = child.session();
    let mut builder = ReadBatchBuilder::with_capacity(1);
    builder.add_fetch_retained(target(gap), true);
    let batch = child.submit_batch(&mut peer, builder, FetchPriority::Normal);
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
    scope.clear();
    assert!(scheduler.read_residency_hint(request(gap)));
    drop(child);
    assert!(!scheduler.read_residency_hint(request(gap)));
    assert_eq!(scheduler.resource_snapshot().reclaimable_host_bytes, 0);
}

#[test]
fn scan_reuses_aligned_views_of_dense_reads_until_reclamation() {
    let budget = SegmentBudget::new(4096);
    let io = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let object = io.register(ObjectSpec::nvme("scan", Some(256)));
    let mut root = io.scope();
    root.enable_read_reuse();
    let scope = root.child();
    let mut issuer = scope.session();
    let mut peer = root.session();
    let alignment = Alignment::of::<u64>();
    let target =
        |offset, len| ReadTarget::new(object, ByteRead::range_aligned(offset, len, alignment));
    let fetch = IoIntent::Fetch(FetchPriority::Normal);

    // An exact read and a dense pair both have no gaps or explicit hints.
    // Only the two most recent parent allocations should survive.
    let mut wave = |offset, width| {
        for start in (offset..offset + 64).step_by(width) {
            issuer.submit(target(start, width as u32), fetch);
        }
        scope.flush(&mut issuer);
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read, ByteRead::range(offset, 64));
        let bytes = ByteBuffer::copy_from_aligned([9; 64], alignment);
        let buffer = BufferHandle::new_host(bytes);
        ack.complete(Ok(PhysicalReadResult::new(buffer, None)));
        let mut results = Vec::new();
        assert_eq!(issuer.poll_completions(&mut results), 64 / width);
        results
    };
    drop(wave(0, 64));
    drop(wave(64, 64));
    let members = wave(128, 32);
    assert_eq!(budget.total_bytes(), 128);
    let parent = members
        .iter()
        .map(|hit| hit.result.as_ref().unwrap().as_host().as_ptr())
        .min()
        .unwrap();
    drop(members);

    // This new range crosses the two original member boundaries.
    peer.submit(target(144, 32), fetch);
    root.flush(&mut peer);
    assert!(io.issue_reads(None, 1).next().is_none());
    let mut hits = Vec::new();
    assert_eq!(peer.poll_completions(&mut hits), 1);
    let view = hits[0].result.as_ref().unwrap().as_host();
    assert_eq!(view.as_ptr(), parent.wrapping_add(16));
    assert_eq!(view.len(), 32);
    budget.reclaim_to(0);
    assert_eq!(budget.total_bytes(), 64);
    drop(hits);
    assert_eq!(budget.total_bytes(), 0);
}
