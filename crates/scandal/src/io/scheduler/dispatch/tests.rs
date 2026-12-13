use std::sync::{Arc, Barrier, mpsc};
use std::thread;

use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use crate::budget::SegmentBudget;
use crate::io::object::{ObjectIdentity, ObjectSpec};
use crate::io::types::{
    ByteRead, CoalesceConfig, DispatchPriority, FetchPriority, IoIntent, IoLimits,
    PhysicalReadResult, ReadHint, ReadTarget,
};

use super::IoScheduler;
use crate::io::scheduler::tests::Host;
use crate::io::{ReadBatchBuilder, ReadBatchStep};
use std::sync::atomic::Ordering;

mod isolation;
mod membership;
mod pressure;
mod rounds;
mod subscribers;

#[test]
fn callback_can_retire_or_replace_the_seed_during_admission() {
    for retire in [false, true] {
        let host = Arc::new(Host::default());
        let budget = SegmentBudget::new(1024).with_accountant(host.clone());
        let sched = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let object = sched.register(ObjectSpec::nvme("replace", Some(1024)));
        let scope = sched.scope();
        let mut session = scope.session();
        let target = ReadTarget::new(object, ByteRead::range(0, 64));
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);

        let replacement = Arc::new(sched.scope());
        let other = Arc::clone(&replacement);
        let (tx, rx) = mpsc::channel();
        let callback = Arc::clone(&sched);
        *host.on_grant.lock() = Some(Box::new(move || {
            // A competing pump kicked from the host callback cannot
            // retire while a provisional offer owns the only seed key.
            assert!(!callback.has_formable_io());
            assert!(callback.needs_driver());
            let shard = callback.shard(object).unwrap_or_else(|| unreachable!());
            for stripe in &shard.sub_shards {
                assert!(stripe.stripe_demand.try_lock().is_some());
            }
            if retire {
                assert!(callback.unregister(object));
            } else {
                scope.clear();
                let mut next = other.session();
                let _ = next.submit(target, IoIntent::Fetch(FetchPriority::Normal));
                other.flush(&mut next);
                tx.send(next).unwrap_or_else(|_| unreachable!());
            }
        }));
        let mut reads = Vec::new();
        assert_eq!(sched.take_reads(1, &mut reads), 0);
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        let replacement_consumer = rx.try_recv().ok();
        assert_eq!(
            sched.resource_snapshot().queued_logical_reads,
            usize::from(!retire)
        );
        assert_eq!(host.charged.load(Ordering::Relaxed), 0);
        if !retire {
            assert_eq!(sched.take_reads(1, &mut reads), 1);
            assert_eq!(host.charged.load(Ordering::Relaxed), 64);
            sched.complete(
                reads[0].id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(0, 64)),
                    None,
                )),
            );
            assert_eq!(host.charged.load(Ordering::Relaxed), 64);
            drop(replacement_consumer);
            assert_eq!(host.charged.load(Ordering::Relaxed), 0);
        }
        assert_eq!(budget.total_bytes(), 0);
        assert!(!sched.has_pending_io());
    }
}

#[test]
fn small_completion_returns_full_capacity_to_another_driver() {
    const CAPACITY: usize = 64 * 1024 * 1024;
    let budget = SegmentBudget::new(CAPACITY);
    let sched = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let object = sched.register(ObjectSpec::nvme("cross-thread", None));
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let intent = IoIntent::Fetch(FetchPriority::Normal);
    let _ = session.submit(ReadTarget::new(object, ByteRead::range(0, 64)), intent);
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    let id = reads[0].id;

    // The completing thread stays alive while a different driver dispatches.
    sched.complete(
        id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(0, 64)),
            None,
        )),
    );
    let full = ByteRead::range(64, CAPACITY as u32);
    let _ = session.submit(ReadTarget::new(object, full), intent);
    scope.flush(&mut session);
    thread::scope(|threads| {
        threads.spawn(|| assert_eq!(sched.take_reads(1, &mut reads), 1));
    });
    assert_eq!(reads[1].read, full);
    assert_eq!(budget.active_bytes(), CAPACITY);
    sched.complete(
        reads[1].id,
        Err(Arc::new(vortex_error::vortex_err!("cancelled"))),
    );
    assert_eq!(budget.active_bytes(), 0);
}

#[test]
fn concurrent_sub_shards_share_slots_and_refund_losing_reservations() {
    const N: usize = 8;
    // Saturate one dimension at a time. No completion can race the initial drains.
    for (limits, object_limit) in [
        (IoLimits::new(0, 1), N),
        (IoLimits::new(0, N), 1),
        (IoLimits::new(4096, N), N),
    ] {
        let budget = SegmentBudget::new(65536).with_host_io_reservation(true);
        let sched = Arc::new(IoScheduler::new(limits, Some(budget.clone())));
        let object = sched.register(ObjectSpec::new(
            ObjectIdentity::named("striped"),
            object_limit,
            None,
            None,
        ));
        let scope = sched.scope();
        let mut session = scope.session();
        for i in 0..N {
            let read = ByteRead::range((i as u64) << 22, 4096);
            let _ = session.submit(
                ReadTarget::new(object, read),
                IoIntent::Fetch(FetchPriority::Normal),
            );
        }
        scope.flush(&mut session);

        let start = Barrier::new(N);
        let mut outputs = [const { Vec::new() }; N];
        thread::scope(|threads| {
            for out in &mut outputs {
                let sched = &sched;
                let start = &start;
                threads.spawn(move || {
                    start.wait();
                    // Global drains pop distinct shards and race for shared capacity.
                    sched.take_reads(1, out);
                });
            }
        });
        let mut reads: Vec<_> = outputs.into_iter().flatten().collect();
        assert_eq!(reads.len(), 1);
        assert_eq!(sched.resource_snapshot().queued_logical_reads, N - 1);
        assert_eq!(budget.active_bytes(), 4096);

        // Each completion must make the next seed dispatchable without another flush.
        for i in 0..N {
            if i != 0 {
                assert_eq!(sched.take_reads(N, &mut reads), 1);
            }
            let bytes = BufferHandle::new_host(ByteBuffer::full(0, 4096));
            sched.complete(reads[i].id, Ok(PhysicalReadResult::new(bytes, None)));
        }
        assert_eq!(sched.in_flight_reads(), 0);
        assert_eq!(sched.in_flight_bytes(), 0);
        assert_eq!(sched.resource_snapshot().queued_logical_reads, 0);
        let mut responses = Vec::new();
        assert_eq!(session.poll_completions(&mut responses), N);
        drop(responses);
        assert_eq!(budget.active_bytes(), 0);
    }
}

#[test]
fn coalescing_charges_gaps_and_only_pioneers_bypass_a_full_window() {
    let sched = Arc::new(IoScheduler::new(IoLimits::new(12, 8), None));
    let object = sched.register(ObjectSpec::new(
        ObjectIdentity::named("ranges"),
        8,
        Some(CoalesceConfig::new(8, 64)),
        None,
    ));
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let target = |offset| ReadTarget::new(object, ByteRead::range(offset, 4));
    let _ = session.submit(target(128), IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);

    // The ranges fit separately. A coalesced span would exceed the remaining eight bytes.
    for offset in [0, 8] {
        let _ = session.submit(target(offset), IoIntent::Fetch(FetchPriority::Normal));
    }
    scope.flush(&mut session);
    assert_eq!(sched.take_reads_for_session(session.id(), 8, &mut reads), 2);
    assert_eq!(reads[1].read.len(), 4);
    assert_eq!(reads[2].read.len(), 4);

    let _ = session.submit(target(256), IoIntent::Fetch(FetchPriority::Pioneer));
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);
    assert_eq!(reads[3].priority, DispatchPriority::Pioneer);
    assert_eq!(sched.in_flight_bytes(), 16);
}

#[test]
fn replacement_waits_for_retired_object_credit_across_generations() {
    let budget = SegmentBudget::new(1024).with_host_io_reservation(true);
    let sched = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let identity = ObjectIdentity::versioned("file", "snapshot");
    let spec = |limit| ObjectSpec::new(identity.clone(), limit, None, None);
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let first = sched.register(spec(2));
    let intent = IoIntent::Fetch(FetchPriority::Normal);
    for offset in [0, 1 << 23] {
        let _ = session.submit(ReadTarget::new(first, ByteRead::range(offset, 64)), intent);
    }
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(2, &mut reads), 2);
    assert!(sched.unregister(first));
    let intermediate = sched.register(spec(1));
    assert!(sched.unregister(intermediate));
    let current = sched.register(spec(1));
    let _ = session.submit(ReadTarget::new(current, ByteRead::range(0, 64)), intent);
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(2, &mut reads), 0);
    assert!(!sched.has_formable_io());

    let cancel = |id| sched.complete(id, Err(Arc::new(vortex_error::vortex_err!("cancelled"))));
    cancel(reads[0].id);
    assert_eq!(sched.take_reads(2, &mut reads), 0);
    assert_eq!(budget.active_bytes(), 64);
    let waiter = sched.driver_waiter();
    thread::scope(|threads| {
        threads.spawn(|| cancel(reads[1].id));
        cancel(reads[1].id);
    });
    assert!(waiter.has_advanced());
    assert_eq!(sched.take_reads(2, &mut reads), 1);
    assert_eq!(reads[2].object, current);
    cancel(reads[1].id);
    assert_eq!(sched.in_flight_reads(), 1);
    assert_eq!(budget.active_bytes(), 64);
    assert!(sched.unregister(current));
    cancel(reads[2].id);
    assert_eq!(budget.active_bytes(), 0);
    assert!(!sched.has_pending_io());
    assert!(!sched.registry.read().by_identity.contains_key(&identity));
}

#[test]
fn completion_before_retirement_drain_wakes_replacement() {
    let sched = Arc::new(IoScheduler::default());
    let spec = ObjectSpec::new(ObjectIdentity::named("replacement"), 1, None, None);
    let first = sched.register(spec.clone());
    let scope = sched.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    let intent = IoIntent::Fetch(FetchPriority::Normal);
    let target = |id| ReadTarget::new(id, ByteRead::range(0, 64));
    let _ = session.submit(target(first), intent);
    scope.flush(&mut session);
    assert_eq!(sched.take_reads(1, &mut reads), 1);

    // Pin retirement exactly between clearing the active ID and draining
    // the old demand. The terminal event still finds a live in-flight group.
    let barrier = Barrier::new(2);
    let guard = RetirementBarrier(&barrier);
    let cancel = |id| sched.complete(id, Err(Arc::new(vortex_error::vortex_err!("cancelled"))));
    thread::scope(|threads| {
        threads.spawn(|| assert!(sched.unregister_guarded(first, guard)));
        barrier.wait();
        let current = sched.register(spec);
        let _ = session.submit(target(current), intent);
        scope.flush(&mut session);
        let blocked = sched.take_reads(1, &mut reads);
        let waiter = sched.driver_waiter();
        cancel(reads[0].id);
        barrier.wait();
        assert_eq!(blocked, 0);
        assert!(waiter.has_advanced());
        assert_eq!(sched.take_reads(1, &mut reads), 1);
        assert_eq!(reads[1].object, current);
    });
    cancel(reads[0].id);
    assert_eq!(sched.in_flight_reads(), 1);
    cancel(reads[1].id);
    assert!(!sched.has_pending_io());
}

struct RetirementBarrier<'a>(&'a Barrier);

impl Drop for RetirementBarrier<'_> {
    fn drop(&mut self) {
        self.0.wait();
        self.0.wait();
    }
}

#[test]
fn idle_window_does_not_subsidize_coalescing_gaps() {
    for intent in [
        IoIntent::Fetch(FetchPriority::Normal),
        IoIntent::Hint(ReadHint::Prefetch),
    ] {
        for size in [4, 12] {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::new(8, 4), None));
            let object = scheduler.register(ObjectSpec::new(
                ObjectIdentity::named("idle"),
                4,
                Some(CoalesceConfig::new(8, 64)),
                None,
            ));
            let scope = scheduler.scope();
            let mut session = scope.session();
            for offset in [0, u64::from(size) + 4] {
                let _ = session.submit(
                    ReadTarget::new(object, ByteRead::range(offset, size)),
                    intent,
                );
            }
            scope.flush(&mut session);
            let mut out = Vec::new();
            if intent == IoIntent::Hint(ReadHint::Prefetch) && size > 8 {
                assert_eq!(scheduler.take_reads(1, &mut out), 0);
                assert!(!scheduler.has_pending_io());
                let _ = session.submit(
                    ReadTarget::new(object, ByteRead::range(0, size)),
                    IoIntent::Fetch(FetchPriority::Normal),
                );
                scope.flush(&mut session);
            }
            assert_eq!(scheduler.take_reads(1, &mut out), 1);
            assert_eq!(out[0].read, ByteRead::range(0, size));
            let sibling_seeded = intent != IoIntent::Hint(ReadHint::Prefetch) || size <= 8;
            assert_eq!(
                scheduler.resource_snapshot().queued_logical_reads,
                usize::from(sibling_seeded)
            );
            scheduler.complete(
                out[0].id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(0, size as usize)),
                    None,
                )),
            );
        }
    }
}

#[test]
fn announcement_cannot_inherit_the_last_fetch_credit() {
    for during_grant in [false, true] {
        let host = Arc::new(Host::default());
        let budget = SegmentBudget::new(1024).with_accountant(host.clone());
        let sched = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let object = sched.register(ObjectSpec::new(
            ObjectIdentity::named("announcement"),
            4,
            Some(CoalesceConfig::new(8, 128)),
            None,
        ));
        let scope = sched.scope();
        let mut session = scope.session();
        let target = ReadTarget::new(object, ByteRead::range(0, 64));
        let _ = session.submit(target, IoIntent::Hint(ReadHint::Announce));
        scope.flush(&mut session);
        let fetch = sched.scope();
        let mut reader = fetch.session();
        let _ = reader.submit(target, IoIntent::Fetch(FetchPriority::Pioneer));
        fetch.flush(&mut reader);
        if during_grant {
            *host.on_grant.lock() = Some(Box::new(move || fetch.clear()));
        } else {
            fetch.clear();
        }
        let mut reads = Vec::new();
        assert_eq!(sched.take_reads(1, &mut reads), 0);
        assert_eq!(host.charged.load(Ordering::Relaxed), 0);
        assert!(!sched.has_pending_io());
        let _wave = crate::io::ReadBatch::subscribe_at(
            &mut session,
            ReadTarget::new(object, ByteRead::range(64, 64)),
            crate::io::MemoryPlacement::Host,
            FetchPriority::Normal,
        );
        scope.flush(&mut session);
        assert_eq!(sched.take_reads(1, &mut reads), 1);
        assert_eq!(reads[0].read, ByteRead::range(0, 128));
        sched.complete(
            reads[0].id,
            Err(Arc::new(vortex_error::vortex_err!("cancelled"))),
        );
        assert_eq!(budget.total_bytes(), 0);
    }
}

#[test]
fn session_drain_retires_coalesced_tickets() {
    let sched = Arc::new(IoScheduler::default());
    let object = sched.register(ObjectSpec::new(
        ObjectIdentity::named("session"),
        4,
        Some(CoalesceConfig::new(8, 128)),
        None,
    ));
    let scope = sched.scope();
    let mut session = scope.session();
    for offset in [0, 64] {
        let _ = session.submit(
            ReadTarget::new(object, ByteRead::range(offset, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
    }
    scope.flush(&mut session);
    let mut reads = Vec::new();
    assert_eq!(sched.take_reads_for_session(session.id(), 1, &mut reads), 1);
    sched.complete(
        reads[0].id,
        Err(Arc::new(vortex_error::vortex_err!("cancelled"))),
    );
    assert!(!sched.has_pending_io());
}
