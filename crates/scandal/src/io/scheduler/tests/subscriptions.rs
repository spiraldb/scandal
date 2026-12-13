//! Consumer demand, physical credit and retention have different lifetimes.

use bytes::Bytes;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Wake, Waker};
use std::thread;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::vortex_err;

use super::IoScheduler;
use crate::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, ObjectSpec, PhysicalReadResult, ReadBatch,
    ReadBatchBuilder, ReadBatchStep, ReadTarget,
};

#[test]
fn dropping_a_batch_withdraws_only_its_own_slots() {
    for before_flush in [true, false] {
        let io = Arc::new(IoScheduler::default());
        let scope = io.scope();
        let mut session = scope.session();
        let target = |name| {
            ReadTarget::new(
                io.register(ObjectSpec::nvme(name, Some(32))),
                ByteRead::range(0, 32),
            )
        };
        let shared = target("shared");
        let other = target("only-dead");
        let mut abandoned = ReadBatchBuilder::with_capacity(3);
        abandoned.add_fetch(shared);
        abandoned.add_fetch(shared);
        abandoned.add_fetch_retained(other, true);
        let batch = abandoned.submit_into(&mut session, FetchPriority::Pioneer);
        let mut live = ReadBatchBuilder::with_capacity(1);
        live.add_fetch_retained(shared, true);
        let survivor = live.submit_into(&mut session, FetchPriority::Normal);
        if !before_flush {
            scope.flush(&mut session);
        }
        drop(batch);
        scope.flush(&mut session);
        drop(session);
        assert_eq!(io.pending_fetches.0.load(Ordering::Acquire), 1);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(8, &mut reads), 1);
        assert_eq!(reads[0].object, shared.object);
        let bytes = BufferHandle::new_host(ByteBuffer::full(42, 32));
        io.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
        assert!(matches!(survivor.poll(), ReadBatchStep::Ready(Ok(_))));
        drop(survivor);
        // Successful scope retention outlives both the session and consumer.
        let mut next = scope.session();
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(shared);
        let hit = scope.submit_batch(&mut next, builder, FetchPriority::Normal);
        assert!(matches!(hit.poll(), ReadBatchStep::Ready(Ok(_))));
        assert_eq!(io.take_reads(8, &mut reads), 0);
    }
}

#[test]
fn handoff_and_first_error_preserve_credit_until_transport_ack() {
    let io = Arc::new(IoScheduler::new(IoLimits::new(128, 2), None));
    let scope = io.scope();
    let mut session = scope.session();
    let mut builder = ReadBatchBuilder::with_capacity(2);
    for name in ["first", "second"] {
        let object = io.register(ObjectSpec::nvme(name, Some(64)));
        builder.add_fetch_retained(ReadTarget::new(object, ByteRead::range(0, 64)), true);
    }
    let batch = builder.submit_into(&mut session, FetchPriority::Normal);
    let transferred = batch;
    scope.flush(&mut session);
    drop(session);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(2, &mut reads), 2);
    io.complete(reads[0].id, Err(Arc::new(vortex_err!("first failed"))));
    assert!(matches!(transferred.poll(), ReadBatchStep::Ready(Err(_))));
    assert!(
        !io.has_live_io(),
        "first failure must close siblings before handle drop"
    );
    drop(transferred);
    assert!(!io.has_live_io());
    assert_eq!(io.in_flight_bytes(), 64);
    assert_eq!(io.pending_fetches.0.load(Ordering::Acquire), 0);
    let bytes = BufferHandle::new_host(ByteBuffer::full(7, 64));
    io.complete(reads[1].id, Ok(PhysicalReadResult::new(bytes, None)));
    assert_eq!(io.in_flight_bytes(), 0);
    assert_eq!(io.retained_stripes.bytes(), 0);
}

#[test]
fn last_drop_racing_publication_cannot_leave_a_live_seed() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let object = io.register(ObjectSpec::nvme("unpublished", Some(8192)));
    let mut session = scope.session();
    for _ in 0..32 {
        let mut builder = ReadBatchBuilder::with_capacity(128);
        for i in 0..128 {
            builder.add_fetch(ReadTarget::new(object, ByteRead::range(i * 64, 64)));
        }
        let batch = builder.submit_into(&mut session, FetchPriority::Normal);
        thread::scope(|threads| {
            threads.spawn(move || drop(batch));
            scope.flush(&mut session);
        });
        assert_eq!(io.pending_fetches.0.load(Ordering::Acquire), 0);
        assert!(!io.has_formable_io());
        assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
    }
}

#[test]
fn only_a_session_with_an_active_interest_can_dispatch_the_seed() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let mut first = scope.session();
    let mut second = scope.session();
    let obj = io.register(ObjectSpec::nvme("two-sessions", Some(64)));
    let target = ReadTarget::new(obj, ByteRead::range(0, 64));
    let mut passive = ReadBatchBuilder::with_capacity(0);
    passive.add_announce(target);
    let hint = scope.submit_batch(&mut first, passive, FetchPriority::Normal);
    let _ = second.submit(target, IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut second);
    assert_eq!(io.take_reads_for_session(first.id(), 1, &mut Vec::new()), 0);
    drop(second);
    assert!(!io.has_live_io());
    assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
    drop(hint);
    assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
}

struct Abandon {
    batch: Mutex<Option<ReadBatch>>,
    io: Arc<IoScheduler>,
}
impl Wake for Abandon {
    fn wake(self: Arc<Self>) {
        let batch = self.batch.lock().take();
        drop(batch);
        // A producer cannot pin the consumer through a callback.
        assert_eq!(self.io.take_reads(1, &mut Vec::new()), 0);
    }
}

#[test]
fn synchronous_wakeup_can_retire_unissued_siblings() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let mut session = scope.session();
    let mut builder = ReadBatchBuilder::with_capacity(2);
    for name in ["first-error", "sibling"] {
        let obj = io.register(ObjectSpec::nvme(name, Some(64)));
        builder.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
    }
    let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    let waiter = batch.waiter().unwrap_or_else(|| unreachable!());
    let listener = Arc::new(Abandon {
        batch: Mutex::new(Some(batch)),
        io: Arc::clone(&io),
    });
    let _subscription = waiter
        .register_scoped(Waker::from(Arc::clone(&listener)))
        .expect("park");
    io.complete(reads[0].id, Err(Arc::new(vortex_err!("cancel siblings"))));
    assert!(listener.batch.lock().is_none());
    assert!(!io.has_live_io());
}

#[test]
fn direct_and_batch_consumers_on_the_same_scope_cancel_independently() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let mut session = scope.session();
    let obj = io.register(ObjectSpec::nvme("inbox", Some(32)));
    let target = ReadTarget::new(obj, ByteRead::range(0, 32));
    let _ = session.submit(target, IoIntent::Fetch(FetchPriority::Normal));
    let mut builder = ReadBatchBuilder::with_capacity(1);
    builder.add_fetch(target);
    let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
    let inbox = scope.inbox_waiter(&mut session);
    let waiter = batch.waiter().unwrap_or_else(|| unreachable!());
    drop(session);
    assert!(inbox.has_advanced());
    assert!(!waiter.has_advanced());
    assert_eq!(io.pending_fetches.0.load(Ordering::Acquire), 1);
    drop(batch);
    assert!(waiter.has_advanced());
    assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
}

#[test]
fn subscribers_cannot_authorize_work_but_keep_an_issued_transfer_alive() {
    for issued in [false, true] {
        let io = Arc::new(IoScheduler::default());
        let root = io.scope();
        let mut producer = root.session();
        let page = ReadTarget::new(
            io.register(ObjectSpec::nvme("sponsor", Some(32))),
            ByteRead::range(0, 32),
        );
        let mut b = ReadBatchBuilder::with_capacity(1);
        b.add_fetch(page);
        let sponsor = root.submit_batch(&mut producer, b, FetchPriority::Normal);
        let join = root.subscribing_child();
        let mut passive = join.session();
        let mut b = ReadBatchBuilder::with_capacity(1);
        b.add_fetch(page);
        let consumer = join.submit_batch(&mut passive, b, FetchPriority::Normal);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads_for_session(passive.id(), 1, &mut reads), 0);
        if issued {
            assert_eq!(io.take_reads_for_session(producer.id(), 1, &mut reads), 1);
        }
        drop(sponsor);
        if issued {
            assert!(!io.retire_if_unused(reads[0].id));
            assert_eq!(io.in_flight_bytes(), 32);
            io.complete(
                reads[0].id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(4, 32)),
                    None,
                )),
            );
            assert!(matches!(consumer.poll(), ReadBatchStep::Ready(Ok(_))));
        } else {
            assert!(matches!(consumer.poll(), ReadBatchStep::Ready(Err(_))));
            assert_eq!(io.take_reads(1, &mut reads), 0);
        }
        assert_eq!(io.in_flight_bytes(), 0);
        assert!(!io.has_live_io());
    }
}

/// The model knows only original request membership and events at the
/// host boundary. It never inspects demand entries or reservation internals.
#[test]
fn shared_wave_conserves_slots_and_physical_credit_across_failures() {
    for before in 0..4 {
        for after in 0..4 {
            for fail in [None, Some(0), Some(1), Some(2)] {
                for reverse in [false, true] {
                    let io = Arc::new(IoScheduler::new(IoLimits::new(96, 3), None));
                    let scope = io.scope();
                    let mut session = scope.session();
                    let objects = ["left", "shared", "right"]
                        .map(|name| io.register(ObjectSpec::nvme(name, Some(32))));
                    let mut pending = [0b011_usize, 0b110];
                    let mut batches = pending.map(|mask| {
                        let mut b = ReadBatchBuilder::with_capacity(2);
                        for (i, object) in objects.iter().enumerate() {
                            if mask & (1 << i) != 0 {
                                b.add_fetch(ReadTarget::new(*object, ByteRead::range(0, 32)));
                            }
                        }
                        Some(b.submit_into(&mut session, FetchPriority::Normal))
                    });
                    let mut issued = Vec::new();
                    for (stage, drop_mask) in [before, after].into_iter().enumerate() {
                        for (i, batch) in batches.iter_mut().enumerate() {
                            if drop_mask & (1 << i) != 0 {
                                drop(batch.take());
                                pending[i] = 0;
                            }
                        }
                        if stage == 0 {
                            scope.flush(&mut session);
                            let expected = pending[0] | pending[1];
                            let snapshot = io.resource_snapshot();
                            assert_eq!(
                                snapshot.queued_logical_reads,
                                expected.count_ones() as usize
                            );
                            assert_eq!(
                                snapshot.queued_logical_bytes,
                                expected.count_ones() as usize * 32
                            );
                            assert_eq!(io.has_formable_io(), expected != 0);
                            io.take_reads(3, &mut issued);
                            assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
                            assert!(!io.has_formable_io());
                            assert_eq!(issued.len(), expected.count_ones() as usize);
                            for (i, obj) in objects.iter().enumerate() {
                                assert_eq!(
                                    issued.iter().any(|read| read.object == *obj),
                                    expected & (1 << i) != 0
                                );
                            }
                        }
                    }
                    drop(session);
                    if reverse {
                        issued.reverse();
                    }
                    loop {
                        assert_eq!(io.in_flight_bytes(), issued.len() * 32);
                        assert_eq!(io.in_flight_reads(), issued.len());
                        assert_eq!(
                            io.pending_fetches.0.load(Ordering::Acquire),
                            pending
                                .iter()
                                .map(|mask| mask.count_ones() as usize)
                                .sum::<usize>()
                        );
                        for (batch, slots) in batches.iter().zip(pending) {
                            if let Some(batch) = batch {
                                assert_eq!(batch.remaining(), slots.count_ones() as usize);
                            }
                        }
                        let Some(read) = issued.pop() else {
                            break;
                        };
                        let slot = objects.iter().position(|obj| *obj == read.object).unwrap();
                        let bit = 1 << slot;
                        assert_eq!(
                            io.retire_if_unused(read.id),
                            (pending[0] | pending[1]) & bit == 0
                        );
                        for mask in &mut pending {
                            if fail == Some(slot) && *mask & bit != 0 {
                                *mask = 0;
                            } else {
                                *mask &= !bit;
                            }
                        }
                        let result = if fail == Some(slot) {
                            Err(Arc::new(vortex_err!("injected transfer failure")))
                        } else {
                            Ok(PhysicalReadResult::new(
                                BufferHandle::new_host(ByteBuffer::full(17, 32)),
                                None,
                            ))
                        };
                        io.complete(read.id, result);
                        io.complete(read.id, Err(Arc::new(vortex_err!("duplicate late ack"))));
                    }
                    assert_eq!(pending, [0, 0]);
                    assert_eq!(io.take_reads(1, &mut issued), 0);
                }
            }
        }
    }
}

struct ObservedFailure {
    backing: std::sync::Weak<[u8]>,
    io: Arc<IoScheduler>,
    notified: std::sync::atomic::AtomicBool,
}

impl Wake for ObservedFailure {
    fn wake(self: Arc<Self>) {
        assert!(
            self.backing.upgrade().is_none(),
            "consumer still holds a completed slot"
        );
        assert!(
            !self.io.has_live_io(),
            "orphaned sibling still affects scheduling"
        );
        assert_eq!(self.io.in_flight_bytes(), 32);
        self.notified.store(true, Ordering::Release);
    }
}

#[test]
fn failed_batch_releases_retained_input_and_siblings_before_waking() {
    let io = Arc::new(IoScheduler::new(IoLimits::new(96, 3), None));
    let scope = io.scope();
    let mut session = scope.session();
    let mut builder = ReadBatchBuilder::with_capacity(3);
    for name in ["filled", "error", "orphan"] {
        let object = io.register(ObjectSpec::nvme(name, Some(32)));
        builder.add_fetch(ReadTarget::new(object, ByteRead::range(0, 32)));
    }
    let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(3, &mut reads), 3);
    let backing: Arc<[u8]> = Arc::from([9u8; 32]);
    let observer = Arc::new(ObservedFailure {
        backing: Arc::downgrade(&backing),
        io: Arc::clone(&io),
        notified: false.into(),
    });
    let buffer = BufferHandle::new_host(ByteBuffer::from(Bytes::from_owner(backing)));
    io.complete(reads[0].id, Ok(PhysicalReadResult::new(buffer, None)));
    assert!(observer.backing.upgrade().is_some());
    let _subscription = batch
        .waiter()
        .expect("two outstanding inputs")
        .register_scoped(Waker::from(Arc::clone(&observer)))
        .expect("park");
    io.complete(reads[1].id, Err(Arc::new(vortex_err!("first failure"))));
    assert!(observer.notified.load(Ordering::Acquire));
    assert!(io.retire_if_unused(reads[2].id));
    io.complete(reads[2].id, Err(Arc::new(vortex_err!("late failure"))));
    assert_eq!(io.in_flight_bytes(), 0);
    let ReadBatchStep::Ready(Err(err)) = batch.poll() else {
        panic!("first error missing");
    };
    assert!(err.to_string().contains("first failure"));
}
