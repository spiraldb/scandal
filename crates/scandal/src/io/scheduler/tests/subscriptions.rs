//! Consumer demand, physical credit and retention have different lifetimes.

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
    ByteRead, IoIntent, IoLimits, ObjectSpec, Priority, ReadBatch, ReadBatchBuilder, ReadBatchStep,
    ReadResult, ReadTarget,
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
        let batch = session.submit_batch(abandoned, Priority::Pioneer);
        let mut live = ReadBatchBuilder::with_capacity(1);
        live.add_fetch_retained(shared, true);
        let survivor = session.submit_batch(live, Priority::Demand);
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
        io.complete(reads[0].id, Ok(ReadResult::new(bytes, None)));
        assert!(matches!(survivor.poll(), ReadBatchStep::Ready(Ok(_))));
        drop(survivor);
        // Successful scope retention outlives both the session and consumer.
        let mut next = scope.session();
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(shared);
        let hit = next.submit_batch(builder, Priority::Demand);
        scope.flush(&mut next);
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
    let batch = session.submit_batch(builder, Priority::Demand);
    let transferred = batch.clone();
    drop(batch);
    scope.flush(&mut session);
    drop(session);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(2, &mut reads), 2);
    io.complete(reads[0].id, Err(Arc::new(vortex_err!("first failed"))));
    assert!(matches!(transferred.poll(), ReadBatchStep::Ready(Err(_))));
    assert!(io.has_live_io());
    drop(transferred);
    assert!(!io.has_live_io());
    assert_eq!(io.in_flight_bytes(), 64);
    assert_eq!(io.pending_fetches.0.load(Ordering::Acquire), 0);
    let bytes = BufferHandle::new_host(ByteBuffer::full(7, 64));
    io.complete(reads[1].id, Ok(ReadResult::new(bytes, None)));
    assert_eq!(io.in_flight_bytes(), 0);
    assert_eq!(io.held_host_bytes.0.load(Ordering::Acquire), 0);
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
        let batch = session.submit_batch(builder, Priority::Demand);
        thread::scope(|threads| {
            threads.spawn(move || drop(batch));
            scope.flush(&mut session);
        });
        assert_eq!(io.pending_fetches.0.load(Ordering::Acquire), 0);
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
    let hint = first.submit_batch(passive, Priority::Demand);
    scope.flush(&mut first);
    let _ = second.submit(target, IoIntent::Fetch(Priority::Demand));
    scope.flush(&mut second);
    assert_eq!(io.take_reads_for_session(first.id(), 1, &mut Vec::new()), 0);
    drop(second);
    assert!(!io.has_live_io());
    assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
    drop(hint);
    assert_eq!(io.admission().queued_reads, 0);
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
    let batch = session.submit_batch(builder, Priority::Demand);
    scope.flush(&mut session);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    let waiter = batch.waiter().unwrap_or_else(|| unreachable!());
    let listener = Arc::new(Abandon {
        batch: Mutex::new(Some(batch)),
        io: Arc::clone(&io),
    });
    assert!(!waiter.register(Waker::from(Arc::clone(&listener))));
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
    let _ = session.submit(target, IoIntent::Fetch(Priority::Demand));
    let mut builder = ReadBatchBuilder::with_capacity(1);
    builder.add_fetch(target);
    let batch = session.submit_batch(builder, Priority::Demand);
    scope.flush(&mut session);
    let inbox = session.waiter();
    let waiter = batch.waiter().unwrap_or_else(|| unreachable!());
    drop(session);
    assert!(inbox.has_advanced());
    assert!(!waiter.has_advanced());
    assert_eq!(io.pending_fetches.0.load(Ordering::Acquire), 1);
    drop(batch);
    assert!(waiter.has_advanced());
    assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
}
