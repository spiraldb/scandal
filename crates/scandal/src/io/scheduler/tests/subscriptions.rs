//! Consumer demand, physical credit and retention have different lifetimes.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::vortex_err;

use super::IoScheduler;
use crate::io::{
    ByteRead, IoLimits, ObjectSpec, Priority, ReadBatchBuilder, ReadBatchStep, ReadResult,
    ReadTarget,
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
