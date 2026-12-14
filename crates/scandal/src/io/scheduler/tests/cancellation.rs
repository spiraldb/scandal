//! Logical cancellation must settle both sinks independently of physical I/O.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use crate::io::object::ObjectSpec;
use crate::io::read_batch::{ReadBatchBuilder, ReadBatchStep};
use crate::io::scheduler::IoScheduler;
use crate::io::types::{
    ByteRead, FetchPriority, IoIntent, IoLimits, PhysicalReadResult, ReadHint, ReadTarget,
};

use super::CountWaker;

#[test]
fn useful_io_follows_live_members_while_credit_follows_acknowledgement() {
    let io = Arc::new(IoScheduler::new(IoLimits::new(128, 2), None));
    let object = io.register(ObjectSpec {
        concurrency: 1,
        ..ObjectSpec::object_storage("coalesced", Some(72))
    });
    let target = |offset| ReadTarget::new(object, ByteRead::range(offset, 8));
    let subscribe = |offset, intent| {
        let scope = io.scope();
        let mut session = scope.session();
        let _ = session.submit(target(offset), intent);
        scope.flush(&mut session);
        (scope, session)
    };
    let fetch = IoIntent::Fetch(FetchPriority::Normal);
    let left = subscribe(0, fetch);
    let passive = subscribe(16, IoIntent::Hint(ReadHint::Announce));
    let right = subscribe(56, fetch);
    assert!(io.has_live_io());
    assert!(!io.has_io_overlap(), "all demand is still queued");
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].read, ByteRead::range(0, 64));
    drop(left);
    assert!(io.has_live_io());
    assert!(
        io.has_io_overlap(),
        "another consumer still needs this transfer"
    );
    drop(right);
    assert!(!io.has_live_io());
    assert!(
        !io.has_io_overlap(),
        "only the cancellation acknowledgement remains"
    );
    assert_eq!(io.in_flight_bytes(), 64);
    let queued_object = io.register(ObjectSpec::object_storage("queued", Some(8)));
    let queued_scope = io.scope();
    let mut queued = queued_scope.session();
    let _ = queued.submit(ReadTarget::new(queued_object, ByteRead::range(0, 8)), fetch);
    queued_scope.flush(&mut queued);
    assert!(io.has_live_io());
    assert!(
        !io.has_io_overlap(),
        "queued demand cannot make an orphan useful"
    );
    drop(queued);
    drop(queued_scope);
    let parked = subscribe(64, fetch);
    assert!(io.has_live_io());
    assert!(!io.has_formable_io());
    assert!(
        !io.has_io_overlap(),
        "parked demand cannot make an orphan useful"
    );
    drop(parked);
    let a = subscribe(16, fetch);
    let b = subscribe(16, fetch);
    assert!(io.has_live_io());
    drop(a);
    assert!(io.has_live_io());
    drop(b);
    assert!(!io.has_live_io());
    drop(passive);
    let hint = subscribe(0, IoIntent::Hint(ReadHint::Prefetch));
    assert!(!io.has_live_io());
    let pending = subscribe(0, fetch);
    assert!(io.has_live_io());
    assert!(io.unregister(object));
    assert!(!io.has_live_io());
    drop(hint);
    drop(pending);
    assert_eq!(io.in_flight_bytes(), 64);
    io.complete(
        reads[0].id,
        Err(Arc::new(vortex_error::vortex_err!("cancelled"))),
    );
    assert_eq!(io.in_flight_reads(), 0);
    assert!(!io.has_live_io());
}

#[test]
fn cancelling_a_scan_settles_nested_fetches_before_or_after_flush() {
    for flushed in [true, false] {
        let io = Arc::new(IoScheduler::default());
        let object = io.register(ObjectSpec::nvme("nested", Some(64)));
        let root = io.scope().with_cancellation_group();
        let child = root.speculative_child().child();
        let target = ReadTarget::new(object, ByteRead::range(0, 64));
        let mut session = child.session();
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        let batch = builder.submit_into(&mut session, FetchPriority::Normal);
        if flushed {
            child.flush(&mut session);
        }
        let wakes = Arc::new(AtomicUsize::new(0));
        let waker = CountWaker::build(&wakes);
        let mut cx = Context::from_waker(&waker);
        let mut wait = pin!(batch.wait());
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        root.cancel_group();
        if !flushed {
            child.flush(&mut session);
        }
        assert_eq!(wakes.load(Ordering::SeqCst), 1);
        assert!(matches!(wait.poll(&mut cx), Poll::Ready(Err(_))));
        let late = child.child();
        let mut session = late.session();
        let _ = session.submit(target, IoIntent::Fetch(FetchPriority::Normal));
        late.flush(&mut session);
        let mut done = Vec::new();
        assert_eq!(session.poll_completions(&mut done), 1);
        assert!(done[0].result.is_err());
        assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
    }
}

#[test]
fn joining_a_withdrawn_fetch_never_seeds_another_transfer() {
    for passive in [false, true] {
        let io = Arc::new(IoScheduler::default());
        let object = io.register(ObjectSpec::object_storage("withdrawn", Some(64)));
        let page = ReadTarget::new(object, ByteRead::range(0, 64));
        let owner = io.scope();
        let mut active = owner.session();
        let _ = active.submit(page, IoIntent::Fetch(FetchPriority::Normal));
        owner.flush(&mut active);
        let scan = io.scope();
        if passive {
            let mut session = scan.session();
            let _ = session.submit(page, IoIntent::Hint(ReadHint::Announce));
            scan.flush(&mut session);
        }

        let subscriber = scan.subscribing_child();
        let mut session = subscriber.session();
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch_retained(page, true);
        let batch = builder.submit_into(&mut session, FetchPriority::Normal);
        assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
        owner.clear();
        assert!(
            !io.has_live_io(),
            "stale dispatch tickets cannot hide latency"
        );
        subscriber.flush(&mut session);
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
        assert_eq!(io.resource_snapshot(), Default::default());
    }
}

#[test]
fn dropping_scope_wakes_owned_batch_before_dispatch() {
    for flushed in [true, false] {
        let sched = Arc::new(IoScheduler::default());
        let object = sched.register(ObjectSpec::nvme("pending", Some(128)));
        let scope = sched.scope();
        let mut session = scope.session();
        let mut builder = ReadBatchBuilder::with_capacity(2);
        for offset in [0, 64] {
            builder.add_fetch(ReadTarget::new(object, ByteRead::range(offset, 64)));
        }
        let batch = builder.submit_into(&mut session, FetchPriority::Normal);
        if flushed {
            scope.flush(&mut session);
        }

        let wakes = Arc::new(AtomicUsize::new(0));
        let waker = CountWaker::build(&wakes);
        let mut cx = Context::from_waker(&waker);
        let mut wait = pin!(batch.wait());
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        drop(session);
        if flushed {
            assert_eq!(wakes.load(Ordering::SeqCst), 0);
        }
        drop(scope);
        assert_eq!(wakes.load(Ordering::SeqCst), 1);
        assert!(matches!(
            wait.poll(&mut cx),
            Poll::Ready(Err(err)) if err.to_string().contains("cancelled")
        ));
        assert_eq!(sched.take_reads(2, &mut Vec::new()), 0);
    }
}

#[test]
fn release_or_clear_cancels_only_withdrawing_scope_on_shared_read() {
    for clear in [false, true] {
        let sched = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
        let object = sched.register(ObjectSpec::nvme("shared", Some(64)));
        let target = ReadTarget::new(object, ByteRead::range(0, 64));
        let intent = IoIntent::Fetch(FetchPriority::Normal);
        let scope = sched.scope();
        let mut session = scope.session();
        let request = session.submit(target, intent);
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch_retained(target, true);
        let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
        let mut issued = Vec::new();
        assert_eq!(sched.take_reads(1, &mut issued), 1);
        let id = issued[0].id;

        let sibling = sched.scope();
        let mut other = sibling.session();
        let survivor = other.submit(target, intent);
        sibling.flush(&mut other);
        let waiter = scope.inbox_waiter(&mut session);
        if clear {
            scope.clear();
        } else {
            session.release(target);
            scope.flush(&mut session);
        }
        assert!(waiter.has_advanced());
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        let mut done = Vec::new();
        assert_eq!(session.poll_completions(&mut done), 1);
        assert_eq!(done[0].request_id, request);
        assert!(done[0].result.is_err());
        scope.clear();
        assert!(!sched.retire_if_unused(id));
        assert_eq!(sched.in_flight_bytes(), 64);
        assert_eq!(other.poll_completions(&mut done), 0);

        let bytes = BufferHandle::new_host(ByteBuffer::from(vec![9; 64]));
        sched.complete(id, Ok(PhysicalReadResult::new(bytes, None)));
        assert_eq!(sched.in_flight_bytes(), 0);
        assert_eq!(session.poll_completions(&mut done), 0);
        done.clear();
        assert_eq!(other.poll_completions(&mut done), 1);
        assert_eq!(done[0].request_id, survivor);
        assert!(done[0].result.is_ok());
    }
}

#[test]
fn release_suffix_after_length_discovery_withdraws_both_representations() {
    for size in [128, (1 << 24) + 64] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::new(256, 3), None));
        let object = scheduler.register(ObjectSpec::nvme("discover", None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let target = ReadTarget::new(object, ByteRead::suffix(64));
        let fetch = IoIntent::Fetch(FetchPriority::Normal);
        let tail = session.submit(target, fetch);
        scope.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        let old = reads.remove(0).id;
        let header = session.submit(ReadTarget::new(object, ByteRead::range(0, 64)), fetch);
        scope.flush(&mut session);
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        let buffer = BufferHandle::new_host(ByteBuffer::from(vec![1; 64]));
        scheduler.complete(
            reads.remove(0).id,
            Ok(PhysicalReadResult::new(buffer, Some(size))),
        );
        let resolved = session.submit(target, fetch);
        scope.flush(&mut session);
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        assert!(matches!(reads[0].read, ByteRead::Range { .. }));
        session.release(target);
        scope.flush(&mut session);
        let mut responses = Vec::new();
        assert_eq!(session.poll_completions(&mut responses), 3);
        for id in [header, tail, resolved] {
            assert!(
                responses
                    .iter()
                    .any(|done| done.request_id == id && done.result.is_ok() == (id == header))
            );
        }
        for id in [old, reads[0].id] {
            assert!(scheduler.retire_if_unused(id));
            scheduler.complete(id, Err(Arc::new(vortex_error::vortex_err!("cancelled"))));
        }
        assert_eq!(scheduler.in_flight_reads(), 0);
    }
}

#[test]
fn unregistering_the_last_queued_object_wakes_a_parked_driver() {
    let scheduler = Arc::new(IoScheduler::default());
    let object = scheduler.register(ObjectSpec::nvme("waiting", Some(64)));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let _ = session.submit(
        ReadTarget::new(object, ByteRead::range(0, 64)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    scope.flush(&mut session);
    let waiter = scheduler.driver_waiter();
    assert!(scheduler.unregister(object));
    assert!(waiter.has_advanced());
    assert!(!scheduler.has_pending_io());
}
