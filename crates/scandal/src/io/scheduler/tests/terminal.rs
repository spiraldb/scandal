//! Observe the external scheduling and accounting boundary during retirement.

use crate::io::MemoryPlacement;
use crate::io::read_batch::ReadBatch;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::vortex_err;

use super::IoScheduler;
use crate::budget::SegmentBudget;
use crate::io::{
    ByteRead, DispatchPriority, FetchPriority, IoLimits, ObjectSpec, PhysicalReadResult,
    ReadBatchBuilder, ReadBatchStep, ReadTarget,
};

struct CheckClosed {
    scheduler: Arc<IoScheduler>,
    woke: AtomicBool,
}

impl Wake for CheckClosed {
    fn wake(self: Arc<Self>) {
        assert!(!self.scheduler.has_live_io());
        assert_eq!(self.scheduler.take_reads(1, &mut Vec::new()), 0);
        self.woke.store(true, Ordering::Release);
    }
}

#[test]
fn cancellation_and_read_error_close_the_wave_before_callbacks() {
    for event in ["scope", "release", "transport", "budget", "short"] {
        let budget = SegmentBudget::new(1024);
        let io = Arc::new(IoScheduler::new(IoLimits::new(64, 1), Some(budget.clone())));
        let scope = io.scope();
        let mut session = scope.session();
        let mut b = ReadBatchBuilder::with_capacity(2);
        let target = |name| {
            ReadTarget::new(
                io.register(ObjectSpec::nvme(name, Some(32))),
                ByteRead::range(0, 32),
            )
        };
        let first = target("first");
        b.add_fetch_retained(first, event == "short");
        b.add_fetch(target("second"));
        let batch = scope.submit_batch(&mut session, b, FetchPriority::Normal);
        let mut reads = Vec::new();
        let waiter = match event {
            "scope" => batch.waiter().unwrap_or_else(|| unreachable!()),
            "release" => io.driver_waiter(),
            _ => {
                assert_eq!(io.take_reads(1, &mut reads), 1);
                if matches!(event, "budget" | "short") {
                    budget.waiter()
                } else {
                    io.driver_waiter()
                }
            }
        };
        let wake = Arc::new(CheckClosed {
            scheduler: Arc::clone(&io),
            woke: AtomicBool::new(false),
        });
        let _subscription = waiter
            .register_scoped(Waker::from(Arc::clone(&wake)))
            .expect("park");
        match event {
            "scope" => scope.clear(),
            "release" => {
                session.release(first);
                scope.flush(&mut session);
            }
            "short" => io.complete(
                reads[0].id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(1, 16)),
                    None,
                )),
            ),
            _ => io.complete(reads[0].id, Err(Arc::new(vortex_err!("read failed")))),
        }
        assert!(wake.woke.load(Ordering::Acquire), "{event}");
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        assert_eq!(io.in_flight_bytes(), 0);
    }
}

#[test]
fn a_subscriber_can_request_alignment_but_cannot_enlarge_a_read() {
    for scoped in [true, false] {
        let io = Arc::new(IoScheduler::default());
        let scope = io.scope();
        let mut owner = scope.session();
        let child = scope.subscribing_child();
        let mut passive = child.session();
        let obj = io.register(ObjectSpec::nvme("passive", Some(64)));
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 32)));
        let sponsor = scope.submit_batch(&mut owner, b, FetchPriority::Normal);
        let align = Alignment::new(8);
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(ReadTarget::new(obj, ByteRead::range_aligned(0, 32, align)));
        b.add_announce(ReadTarget::new(obj, ByteRead::range(32, 32)));
        let joined = child.submit_batch(&mut passive, b, FetchPriority::Normal);
        let mut reads = Vec::new();
        let count = if scoped {
            io.take_reads_for_session(owner.id(), 1, &mut reads)
        } else {
            io.take_reads(1, &mut reads)
        };
        assert_eq!(count, 1);
        assert_eq!(reads[0].read.len(), 32);
        let bytes = ByteBuffer::full(17, 33).slice(1..33);
        let buffer = BufferHandle::new_host(bytes);
        assert!(!buffer.is_aligned_to(align));
        io.complete(reads[0].id, Ok(PhysicalReadResult::new(buffer, None)));
        assert!(matches!(sponsor.poll(), ReadBatchStep::Ready(Ok(_))));
        let ReadBatchStep::Ready(Ok(buf)) = joined.poll() else {
            unreachable!()
        };
        assert!(buf[0].is_aligned_to(align));
        assert_eq!(buf[0].as_host().as_slice(), &[17; 32]);
    }
}

#[test]
fn a_cached_transfer_belongs_only_to_retaining_targets() {
    for count in [1, 2] {
        let budget = SegmentBudget::new(1024);
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let scope = io.scope();
        let mut owner = scope.session();
        let other = io.scope();
        let mut peer = other.session();
        let obj = io.register(ObjectSpec::nvme("retention", Some(64)));
        let target = |i: u64| ReadTarget::new(obj, ByteRead::range(i * 32, 32));
        let mut b = ReadBatchBuilder::default();
        for i in 0..count {
            b.add_fetch_retained(target(i), true);
        }
        let sponsor = scope.submit_batch(&mut owner, b, FetchPriority::Normal);
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(target(0));
        let joined = other.submit_batch(&mut peer, b, FetchPriority::Normal);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(2, &mut reads), 1);
        let size = 32 * count as usize;
        let bytes = BufferHandle::new_host(ByteBuffer::full(1, size));
        io.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
        assert!(matches!(sponsor.poll(), ReadBatchStep::Ready(Ok(_))));
        assert!(matches!(joined.poll(), ReadBatchStep::Ready(Ok(_))));
        for i in 0..count {
            assert_eq!(budget.resident_bytes(), size);
            assert_eq!(io.resource_snapshot().reclaimable_host_bytes, size);
            owner.release(target(i));
            scope.flush(&mut owner);
        }
        assert_eq!(budget.resident_bytes(), 0);
        assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 0);
    }
}

#[test]
fn suffix_ownership_survives_a_conflicting_length_report() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let mut session = scope.session();
    let obj = io.register(ObjectSpec::nvme("immutable", Some(128)));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 8)));
    let first = scope.submit_batch(&mut session, b, FetchPriority::Normal);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(obj, ByteRead::suffix(16)));
    let suffix = scope.submit_batch(&mut session, b, FetchPriority::Normal);
    let bytes = BufferHandle::new_host(ByteBuffer::full(0, 8));
    io.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, Some(256))));
    drop(suffix);
    assert!(!io.has_live_io());
    assert_eq!(io.take_reads(1, &mut reads), 0);
    assert!(matches!(first.poll(), ReadBatchStep::Ready(Err(_))));
}

/// Model a failed mixed span, the isolated replacement, and a duplicate
/// acknowledgement using only operations visible to the transport.
#[test]
fn retry_needs_a_sponsor_but_issued_bytes_survive_its_departure() {
    for abandon_at in 0..=3 {
        for short in [false, true] {
            let budget = SegmentBudget::new(1024);
            let io = Arc::new(IoScheduler::new(IoLimits::new(64, 1), Some(budget.clone())));
            let scope = io.scope();
            let mut owner = scope.session();
            let join = scope.subscribing_child();
            let mut peer = join.session();
            let obj = io.register(ObjectSpec::nvme("mixed", Some(64)));
            let page = ReadTarget::new(obj, ByteRead::range(32, 32));
            let mut builder = ReadBatchBuilder::default();
            builder.add_fetch_retained(page, true);
            builder.add_announce(ReadTarget::new(obj, ByteRead::range(0, 32)));
            let mut sponsor = Some(scope.submit_batch(&mut owner, builder, FetchPriority::Normal));
            let mut listener = ReadBatchBuilder::default();
            let align = Alignment::new(8);
            listener.add_fetch(page.with_alignment(align));
            let passive = join.submit_batch(&mut peer, listener, FetchPriority::Normal);
            let mut reads = Vec::new();
            assert_eq!(io.take_reads(2, &mut reads), 1);
            assert_eq!(reads[0].read, ByteRead::range(0, 64));
            let check = |active, cache, resident| {
                assert_eq!(io.in_flight_bytes(), active);
                assert_eq!(io.in_flight_reads(), usize::from(active != 0));
                assert_eq!(budget.active_bytes(), active);
                assert_eq!(io.resource_snapshot().reclaimable_host_bytes, cache);
                assert_eq!(budget.resident_bytes(), resident);
            };
            check(64, 0, 0);
            if abandon_at == 0 {
                drop(sponsor.take());
            }
            let failed = if short {
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(3, 16)),
                    None,
                ))
            } else {
                Err(Arc::new(vortex_err!("neighbor failed")))
            };
            io.complete(reads[0].id, failed);
            check(0, 0, 0);
            if abandon_at == 1 {
                drop(sponsor.take());
            }
            if abandon_at < 2 {
                assert!(matches!(passive.poll(), ReadBatchStep::Ready(Err(_))));
                assert_eq!(io.take_reads(1, &mut reads), 0);
                assert!(!io.has_live_io());
                continue;
            }
            assert_eq!(io.take_reads(1, &mut reads), 1);
            assert_eq!(reads[1].read, page.read);
            assert_ne!(reads[1].id, reads[0].id);
            if abandon_at == 2 {
                drop(sponsor.take());
            }
            assert!(!io.retire_if_unused(reads[1].id));
            io.complete(reads[0].id, Err(Arc::new(vortex_err!("duplicate"))));
            check(32, 0, 0);
            let bytes = ByteBuffer::copy_from_preferred_aligned([9; 33], align, None)
                .slice_unaligned(1..33);
            io.complete(
                reads[1].id,
                Ok(PhysicalReadResult::new(BufferHandle::new_host(bytes), None)),
            );
            let ReadBatchStep::Ready(Ok(output)) = passive.poll() else {
                panic!("missing shared delivery")
            };
            assert!(output[0].is_aligned_to(align));
            assert_eq!(output[0].as_host().as_slice(), &[9; 32]);
            assert!(!io.has_live_io());
            if let Some(sponsor) = sponsor {
                assert!(matches!(sponsor.poll(), ReadBatchStep::Ready(Ok(_))));
                check(0, 32, 64);
                owner.release(page);
                scope.flush(&mut owner);
            }
            check(0, 0, 32);
            drop(output);
            check(0, 0, 0);
        }
    }
}

#[test]
fn a_speculative_subscriber_can_share_but_cannot_fund_a_second_attempt() {
    for withdraw in [false, true] {
        let io = Arc::new(IoScheduler::default());
        let obj = io.register(ObjectSpec::nvme("retry", Some(64)));
        let scope = io.scope();
        let key = ReadTarget::new(obj, ByteRead::range(32, 32));
        let mut required = ReadBatchBuilder::default();
        required.add_fetch(key);
        required.add_announce(ReadTarget::new(obj, ByteRead::range(0, 32)));
        let mut owner =
            Some(scope.submit_batch(&mut scope.session(), required, FetchPriority::Normal));
        let optional = scope.speculative_child();
        let mut subscriber = ReadBatchBuilder::default();
        subscriber.add_fetch(key);
        let listener =
            optional.submit_batch(&mut optional.session(), subscriber, FetchPriority::Normal);
        let passive_scope = scope.subscribing_child();
        let mut join = ReadBatchBuilder::default();
        join.add_fetch(key);
        let passive =
            passive_scope.submit_batch(&mut passive_scope.session(), join, FetchPriority::Normal);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(1, &mut reads), 1);
        assert_eq!(reads[0].read.len(), 64);
        io.complete(
            reads[0].id,
            Err(Arc::new(vortex_err!("failed speculative span"))),
        );
        assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
        if withdraw {
            drop(owner.take());
            assert_eq!(io.take_reads(1, &mut reads), 0);
            assert!(matches!(listener.poll(), ReadBatchStep::Ready(Err(_))));
            assert!(matches!(passive.poll(), ReadBatchStep::Ready(Err(_))));
        } else {
            assert_eq!(io.take_reads(1, &mut reads), 1);
            assert_eq!(reads[1].read, key.read);
            assert_eq!(reads[1].priority, DispatchPriority::Demand);
            let bytes = BufferHandle::new_host(ByteBuffer::full(7, 32));
            io.complete(reads[1].id, Ok(PhysicalReadResult::new(bytes, None)));
            assert!(matches!(listener.poll(), ReadBatchStep::Ready(Ok(_))));
            assert!(matches!(passive.poll(), ReadBatchStep::Ready(Ok(_))));
        }
        assert!(!io.has_live_io());
        assert!(!io.has_pending_io());
    }
}

/// The first failed subscriber must never wake a driver into dispatching
/// the second subscriber's sibling, including across cancellation scopes.
#[test]
fn shared_failure_and_group_cancellation_retire_all_consumers_before_wake() {
    for cancel_group in [true, false] {
        let io = Arc::new(IoScheduler::new(IoLimits::new(128, 3), None));
        let root = io.scope().with_cancellation_group();
        let child = root.child().child();
        let page = |name| {
            ReadTarget::new(
                io.register(ObjectSpec::nvme(name, Some(32))),
                ByteRead::range(0, 32),
            )
        };
        let shared = page("shared");
        let submit = |scope: &crate::io::IoScope, other| {
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(shared);
            b.add_fetch(page(other));
            scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal)
        };
        let first = submit(&root, "first");
        let second = submit(&child, "second");
        let mut reads = Vec::new();
        let waiter = if cancel_group {
            first.waiter().expect("pending")
        } else {
            assert_eq!(io.take_reads(1, &mut reads), 1);
            assert_eq!(reads[0].object, shared.object);
            io.driver_waiter()
        };
        let wake = Arc::new(CheckClosed {
            scheduler: io.clone(),
            woke: AtomicBool::new(false),
        });
        let _subscription = waiter
            .register_scoped(Waker::from(wake.clone()))
            .expect("park");
        if cancel_group {
            root.cancel_group();
        } else {
            io.complete(reads[0].id, Err(Arc::new(vortex_err!("shared failure"))));
        }
        assert!(wake.woke.load(Ordering::Acquire));
        for batch in [first, second] {
            assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        }
        assert_eq!(io.in_flight_bytes(), 0);
    }
}

#[test]
fn declined_seed_cannot_dispatch_its_sibling_during_the_same_drain() {
    let budget = SegmentBudget::new(1024);
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = io.scope().speculative_child();
    let target = |name, len| {
        ReadTarget::new(
            io.register(ObjectSpec::nvme(name, Some(64))),
            ByteRead::range(0, len),
        )
    };
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(target("oversized", 64));
    b.add_fetch(target("sibling", 32));
    let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
    // Both requests fit at publication. Before dispatch the remaining
    // prefetch headroom falls to 48 bytes, enough for only the sibling.
    let _pressure = budget.try_force_acquire(720).expect("concurrent use");
    assert_eq!(budget.prefetch_headroom_bytes(), 48);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 0);
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
    assert!(!io.has_live_io());
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(target("independent", 32));
    let peer = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
    assert_eq!(io.take_reads(1, &mut reads), 1);
    io.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(1, 32)),
            None,
        )),
    );
    assert!(matches!(peer.poll(), ReadBatchStep::Ready(Ok(_))));
}

#[test]
fn an_independent_poller_cannot_claim_failure_during_sibling_withdrawal() {
    for abandon in [false, true] {
        let io = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
        let scope = io.scope();
        let mut session = scope.session();
        let targets = ["issued", "queued"].map(|name| {
            ReadTarget::new(
                io.register(ObjectSpec::nvme(name, Some(32))),
                ByteRead::range(0, 32),
            )
        });
        let batch = ReadBatch::stage(
            &mut session,
            FetchPriority::Normal,
            targets
                .into_iter()
                .map(|target| (target, MemoryPlacement::Host, false)),
        );
        let sink = batch.sink();
        let mut batch = Some(batch);
        scope.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(1, &mut reads), 1);
        let issued = reads[0].id;
        let sibling = targets
            .into_iter()
            .find(|t| t.object != reads[0].object)
            .expect("other target");
        let shard = io.shard(sibling.object).expect("sibling object");
        let held = shard.sub_shards[shard.sub_shard_for_read(sibling.read)]
            .stripe_demand
            .lock();
        let driver = Arc::clone(&io);
        let completion = thread::spawn(move || {
            driver.complete(issued, Err(Arc::new(vortex_err!("read failed"))))
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while sink.is_live() {
            assert!(Instant::now() < deadline, "failure did not close the wave");
            thread::yield_now();
        }
        let ReadBatchStep::Blocked(waiter) = batch.as_ref().expect("consumer").poll() else {
            panic!("failure exposed before logical withdrawal")
        };
        let wake = Arc::new(CheckClosed {
            scheduler: io.clone(),
            woke: AtomicBool::new(false),
        });
        let _subscription = waiter
            .register_scoped(Waker::from(wake.clone()))
            .expect("park");
        if abandon {
            drop(batch.take());
        }
        assert!(!wake.woke.load(Ordering::Acquire));
        drop(held);
        completion.join().expect("driver");
        assert!(wake.woke.load(Ordering::Acquire));
        assert!(!io.has_live_io());
        if let Some(batch) = batch {
            assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        }
    }
}
