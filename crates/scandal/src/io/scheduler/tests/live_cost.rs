//! A disappeared interest must leave neither cost nor authority behind.
use bytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Wake, Waker};

use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::vortex_err;

use super::Host;
use crate::budget::SegmentBudget;
use crate::io::{
    ByteRead, DeviceId, DispatchPriority, FetchPriority, IoIntent, IoLimits, IoRequest,
    IoScheduler, MemoryPlacement, ObjectSpec, PhysicalReadResult, ReadBatchBuilder, ReadBatchStep,
    ReadHint, ReadTarget,
};

#[test]
fn withdrawn_alignment_cannot_enlarge_a_transfer_even_during_funding() {
    for scoped in [true, false] {
        for during_funding in [true, false] {
            let host = Arc::new(Host::default());
            let budget = SegmentBudget::new(1024).with_accountant(host.clone());
            let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
            let scope = io.scope();
            let mut session = scope.session();
            let object = io.register(ObjectSpec::nvme("aligned", Some(16)));
            let target = |offset| ReadTarget::new(object, ByteRead::range(offset, 4));
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(target(7));
            b.add_fetch(target(11));
            let live = scope.submit_batch(&mut session, b, FetchPriority::Normal);
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(target(7).with_alignment(Alignment::new(8)));
            let departing = scope.submit_batch(&mut session, b, FetchPriority::Normal);
            if during_funding {
                *host.on_grant.lock() = Some(Box::new(move || drop(departing)));
            } else {
                drop(departing);
            }
            let mut reads = Vec::new();
            let take = |reads: &mut Vec<_>| {
                if scoped {
                    io.take_reads_for_session(session.id(), 2, reads)
                } else {
                    io.take_reads(2, reads)
                }
            };
            if during_funding {
                assert_eq!(take(&mut reads), 0);
                assert_eq!(host.charged.load(Ordering::Relaxed), 0);
            }
            assert_eq!(take(&mut reads), 1);
            assert_eq!(reads[0].read, ByteRead::range(7, 8));
            assert_eq!(host.charged.load(Ordering::Relaxed), 8);
            io.complete(
                reads[0].id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(8, 8)),
                    None,
                )),
            );
            assert!(matches!(live.poll(), ReadBatchStep::Ready(Ok(b)) if b.len() == 2));
            assert_eq!(host.charged.load(Ordering::Relaxed), 0);
        }
    }
}

struct DrainOnDrop(Arc<Drain>);
impl AsRef<[u8]> for DrainOnDrop {
    fn as_ref(&self) -> &[u8] {
        &[42; 32]
    }
}
impl Drop for DrainOnDrop {
    fn drop(&mut self) {
        self.0.clone().wake();
    }
}

struct Drain(Arc<IoScheduler>);
impl Wake for Drain {
    fn wake(self: Arc<Self>) {
        let mut reads = Vec::new();
        assert_eq!(self.0.take_reads(1, &mut reads), 1);
        assert_eq!(reads[0].read, ByteRead::range(32, 32));
        self.0.complete(
            reads[0].id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(5, 32)),
                None,
            )),
        );
    }
}

#[test]
fn neither_orphan_notifications_nor_backing_release_can_coalesce_dead_hints() {
    for completed in [true, false] {
        let io = Arc::new(IoScheduler::new(IoLimits::new(128, 2), None));
        let scope = io.scope();
        let mut session = scope.session();
        let first = io.register(ObjectSpec::nvme("first", Some(32)));
        let second = io.register(ObjectSpec::nvme("second", Some(64)));
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(ReadTarget::new(first, ByteRead::range(0, 32)));
        b.add_announce(ReadTarget::new(second, ByteRead::range(0, 32)));
        let batch = scope.submit_batch(&mut session, b, FetchPriority::Normal);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(1, &mut reads), 1);
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(ReadTarget::new(second, ByteRead::range(32, 32)));
        let other = scope.submit_batch(&mut session, b, FetchPriority::Normal);
        let drain = Arc::new(Drain(io.clone()));
        let _registration = if completed {
            let bytes = ByteBuffer::from(Bytes::from_owner(DrainOnDrop(drain)));
            io.complete(
                reads[0].id,
                Ok(PhysicalReadResult::new(BufferHandle::new_host(bytes), None)),
            );
            assert!(batch.is_ready());
            None
        } else {
            io.driver_waiter().register_scoped(Waker::from(drain))
        };
        drop(batch);
        assert!(matches!(other.poll(), ReadBatchStep::Ready(Ok(_))));
        if !completed {
            assert!(io.retire_if_unused(reads[0].id));
            io.complete(reads[0].id, Err(Arc::new(vortex_err!("cancelled"))));
        }
        assert_eq!(io.in_flight_bytes(), 0);
    }
}

#[test]
fn conflicting_length_is_terminal_even_with_a_speculative_neighbor() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let object = io.register(ObjectSpec::nvme("conflict", Some(128)));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(object, ByteRead::range(0, 32)));
    b.add_announce(ReadTarget::new(object, ByteRead::range(32, 32)));
    let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    assert_eq!(reads[0].read.len(), 64);
    io.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(1, 64)),
            Some(256),
        )),
    );
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
    assert_eq!(io.take_reads(1, &mut reads), 0);
}

#[test]
fn discovery_never_retains_unreachable_or_short_suffix_bytes() {
    let device = DeviceId(0);
    for (placement, extent, len, cache) in [
        (MemoryPlacement::Host, Some(128), 16, 0),
        (MemoryPlacement::Host, Some(128), 64, 64),
        (MemoryPlacement::Host, None, 64, 0),
        (MemoryPlacement::Host, Some((1 << 24) + 64), 64, 0),
        (MemoryPlacement::Device(device), Some(128), 64, 0),
    ] {
        let budget = SegmentBudget::new(1024).with_device_limit(device, 1024);
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let scope = io.scope();
        let object = io.register(ObjectSpec::nvme("discovery", None));
        let mut b = ReadBatchBuilder::default();
        let target = ReadTarget::new(object, ByteRead::suffix(64));
        b.add_fetch_placed_opts(target, placement, true);
        let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(1, &mut reads), 1);
        io.complete(
            reads[0].id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(1, len).aligned(reads[0].read.alignment())),
                extent,
            )),
        );
        assert_eq!(
            matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))),
            len == 64 && placement.is_host()
        );
        assert_eq!(io.resource_snapshot().reclaimable_host_bytes, cache);
        assert_eq!(budget.device_resident_bytes(device), 0);
        if cache > 0 {
            let mut again = ReadBatchBuilder::default();
            again.add_fetch(target);
            let hit = scope.submit_batch(&mut scope.session(), again, FetchPriority::Normal);
            assert!(matches!(hit.poll(), ReadBatchStep::Ready(Ok(_))));
            assert_eq!(io.take_reads(1, &mut reads), 0);
            let mut session = scope.session();
            session.release(ReadTarget::new(object, ByteRead::range(64, 64)));
            scope.flush(&mut session);
            assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 0);
        }
        drop(scope);
        assert_eq!(budget.resident_bytes(), 0);
    }
}

#[test]
fn repricing_a_provisional_offer_does_not_restore_the_departed_ticket() {
    for scoped in [true, false] {
        let host = Arc::new(Host::default());
        let budget = SegmentBudget::new(1024).with_accountant(host.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
        let scope = io.scope();
        let mut session = scope.session();
        let object = io.register(ObjectSpec::nvme("ticket", Some(32)));
        let submit = |session: &mut crate::io::IoSession, priority| {
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(ReadTarget::new(object, ByteRead::range(0, 32)));
            scope.submit_batch(session, b, priority)
        };
        let live = submit(&mut session, FetchPriority::Normal);
        for _ in 0..32 {
            drop(submit(&mut session, FetchPriority::Pioneer));
            assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
        }
        let pioneer = submit(&mut session, FetchPriority::Pioneer);
        let take = |out: &mut Vec<_>| {
            if scoped {
                io.take_reads_for_session(session.id(), 1, out)
            } else {
                io.take_reads(1, out)
            }
        };
        *host.on_grant.lock() = Some(Box::new(move || drop(pioneer)));
        let mut reads = Vec::new();
        assert_eq!(take(&mut reads), 0);
        assert_eq!(host.charged.load(Ordering::Relaxed), 0);
        assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
        assert_eq!(take(&mut reads), 1);
        assert_eq!(reads[0].priority, DispatchPriority::Demand);
        assert!(!io.has_formable_io());
        io.complete(reads[0].id, Err(Arc::new(vortex_err!("injected"))));
        assert!(matches!(live.poll(), ReadBatchStep::Ready(Err(_))));
        assert_eq!(host.charged.load(Ordering::Relaxed), 0);
        assert!(!io.has_pending_io());
    }
}

#[test]
fn a_priority_change_reorders_a_queued_stripe_without_a_cleanup_drain() {
    for demote in [false, true] {
        for scoped in [false, true] {
            let io = Arc::new(IoScheduler::default());
            let scope = io.scope();
            let mut session = scope.session();
            let first = io.register(ObjectSpec::nvme("first", Some(32)));
            let second = io.register(ObjectSpec::nvme("second", Some(32)));
            let mut submit = |object, priority| {
                let mut b = ReadBatchBuilder::default();
                b.add_fetch(ReadTarget::new(object, ByteRead::range(0, 32)));
                scope.submit_batch(&mut session, b, priority)
            };
            let first_batch = submit(first, FetchPriority::Normal);
            let second_batch = submit(second, FetchPriority::Normal);
            let mut promoted = Some(submit(second, FetchPriority::Pioneer));
            if demote {
                drop(promoted.take());
            }
            let mut reads = Vec::new();
            if scoped {
                assert_eq!(io.take_reads_for_session(session.id(), 1, &mut reads), 1);
            } else {
                assert_eq!(io.take_reads(1, &mut reads), 1);
            }
            assert_eq!(reads[0].object, if demote { first } else { second });
            drop((first_batch, second_batch, promoted));
            assert!(!io.has_formable_io());
            assert!(io.retire_if_unused(reads[0].id));
            io.complete(reads[0].id, Err(Arc::new(vortex_err!("retired"))));
            assert!(!io.has_pending_io());
        }
    }
}

#[test]
fn a_callback_publishing_into_a_global_drain_does_not_leave_false_readiness() {
    let host = Arc::new(Host::default());
    let budget = SegmentBudget::new(1024).with_accountant(host.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let scope = Arc::new(io.scope());
    let object = io.register(ObjectSpec::nvme("reenter", Some(64)));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(object, ByteRead::range(0, 32)));
    let first = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
    let other = scope.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    *host.on_grant.lock() = Some(Box::new(move || {
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(ReadTarget::new(object, ByteRead::range(32, 32)));
        let batch = other.submit_batch(&mut other.session(), b, FetchPriority::Normal);
        tx.send(batch).expect("handoff");
    }));
    let mut reads = Vec::new();
    let driver = io.driver_waiter();
    assert_eq!(io.take_reads(2, &mut reads), 1);
    let second = rx.try_recv().expect("reentrant batch");
    assert!(driver.has_advanced());
    assert!(io.has_formable_io());
    assert_eq!(io.take_reads(2, &mut reads), 1);
    assert_eq!(reads.len(), 2);
    assert!(!io.has_formable_io());
    for read in reads {
        io.complete(
            read.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(7, 32)),
                None,
            )),
        );
    }
    assert!(!io.has_pending_io());
    for batch in [first, second] {
        assert!(matches!(batch.poll(),ReadBatchStep::Ready(Ok(values)) if values.len()==1));
    }
    assert_eq!(host.charged.load(Ordering::Acquire), 0);
}

#[test]
fn explicit_eof_release_closes_original_suffixes_before_late_completion() {
    for total in [32, 128, (1 << 24) + 64] {
        let io = Arc::new(IoScheduler::default());
        let scope = io.scope();
        let mut session = scope.session();
        let object = io.register(ObjectSpec::nvme("eof", None));
        let target = |read| ReadTarget::new(object, read);
        let submit = |session: &mut crate::io::IoSession, read| {
            let mut b = ReadBatchBuilder::default();
            b.add_fetch_retained(target(read), true);
            scope.submit_batch(session, b, FetchPriority::Normal)
        };
        let a = submit(&mut session, ByteRead::suffix(64));
        let b = submit(&mut session, ByteRead::suffix(96));
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(2, &mut reads), 2);
        let header = submit(&mut session, ByteRead::range(0, 8));
        assert_eq!(io.take_reads(1, &mut reads), 1);
        io.complete(
            reads.pop().unwrap().id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(7, 8)),
                Some(total),
            )),
        );
        assert!(matches!(header.poll(), ReadBatchStep::Ready(Ok(_))));
        session.release(target(ByteRead::range(
            total.saturating_sub(64),
            total.min(64) as u32,
        )));
        scope.flush(&mut session);
        assert!(matches!(a.poll(), ReadBatchStep::Ready(Err(_))));
        assert_eq!(b.is_ready(), total <= 64);
        if total <= 64 {
            assert!(matches!(b.poll(), ReadBatchStep::Ready(Err(_))));
        }
        drop(b);
        for read in reads {
            assert!(io.retire_if_unused(read.id));
            io.complete(read.id, Err(Arc::new(vortex_err!("late"))));
        }
        assert!(!io.has_pending_io());
        drop(scope);
        assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 0);
    }
}

#[test]
fn a_declined_prefetch_cannot_be_reactivated_by_departing_demand() {
    for owned in [true, false] {
        let budget = SegmentBudget::new(100).with_host_io_reservation(true);
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let scope = io.scope();
        let mut session = scope.session();
        let object = io.register(ObjectSpec::nvme("prefetch", Some(48)));
        let target = ReadTarget::new(object, ByteRead::range(0, 48));
        let _ahead = if owned {
            Some(crate::io::scheduler::ReadAheadLease::stage(
                &io,
                &mut session,
                &[IoRequest::new(target, IoIntent::Hint(ReadHint::Prefetch))],
            ))
        } else {
            let _ = session.submit(target, IoIntent::Hint(ReadHint::Prefetch));
            None
        };
        scope.flush(&mut session);
        let active = budget.try_force_acquire(50).expect("pressure");
        assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
        drop(active);
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(target);
        drop(scope.submit_batch(&mut session, b, FetchPriority::Normal));
        assert!(!io.has_formable_io());
        assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
    }
}
