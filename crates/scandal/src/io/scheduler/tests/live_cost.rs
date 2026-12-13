//! A disappeared interest must leave neither cost nor authority behind.
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Wake, Waker};

use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::vortex_err;

use super::Host;
use crate::budget::SegmentBudget;
use crate::io::{
    ByteRead, IoLimits, IoScheduler, ObjectSpec, Priority, ReadBatchBuilder, ReadBatchStep,
    ReadResult, ReadTarget,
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
            let live = scope.submit_batch(&mut session, b, Priority::Demand);
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(target(7).with_alignment(Alignment::new(8)));
            let departing = scope.submit_batch(&mut session, b, Priority::Demand);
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
                Ok(ReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(8, 8)),
                    None,
                )),
            );
            assert!(matches!(live.poll(),ReadBatchStep::Ready(Ok(b)) if b.len()==2));
            assert_eq!(host.charged.load(Ordering::Relaxed), 0);
        }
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
            Ok(ReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(5, 32)),
                None,
            )),
        );
    }
}

#[test]
fn orphan_notifications_cannot_coalesce_a_dead_hint() {
    let io = Arc::new(IoScheduler::new(IoLimits::new(128, 2), None));
    let scope = io.scope();
    let mut session = scope.session();
    let first = io.register(ObjectSpec::nvme("first", Some(32)));
    let second = io.register(ObjectSpec::nvme("second", Some(64)));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(first, ByteRead::range(0, 32)));
    b.add_announce(ReadTarget::new(second, ByteRead::range(0, 32)));
    let batch = scope.submit_batch(&mut session, b, Priority::Demand);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(second, ByteRead::range(32, 32)));
    let other = scope.submit_batch(&mut session, b, Priority::Demand);
    let _registration = io
        .driver_waiter()
        .register_scoped(Waker::from(Arc::new(Drain(io.clone()))))
        .expect("park");
    drop(batch);
    assert!(matches!(other.poll(), ReadBatchStep::Ready(Ok(_))));
    assert!(io.retire_if_unused(reads[0].id));
    io.complete(reads[0].id, Err(Arc::new(vortex_err!("cancelled"))));
    assert_eq!(io.in_flight_bytes(), 0);
}

#[test]
fn conflicting_length_is_terminal_even_with_a_speculative_neighbor() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let object = io.register(ObjectSpec::nvme("conflict", Some(128)));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(object, ByteRead::range(0, 32)));
    b.add_announce(ReadTarget::new(object, ByteRead::range(32, 32)));
    let batch = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    assert_eq!(reads[0].read.len(), 64);
    io.complete(
        reads[0].id,
        Ok(ReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(1, 64)),
            Some(256),
        )),
    );
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
    assert_eq!(io.take_reads(1, &mut reads), 0);
}

#[test]
fn discovery_never_retains_unreachable_or_short_suffix_bytes() {
    for len in [16, 64] {
        let io = Arc::new(IoScheduler::default());
        let scope = io.scope();
        let object = io.register(ObjectSpec::nvme("discovery", None));
        let mut b = ReadBatchBuilder::default();
        b.add_fetch_retained(ReadTarget::new(object, ByteRead::suffix(64)), true);
        let batch = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(1, &mut reads), 1);
        io.complete(
            reads[0].id,
            Ok(ReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(1, len)),
                Some((1 << 24) + 64),
            )),
        );
        assert_eq!(
            matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))),
            len == 64
        );
        assert_eq!(io.admission().retained_bytes, 0);
    }
}
