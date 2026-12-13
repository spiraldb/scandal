//! Read identity survives changes of subscriber, placement and driver.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::vortex_err;

use super::Host;
use crate::budget::SegmentBudget;
use crate::io::{
    ByteRead, DeviceId, IoIntent, IoLimits, IoScheduler, MemoryPlacement, ObjectIdentity,
    ObjectSpec, Priority, ReadBatchBuilder, ReadBatchStep, ReadResult, ReadTarget,
};

#[test]
fn placement_is_conserved_across_reversed_completion_and_consumer_drop() {
    let devices = [DeviceId(0), DeviceId(1 << 22), DeviceId(u32::MAX)];
    let budget = SegmentBudget::new(1024);
    for &id in &devices {
        budget.set_device_limit(id, 32);
    }
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("placement"),
        8,
        None,
        Some(32),
    ));
    let target = ReadTarget::new(object, ByteRead::range(0, 32));
    let scope = io.scope();
    for &id in &devices {
        let mut session = scope.session();
        let placement = MemoryPlacement::Device(id);
        let _ = session.submit_placed(target, IoIntent::Fetch(Priority::Demand), placement);
        let mut b = ReadBatchBuilder::default();
        b.add_fetch_placed(target, placement);
        let batch = scope.submit_batch(&mut session, b, Priority::Demand);
        drop(session);
        assert_eq!(io.admission().queued_reads, 1);
        drop(batch);
        assert!(!io.has_live_io());
        assert!(!io.has_pending_io());
    }
    let mut b = ReadBatchBuilder::default();
    for id in devices {
        b.add_fetch_placed(target, MemoryPlacement::Device(id));
    }
    let batch = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(3, &mut reads), 3);
    for id in devices {
        assert_eq!(budget.device_in_use_bytes(id), 32);
    }
    for read in reads.into_iter().rev() {
        let id = read.placement.device_id().expect("device");
        let value = devices.iter().position(|&d| d == id).unwrap() as u8;
        io.complete(
            read.id,
            Ok(ReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(value, 32)),
                None,
            )),
        );
        assert_eq!(budget.device_in_use_bytes(id), 0);
    }
    let entries = batch.take_entries().expect("placed results");
    assert_eq!(entries.len(), devices.len());
    for (index, ((key, placement), buffer)) in entries.into_iter().enumerate() {
        assert_eq!(placement, MemoryPlacement::Device(devices[index]));
        assert_eq!(key, target);
        assert_eq!(buffer.as_host_opt().unwrap().as_slice(), &[index as u8; 32]);
    }
    assert!(!io.has_pending_io());
}

#[test]
fn a_scoped_drain_can_dispatch_an_independent_seed_during_global_admission() {
    let host = Arc::new(Host::default());
    let budget = SegmentBudget::new(1024).with_accountant(host.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("concurrent"),
        2,
        None,
        Some(64),
    ));
    let scope = io.scope();
    let mut session = scope.session();
    let mut peer = scope.session();
    let target = |offset| ReadTarget::new(object, ByteRead::range(offset, 32));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(target(0));
    let first = scope.submit_batch(&mut session, b, Priority::Demand);
    let id = peer.submit(target(32), IoIntent::Fetch(Priority::Demand));
    scope.flush(&mut peer);
    let other = io.clone();
    let peer_id = peer.id();
    let (tx, rx) = mpsc::channel();
    *host.on_grant.lock() = Some(Box::new(move || {
        let mut reads = Vec::new();
        assert_eq!(other.take_reads_for_session(peer_id, 1, &mut reads), 1);
        tx.send(reads.pop().unwrap()).unwrap();
    }));
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    let second = rx.try_recv().unwrap();
    assert_eq!(second.read, target(32).read);
    assert_eq!(reads[0].read, target(0).read);
    assert!(!io.has_formable_io());
    for read in [second, reads.pop().unwrap()] {
        io.complete(read.id, Err(Arc::new(vortex_err!("injected"))));
    }
    let mut inbox = Vec::new();
    assert_eq!(peer.poll_completions(&mut inbox), 1);
    assert_eq!(inbox[0].request_id, id);
    assert!(matches!(first.poll(), ReadBatchStep::Ready(Err(_))));
    assert_eq!(host.charged.load(Ordering::Acquire), 0);
}

#[test]
fn a_replenished_stripe_cannot_starve_a_scoped_pioneer() {
    for priority in [Priority::Pioneer, Priority::Demand] {
        let io = Arc::new(IoScheduler::default());
        let object = io.register(ObjectSpec::new(
            ObjectIdentity::named("rotating"),
            2,
            None,
            None,
        ));
        let scope = io.scope();
        let mut session = scope.session();
        let target = |offset| ReadTarget::new(object, ByteRead::range(offset, 32));
        let mut reads = Vec::new();
        let _ = session.submit(target(0), IoIntent::Fetch(priority));
        let _ = session.submit(target(1 << 22), IoIntent::Fetch(priority));
        scope.flush(&mut session);
        for i in 0..2 {
            assert_eq!(io.take_reads_for_session(session.id(), 1, &mut reads), 1);
            let read = reads.pop().unwrap();
            assert_eq!(read.read, target(i << 22).read);
            io.complete(read.id, Err(Arc::new(vortex_err!("injected"))));
            let _ = session.submit(target(0), IoIntent::Fetch(priority));
            scope.flush(&mut session);
        }
        drop(session);
        assert!(!io.has_pending_io());
    }
}
