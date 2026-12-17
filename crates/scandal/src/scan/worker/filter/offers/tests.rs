use std::sync::Arc;

use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use super::Fusion;
use crate::io::scheduler::ReadAheadLease;
use crate::io::{
    ByteRead, DeviceId, FetchPriority, IoIntent, IoRequest, IoScheduler, MemoryPlacement, ObjectId,
    ObjectSpec, PhysicalReadResult, ReadTarget,
};
use crate::kernel::{LateMatCostGate, LateMaterializationMode, ObjectLatencyProfile};

fn request(object: ObjectId, start: u64, len: u32) -> IoRequest {
    IoRequest::new(
        ReadTarget::new(object, ByteRead::range(start, len)),
        IoIntent::Fetch(FetchPriority::Normal),
    )
}

#[test]
fn only_one_missing_host_range_between_filters_can_ride_along() {
    let object = ObjectId(0);
    let left = request(object, 0, 8);
    let right = request(object, 24, 8);
    let middle = request(object, 8, 16);
    let bridge = |filters: &[IoRequest]| Fusion::payload_bridge(filters, &[middle]);
    assert_eq!(bridge(&[right, left]), Some(middle));
    assert_eq!(bridge(&[left]), None);
    assert_eq!(bridge(&[left, request(object, 25, 8)]), None);
    assert_eq!(bridge(&[left, request(ObjectId(1), 24, 8)]), None);
    let device = MemoryPlacement::Device(DeviceId(0));
    assert_eq!(bridge(&[left, right.with_placement(device)]), None);
    assert_eq!(
        Fusion::payload_bridge(&[left, right], &[middle, request(object, 32, 8)]),
        None
    );
}

#[test]
fn local_bridge_competes_with_the_entire_optional_wave() {
    let gate = LateMatCostGate::new().with_max_fused_payload_bytes(1024);
    let local = ObjectLatencyProfile::nvme();
    let fits = |gate: LateMatCostGate, profile, ppm, bytes, free| {
        gate.allows_payload_bridge(profile, ppm, bytes, 8, free)
    };
    assert!(fits(gate, local, 20_000, 1024, 16384));
    assert!(!fits(gate, local, 20_000, 1024, 16383));
    assert!(!fits(gate, local, 20_000, 1025, 32768));
    assert!(!fits(
        gate,
        local,
        gate.cold_prior_selectivity_ppm,
        8,
        16384
    ));
    assert!(!fits(gate, local, 0, 8, 16384));
    assert!(!fits(
        gate.with_mode(LateMaterializationMode::AlwaysLate),
        local,
        1_000_000,
        8,
        16384
    ));
    for profile in [
        ObjectLatencyProfile::object_store(),
        ObjectLatencyProfile::in_memory(),
    ] {
        assert!(!fits(gate, profile, 20_000, 8, 16384));
    }
}

#[test]
fn a_passive_bridge_shares_one_transfer_and_is_reused_only_on_demand() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let mut session = scope.session();
    let object = io.register(ObjectSpec::nvme("columns", Some(65536)));
    let left = request(object, 0, 8192);
    let right = request(object, 57344, 8192);
    let payload = request(object, 8192, 49152);
    let hint = Fusion::payload_bridge(&[left, right], &[payload]).unwrap();
    session.submit(left.target, left.intent);
    let lease = ReadAheadLease::stage_with_hints(&io, &mut session, &[right, hint], 1);
    scope.flush(&mut session);
    let mut issued = io.issue_reads(Some(session.id()), 3);
    let (read, ack) = issued.next().unwrap();
    assert_eq!(read.read, ByteRead::range(0, 65536));
    assert!(issued.next().is_none());
    ack.complete(Ok(PhysicalReadResult::new(
        BufferHandle::new_host(ByteBuffer::full(7u8, 65536)),
        None,
    )));
    let mut responses = Vec::new();
    assert_eq!(session.poll_completions(&mut responses), 1);
    assert_eq!(lease.ready().count(), 1);
    session.submit(payload.target, payload.intent);
    scope.flush(&mut session);
    assert!(io.issue_reads(None, 1).next().is_none());
    responses.clear();
    assert_eq!(session.poll_completions(&mut responses), 1);
    assert_eq!(responses[0].result.as_ref().unwrap().as_host().len(), 49152);
    drop(lease);
    scope.clear();
    assert_eq!(io.resource_snapshot(), Default::default());
}
