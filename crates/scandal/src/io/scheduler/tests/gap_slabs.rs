//! Admission and speculative submits must agree with demand cache hits.

use std::sync::Arc;

use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};

use crate::io::object::ObjectSpec;
use crate::io::scheduler::IoScheduler;
use crate::io::types::{
    ByteRead, DeviceId, IoIntent, IoRequest, IoRequestId, MemoryPlacement, Priority, ReadResult,
    ReadTarget,
};

#[test]
fn slab_arriving_before_prefetch_flush_avoids_a_second_read() {
    let scheduler = Arc::new(IoScheduler::default());
    let object = scheduler.register(ObjectSpec::object_storage("gap", Some(72)));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let fetch = IoIntent::Fetch(Priority::Demand);
    let target = |read| ReadTarget::new(object, read);
    let request = |read| IoRequest::new(IoRequestId(0), target(read), fetch);
    for offset in [8, 64] {
        let _ = session.submit(target(ByteRead::range(offset, 8)), fetch);
    }
    scope.flush(&mut session);
    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].read, ByteRead::range(8, 64));

    // The gap has no logical entry. Stage speculation before the physical read completes.
    let gap = ByteRead::range_aligned(17, 16, Alignment::of::<u64>());
    assert!(!scheduler.read_is_committed(request(gap)));
    let _ = session.submit(target(gap), IoIntent::Prefetch);
    let bytes = BufferHandle::new_host(ByteBuffer::from((8_u8..72).collect::<Vec<_>>()));
    scheduler.complete(reads[0].id, Ok(ReadResult::new(bytes, None)));
    assert_eq!(session.poll_completions(&mut Vec::new()), 2);

    for read in [gap, ByteRead::range(8, 64), ByteRead::suffix(16)] {
        assert!(scheduler.read_is_committed(request(read)));
    }
    for read in [
        ByteRead::range(7, 2),
        ByteRead::range(71, 2),
        ByteRead::range(0, 8),
        ByteRead::suffix(65),
    ] {
        assert!(!scheduler.read_is_committed(request(read)));
    }
    let device = request(gap).with_placement(MemoryPlacement::Device(DeviceId(0)));
    assert!(!scheduler.read_is_committed(device));

    let _ = session.submit(target(ByteRead::suffix(16)), IoIntent::Announce);
    scope.flush(&mut session);
    assert_eq!(scheduler.take_reads(1, &mut reads), 0);
    let gap_id = session.submit(target(gap), fetch);
    let _ = session.submit(target(ByteRead::suffix(16)), fetch);
    scope.flush(&mut session);
    let mut hits = Vec::new();
    assert_eq!(session.poll_completions(&mut hits), 2);
    assert_eq!(hits[0].request_id, gap_id);
    for (hit, start) in hits.iter().zip([17_u8, 56]) {
        let buf = hit
            .result
            .as_ref()
            .unwrap_or_else(|_| unreachable!())
            .as_host();
        assert!(buf.iter().copied().eq(start..start + 16));
        if hit.request_id == gap_id {
            assert!(buf.is_aligned(Alignment::of::<u64>()));
        }
    }
    assert_eq!(scheduler.take_reads(1, &mut reads), 0);

    // A neighboring miss still seeds speculation.
    let outside = ByteRead::range(0, 8);
    let _ = session.submit(target(outside), IoIntent::Prefetch);
    scope.flush(&mut session);
    reads.clear();
    assert_eq!(scheduler.take_reads(1, &mut reads), 1);
    assert_eq!(reads[0].read, outside);
    let bytes = BufferHandle::new_host(ByteBuffer::full(0, 8));
    scheduler.complete(reads[0].id, Ok(ReadResult::new(bytes, None)));
}
