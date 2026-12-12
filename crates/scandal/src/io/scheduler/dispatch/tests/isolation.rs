use std::sync::Arc;

use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::vortex_err;

use crate::io::scheduler::ReadAhead;
use crate::io::{
    ByteRead, DeviceId, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler, MemoryPlacement,
    ObjectSpec, Priority, ReadResult, ReadTarget,
};

#[test]
fn optional_neighbor_failure_isolates_the_required_read_once() {
    for scoped in [true, false] {
        let io = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
        let object = io.register(ObjectSpec::nvme("same-object", Some(64)));
        let scope = io.scope();
        let mut session = scope.session();
        let id = session.id();
        let take = |out: &mut Vec<_>| {
            if scoped {
                io.take_reads_for_session(id, 1, out)
            } else {
                io.take_reads(1, out)
            }
        };
        let target = |offset| ReadTarget::new(object, ByteRead::range(offset, 8));
        let payload = IoRequest::new(IoRequestId(0), target(8), IoIntent::Fetch(Priority::Demand));
        let fetch = IoIntent::Fetch(Priority::Pioneer);
        let first = session.submit(target(0), fetch);
        let ahead = ReadAhead::stage(&io, &mut session, &[payload]);
        scope.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(take(&mut reads), 1);
        assert_eq!(reads[0].read, ByteRead::range(0, 16));
        drop(ahead);
        let waiter = io.driver_waiter();
        io.complete(
            reads[0].id,
            Err(Arc::new(vortex_err!("payload unavailable"))),
        );
        assert!(waiter.has_advanced());
        let mut done = Vec::new();
        assert_eq!(session.poll_completions(&mut done), 0);

        // Neither a new hint nor an alignment upgrade can enlarge the retry.
        let next_ahead = ReadAhead::stage(&io, &mut session, &[payload]);
        let second = session.submit(target(0).with_alignment(Alignment::of::<u64>()), fetch);
        scope.flush(&mut session);
        assert_eq!(take(&mut reads), 1);
        assert_eq!(reads[1].read, target(0).read);
        assert_eq!(reads[1].read.alignment(), Alignment::of::<u64>());
        assert_eq!(reads[1].priority, Priority::Pioneer);
        if scoped {
            let bytes = BufferHandle::new_host(ByteBuffer::full(1, 8));
            io.complete(reads[1].id, Ok(ReadResult::new(bytes, None)));
        } else {
            io.complete(reads[1].id, Err(Arc::new(vortex_err!("required failed"))));
        }
        assert_eq!(session.poll_completions(&mut done), 2);
        assert_eq!(done[0].request_id, first);
        assert_eq!(done[1].request_id, second);
        assert!(
            done.iter()
                .all(|completion| completion.result.is_ok() == scoped)
        );
        drop(next_ahead);
        assert_eq!(take(&mut reads), 0);
    }
}

#[test]
fn only_surviving_required_members_retry_and_each_runs_alone() {
    let io = Arc::new(IoScheduler::default());
    let object = io.register(ObjectSpec::nvme("shared", Some(64)));
    let keep = io.scope();
    let cancel = io.scope();
    let mut reader = keep.session();
    let mut other = cancel.session();
    let target = |offset| ReadTarget::new(object, ByteRead::range(offset, 8));
    let fetch = IoIntent::Fetch(Priority::Demand);
    let _ = reader.submit(target(0), fetch);
    let _ = reader.submit(target(8), fetch);
    let _ = other.submit(target(16), fetch);
    let _ = reader.submit(target(24), IoIntent::Announce);
    keep.flush(&mut reader);
    cancel.flush(&mut other);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(4, &mut reads), 1);
    assert_eq!(reads[0].read, ByteRead::range(0, 32));
    cancel.clear();
    io.complete(reads[0].id, Err(Arc::new(vortex_err!("mixed failure"))));
    assert_eq!(io.take_reads(4, &mut reads), 2);
    for (index, read) in reads[1..].iter().enumerate() {
        assert_eq!(read.read, target(index as u64 * 8).read);
        io.complete(read.id, Err(Arc::new(vortex_err!("isolated failure"))));
    }
    assert_eq!(reader.poll_completions(&mut Vec::new()), 2);

    for offset in [0, 8] {
        let _ = reader.submit(target(offset), fetch);
    }
    keep.flush(&mut reader);
    assert_eq!(io.take_reads(4, &mut reads), 1);
    assert_eq!(reads[3].read, ByteRead::range(0, 16));
    io.complete(reads[3].id, Err(Arc::new(vortex_err!("mandatory failure"))));
    let mut done = Vec::new();
    assert_eq!(reader.poll_completions(&mut done), 2);
    assert!(done.iter().all(|completion| completion.result.is_err()));
    assert_eq!(io.take_reads(4, &mut reads), 0);
}

#[test]
fn only_active_owners_keep_a_prefetch_alive() {
    let io = Arc::new(IoScheduler::default());
    let object = io.register(ObjectSpec::nvme("ahead", Some(64)));
    let scope = io.scope();
    let mut session = scope.session();
    let payload = |offset| {
        IoRequest::new(
            IoRequestId(0),
            ReadTarget::new(object, ByteRead::range(offset, 8)),
            IoIntent::Fetch(Priority::Demand),
        )
        .with_scope_retain(true)
    };
    let mut reads = Vec::new();
    let _ = session.submit(payload(0).target, IoIntent::Announce);
    let first = ReadAhead::stage(&io, &mut session, &[payload(0)]);
    let second = ReadAhead::stage(&io, &mut session, &[payload(0)]);
    scope.flush(&mut session);
    assert_eq!(io.take_reads(1, &mut reads), 1);
    drop(first);
    assert!(!io.retire_if_unused(reads[0].id));
    drop(second);
    assert!(io.retire_if_unused(reads[0].id));
    io.complete(reads[0].id, Err(Arc::new(vortex_err!("withdrawn"))));

    // A gap between two hints must not convert a lease into a scan-wide
    // slab owner. Verify release while the parent scope remains live.
    let pair = ReadAhead::stage(&io, &mut session, &[payload(16), payload(26)]);
    scope.flush(&mut session);
    assert_eq!(io.take_reads(2, &mut reads), 1);
    let transfer = &reads[1];
    assert_eq!(transfer.read.len(), 18);
    io.complete(
        transfer.id,
        Ok(ReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(0, 18)),
            None,
        )),
    );
    assert!(io.admission().retained_bytes > 0);
    drop(pair);
    assert_eq!(io.admission().retained_bytes, 0);
}

#[test]
fn short_mixed_response_retries_only_uncovered_demand() {
    let io = Arc::new(IoScheduler::default());
    let object = io.register(ObjectSpec::nvme("short", Some(24)));
    let scope = io.scope();
    let mut session = scope.session();
    let target = |offset| ReadTarget::new(object, ByteRead::range(offset, 8));
    let first = session.submit(target(0), IoIntent::Fetch(Priority::Demand));
    let _ = session.submit(target(8), IoIntent::Announce);
    let last = session.submit(target(16), IoIntent::Fetch(Priority::Demand));
    scope.flush(&mut session);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(3, &mut reads), 1);
    assert_eq!(reads[0].read.len(), 24);
    let short = BufferHandle::new_host(ByteBuffer::full(1, 12));
    io.complete(reads[0].id, Ok(ReadResult::new(short, None)));
    let mut done = Vec::new();
    assert_eq!(session.poll_completions(&mut done), 1);
    assert_eq!(done[0].request_id, first);
    assert!(done[0].result.is_ok());
    assert_eq!(io.take_reads(3, &mut reads), 1);
    assert_eq!(reads[1].read, target(16).read);
    let bytes = BufferHandle::new_host(ByteBuffer::full(2, 8));
    io.complete(reads[1].id, Ok(ReadResult::new(bytes, None)));
    assert_eq!(session.poll_completions(&mut done), 1);
    assert_eq!(done[1].request_id, last);
    assert!(done[1].result.is_ok());
}

#[test]
fn an_optional_prefix_cannot_weaken_a_device_slice() {
    let device = MemoryPlacement::Device(DeviceId(0));
    for alignment in [8, 128] {
        let io = Arc::new(IoScheduler::default());
        let object = io.register(ObjectSpec::nvme("device", Some(128)));
        let scope = io.scope();
        let mut session = scope.session();
        let key = ByteRead::range_aligned(8, 8, Alignment::new(alignment));
        let _ = session.submit_placed(
            ReadTarget::new(object, key),
            IoIntent::Fetch(Priority::Demand),
            device,
        );
        let prefix = IoRequest::new(
            IoRequestId(0),
            ReadTarget::new(object, ByteRead::range(0, 8)),
            IoIntent::Prefetch,
        )
        .with_placement(device);
        let _ahead = ReadAhead::stage(&io, &mut session, &[prefix]);
        scope.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(1, &mut reads), 1);
        let expected = if alignment == 8 {
            ByteRead::range(0, 16)
        } else {
            key
        };
        assert_eq!(reads[0].read, expected);
        assert_eq!(reads[0].read.alignment(), Alignment::new(alignment));
        assert_eq!(reads[0].placement, device);
    }
}
