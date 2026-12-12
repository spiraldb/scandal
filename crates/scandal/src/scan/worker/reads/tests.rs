use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};

use super::ReadDependencies;
use crate::io::{
    ByteRead, DeviceId, IoIntent, IoRequest, IoRequestId, MemoryPlacement, ObjectId, Priority,
    ReadTarget,
};
use crate::plan::ReadBuffers;

fn request(i: u64, width: u64) -> IoRequest {
    let slot = i % width;
    let placement = match (i / width) % 3 {
        0 => MemoryPlacement::Host,
        1 => MemoryPlacement::Device(DeviceId(0)),
        _ => MemoryPlacement::Device(DeviceId(1)),
    };
    let read = if slot == 0 {
        ByteRead::suffix(16)
    } else {
        ByteRead::range(slot * 64, 64)
    };
    IoRequest::new(
        IoRequestId(i),
        ReadTarget::new(ObjectId(1), read),
        IoIntent::Prefetch,
    )
    .with_placement(placement)
    .with_alignment(Alignment::new(1 << (i % 7)))
    .with_scope_retain(i % 5 == 1)
}

fn linear_merge(expected: &mut Vec<IoRequest>, wave: &[IoRequest], required: bool) {
    for &req in wave {
        if let Some(prev) = expected
            .iter_mut()
            .find(|r| r.target == req.target && r.placement() == req.placement())
        {
            if (required || req.placement().is_host()) && prev.alignment() < req.alignment() {
                *prev = prev.with_alignment(req.alignment());
            }
            if req.scope_retain() {
                *prev = prev.with_scope_retain(true);
            }
        } else {
            expected.push(req);
        }
    }
}

#[test]
fn ordered_dependencies_match_linear_merge_across_declined_waves() {
    let bufs = ReadBuffers::empty();
    for width in [1, 2, 3, 8, 9, 127] {
        let actual: Vec<_> = (0..17).map(|i| request(i, width)).collect();
        let mut expected = Vec::new();
        linear_merge(&mut expected, &actual, true);
        let required_len = expected.len();
        let mut batch = ReadDependencies::new(actual);
        for wave in 0..40 {
            let start = expected.len();
            let candidates: Vec<_> = (0..37).map(|i| request(wave * 19 + i, width)).collect();
            linear_merge(&mut expected, &candidates, false);
            batch.extend_missing(candidates, &bufs);
            assert_eq!(batch.required(), &expected[..required_len]);
            assert_eq!(batch.optional(), &expected[required_len..]);
            // ReadTarget equality deliberately ignores alignment.
            for (actual, reference) in batch.requests().iter().zip(&expected) {
                assert_eq!(actual.alignment(), reference.alignment());
            }
            let bytes: u64 = expected[start..]
                .iter()
                .map(|r| r.target.read.len() as u64)
                .sum();
            assert_eq!(ReadDependencies::bytes(&batch.requests()[start..]), bytes);
            if wave % 3 == 0 {
                batch.truncate(start);
                expected.truncate(start);
            }
        }
    }
}

#[test]
fn demand_keeps_exact_slices_across_partial_misses() {
    let target = |offset, size| ReadTarget::new(ObjectId(1), ByteRead::range(offset, size));
    let data =
        |start: u8, end| BufferHandle::new_host(ByteBuffer::from((start..end).collect::<Vec<_>>()));
    let cached = ReadBuffers::from_entries(vec![(target(0, 16), data(0, 16))]);
    let request = |offset| {
        IoRequest::new(
            IoRequestId(offset),
            target(offset, 4),
            IoIntent::Fetch(Priority::Demand),
        )
    };
    for requests in [
        vec![request(1), request(32)],
        vec![request(32), request(1), request(1)],
    ] {
        let (carried, missing) = cached.prepare_reads(requests);
        assert_eq!(missing.required(), [request(32)]);
        let resumed = carried.merged(ReadBuffers::from_entries(vec![(
            target(32, 4),
            data(32, 36),
        )]));
        for offset in [1, 32] {
            let buf = resumed
                .get_request(&request(offset))
                .expect("exact decoder key");
            assert_eq!(
                buf.as_host().as_slice(),
                data(offset as u8, offset as u8 + 4).as_host().as_slice()
            );
        }
    }
}

#[test]
fn failed_optional_collection_cannot_upgrade_demand_or_erase_prior_candidates() {
    let demand = request(0, 4);
    let mut batch = ReadDependencies::new(vec![demand]);
    let mut candidates = vec![request(1, 4)];
    ReadDependencies::collect_optional(&mut candidates, |out| {
        out.push(demand.with_alignment(Alignment::new(64)));
        out.push(request(2, 4));
        Err(vortex_error::vortex_err!("unresolved projected field"))
    });
    batch.extend_missing(candidates, &ReadBuffers::empty());
    assert_eq!(batch.required()[0].alignment(), demand.alignment());
    assert_eq!(batch.optional(), [request(1, 4)]);
}
