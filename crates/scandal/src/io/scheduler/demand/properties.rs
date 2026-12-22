//! Check ownership and useful bytes without predicting a particular grouping.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};

use super::{DemandEntry, DemandEntryState, Retainer, RetentionInterest, StripeDemand};
use crate::io::scope::ScopeId;
use crate::io::{
    ByteRead, CoalesceConfig, DispatchPriority, FetchPriority, IoLimits, IoScheduler,
    MemoryPlacement, ObjectIdentity, ObjectSpec, PhysicalReadResult, ReadBatchBuilder,
    ReadBatchStep, ReadHint, ReadTarget,
};

fn extent(read: ByteRead) -> Range<u64> {
    let ByteRead::Range {
        byte_offset: offset,
        len_bytes: len,
        ..
    } = read
    else {
        panic!("positional demand")
    };
    offset..offset + u64::from(len)
}

fn union(reads: impl Iterator<Item = ByteRead>) -> Vec<Range<u64>> {
    let mut sorted: Vec<_> = reads.map(extent).collect();
    sorted.sort_unstable_by_key(|r| r.start);
    let mut out: Vec<Range<u64>> = Vec::new();
    for range in sorted {
        match out.last_mut() {
            Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
            _ => out.push(range),
        }
    }
    out
}

fn covers(physical: ByteRead, useful: &[Range<u64>]) -> bool {
    let span = extent(physical);
    useful
        .iter()
        .all(|r| span.start <= r.start && r.end <= span.end)
}

/// One physical read covering disjoint useful ranges establishes both
/// multi-member grouping and acceptance of a gap, regardless of seed order.
fn drain(reads: &[ByteRead], cfg: CoalesceConfig, separated: bool) -> bool {
    let mut bridged = false;
    let host = MemoryPlacement::Host;
    let mut stripe_demand = StripeDemand::new();
    let mut pending = BTreeMap::new();
    for &read in reads {
        let ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } = read
        else {
            unreachable!()
        };
        assert!(pending.insert((offset, len), alignment).is_none());
        stripe_demand.wanted_ranges.insert((host, offset, len));
        let mut entry = DemandEntry {
            state: DemandEntryState::Wanted {
                seed_key: Some(
                    stripe_demand
                        .seeds
                        .insert((read, host), DispatchPriority::Speculative),
                ),
            },
            subscribers: Default::default(),
            retainers: Default::default(),
            shared_scopes: Default::default(),
        };
        entry.retain(Retainer {
            alignment,
            scope: ScopeId(1),
            interest: RetentionInterest::Scope(ReadHint::Prefetch),
        });
        stripe_demand.entries.insert((read, host), entry);
    }

    for &seed in reads {
        let ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } = seed
        else {
            unreachable!()
        };
        if !pending.contains_key(&(offset, len)) {
            continue;
        }
        let (physical, group) = stripe_demand.plan_coalesced_range(
            host,
            offset,
            len,
            alignment,
            Some(cfg),
            None,
            false,
        );
        assert_eq!(stripe_demand.seeds.len(), pending.len());
        assert!(
            stripe_demand
                .wanted_ranges
                .iter()
                .copied()
                .eq(pending.keys().map(|&(o, n)| (host, o, n)))
        );
        assert!(group.contains(&(seed, host)));
        let useful = union(group.iter().map(|m| m.0));
        bridged |= useful.len() > 1;
        assert!(covers(physical, &useful), "{physical:?} {group:?}");
        assert!(physical.len() as u64 <= cfg.max_span_bytes);
        // Only disjoint, non-touching byte-aligned inputs guarantee every
        // acceptance crosses a conditional gap. Test density only there.
        if separated {
            let bytes: u64 = useful.iter().map(|r| r.end - r.start).sum();
            assert!(physical.len() as u64 <= 2 * bytes, "{physical:?} {group:?}");
            for pair in useful.windows(2) {
                assert!(pair[1].start - pair[0].end <= cfg.max_gap_bytes);
            }
        }
        for &(read, placement) in &group {
            assert_eq!(placement, host);
            let key = (extent(read).start, read.len() as u32);
            assert_eq!(pending.remove(&key), Some(read.alignment()));
        }
        stripe_demand.commit_coalesced_members(&group);
        assert!(
            group
                .iter()
                .all(|key| matches!(stripe_demand.entries[key].state, DemandEntryState::InFlight))
        );
        assert_eq!(stripe_demand.seeds.len(), pending.len());
        let wanted = pending.keys().map(|&(o, n)| (host, o, n));
        assert!(stripe_demand.wanted_ranges.iter().copied().eq(wanted));
    }
    assert!(pending.is_empty());
    bridged
}

fn check_delivery(reads: &[ByteRead], cfg: CoalesceConfig) -> bool {
    let mut bridged = false;
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = io.scope();
    let mut session = scope.session();
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("union"),
        1,
        Some(cfg),
        None,
    ));
    let mut builder = ReadBatchBuilder::default();
    for &read in reads {
        builder.add_fetch(ReadTarget::new(object, read));
    }
    let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
    let bytes: Vec<_> = (0..128_u8).collect();
    let mut issued = Vec::new();
    let mut queue = Vec::new();
    while io.take_reads(1, &mut queue) == 1 {
        let request = queue.pop().unwrap();
        assert!(request.read.len() as u64 <= cfg.max_span_bytes);
        let span = extent(request.read);
        let covered = reads.iter().copied().filter(|read| {
            let wanted = extent(*read);
            span.start <= wanted.start && wanted.end <= span.end
        });
        bridged |= union(covered).len() > 1;
        issued.push(request.read);
        assert!(issued.len() <= reads.len());
        let data = ByteBuffer::copy_from_aligned(
            &bytes[span.start as usize..span.end as usize],
            request.read.alignment(),
        );
        io.complete(
            request.id,
            Ok(PhysicalReadResult::new(BufferHandle::new_host(data), None)),
        );
    }
    let delivered = union(issued.into_iter());
    for required in union(reads.iter().copied()) {
        assert!(
            delivered
                .iter()
                .any(|r| r.start <= required.start && required.end <= r.end)
        );
    }
    let ReadBatchStep::Ready(Ok(buffers)) = batch.poll() else {
        panic!("required reads did not drain")
    };
    assert_eq!(buffers.len(), reads.len());
    for (buffer, &read) in buffers.iter().zip(reads) {
        let span = extent(read);
        assert_eq!(
            buffer.as_host().as_slice(),
            &bytes[span.start as usize..span.end as usize]
        );
        assert!(buffer.is_aligned_to(read.alignment()));
    }
    bridged
}

#[test]
fn coalesced_drain_conserves_members_and_delivers_exact_bytes() {
    let r = ByteRead::range;
    let overlap = union([r(9, 2), r(8, 2), r(13, 1)].into_iter());
    assert_eq!(overlap, [8..11, 13..14]);
    assert!(!covers(r(8, 5), &overlap));
    assert!(!covers(r(9, 5), &overlap));

    let mut planned_gap = false;
    let mut issued_gap = false;
    for mut reads in [
        vec![r(8, 4), r(13, 4), r(18, 4)],
        vec![r(16, 1), r(22, 1), r(15, 1)],
        vec![r(15, 2), r(17, 1), r(16, 6), r(10, 3), r(13, 5)],
        vec![
            r(11, 1),
            ByteRead::range_aligned(16, 5, Alignment::new(8)),
            r(23, 1),
        ],
    ] {
        for cap in [8, 12, 13, 14, 24] {
            let cfg = CoalesceConfig::new(8, cap).with_unconditional_gap_bytes(0);
            for _ in 0..reads.len() {
                planned_gap |= drain(&reads, cfg, false);
                issued_gap |= check_delivery(&reads, cfg);
                reads.rotate_left(1);
            }
        }
    }
    assert!(
        planned_gap && issued_gap,
        "gap coalescing must run in both paths"
    );
    // A nine-byte gap with twelve useful bytes fits the density and
    // length bounds. Only the eight-byte distance rule excludes it.
    let cfg = CoalesceConfig::new(8, 24).with_unconditional_gap_bytes(0);
    for pair in [[r(8, 6), r(23, 6)], [r(23, 6), r(8, 6)]] {
        assert!(!drain(&pair, cfg, true));
    }
    for gap in 1..=9 {
        for length in 1..=6 {
            let mut reads = [r(8, 1), r(9 + gap, 1), r(11 + gap, length), r(30, 2)];
            for cap in [12, 23, 24] {
                for _ in 0..reads.len() {
                    drain(
                        &reads,
                        CoalesceConfig::new(8, cap).with_unconditional_gap_bytes(0),
                        true,
                    );
                    reads.rotate_left(1);
                }
            }
        }
    }
}
