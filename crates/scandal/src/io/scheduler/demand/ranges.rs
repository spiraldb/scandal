//! Differential checks against the original scheduler, including its conservative
//! reverse coverage estimate and stopping rule.

use vortex_buffer::Alignment;

use super::{
    DemandEntry, DemandEntryState, ReadMemberKeys, Retainer, RetentionInterest, StripeDemand,
};
use crate::io::scope::ScopeId;
use crate::io::{
    ByteRead, CoalesceConfig, DeviceId, IoRequestId, MemoryPlacement, ReadHint, SessionId,
};

mod controls;
mod costs;
mod reference;

#[derive(Default, Debug)]
struct Counts {
    inspected: u64,
    staged: u64,
    emitted: u64,
}

impl StripeDemand {
    fn insert_range(
        &mut self,
        placement: MemoryPlacement,
        offset: u64,
        len: u32,
        alignment: Alignment,
        session: SessionId,
    ) {
        self.wanted_ranges.insert((placement, offset, len));
        self.entries
            .entry((ByteRead::range(offset, len), placement))
            .or_insert_with(|| DemandEntry {
                state: DemandEntryState::Wanted { seed_key: None },
                subscribers: Default::default(),
                retainers: Default::default(),
                shared_scopes: Default::default(),
            })
            .retain(Retainer {
                alignment,
                scope: ScopeId(session.0),
                interest: RetentionInterest::ReadAhead {
                    owner: (session, IoRequestId(offset)),
                    hint: ReadHint::Announce,
                },
            });
    }

    fn check_group(
        &self,
        placement: MemoryPlacement,
        offset: u64,
        len: u32,
        config: Option<CoalesceConfig>,
        session: Option<SessionId>,
    ) {
        let alignment = self.entries[&(ByteRead::range(offset, len), placement)].alignment();
        let (expected, members) = self.reference(
            &mut Counts::default(),
            placement,
            offset,
            len,
            alignment,
            config,
            session,
        );
        let (actual, got) =
            self.plan_coalesced_range(placement, offset, len, alignment, config, session, false);
        // ByteRead equality intentionally omits alignment.
        assert_eq!(
            (actual, actual.alignment()),
            (expected, expected.alignment())
        );
        assert_eq!(got.as_slice(), members.as_slice());
        for ((read, space), (old, _)) in got.iter().zip(&members) {
            assert_eq!(read.alignment(), old.alignment());
            assert_eq!(*space, placement);
            assert!(actual.alignment() >= read.alignment());
            let ByteRead::Range {
                byte_offset: start,
                len_bytes: span,
                ..
            } = actual
            else {
                unreachable!()
            };
            let ByteRead::Range {
                byte_offset: member,
                len_bytes: size,
                ..
            } = *read
            else {
                unreachable!()
            };
            assert!(start <= member);
            if member.checked_add(u64::from(size)).is_some() {
                assert!(actual.covers(*read, actual.len()));
            }
            if got.len() > 1 {
                assert_eq!(start % (1 << actual.alignment().exponent()), 0);
                assert!(config.is_some_and(|c| u64::from(span) <= c.max_span_bytes));
            }
        }
        if got.len() == 1 {
            assert!(!got.spilled());
        }
    }
}

#[test]
fn ordered_members_match_with_sessions_devices_alignment_and_saturation() {
    let mut state = 0x36d0_c0de_u32;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        state
    };
    let host = MemoryPlacement::Host;
    let gpu = MemoryPlacement::Device(DeviceId(3));
    for case in 0..1024 {
        let mut d = StripeDemand::new();
        let base = match case % 4 {
            0 => 0,
            1 => u64::MAX - 512,
            2 => u64::from(u32::MAX) - 128,
            _ => 1 << 56,
        };
        let pivot = base + u64::from(next() % 512);
        let size = next() % 64 + 1;
        let placement = if next() & 1 == 0 { host } else { gpu };
        d.insert_range(placement, pivot, size, Alignment::new(1), SessionId(1));
        for i in 0..48 {
            let offset = if i % 5 == 0 {
                pivot
            } else {
                base + u64::from(next() % 512)
            };
            let len = match i % 7 {
                0 => size,
                1 => 1,
                2 => u32::MAX,
                _ => next() % 128 + 1,
            };
            d.insert_range(
                if next() % 2 == 0 { host } else { gpu },
                offset,
                len,
                Alignment::new(1 << (next() % 10)),
                SessionId(1 + u64::from(next() % 2)),
            );
        }
        let max_span_bytes = match case % 5 {
            0 => u64::MAX,
            1 => u64::from(size),
            _ => u64::from(next() % 768),
        };
        let config = CoalesceConfig::new(u64::from(next() % 512), max_span_bytes)
            .with_unconditional_gap_bytes(u64::from(next() % 32));
        for session in [None, Some(SessionId(1))] {
            d.check_group(placement, pivot, size, Some(config), session);
        }
        d.check_group(placement, pivot, size, None, None);
    }
}

#[test]
fn reverse_policy_can_miss_coverage_or_stop_before_a_spanning_range() {
    let placement = MemoryPlacement::Host;
    let mut d = StripeDemand::new();
    for (offset, len) in [(100, 1), (90, 1), (0, 101)] {
        d.insert_range(placement, offset, len, Alignment::new(1), SessionId(1));
    }
    let attempt = |distance| {
        let config = Some(CoalesceConfig::new(distance, 128).with_unconditional_gap_bytes(0));
        d.check_group(placement, 100, 1, config, None);
        d.plan_coalesced_range(placement, 100, 1, Alignment::new(1), config, None, false)
    };
    // The first gap stops the reverse sweep even though [0,101) covers the seed.
    assert_eq!(attempt(8).1.len(), 1);
    assert_eq!(attempt(9).1.len(), 3);

    let mut d = StripeDemand::new();
    for (offset, len) in [(100, 1), (80, 1), (79, 15)] {
        d.insert_range(placement, offset, len, Alignment::new(1), SessionId(1));
    }
    // Brute-force union would accept this group. Legacy credits only three
    // bytes because [79,94) contributes just the byte before the old frontier.
    let useful = (79..101)
        .filter(|&i| (79..94).contains(&i) || i == 100)
        .count();
    assert!(2 * useful >= 101 - 79);
    let config = Some(CoalesceConfig::new(64, 128).with_unconditional_gap_bytes(0));
    d.check_group(placement, 100, 1, config, None);
    let (_, members) =
        d.plan_coalesced_range(placement, 100, 1, Alignment::new(1), config, None, false);
    assert_eq!(members.len(), 1);
}

#[test]
fn overflowing_exclusive_end_retains_the_legacy_truncation() {
    // This equivalence change leaves invalid absolute endpoints to a separate
    // policy decision. Comparing saturated endpoints would hide the short read.
    let mut demand = StripeDemand::new();
    let host = MemoryPlacement::Host;
    let start = u64::MAX - 1;
    let align = Alignment::new(1);
    demand.insert_range(host, start, 4, align, SessionId(1));
    for cap in [4, 16] {
        let config = Some(CoalesceConfig::new(4, cap));
        demand.check_group(host, start, 4, config, None);
        let (physical, members) =
            demand.plan_coalesced_range(host, start, 4, align, config, None, false);
        assert_eq!(physical, ByteRead::range(start, 1));
        assert!(!physical.covers(members[0].0, physical.len()));
    }
}

#[test]
fn tentative_members_commit_at_exactly_half_density() {
    let placement = MemoryPlacement::Host;
    let align = Alignment::new(1);
    let config = Some(CoalesceConfig::new(16, 16).with_unconditional_gap_bytes(0));
    for (last, expected) in [(6, 3), (7, 1)] {
        let mut d = StripeDemand::new();
        for (offset, len) in [(0, 1), (4, 1), (last, 2)] {
            d.insert_range(placement, offset, len, align, SessionId(1));
        }
        d.check_group(placement, 0, 1, config, None);
        let (_, group) = d.plan_coalesced_range(placement, 0, 1, align, config, None, false);
        assert_eq!(group.len(), expected);
    }
}
