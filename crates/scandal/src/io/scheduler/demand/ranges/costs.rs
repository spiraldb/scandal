//! Count operations outside the timing harness. Replay each actual dispatch on
//! the remaining index. These fixtures have one placement, one session, and
//! every candidate fits the size and distance limits.

use std::cell::Cell;

use super::controls::{HOST, Layout};
use super::{Alignment, ByteRead, CoalesceConfig, Counts, StripeDemand};
use crate::kernel::coalesce::Member;

impl StripeDemand {
    fn count_attempt(
        &self,
        seed: Member,
        config: CoalesceConfig,
        counts: &mut Counts,
    ) -> Vec<ByteRead> {
        let pivot = (HOST, seed.offset, 0);
        let mut members = vec![ByteRead::range(seed.offset, seed.len)];
        // Every candidate fits. No emission before the next inspection
        // means the candidate was staged for a later density decision.
        let pending = Cell::new(false);
        let physical = config.group(
            seed,
            || {
                self.wanted_ranges
                    .range(pivot..)
                    .map(|&(_, o, l)| (o, l))
                    .filter(|&key| key != (seed.offset, seed.len))
            },
            || {
                self.wanted_ranges
                    .range(..pivot)
                    .rev()
                    .map(|&(_, o, l)| (o, l))
            },
            |_, _| {
                counts.inspected += 1;
                counts.staged += u64::from(pending.replace(true));
                Some(Alignment::new(1))
            },
            |staged, current| {
                pending.set(false);
                for member in staged.iter().chain([&current]) {
                    members.push(ByteRead::range(member.offset, member.len));
                }
                true
            },
        );
        counts.staged += u64::from(pending.get());
        counts.emitted += members.len() as u64;
        let (actual, group) = self.plan_coalesced_range(
            HOST,
            seed.offset,
            seed.len,
            seed.alignment,
            Some(config),
            None,
            false,
        );
        assert_eq!(actual, ByteRead::range(physical.offset, physical.len));
        assert_eq!(actual.alignment(), physical.alignment);
        assert!(members.iter().copied().eq(group.iter().map(|m| m.0)));
        members
    }
}

impl Layout {
    fn verify_counts(self, n: u32) {
        let config = self.config();
        let (issued, _) = self.drain(n);
        let mut demand = self.demand(n);
        let mut old = Counts::default();
        let mut new = Counts::default();
        let mut projected = false;
        for (step, (physical, (offset, len))) in issued.iter().zip(self.ranges(n)).enumerate() {
            let seed = Member {
                offset,
                len,
                alignment: Alignment::new(1),
            };
            let k = demand.wanted_ranges.len() as u64 - 1;
            let members = demand.count_attempt(seed, config, &mut new);
            // Avoid cubic reference work at 4096. Count the first attempt,
            // then project only the old sparse tail from its verified formula.
            if step == 0 || n <= 512 || matches!(self, Self::ObjectStore | Self::Nvme) {
                let (expected, group) = demand.reference(
                    &mut old,
                    HOST,
                    offset,
                    len,
                    seed.alignment,
                    Some(config),
                    None,
                );
                assert_eq!(*physical, expected);
                assert!(members.iter().copied().eq(group.iter().map(|m| m.0)));
            } else {
                assert!(matches!(self, Self::Sparse | Self::Descending));
                projected = true;
                old.inspected += k * k;
                old.staged += k;
                old.emitted += 1;
            }
            if step == 0 {
                assert_eq!(new.inspected, k);
                assert_eq!(
                    old.inspected,
                    if matches!(self, Self::Dense) {
                        k
                    } else {
                        k * k
                    }
                );
                eprintln!("{self:?} n={n} attempt old={old:?} new={new:?}");
            }
            for member in members {
                assert!(physical.covers(member, physical.len()));
                demand.remove_wanted((member, HOST));
            }
        }
        assert!(demand.wanted_ranges.is_empty());
        let k = u64::from(n);
        let (old_visits, new_visits, staged) = match self {
            Self::Sparse | Self::Descending => {
                let visits = k * (k + 1) / 2;
                (k * (k + 1) * (2 * k + 1) / 6, visits, visits)
            }
            Self::Dense => (k, k, 0),
            Self::Mixed => (k * k, k, k - 1),
            Self::ObjectStore | Self::Nvme => (k * k + k - 1, 2 * k - 1, k),
        };
        assert_eq!((old.inspected, new.inspected), (old_visits, new_visits));
        assert_eq!((old.staged, new.staged), (staged, staged));
        assert_eq!((old.emitted, new.emitted), (k + 1, k + 1));
        eprintln!("{self:?} n={n} drain old={old:?} new={new:?} old_tail_projected={projected}");
    }
}

#[test]
fn sparse_candidates_are_visited_once_per_attempt_in_both_directions() {
    for n in [8, 64] {
        for layout in [
            Layout::Sparse,
            Layout::Descending,
            Layout::Mixed,
            Layout::Dense,
            Layout::ObjectStore,
            Layout::Nvme,
        ] {
            layout.verify_counts(n);
        }
    }
}

#[test]
#[ignore = "large operation counts, run optimized with --nocapture"]
fn coalescing_counts() {
    for n in [8, 64, 512, 4096] {
        for layout in [
            Layout::Sparse,
            Layout::Descending,
            Layout::Mixed,
            Layout::Dense,
            Layout::ObjectStore,
            Layout::Nvme,
        ] {
            layout.verify_counts(n);
        }
    }
}
