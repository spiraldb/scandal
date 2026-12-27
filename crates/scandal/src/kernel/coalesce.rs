//! Bidirectional positional read grouping and coalescing configuration.

use std::ops::Range;

use smallvec::SmallVec;
use vortex_buffer::Alignment;

/// Does the union of required members cover every optional byte?
/// A hint that bridges a gap between two required ranges still adds risk.
/// Only mixed, multi-member ranges need this check.
pub(crate) fn covered_by_demand(members: impl Iterator<Item = (Range<u64>, bool)>) -> bool {
    let mut spans: SmallVec<[_; 8]> = members.collect();
    spans.sort_unstable_by_key(|(span, required)| (span.start, !required));
    let mut covered_end = 0;
    let mut needed_end = 0;
    for (span, required) in spans {
        if span.start > covered_end && (needed_end > covered_end || !required) {
            return false;
        }
        if required {
            covered_end = covered_end.max(span.end);
        } else {
            needed_end = needed_end.max(span.end);
        }
    }
    covered_end >= needed_end
}

/// Byte-distance, total-span, and read-amplification bounds for physical read coalescing.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CoalesceConfig {
    /// Maximum empty byte gap between adjacent merged ranges.
    pub max_gap_bytes: u64,
    /// Maximum total byte span (`end - aligned_start`) of a single coalesced read.
    pub max_span_bytes: u64,
    /// Maximum empty byte gap bridged unconditionally regardless of member sizes.
    ///
    /// Gaps in `(unconditional_gap_bytes..=max_gap_bytes]` are bridged only when total bridged waste stays
    /// within useful member bytes (`new_span <= 2 * new_useful_bytes`), preventing sparse narrow
    /// projections (e.g. 2 of 16 Parquet columns) from amplifying S3 transfer by `> 2×` across
    /// unprojected columns while still coalescing dense multi-column scans and nearby page clusters.
    pub unconditional_gap_bytes: u64,
}

impl CoalesceConfig {
    /// Creates a `CoalesceConfig` with explicit `max_gap_bytes` and `max_span_bytes` (`unconditional_gap_bytes = max_gap_bytes`).
    #[must_use]
    pub const fn new(max_gap_bytes: u64, max_span_bytes: u64) -> Self {
        Self {
            max_gap_bytes,
            max_span_bytes,
            unconditional_gap_bytes: max_gap_bytes,
        }
    }

    /// Overrides [`Self::unconditional_gap_bytes`] (clamped to `self.max_gap_bytes`).
    #[must_use]
    pub const fn with_unconditional_gap_bytes(mut self, unconditional_gap_bytes: u64) -> Self {
        self.unconditional_gap_bytes = if unconditional_gap_bytes < self.max_gap_bytes {
            unconditional_gap_bytes
        } else {
            self.max_gap_bytes
        };
        self
    }

    /// Transfer for a proposed wave of (object, offset, length) demands,
    /// seeding from the left on each object. Count overlaps once and
    /// include every gap that would still be read after a withdrawal.
    pub fn transfer_bytes(self, ranges: &mut [(u32, u64, u32)]) -> u64 {
        ranges.sort_unstable();
        let (mut sum, mut previous, mut start, mut end, mut gaps) = (0, None, 0, 0, 0);
        for &(object, offset, len) in ranges.iter() {
            if len == 0 {
                continue;
            }
            let to = offset.saturating_add(u64::from(len));
            let gap = offset.saturating_sub(end);
            let size = end.max(to) - start.min(offset);
            if previous != Some(object)
                || size > self.max_span_bytes
                || gap > self.max_gap_bytes
                || gap > self.unconditional_gap_bytes && gaps + gap > size / 2
            {
                sum += end - start;
                previous = Some(object);
                start = offset;
                end = to;
                gaps = 0;
            } else {
                gaps += gap;
                end = end.max(to);
            }
        }
        sum + (end - start)
    }

    /// Preset for in-memory / `mmap` (`max_gap_bytes = 0`, `max_span_bytes = 64 KiB`).
    #[must_use]
    pub const fn in_memory() -> Self {
        Self::new(0, 64 * 1024)
    }

    /// Preset for random / point-probe drivers (`max_gap_bytes = 32 KiB`, `max_span_bytes = 2 MiB`):
    /// merges adjacent pages within a localized hit cluster without bridging across skipped cold zones!
    #[must_use]
    pub const fn point_probe() -> Self {
        Self::new(32 * 1024, 2 << 20)
    }

    /// Preset for local NVMe SSD (`max_gap_bytes = 16 KiB`, `max_span_bytes = 2 MiB`,
    /// `unconditional_gap_bytes = 4 KiB` with per-gap read-amplification guard).
    #[must_use]
    pub const fn nvme() -> Self {
        Self::new(16 * 1024, 2 << 20).with_unconditional_gap_bytes(4 * 1024)
    }

    /// Preset for high-TTFB cloud object stores (`max_gap_bytes = 1 MiB`, `max_span_bytes = 16 MiB`,
    /// `unconditional_gap_bytes = 128 KiB` with `<= 2×` read-amplification guard above `128 KiB`).
    #[must_use]
    pub const fn object_store() -> Self {
        Self::new(1 << 20, 16 << 20).with_unconditional_gap_bytes(128 * 1024)
    }

    /// Alias matching `object_store()` for callers naming it `object_storage()`.
    #[must_use]
    pub const fn object_storage() -> Self {
        Self::object_store()
    }
}

/// One positional range. The scheduler owns placement and eligibility.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Member {
    pub offset: u64,
    pub len: u32,
    pub alignment: Alignment,
}

impl Member {
    fn end(self) -> u64 {
        self.offset.saturating_add(u64::from(self.len))
    }
}

#[derive(Clone, Copy)]
struct Span {
    start: u64,
    end: u64,
    alignment: Alignment,
    useful: u64,
}

#[derive(Clone, Copy)]
enum Direction {
    Right,
    Left,
}

impl CoalesceConfig {
    /// Visit ascending starts >= seed.offset, then descending starts < seed.offset.
    /// Offer a staged prefix and its closing neighbor together. Refusal ends
    /// that direction without extending the committed span. The caller owns the seed.
    pub(crate) fn group<R, L>(
        self,
        seed: Member,
        right: impl FnOnce() -> R,
        left: impl FnOnce() -> L,
        eligible: impl FnMut(u64, u32) -> Option<Alignment>,
        try_emit: impl FnMut(&[Member], Member) -> bool,
    ) -> Member
    where
        R: Iterator<Item = (u64, u32)>,
        L: Iterator<Item = (u64, u32)>,
    {
        let committed = Span {
            start: seed.offset,
            end: seed.end(),
            alignment: seed.alignment,
            useful: seed.end().saturating_sub(seed.offset),
        };
        let mut sweep = Sweep {
            config: self,
            committed,
            pending: smallvec::SmallVec::new(),
            eligible,
            try_emit,
        };
        // Delay index seeks until we know the seed has room for neighbors.
        if u64::from(seed.len) < self.max_span_bytes {
            sweep.grow(Direction::Right, seed.end(), right());
            sweep.grow(Direction::Left, seed.offset, left());
        }
        let committed = sweep.committed;
        Member {
            offset: committed.start,
            len: u32::try_from(committed.end - committed.start).unwrap_or(u32::MAX),
            alignment: committed.alignment,
        }
    }
}

struct Sweep<F, E> {
    config: CoalesceConfig,
    committed: Span,
    pending: smallvec::SmallVec<[Member; 8]>,
    eligible: F,
    try_emit: E,
}

impl<F, E> Sweep<F, E>
where
    F: FnMut(u64, u32) -> Option<Alignment>,
    E: FnMut(&[Member], Member) -> bool,
{
    fn grow(
        &mut self,
        direction: Direction,
        mut frontier: u64,
        candidates: impl Iterator<Item = (u64, u32)>,
    ) {
        let mut tentative = self.committed;
        for (offset, len) in candidates {
            let end = offset.saturating_add(u64::from(len));
            // Distance always uses the last accepted extent. Left ends are not
            // ordered, but the original policy stops at the first eligible miss.
            let gap = match direction {
                Direction::Right => offset.saturating_sub(self.committed.end),
                Direction::Left => self.committed.start.saturating_sub(end),
            };
            if matches!(direction, Direction::Right) && gap > self.config.max_gap_bytes {
                break;
            }
            if matches!(direction, Direction::Left) {
                // `tentative.end` is non-decreasing and Left `offset` is non-increasing,
                // so once `tentative.end - offset` exceeds the span bound no later
                // candidate can ever fit regardless of eligibility or length.
                let min_span = tentative.end.saturating_sub(offset);
                if min_span > self.config.max_span_bytes || min_span > u64::from(u32::MAX) {
                    break;
                }
            }
            let Some(alignment) = (self.eligible)(offset, len) else {
                continue;
            };
            if gap > self.config.max_gap_bytes {
                break;
            }

            let max_alignment = tentative.alignment.max(alignment);
            let step = 1u64 << (max_alignment.exponent() as u64).min(62);
            let start = tentative.start.min(offset) & !(step - 1);
            let stop = tentative.end.max(end);
            let span = stop.saturating_sub(start);
            if span > self.config.max_span_bytes || span > u64::from(u32::MAX) {
                // A later, shorter or less aligned range may still fit.
                continue;
            }

            // The reverse sweep retains the historical conservative estimate.
            // A long earlier interval receives no credit for filling holes above
            // the frontier. Alignment padding never counts as useful bytes.
            let extra = match direction {
                Direction::Right => end.saturating_sub(offset.max(frontier)),
                Direction::Left => end.min(frontier).saturating_sub(offset),
            };
            frontier = match direction {
                Direction::Right => frontier.max(end),
                Direction::Left => frontier.min(offset),
            };
            tentative = Span {
                start,
                end: stop,
                alignment: max_alignment,
                useful: tentative.useful.saturating_add(extra),
            };
            let member = Member {
                offset,
                len,
                alignment,
            };
            if gap <= self.config.unconditional_gap_bytes
                || span <= tentative.useful.saturating_mul(2)
            {
                if !(self.try_emit)(&self.pending, member) {
                    break;
                }
                self.committed = tentative;
                self.pending.clear();
            } else {
                self.pending.push(member);
            }
        }
        // No speculative identities or projected coverage cross the seed.
        self.pending.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::{Alignment, CoalesceConfig, Direction, Member, Span, Sweep, covered_by_demand};

    #[test]
    fn released_bytes_follow_the_joined_read() {
        let price = CoalesceConfig::new(16, 64).with_unconditional_gap_bytes(0);
        for len in 1..=32 {
            let outer = [(1, 10, 8), (1, 18 + u64::from(len), 8), (0, 10, 8)];
            let mut all = outer.to_vec();
            all.extend([(1, 18, len), (1, 10, 4)]);
            let before = price.transfer_bytes(&mut all);
            assert_eq!(before, 24 + u64::from(len));
            let released = before - price.transfer_bytes(&mut outer.clone());
            assert_eq!(released, if len <= 16 { 0 } else { u64::from(len) });
        }
    }

    #[test]
    fn frontier_matches_union_forward_and_never_overcredits_in_reverse() {
        // Force admission so gaps are independent of the density estimate.
        // Exhaust all short pairs, including nested spans and duplicate starts.
        let mut undercounts = 0;
        for direction in [Direction::Right, Direction::Left] {
            for a in 0..=8_u64 {
                for b in a..=8 {
                    for len_a in 1..=12_u32 {
                        for len_b in 1..=12_u32 {
                            let (frontier, ranges) = match direction {
                                Direction::Right => (10, [(9 + a, len_a), (9 + b, len_b)]),
                                Direction::Left => (9, [(8 - a, len_a), (8 - b, len_b)]),
                            };
                            let mut sweep = Sweep {
                                config: CoalesceConfig::new(32, 32),
                                committed: Span {
                                    start: 9,
                                    end: 10,
                                    useful: 1,
                                    alignment: Alignment::new(1),
                                },
                                pending: smallvec::SmallVec::new(),
                                eligible: |_, _| Some(Alignment::new(4)),
                                try_emit: |_: &[Member], _: Member| true,
                            };
                            sweep.grow(direction, frontier, ranges.into_iter());
                            let union = (0..32)
                                .filter(|&i| {
                                    i == 9
                                        || ranges.iter().any(|&(start, len)| {
                                            (start..start + u64::from(len)).contains(&i)
                                        })
                                })
                                .count() as u64;
                            match direction {
                                Direction::Right => assert_eq!(sweep.committed.useful, union),
                                Direction::Left => {
                                    assert!(sweep.committed.useful <= union);
                                    undercounts += usize::from(sweep.committed.useful < union);
                                }
                            }
                        }
                    }
                }
            }
        }
        assert!(undercounts > 0);
    }

    #[test]
    fn refusing_a_staged_group_preserves_the_prefix_and_opposite_sweep() {
        let mut offers = Vec::new();
        let physical = CoalesceConfig::new(32, 64)
            .with_unconditional_gap_bytes(0)
            .group(
                Member {
                    offset: 10,
                    len: 2,
                    alignment: Alignment::new(1),
                },
                || [(12, 2), (20, 1), (21, 6), (27, 1)].into_iter(),
                || [(8, 2)].into_iter(),
                |_, _| Some(Alignment::new(1)),
                |pending, current| {
                    offers.push((pending.len(), current.offset));
                    pending.is_empty()
                },
            );
        assert_eq!(offers, [(0, 12), (1, 21), (0, 8)]);
        assert_eq!((physical.offset, physical.len), (8, 6));
    }

    #[test]
    fn mixed_membership_matches_individual_bytes() {
        let ranges: Vec<_> = (0..6)
            .flat_map(|start| (start + 1..=6).map(move |end| start..end))
            .collect();
        for left in &ranges {
            for right in &ranges {
                for hint in &ranges {
                    let expected = hint
                        .clone()
                        .all(|pos| left.contains(&pos) || right.contains(&pos));
                    let members = [
                        (hint.clone(), false),
                        (left.clone(), true),
                        (right.clone(), true),
                    ];
                    assert_eq!(covered_by_demand(members.into_iter()), expected);
                }
            }
        }
    }

    /// Reference Left sweep without the `tentative.end - offset > max_span_bytes` early break,
    /// matching the historical unbounded scan over descending offsets.
    fn unbounded_left_oracle(
        config: CoalesceConfig,
        seed: Member,
        left: &[(u64, u32)],
        eligible: impl Fn(u64, u32) -> Option<Alignment>,
    ) -> (Member, Vec<(u64, u32)>) {
        let mut committed = Span {
            start: seed.offset,
            end: seed.end(),
            alignment: seed.alignment,
            useful: seed.end().saturating_sub(seed.offset),
        };
        let mut tentative = committed;
        let mut frontier = seed.offset;
        let mut pending: smallvec::SmallVec<[Member; 8]> = smallvec::SmallVec::new();
        let mut emitted = Vec::new();
        if u64::from(seed.len) < config.max_span_bytes {
            for &(offset, len) in left {
                let end = offset.saturating_add(u64::from(len));
                let gap = committed.start.saturating_sub(end);
                let Some(alignment) = eligible(offset, len) else {
                    continue;
                };
                if gap > config.max_gap_bytes {
                    break;
                }
                let max_alignment = tentative.alignment.max(alignment);
                let step = 1u64 << (max_alignment.exponent() as u64).min(62);
                let start = tentative.start.min(offset) & !(step - 1);
                let stop = tentative.end.max(end);
                let span = stop.saturating_sub(start);
                if span > config.max_span_bytes || span > u64::from(u32::MAX) {
                    continue;
                }
                let extra = end.min(frontier).saturating_sub(offset);
                frontier = frontier.min(offset);
                tentative = Span {
                    start,
                    end: stop,
                    alignment: max_alignment,
                    useful: tentative.useful.saturating_add(extra),
                };
                let member = Member {
                    offset,
                    len,
                    alignment,
                };
                if gap <= config.unconditional_gap_bytes
                    || span <= tentative.useful.saturating_mul(2)
                {
                    emitted.extend(pending.drain(..).map(|m| (m.offset, m.len)));
                    emitted.push((member.offset, member.len));
                    committed = tentative;
                } else {
                    pending.push(member);
                }
            }
        }
        (
            Member {
                offset: committed.start,
                len: u32::try_from(committed.end - committed.start).unwrap_or(u32::MAX),
                alignment: committed.alignment,
            },
            emitted,
        )
    }

    #[test]
    fn bounded_left_sweep_matches_unbounded_oracle_on_skewed_eligibility_mixes() {
        let mut rng = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        // Test skewed eligibility ratios (0%, 5%, 50%, 95%, 100%) across varied configs.
        let eligibility_pcts = [0_u64, 5, 50, 95, 100];
        let configs = [
            CoalesceConfig::new(64, 128).with_unconditional_gap_bytes(16),
            CoalesceConfig::new(256, 256).with_unconditional_gap_bytes(0),
            CoalesceConfig::new(32, 512).with_unconditional_gap_bytes(32),
        ];

        for &config in &configs {
            for &elig_pct in &eligibility_pcts {
                for _ in 0..64 {
                    let seed = Member {
                        offset: 2_000,
                        len: (next_u64() % 48 + 1) as u32,
                        alignment: Alignment::new(1 << (next_u64() % 4)),
                    };
                    let mut left = Vec::with_capacity(48);
                    let mut flags = Vec::with_capacity(48);
                    let mut cursor = seed.offset;
                    for _ in 0..48 {
                        let step = (next_u64() % 40) + 1;
                        if cursor < step {
                            break;
                        }
                        cursor -= step;
                        // Include long overlapping spans (that may exceed max_span via `end`)
                        // alongside short spans.
                        let len = if next_u64() % 5 == 0 {
                            (next_u64() % 400 + 1) as u32
                        } else {
                            (next_u64() % 48 + 1) as u32
                        };
                        let align = if next_u64() % 100 < elig_pct {
                            Some(Alignment::new(1 << (next_u64() % 4)))
                        } else {
                            None
                        };
                        left.push((cursor, len));
                        flags.push(align);
                    }

                    let lookup = |off: u64, len: u32| -> Option<Alignment> {
                        left.iter()
                            .position(|&x| x == (off, len))
                            .and_then(|i| flags[i])
                    };

                    let (oracle_phys, oracle_emitted) =
                        unbounded_left_oracle(config, seed, &left, lookup);

                    let mut actual_emitted = Vec::new();
                    let actual_phys = config.group(
                        seed,
                        std::iter::empty,
                        || left.iter().copied(),
                        lookup,
                        |pending, current| {
                            actual_emitted.extend(pending.iter().map(|m| (m.offset, m.len)));
                            actual_emitted.push((current.offset, current.len));
                            true
                        },
                    );

                    assert_eq!(
                        (actual_phys.offset, actual_phys.len, actual_phys.alignment),
                        (oracle_phys.offset, oracle_phys.len, oracle_phys.alignment),
                        "bounded Left sweep diverged from unbounded oracle (elig_pct={elig_pct})"
                    );
                    assert_eq!(actual_emitted, oracle_emitted);
                }
            }
        }

        // Verify the Left sweep actually stops early instead of scanning thousands of ineligible
        // entries far beyond `max_span_bytes`.
        let config = CoalesceConfig::new(64, 128);
        let seed = Member {
            offset: 100_000,
            len: 32,
            alignment: Alignment::new(1),
        };
        let mut probed = 0usize;
        let _ = config.group(
            seed,
            std::iter::empty,
            || (0..10_000_u64).map(|i| (seed.offset - (i + 1) * 8, 4)),
            |_, _| {
                probed += 1;
                None
            },
            |_, _| true,
        );
        assert!(
            probed <= 16,
            "Left sweep must break once `tentative.end - offset > max_span_bytes`, probed={probed}"
        );
    }
}
