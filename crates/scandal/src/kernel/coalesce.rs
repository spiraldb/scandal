//! Pure synchronous bidirectional aligned range `Coalescer`.
//!
//! Grows a seed read bidirectionally across offset-sorted `(Range<u64>, Alignment)` candidates
//! within `CoalesceConfig { distance, max_size }`, aligning the start offset down to the maximal
//! member `Alignment`, and skipping oversized neighbors without prematurely halting growth.

use std::ops::Range;

use vortex_buffer::Alignment;

/// Byte-distance, total-span, and read-amplification bounds for physical read coalescing.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CoalesceConfig {
    /// Maximum empty byte gap between adjacent merged ranges.
    pub distance: u64,
    /// Maximum total byte span (`end - aligned_start`) of a single coalesced read.
    pub max_size: u64,
    /// Maximum empty byte gap bridged unconditionally regardless of member sizes.
    ///
    /// Gaps in `(unconditional_gap..=distance]` are bridged only when total bridged waste stays
    /// within useful member bytes (`new_span <= 2 * new_useful_bytes`), preventing sparse narrow
    /// projections (e.g. 2 of 16 Parquet columns) from amplifying S3 transfer by `> 2×` across
    /// unprojected columns while still coalescing dense multi-column scans and nearby page clusters.
    pub unconditional_gap: u64,
}

impl CoalesceConfig {
    /// Creates a `CoalesceConfig` with explicit `distance` and `max_size` (`unconditional_gap = distance`).
    #[must_use]
    pub const fn new(distance: u64, max_size: u64) -> Self {
        Self {
            distance,
            max_size,
            unconditional_gap: distance,
        }
    }

    /// Overrides [`Self::unconditional_gap`] (clamped to `self.distance`).
    #[must_use]
    pub const fn with_unconditional_gap(mut self, unconditional_gap: u64) -> Self {
        self.unconditional_gap = if unconditional_gap < self.distance {
            unconditional_gap
        } else {
            self.distance
        };
        self
    }

    /// Preset for in-memory / `mmap` (`distance = 0`, `max_size = 64 KiB`).
    #[must_use]
    pub const fn in_memory() -> Self {
        Self::new(0, 64 * 1024)
    }

    /// Preset for random / point-probe drivers (`distance = 32 KiB`, `max_size = 2 MiB`):
    /// merges adjacent pages within a localized hit cluster without bridging across skipped cold zones!
    #[must_use]
    pub const fn point_probe() -> Self {
        Self::new(32 * 1024, 2 << 20)
    }

    /// Preset for local NVMe SSD (`distance = 16 KiB`, `max_size = 2 MiB`,
    /// `unconditional_gap = 4 KiB` with per-gap read-amplification guard).
    #[must_use]
    pub const fn nvme() -> Self {
        Self::new(16 * 1024, 2 << 20).with_unconditional_gap(4 * 1024)
    }

    /// Preset for high-TTFB cloud object stores (`distance = 1 MiB`, `max_size = 16 MiB`,
    /// `unconditional_gap = 128 KiB` with `<= 2×` read-amplification guard above `128 KiB`).
    #[must_use]
    pub const fn object_store() -> Self {
        Self::new(1 << 20, 16 << 20).with_unconditional_gap(128 * 1024)
    }

    /// Alias matching `object_store()` for callers naming it `object_storage()`.
    #[must_use]
    pub const fn object_storage() -> Self {
        Self::object_store()
    }
}

/// Candidate byte range paired with its required buffer `Alignment`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CoalesceCandidate {
    pub offset: u64,
    pub len: u64,
    pub alignment: Alignment,
}

impl CoalesceCandidate {
    /// Creates a new `CoalesceCandidate`.
    #[must_use]
    pub const fn new(offset: u64, len: u64, alignment: Alignment) -> Self {
        Self {
            offset,
            len,
            alignment,
        }
    }

    /// Exclusive end byte offset (`offset + len`, saturating).
    #[must_use]
    #[inline]
    pub const fn end(&self) -> u64 {
        self.offset.saturating_add(self.len)
    }

    /// Byte range `offset..end()`.
    #[must_use]
    #[inline]
    pub const fn range(&self) -> Range<u64> {
        self.offset..self.end()
    }
}

/// Result of coalescing around a seed candidate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoalescedRead {
    /// Aligned physical byte range to issue (`range.start` is aligned to `alignment`).
    pub range: Range<u64>,
    /// Maximum alignment required across all coalesced members.
    pub alignment: Alignment,
    /// Sorted indices into the input `wanted` slice included in this physical read.
    pub members: Vec<usize>,
}

/// Stateless pure synchronous range coalescer.
#[derive(Copy, Clone, Debug, Default)]
pub struct Coalescer;

impl Coalescer {
    /// Coalesces neighbors around `seed_idx` in offset-sorted `wanted`, allocating `members`.
    #[must_use]
    pub fn coalesce(
        wanted: &[CoalesceCandidate],
        seed_idx: usize,
        config: CoalesceConfig,
    ) -> Option<CoalescedRead> {
        let mut members = Vec::new();
        let (range, alignment) = Self::coalesce_into(wanted, seed_idx, config, &mut members)?;
        Some(CoalescedRead {
            range,
            alignment,
            members,
        })
    }

    /// Coalesces neighbors around `seed_idx` in offset-sorted `wanted`, writing sorted member
    /// indices into `members` (reusing its capacity) and returning `(aligned_range, max_align)`.
    ///
    /// Invariants:
    /// - `wanted` MUST be sorted in non-decreasing order of `offset`.
    /// - Always includes `seed_idx` (even if the seed itself exceeds `config.max_size`, after
    ///   aligning `seed.offset` down to `seed.alignment`).
    /// - Grows both left and right within `config.distance` and `config.max_size`.
    /// - Oversized neighbors whose inclusion would push `new_end - aligned_new_start > max_size`
    ///   are **skipped without stopping** so smaller subsequent neighbors within `distance` can
    ///   still join!
    pub fn coalesce_into(
        wanted: &[CoalesceCandidate],
        seed_idx: usize,
        config: CoalesceConfig,
        members: &mut Vec<usize>,
    ) -> Option<(Range<u64>, Alignment)> {
        debug_assert!(wanted.windows(2).all(|w| w[0].offset <= w[1].offset));
        let seed = *wanted.get(seed_idx)?;
        members.clear();
        members.push(seed_idx);

        let mut max_align = seed.alignment;
        let mut start = Self::align_down(seed.offset, max_align);
        let mut end = seed.end();

        // Track candidate window `[win_lo..win_hi)` already considered around `seed_idx`.
        // Oversized candidates skipped inside `[win_lo..win_hi)` are recorded in a small stack
        // buffer (`SmallVec` / `Vec` only when non-empty) so the common monotonic sweep touches
        // each neighbor ONCE in O(M) without repeated `binary_search` + `Vec::insert`!
        let mut skipped: Vec<usize> = Vec::new();
        let mut left_cursor = seed_idx;
        let mut right_cursor = seed_idx + 1;

        loop {
            let prev_count = members.len();
            let min_possible_offset = end.saturating_sub(config.max_size);

            // Re-check any previously skipped candidates that might now fit (e.g. if an earlier
            // neighbor was skipped due to `distance` or read-amplification rather than `max_size`).
            if !skipped.is_empty() {
                let mut write = 0usize;
                for i in 0..skipped.len() {
                    let idx = skipped[i];
                    let cand = wanted[idx];
                    if cand.offset < min_possible_offset {
                        continue;
                    }
                    let cand_end = cand.end();
                    let gap = if cand_end < start {
                        start - cand_end
                    } else {
                        cand.offset.saturating_sub(end)
                    };
                    if gap <= config.distance {
                        let cand_align = max_align.max(cand.alignment);
                        let new_start = Self::align_down(start.min(cand.offset), cand_align);
                        let new_end = end.max(cand_end);
                        let span = new_end.saturating_sub(new_start);
                        if span > config.max_size {
                            // Exceeds `max_size` permanently (since `[start..end)` only grows!).
                            continue;
                        }
                        if gap <= config.unconditional_gap {
                            start = new_start;
                            end = new_end;
                            max_align = cand_align;
                            members.push(idx);
                            continue;
                        }
                        if let Some((comb_start, comb_align)) = Self::recheck_within_waste_budget(
                            wanted,
                            members,
                            &skipped[..write],
                            &skipped[i + 1..],
                            idx,
                            new_start..new_end,
                            cand_align,
                            config.max_size,
                        ) {
                            start = comb_start;
                            end = new_end;
                            max_align = comb_align;
                            members.push(idx);
                            continue;
                        }
                    }
                    skipped[write] = idx;
                    write += 1;
                }
                skipped.truncate(write);
            }

            // Advance `left_cursor` leftward once per element: O(M) total across all iterations!
            while left_cursor > 0 {
                let idx = left_cursor - 1;
                let cand = wanted[idx];
                if cand.offset < end.saturating_sub(config.max_size) {
                    break;
                }
                left_cursor = idx;
                let cand_end = cand.end();
                let gap = start.saturating_sub(cand_end);
                if gap > config.distance {
                    // Could still have an earlier entry with a larger `cand_end`, or become
                    // reachable if `start` moves left; keep in `skipped` only if its own size fits.
                    if cand.len <= config.max_size {
                        skipped.push(idx);
                    }
                    continue;
                }
                let cand_align = max_align.max(cand.alignment);
                let new_start = Self::align_down(start.min(cand.offset), cand_align);
                let new_end = end.max(cand_end);
                if new_end.saturating_sub(new_start) <= config.max_size {
                    if gap <= config.unconditional_gap {
                        start = new_start;
                        end = new_end;
                        max_align = cand_align;
                        members.push(idx);
                    } else if let Some((comb_start, comb_align)) = Self::admit_with_skipped(
                        wanted,
                        members,
                        &mut skipped,
                        idx,
                        new_start..new_end,
                        cand_align,
                        gap,
                        config,
                    ) {
                        start = comb_start;
                        end = new_end;
                        max_align = comb_align;
                    } else {
                        skipped.push(idx);
                    }
                }
                // Oversized neighbor (`new_end - new_start > max_size`) is skipped permanently!
            }

            // Advance `right_cursor` rightward once per element: O(M) total across all iterations!
            while right_cursor < wanted.len() {
                let idx = right_cursor;
                let cand = wanted[idx];
                let gap = cand.offset.saturating_sub(end);
                if gap > config.distance {
                    break;
                }
                right_cursor += 1;
                let cand_align = max_align.max(cand.alignment);
                let new_start = Self::align_down(start.min(cand.offset), cand_align);
                let new_end = end.max(cand.end());
                if new_end.saturating_sub(new_start) <= config.max_size {
                    if gap <= config.unconditional_gap {
                        start = new_start;
                        end = new_end;
                        max_align = cand_align;
                        members.push(idx);
                    } else if let Some((comb_start, comb_align)) = Self::admit_with_skipped(
                        wanted,
                        members,
                        &mut skipped,
                        idx,
                        new_start..new_end,
                        cand_align,
                        gap,
                        config,
                    ) {
                        start = comb_start;
                        end = new_end;
                        max_align = comb_align;
                    } else {
                        skipped.push(idx);
                    }
                }
                // Oversized neighbor (`new_end - new_start > max_size`) is skipped permanently!
            }

            if members.len() == prev_count {
                break;
            }
        }

        members.sort_unstable();
        Some((start..end, max_align))
    }

    #[allow(clippy::too_many_arguments)]
    fn recheck_within_waste_budget(
        wanted: &[CoalesceCandidate],
        members: &[usize],
        skipped_head: &[usize],
        skipped_tail: &[usize],
        cand_idx: usize,
        range: Range<u64>,
        mut comb_align: Alignment,
        max_size: u64,
    ) -> Option<(u64, Alignment)> {
        let mut intervals = Vec::with_capacity(members.len() + 4);
        for &m in members {
            let c = wanted[m];
            intervals.push((c.offset, c.end()));
        }
        let cand = wanted[cand_idx];
        intervals.push((cand.offset, cand.end()));
        for &s in skipped_head.iter().chain(skipped_tail.iter()) {
            let sc = wanted[s];
            if sc.offset >= range.start && sc.end() <= range.end {
                let next_align = comb_align.max(sc.alignment);
                let next_start = Self::align_down(range.start, next_align);
                if range.end.saturating_sub(next_start) <= max_size {
                    comb_align = next_align;
                    intervals.push((sc.offset, sc.end()));
                }
            }
        }
        let comb_start = Self::align_down(range.start, comb_align);
        let span = range.end.saturating_sub(comb_start);
        if span <= max_size && span <= Self::union_len(&mut intervals).saturating_mul(2) {
            Some((comb_start, comb_align))
        } else {
            None
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn admit_with_skipped(
        wanted: &[CoalesceCandidate],
        members: &mut Vec<usize>,
        skipped: &mut Vec<usize>,
        cand_idx: usize,
        range: Range<u64>,
        mut comb_align: Alignment,
        gap: u64,
        config: CoalesceConfig,
    ) -> Option<(u64, Alignment)> {
        let cand = wanted[cand_idx];
        // NVMe/local-disk bounded gap guard: never bridge a gap larger than `unconditional_gap`
        // if doing so copies more dead gap bytes than the next range itself.
        if gap > config.unconditional_gap
            && config.unconditional_gap < config.distance
            && config.distance < 256 * 1024
            && gap > cand.len
        {
            return None;
        }
        let max_size = config.max_size;
        let mut intervals = Vec::with_capacity(members.len() + skipped.len() + 1);
        for &m in members.iter() {
            let c = wanted[m];
            intervals.push((c.offset, c.end()));
        }
        intervals.push((cand.offset, cand.end()));
        for &s in skipped.iter() {
            let sc = wanted[s];
            if sc.offset >= range.start && sc.end() <= range.end {
                let next_align = comb_align.max(sc.alignment);
                let next_start = Self::align_down(range.start, next_align);
                if range.end.saturating_sub(next_start) <= max_size {
                    comb_align = next_align;
                    intervals.push((sc.offset, sc.end()));
                }
            }
        }
        let comb_start = Self::align_down(range.start, comb_align);
        let span = range.end.saturating_sub(comb_start);
        if span > max_size {
            return None;
        }
        let useful = Self::union_len(&mut intervals);
        if span > useful.saturating_mul(2) {
            return None;
        }
        skipped.retain(|&s| {
            let sc = wanted[s];
            if sc.offset >= range.start && sc.end() <= range.end && sc.alignment <= comb_align {
                members.push(s);
                false
            } else {
                true
            }
        });
        members.push(cand_idx);
        Some((comb_start, comb_align))
    }

    fn union_len(intervals: &mut [(u64, u64)]) -> u64 {
        if intervals.is_empty() {
            return 0;
        }
        intervals.sort_unstable_by_key(|&(s, _)| s);
        let mut total = 0u64;
        let (mut cur_s, mut cur_e) = intervals[0];
        for &(s, e) in &intervals[1..] {
            if s <= cur_e {
                cur_e = cur_e.max(e);
            } else {
                total = total.saturating_add(cur_e.saturating_sub(cur_s));
                cur_s = s;
                cur_e = e;
            }
        }
        total.saturating_add(cur_e.saturating_sub(cur_s))
    }

    #[inline]
    fn align_down(offset: u64, align: Alignment) -> u64 {
        let mask = (align.as_usize() as u64) - 1;
        offset & !mask
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skips_oversized_neighbor_without_stopping_and_aligns_start() {
        let cfg = CoalesceConfig::new(1_024, 8_192);
        let a1 = Alignment::new(1);
        let a4096 = Alignment::new(4096);

        let wanted = [
            // 0: small left neighbor within distance
            CoalesceCandidate::new(4_100, 200, a1),
            // 1: huge neighbor starting at 4_400 of len 16_384 (exceeds max_size=8_192!)
            CoalesceCandidate::new(4_400, 16_384, a1),
            // 2: seed at 4_500..5_000
            CoalesceCandidate::new(4_500, 500, a1),
            // 3: huge right neighbor at 5_100 of len 20_000 (must be skipped!)
            CoalesceCandidate::new(5_100, 20_000, a1),
            // 4: small right neighbor at 5_200..5_600 requiring 4096-byte alignment!
            CoalesceCandidate::new(5_200, 400, a4096),
            // 5: far neighbor beyond distance=1_024
            CoalesceCandidate::new(9_000, 100, a1),
        ];

        let res = Coalescer::coalesce(&wanted, 2, cfg);
        assert!(res.is_some());
        if let Some(coalesced) = res {
            // Aligned start of 4_100 down to 4096 is 4_096; end is 5_600; span = 1_504 <= 8_192.
            assert_eq!(coalesced.range, 4_096..5_600);
            assert_eq!(coalesced.alignment, a4096);
            assert_eq!(coalesced.members, vec![0, 2, 4]);
        }
    }

    #[test]
    fn oversized_seed_is_still_emitted_alone() {
        let cfg = CoalesceConfig::new(512, 4_096);
        let wanted = [
            CoalesceCandidate::new(100, 100, Alignment::new(1)),
            CoalesceCandidate::new(300, 16_384, Alignment::new(256)),
            CoalesceCandidate::new(16_700, 100, Alignment::new(1)),
        ];
        let res = Coalescer::coalesce(&wanted, 1, cfg);
        assert!(res.is_some());
        if let Some(coalesced) = res {
            // 300 aligned down to 256 is 256; end is 300 + 16_384 = 16_684.
            assert_eq!(coalesced.range, 256..16_684);
            assert_eq!(coalesced.alignment, Alignment::new(256));
            assert_eq!(coalesced.members, vec![1]);
        }
    }

    #[test]
    fn object_store_waste_guard_rejects_sparse_narrow_projection_but_merges_dense_clusters() {
        let cfg = CoalesceConfig::object_store();
        let a1 = Alignment::new(1);

        // 1. Exact TPC-H Q18 Parquet RowGroup geometry:
        //    `l_orderkey` (120 KiB) --784 KiB unprojected gap-- `l_quantity` (86 KiB)
        //    --763 KiB unprojected gap-- next RG `l_orderkey` (114 KiB).
        //    Both gaps are < 1 MiB (`distance`), yet bridging them would amplify transfer by 4.8x!
        let sparse = [
            CoalesceCandidate::new(14 * 1024, 120 * 1024, a1),
            CoalesceCandidate::new(918 * 1024, 86 * 1024, a1),
            CoalesceCandidate::new(1_767 * 1024, 114 * 1024, a1),
        ];
        let r0 = Coalescer::coalesce(&sparse, 0, cfg).expect("seed 0");
        assert_eq!(
            r0.members,
            vec![0],
            "must not bridge 784 KiB gap for 120+86 KiB"
        );
        assert_eq!(r0.range, (14 * 1024)..(134 * 1024));

        let r1 = Coalescer::coalesce(&sparse, 1, cfg).expect("seed 1");
        assert_eq!(
            r1.members,
            vec![1],
            "must not bridge 763 KiB gap for 86+114 KiB"
        );

        // 2. Dense multi-column cluster across a 600 KiB gap:
        //    [500 KiB] --600 KiB gap-- [1 KiB][500 KiB] -> useful = 1,001 KiB, span = 1,601 KiB <= 2x!
        let dense = [
            CoalesceCandidate::new(0, 500 * 1024, a1),
            CoalesceCandidate::new(1_100 * 1024, 1024, a1),
            CoalesceCandidate::new(1_101 * 1024, 500 * 1024, a1),
        ];
        let rd = Coalescer::coalesce(&dense, 0, cfg).expect("dense seed 0");
        assert_eq!(rd.members, vec![0, 1, 2]);
        assert_eq!(rd.range, 0..(1_601 * 1024));

        // 3. Nearby selective page/zone cluster within `unconditional_gap` (`<= 128 KiB`):
        //    [16 KiB] --96 KiB gap-- [16 KiB] -> merged unconditionally to save S3 RTTs!
        let nearby = [
            CoalesceCandidate::new(0, 16 * 1024, a1),
            CoalesceCandidate::new(112 * 1024, 16 * 1024, a1),
        ];
        let rn = Coalescer::coalesce(&nearby, 0, cfg).expect("nearby seed 0");
        assert_eq!(rn.members, vec![0, 1]);
        assert_eq!(rn.range, 0..(128 * 1024));
    }

    #[test]
    fn skipped_candidates_preserve_alignment_and_max_size_under_waste_guard() {
        let a1 = Alignment::new(1);
        let a4096 = Alignment::new(4_096);
        let a65536 = Alignment::new(65_536);

        // 1. `admit_with_skipped` alignment contract:
        //    `cand0` sits at `65_536..65_736` with `a65536` (initially skipped beyond `distance = 20_000`
        //    from seed at `90_000..100_000`).
        //    `cand1` at `68_000..80_000` (`a4096`) aligns `range.start` down from `68_000` to `65_536` (`comb_start`),
        //    pulling `cand0` into `[comb_start, range.start)`!
        //    `max_size = 34_500`: `100_000 - 65_536 = 34_464 <= 34_500` fits! When `cand0` is evaluated on
        //    the next pass, `max_align` MUST be raised to `a65536` (never silently left at `a4096`!).
        let cfg_align = CoalesceConfig::new(25_000, 34_500).with_unconditional_gap(4_096);
        let wanted_align = [
            CoalesceCandidate::new(65_536, 200, a65536),
            CoalesceCandidate::new(68_000, 12_000, a4096),
            CoalesceCandidate::new(90_000, 10_000, a1),
        ];
        let ra = Coalescer::coalesce(&wanted_align, 2, cfg_align).expect("seed 2");
        assert_eq!(ra.members, vec![0, 1, 2]);
        assert_eq!(ra.alignment, a65536);
        assert_eq!(ra.range.start % 65_536, 0);
        assert!(ra.range.end - ra.range.start <= 34_500);

        // 2. If `cand0` at `65_600..65_800` requires `a65536` (`align_down(65_600, 65536) = 65_536`)
        //    with `max_size = 34_400` (`100_000 - 65_536 = 34_464 > 34_400`), `cand0` MUST be rejected
        //    without violating `max_size` (`cand1` with `a4096` aligns `69_632` -> `100_000 - 69_632 = 30_368 <= 34_400`).
        let cfg_tight = CoalesceConfig::new(25_000, 34_400).with_unconditional_gap(4_096);
        let wanted_tight = [
            CoalesceCandidate::new(65_600, 200, a65536),
            CoalesceCandidate::new(70_000, 12_000, a4096),
            CoalesceCandidate::new(90_000, 10_000, a1),
        ];
        let rt = Coalescer::coalesce(&wanted_tight, 2, cfg_tight).expect("seed 2 tight");
        assert_eq!(rt.members, vec![1, 2]);
        assert_eq!(rt.alignment, a4096);
        assert!(rt.range.end - rt.range.start <= 34_400);

        // 3. Phantom-bytes guard: an interior skipped candidate whose `a65536` alignment exceeds `max_size`
        //    must NOT contribute phantom `useful` bytes to admit another sparse candidate!
        let cfg_phantom = CoalesceConfig::new(40_000, 50_000).with_unconditional_gap(1_024);
        let wanted_phantom = [
            // Seed at 50_000..60_000 (10k useful). Aligning down to 65_536 would start at 0 -> span >= 95k > 50k!
            CoalesceCandidate::new(50_000, 10_000, a1),
            // Interior candidate 70_000..85_000 (15k) requiring `a65536`: `align_down(50_000, 65536) = 0`,
            // pushing `span = 85_000 > max_size (50_000)` -> permanently oversized due to alignment!
            CoalesceCandidate::new(70_000, 15_000, a65536),
            // Candidate at 85_000..95_000 (10k, `a1`): without phantom 15k from item 1, useful = 20k,
            // span = 45_000 > 2 * 20_000 (40_000) -> MUST be rejected!
            CoalesceCandidate::new(85_000, 10_000, a1),
        ];
        let rp = Coalescer::coalesce(&wanted_phantom, 0, cfg_phantom).expect("seed 0 phantom");
        assert_eq!(rp.members, vec![0]);
    }

    #[test]
    fn nvme_per_gap_guard_rejects_dead_gap_larger_than_next_range() {
        let a1 = Alignment::new(1);
        let cfg = CoalesceConfig::nvme();
        assert_eq!(cfg.distance, 16 * 1024);
        assert_eq!(cfg.unconditional_gap, 4 * 1024);

        // Large accumulated useful bytes (100 KiB), followed by a 10 KiB gap (> 4 KiB)
        // to a small 4 KiB range: gap (10 KiB) > next.len (4 KiB), so must NOT bridge!
        let wanted = [
            CoalesceCandidate::new(0, 100 * 1024, a1),
            CoalesceCandidate::new(110 * 1024, 4 * 1024, a1),
        ];
        let r = Coalescer::coalesce(&wanted, 0, cfg).expect("seed 0");
        assert_eq!(r.members, vec![0]);

        // Same 10 KiB gap to a 16 KiB range: gap (10 KiB) <= next.len (16 KiB), so bridges!
        let wanted_bridge = [
            CoalesceCandidate::new(0, 100 * 1024, a1),
            CoalesceCandidate::new(110 * 1024, 16 * 1024, a1),
        ];
        let rb = Coalescer::coalesce(&wanted_bridge, 0, cfg).expect("seed 0 bridge");
        assert_eq!(rb.members, vec![0, 1]);
    }
}
