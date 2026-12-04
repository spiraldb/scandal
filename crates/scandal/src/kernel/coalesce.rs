//! Pure synchronous bidirectional aligned range `Coalescer`.
//!
//! Grows a seed read bidirectionally across offset-sorted `(Range<u64>, Alignment)` candidates
//! within `CoalesceConfig { distance, max_size }`, aligning the start offset down to the maximal
//! member `Alignment`, and skipping oversized neighbors without prematurely halting growth.

use std::ops::Range;

use vortex_buffer::Alignment;

/// Byte-distance and total-span bounds for physical read coalescing.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CoalesceConfig {
    /// Maximum empty byte gap between adjacent merged ranges.
    pub distance: u64,
    /// Maximum total byte span (`end - aligned_start`) of a single coalesced read.
    pub max_size: u64,
}

impl CoalesceConfig {
    /// Creates a `CoalesceConfig` with explicit `distance` and `max_size`.
    #[must_use]
    pub const fn new(distance: u64, max_size: u64) -> Self {
        Self { distance, max_size }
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

    /// Preset for local NVMe SSD (`distance = 128 KiB`, `max_size = 2 MiB`).
    #[must_use]
    pub const fn nvme() -> Self {
        Self::new(128 * 1024, 2 << 20)
    }

    /// Preset for high-TTFB cloud object stores (`distance = 1 MiB`, `max_size = 16 MiB`).
    #[must_use]
    pub const fn object_store() -> Self {
        Self::new(1 << 20, 16 << 20)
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
            // neighbor was skipped due to `distance` rather than `max_size`).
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
                        if new_end.saturating_sub(new_start) <= config.max_size {
                            start = new_start;
                            end = new_end;
                            max_align = cand_align;
                            members.push(idx);
                            continue;
                        }
                        // Exceeds `max_size` permanently (since `[start..end)` only grows!).
                        continue;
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
                if start.saturating_sub(cand_end) > config.distance {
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
                    start = new_start;
                    end = new_end;
                    max_align = cand_align;
                    members.push(idx);
                }
                // Oversized neighbor (`new_end - new_start > max_size`) is skipped permanently!
            }

            // Advance `right_cursor` rightward once per element: O(M) total across all iterations!
            while right_cursor < wanted.len() {
                let idx = right_cursor;
                let cand = wanted[idx];
                if cand.offset.saturating_sub(end) > config.distance {
                    break;
                }
                right_cursor += 1;
                let cand_align = max_align.max(cand.alignment);
                let new_start = Self::align_down(start.min(cand.offset), cand_align);
                let new_end = end.max(cand.end());
                if new_end.saturating_sub(new_start) <= config.max_size {
                    start = new_start;
                    end = new_end;
                    max_align = cand_align;
                    members.push(idx);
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
}
