//! Bitmap operations whose cost must stay independent of the enclosing row domain.

use std::ops::Range;

use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut};
use vortex_mask::{AllOr, Mask};

use super::{RowSet, RowSetRepr};

impl RowSet {
    /// Count maximal contiguous runs without enumerating bitmap positions.
    #[must_use]
    pub fn run_count(&self) -> u64 {
        let mut runs = 0;
        if let Self(RowSetRepr::Bitmap { mask, .. }) = self
            && let AllOr::Some(bits) = mask.bit_buffer()
        {
            let mut previous = 0;
            for word in bits.chunks().iter_padded() {
                let starts = word & !((word << 1) | previous);
                runs += u64::from(starts.count_ones());
                previous = word >> 63;
            }
        } else {
            self.visit_runs(|_| runs += 1);
        }
        runs
    }

    /// Stream the holes inside each run. A tiny mask in a multi-billion
    /// row domain needs only the result intervals, even across long gaps.
    pub(super) fn subtract_bitmap(runs: &[Range<u64>], base: u64, mask: &Mask) -> Self {
        let end = base.saturating_add(mask.len() as u64);
        let bits = match mask.bit_buffer() {
            AllOr::None => return Self::from_normalized_runs(runs.to_vec()),
            AllOr::All => {
                let hole = base..end;
                let holes = std::slice::from_ref(&hole);
                return Self::from_normalized_runs(Self::difference_runs(runs, holes));
            }
            AllOr::Some(bits) => bits.as_view(),
        };
        let mut result = Vec::with_capacity(runs.len());
        for run in runs {
            let lo = base.max(run.start);
            let hi = end.min(run.end);
            let mut cursor = run.start;
            if lo < hi {
                let start = usize::try_from(lo - base).unwrap_or(0);
                let stop = usize::try_from(hi - base).unwrap_or(mask.len());
                for (s, e) in bits.slice(start..stop).set_slices() {
                    let hole = lo + s as u64;
                    if cursor < hole {
                        result.push(cursor..hole);
                    }
                    cursor = lo + e as u64;
                }
            }
            if cursor < run.end {
                result.push(cursor..run.end);
            }
        }
        Self::from_normalized_runs(result)
    }

    /// Projects `subset` (guaranteed `subset ⊆ self`) into `self`'s dense positional coordinates
    /// `[0..self.len())`.
    ///
    /// Uses word-level 64-bit bit-compression for `Bitmap ⊇ Bitmap` (and `Bitmap ⊇ Any`) and
    /// bulk run-length sweeps (`append_n`) for `Runs`, avoiding per-bit `to_runs_vec()` loops.
    #[must_use]
    pub fn subset_positional_mask(&self, subset: &Self) -> Mask {
        let total = usize::try_from(self.len()).unwrap_or(0);
        if subset.is_empty() || total == 0 {
            return Mask::new_false(total);
        }
        if subset.len() == self.len() {
            return Mask::new_true(total);
        }
        match self {
            Self(RowSetRepr::Empty) => Mask::new_false(0),
            Self(RowSetRepr::Range(range)) => subset
                .slice_to_mask(range.clone())
                .unwrap_or_else(|| Mask::new_false(total)),
            Self(RowSetRepr::Bitmap { base, mask }) => {
                let Some(end) = base.checked_add(mask.len() as u64) else {
                    return compress_runs_subset(&self.to_runs_vec(), &subset.to_runs_vec(), total);
                };
                match mask.bit_buffer() {
                    AllOr::None => Mask::new_false(0),
                    AllOr::All => subset
                        .slice_to_mask(*base..end)
                        .unwrap_or_else(|| Mask::new_false(total)),
                    AllOr::Some(sup_bits) => {
                        let sub_mask = match subset {
                            Self(RowSetRepr::Bitmap {
                                base: sub_base,
                                mask: sub_mask,
                            }) if *sub_base == *base && sub_mask.len() == mask.len() => {
                                Some(sub_mask.clone())
                            }
                            _ => subset.slice_to_mask(*base..end),
                        };
                        let Some(sub_mask) = sub_mask else {
                            return Mask::new_false(total);
                        };
                        match sub_mask.bit_buffer() {
                            AllOr::None => Mask::new_false(total),
                            AllOr::All => Mask::new_true(total),
                            AllOr::Some(sub_bits) => {
                                compress_bitmap_subset(sup_bits, sub_bits, total)
                            }
                        }
                    }
                }
            }
            Self(RowSetRepr::Indices(sup_ids)) => {
                let mut bits = BitBufferMut::with_capacity(total);
                match subset {
                    Self(RowSetRepr::Indices(sub_ids)) => {
                        let mut sub_idx = 0usize;
                        for &row in sup_ids.iter() {
                            while sub_idx < sub_ids.len() && sub_ids[sub_idx] < row {
                                sub_idx += 1;
                            }
                            let hit = sub_idx < sub_ids.len() && sub_ids[sub_idx] == row;
                            bits.append(hit);
                        }
                    }
                    _ => {
                        for &row in sup_ids.iter() {
                            bits.append(subset.contains(row));
                        }
                    }
                }
                Mask::from_buffer(bits.freeze())
            }
            Self(RowSetRepr::Runs(sup_runs)) => match subset {
                Self(RowSetRepr::Runs(sub_runs)) => compress_runs_subset(sup_runs, sub_runs, total),
                _ => compress_runs_subset(sup_runs, &subset.to_runs_vec(), total),
            },
            Self(RowSetRepr::Roaring(_)) => {
                compress_runs_subset(&self.to_runs_vec(), &subset.to_runs_vec(), total)
            }
        }
    }
}

/// Project the subset into the positions of its parent. Padded input words
/// contribute no extra positions. At most one complete word lands per step.
#[inline(always)]
fn pack_subset(
    sup: &BitBuffer,
    sub: &BitBuffer,
    total: usize,
    extract: impl Fn(u64, u64) -> u64,
) -> Mask {
    let mut words = BufferMut::<u64>::with_capacity(total.div_ceil(64));
    let mut pending = 0u128;
    let mut bits = 0;
    for (mask, data) in sup.chunks().iter_padded().zip(sub.chunks().iter_padded()) {
        if mask == 0 {
            continue;
        }
        pending |= u128::from(extract(data, mask)) << bits;
        bits += mask.count_ones();
        if bits >= 64 {
            words.push((pending as u64).to_le());
            pending >>= 64;
            bits -= 64;
        }
    }
    if bits != 0 {
        words.push((pending as u64).to_le());
    }
    Mask::from_buffer(BitBuffer::new(words.freeze().into_byte_buffer(), total))
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "bmi2,popcnt")]
fn pack_bmi2(sup: &BitBuffer, sub: &BitBuffer, total: usize) -> Mask {
    pack_subset(sup, sub, total, |data, mask| {
        std::arch::x86_64::_pext_u64(data, mask)
    })
}

#[allow(unsafe_code, reason = "The CPU features are checked before dispatch.")]
fn compress_bitmap_subset(sup: &BitBuffer, sub: &BitBuffer, total: usize) -> Mask {
    debug_assert_eq!(sup.len(), sub.len());
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("bmi2") && std::is_x86_feature_detected!("popcnt") {
        // SAFETY: both features were checked above.
        return unsafe { pack_bmi2(sup, sub, total) };
    }
    pack_subset(sup, sub, total, |data, mut mask| {
        let data = data & mask;
        if data == 0 || mask == u64::MAX {
            return data;
        }
        if data == mask {
            return (1 << mask.count_ones()) - 1;
        }
        let mut out = 0;
        let mut bit = 0;
        while mask != 0 {
            out |= ((data >> mask.trailing_zeros()) & 1) << bit;
            mask &= mask - 1;
            bit += 1;
        }
        out
    })
}

fn compress_runs_subset(sup_runs: &[Range<u64>], sub_runs: &[Range<u64>], total: usize) -> Mask {
    let mut bits = BitBufferMut::with_capacity(total);
    let mut sub_idx = 0usize;
    for run in sup_runs {
        let mut cursor = run.start;
        while sub_idx < sub_runs.len() && sub_runs[sub_idx].end <= cursor {
            sub_idx += 1;
        }
        while sub_idx < sub_runs.len() && sub_runs[sub_idx].start < run.end {
            let sub = &sub_runs[sub_idx];
            let lo = cursor.max(sub.start);
            let hi = run.end.min(sub.end);
            if lo > cursor {
                bits.append_n(false, usize::try_from(lo - cursor).unwrap_or(0));
            }
            if hi > lo {
                bits.append_n(true, usize::try_from(hi - lo).unwrap_or(0));
            }
            cursor = hi;
            if sub.end <= run.end {
                sub_idx += 1;
            } else {
                break;
            }
        }
        if cursor < run.end {
            bits.append_n(false, usize::try_from(run.end - cursor).unwrap_or(0));
        }
    }
    debug_assert_eq!(bits.len(), total);
    Mask::from_buffer(bits.freeze())
}

#[cfg(test)]
mod tests {
    use vortex_mask::Mask;

    use super::{RowSet, RowSetRepr};

    #[test]
    fn tiny_bitmap_subtraction_preserves_long_runs_across_gaps() {
        let base = 1_u64 << 35;
        let mask =
            RowSet::from_mask(base, Mask::from_indices(13, [1, 2, 3, 5, 9, 10, 11])).unwrap();
        let domain = RowSet::from_range(0..u64::MAX);
        let diff = domain.difference(&mask);
        assert!(matches!(diff, RowSet(RowSetRepr::Runs(_))));
        assert_eq!(
            diff.to_runs_vec(),
            [
                0..base + 1,
                base + 4..base + 5,
                base + 6..base + 9,
                base + 12..u64::MAX
            ]
        );
        let runs = RowSet::from_ranges([0..base + 2, base + 3..base + 5, base + 10..u64::MAX]);
        assert_eq!(
            runs.difference(&mask).to_runs_vec(),
            [0..base + 1, base + 4..base + 5, base + 12..u64::MAX]
        );
    }

    fn oracle_subset_positional_mask(superset: &RowSet, subset: &RowSet) -> Mask {
        let mut out = Vec::with_capacity(usize::try_from(superset.len()).unwrap_or(0));
        for run in superset.to_runs_vec() {
            for row in run {
                out.push(subset.contains(row));
            }
        }
        Mask::from_buffer(vortex_buffer::BitBuffer::from_iter(out))
    }

    #[test]
    fn subset_positional_mask_matches_oracle_across_skewed_selectivities_and_offsets() {
        let mut rng = 0x1234_5678_9ABC_DEF0_u64;
        let mut next = || {
            rng = rng
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            rng
        };

        // Cover 0%, 0.1%, 50%, 99.9%, 100% selectivities across word boundaries & bit offsets.
        let selectivities_ppm = [0_u64, 1_000, 500_000, 999_000, 1_000_000];
        let lengths = [0usize, 1, 7, 63, 64, 65, 127, 128, 129, 513, 2049];

        for &len in &lengths {
            for &sup_ppm in &selectivities_ppm {
                for &sub_ppm in &selectivities_ppm {
                    let sup_bools: Vec<bool> =
                        (0..len).map(|_| (next() % 1_000_000) < sup_ppm).collect();
                    let sub_bools: Vec<bool> = sup_bools
                        .iter()
                        .map(|&s| s && ((next() % 1_000_000) < sub_ppm))
                        .collect();

                    let base = 17_u64;
                    let sup_bm = RowSet::from_mask(
                        base,
                        Mask::from_buffer(vortex_buffer::BitBuffer::from_iter(
                            sup_bools.iter().copied(),
                        )),
                    )
                    .unwrap();
                    let sub_bm = RowSet::from_mask(
                        base,
                        Mask::from_buffer(vortex_buffer::BitBuffer::from_iter(
                            sub_bools.iter().copied(),
                        )),
                    )
                    .unwrap();
                    let expected = oracle_subset_positional_mask(&sup_bm, &sub_bm);
                    assert_eq!(
                        sup_bm.subset_positional_mask(&sub_bm),
                        expected,
                        "len={len} sup_ppm={sup_ppm} sub_ppm={sub_ppm}"
                    );

                    // Also test bit-sliced (non-zero bit offset) BitBuffers directly!
                    if len >= 19 {
                        let offset = (next() % 13) as usize + 1;
                        let slice_len = len - offset;
                        let sup_sliced = vortex_buffer::BitBuffer::from_iter(sup_bools)
                            .slice(offset..offset + slice_len);
                        let sub_sliced = vortex_buffer::BitBuffer::from_iter(sub_bools)
                            .slice(offset..offset + slice_len);
                        let sup_rs =
                            RowSet::from_mask(base + offset as u64, Mask::from_buffer(sup_sliced))
                                .unwrap();
                        let sub_rs =
                            RowSet::from_mask(base + offset as u64, Mask::from_buffer(sub_sliced))
                                .unwrap();
                        assert_eq!(
                            sup_rs.subset_positional_mask(&sub_rs),
                            oracle_subset_positional_mask(&sup_rs, &sub_rs),
                            "sliced offset={offset} len={slice_len}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn subset_positional_mask_matches_oracle_across_all_representations() {
        let base_rows = [1_u64, 2, 3, 10, 11, 12, 13, 25, 26, 100, 101, 102, 500];
        let sub_rows = [2_u64, 10, 11, 26, 100, 102];

        let sup_variants = [
            RowSet::from_indices(base_rows.to_vec()).unwrap(),
            RowSet::from_ranges([1..4, 10..14, 25..27, 100..103, 500..501]),
            RowSet::from_mask(
                0,
                Mask::from_indices(512, base_rows.iter().map(|&r| r as usize)),
            )
            .unwrap(),
            RowSet::from_roaring(base_rows.iter().copied().collect()).unwrap(),
        ];
        let sub_variants = [
            RowSet::from_indices(sub_rows.to_vec()).unwrap(),
            RowSet::from_ranges([2..3, 10..12, 26..27, 100..101, 102..103]),
            RowSet::from_mask(
                1,
                Mask::from_indices(510, sub_rows.iter().map(|&r| (r - 1) as usize)),
            )
            .unwrap(),
            RowSet::from_roaring(sub_rows.iter().copied().collect()).unwrap(),
        ];

        for sup in &sup_variants {
            for sub in &sub_variants {
                assert_eq!(
                    sup.subset_positional_mask(sub),
                    oracle_subset_positional_mask(sup, sub)
                );
            }
        }
    }
}

#[test]
fn word_transitions_match_run_enumeration_on_sliced_masks() {
    let bits = BitBuffer::collect_bool(513, |i| i % 7 < 4 || (61..130).contains(&i));
    for offset in 0..64 {
        for n in [1, 63, 64, 65, 129, 316] {
            let rows = RowSet::from_mask(17, Mask::from(bits.slice(offset..offset + n))).unwrap();
            assert_eq!(rows.run_count(), rows.to_runs_vec().len() as u64);
        }
    }
}
