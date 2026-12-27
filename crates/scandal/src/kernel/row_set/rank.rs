//! Rank in a compacted column. Gaps in the physical selection have zero
//! width in the result, including gaps between overlapping list views.

use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use super::{RowSet, RowSetRepr};

// One cumulative count per cache line of bits. A fragmented filter must not
// expand into one pair of u64s per surviving run.
const BLOCK: usize = 512;

/// Index for counting and cutting shared sparse selections without copying runs.
pub enum RowRanks {
    /// Exclusive physical and packed ends of each run.
    Runs(Vec<(u64, u64)>),
    Bitmap {
        base: u64,
        bits: BitBuffer,
        prefix: Vec<u64>,
    },
}

impl RowSet {
    /// Apply a filter on compacted values to their physical source positions.
    /// The mask must contain one entry per selected row, in selection order.
    pub fn try_intersect_by_rank(&self, mask: &Mask) -> VortexResult<Self> {
        vortex_ensure!(
            self.len() == mask.len() as u64,
            "Filter mask has {} entries for {} selected rows",
            mask.len(),
            self.len()
        );
        Ok(self.intersect_by_rank(mask))
    }

    /// Restrict the selected rows by a mask in packed row order.
    #[must_use]
    pub(crate) fn intersect_by_rank(&self, mask: &Mask) -> Self {
        debug_assert_eq!(self.len(), mask.len() as u64);
        let surv = mask.true_count();
        if surv == 0 {
            return RowSet(RowSetRepr::Empty);
        }
        if surv == mask.len() {
            return self.clone();
        }
        match self {
            RowSet(RowSetRepr::Range(range))
                if range.end.saturating_sub(range.start)
                    == u64::try_from(mask.len()).unwrap_or(u64::MAX) =>
            {
                return RowSet::bounded_mask(range.start, mask.clone());
            }
            RowSet(RowSetRepr::Indices(ids)) if ids.len() == mask.len() => {
                return RowSet::from_sorted_unique_indices(
                    mask.to_bit_buffer()
                        .set_indices()
                        .map(|pos| ids[pos])
                        .collect(),
                );
            }
            RowSet(RowSetRepr::Bitmap { base, mask: prev }) if prev.true_count() == mask.len() => {
                return RowSet::bounded_mask(*base, prev.intersect_by_rank(mask));
            }
            _ => {}
        }
        let runs = self.to_runs_vec();
        let mut narrowed = Vec::with_capacity(surv);
        let mut run_idx = 0usize;
        let mut prefix = 0usize;
        for pos in mask.to_bit_buffer().set_indices() {
            while run_idx < runs.len() {
                walked!(1);
                let r_len = usize::try_from(runs[run_idx].end - runs[run_idx].start).unwrap_or(0);
                if pos < prefix + r_len {
                    narrowed.push(runs[run_idx].start + u64::try_from(pos - prefix).unwrap_or(0));
                    break;
                }
                prefix += r_len;
                run_idx += 1;
            }
        }
        RowSet::from_sorted_unique_indices(narrowed)
    }

    /// First `count` survivors in delivery order, still in physical coordinates.
    /// Locate one cut without expanding a fragmented mask or a long run.
    pub fn delivery_prefix(&self, count: u64, reverse: bool) -> Self {
        if count == 0 {
            return Self::empty();
        }
        if count >= self.len() {
            return self.clone();
        }
        let mut rank = if reverse {
            self.len() - count
        } else {
            count - 1
        };
        let cut = match self.repr() {
            RowSetRepr::Empty => None,
            RowSetRepr::Range(rows) => Some(rows.start + rank),
            RowSetRepr::Runs(runs) => runs.iter().find_map(|run| {
                walked!(1);
                let len = run.end - run.start;
                if rank < len {
                    Some(run.start + rank)
                } else {
                    rank -= len;
                    None
                }
            }),
            RowSetRepr::Bitmap { base, mask } => Some(*base + mask.rank(rank as usize) as u64),
            RowSetRepr::Indices(rows) => Some(rows[rank as usize]),
            RowSetRepr::Roaring(rows) => rows.select(rank),
        };
        match cut {
            Some(row) if reverse => self.intersect_range(row..u64::MAX),
            Some(row) => self.intersect_range(0..row + 1),
            None => self.clone(),
        }
    }

    pub fn ranks(&self) -> RowRanks {
        let mut count = 0;
        if let Self(RowSetRepr::Bitmap { base, mask }) = self {
            let bits = mask.to_bit_buffer();
            let mut prefix = Vec::with_capacity(bits.len() / BLOCK + 1);
            prefix.push(0);
            for end in (BLOCK..=bits.len()).step_by(BLOCK) {
                count += bits.count_range(end - BLOCK, end) as u64;
                prefix.push(count);
            }
            return RowRanks::Bitmap {
                base: *base,
                bits,
                prefix,
            };
        }
        let mut runs = Vec::new();
        self.visit_runs(|run| {
            count += run.end - run.start;
            runs.push((run.end, count));
        });
        RowRanks::Runs(runs)
    }
}

impl RowRanks {
    /// Address of the zero-based packed position.
    pub fn select(&self, position: u64) -> Option<u64> {
        match self {
            Self::Runs(runs) => {
                let i = runs.partition_point(|&(_, count)| count <= position);
                let &(end, count) = runs.get(i)?;
                Some(end - (count - position))
            }
            Self::Bitmap { base, bits, prefix } => {
                let block = prefix.partition_point(|&n| n <= position) - 1;
                let from = block * BLOCK;
                let mut left = position - prefix[block];
                for i in from..bits.len().min(from + BLOCK) {
                    if bits.value(i) {
                        if left == 0 {
                            return Some(*base + i as u64);
                        }
                        left -= 1;
                    }
                }
                None
            }
        }
    }

    /// Number of selected positions strictly below a physical boundary.
    /// The packed image of [a,b) is rank(a)..rank(b), even after filtering.
    pub fn before(&self, boundary: u64) -> u64 {
        let runs = match self {
            Self::Bitmap { base, bits, prefix } => {
                let end = boundary.saturating_sub(*base).min(bits.len() as u64) as usize;
                let block = end / BLOCK;
                return prefix[block] + bits.count_range(block * BLOCK, end) as u64;
            }
            Self::Runs(runs) => runs,
        };
        let index = runs.partition_point(|&(end, _)| end <= boundary);
        let prefix = if index == 0 { 0 } else { runs[index - 1].1 };
        match runs.get(index) {
            None => prefix,
            Some(&(end, count)) => prefix.max(count.saturating_sub(end - boundary)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_buffer::BitBuffer;

    #[test]
    fn packed_filter_rejects_a_physical_mask_even_when_all_true() {
        let rows = RowSet::from_ranges([0..2, 8..10]);
        assert!(rows.try_intersect_by_rank(&Mask::new_true(10)).is_err());
        assert!(rows.try_intersect_by_rank(&Mask::new_false(3)).is_err());
    }

    #[test]
    fn fragmented_mask_ranks_match_physical_positions() {
        let mask = Mask::from_iter((0..1050).map(|i| i % 3 == 1));
        for len in [BLOCK - 1, BLOCK, BLOCK * 2 + 1] {
            let rows = RowSet::from_mask(17, mask.slice(5..5 + len)).unwrap();
            let ranks = rows.ranks();
            for (i, row) in rows.to_runs_vec().into_iter().flatten().enumerate() {
                assert_eq!(ranks.select(i as u64), Some(row));
            }
            assert_eq!(ranks.select(rows.len()), None);
            let mut count = 0;
            for i in 0..len as u64 + 25 {
                assert_eq!(ranks.before(i), count);
                count += u64::from(rows.contains(i));
            }
        }
    }

    #[test]
    fn every_boundary_matches_compaction_including_gaps() {
        for bits in 0..1_u32 << 10 {
            let selected: Vec<u64> = (0..10).filter(|&i| bits & (1 << i) != 0).collect();
            let ranks = RowSet::from_indices(selected.clone()).unwrap().ranks();
            for (i, &row) in selected.iter().enumerate() {
                assert_eq!(ranks.select(i as u64), Some(row));
            }
            assert_eq!(ranks.select(selected.len() as u64), None);
            for boundary in 0..=11 {
                assert_eq!(
                    ranks.before(boundary),
                    selected.iter().filter(|&&i| i < boundary).count() as u64
                );
            }
        }
        let ranks = RowSet::from_ranges([1..4, u64::MAX - 2..u64::MAX]).ranks();
        assert_eq!(ranks.before(u64::MAX - 3), 3);
        assert_eq!(ranks.before(u64::MAX), 5);
    }

    #[test]
    fn lifting_packed_intersections_matches_physical_membership() {
        for selection in 0..128_u32 {
            let selected: Vec<u64> = (0..7).filter(|&i| selection & (1 << i) != 0).collect();
            let ranks = RowSet::from_indices(selected.clone()).unwrap().ranks();
            let physical = Mask::from_iter((0..7).map(|i| selected.contains(&i)));
            for request in 0..128_u32 {
                let requested = |i: u64| request & (1 << i) != 0;
                let packed = Mask::from_iter(selected.iter().copied().map(requested));
                let lifted = physical.intersect_by_rank(&packed);
                for i in 0..7 {
                    let expected = selected.contains(&i) && requested(i);
                    assert_eq!(lifted.value(i as usize), expected);
                    if selected.contains(&i) {
                        assert_eq!(packed.value(ranks.before(i) as usize), expected);
                    }
                }
            }
        }
    }

    #[test]
    fn packed_positions_cross_run_boundaries_without_counting_gaps() {
        let rows = RowSet::from_ranges([11..14, 50_000..50_003]);
        let keep = Mask::from_iter([false, false, true, true, false, true]);
        let actual = rows.intersect_by_rank(&keep);
        assert_eq!(
            actual.to_runs_vec(),
            [13..14, 50_000..50_001, 50_002..50_003]
        );
    }

    fn make_mask(len: usize, ppm: u32, offset: usize) -> Mask {
        let bits: Vec<bool> = (0..len + offset)
            .map(|i| ((i as u64 * 2654435761) % 1_000_000) < u64::from(ppm))
            .collect();
        let buf = BitBuffer::from_iter(bits).slice(offset..offset + len);
        Mask::from_buffer(buf)
    }

    #[test]
    fn delivery_prefix_matches_sorted_positions_across_representations() {
        let base = u64::MAX - 4099;
        for ppm in [0, 1_000, 500_000, 999_000, 1_000_000] {
            let mask = make_mask(4099, ppm, 13);
            let ids: Vec<_> = (0..mask.len())
                .filter(|&i| mask.value(i))
                .map(|i| base + i as u64)
                .collect();
            for rows in [
                RowSet::from_mask(base, mask).unwrap(),
                RowSet::from_ranges(ids.iter().map(|&i| i..i + 1)),
                RowSet::indexed(ids.clone().into()).unwrap(),
                RowSet::from_roaring(ids.iter().copied().collect()).unwrap(),
            ] {
                for n in [0, 1, 13, 512, ids.len(), ids.len() + 1] {
                    let end = n.min(ids.len());
                    for (reverse, expected) in
                        [(false, &ids[..end]), (true, &ids[ids.len() - end..])]
                    {
                        let prefix = rows.delivery_prefix(n as u64, reverse);
                        let actual: Vec<_> = prefix.to_runs_vec().into_iter().flatten().collect();
                        assert_eq!(actual, expected);
                    }
                }
            }
        }
    }

    #[test]
    fn intersect_by_rank_matches_physical_rows() {
        let selectivities = [0u32, 1_000, 50_000, 500_000, 999_000, 1_000_000];
        for &prev_offset in &[0usize, 3, 17] {
            for &mask_offset in &[0usize, 5, 13] {
                for &prev_ppm in &selectivities {
                    let prev = make_mask(4099, prev_ppm, prev_offset);
                    let rank_len = prev.true_count();
                    for &mask_ppm in &selectivities {
                        let mask = make_mask(rank_len, mask_ppm, mask_offset);
                        let base = 987;
                        let expected: Vec<_> = (0..prev.len())
                            .filter(|&i| prev.value(i))
                            .enumerate()
                            .filter(|(rank, _)| mask.value(*rank))
                            .map(|(_, i)| base + i as u64)
                            .collect();
                        let rows = RowSet::from_mask(base, prev.clone()).unwrap();
                        let got: Vec<_> = rows
                            .intersect_by_rank(&mask)
                            .to_runs_vec()
                            .into_iter()
                            .flatten()
                            .collect();
                        assert_eq!(
                            got, expected,
                            "prev={prev_ppm}, mask={mask_ppm}, offsets={prev_offset}/{mask_offset}"
                        );
                    }
                }
            }
        }
    }
}
