//! Rank in a compacted column. Gaps in the physical selection have zero
//! width in the result, including gaps between overlapping list views.

use super::RowSet;

/// Each entry records the exclusive physical and packed ends of a run.
pub(crate) struct RowRanks(Vec<(u64, u64)>);

impl RowSet {
    pub(crate) fn ranks(&self) -> RowRanks {
        let mut count = 0;
        RowRanks(
            self.to_runs_vec()
                .into_iter()
                .map(|run| {
                    count += run.end - run.start;
                    (run.end, count)
                })
                .collect(),
        )
    }
}

impl RowRanks {
    /// Number of selected positions strictly below a physical boundary.
    /// The packed image of [a,b) is rank(a)..rank(b), even after filtering.
    pub(crate) fn before(&self, boundary: u64) -> u64 {
        let index = self.0.partition_point(|&(end, _)| end <= boundary);
        let prefix = if index == 0 { 0 } else { self.0[index - 1].1 };
        match self.0.get(index) {
            None => prefix,
            Some(&(end, count)) => prefix.max(count.saturating_sub(end - boundary)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_mask::Mask;

    #[test]
    fn every_boundary_matches_compaction_including_gaps() {
        for bits in 0..1_u32 << 10 {
            let selected: Vec<u64> = (0..10).filter(|&i| bits & (1 << i) != 0).collect();
            let ranks = RowSet::from_indices(selected.clone()).ranks();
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
            let ranks = RowSet::from_indices(selected.clone()).ranks();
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
}
