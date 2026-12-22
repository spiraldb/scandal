//! Filter resident ordinals before choosing a row mask representation.

use std::sync::Arc;

use super::{RowSet, RowSetRepr};

/// Shared ordinals whose row mask is materialized only after pruning.
#[derive(Clone, Debug, Default)]
pub struct SortedPositions(Arc<[u64]>);

impl SortedPositions {
    /// Sort and deduplicate once across all windows.
    #[must_use]
    pub fn new(mut positions: Vec<u64>) -> Self {
        positions.sort_unstable();
        positions.dedup();
        Self(positions.into())
    }

    /// Keep only positions selected by `live`. The exclusive upper bound
    /// also filters out u64::MAX, which cannot belong to a RowSet.
    #[must_use]
    pub fn intersect(&self, live: &RowSet) -> RowSet {
        let Some(bounds) = live.bounds() else {
            return RowSet::empty();
        };
        let start = self.0.partition_point(|&row| row < bounds.start);
        let end = self.0.partition_point(|&row| row < bounds.end);
        let points = &self.0[start..end];
        // For explicit runs the cost of seeking depends on the number of
        // intervals, even when millions of live rows flank a pruned gap.
        let probes = match live.repr() {
            RowSetRepr::Range(_) => return RowSet::from_sorted_unique_indices(points.to_vec()),
            RowSetRepr::Runs(runs) => runs.len(),
            _ => usize::try_from(live.len()).unwrap_or(usize::MAX),
        };
        if points.len() <= probes {
            return live.filter_sorted_points(points, true);
        }

        // Keep searches independent so a sparse probe need not wait for
        // the previous probe to establish the start of its search window.
        if let RowSetRepr::Indices(rows) = live.repr() {
            let mut selected = Vec::with_capacity(rows.len());
            for &row in rows.iter() {
                if points.binary_search(&row).is_ok() {
                    selected.push(row);
                }
            }
            return RowSet::from_sorted_unique_indices(selected);
        }

        let mut selected = Vec::new();
        live.visit_runs(|run| {
            let start = points.partition_point(|&row| row < run.start);
            if run.end - run.start == 1 {
                if points.get(start) == Some(&run.start) {
                    selected.push(run.start);
                }
            } else {
                let end = points.partition_point(|&row| row < run.end);
                selected.extend_from_slice(&points[start..end]);
            }
        });
        RowSet::from_sorted_unique_indices(selected)
    }
}

#[cfg(test)]
mod tests {
    use std::hint::black_box;
    use std::time::Instant;

    use super::{RowSet, SortedPositions};
    use vortex_error::VortexResult;

    #[test]
    fn long_runs_skip_a_dense_gap_and_keep_only_matching_edges() -> VortexResult<()> {
        let live = RowSet::from_ranges([0..5_000_000, 5_100_000..10_100_000]);
        let positions = SortedPositions::new((4_999_998..5_100_002).collect());
        let expected = RowSet::from_indices(vec![4_999_998, 4_999_999, 5_100_000, 5_100_001])?;
        assert_eq!(positions.intersect(&live), expected);
        Ok(())
    }

    #[test]
    fn positions_match_membership_across_selectivities() -> VortexResult<()> {
        for stride in [1, 3, 101] {
            let raw = (0..10_000).rev().step_by(stride).chain([3, 3, u64::MAX]);
            let positions = SortedPositions::new(raw.clone().collect());
            for count in [0, 1, 500, 999, 1000] {
                let rows = (0..10_000).filter(|i| i * 7919 % 1000 < count);
                let live = RowSet::from_indices(rows.clone().collect())?;
                let runs = RowSet::from_ranges(rows.map(|i| i..i + 1));
                let expected =
                    RowSet::from_indices(raw.clone().filter(|&i| live.contains(i)).collect())?;
                assert_eq!(positions.intersect(&live), expected);
                assert_eq!(positions.intersect(&runs), expected);
            }
        }
        Ok(())
    }

    #[test]
    #[ignore = "manual paired measurements"]
    fn position_mask_work() -> VortexResult<()> {
        for stride in [1001, 1] {
            let rows = (0..1_000_000_u64).step_by(stride);
            let survivors = RowSet::from_indices(rows.clone().collect())?;
            let expected = RowSet::from_indices(rows.filter(|row| row % 2 == 0).collect())?;
            let positions = (0..1_000_000).step_by(2).collect::<Vec<_>>();
            let count = positions.len();
            let source = SortedPositions::new(positions);
            assert_eq!(source.intersect(&survivors), expected);
            let repeats = if stride == 1 { 32 } else { 1024 };
            let start = Instant::now();
            for _ in 0..repeats {
                black_box(source.intersect(&survivors));
            }
            let elapsed = start.elapsed();
            eprintln!(
                "positions={count} survivors={} matches={} intersections={repeats} elapsed={elapsed:?}",
                survivors.len(),
                expected.len(),
            );
        }
        Ok(())
    }
}
