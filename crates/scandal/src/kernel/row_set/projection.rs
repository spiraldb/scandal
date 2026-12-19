use super::RowSet;
use vortex_mask::Mask;

impl RowSet {
    /// Trade fragmented async decoder calls for one span and a local mask.
    /// Async leaves own their I/O, so these limits bound extra rows, not bytes.
    pub(crate) fn projection_span(&self) -> Option<(Self, Mask)> {
        const MAX_ROWS: u64 = 1 << 20;
        const MAX_EXPANSION: u64 = 16;
        const MAX_GAP: u64 = 256;

        let bounds = self.bounds()?;
        let width = bounds.end - bounds.start;
        if width == self.len()
            || width > MAX_ROWS
            || width > self.len().saturating_mul(MAX_EXPANSION)
        {
            return None;
        }
        let mut end = bounds.start;
        let mut largest_gap = 0;
        let mut run_count = 0usize;
        self.visit_runs(|run| {
            largest_gap = largest_gap.max(run.start - end);
            end = run.end;
            run_count += 1;
        });
        if run_count < 3 || largest_gap > MAX_GAP {
            return None;
        }
        let mask = self.slice_to_mask(bounds.clone())?;
        Some((Self::from_range(bounds), mask))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projection_span_bounds_expansion_and_rebases_mask() {
        let base = u64::MAX - 100;
        let rows =
            RowSet::from_ranges([base..base + 1, base + 15..base + 16, base + 31..base + 32]);
        let (span, mask) = rows.projection_span().unwrap();
        assert_eq!(span.bounds(), Some(base..base + 32));
        assert_eq!(span.intersect_by_rank(&mask), rows);
        for exact in [
            RowSet::empty(),
            span,
            RowSet::from_ranges([base..base + 1, base + 31..base + 32]),
            RowSet::from_ranges([1..2, 16..17, 50..51]),
            RowSet::from_ranges([1..24, 281..304, 306..310]),
            RowSet::from_ranges([0..10, 11..12, 13..1_048_577]),
        ] {
            assert!(exact.projection_span().is_none());
        }
    }
}
