//! Bitmap operations whose cost must stay independent of the enclosing row domain.

use std::ops::Range;

use vortex_mask::{AllOr, Mask};

use super::{RowSet, RowSetRepr};

// As for Roaring, a 4K-bit window occupies the space of 32 interval descriptors.
const WINDOW: usize = 4096;
const FRAGMENTS: usize = 32;

impl RowSet {
    /// A single hole may span many empty partitions. Preserve exact
    /// candidate intervals on small masks and skip unoccupied windows on large ones.
    pub(crate) fn needs_candidate_spans(&self) -> bool {
        match self {
            Self(RowSetRepr::Empty) | Self(RowSetRepr::Range(_)) => false,
            Self(RowSetRepr::Bitmap { mask, .. }) => mask.false_count() != 0,
            _ => true,
        }
    }

    pub(super) fn visit_bitmap_spans<E>(
        base: u64,
        mask: &Mask,
        mut visit: impl FnMut(Range<u64>) -> Result<(), E>,
    ) -> Result<(), E> {
        let AllOr::Some(bits) = mask.bit_buffer() else {
            // All-true masks take the dense path.
            return Ok(());
        };
        let row = |i: usize| base.saturating_add(i as u64);
        if mask.len() <= WINDOW
            || mask.true_count() <= FRAGMENTS.max(mask.len() / (WINDOW / FRAGMENTS))
        {
            for (start, end) in bits.set_slices() {
                visit(row(start)..row(end))?;
            }
            return Ok(());
        }

        // Look only at the edges of occupied windows, coalescing neighbours.
        // This bounds work on checkerboards and still skips large empty gaps
        // between individually dense clusters. Keep both endpoints selected.
        let mut pending: Option<Range<u64>> = None;
        for start in (0..mask.len()).step_by(WINDOW) {
            let window = bits.slice(start..mask.len().min(start + WINDOW));
            if let Some(first) = window.set_indices().next() {
                let end = row(start + window.last_set_index().unwrap_or(first) + 1);
                pending.get_or_insert_with(|| row(start + first)..end).end = end;
            } else if let Some(span) = pending.take() {
                visit(span)?;
            }
        }
        if let Some(span) = pending {
            visit(span)?;
        }
        Ok(())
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

    #[test]
    fn candidate_spans_skip_empty_windows_between_dense_clusters() {
        let len = 1 << 20;
        let width = len / 4;
        for n in [1, width] {
            let mask = Mask::from_indices(len, (0..n).chain(len - n..len));
            let rows = RowSet::from_mask(7, mask).unwrap();
            let mut spans = Vec::new();
            rows.try_visit_candidate_spans(|span| {
                spans.push(span);
                Ok::<_, ()>(())
            })
            .unwrap();
            let end = 7 + len as u64;
            assert_eq!(spans, [7..7 + n as u64, end - n as u64..end]);
        }
    }
}
