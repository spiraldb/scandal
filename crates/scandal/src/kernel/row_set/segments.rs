//! Count selected rows in physical segments without materializing intersections.

use std::ops::Range;
use std::sync::Arc;

use vortex_mask::{AllOr, Mask};

use super::{RowSet, RowSetRepr};

/// A suspended projection retains only the shared selection, boundaries and
/// cursors. No list of intersections is built ahead of consumption.
#[derive(Debug)]
pub(crate) struct SelectedSegments {
    selected: RowSet,
    morsel: Range<u64>,
    ends: Arc<[u64]>,
    reverse: bool,
    start: u64,
    boundary: usize,
    // Unconsumed entries of a run or index array, in physical order.
    entries: Range<usize>,
}

impl RowSet {
    /// Approximate retained bytes when the selection outlives its morsel.
    /// Charge shared slices to each owner. Roaring is priced as raw indices
    /// to avoid walking every container during admission.
    pub(crate) fn selection_bytes(&self) -> usize {
        match self {
            Self(RowSetRepr::Empty) | Self(RowSetRepr::Range(_)) => 0,
            Self(RowSetRepr::Runs(runs)) => size_of_val(runs.as_ref()),
            Self(RowSetRepr::Indices(rows)) => size_of_val(rows.as_ref()),
            Self(RowSetRepr::Bitmap {
                mask: Mask::Values(values),
                ..
            }) => values
                .bit_buffer()
                .len()
                .div_ceil(8)
                .saturating_add(values.cached_indices().map_or(0, size_of_val))
                .saturating_add(values.cached_slices().map_or(0, size_of_val)),
            Self(RowSetRepr::Bitmap { .. }) => 0,
            Self(RowSetRepr::Roaring(rows)) => usize::try_from(rows.len())
                .unwrap_or(usize::MAX)
                .saturating_mul(size_of::<u64>()),
        }
    }

    /// Nonempty segments in delivery order. Both the morsel and the sorted exclusive
    /// ends are global delivery coordinates. The selection stays morsel-local and
    /// forward even when the projected array is delivered in reverse.
    pub(crate) fn into_selected_segments(
        self,
        morsel: Range<u64>,
        ends: Arc<[u64]>,
        reverse: bool,
    ) -> SelectedSegments {
        let len = match &self {
            Self(RowSetRepr::Runs(runs)) => runs.len(),
            Self(RowSetRepr::Indices(rows)) => rows.len(),
            _ => 0,
        };
        SelectedSegments {
            start: morsel.start,
            boundary: ends.partition_point(|&end| end <= morsel.start),
            selected: self,
            morsel,
            ends,
            reverse,
            entries: 0..len,
        }
    }
}

impl Iterator for SelectedSegments {
    type Item = (Range<u64>, u64);

    fn next(&mut self) -> Option<Self::Item> {
        while self.start < self.morsel.end {
            let end = self.ends.get(self.boundary).copied().unwrap_or(u64::MAX);
            let segment = self.start..end.min(self.morsel.end);
            let local = if self.reverse {
                self.morsel.end - segment.end..self.morsel.end - segment.start
            } else {
                segment.start - self.morsel.start..segment.end - self.morsel.start
            };
            self.start = segment.end;
            self.boundary += 1;
            let count = self.consume(local);
            if count != 0 {
                return Some((segment, count));
            }
            if self.start == self.morsel.end {
                return None;
            }

            // Seek only after a miss. Galloping bounds the search by the
            // gap crossed, even for alternating empty and occupied cuts.
            let Some(row) = self.next_delivery_row() else {
                self.start = self.morsel.end;
                return None;
            };
            let remaining = &self.ends[self.boundary..];
            let mut limit = 1;
            while limit < remaining.len() && remaining[limit - 1] <= row {
                limit = limit.saturating_mul(2);
            }
            let skipped =
                remaining[..limit.min(remaining.len())].partition_point(|&end| end <= row);
            if skipped != 0 {
                self.start = remaining[skipped - 1];
                self.boundary += skipped;
            }
        }
        None
    }
}

impl SelectedSegments {
    fn consume(&mut self, local: Range<u64>) -> u64 {
        let entries = &mut self.entries;
        match &self.selected {
            RowSet(RowSetRepr::Empty) => 0,
            RowSet(RowSetRepr::Range(range)) => overlap(range, &local),
            RowSet(RowSetRepr::Runs(runs)) => {
                let mut count = 0;
                // Retain a straddling run for the next segment.
                while entries.start < entries.end {
                    if self.reverse {
                        let run = &runs[entries.end - 1];
                        count += overlap(run, &local);
                        if run.start < local.start {
                            break;
                        }
                        entries.end -= 1;
                    } else {
                        let run = &runs[entries.start];
                        count += overlap(run, &local);
                        if run.end > local.end {
                            break;
                        }
                        entries.start += 1;
                    }
                }
                count
            }
            RowSet(RowSetRepr::Indices(rows)) => {
                let mut count = 0;
                if self.reverse {
                    while entries.start < entries.end && rows[entries.end - 1] >= local.start {
                        entries.end -= 1;
                        count += u64::from(rows[entries.end] < local.end);
                    }
                } else {
                    while entries.start < entries.end && rows[entries.start] < local.end {
                        count += 1;
                        entries.start += 1;
                    }
                }
                count
            }
            RowSet(RowSetRepr::Roaring(rows)) => rows.range_cardinality(local),
            RowSet(RowSetRepr::Bitmap { base, mask }) => {
                let offset = |row: u64| {
                    usize::try_from(row.saturating_sub(*base))
                        .unwrap_or(usize::MAX)
                        .min(mask.len())
                };
                let bits = offset(local.start)..offset(local.end);
                match mask.bit_buffer() {
                    AllOr::None => 0,
                    AllOr::All => bits.len() as u64,
                    AllOr::Some(buffer) => buffer.slice(bits).true_count() as u64,
                }
            }
        }
    }

    // After a miss the nearest unconsumed run cannot straddle the cut.
    fn next_delivery_row(&self) -> Option<u64> {
        if !self.reverse {
            let row = match &self.selected {
                RowSet(RowSetRepr::Runs(runs)) => runs.get(self.entries.start)?.start,
                RowSet(RowSetRepr::Indices(rows)) => *rows.get(self.entries.start)?,
                other => other.first_at_or_after(self.start - self.morsel.start)?,
            };
            return self.morsel.start.checked_add(row);
        }

        let last = self.morsel.end - self.start - 1;
        let row = match &self.selected {
            RowSet(RowSetRepr::Empty) => return None,
            RowSet(RowSetRepr::Range(range)) => range.end.checked_sub(1)?,
            RowSet(RowSetRepr::Runs(runs)) => runs[self.entries.clone()].last()?.end - 1,
            RowSet(RowSetRepr::Indices(rows)) => *rows[self.entries.clone()].last()?,
            RowSet(RowSetRepr::Roaring(rows)) => {
                let mut iter = rows.iter();
                iter.advance_back_to(last);
                iter.next_back()?
            }
            RowSet(RowSetRepr::Bitmap { base, mask }) => {
                let len = usize::try_from(last.checked_sub(*base)? + 1)
                    .unwrap_or(usize::MAX)
                    .min(mask.len());
                let offset = match mask.bit_buffer() {
                    AllOr::None => return None,
                    AllOr::All => len.checked_sub(1)?,
                    AllOr::Some(buffer) => buffer.slice(0..len).last_set_index()?,
                };
                base.checked_add(offset as u64)?
            }
        };
        self.morsel.end.checked_sub(row)?.checked_sub(1)
    }
}

fn overlap(a: &Range<u64>, b: &Range<u64>) -> u64 {
    a.end.min(b.end).saturating_sub(a.start.max(b.start))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_mask::Mask;

    use super::RowSet;

    #[test]
    fn retained_mask_accounts_for_cached_views_without_requesting_them() {
        let mask = Mask::from_indices(65_536, (0..65_536).step_by(2));
        let rows = RowSet::from_mask(0, mask.clone()).unwrap();
        let before = rows.selection_bytes();
        let Mask::Values(values) = &mask else {
            unreachable!()
        };
        assert!(values.cached_slices().is_none());
        let points = size_of_val(values.indices());
        let runs = size_of_val(values.slices());
        assert_eq!(rows.selection_bytes(), 8192 + points + runs);
        assert!(before < rows.selection_bytes());
    }

    #[test]
    fn segment_counts_match_physical_rows_in_both_directions() {
        // Partial first/last segments, runs crossing multiple boundaries, an
        // anchored bitmap and a long hole with no output.
        let rows: Vec<u64> = (2..18).chain(33..39).chain(43..44).collect();
        let ends = [3, 8, 13, 14, 20, 26, 29, 38, 40, 42, 51, 60, 70];
        for selected in [
            RowSet::empty(),
            RowSet::from_range(0..47),
            RowSet::from_range(4..30),
            RowSet::from_ranges([2..18, 33..39, 43..44]),
            RowSet::indexed(Arc::from(rows.as_slice())).unwrap(),
            RowSet::from_mask(2, Mask::from_iter((2..44).map(|row| rows.contains(&row)))).unwrap(),
            RowSet::from_roaring(rows.iter().copied().collect()).unwrap(),
        ] {
            for reverse in [false, true] {
                let mut expected = Vec::new();
                for pair in ends.windows(2) {
                    let span = pair[0].max(10)..pair[1].min(57);
                    let count = span
                        .clone()
                        .filter(|&row| selected.contains(if reverse { 56 - row } else { row - 10 }))
                        .count();
                    if count != 0 {
                        expected.push((span, count as u64));
                    }
                }
                let actual: Vec<_> = selected
                    .clone()
                    .into_selected_segments(10..57, Arc::from(ends), reverse)
                    .collect();
                assert_eq!(actual, expected, "{selected:?}, reverse={reverse}");
            }
        }
    }

    #[test]
    fn sparse_gaps_resume_at_the_containing_cut_and_include_the_uncut_tail() {
        let ends: Arc<[u64]> = (1..=10_000).map(|i| i * 10).collect();
        let rows = [0, 1, 49_999, 50_000, 99_999];
        for selected in [
            RowSet::indexed(Arc::from(rows)).unwrap(),
            RowSet::from_ranges([0..2, 49_999..50_001, 99_999..100_000]),
            RowSet::from_roaring(rows.into_iter().collect()).unwrap(),
            RowSet::from_mask(0, Mask::from_iter((0..100_000).map(|i| rows.contains(&i)))).unwrap(),
        ] {
            for reverse in [false, true] {
                let mut cursor =
                    selected
                        .clone()
                        .into_selected_segments(1..100_001, ends.clone(), reverse);
                assert_eq!(cursor.next(), Some((1..10, if reverse { 1 } else { 2 })));
                assert_eq!(cursor.next(), Some((50_000..50_010, 2)));
                if reverse {
                    assert_eq!(cursor.next(), Some((99_990..100_000, 1)));
                }
                assert_eq!(cursor.next(), Some((100_000..100_001, 1)));
                assert_eq!(cursor.next(), None);
            }
        }
    }
}
