//! Whole-zone eligibility for exact physical aggregate states.

use std::ops::Range;

use crate::plan::{RowSet, ZoneBounds, ZoneMask};

/// A validated partition and the selection against which its partials are valid.
/// No restriction on a zone can be inferred from either endpoint alone.
pub(in crate::scan) struct ZoneCoverage<'a> {
    bounds: &'a ZoneBounds,
    rows: &'a RowSet,
    whole: ZoneMask,
    all_whole: bool,
}

impl<'a> ZoneCoverage<'a> {
    pub(in crate::scan) fn new(
        bounds: &'a ZoneBounds,
        row_count: u64,
        rows: &'a RowSet,
    ) -> Option<Self> {
        if bounds.is_empty() || !bounds.covers(row_count) {
            return None;
        }
        let selected = rows.checked_row_count_within(row_count)?;
        let mut live = Vec::new();
        live.try_reserve_exact(bounds.len()).ok()?;
        let mut remaining = selected;
        if selected == row_count || selected == 0 {
            live.resize(bounds.len(), selected == row_count);
            remaining = 0;
        } else {
            for idx in 0..bounds.len() {
                let zone = bounds.range(idx)?;
                let len = zone.end - zone.start;
                let whole = len <= remaining && rows.covers_range(zone);
                if whole {
                    remaining -= len;
                }
                live.push(whole);
            }
        }
        Some(Self {
            bounds,
            rows,
            whole: ZoneMask { live },
            all_whole: remaining == 0,
        })
    }

    pub(in crate::scan) fn bounds(&self) -> &'a ZoneBounds {
        self.bounds
    }

    pub(in crate::scan) fn whole(&self) -> &ZoneMask {
        &self.whole
    }

    /// True if every selected row belongs to a fully selected zone.
    pub(in crate::scan) fn all_whole(&self) -> bool {
        self.all_whole
    }

    /// Subtract only complete zones actually consumed by the fold. Coalesce
    /// adjacent spans before doing a single set difference on fragmented input.
    pub(in crate::scan) fn residual(&self, folded: &ZoneMask) -> RowSet {
        if folded.live.len() != self.whole.live.len() {
            return self.rows.clone();
        }
        if self.all_whole && folded == &self.whole {
            return RowSet::empty();
        }
        let mut removed: Vec<Range<u64>> = Vec::new();
        for (idx, (&whole, &done)) in self.whole.live.iter().zip(&folded.live).enumerate() {
            if whole
                && done
                && let Some(zone) = self.bounds.range(idx)
            {
                if let Some(prev) = removed.last_mut()
                    && prev.end == zone.start
                {
                    prev.end = zone.end;
                } else {
                    removed.push(zone);
                }
            }
        }
        self.rows
            .difference(&RowSet::from_sorted_disjoint_runs(removed))
    }
}

#[cfg(test)]
mod tests {
    use roaring::RoaringTreemap;
    use vortex_mask::Mask;

    use super::*;

    #[test]
    fn differential_whole_and_residual_across_representations() -> Result<(), &'static str> {
        let count = 4097;
        let mut ragged = Vec::new();
        let mut start = 0;
        while start < count {
            let end = (start + 1 + start % 13).min(count);
            ragged.push(start..end);
            start = end;
        }
        let partitions = [
            ZoneBounds::Fixed {
                zone_len: 4,
                row_count: count,
            },
            ZoneBounds::Ragged(ragged.into()),
        ];
        for rate in [0, 1, 500, 999, 1000] {
            let selected = |r: u64| (r * 131 + 17) % 1000 < rate;
            let points: Vec<_> = (0..count).filter(|&r| selected(r)).collect();
            let tree = RoaringTreemap::from_iter(points.iter().copied());
            let sets = [
                RowSet::from_ranges(points.iter().map(|&r| r..r + 1)),
                RowSet::Bitmap {
                    base: 0,
                    mask: Mask::from_iter((0..count).map(selected)),
                },
                RowSet::Roaring(tree.into()),
                RowSet::Indices(points.into()),
            ];
            for bounds in &partitions {
                let mut expected = Vec::new();
                let mut residual = Vec::new();
                let mut partial = false;
                let folded = ZoneMask {
                    live: (0..bounds.len()).map(|i| i % 3 != 1).collect(),
                };
                for (idx, &done) in folded.live.iter().enumerate() {
                    let zone = bounds.range(idx).ok_or("missing zone")?;
                    let full = zone.clone().all(selected);
                    expected.push(full);
                    partial |= !full && zone.clone().any(selected);
                    if !full || !done {
                        residual.extend(zone.filter(|&r| selected(r)));
                    }
                }
                let remaining = RowSet::from_indices(residual);
                for rows in &sets {
                    let coverage =
                        ZoneCoverage::new(bounds, count, rows).ok_or("valid partition rejected")?;
                    assert_eq!(coverage.whole().live, expected);
                    assert_eq!(coverage.all_whole(), !partial);
                    assert_eq!(coverage.residual(&folded), remaining);
                    assert_eq!(coverage.residual(&ZoneMask { live: vec![] }), *rows);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn exact_noncontiguous_selection_crossing_32_bit_boundary() -> Result<(), &'static str> {
        let mid = 1_u64 << 32;
        let bounds = ZoneBounds::Ragged(
            [
                0..mid - 2,
                mid - 2..mid + 2,
                mid + 2..mid + 4,
                mid + 4..mid + 5,
            ]
            .into(),
        );
        let rows = RowSet::Bitmap {
            base: mid - 3,
            mask: Mask::from_iter([false, true, true, true, true, false, false, true]),
        };
        let coverage = ZoneCoverage::new(&bounds, mid + 5, &rows).ok_or("valid partition")?;
        assert!(coverage.all_whole());
        assert_eq!(coverage.whole().live, [false, true, false, true]);
        assert!(coverage.residual(coverage.whole()).is_empty());
        let folded = ZoneMask {
            live: vec![true, true, false, false],
        };
        assert_eq!(
            coverage.residual(&folded),
            RowSet::from_range(mid + 4..mid + 5)
        );
        Ok(())
    }

    #[test]
    fn rejects_invalid_domains_and_selections_before_folding() {
        let rows = RowSet::from_range(0..6);
        for bounds in [
            ZoneBounds::Fixed {
                zone_len: 0,
                row_count: 6,
            },
            ZoneBounds::Ragged([0..2, 3..6].into()),
            ZoneBounds::Ragged([0..4, 3..6].into()),
            ZoneBounds::Ragged([0..3, 3..3, 3..6].into()),
            ZoneBounds::Ragged([0..2, 2..5].into()),
        ] {
            assert!(ZoneCoverage::new(&bounds, 6, &rows).is_none());
        }
        let bounds = ZoneBounds::Ragged([0..3, 3..6].into());
        for invalid in [
            RowSet::from_range(0..7),
            RowSet::Runs([0..3, 2..5].into()),
            RowSet::Indices([0, 1, 1, 3, 4, 5].into()),
            RowSet::Bitmap {
                base: 5,
                mask: Mask::from_iter([false, true]),
            },
        ] {
            assert!(ZoneCoverage::new(&bounds, 6, &invalid).is_none());
        }
        let high = ZoneBounds::Fixed {
            zone_len: u64::MAX,
            row_count: u64::MAX,
        };
        let overflow = RowSet::Indices([u64::MAX].into());
        assert!(ZoneCoverage::new(&high, u64::MAX, &overflow).is_none());
    }
}
