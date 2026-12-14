//! Compact selections in the ordinal space of a validated zone partition.

use std::ops::Range;

use vortex_buffer::BitBufferMut;
use vortex_mask::{AllOr, Mask};

use super::RowSet;
use crate::plan::ZoneBounds;

#[derive(Clone, Debug, Default)]
pub(crate) struct ZoneSet(RowSet);

impl ZoneSet {
    pub(crate) fn touched(bounds: &ZoneBounds, rows: &RowSet) -> Self {
        // A fragmented bitmap may have thousands of runs in a single zone.
        // Probe by zone only when there are fewer probes than bitmap words
        // and potential runs. Sparse points and fine cuts keep the run walk.
        if let RowSet::Bitmap { base, mask } = rows
            && !matches!(
                bounds,
                ZoneBounds::Fixed {
                    rows_per_zone: 1,
                    ..
                }
            )
            && !mask.all_true()
            && !mask.all_false()
        {
            let span = *base..base.saturating_add(mask.len() as u64);
            let zones = bounds.overlapping(span);
            let probes = zones.len();
            if probes < mask.len().div_ceil(64)
                && probes < mask.true_count()
                && probes <= mask.false_count()
            {
                let first = zones.start as u64;
                let hits = zones.map(|zone| {
                    bounds
                        .zone_row_range(zone)
                        .is_some_and(|range| rows.overlaps_range(range))
                });
                return Self(RowSet::from_mask(first, Mask::from_iter(hits)));
            }
        }
        Self(project(bounds, rows, |run| {
            let zones = bounds.overlapping(run);
            zones.start as u64..zones.end as u64
        }))
    }

    /// Only the endpoints of a maximal run can cut through a zone.
    /// This also handles the short last zone of a fixed partition.
    pub(crate) fn whole(bounds: &ZoneBounds, rows: &RowSet) -> Self {
        Self(project(bounds, rows, |run| {
            let mut zones = bounds.overlapping(run.clone());
            if !zones.is_empty() {
                if bounds
                    .zone_row_range(zones.start)
                    .is_some_and(|z| z.start < run.start)
                {
                    zones.start += 1;
                }
                if bounds
                    .zone_row_range(zones.end - 1)
                    .is_some_and(|z| z.end > run.end)
                {
                    zones.end -= 1;
                }
            }
            zones.start as u64..zones.end as u64
        }))
    }

    pub(crate) fn from_mask(mask: Mask) -> Self {
        Self(RowSet::from_mask(0, mask))
    }

    pub(crate) fn rows(&self, bounds: &ZoneBounds) -> RowSet {
        project(bounds, &self.0, |run| {
            let end = run.end.min(bounds.len() as u64);
            if run.start >= end {
                return 0..0;
            }
            let start = usize::try_from(run.start).unwrap_or(usize::MAX);
            let last = usize::try_from(end - 1).unwrap_or(usize::MAX);
            match (bounds.zone_row_range(start), bounds.zone_row_range(last)) {
                (Some(first), Some(last)) => first.start..last.end,
                _ => 0..0,
            }
        })
    }

    pub(crate) fn intersection(&self, other: &Self) -> Self {
        Self(self.0.intersect(&other.0))
    }

    pub(crate) fn union(&self, other: &Self) -> Self {
        Self(self.0.union(&other.0))
    }

    pub(crate) fn difference(&self, other: &Self) -> Self {
        Self(self.0.difference(&other.0))
    }

    pub(crate) fn count(&self) -> usize {
        usize::try_from(self.0.len()).unwrap_or(usize::MAX)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn contains(&self, z: usize) -> bool {
        self.0.contains(z as u64)
    }

    pub(crate) fn ordinals(&self) -> impl Iterator<Item = usize> + '_ {
        // Consume even fragmented bitmaps directly, without a temporary index.
        let mut bitmap = None;
        let runs: &[Range<u64>] = match &self.0 {
            RowSet::Empty => &[],
            RowSet::Range(run) => std::slice::from_ref(run),
            RowSet::Runs(runs) => runs,
            RowSet::Bitmap { base, mask } => {
                if let AllOr::Some(bits) = mask.bit_buffer() {
                    bitmap = Some(bits.set_slices().flat_map(move |(start, end)| {
                        let base = *base as usize;
                        base + start..base + end
                    }));
                }
                &[]
            }
            _ => &[],
        };
        let points = match &self.0 {
            RowSet::Indices(points) => points.as_ref(),
            _ => &[],
        };
        let roaring = match &self.0 {
            RowSet::Roaring(rows) => Some(rows.iter()),
            _ => None,
        };
        runs.iter()
            .cloned()
            .flatten()
            .chain(points.iter().copied())
            .chain(roaring.into_iter().flatten())
            .map(|z| z as usize)
            .chain(bitmap.into_iter().flatten())
    }
}

/// Map ordered maximal runs, seeking twice per run at most (constant time
/// for fixed partitions, logarithmic for ragged). No iteration over skipped
/// ordinals or the interior of long ranges.
fn project(bounds: &ZoneBounds, input: &RowSet, map: impl Fn(Range<u64>) -> Range<u64>) -> RowSet {
    // The map is the identity in both directions. Keep even a large
    // checkerboard packed without enumerating its runs.
    if let ZoneBounds::Fixed {
        rows_per_zone: 1,
        row_count,
    } = bounds
        && matches!(input, RowSet::Bitmap { .. })
    {
        return input.intersect_range(0..*row_count);
    }
    let Some(span) = input.bounds().map(&map) else {
        return RowSet::Empty;
    };
    if span.is_empty() {
        return RowSet::Empty;
    }
    if matches!(input, RowSet::Range(_)) {
        return RowSet::Range(span);
    }

    // Promote fragmented output once descriptors cost as much as a bitmap
    // over its possible extent. A few distant runs never trigger this path.
    let width = usize::try_from(span.end - span.start).ok();
    let mut runs: Vec<Range<u64>> = Vec::new();
    let mut bitmap: Option<BitBufferMut> = None;
    let mut cursor = span.start;
    let mut append = |bits: &mut BitBufferMut, run: Range<u64>| {
        if run.end > cursor {
            let start = run.start.max(cursor);
            bits.append_n(false, usize::try_from(start - cursor).unwrap_or(0));
            bits.append_n(true, usize::try_from(run.end - start).unwrap_or(0));
            cursor = run.end;
        }
    };
    input.visit_runs(|run| {
        let out = map(run);
        if out.is_empty() {
            return;
        }
        if let Some(bits) = &mut bitmap {
            append(bits, out);
        } else if let Some(last) = runs.last_mut()
            && last.end >= out.start
        {
            last.end = last.end.max(out.end);
        } else {
            runs.push(out);
            if runs.len() >= 32
                && let Some(width) = width
                && width.div_ceil(8) <= size_of_val(runs.as_slice())
            {
                let mut bits = BitBufferMut::with_capacity(width);
                for run in std::mem::take(&mut runs) {
                    append(&mut bits, run);
                }
                bitmap = Some(bits);
            }
        }
    });
    match bitmap {
        Some(bits) => RowSet::from_mask(span.start, Mask::from_buffer(bits.freeze())),
        // Isolated hits probe a sibling bitmap directly. A mask spanning
        // the distance between them could be much larger than the result.
        None if runs.len() > 1 && runs.iter().all(|r| r.end - r.start == 1) => {
            RowSet::Indices(runs.into_iter().map(|r| r.start).collect())
        }
        None => RowSet::from_sorted_disjoint_runs(runs),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use roaring::RoaringTreemap;
    use vortex_mask::Mask;

    use super::{RowSet, ZoneBounds, ZoneSet};

    fn check(bounds: &ZoneBounds, rows: &RowSet) {
        let touched = ZoneSet::touched(bounds, rows);
        let whole = ZoneSet::whole(bounds, rows);
        let partial = touched.difference(&whole);
        let expanded = partial.rows(bounds);
        assert_eq!(partial.union(&whole).0, touched.0);
        let mut any = Vec::new();
        let mut all = Vec::new();
        for z in 0..bounds.len() {
            let Some(zone) = bounds.zone_row_range(z) else {
                unreachable!()
            };
            let hit = zone.clone().any(|r| rows.contains(r));
            let full = zone.clone().all(|r| rows.contains(r));
            any.push(hit);
            all.push(full);
            assert_eq!(touched.contains(z), hit);
            assert_eq!(whole.contains(z), full);
            for row in zone {
                assert_eq!(expanded.contains(row), hit && !full);
            }
        }
        assert!(touched.ordinals().eq((0..bounds.len()).filter(|&z| any[z])));
        assert!(whole.ordinals().eq((0..bounds.len()).filter(|&z| all[z])));
        assert_eq!(touched.count(), any.iter().filter(|&&x| x).count());
        let mask = ZoneSet::from_mask(Mask::from_iter(all));
        assert!(mask.difference(&touched).is_empty());
        assert_eq!(touched.intersection(&mask).rows(bounds), whole.rows(bounds));
    }

    #[test]
    fn projections_match_physical_membership() {
        let n = 8197_u64;
        let mut ranges = Vec::new();
        let mut start = 0;
        while start < n {
            let end = n.min(start + 1 + (start * 7 + 5) % 23);
            ranges.push(start..end);
            start = end;
        }
        for bounds in [
            ZoneBounds::Ragged(ranges.into()),
            ZoneBounds::Fixed {
                rows_per_zone: 7,
                row_count: n,
            },
            ZoneBounds::Fixed {
                rows_per_zone: 1,
                row_count: n,
            },
        ] {
            check(&bounds, &RowSet::Empty);
            check(&bounds, &RowSet::Range(5..n + 10));
            for threshold in [0, 1, 500, 999, 1000] {
                let points: Vec<_> = (3..n + 9).filter(|&i| i * 499 % 1000 < threshold).collect();
                let bitmap = RowSet::Bitmap {
                    base: 3,
                    mask: Mask::from_iter((3..n + 9).map(|i| i * 499 % 1000 < threshold)),
                };
                let roaring: RoaringTreemap = points.iter().copied().collect();
                for rows in [
                    RowSet::Runs(bitmap.to_runs_vec().into()),
                    bitmap,
                    RowSet::Roaring(Arc::new(roaring)),
                    RowSet::Indices(points.into()),
                ] {
                    check(&bounds, &rows);
                }
            }
        }
    }

    #[test]
    fn bitmap_probes_respect_offsets_empty_zones_and_the_last_cut() {
        let n = 4099;
        for bounds in [
            ZoneBounds::Fixed {
                rows_per_zone: 512,
                row_count: n,
            },
            ZoneBounds::Ragged(
                vec![0..113, 113..900, 900..1024, 1024..2048, 2048..4096, 4096..n].into(),
            ),
        ] {
            for offset in [1, 7, 63, 64, 65] {
                // The first and last padding bits outside the view are set.
                for len in [3197, 3600] {
                    let mask = Mask::from_iter((0..len + offset + 1).map(|i| {
                        if i < offset || i == len + offset {
                            return true;
                        }
                        let row = 901 + i - offset;
                        row % 2 == 0
                            && if len == 3197 {
                                (1024..1536).contains(&row) || (2048..3072).contains(&row)
                            } else {
                                !(1024..2048).contains(&row)
                            }
                    }));
                    check(
                        &bounds,
                        &RowSet::Bitmap {
                            base: 901,
                            mask: mask.slice(offset..offset + len),
                        },
                    );
                }
            }
        }
    }

    #[test]
    fn long_runs_and_sparse_cross_word_zones() {
        let middle = 1_u64 << 32;
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: 3,
            row_count: middle * 3 + 2,
        };
        let points = [middle - 1, middle, middle + 1, middle * 3 + 1];
        for sparse in [
            RowSet::Indices(points.into()),
            RowSet::from_roaring(points.into_iter().collect()),
        ] {
            let whole = ZoneSet::whole(&bounds, &sparse);
            let touched = ZoneSet::touched(&bounds, &sparse);
            assert_eq!(whole.rows(&bounds), RowSet::Range(middle - 1..middle + 2));
            assert_eq!(
                touched.difference(&whole).rows(&bounds),
                RowSet::Range(middle * 3..middle * 3 + 2)
            );
        }
        let fringe = ZoneSet::from_mask(Mask::from_iter([true, false, true]));
        let dense = RowSet::Range(1..middle * 3 + 2);
        let whole = ZoneSet::whole(&bounds, &dense);
        assert!(matches!(whole.0, RowSet::Range(_)));
        assert_eq!(whole.union(&fringe).0, RowSet::Range(0..middle + 1));
        assert_eq!(whole.rows(&bounds), RowSet::Range(3..middle * 3 + 2));
    }
}
