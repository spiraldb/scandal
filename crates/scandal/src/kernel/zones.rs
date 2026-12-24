//! Seek into a retained source's validated partition from descendant coordinates.

use crate::kernel::row_set::RowSetRepr;
use std::convert::Infallible;
use std::ops::Range;

use vortex_mask::{AllOr, Mask};

use super::RowSet;
use crate::plan::ZoneBounds;

impl ZoneBounds {
    /// Sweep only validated, participating partitions of the same domain.
    pub(crate) fn refinement<'a>(partitions: impl Iterator<Item = &'a Self>) -> Option<Self> {
        let mut cursors = partitions.map(|bounds| (bounds, 0)).collect::<Vec<_>>();
        let first = cursors.first()?.0;
        if cursors.iter().all(|(bounds, _)| *bounds == first) {
            return Some(first.clone());
        }
        let mut start = 0;
        let mut spans = Vec::new();
        while cursors[0].1 < first.len() {
            let mut end = u64::MAX;
            for (bounds, index) in &cursors {
                end = end.min(bounds.zone_row_range(*index)?.end);
            }
            for (bounds, index) in &mut cursors {
                if bounds.zone_row_range(*index)?.end == end {
                    *index += 1;
                }
            }
            spans.push(start..end);
            start = end;
        }
        Some(Self::Ragged(spans.into()))
    }

    /// Lift a proof onto a common refinement of this validated partition.
    /// Each refined span lies wholly within one parent by construction.
    pub(crate) fn project_mask(&self, mask: &Mask, refined: &Self) -> Mask {
        let mut parent = 0;
        Mask::from_iter((0..refined.len()).map(|idx| {
            let Some(child) = refined.zone_row_range(idx) else {
                return false;
            };
            while let Some(span) = self.zone_row_range(parent) {
                if span.end > child.start {
                    return child.start >= span.start
                        && child.end <= span.end
                        && mask.value(parent);
                }
                parent += 1;
            }
            false
        }))
    }

    /// Clip an already validated partition and rebase it to the split origin.
    #[must_use]
    pub fn window(&self, window: &Range<u64>) -> Self {
        let spans = self
            .overlapping(window.clone())
            .filter_map(|i| {
                let span = self.zone_row_range(i)?;
                Some(
                    span.start.saturating_sub(window.start)
                        ..span.end.min(window.end) - window.start,
                )
            })
            .collect();
        Self::Ragged(spans)
    }

    /// Zone ordinals intersecting a source span. Ragged partitions must
    /// already have been checked with `covers` at acquisition.
    #[must_use]
    pub fn overlapping(&self, rows: Range<u64>) -> Range<usize> {
        if rows.is_empty() {
            return 0..0;
        }
        match self {
            Self::Fixed {
                rows_per_zone,
                row_count,
            } => {
                if *rows_per_zone == 0 || rows.start >= *row_count {
                    return 0..0;
                }
                let start = usize::try_from(rows.start / rows_per_zone).unwrap_or(usize::MAX);
                let end = usize::try_from(rows.end.min(*row_count).div_ceil(*rows_per_zone))
                    .unwrap_or(usize::MAX);
                start..end
            }
            Self::Ragged(ranges) => {
                let start = ranges.partition_point(|zone| zone.end <= rows.start);
                let len = ranges[start..].partition_point(|zone| zone.start < rows.end);
                start..start + len
            }
        }
    }
}

/// A child interval in source coordinates. Each descendant borrows the same
/// proof mask and partition, even if a zone straddles many descendants.
pub(crate) struct ZoneWindow<'a> {
    bounds: &'a ZoneBounds,
    falsified: &'a Mask,
    child: Range<u64>,
}

impl<'a> ZoneWindow<'a> {
    pub(crate) fn new(
        bounds: &'a ZoneBounds,
        falsified: &'a Mask,
        origin: u64,
        global: &Range<u64>,
    ) -> Option<Self> {
        let child = global.start.checked_sub(origin)?..global.end.checked_sub(origin)?;
        if child.is_empty() || falsified.len() != bounds.len() {
            return None;
        }
        let last = bounds.zone_row_range(bounds.len().checked_sub(1)?)?;
        (child.end <= last.end).then_some(Self {
            bounds,
            falsified,
            child,
        })
    }

    fn all_falsified(&self, zones: Range<usize>) -> bool {
        match self.falsified.bit_buffer() {
            AllOr::All => true,
            AllOr::None => false,
            AllOr::Some(bits) => bits.slice(zones.clone()).true_count() == zones.len(),
        }
    }

    /// Pending subtrees retire as a whole. Credit a split zone to the child
    /// containing its first physical row, even when this child gets zero credit.
    pub(crate) fn fully_pruned(&self) -> Option<u64> {
        let zones = self.bounds.overlapping(self.child.clone());
        let split = self.bounds.zone_row_range(zones.start)?.start < self.child.start;
        let credit = zones.len() as u64 - u64::from(split);
        self.all_falsified(zones).then_some(credit)
    }

    /// Subtract the union once. Candidate windows may contain holes, so test
    /// actual membership for telemetry and clip removals to the candidate
    /// before subtracting (a sparse Roaring selection may span enormous zones).
    pub(crate) fn prune(&self, live: &mut RowSet, owner_row_offset: u64) -> u64 {
        let credit_from = self.child.start.saturating_add(owner_row_offset);
        let len = self.child.end - self.child.start;
        let exact = !matches!(
            live.repr(),
            RowSetRepr::Bitmap { .. } | RowSetRepr::Roaring(_)
        );
        let mut removed: Vec<Range<u64>> = Vec::new();
        let mut remove = |local: Range<u64>| {
            if let Some(last) = removed.last_mut()
                && last.end == local.start
            {
                last.end = local.end;
            } else {
                removed.push(local);
            }
        };
        let mut credited = None;
        let mut count = 0;
        let Ok(()) = live.try_visit_candidate_spans(|span| {
            let end = span.end.min(len);
            if span.start >= end {
                return Ok::<_, Infallible>(());
            }
            let rows = self.child.start + span.start..self.child.start + end;
            let zones = self.bounds.overlapping(rows.clone());
            if exact
                && self.all_falsified(zones.clone())
                && let Some(first) = self.bounds.zone_row_range(zones.start)
            {
                let split = first.start < credit_from || credited == Some(zones.start);
                count += zones.len() as u64 - u64::from(split);
                credited = zones.end.checked_sub(1);
                remove(span.start..end);
                return Ok(());
            }
            for z in zones {
                if !self.falsified.value(z) {
                    continue;
                }
                let Some(zone) = self.bounds.zone_row_range(z) else {
                    continue;
                };
                let local = zone.start.max(rows.start) - self.child.start
                    ..zone.end.min(rows.end) - self.child.start;
                if credited != Some(z)
                    && zone.start >= credit_from
                    && (exact || live.overlaps_range(local.clone()))
                {
                    count += 1;
                    credited = Some(z);
                }
                remove(local);
            }
            Ok(())
        });
        if !removed.is_empty() {
            *live = live.difference(&RowSet::from_ranges(removed));
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::{Mask, ZoneBounds};

    #[test]
    fn refinement_matches_rowwise_changes_of_page_identity() {
        // Exhaust every pair of partitions on seven rows, including one
        // page, singleton pages, coincident cuts and skewed page sizes.
        let partitions = (0..64_u64)
            .map(|bits| {
                let mut start = 0;
                let spans = (1..=7)
                    .filter(|end| *end == 7 || bits & (1 << (end - 1)) != 0)
                    .map(|end| {
                        let span = start..end;
                        start = end;
                        span
                    })
                    .collect();
                ZoneBounds::Ragged(spans)
            })
            .collect::<Vec<_>>();
        for left in &partitions {
            for right in &partitions {
                let result =
                    ZoneBounds::refinement([left, right].into_iter()).expect("nonempty inputs");
                assert!(result.covers(7));
                let page = |bounds: &ZoneBounds, row| bounds.overlapping(row..row + 1).start;
                let alternating = Mask::from_iter((0..left.len()).map(|i| i % 2 == 0));
                let projected = left.project_mask(&alternating, &result);
                for row in 0..7 {
                    assert_eq!(
                        projected.value(page(&result, row)),
                        page(left, row) % 2 == 0
                    );
                }
                for row in 1..7 {
                    let changed = |bounds: &ZoneBounds| page(bounds, row - 1) != page(bounds, row);
                    assert_eq!(changed(&result), changed(left) || changed(right));
                }
            }
        }
    }
}
