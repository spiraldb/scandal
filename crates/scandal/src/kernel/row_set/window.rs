//! Project sorted physical row ordinals into a zero-based window.

use std::ops::Range;

use roaring::RoaringTreemap;
use vortex_buffer::BitBufferMut;
use vortex_mask::Mask;

use super::RowSet;

impl RowSet {
    /// Clips `indices` to `window` and shifts surviving ordinals into `0..window.len()`.
    ///
    /// Precondition: `indices` must be strictly increasing (sorted with no duplicates).
    #[must_use]
    pub fn strictly_sorted_window(indices: &[u64], window: &Range<u64>) -> Self {
        if window.is_empty() {
            return Self::empty();
        }
        let start = indices.partition_point(|&i| i < window.start);
        let end = indices.partition_point(|&i| i < window.end);
        let points = &indices[start..end];
        if let (Some(&first), Some(&last)) = (points.first(), points.last())
            && last - first + 1 == points.len() as u64
        {
            return Self::from_range(first - window.start..last - window.start + 1);
        }
        Self::local_points(window, points.len() as u64, points.iter().copied())
    }

    /// Clips `rows` to `window` and shifts surviving ordinals into `0..window.len()`.
    #[must_use]
    pub fn roaring_window(rows: &RoaringTreemap, window: &Range<u64>) -> Self {
        if window.is_empty() {
            return Self::empty();
        }
        let count = rows.range_cardinality(window.clone());
        let len = window.end - window.start;
        if count > Self::SPARSE_INDEX_MAX as u64
            && count < len
            && count >= len.div_ceil(16)
            && let Ok(width) = usize::try_from(len)
            && let Some(selected) = Self::dense_roaring_window(rows, window, width)
        {
            return selected;
        }
        let mut points = rows.iter();
        points.advance_to(window.start);
        Self::local_points(window, count, points.take_while(|&i| i < window.end))
    }

    // Use bitmap-local iteration for dense windows. Long runs fill whole
    // words. On fragmented inputs the bitmap iterator's specialized fold
    // avoids dispatch through the treemap for every set bit.
    fn dense_roaring_window(
        rows: &RoaringTreemap,
        window: &Range<u64>,
        width: usize,
    ) -> Option<Self> {
        // BitmapIter has no public seek. Limit prefix work to logarithmic
        // in the window width, then fall back to the treemap's tree seek.
        let mut bitmaps = rows.bitmaps();
        let first = bitmaps
            .by_ref()
            .take(width.ilog2() as usize)
            .find(|&(high, _)| u64::from(high) >= window.start >> 32)?;
        let mut bits = BitBufferMut::new_unset(width);
        let last = window.end - 1;
        for (high, bitmap) in std::iter::once(first).chain(bitmaps) {
            let base = u64::from(high) << 32;
            if base > last {
                break;
            }
            let start = u32::try_from(window.start.saturating_sub(base))
                .unwrap_or_else(|_| unreachable!("bitmap intersects window"));
            let end = u32::try_from(last - base).unwrap_or(u32::MAX);
            let local = |low: u32| {
                usize::try_from(base + u64::from(low) - window.start)
                    .unwrap_or_else(|_| unreachable!("row fits window"))
            };
            const MAX_CONSECUTIVE_SINGLETONS: usize = 16;
            let mut points = bitmap.range(start..=end);
            let mut singletons = 0usize;
            while let Some(run) = points.next_range() {
                let (first, last) = run.into_inner();
                if first == last {
                    bits.set(local(first));
                    singletons += 1;
                    if singletons >= MAX_CONSECUTIVE_SINGLETONS {
                        points.for_each(|row| bits.set(local(row)));
                        break;
                    }
                    continue;
                }
                singletons = 0;
                bits.fill_range(local(first), local(last) + 1, true);
            }
        }
        Some(Self::bounded_mask(0, Mask::from_buffer(bits.freeze())))
    }

    fn local_points(window: &Range<u64>, count: u64, points: impl Iterator<Item = u64>) -> Self {
        let len = window.end - window.start;
        if count == 0 {
            return Self::empty();
        }
        if count == len {
            return Self::from_range(0..len);
        }
        // Match the sparse index density threshold. Only pack a window
        // when its width is bounded by the number of selected positions.
        if count >= len.div_ceil(16)
            && let Ok(width) = usize::try_from(len)
        {
            let mut bits = BitBufferMut::new_unset(width);
            for row in points {
                let pos = usize::try_from(row - window.start)
                    .unwrap_or_else(|_| unreachable!("row fits window"));
                bits.set(pos);
            }
            return Self::bounded_mask(0, Mask::from_buffer(bits.freeze()));
        }
        let local = points.map(|row| row - window.start);
        if count <= Self::SPARSE_INDEX_MAX as u64 {
            return Self::from_sorted_unique_indices(local.collect());
        }
        Self::bounded_roaring(local.collect::<RoaringTreemap>())
    }
}

#[cfg(test)]
mod tests {
    use super::RowSet;

    #[test]
    fn dense_roaring_clips_runs_and_points_across_bitmap_boundaries() {
        for (base, prefix) in [
            ((1_u64 << 32) - 512, 0),
            (u64::MAX - 100_000, 0),
            (u64::MAX - 100_000, 64),
        ] {
            let window = base..base + 100_000;
            let indices: Vec<_> = (base - 32..window.end)
                .filter(|&row| row < base + 70_000 || row % 2 == 0)
                .chain([window.end])
                .collect();
            let rows = (0..prefix)
                .map(|high: u64| high << 32)
                .chain(indices.iter().copied())
                .collect();
            let local = RowSet::roaring_window(&rows, &window);
            assert_eq!(local, RowSet::strictly_sorted_window(&indices, &window));
        }
    }

    #[test]
    fn sparse_windows_above_the_index_limit_stay_bounded() {
        let indices: Vec<_> = (0..5000).map(|i| i * 1_000_000_u64).collect();
        let rows = indices.iter().copied().collect();
        let window = 5..5_000_000_000;
        for local in [
            RowSet::strictly_sorted_window(&indices, &window),
            RowSet::roaring_window(&rows, &window),
        ] {
            assert_eq!(local.len(), 4999);
            assert!(!local.is_bitmap());
            assert!(indices[1..].iter().all(|&i| local.contains(i - 5)));
        }
    }

    #[test]
    fn dense_roaring_leading_singletons_followed_by_runs_match_oracle() {
        let base = 100_u64;
        let window = base..base + 20_000;
        let mut indices = Vec::new();
        // Leading isolated singletons followed by long contiguous runs and alternating points.
        indices.extend([base + 1, base + 5, base + 9]);
        indices.extend(base + 100..base + 12_000);
        indices.extend((base + 12_010..base + 12_100).step_by(2));
        indices.extend(base + 13_000..base + 19_500);
        let rows = indices.iter().copied().collect();
        let local = RowSet::roaring_window(&rows, &window);
        assert_eq!(local, RowSet::strictly_sorted_window(&indices, &window));
    }
}
