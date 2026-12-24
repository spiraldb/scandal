//! Adaptive compute-morsel windowing for oversized single-unit owners.
//!
//! Format-native morsels that already fit within the cache-friendly ceiling are
//! kept intact so natural chunk and page boundaries are preserved. Only
//! oversized owners (e.g. a multi-million-row single Parquet RowGroup or an
//! unsplit opaque `AsyncLeafNode`) are subdivided into worker-balanced windows,
//! snapping cuts to `SplitAdvice::preferred_cuts` when available.

use std::ops::Range;

use super::DEFAULT_MIN_MORSEL_ROWS;

/// Pure kernel sizer for adaptive row windows over oversized owners.
pub(crate) struct AdaptiveWindow;

impl AdaptiveWindow {
    /// Minimum synthetic window size so per-window decoder setup amortizes.
    pub(crate) const MIN_WINDOW_ROWS: u64 = 65_536;
    /// Maximum compute morsel rows on low-latency (local / NVMe) storage.
    /// Sized to keep Vortex (~129K) and Parquet (~122K) natural units intact.
    pub(crate) const LOCAL_MAX_MORSEL_ROWS: u64 = 131_072;
    /// Maximum compute morsel rows on high-latency (cloud / S3) storage.
    pub(crate) const REMOTE_MAX_MORSEL_ROWS: u64 = 262_144;

    /// Returns the adaptive morsel ceiling for the storage latency tier.
    #[inline]
    pub(crate) const fn max_morsel_rows(high_latency: bool) -> u64 {
        if high_latency {
            Self::REMOTE_MAX_MORSEL_ROWS
        } else {
            Self::LOCAL_MAX_MORSEL_ROWS
        }
    }

    /// Returns `Some(windows)` when `row_count` exceeds the adaptive morsel
    /// ceiling for `workers > 1`, otherwise `None` to keep the natural owner
    /// intact.
    ///
    /// When `preferred_cuts` is non-empty (sorted ascending row offsets),
    /// synthetic cuts snap to the nearest preferred cut within half a window
    /// of the ideal cut so physical page/chunk boundaries are respected.
    pub(crate) fn plan(
        row_count: u64,
        workers: usize,
        high_latency: bool,
        preferred_cuts: &[u64],
    ) -> Option<Vec<Range<u64>>> {
        if workers <= 1 {
            return None;
        }
        let max_rows = Self::max_morsel_rows(high_latency);
        if row_count <= max_rows {
            return None;
        }
        let target_windows = (workers.saturating_mul(2))
            .max(usize::try_from(row_count.div_ceil(max_rows)).unwrap_or(usize::MAX));
        let raw_step = row_count.div_ceil(target_windows as u64);
        let aligned = raw_step
            .div_ceil(DEFAULT_MIN_MORSEL_ROWS)
            .saturating_mul(DEFAULT_MIN_MORSEL_ROWS);
        let step = aligned.clamp(Self::MIN_WINDOW_ROWS, max_rows);

        let mut windows = Vec::with_capacity(
            usize::try_from(row_count.div_ceil(step))
                .unwrap_or(0)
                .min(4_096),
        );
        let mut start = 0_u64;
        while start < row_count {
            let remaining = row_count - start;
            if remaining <= step.saturating_add(step / 2) {
                windows.push(start..row_count);
                break;
            }
            let ideal = start.saturating_add(step);
            let lo = start.saturating_add(step / 2);
            let hi = start
                .saturating_add(step.saturating_add(step / 2))
                .min(row_count.saturating_sub(1));
            let cut = snap_to_preferred(preferred_cuts, ideal, lo, hi).unwrap_or(ideal);
            let end = cut.clamp(start.saturating_add(1), row_count);
            windows.push(start..end);
            start = end;
        }
        (windows.len() >= 2).then_some(windows)
    }
}

fn snap_to_preferred(cuts: &[u64], ideal: u64, lo: u64, hi: u64) -> Option<u64> {
    if cuts.is_empty() || lo > hi {
        return None;
    }
    let idx = cuts.partition_point(|&c| c < ideal);
    let mut best: Option<u64> = None;
    for candidate in [idx.checked_sub(1).and_then(|i| cuts.get(i)), cuts.get(idx)]
        .into_iter()
        .flatten()
        .copied()
    {
        if candidate >= lo && candidate <= hi {
            best = match best {
                Some(prev) if prev.abs_diff(ideal) <= candidate.abs_diff(ideal) => Some(prev),
                _ => Some(candidate),
            };
        }
    }
    best
}

/// Async decoders have a fixed startup cost per requested range.
/// Offer at most one balanced span per peer, and avoid multiplying
/// requests for small files or sparse selections.
pub(crate) fn projection_parallelism(survivors: u64, workers: usize) -> u64 {
    (survivors / AdaptiveWindow::MIN_WINDOW_ROWS).min(workers as u64)
}

/// Split only the live extent, keeping the outer edges in the owner's
/// coordinate system. Align internal cuts like other synthetic splits.
pub(crate) fn projection_windows(rows: u64, live: Range<u64>, parallelism: u64) -> Vec<Range<u64>> {
    let width = (live.end - live.start).div_ceil(parallelism);
    let mut start = 0;
    let mut windows = Vec::new();
    for i in 1..parallelism {
        let cut = live.start.saturating_add(i.saturating_mul(width));
        let end = cut - cut % DEFAULT_MIN_MORSEL_ROWS;
        if end >= live.end {
            break;
        }
        windows.push(start..end);
        start = end;
    }
    windows.push(start..rows);
    windows
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projection_cuts_cover_the_owner_and_share_a_clustered_selection() {
        for rows in [10_000_000, u64::MAX] {
            for start in [1, rows - 524_307] {
                let live = start..start + 524_307;
                for workers in [2, 3, 8, 64] {
                    let parallelism = projection_parallelism(524_307, workers);
                    let windows = projection_windows(rows, live.clone(), parallelism);
                    assert_eq!(windows.len(), workers.min(8));
                    let mut cursor = 0;
                    for span in windows {
                        assert_eq!(span.start, cursor);
                        assert!(span.start.max(live.start) < span.end.min(live.end));
                        cursor = span.end;
                    }
                    assert_eq!(cursor, rows);
                }
            }
        }
    }

    #[test]
    fn normal_sized_owners_stay_intact() {
        assert!(AdaptiveWindow::plan(131_072, 8, false, &[]).is_none());
        assert!(AdaptiveWindow::plan(262_144, 8, true, &[]).is_none());
        assert!(AdaptiveWindow::plan(4_194_304, 1, false, &[]).is_none());
    }

    #[test]
    fn oversized_owner_splits_into_balanced_covering_windows() {
        let rows = 4_194_304;
        let local = AdaptiveWindow::plan(rows, 8, false, &[]).expect("local split");
        assert_eq!(local.len(), 32);
        assert_eq!(local.first().unwrap().start, 0);
        assert_eq!(local.last().unwrap().end, rows);
        for pair in local.windows(2) {
            assert_eq!(pair[0].end, pair[1].start);
            assert!((pair[0].end - pair[0].start) <= AdaptiveWindow::LOCAL_MAX_MORSEL_ROWS);
        }

        let remote = AdaptiveWindow::plan(rows, 8, true, &[]).expect("remote split");
        assert_eq!(remote.len(), 16);
        assert_eq!(remote.last().unwrap().end, rows);
    }

    #[test]
    fn cuts_snap_to_preferred_boundaries_when_available() {
        let cuts = [100_000, 210_000, 325_000, 440_000];
        let windows = AdaptiveWindow::plan(500_000, 8, false, &cuts).expect("snapped split");
        assert_eq!(windows.first().unwrap().start, 0);
        assert_eq!(windows.last().unwrap().end, 500_000);
        assert!(windows.iter().any(|w| w.end == 100_000));
        assert!(windows.iter().any(|w| w.end == 210_000));
        assert!(windows.iter().any(|w| w.end == 325_000));
    }

    #[test]
    fn boundary_and_extreme_inputs_produce_exact_covering_partitions() {
        let edge_rows = [
            AdaptiveWindow::LOCAL_MAX_MORSEL_ROWS + 1,
            AdaptiveWindow::REMOTE_MAX_MORSEL_ROWS + 1,
            200_000,
            1_000_003,
        ];
        let cut_sets: &[&[u64]] = &[
            &[],
            &[0, 1, 65_536, 65_536, 131_072, u64::MAX],
            &[300_000, 100_000, 200_000],
        ];
        for &rows in &edge_rows {
            for &high_latency in &[false, true] {
                for &workers in &[2, 8, 1_000_000] {
                    for cuts in cut_sets {
                        let res = AdaptiveWindow::plan(rows, workers, high_latency, cuts);
                        if rows <= AdaptiveWindow::max_morsel_rows(high_latency) {
                            assert!(res.is_none());
                            continue;
                        }
                        let windows = res.expect("oversized rows must split");
                        assert!(windows.len() >= 2);
                        assert_eq!(windows[0].start, 0);
                        assert_eq!(windows.last().unwrap().end, rows);
                        for w in &windows {
                            assert!(w.start < w.end, "non-empty window: {w:?}");
                        }
                        for pair in windows.windows(2) {
                            assert_eq!(pair[0].end, pair[1].start, "contiguous windows");
                        }
                    }
                }
            }
        }
    }
}
