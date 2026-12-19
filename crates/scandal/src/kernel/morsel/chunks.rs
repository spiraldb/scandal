//! Plan windows over sliceable columns with optional natural boundaries.

use std::iter;
use std::ops::Range;

/// Default alignment for synthetic cuts and minimum spacing for soft cuts.
pub const DEFAULT_MIN_MORSEL_ROWS: u64 = 8_192;

/// Expansion costs for the requested fields in one parent row domain.
#[derive(Debug, Default)]
pub struct Expansion {
    max_fanout: u64,
    has_list_col: bool,
}

impl Expansion {
    /// Record known element counts and return the approximate mapping ratio.
    pub fn list(&mut self, rows: u64, elements: u64) -> u64 {
        self.has_list_col = true;
        let fanout = (elements / rows.max(1)).max(1);
        self.max_fanout = self.max_fanout.max(fanout);
        fanout
    }

    /// A single opaque list chunk may expand substantially during decoding.
    pub fn opaque_list(&mut self, chunks: usize) {
        self.has_list_col = true;
        if chunks <= 1 {
            self.max_fanout = self.max_fanout.max(64);
        }
    }

    /// Estimate parent cuts from element chunks only for low fanout.
    #[must_use]
    pub fn map_elements(rows: u64, elements: u64) -> bool {
        elements > 0 && elements <= rows.saturating_mul(8)
    }
}

/// Natural column boundaries in parent row coordinates.
#[derive(Debug, Default)]
pub struct ChunkSplits {
    /// Sorted, deduplicated end-row positions in `(base_offset, span_end]`.
    pub boundaries: Vec<u64>,
    /// Sorted, deduplicated interior positions in `boundaries` shared by only a subset of fields
    /// (or projected approximately from `List::elements`).
    pub soft: Vec<u64>,
}

impl ChunkSplits {
    /// Keep synthetic cuts coarse enough to amortize decoder setup.
    const MIN_PARALLEL_ROWS: u64 = 65_536;

    /// Async decoders have a fixed startup cost per requested range.
    /// Offer at most one balanced span per peer, and avoid multiplying
    /// requests for small files or sparse selections.
    pub(crate) fn projection_parallelism(survivors: u64, workers: usize) -> u64 {
        (survivors / Self::MIN_PARALLEL_ROWS).min(workers as u64)
    }

    /// Split only the live extent, keeping the outer edges in the owner's
    /// coordinate system. Align internal cuts like other synthetic splits.
    pub(crate) fn projection_windows(
        rows: u64,
        live: Range<u64>,
        parallelism: u64,
    ) -> Vec<Range<u64>> {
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

    /// Physical child boundaries remain hard (matching `vortex-layout`'s
    /// `SplitBy::LayoutSubSplitting`). Only approximate cuts explicitly marked `soft`
    /// by a child (e.g. projected from `List::elements`) remain mergeable, unless
    /// another child has a hard boundary at the same position.
    #[must_use]
    pub fn combine(
        children_splits: Vec<ChunkSplits>,
        base_offset: u64,
        span_end: u64,
    ) -> ChunkSplits {
        if span_end <= base_offset {
            return ChunkSplits::default();
        }
        let mut distinct_children = 0usize;
        let mut previous_len = 0usize;
        let mut all = Vec::new();
        let mut soft = Vec::new();
        let mut hard = Vec::new();

        for child in children_splits {
            if child.boundaries.is_empty() {
                continue;
            }
            for &b in &child.boundaries {
                if b > base_offset && b < span_end && child.soft.binary_search(&b).is_err() {
                    hard.push(b);
                }
            }
            soft.extend(child.soft);
            if distinct_children > 0 && all[all.len() - previous_len..] == child.boundaries[..] {
                continue;
            }
            distinct_children += 1;
            previous_len = child.boundaries.len();
            all.extend(child.boundaries);
        }

        if distinct_children > 1 {
            all.sort_unstable();
            all.dedup();
        }
        if all.last().copied() != Some(span_end) {
            all.push(span_end);
            all.sort_unstable();
            all.dedup();
        }
        hard.sort_unstable();
        hard.dedup();
        soft.retain(|&p| p > base_offset && p < span_end && hard.binary_search(&p).is_err());
        soft.sort_unstable();
        soft.dedup();
        ChunkSplits {
            boundaries: all,
            soft,
        }
    }

    /// Bound the layout walk for a known projection.
    pub const PROJECTED_FIELDS: usize = 32;
    /// Bound the layout walk for a full-width scan.
    pub const ALL_FIELDS: usize = 16;

    /// Merge soft cuts and refine large spans without losing shared boundaries.
    #[must_use]
    pub fn windows(
        self,
        full_rows: u64,
        expansion: Expansion,
        target_morsel_rows: Option<u64>,
        max_morsel_rows: Option<u64>,
        workers: usize,
    ) -> Vec<Range<u64>> {
        const MAX_NATURAL_CHUNK_ROWS: u64 = 131_072;
        let max_fanout = expansion.max_fanout.max(1);
        let has_list_col = expansion.has_list_col;
        let combined = self;
        let has_interior_chunks = combined
            .boundaries
            .iter()
            .any(|&end| end > 0 && end < full_rows);

        let effective_max_rows = match target_morsel_rows {
            Some(base_target_rows) => {
                let target_rows = if max_fanout > 1 {
                    (base_target_rows / max_fanout)
                        .clamp(256.min(base_target_rows), base_target_rows)
                } else {
                    base_target_rows
                };
                if full_rows <= target_rows {
                    return iter::once(0..full_rows).collect();
                }
                Some(target_rows)
            }
            None => {
                let high_fanout_target = (max_fanout >= 64).then(|| (131_072 / max_fanout).max(16));
                let single_chunk_list_step =
                    (!has_interior_chunks && has_list_col && full_rows > 16_384)
                        .then(|| (131_072 / max_fanout.max(1)).clamp(16, 16_384));
                match (
                    max_morsel_rows,
                    high_fanout_target.or(single_chunk_list_step),
                ) {
                    (Some(m), Some(list_cap)) => Some(m.min(list_cap)),
                    (Some(m), None) => Some(m),
                    (None, Some(list_cap)) => Some(list_cap),
                    (None, None) => None,
                }
            }
        };

        let mut boundaries = Vec::with_capacity(combined.boundaries.len() + 1);
        boundaries.push(0);
        for end in combined.boundaries {
            if end > *boundaries.last().unwrap_or(&0) && end <= full_rows {
                boundaries.push(end);
            }
        }
        if boundaries.last().copied() != Some(full_rows) {
            boundaries.push(full_rows);
        }

        let merged = merge_small_spans(
            boundaries,
            &combined.soft,
            DEFAULT_MIN_MORSEL_ROWS,
            effective_max_rows,
        );
        let natural_windows = merged.len().saturating_sub(1);
        let final_bounds = if max_fanout == 1
            && max_morsel_rows.is_none()
            && (natural_windows >= workers.saturating_mul(2).max(16)
                || (natural_windows >= 2 && full_rows <= MAX_NATURAL_CHUNK_ROWS))
        {
            merged
        } else {
            match effective_max_rows {
                Some(max_rows) if max_rows > 0 => subdivide_large_spans(merged, max_rows),
                _ => {
                    let min_windows = workers.saturating_mul(2);
                    if workers > 1
                        && natural_windows < min_windows
                        && full_rows > DEFAULT_MIN_MORSEL_ROWS * 2
                    {
                        let max_rows =
                            (full_rows / (min_windows as u64).max(1)).max(Self::MIN_PARALLEL_ROWS);
                        subdivide_large_spans(merged, max_rows)
                    } else {
                        merged
                    }
                }
            }
        };

        let windows: Vec<Range<u64>> = final_bounds
            .windows(2)
            .filter_map(|w| (w[0] < w[1]).then_some(w[0]..w[1]))
            .collect();
        if windows.is_empty() {
            return iter::once(0..full_rows).collect();
        }
        windows
    }
}
/// Drops partial-column ("soft") boundaries that leave a span narrower than `min_span` without
/// merging any span past `max_span`, matching `vortex-layout`'s `SplitBy::LayoutSubSplitting`.
fn merge_small_spans(
    boundaries: Vec<u64>,
    soft: &[u64],
    min_span: u64,
    max_span: Option<u64>,
) -> Vec<u64> {
    let cap = max_span.unwrap_or(u64::MAX);
    let min_span = min_span.min(cap);
    if min_span == 0
        || soft.is_empty()
        || boundaries.len() < 3
        || boundaries.windows(2).all(|w| w[1] - w[0] >= min_span)
    {
        return boundaries;
    }
    let is_hard = |b: u64| soft.binary_search(&b).is_err();
    let last = boundaries.len() - 1;
    let mut out = Vec::with_capacity(boundaries.len());
    out.push(boundaries[0]);
    for (i, &boundary) in boundaries.iter().enumerate().skip(1) {
        let prev = out[out.len() - 1];
        if i == last || is_hard(boundary) {
            if boundary - prev < min_span
                && out.len() > 1
                && !is_hard(prev)
                && boundary - out[out.len() - 2] <= cap
            {
                out.pop();
            }
            out.push(boundary);
        } else if boundary - prev >= min_span || boundaries[i + 1] - prev > cap {
            out.push(boundary);
        }
    }
    out
}

/// Subdivides any span wider than `max_span` into `span.div_ceil(max_span)` slices (snapping
/// interior cuts to `8,192`-row zone boundaries whenever doing so preserves slice count and
/// keeps every slice within `[8_192, max_span]`).
fn subdivide_large_spans(boundaries: Vec<u64>, max_span: u64) -> Vec<u64> {
    if max_span == 0
        || boundaries.len() < 2
        || boundaries.windows(2).all(|w| w[1] - w[0] <= max_span)
    {
        return boundaries;
    }

    const ZONE_ROWS: u64 = DEFAULT_MIN_MORSEL_ROWS;
    let mut out = Vec::with_capacity(boundaries.len() * 2);
    for window in boundaries.windows(2) {
        let lo = window[0];
        let hi = window[1];
        out.push(lo);

        let span = hi - lo;
        if span > max_span {
            let sub_count = span.div_ceil(max_span);
            let even_step = span.div_ceil(sub_count);
            if max_span >= ZONE_ROWS {
                let up = even_step.div_ceil(ZONE_ROWS) * ZONE_ROWS;
                if lo % ZONE_ROWS == 0
                    && up <= max_span
                    && up.saturating_mul(sub_count - 1) < span
                    && span - up * (sub_count - 1) >= ZONE_ROWS
                {
                    for k in 1..sub_count {
                        out.push(lo + k * up);
                    }
                } else {
                    let step = (even_step / ZONE_ROWS).max(1) * ZONE_ROWS;
                    let mut point = if lo % ZONE_ROWS == 0 {
                        lo + step
                    } else {
                        lo.div_ceil(ZONE_ROWS) * ZONE_ROWS
                    };
                    while point < hi {
                        out.push(point);
                        point = point.saturating_add(step);
                    }
                }
            } else {
                let mut point = lo + even_step;
                while point < hi {
                    out.push(point);
                    point = point.saturating_add(even_step);
                }
            }
        }
    }
    if let Some(&last) = boundaries.last() {
        out.push(last);
    }
    out
}
