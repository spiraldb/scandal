//! Natural chunk boundary detection and morsel window sub-splitting for Vortex `StructLayout`s.

use std::iter;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::list::List;

use scandal::plan::{Field, FieldId, FieldMask, FieldMaskOps};

use crate::DEFAULT_MIN_MORSEL_ROWS;
use crate::registry::VortexSharedState;

/// Returns sorted natural row boundaries `[0, w0.end, ..., full_rows]` for `layout` using the
/// same column inspection logic as [`crate::StructLowerer`], enabling host splitters (e.g. DataFusion
/// `VortexOpener`) to align byte-range partitions to exact chunk boundaries without creating a
/// V1 `LayoutReader`.
pub fn natural_chunk_boundaries(
    layout: &LayoutRef,
    split_cols: Option<&[FieldId]>,
    shared_state: &VortexSharedState,
) -> VortexResult<Arc<[u64]>> {
    natural_chunk_boundaries_with_masks(layout, split_cols, None, shared_state)
}

/// Returns sorted natural row boundaries `[0, w0.end, ..., full_rows]` for `layout`, narrowing
/// nested `Struct` and `List::elements` inspection to `field_masks` when provided.
pub fn natural_chunk_boundaries_with_masks(
    layout: &LayoutRef,
    split_cols: Option<&[FieldId]>,
    field_masks: Option<&[FieldMask]>,
    shared_state: &VortexSharedState,
) -> VortexResult<Arc<[u64]>> {
    let windows = shared_state.get_or_try_natural_windows_with_masks(
        layout,
        split_cols,
        field_masks,
        || compute_natural_chunk_windows(layout, split_cols, field_masks, shared_state),
    )?;
    let mut bounds = Vec::with_capacity(windows.len() + 1);
    bounds.push(0);
    for w in windows.iter() {
        if w.end > *bounds.last().unwrap_or(&0) {
            bounds.push(w.end);
        }
    }
    Ok(Arc::from(bounds))
}

fn step_top_field_masks(
    root_dtype: &DType,
    field_idx: usize,
    field_masks: Option<&[FieldMask]>,
) -> Vec<FieldMask> {
    let Some(masks) = field_masks.filter(|m| !m.is_empty()) else {
        return vec![FieldMask::All];
    };
    if masks.iter().any(FieldMask::matches_all) {
        return vec![FieldMask::All];
    }
    if let DType::Struct(sf, _) = root_dtype
        && let Some(name) = sf.field_name(field_idx)
    {
        let stepped = FieldMaskOps::step(masks, &Field::Name(name.clone()));
        if !stepped.is_empty() {
            return stepped;
        }
    }
    vec![FieldMask::All]
}

const fn expected_workers_min_windows(expected_workers: usize) -> usize {
    let doubled = expected_workers.saturating_mul(2);
    if doubled > 16 { doubled } else { 16 }
}

fn resolve_top_split_fields(
    root_dtype: &DType,
    num_fields: usize,
    split_cols: Option<&[FieldId]>,
    field_masks: Option<&[FieldMask]>,
) -> Vec<usize> {
    if let Some(cols) = split_cols.filter(|c| !c.is_empty()) {
        return cols
            .iter()
            .take(32)
            .map(|c| c.0)
            .filter(|&idx| idx < num_fields)
            .collect();
    }
    if let Some(masks) =
        field_masks.filter(|m| !m.is_empty() && !m.iter().any(FieldMask::matches_all))
    {
        let indices = FieldMaskOps::resolve_struct_indices(root_dtype, masks);
        if !indices.is_empty() {
            return indices
                .into_iter()
                .take(32)
                .filter(|&idx| idx < num_fields)
                .collect();
        }
    }
    (0..num_fields.min(16)).collect()
}

pub(crate) fn compute_natural_chunk_windows(
    layout: &LayoutRef,
    split_cols: Option<&[FieldId]>,
    field_masks: Option<&[FieldMask]>,
    shared_state: &VortexSharedState,
) -> VortexResult<Vec<Range<u64>>> {
    let layout = crate::stats::unwrap_file_stats_layout(layout)?;
    let layout = &layout;
    let full_rows = layout.row_count();
    if full_rows == 0 {
        return Ok(iter::once(0..0).collect());
    }
    let num_fields = layout.nslots().saturating_sub(1);
    let mut max_fanout = 1u64;
    let mut has_list_col = false;
    let mut child_splits = Vec::new();
    if layout.dtype().is_nullable()
        && let Some(validity_layout) = shared_state.get_or_try_slot(layout, 0)?
    {
        child_splits.push(collect_layout_splits_at(
            &validity_layout,
            0,
            full_rows,
            &[FieldMask::All],
            &mut max_fanout,
            &mut has_list_col,
        )?);
    }
    let top_fields = resolve_top_split_fields(layout.dtype(), num_fields, split_cols, field_masks);
    for idx in top_fields {
        if let Some(field_layout) = shared_state.get_or_try_slot(layout, idx + 1)? {
            let sub_masks = step_top_field_masks(layout.dtype(), idx, field_masks);
            child_splits.push(collect_layout_splits_at(
                &field_layout,
                0,
                full_rows,
                &sub_masks,
                &mut max_fanout,
                &mut has_list_col,
            )?);
        }
    }

    let combined = combine_child_splits(child_splits, 0, full_rows);
    let has_interior_chunks = combined
        .boundaries
        .iter()
        .any(|&end| end > 0 && end < full_rows);

    let high_fanout_target = (max_fanout >= 64).then(|| (131_072 / max_fanout).max(16));
    let single_chunk_list_step = (!has_interior_chunks && has_list_col && full_rows > 16_384)
        .then(|| (131_072 / max_fanout.max(1)).clamp(16, 16_384));

    let effective_max_rows = match (
        shared_state.max_morsel_rows(),
        high_fanout_target.or(single_chunk_list_step),
    ) {
        (Some(m), Some(list_cap)) => Some(m.min(list_cap)),
        (Some(m), None) => Some(m),
        (None, Some(list_cap)) => Some(list_cap),
        (None, None) => None,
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
    let final_bounds = match effective_max_rows {
        Some(max_rows) if max_rows > 0 => subdivide_large_spans(merged, max_rows),
        _ => {
            let workers = shared_state.expected_workers();
            let min_windows = workers.saturating_mul(2);
            let natural_windows = merged.len().saturating_sub(1);
            if workers > 1
                && natural_windows < min_windows
                && full_rows > DEFAULT_MIN_MORSEL_ROWS * 2
            {
                let max_rows =
                    (full_rows / (min_windows as u64).max(1)).max(DEFAULT_MIN_MORSEL_ROWS);
                subdivide_large_spans(merged, max_rows)
            } else {
                merged
            }
        }
    };

    let windows: Vec<Range<u64>> = final_bounds
        .windows(2)
        .filter_map(|w| (w[0] < w[1]).then_some(w[0]..w[1]))
        .collect();
    if windows.is_empty() {
        return Ok(iter::once(0..full_rows).collect());
    }
    Ok(windows)
}

#[derive(Debug, Default)]
struct FieldSplits {
    /// Sorted, deduplicated end-row positions in `(base_offset, span_end]`.
    boundaries: Vec<u64>,
    /// Sorted, deduplicated interior positions in `boundaries` shared by only a subset of fields
    /// (or projected approximately from `List::elements`).
    soft: Vec<u64>,
}

fn combine_child_splits(
    children_splits: Vec<FieldSplits>,
    base_offset: u64,
    span_end: u64,
) -> FieldSplits {
    if span_end <= base_offset {
        return FieldSplits::default();
    }
    let mut distinct_children = 0usize;
    let mut previous_len = 0usize;
    let mut all = Vec::new();
    let mut soft = Vec::new();

    for child in children_splits {
        if child.boundaries.is_empty() {
            continue;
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
        for run in all.chunk_by(|a, b| a == b) {
            if run.len() < distinct_children && run[0] != span_end {
                soft.push(run[0]);
            }
        }
        all.dedup();
    }
    if all.last().copied() != Some(span_end) {
        all.push(span_end);
        all.sort_unstable();
        all.dedup();
    }
    soft.retain(|&p| p > base_offset && p < span_end);
    soft.sort_unstable();
    soft.dedup();
    FieldSplits {
        boundaries: all,
        soft,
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
/// interior cuts to `8,192`-row Vortex zone boundaries whenever doing so preserves slice count and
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
            let zone_aligned_step = if lo % ZONE_ROWS == 0 && max_span >= ZONE_ROWS {
                let up = even_step.div_ceil(ZONE_ROWS) * ZONE_ROWS;
                let down = (even_step / ZONE_ROWS) * ZONE_ROWS;
                if up <= max_span
                    && up.saturating_mul(sub_count - 1) < span
                    && span - up * (sub_count - 1) >= ZONE_ROWS
                {
                    Some(up)
                } else if down >= ZONE_ROWS && span - down.saturating_mul(sub_count - 1) <= max_span
                {
                    Some(down)
                } else {
                    None
                }
            } else {
                None
            };

            if let Some(aligned) = zone_aligned_step {
                for k in 1..sub_count {
                    out.push(lo + k * aligned);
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

pub(crate) fn compute_struct_morsel_windows(
    layout: &LayoutRef,
    base_target_rows: u64,
    split_cols: Option<&[FieldId]>,
    field_masks: Option<&[FieldMask]>,
    shared_state: &VortexSharedState,
) -> VortexResult<Vec<Range<u64>>> {
    let layout = crate::stats::unwrap_file_stats_layout(layout)?;
    let layout = &layout;
    let full_rows = layout.row_count();
    if full_rows == 0 || base_target_rows == 0 {
        return Ok(iter::once(0..full_rows).collect());
    }

    // Inspect the query's actual touched columns when provided (falling back to the first 8 slots
    // so open stays O(1) on 1,000+ column tables) to detect high-fanout List columns
    // (e.g. `statpopgen_5k`: 5,000 rows * 4,000 elems = 20M elems) and natural chunk boundaries.
    let num_fields = layout.nslots().saturating_sub(1);
    let mut max_fanout = 1u64;
    let mut has_list_col = false;
    let mut chunk_ends: Vec<u64> = Vec::new();
    let mut field_end_counts: rustc_hash::FxHashMap<u64, usize> = rustc_hash::FxHashMap::default();
    let mut chunked_fields = 0usize;

    let top_fields = resolve_top_split_fields(layout.dtype(), num_fields, split_cols, field_masks);
    for idx in top_fields {
        if let Some(field_layout) = shared_state.get_or_try_slot(layout, idx + 1)? {
            let sub_masks = step_top_field_masks(layout.dtype(), idx, field_masks);
            let mut field_ends = Vec::new();
            inspect_field_splits(
                &field_layout,
                full_rows,
                &sub_masks,
                &mut max_fanout,
                &mut has_list_col,
                &mut field_ends,
            )?;
            if !field_ends.is_empty() {
                field_ends.sort_unstable();
                field_ends.dedup();
                chunked_fields += 1;
                for &end in &field_ends {
                    *field_end_counts.entry(end).or_insert(0) += 1;
                }
                chunk_ends.extend(field_ends);
            }
        }
    }

    let target_rows = if max_fanout > 1 {
        (base_target_rows / max_fanout).clamp(256, base_target_rows)
    } else {
        base_target_rows
    };

    if full_rows <= target_rows {
        return Ok(iter::once(0..full_rows).collect());
    }

    // Prefer natural chunk boundaries when available: preserve exact chunk boundaries whenever
    // the file already has `>= 32` natural chunks OR `>= 2` natural chunks on a small table
    // (`full_rows <= 131,072`) with `max_fanout == 1`, avoiding both `DecodedSegmentCache` churn
    // on large tables and 16-partition tail-straggler starvation on medium tables.
    if !chunk_ends.is_empty() {
        const MAX_NATURAL_CHUNK_ROWS: u64 = 131_072;
        chunk_ends.sort_unstable();
        chunk_ends.dedup();
        if max_fanout == 1 {
            let mut boundaries = Vec::with_capacity(chunk_ends.len() + 2);
            let mut soft = Vec::new();
            boundaries.push(0);
            for &end in &chunk_ends {
                if end > *boundaries.last().unwrap_or(&0) && end <= full_rows {
                    boundaries.push(end);
                    if chunked_fields > 1
                        && end < full_rows
                        && field_end_counts.get(&end).copied().unwrap_or(0) < chunked_fields
                    {
                        soft.push(end);
                    }
                }
            }
            if boundaries.last().copied() != Some(full_rows) {
                boundaries.push(full_rows);
            }
            let merged = merge_small_spans(boundaries, &soft, DEFAULT_MIN_MORSEL_ROWS, None);
            let natural_windows: Vec<Range<u64>> = merged
                .windows(2)
                .filter_map(|w| (w[0] < w[1]).then_some(w[0]..w[1]))
                .collect();
            if natural_windows.len()
                >= expected_workers_min_windows(shared_state.expected_workers())
                || (natural_windows.len() >= 2 && full_rows <= MAX_NATURAL_CHUNK_ROWS)
            {
                return Ok(natural_windows);
            }
        }
        let mut windows = Vec::new();
        let mut cur = 0u64;
        for &end in &chunk_ends {
            if end <= cur || end > full_rows {
                continue;
            }
            if end - cur >= target_rows {
                let mut pos = cur;
                while end - pos > target_rows * 2 {
                    let step = align_step(target_rows, max_fanout);
                    let next = (pos + step).min(end);
                    windows.push(pos..next);
                    pos = next;
                }
                windows.push(pos..end);
                cur = end;
            }
        }
        if cur < full_rows {
            let mut pos = cur;
            while full_rows - pos > target_rows * 2 {
                let step = align_step(target_rows, max_fanout);
                let next = (pos + step).min(full_rows);
                windows.push(pos..next);
                pos = next;
            }
            windows.push(pos..full_rows);
        }
        if windows.len() > 1 {
            return Ok(windows);
        }
    }

    let step = align_step(target_rows, max_fanout);
    let mut windows = Vec::new();
    let mut pos = 0u64;
    while pos < full_rows {
        let next = (pos + step).min(full_rows);
        windows.push(pos..next);
        pos = next;
    }
    Ok(windows)
}

fn align_step(target_rows: u64, max_fanout: u64) -> u64 {
    if max_fanout > 16 {
        (target_rows / 64).max(1) * 64
    } else if target_rows >= 8192 {
        (target_rows / 8192) * 8192
    } else {
        target_rows.max(256)
    }
}

fn layout_may_have_interior_splits(layout: &LayoutRef) -> VortexResult<bool> {
    let id = layout.encoding_id();
    if id == crate::layout_ids::flat() {
        return Ok(false);
    }
    if id == crate::layout_ids::chunked()
        || id == crate::layout_ids::struct_()
        || id == crate::layout_ids::variant()
        || layout.is::<List>()
    {
        return Ok(true);
    }
    if id == crate::layout_ids::dict() {
        return match layout.slot(1)? {
            Some(codes) => layout_may_have_interior_splits(&codes),
            None => Ok(false),
        };
    }
    if id == crate::layout_ids::zoned()
        || id == crate::layout_ids::zoned_v2()
        || id == crate::layout_ids::file_stats()
        || id == crate::layout_ids::stats()
        || id == crate::layout_ids::indexed()
    {
        return match layout.slot(0)? {
            Some(data) => layout_may_have_interior_splits(&data),
            None => Ok(false),
        };
    }
    Ok(false)
}

pub(crate) fn inspect_field_splits(
    layout: &LayoutRef,
    outer_rows: u64,
    field_masks: &[FieldMask],
    max_fanout: &mut u64,
    has_list_col: &mut bool,
    chunk_ends: &mut Vec<u64>,
) -> VortexResult<()> {
    let splits =
        collect_layout_splits_at(layout, 0, outer_rows, field_masks, max_fanout, has_list_col)?;
    for end in splits.boundaries {
        if end > 0 && end < outer_rows {
            chunk_ends.push(end);
        }
    }
    Ok(())
}

fn collect_layout_splits_at(
    layout: &LayoutRef,
    base_offset: u64,
    outer_rows: u64,
    field_masks: &[FieldMask],
    max_fanout: &mut u64,
    has_list_col: &mut bool,
) -> VortexResult<FieldSplits> {
    let span_end = base_offset
        .saturating_add(layout.row_count())
        .min(outer_rows);
    if span_end <= base_offset {
        return Ok(FieldSplits::default());
    }
    let id = layout.encoding_id();
    if id == crate::layout_ids::zoned()
        || id == crate::layout_ids::zoned_v2()
        || id == crate::layout_ids::file_stats()
        || id == crate::layout_ids::stats()
        || id == crate::layout_ids::indexed()
    {
        return match layout.slot(0)? {
            Some(data) => collect_layout_splits_at(
                &data,
                base_offset,
                outer_rows,
                field_masks,
                max_fanout,
                has_list_col,
            ),
            None => Ok(FieldSplits {
                boundaries: vec![span_end],
                soft: Vec::new(),
            }),
        };
    }
    if id == crate::layout_ids::variant() {
        let mut children = Vec::with_capacity(2);
        if let Some(core) = layout.slot(1)? {
            children.push(collect_layout_splits_at(
                &core,
                base_offset,
                outer_rows,
                &[FieldMask::All],
                max_fanout,
                has_list_col,
            )?);
        }
        if let Some(shredded) = layout.slot(2)? {
            children.push(collect_layout_splits_at(
                &shredded,
                base_offset,
                outer_rows,
                &[FieldMask::All],
                max_fanout,
                has_list_col,
            )?);
        }
        if children.is_empty() {
            return Ok(FieldSplits {
                boundaries: vec![span_end],
                soft: Vec::new(),
            });
        }
        return Ok(combine_child_splits(children, base_offset, span_end));
    }
    if id == crate::layout_ids::dict() {
        return match layout.slot(1)? {
            Some(codes) => collect_layout_splits_at(
                &codes,
                base_offset,
                outer_rows,
                &[FieldMask::All],
                max_fanout,
                has_list_col,
            ),
            None => Ok(FieldSplits {
                boundaries: vec![span_end],
                soft: Vec::new(),
            }),
        };
    }
    if id == crate::layout_ids::struct_() {
        let mut children = Vec::new();
        if layout.dtype().is_nullable()
            && let Some(val_layout) = layout.slot(0)?
        {
            children.push(collect_layout_splits_at(
                &val_layout,
                base_offset,
                outer_rows,
                &[FieldMask::All],
                max_fanout,
                has_list_col,
            )?);
        }
        if field_masks.is_empty() || field_masks.iter().any(FieldMask::matches_all) {
            let nfields = layout.nslots().saturating_sub(1).min(32);
            for idx in 0..nfields {
                if let Some(field_layout) = layout.slot(idx + 1)? {
                    children.push(collect_layout_splits_at(
                        &field_layout,
                        base_offset,
                        outer_rows,
                        &[FieldMask::All],
                        max_fanout,
                        has_list_col,
                    )?);
                }
            }
        } else {
            let indices = FieldMaskOps::resolve_struct_indices(layout.dtype(), field_masks);
            let sf_opt = match layout.dtype() {
                DType::Struct(sf, _) => Some(sf),
                _ => None,
            };
            for idx in indices.into_iter().take(32) {
                let sub_masks = sf_opt
                    .and_then(|sf| sf.field_name(idx))
                    .map(|name| FieldMaskOps::step(field_masks, &Field::Name(name.clone())))
                    .filter(|m| !m.is_empty())
                    .unwrap_or_else(|| vec![FieldMask::All]);
                if idx + 1 < layout.nslots()
                    && let Some(field_layout) = layout.slot(idx + 1)?
                {
                    children.push(collect_layout_splits_at(
                        &field_layout,
                        base_offset,
                        outer_rows,
                        &sub_masks,
                        max_fanout,
                        has_list_col,
                    )?);
                }
            }
        }
        return Ok(combine_child_splits(children, base_offset, span_end));
    }
    if let Some(chunked) = layout.as_opt::<Chunked>() {
        let nchildren = chunked.nchildren();
        let needs_child_walk = if nchildren > 0
            && let Some(first) = layout.slot(0)?
        {
            layout_may_have_interior_splits(&first)?
        } else {
            false
        };
        if !needs_child_walk && matches!(layout.dtype(), DType::List(..)) {
            *has_list_col = true;
            if nchildren <= 1 {
                *max_fanout = (*max_fanout).max(64);
            }
        }
        let mut boundaries = Vec::with_capacity(nchildren.max(1));
        let mut soft = Vec::new();
        let mut acc = base_offset;
        for c_idx in 0..nchildren {
            let c_rows = chunked.child_row_count(c_idx);
            if needs_child_walk && let Some(child) = layout.slot(c_idx)? {
                let sub = collect_layout_splits_at(
                    &child,
                    acc,
                    outer_rows,
                    field_masks,
                    max_fanout,
                    has_list_col,
                )?;
                boundaries.extend(sub.boundaries);
                soft.extend(sub.soft);
            }
            acc = acc.saturating_add(c_rows);
            let pos = acc.min(outer_rows);
            if pos > base_offset {
                boundaries.push(pos);
            }
        }
        if boundaries.last().copied() != Some(span_end) {
            boundaries.push(span_end);
        }
        boundaries.sort_unstable();
        boundaries.dedup();
        soft.retain(|&p| p > base_offset && p < span_end);
        soft.sort_unstable();
        soft.dedup();
        return Ok(FieldSplits { boundaries, soft });
    }
    if layout.is::<List>() {
        *has_list_col = true;
        let elems_opt = layout.slot(0)?;
        let list_rows = layout.row_count().max(1);
        let mut fanout = 1u64;
        if let Some(elems) = &elems_opt {
            fanout = (elems.row_count() / list_rows).max(1);
            *max_fanout = (*max_fanout).max(fanout);
        }
        let mut boundaries = Vec::new();
        let mut soft = Vec::new();
        let mut hard_offsets = Vec::new();
        if let Some(offsets) = layout.slot(1)? {
            let mut off_fanout = 1u64;
            let mut off_list = false;
            let off_splits = collect_layout_splits_at(
                &offsets,
                0,
                offsets.row_count(),
                &[FieldMask::All],
                &mut off_fanout,
                &mut off_list,
            )?;
            for end in off_splits.boundaries {
                let mapped = base_offset
                    .saturating_add(end.min(list_rows))
                    .min(outer_rows);
                if mapped > base_offset {
                    boundaries.push(mapped);
                    if off_splits.soft.binary_search(&end).is_ok() && mapped < span_end {
                        soft.push(mapped);
                    } else {
                        hard_offsets.push(mapped);
                    }
                }
            }
            hard_offsets.sort_unstable();
            hard_offsets.dedup();
        }
        // When this list is in `ListRegime::Small` (fanout <= 8, e.g. `tpch-nested` 1:1
        // `List<Struct<...>>`), align outer chunk boundaries to the referenced `elements` columns'
        // natural chunk boundaries (ignoring unreferenced element fields like `l_comment`) so
        // workers never straddle element chunks or fragment into tiny sub-chunks.
        if let Some(elems) = elems_opt
            && elems.row_count() > 0
            && elems.row_count() <= list_rows.saturating_mul(8)
        {
            let elem_masks =
                if field_masks.is_empty() || field_masks.iter().any(FieldMask::matches_all) {
                    vec![FieldMask::All]
                } else {
                    let stepped = FieldMaskOps::step(field_masks, &Field::ElementType);
                    if stepped.is_empty() {
                        vec![FieldMask::All]
                    } else {
                        stepped
                    }
                };
            let mut inner_fanout = 1u64;
            let mut inner_list = false;
            let elem_splits = collect_layout_splits_at(
                &elems,
                0,
                elems.row_count(),
                &elem_masks,
                &mut inner_fanout,
                &mut inner_list,
            )?;
            for e in elem_splits.boundaries {
                let mapped = base_offset
                    .saturating_add((e / fanout).min(list_rows))
                    .min(outer_rows);
                if mapped > base_offset {
                    boundaries.push(mapped);
                    if mapped < span_end && hard_offsets.binary_search(&mapped).is_err() {
                        soft.push(mapped);
                    }
                }
            }
        }
        boundaries.push(span_end);
        boundaries.sort_unstable();
        boundaries.dedup();
        soft.retain(|&p| {
            p > base_offset && p < span_end && hard_offsets.binary_search(&p).is_err()
        });
        soft.sort_unstable();
        soft.dedup();
        return Ok(FieldSplits { boundaries, soft });
    }
    if matches!(layout.dtype(), DType::List(..)) {
        *has_list_col = true;
        *max_fanout = (*max_fanout).max(64);
    }
    Ok(FieldSplits {
        boundaries: vec![span_end],
        soft: Vec::new(),
    })
}
