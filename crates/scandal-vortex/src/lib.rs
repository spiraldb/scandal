// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Vortex file and layout lowering into `scandal::Plan`.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::if_then_some_else_none,
    clippy::inline_always,
    clippy::manual_assert,
    clippy::manual_is_variant_and,
    clippy::many_single_char_names,
    clippy::or_fun_call,
    clippy::panic,
    clippy::redundant_clone,
    clippy::ref_option,
    clippy::same_name_method,
    clippy::unwrap_in_result,
    clippy::unwrap_used,
    clippy::use_debug,
    let_underscore_drop,
    unused_qualifications
)]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::int_plus_one,
        clippy::tests_outside_test_module
    )
)]

pub mod data_source;
pub mod field_table;
pub mod leaf;
pub mod list_pack;
#[cfg(feature = "merge")]
pub mod merge;
#[cfg(feature = "merge")]
pub mod passthrough_writer;
pub mod query_plan;
pub mod registry;
#[cfg(feature = "probe")]
pub mod sorted_probe;
pub mod stats;
pub mod variant;

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_buffer::ByteBuffer;
#[cfg(test)]
use vortex_error::VortexError;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::{DeserializeStep, EOF_SIZE, Footer, MAX_POSTSCRIPT_SIZE, SegmentSpec};
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::dict::Dict;
use vortex_layout::layouts::list::List;
use vortex_layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

/// Cached static [`LayoutId`]s so hot layout checks never acquire the global string interner lock.
pub(crate) mod layout_ids {
    use super::{CachedId, LayoutId};

    pub(crate) fn flat() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.flat");
        *ID
    }
    pub(crate) fn struct_() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.struct");
        *ID
    }
    pub(crate) fn chunked() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.chunked");
        *ID
    }
    pub(crate) fn dict() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.dict");
        *ID
    }
    pub(crate) fn zoned() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.zoned");
        *ID
    }
    pub(crate) fn stats() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.stats");
        *ID
    }
    pub(crate) fn indexed() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.indexed");
        *ID
    }
    pub(crate) fn list() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.list");
        *ID
    }
    pub(crate) fn listview() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.listview");
        *ID
    }
}

use scandal::compile::CompiledConjunct;
#[cfg(test)]
use scandal::io::ReadResult;
use scandal::io::{
    ByteRead, IoIntent, IoRequest, IoScheduler, IoScope, IoSession, ObjectId, Priority,
    ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::kernel::RowSet;
use scandal::plan::{
    ColMask, EvalCx, Field, FieldId, FieldMask, FieldMaskOps, IoCx, KeySlice, LeafNode, Plan,
    ReadBuffers, SeekGranularity, SortOrder,
};

pub use data_source::{ScanV3ArrayStream, SharedIoPoller, VortexV3DataSource, VortexV3FileEntry};
pub use field_table::VortexFieldTable;
pub use scandal::{ScanQuery, ScanQuery as VortexScanQuery};
pub use leaf::{FlatLowerer, VortexFlatLeaf};
pub use list_pack::{ListLowerer, ListViewLowerer};
#[cfg(feature = "merge")]
pub use merge::{VortexMergeExt, VortexMergeRun};
#[cfg(feature = "merge")]
pub use passthrough_writer::{
    PassthroughRunSource, PassthroughWriteResult, PassthroughWriteStats, VortexPassthroughWriter,
};
pub use query_plan::{
    SelectionDeletes, VortexLazyTableFile, VortexQueryPlan, VortexQueryPlanCache,
    builtin_lowerer_registry, selection_to_deletes,
};
pub use registry::{
    DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES, DecodedSegmentCache, DecodedZoneStatsCache,
    VortexLayoutLowerer, VortexLowerCx, VortexLowererRegistry, VortexSharedState,
};
#[cfg(feature = "probe")]
pub use sorted_probe::{
    VortexSemiJoinZones, VortexSortedProbeExt, VortexZoneMetaFetch, VortexZoneMetaSpec,
};
pub use stats::{
    LegacyStatsLowerer, VortexFileZoneSource, VortexZonePruner, VortexZoneSource, ZonedLowerer,
};
pub use variant::VortexVariantProjector;

/// Default target rows per morsel when partitioning multi-block Vortex `StructLayout`s (`16,384` rows = 2 zones).
pub const DEFAULT_VORTEX_MORSEL_ROWS: u64 = 16_384;

/// Default maximum rows per natural split window (`100,000` rows, matching `vortex-layout`'s
/// `IDEAL_SPLIT_SIZE` so `131,072`-row chunks sub-split cleanly into `2 x 65,536` rows).
pub const DEFAULT_MAX_MORSEL_ROWS: u64 = 100_000;

/// Minimum span ending at a partial-column ("soft") chunk boundary (`8,192` rows = 1 Vortex zone,
/// matching `vortex-layout`'s `DEFAULT_MIN_SPLIT_ROWS`); narrower soft slivers merge into neighbors.
pub const DEFAULT_MIN_MORSEL_ROWS: u64 = 8_192;

/// Default initial tail read size on high-TTFB cloud object storage (`1 MiB`), matching upstream
/// `vortex-file` so sub-1-MiB files resolve in 1 RTT (`0` data GETs) and wide 1,000-column
/// footers never pay a second `NeedMoreData` RTT.
pub const OBJECT_STORE_INITIAL_READ_SIZE: u32 = 1 << 20;

/// On-demand synchronous [`scandal::plan::PlanSequence`] over the morsel windows of a
/// multi-chunk `StructLayout`.
///
/// Allocates $O(1)$ at `open()` regardless of chunk count (no hardcoded threshold or batch size),
/// preserves full `N`-worker bisect-on-steal parallelism across `0..windows.len()`, and materializes
/// each window's [`VortexFieldTable`] only when a worker actually claims it — with late runtime
/// [`ScanQuery`] pushdown.
struct VortexStructSequence {
    layout: LayoutRef,
    registry: VortexLowererRegistry,
    segments: Arc<dyn SegmentSource>,
    segment_map: Arc<[SegmentSpec]>,
    session: VortexSession,
    object_id: ObjectId,
    next_share_id: Arc<AtomicU64>,
    shared_state: Arc<VortexSharedState>,
    skip_zone_evidence: bool,
    uses_zone_aggregates: bool,
    exhaustive_morsel_split: bool,
    fallback_scan_query: Option<Arc<ScanQuery>>,
    shared_field_queries: Option<field_table::SharedFieldScanQueries>,
    /// 1-entry cache so consecutive windows sharing the same late-narrowed runtime `ScanQuery`
    /// (e.g. after a file-level zone map satisfied a filter conjunct) share one memoized table.
    last_runtime_queries:
        parking_lot::Mutex<Option<(Arc<ScanQuery>, field_table::SharedFieldScanQueries)>>,
    windows: Arc<[Range<u64>]>,
    base_row: u64,
    row_count: u64,
}

impl std::fmt::Debug for VortexStructSequence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VortexStructSequence")
            .field("windows", &self.windows.len())
            .field("row_count", &self.row_count)
            .finish_non_exhaustive()
    }
}

impl scandal::plan::PlanSequence for VortexStructSequence {
    fn len(&self) -> usize {
        self.windows.len()
    }

    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        self.layout.dtype()
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let win = &self.windows[idx];
        win.start.saturating_sub(self.base_row)..win.end.saturating_sub(self.base_row)
    }

    fn materialize(&self, idx: usize, runtime_query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let Some(win) = self.windows.get(idx) else {
            vortex_error::vortex_bail!(
                "VortexStructSequence index {idx} out of bounds (len={})",
                self.windows.len()
            );
        };
        if runtime_query.is_some_and(ScanQuery::is_empty) {
            return Ok(Arc::new(Plan::Concat {
                row_count: 0,
                dtype: self.layout.dtype().clone(),
                children: Vec::new(),
            }));
        }
        let (scan_query, shared_queries) = match (runtime_query, self.fallback_scan_query.as_deref())
        {
            (None, _) => (
                self.fallback_scan_query.clone(),
                self.shared_field_queries.clone(),
            ),
            (Some(rq), Some(fb)) if rq == fb => (
                self.fallback_scan_query.clone(),
                self.shared_field_queries.clone(),
            ),
            (Some(rq), _) => {
                let effective = if self
                    .fallback_scan_query
                    .as_deref()
                    .is_some_and(|fb| fb.has_opaque_filters)
                    && !rq.has_opaque_filters
                {
                    rq.clone().with_has_opaque_filters(true)
                } else {
                    rq.clone()
                };
                let mut guard = self.last_runtime_queries.lock();
                if let Some((cached_q, cached_shared)) = guard.as_ref()
                    && cached_q.as_ref() == &effective
                {
                    (Some(Arc::clone(cached_q)), Some(Arc::clone(cached_shared)))
                } else {
                    let q_arc = Arc::new(effective);
                    let shared: field_table::SharedFieldScanQueries = Arc::new(
                        parking_lot::RwLock::new(rustc_hash::FxHashMap::default()),
                    );
                    *guard = Some((Arc::clone(&q_arc), Arc::clone(&shared)));
                    (Some(q_arc), Some(shared))
                }
            }
        };
        let win_rows = win.end.saturating_sub(win.start);
        let exhaustive = self.exhaustive_morsel_split
            && scan_query
                .as_deref()
                .is_none_or(|q| !q.has_opaque_filters);
        let table = VortexFieldTable::with_window(
            Arc::clone(&self.layout),
            self.registry.clone(),
            Arc::clone(&self.segments),
            Arc::clone(&self.segment_map),
            self.session.clone(),
            self.object_id,
            Arc::clone(&self.next_share_id),
            Some(win.clone()),
            Arc::clone(&self.shared_state),
        )
        .with_zone_evidence(self.skip_zone_evidence, self.uses_zone_aggregates)
        .with_exhaustive_morsel_split(exhaustive)
        .with_scan_query(scan_query)
        .with_shared_field_queries(shared_queries);
        Ok(Arc::new(Plan::Struct {
            row_count: win_rows,
            fields: Arc::new(table),
        }))
    }
}

/// `VortexLayoutLowerer` for Vortex `StructLayout` (`vortex.struct`).
///
/// Lowers into `Plan::Struct` backed by a lazy $O(K)$ [`VortexFieldTable`], or partitions
/// top-level multi-block `StructLayout`s into a zero-threshold on-demand `Plan::Sequence` of
/// chunk/fanout-aligned `Plan::Struct` morsel windows so `Scan` scales across `1..N` worker threads
/// with $O(1)$ open cost.
#[derive(Debug, Default)]
pub struct StructLowerer;

impl VortexLayoutLowerer for StructLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::struct_()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let full_rows = layout.row_count();
        let skip_zone = cx.skip_zone_evidence_override();
        let uses_zone_aggs = cx.uses_zone_aggregates();

        if cx.is_partitioned_struct() {
            let clamped = cx
                .row_window()
                .map(|w| w.start.min(full_rows)..w.end.min(full_rows));
            let win_rows = clamped
                .as_ref()
                .map_or(full_rows, |w| w.end.saturating_sub(w.start));
            let table = VortexFieldTable::with_window(
                Arc::clone(layout),
                cx.registry().clone(),
                Arc::clone(cx.segments()),
                Arc::clone(cx.segment_map()),
                cx.session().clone(),
                cx.object_id(),
                Arc::clone(cx.next_share_id()),
                clamped,
                Arc::clone(cx.shared_state()),
            )
            .with_zone_evidence(skip_zone, uses_zone_aggs)
            .with_in_list_elements(cx.in_list_elements())
            .with_exhaustive_morsel_split(cx.is_exhaustive_morsel_split())
            .with_scan_query(cx.scan_query_arc().cloned());
            return Ok(Arc::new(Plan::Struct {
                row_count: win_rows,
                fields: Arc::new(table),
            }));
        }

        let covers_full_struct = cx
            .row_window()
            .is_none_or(|w| w.start == 0 && w.end >= full_rows);
        let exhaustive_morsel_split = covers_full_struct;

        let field_masks = cx.scan_query().map(|q| q.field_masks.as_slice());
        let natural_arc: Option<Arc<[Range<u64>]>> = if cx.target_morsel_rows().is_none()
            && cx.row_window().is_none()
        {
            Some(cx.shared_state().get_or_try_natural_windows_with_masks(
                layout,
                cx.split_cols(),
                field_masks,
                || {
                    compute_natural_chunk_windows(
                        layout,
                        cx.split_cols(),
                        field_masks,
                        cx.shared_state(),
                    )
                },
            )?)
        } else {
            None
        };

        let (windows, active_rows): (Arc<[Range<u64>]>, u64) = if let Some(nat) = natural_arc {
            (nat, full_rows)
        } else {
            let raw: Vec<Range<u64>> = match cx.target_morsel_rows() {
                Some(target) => compute_struct_morsel_windows(
                    layout,
                    target,
                    cx.split_cols(),
                    field_masks,
                    cx.shared_state(),
                )?,
                None => cx
                    .shared_state()
                    .get_or_try_natural_windows_with_masks(
                        layout,
                        cx.split_cols(),
                        field_masks,
                        || {
                            compute_natural_chunk_windows(
                                layout,
                                cx.split_cols(),
                                field_masks,
                                cx.shared_state(),
                            )
                        },
                    )?
                    .to_vec(),
            };
            if let Some(window) = cx.row_window() {
                let clamped = window.start.min(full_rows)..window.end.min(full_rows);
                let total = clamped.end.saturating_sub(clamped.start);
                let clipped: Vec<Range<u64>> = raw
                    .into_iter()
                    .filter_map(|w| {
                        let lo = w.start.max(clamped.start);
                        let hi = w.end.min(clamped.end);
                        (lo < hi).then_some(lo..hi)
                    })
                    .collect();
                (Arc::from(clipped), total)
            } else {
                (Arc::from(raw), full_rows)
            }
        };

        if windows.is_empty() {
            return Ok(Arc::new(Plan::Concat {
                row_count: 0,
                dtype: layout.dtype().clone(),
                children: Vec::new(),
            }));
        }

        if windows.len() == 1 {
            let win = windows[0].clone();
            let win_rows = win.end.saturating_sub(win.start);
            let row_window = (win.start != 0 || win.end != full_rows).then_some(win);
            let table = VortexFieldTable::with_window(
                Arc::clone(layout),
                cx.registry().clone(),
                Arc::clone(cx.segments()),
                Arc::clone(cx.segment_map()),
                cx.session().clone(),
                cx.object_id(),
                Arc::clone(cx.next_share_id()),
                row_window,
                Arc::clone(cx.shared_state()),
            )
            .with_zone_evidence(skip_zone, uses_zone_aggs)
            .with_exhaustive_morsel_split(exhaustive_morsel_split)
            .with_scan_query(cx.scan_query_arc().cloned());
            return Ok(Arc::new(Plan::Struct {
                row_count: win_rows,
                fields: Arc::new(table),
            }));
        }

        let shared_field_queries: Option<field_table::SharedFieldScanQueries> = cx
            .scan_query_arc()
            .is_some()
            .then(|| Arc::new(parking_lot::RwLock::new(rustc_hash::FxHashMap::default())));

        let base_row = windows[0].start;
        Ok(Arc::new(Plan::Sequence(Arc::new(VortexStructSequence {
            layout: Arc::clone(layout),
            registry: cx.registry().clone(),
            segments: Arc::clone(cx.segments()),
            segment_map: Arc::clone(cx.segment_map()),
            session: cx.session().clone(),
            object_id: cx.object_id(),
            next_share_id: Arc::clone(cx.next_share_id()),
            shared_state: Arc::clone(cx.shared_state()),
            skip_zone_evidence: skip_zone,
            uses_zone_aggregates: uses_zone_aggs,
            exhaustive_morsel_split,
            fallback_scan_query: cx.scan_query_arc().cloned(),
            shared_field_queries,
            last_runtime_queries: parking_lot::Mutex::new(None),
            windows,
            base_row,
            row_count: active_rows,
        }))))
    }
}

/// Returns sorted natural row boundaries `[0, w0.end, ..., full_rows]` for `layout` using the
/// same column inspection logic as [`StructLowerer`], enabling host splitters (e.g. DataFusion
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
    let windows =
        shared_state.get_or_try_natural_windows_with_masks(layout, split_cols, field_masks, || {
            compute_natural_chunk_windows(layout, split_cols, field_masks, shared_state)
        })?;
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

fn resolve_top_split_fields(
    root_dtype: &DType,
    num_fields: usize,
    split_cols: Option<&[FieldId]>,
    field_masks: Option<&[FieldMask]>,
) -> Vec<usize> {
    if let Some(cols) = split_cols.filter(|c| !c.is_empty()) {
        return cols
            .iter()
            .take(16)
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
                .take(16)
                .filter(|&idx| idx < num_fields)
                .collect();
        }
    }
    (0..num_fields.min(8)).collect()
}

fn compute_natural_chunk_windows(
    layout: &LayoutRef,
    split_cols: Option<&[FieldId]>,
    field_masks: Option<&[FieldMask]>,
    shared_state: &VortexSharedState,
) -> VortexResult<Vec<Range<u64>>> {
    let full_rows = layout.row_count();
    if full_rows == 0 {
        return Ok(std::iter::once(0..0).collect());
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
        _ => merged,
    };

    let windows: Vec<Range<u64>> = final_bounds
        .windows(2)
        .filter_map(|w| (w[0] < w[1]).then_some(w[0]..w[1]))
        .collect();
    if windows.is_empty() {
        return Ok(std::iter::once(0..full_rows).collect());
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
                } else if down >= ZONE_ROWS
                    && span - down.saturating_mul(sub_count - 1) <= max_span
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

fn compute_struct_morsel_windows(
    layout: &LayoutRef,
    base_target_rows: u64,
    split_cols: Option<&[FieldId]>,
    field_masks: Option<&[FieldMask]>,
    shared_state: &VortexSharedState,
) -> VortexResult<Vec<Range<u64>>> {
    let full_rows = layout.row_count();
    if full_rows == 0 || base_target_rows == 0 {
        return Ok(std::iter::once(0..full_rows).collect());
    }

    // Inspect the query's actual touched columns when provided (falling back to the first 8 slots
    // so open stays O(1) on 1,000+ column tables) to detect high-fanout List columns
    // (e.g. `statpopgen_5k`: 5,000 rows * 4,000 elems = 20M elems) and natural chunk boundaries.
    let num_fields = layout.nslots().saturating_sub(1);
    let mut max_fanout = 1u64;
    let mut has_list_col = false;
    let mut chunk_ends: Vec<u64> = Vec::new();

    let top_fields = resolve_top_split_fields(layout.dtype(), num_fields, split_cols, field_masks);
    for idx in top_fields {
        if let Some(field_layout) = shared_state.get_or_try_slot(layout, idx + 1)? {
            let sub_masks = step_top_field_masks(layout.dtype(), idx, field_masks);
            inspect_field_splits(
                &field_layout,
                full_rows,
                &sub_masks,
                &mut max_fanout,
                &mut has_list_col,
                &mut chunk_ends,
            )?;
        }
    }

    let target_rows = if max_fanout > 1 {
        (base_target_rows / max_fanout).clamp(256, base_target_rows)
    } else {
        base_target_rows
    };

    if full_rows <= target_rows {
        return Ok(std::iter::once(0..full_rows).collect());
    }

    // Prefer natural chunk boundaries when available and fine-grained enough; when the file
    // already has >= 16 natural chunks (and no high-fanout lists), preserve exact chunk boundaries
    // without intra-chunk sub-splitting so chunk-local `FlatLayout` segments decode zero-cache in L2!
    if !chunk_ends.is_empty() {
        chunk_ends.sort_unstable();
        chunk_ends.dedup();
        if chunk_ends.len() >= 16 && max_fanout == 1 {
            let mut windows = Vec::with_capacity(chunk_ends.len() + 1);
            let mut cur = 0u64;
            for &end in &chunk_ends {
                if end > cur && end <= full_rows {
                    windows.push(cur..end);
                    cur = end;
                }
            }
            if cur < full_rows {
                windows.push(cur..full_rows);
            }
            if windows.len() > 1 {
                return Ok(windows);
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

fn inspect_field_splits(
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
            let elem_masks = if field_masks.is_empty() || field_masks.iter().any(FieldMask::matches_all)
            {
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
        soft.retain(|&p| p > base_offset && p < span_end && hard_offsets.binary_search(&p).is_err());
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

/// `VortexLayoutLowerer` for Vortex `ChunkedLayout` (`vortex.chunked`).
///
/// Uses serialized child row counts to skip non-overlapping chunks in $O(C)$ without
/// materializing untouched chunk layouts from the flatbuffer!
#[derive(Debug, Default)]
pub struct ChunkedLowerer;

impl VortexLayoutLowerer for ChunkedLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::chunked()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let full_rows = layout.row_count();
        let window = cx
            .row_window()
            .map(|w| w.start.min(full_rows)..w.end.min(full_rows))
            .unwrap_or(0..full_rows);
        let out_rows = window.end.saturating_sub(window.start);

        if let Some(chunked) = layout.as_opt::<Chunked>() {
            let nchildren = chunked.nchildren();
            let mut children = Vec::new();
            if window.start < window.end && nchildren > 0 {
                let offsets = cx
                    .shared_state()
                    .get_or_build_chunk_offsets(layout, chunked);
                let first_idx = offsets
                    .partition_point(|&end| end <= window.start)
                    .saturating_sub(1);
                for idx in first_idx..nchildren {
                    let chunk_start = offsets[idx];
                    if chunk_start >= window.end {
                        break;
                    }
                    let chunk_end = offsets[idx + 1];
                    let lo = window.start.max(chunk_start);
                    let hi = window.end.min(chunk_end);
                    if lo < hi
                        && let Some(child_layout) = layout.slot(idx)?
                    {
                        let sub_win = if lo == chunk_start && hi == chunk_end {
                            None
                        } else {
                            Some((lo - chunk_start)..(hi - chunk_start))
                        };
                        let mut sub_cx = cx.with_row_window(sub_win.clone());
                        if sub_win.is_some()
                            && !cx.is_exhaustive_morsel_split()
                            && let Some(sq) = cx.scan_query()
                            && !sq.has_opaque_filters
                        {
                            sub_cx = sub_cx.with_scan_query(Some(Arc::new(
                                sq.clone().with_has_opaque_filters(true),
                            )));
                        }
                        children.push(sub_cx.lower(&child_layout)?);
                    }
                }
            }
            if children.len() == 1
                && let Some(only) = children.pop()
            {
                return Ok(only);
            }
            return Ok(Arc::new(Plan::Concat {
                row_count: out_rows,
                dtype: layout.dtype().clone(),
                children,
            }));
        }

        let layout_children = layout.children()?;
        let mut children = Vec::with_capacity(layout_children.len());
        let mut chunk_start = 0u64;
        for child in &layout_children {
            let c_len = child.row_count();
            let chunk_end = chunk_start.saturating_add(c_len);
            let lo = window.start.max(chunk_start);
            let hi = window.end.min(chunk_end);
            if lo < hi {
                let sub_win = if lo == chunk_start && hi == chunk_end {
                    None
                } else {
                    Some((lo - chunk_start)..(hi - chunk_start))
                };
                let mut sub_cx = cx.with_row_window(sub_win.clone());
                if sub_win.is_some()
                    && !cx.is_exhaustive_morsel_split()
                    && let Some(sq) = cx.scan_query()
                    && !sq.has_opaque_filters
                {
                    sub_cx = sub_cx.with_scan_query(Some(Arc::new(
                        sq.clone().with_has_opaque_filters(true),
                    )));
                }
                children.push(sub_cx.lower(child)?);
            }
            chunk_start = chunk_end;
        }
        if children.len() == 1
            && let Some(only) = children.pop()
        {
            return Ok(only);
        }
        Ok(Arc::new(Plan::Concat {
            row_count: out_rows,
            dtype: layout.dtype().clone(),
            children,
        }))
    }
}

/// `VortexLayoutLowerer` for Vortex `DictLayout` (`vortex.dict`).
///
/// Wires `Plan::Dict` with a shared `ShareId` across morsels so `values` (`slot(0)`) are
/// lowered and cached once while `codes` (`slot(1)`) are sliced to the active morsel window.
#[derive(Debug, Default)]
pub struct DictLowerer;

impl VortexLayoutLowerer for DictLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::dict()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(values_layout) = layout.slot(0)? else {
            vortex_bail!("DictLayout missing values child slot 0");
        };
        let Some(codes_layout) = layout.slot(1)? else {
            vortex_bail!("DictLayout missing codes child slot 1");
        };

        let layout_key = values_layout.segment_ids().first().map_or_else(
            || Arc::as_ptr(layout) as *const () as usize,
            |seg_id| (**seg_id as usize).saturating_add(1) | (1usize << 62),
        );
        let (share_id, values) = cx.shared_state().get_or_try_insert_dict(layout_key, || {
            // `values` live in dictionary domain `0..D` (NOT parent row_window!).
            // Retain decoded `values` segment in `DecodedSegmentCache` across all morsels!
            let vals = cx
                .with_row_window(None)
                .with_scan_query(None)
                .with_retained_segments()
                .lower(&values_layout)?;
            Ok((cx.alloc_share_id(), vals))
        })?;

        let codes = cx
            .with_row_window(cx.row_window())
            .with_scan_query(None)
            .lower(&codes_layout)?;
        let is_full_window = cx
            .row_window()
            .is_none_or(|w| w.start == 0 && w.end >= layout.row_count());
        let all_values_referenced = is_full_window
            && layout
                .as_opt::<Dict>()
                .is_some_and(|d| d.has_all_values_referenced());
        Ok(Arc::new(Plan::Dict {
            codes,
            values,
            all_values_referenced,
            share_id,
        }))
    }
}

/// `VortexLayoutLowerer` for Vortex `IndexedLayout` (`vortex.indexed`), forwarding to its data child.
#[derive(Debug, Default)]
pub struct IndexedLowerer;

impl VortexLayoutLowerer for IndexedLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::indexed()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = layout.slot(0)? else {
            vortex_bail!("IndexedLayout missing data child slot 0");
        };
        cx.lower(&data_layout)
    }
}

/// Ergonomic public entry point for lowering a Vortex `LayoutRef` into a `scandal::Plan`.
#[derive(Debug, Clone)]
pub struct VortexPlanBuilder {
    registry: VortexLowererRegistry,
    session: VortexSession,
    object_id: ObjectId,
    target_morsel_rows: Option<u64>,
    initial_read_size: Option<u32>,
    scan_query: Option<Arc<ScanQuery>>,
}

impl VortexPlanBuilder {
    /// Returns the natural `ChunkedLayout` row windows of `root` when the file already contains
    /// `>= 16` natural chunks and no high-fanout nested lists (`max_fanout == 1`), so morsel
    /// partitioning aligns 1-to-1 with `FlatLayout` segments without intra-segment sub-splitting.
    pub fn natural_chunk_windows(root: &LayoutRef) -> VortexResult<Option<Vec<Range<u64>>>> {
        let full_rows = root.row_count();
        if full_rows == 0 || !root.dtype().is_struct() {
            return Ok(None);
        }
        let num_fields = root.nslots().saturating_sub(1);
        let sample_fields = num_fields.min(8);
        let mut max_fanout = 1_u64;
        let mut has_list_col = false;
        let mut chunk_ends: Vec<u64> = Vec::new();
        for idx in 0..sample_fields {
            if let Some(field_layout) = root.slot(idx + 1)? {
                inspect_field_splits(
                    &field_layout,
                    full_rows,
                    &[FieldMask::All],
                    &mut max_fanout,
                    &mut has_list_col,
                    &mut chunk_ends,
                )?;
            }
        }
        if max_fanout != 1 || chunk_ends.is_empty() {
            return Ok(None);
        }
        chunk_ends.sort_unstable();
        chunk_ends.dedup();
        if chunk_ends.len() < 16 {
            return Ok(None);
        }
        let mut windows = Vec::with_capacity(chunk_ends.len() + 1);
        let mut cur = 0_u64;
        for &end in &chunk_ends {
            if end > cur && end <= full_rows {
                windows.push(cur..end);
                cur = end;
            }
        }
        if cur < full_rows {
            windows.push(cur..full_rows);
        }
        if windows.len() >= 16 {
            Ok(Some(windows))
        } else {
            Ok(None)
        }
    }
    /// Creates a new `VortexPlanBuilder` with built-in Vortex layout lowerers.
    #[must_use]
    pub fn new(session: VortexSession, object_id: ObjectId) -> Self {
        Self {
            registry: VortexLowererRegistry::with_builtins(),
            session,
            object_id,
            target_morsel_rows: Some(DEFAULT_VORTEX_MORSEL_ROWS),
            initial_read_size: None,
            scan_query: None,
        }
    }

    /// Attaches a root [`ScanQuery`] forwarded and narrowed recursively into nested layouts.
    #[must_use]
    pub fn with_scan_query(mut self, scan_query: Option<Arc<ScanQuery>>) -> Self {
        self.scan_query = scan_query;
        self
    }

    /// Derives and attaches a root [`ScanQuery`] from a compiled [`scandal::compile::Blueprint`].
    #[must_use]
    pub fn with_blueprint(
        mut self,
        blueprint: &scandal::compile::Blueprint,
        root_dtype: &DType,
    ) -> Self {
        self.scan_query = Some(Arc::new(ScanQuery::from_blueprint(blueprint, root_dtype)));
        self
    }

    /// Configures intra-chunk morsel target rows (`None` aligns morsels strictly to natural
    /// `ChunkedLayout` boundaries — ideal for high-latency cloud object storage so zero chunks
    /// are split across separate round-trips!).
    #[must_use]
    pub const fn with_target_morsel_rows(mut self, target_morsel_rows: Option<u64>) -> Self {
        self.target_morsel_rows = target_morsel_rows;
        self
    }

    /// Overrides the initial footer tail read size (`None` selects `64 KiB` on local NVMe
    /// and `1 MiB` [`OBJECT_STORE_INITIAL_READ_SIZE`] on high-TTFB cloud object storage).
    #[must_use]
    pub const fn with_initial_read_size(mut self, bytes: u32) -> Self {
        self.initial_read_size = Some(bytes);
        self
    }

    /// Replaces or extends the [`VortexLowererRegistry`] with custom layout lowerers.
    #[must_use]
    pub fn with_registry(mut self, registry: VortexLowererRegistry) -> Self {
        self.registry = registry;
        self
    }

    /// Registers a single custom [`VortexLayoutLowerer`].
    pub fn register_lowerer(&mut self, lowerer: Arc<dyn VortexLayoutLowerer>) -> &mut Self {
        self.registry.register(lowerer);
        self
    }

    /// Lowers `layout` into a `scandal::Plan` using `segments` and `segment_map`.
    pub fn build(
        &self,
        layout: &LayoutRef,
        segments: Arc<dyn SegmentSource>,
        segment_map: Arc<[SegmentSpec]>,
    ) -> VortexResult<Arc<Plan>> {
        let next_share_id = crate::query_plan::global_next_share_id();
        let cx = VortexLowerCx::new(
            &self.registry,
            segments,
            segment_map,
            &self.session,
            self.object_id,
            next_share_id,
        )
        .with_target_morsel_rows(self.target_morsel_rows)
        .with_scan_query(self.scan_query.clone());
        self.registry.lower(layout, &cx)
    }

    /// Lowers an already-parsed [`Footer`] into a sans-IO `scandal::Plan` (all I/O goes through
    /// `IoScheduler` on `self.object_id`).
    pub fn build_footer(&self, footer: &Footer) -> VortexResult<Arc<Plan>> {
        self.build(
            footer.layout(),
            Arc::new(UnreachableSegmentSource),
            Arc::clone(footer.segment_map()),
        )
    }

    /// Announces non-preloaded segment [`ReadTarget`]s of `cols` in `plan` via `IoIntent::Announce`
    /// onto `session` (retained by `scope`).
    ///
    /// Zero physical I/O is initiated by `Announce` (`seed_priority == None`), so pruned zones or
    /// early `LIMIT` termination never fetch unreached regions. When the first worker fetches a
    /// live chunk on a cloud object store, `IoScheduler` coalesces adjacent announced chunks
    /// within `CoalesceConfig::distance` into a single `PhysicalRead` wave and caches detached
    /// slices in `EntryState::Held` (`R4`, `S9`) for synchronous 0-RTT hits across morsels!
    pub fn announce_plan_reads(
        plan: &Plan,
        cols: &ColMask,
        scheduler: &IoScheduler,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        Self::stage_plan_reads(plan, cols, IoIntent::Announce, scheduler, session, scope)
    }

    /// Prefetches non-preloaded segment [`ReadTarget`]s of `cols` in `plan` via `IoIntent::Prefetch`
    /// (`Priority::Prefetch` — strictly below `Pioneer` and `Demand`, governed by `SegmentBudget`)
    /// so an NVMe I/O pump overlaps `pread` ahead of compute workers (`~0%` worker `io_wait_pct`)!
    pub fn prefetch_plan_reads(
        plan: &Plan,
        cols: &ColMask,
        scheduler: &IoScheduler,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        Self::stage_plan_reads(plan, cols, IoIntent::Prefetch, scheduler, session, scope)
    }

    fn stage_plan_reads(
        plan: &Plan,
        cols: &ColMask,
        intent: IoIntent,
        scheduler: &IoScheduler,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        let mut reqs = Vec::new();
        let masks = root_plan_dtype(plan).map_or_else(
            || vec![scandal::plan::FieldMask::All],
            |dt| cols.to_field_masks(dt),
        );
        collect_plan_targets(plan, &masks, &mut reqs)?;
        if reqs.is_empty() {
            return Ok(0);
        }
        let mut seen = rustc_hash::FxHashSet::default();
        let mut staged = 0usize;
        for req in reqs {
            if seen.insert(req.target) {
                let _ = session.submit(req.target, intent);
                staged += 1;
            }
        }
        scheduler.flush(session, Some(scope));
        Ok(staged)
    }

    /// Sans-IO Vortex footer opener through `IoCx` / `IoScheduler`:
    ///
    /// 1. Issues a single `Suffix` read (`64 KiB` on NVMe or `1 MiB` on cloud object storage,
    ///    or `Range` when `known_file_size` is provided) through `IoScheduler` (`Priority::Pioneer`).
    /// 2. Drives `Footer::deserializer` (fetching at most one prefix extension if footer metadata
    ///    exceeds the initial tail read).
    /// 3. Pre-populates `VortexSharedState` with detached slices of every segment already covered
    ///    by the initial tail read so sub-1-MiB files and trailing columns resolve in **0 extra GETs**!
    pub async fn open_sans_io(
        &self,
        known_file_size: Option<u64>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Footer, Arc<Plan>)> {
        self.open_pruned_sans_io(known_file_size, &[], io).await
    }

    /// Sans-IO Vortex footer opener with file-level & per-zone `ZonedLayout` statistics pruning:
    ///
    /// - Evaluates `conjuncts` against `Footer::statistics()` (Tier 1, 0 I/O) and per-column
    ///   `ZonedLayout` zone maps (Tier 2, resolved from `preloaded` tail buffers in 0 extra GETs),
    ///   lowering **only** surviving row windows so pruned column chunks are never fetched or decoded!
    /// - When `conjuncts` is empty, wraps the root `Plan` in [`VortexFileZoneSource`] so 0-I/O
    ///   pushdown aggregates (`COUNT(*)`, `MIN`, `MAX`, `SUM`) resolve directly from footer stats!
    pub async fn open_pruned_sans_io(
        &self,
        known_file_size: Option<u64>,
        conjuncts: &[CompiledConjunct],
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Footer, Arc<Plan>)> {
        let (footer, preloaded) = open_footer_sans_io(
            self.object_id,
            known_file_size,
            self.initial_read_size,
            &self.session,
            io,
        )
        .await?;

        let full_rows = footer.layout().row_count();
        let zone_stats_cache = Arc::new(DecodedZoneStatsCache::new());
        #[expect(clippy::single_range_in_vec_init)]
        let surviving_windows = if conjuncts.is_empty() {
            vec![0..full_rows]
        } else {
            let (wins, _) = VortexZonePruner::prune_windows_cached(
                &footer,
                conjuncts,
                &preloaded,
                Some(&zone_stats_cache),
                self.object_id,
                &self.session,
                io,
            )
            .await?;
            wins
        };

        if surviving_windows.is_empty() {
            let empty_plan = Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
                dtype: footer.layout().dtype().clone(),
            })));
            return Ok((footer, empty_plan));
        }

        let shared_state = Arc::new(
            VortexSharedState::with_preloaded_segments(preloaded)
                .with_zone_stats_cache(zone_stats_cache),
        );
        let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableSegmentSource);
        let next_share_id = crate::query_plan::global_next_share_id();
        let base_cx = VortexLowerCx::new(
            &self.registry,
            segments,
            Arc::clone(footer.segment_map()),
            &self.session,
            self.object_id,
            next_share_id,
        )
        .with_target_morsel_rows(self.target_morsel_rows)
        .with_scan_query(self.scan_query.clone())
        .with_window_and_state(None, shared_state);

        if surviving_windows.len() == 1 && surviving_windows[0] == (0..full_rows) {
            let data_plan = self.registry.lower(footer.layout(), &base_cx)?;
            let plan = if conjuncts.is_empty() {
                Arc::new(Plan::Indexed {
                    data: data_plan,
                    evidence: Arc::new(VortexFileZoneSource::new(
                        full_rows,
                        footer.statistics().cloned().map(Arc::new),
                        footer.layout().dtype().clone(),
                    )),
                })
            } else {
                data_plan
            };
            return Ok((footer, plan));
        }

        // Partition surviving pruned windows (sub-splitting by `target_morsel_rows` on NVMe only
        // when total surviving rows exceed `65,536`, keeping selective pruned tails inline!).
        let raw_surv_rows: u64 = surviving_windows
            .iter()
            .map(|w| w.end.saturating_sub(w.start))
            .sum();
        let mut morsel_windows = Vec::new();
        for win in surviving_windows {
            if let Some(target) = self.target_morsel_rows
                && target > 0
                && raw_surv_rows > 65_536
            {
                let mut pos = win.start;
                while pos < win.end {
                    let next = (pos + target).min(win.end);
                    morsel_windows.push(pos..next);
                    pos = next;
                }
            } else {
                morsel_windows.push(win);
            }
        }

        let mut children = Vec::with_capacity(morsel_windows.len());
        let mut total_surv_rows = 0u64;
        for win in morsel_windows {
            total_surv_rows = total_surv_rows.saturating_add(win.end.saturating_sub(win.start));
            children.push(base_cx.with_row_window(Some(win)).lower(footer.layout())?);
        }
        let plan = if children.len() == 1
            && let Some(only) = children.pop()
        {
            only
        } else {
            Arc::new(Plan::Concat {
                row_count: total_surv_rows,
                dtype: footer.layout().dtype().clone(),
                children,
            })
        };
        Ok((footer, plan))
    }
}

/// Opens a Vortex file's [`Footer`] and extracts any tail-covered segments **100% sans-IO**
/// through `io`.
pub async fn open_footer_sans_io(
    object_id: ObjectId,
    known_file_size: Option<u64>,
    initial_read_size: Option<u32>,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<(Footer, rustc_hash::FxHashMap<u32, BufferHandle>)> {
    let local_default_tail =
        u32::try_from(usize::from(MAX_POSTSCRIPT_SIZE) + EOF_SIZE).unwrap_or(65_536);
    let default_tail = if let Some(explicit) = initial_read_size {
        explicit.max(u32::try_from(EOF_SIZE).unwrap_or(8))
    } else if known_file_size.is_none()
        && io
            .scheduler()
            .registration(object_id)
            .and_then(|spec| spec.coalesce)
            .is_some_and(|c| c.distance >= 512 * 1024)
    {
        OBJECT_STORE_INITIAL_READ_SIZE
    } else {
        local_default_tail
    };
    let initial_target = match known_file_size {
        Some(sz) => {
            let tail_len = u64::from(default_tail).min(sz);
            let tail_u32 = u32::try_from(tail_len).unwrap_or(default_tail);
            ReadTarget::new(object_id, ByteRead::range(sz - tail_len, tail_u32))
        }
        None => ReadTarget::new(object_id, ByteRead::suffix(default_tail)),
    };

    let tail_handle = fetch_single_target(io, initial_target).await?;
    let tail_host = tail_handle
        .as_host_opt()
        .cloned()
        .ok_or_else(|| vortex_err!("expected host buffer for Vortex footer read"))?;

    let file_size = known_file_size
        .or_else(|| io.scheduler().object_len(object_id))
        .ok_or_else(|| {
            vortex_err!("IoScheduler did not resolve Vortex object_len on Suffix read")
        })?;

    let mut deserializer = Footer::deserializer(tail_host, session.clone()).with_size(file_size);
    let footer = loop {
        match deserializer.deserialize()? {
            DeserializeStep::NeedMoreData { offset, len } => {
                let len_u32 = u32::try_from(len)
                    .map_err(|e| vortex_err!("footer prefix len overflow: {e}"))?;
                let more_target = ReadTarget::new(object_id, ByteRead::range(offset, len_u32));
                let more_handle = fetch_single_target(io, more_target).await?;
                let more_host = more_handle
                    .as_host_opt()
                    .cloned()
                    .ok_or_else(|| vortex_err!("expected host buffer for footer prefix"))?;
                deserializer.prefix_data(more_host);
            }
            DeserializeStep::NeedFileSize => {
                vortex_bail!("FooterDeserializer requested file_size after with_size")
            }
            DeserializeStep::Done(footer) => break footer,
        }
    };
    for (idx, spec) in footer.segment_map().iter().enumerate() {
        let end = spec
            .offset
            .checked_add(u64::from(spec.length))
            .ok_or_else(|| vortex_err!("SegmentId({idx}) range overflowed u64"))?;
        if end > file_size {
            vortex_bail!(
                "SegmentId({idx}) range {}..{end} exceeds Vortex file size {file_size}",
                spec.offset
            );
        }
    }

    let full_tail = deserializer.buffer();
    let tail_start = file_size.saturating_sub(full_tail.len() as u64);
    let preloaded = extract_covered_segments(tail_start, full_tail, footer.segment_map())?;
    Ok((footer, preloaded))
}

#[derive(Debug)]
struct EmptyVortexLeaf {
    dtype: DType,
}

impl LeafNode for EmptyVortexLeaf {
    fn row_count(&self) -> u64 {
        0
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<vortex_array::ArrayRef> {
        vortex_array::Canonical::try_empty(&self.dtype).map(vortex_array::IntoArray::into_array)
    }

    fn probe_sorted(
        &self,
        _keys: &KeySlice<'_>,
        _order: &SortOrder,
        _bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        None
    }
}

async fn fetch_single_target(io: &mut IoCx<'_>, target: ReadTarget) -> VortexResult<BufferHandle> {
    let mut b = ReadBatchBuilder::with_capacity(1);
    b.add_fetch(target);
    let batch = io.session_mut().submit_batch(b, Priority::Pioneer);
    let scheduler = Arc::clone(io.scheduler());
    scheduler.flush(io.session_mut(), None);
    std::future::poll_fn(|cx| {
        loop {
            match batch.poll() {
                ReadBatchStep::Ready(Ok(mut bufs)) => {
                    if let Some(h) = bufs.pop() {
                        return std::task::Poll::Ready(Ok(h));
                    }
                    return std::task::Poll::Ready(Err(vortex_err!("empty ReadBatch result")));
                }
                ReadBatchStep::Ready(Err(err)) => {
                    return std::task::Poll::Ready(Err(vortex_err!("{err}")));
                }
                ReadBatchStep::Blocked(waiter) => {
                    if waiter.register(cx.waker().clone()) {
                        continue;
                    }
                    return std::task::Poll::Pending;
                }
            }
        }
    })
    .await
}

fn extract_covered_segments(
    tail_start: u64,
    tail_buf: &ByteBuffer,
    segment_map: &[SegmentSpec],
) -> VortexResult<rustc_hash::FxHashMap<u32, BufferHandle>> {
    let mut out = rustc_hash::FxHashMap::default();
    if tail_buf.is_empty() {
        return Ok(out);
    }
    let tail_end = tail_start.saturating_add(tail_buf.len() as u64);
    for (idx, spec) in segment_map.iter().enumerate() {
        if spec.offset < tail_start {
            continue;
        }
        let seg_end = spec.offset.saturating_add(u64::from(spec.length));
        if seg_end > tail_end {
            continue;
        }
        let Ok(seg_id) = u32::try_from(idx) else {
            continue;
        };
        let s = usize::try_from(spec.offset - tail_start)
            .map_err(|e| vortex_err!("segment start overflow: {e}"))?;
        let e = s
            .checked_add(usize::try_from(spec.length).unwrap_or(usize::MAX))
            .filter(|&end| end <= tail_buf.len())
            .ok_or_else(|| vortex_err!("covered segment slice out of bounds"))?;
        let sliced =
            scandal::budget::DetachPolicy::slice_host(tail_buf, s..e, spec.alignment, true);
        out.insert(seg_id, BufferHandle::new_host(sliced));
    }
    Ok(out)
}

fn root_plan_dtype(plan: &Plan) -> Option<&DType> {
    match plan {
        Plan::Leaf(leaf) => Some(leaf.dtype()),
        Plan::Struct { fields, .. } => Some(fields.dtype()),
        Plan::Nested(nested) => Some(nested.dtype()),
        Plan::Lazy(lazy) => Some(lazy.dtype()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => root_plan_dtype(data),
        Plan::Concat { dtype, .. } | Plan::List { dtype, .. } => Some(dtype),
        Plan::Sequence(seq) => Some(seq.dtype()),
        Plan::Dict { values, .. } => root_plan_dtype(values),
    }
}

fn collect_plan_targets(
    plan: &Plan,
    masks: &[scandal::plan::FieldMask],
    reqs: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let all = RowSet::from_range(0..leaf.row_count());
            leaf.reads(&all, reqs);
        }
        Plan::Struct { fields, .. } => {
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in fields.fields(masks)? {
                let sub_masks = if let Some(sf) = sf_opt
                    && let Some(fname) = sf.field_name(idx)
                {
                    let step_field = scandal::plan::Field::Name(fname.clone());
                    scandal::plan::FieldMaskOps::step(masks, &step_field)
                } else {
                    vec![scandal::plan::FieldMask::All]
                };
                collect_plan_targets(&child, &sub_masks, reqs)?;
            }
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_plan_targets(data, masks, reqs)?;
        }
        Plan::Sequence(seq) => {
            for i in 0..seq.len() {
                let child = seq.materialize(i, None)?;
                collect_plan_targets(&child, masks, reqs)?;
            }
        }
        Plan::Concat { children, .. } => {
            for child in children {
                collect_plan_targets(child, masks, reqs)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            let all_masks = [scandal::plan::FieldMask::All];
            collect_plan_targets(codes, &all_masks, reqs)?;
            collect_plan_targets(values, &all_masks, reqs)?;
        }
        Plan::List {
            offsets,
            elements,
            validity,
            ..
        } => {
            let all_masks = [scandal::plan::FieldMask::All];
            collect_plan_targets(offsets, &all_masks, reqs)?;
            collect_plan_targets(elements, &all_masks, reqs)?;
            if let Some(val_plan) = validity {
                collect_plan_targets(val_plan, &all_masks, reqs)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) struct UnreachableSegmentSource;

impl SegmentSource for UnreachableSegmentSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let raw = *id;
        Box::pin(async move {
            vortex_bail!("SegmentSource::request({raw}) called directly instead of IoScheduler")
        })
    }
}

/// In-memory `IoScheduler` test pump helper for unit tests.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct ObjectStoreIoPump;

#[cfg(test)]
impl ObjectStoreIoPump {
    /// Synchronously satisfies all queued `PhysicalRead`s in `scheduler` from an in-memory `ByteBuffer`.
    pub(crate) fn pump_in_memory(scheduler: &IoScheduler, file_bytes: &ByteBuffer) -> usize {
        let mut reads = Vec::new();
        scheduler.take_reads(usize::MAX, &mut reads);
        let count = reads.len();
        let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);
        for read in reads {
            let res = slice_in_memory_read(file_bytes, total_len, &read.read);
            scheduler.complete(read.id, res);
        }
        count
    }
}

#[cfg(test)]
fn slice_in_memory_read(
    file_bytes: &ByteBuffer,
    total_len: u64,
    read: &scandal::io::ByteRead,
) -> Result<ReadResult, Arc<VortexError>> {
    let (start, end, align) = match *read {
        scandal::io::ByteRead::Range {
            offset,
            len,
            alignment,
        } => (offset, offset.saturating_add(u64::from(len)), alignment),
        scandal::io::ByteRead::Suffix { len } => {
            let actual = u64::from(len).min(total_len);
            (total_len - actual, total_len, read.alignment())
        }
    };
    let s = usize::try_from(start).map_err(|e| Arc::new(vortex_err!("{e}")))?;
    let e = usize::try_from(end).map_err(|e| Arc::new(vortex_err!("{e}")))?;
    if e > file_bytes.len() || s > e {
        return Err(Arc::new(vortex_err!(
            "out-of-bounds Vortex read {s}..{e} (len={})",
            file_bytes.len()
        )));
    }
    let sliced = file_bytes.slice(s..e).aligned(align);
    Ok(ReadResult::new(
        BufferHandle::new_host(sliced),
        Some(total_len),
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::ArrayContext;
    use vortex_array::aggregate_fn::session::AggregateFnSession;
    use vortex_array::arrays::list::ListArrayExt;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{List, ListArray, PrimitiveArray, StructArray, VarBinViewArray};
    use vortex_array::dtype::session::DTypeSession;
    use vortex_array::dtype::{DType, FieldPath, Nullability, PType};
    use vortex_array::memory::MemorySession;
    use vortex_array::optimizer::kernels::KernelSession;
    use vortex_array::scalar_fn::session::ScalarFnSession;
    use vortex_array::session::ArraySession;
    use vortex_array::validity::Validity;
    use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
    use vortex_buffer::{ByteBuffer, ByteBufferMut, buffer};
    use vortex_error::VortexResult;
    use vortex_expr::stats::StatsSession;
    use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
    use vortex_io::runtime::single::block_on as vx_block_on;
    use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
    use vortex_layout::layouts::chunked::ChunkedLayout;
    use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
    use vortex_layout::layouts::dict::writer::{DictLayoutOptions, DictStrategy};
    use vortex_layout::layouts::flat::FlatLayout;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex_layout::layouts::list::ListLayout;
    use vortex_layout::layouts::list::writer::ListLayoutStrategy;
    use vortex_layout::layouts::struct_::StructLayout;
    use vortex_layout::segments::SegmentId;
    use vortex_layout::session::LayoutSession;
    use vortex_layout::{LayoutId, LayoutRef, LayoutStrategy, layout_children};
    use vortex_session::VortexSession;
    use vortex_session::registry::ReadContext;

    use scandal::compile::Blueprint;
    use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
    use scandal::plan::{ColMask, Field, FieldId, FieldMask, Plan};
    use scandal::scan::{OrderMode, Progress, Scan};

    use super::{
        DecodedSegmentCache, ObjectStoreIoPump, UnreachableSegmentSource, VortexLayoutLowerer,
        VortexLowerCx, VortexLowererRegistry, VortexPlanBuilder, VortexQueryPlan,
        VortexSharedState, natural_chunk_boundaries, natural_chunk_boundaries_with_masks,
    };

    #[derive(Debug)]
    struct CustomTestLowerer;

    impl VortexLayoutLowerer for CustomTestLowerer {
        fn id(&self) -> LayoutId {
            LayoutId::new("custom.test_layout")
        }

        fn lower(&self, _layout: &LayoutRef, _cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
            vortex_error::vortex_bail!("custom test lowerer invoked")
        }
    }

    fn make_vortex_session() -> VortexSession {
        let session = VortexSession::empty()
            .with::<DTypeSession>()
            .with::<ArraySession>()
            .with::<KernelSession>()
            .with::<LayoutSession>()
            .with::<ScalarFnSession>()
            .with::<StatsSession>()
            .with::<AggregateFnSession>()
            .with::<MemorySession>()
            .with::<RuntimeSession>();
        vortex_expr::initialize(&session);
        vortex_functions::initialize(&session);
        vortex_layout::initialize(&session);
        vortex_scan::initialize(&session);
        vortex_file::register_default_encodings(&session);
        session
    }

    fn drive_scan_in_memory(
        plan: Arc<Plan>,
        proj: ColMask,
        scheduler: Arc<IoScheduler>,
        file_bytes: &ByteBuffer,
    ) -> VortexResult<Vec<ArrayRef>> {
        let bp = Arc::new(Blueprint::compile(plan.dtype(), None, proj)?);
        let scan =
            Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::RowOrdered);
        let mut worker = scan.worker();
        let mut batches = Vec::new();
        for _ in 0..4096_u64 {
            match worker.step()? {
                Progress::Batch(arr) => batches.push(arr),
                Progress::Yield => {}
                Progress::Blocked(_) => {
                    let pumped = ObjectStoreIoPump::pump_in_memory(&scheduler, file_bytes);
                    if pumped == 0 {
                        vortex_error::vortex_bail!("worker blocked with 0 queued PhysicalReads");
                    }
                }
                Progress::Done => return Ok(batches),
            }
        }
        vortex_error::vortex_bail!("Scan did not finish within 4096 steps")
    }

    #[test]
    fn registry_has_builtins_and_accepts_custom_lowerer() {
        let mut reg = VortexLowererRegistry::with_builtins();
        assert!(reg.get(&crate::layout_ids::flat()).is_some());
        assert!(reg.get(&crate::layout_ids::struct_()).is_some());
        assert!(reg.get(&crate::layout_ids::chunked()).is_some());
        assert!(reg.get(&crate::layout_ids::dict()).is_some());
        assert!(reg.get(&crate::layout_ids::list()).is_some());
        assert!(reg.get(&crate::layout_ids::listview()).is_some());
        assert!(reg.get(&crate::layout_ids::zoned()).is_some());
        assert!(reg.get(&crate::layout_ids::stats()).is_some());
        assert!(reg.get(&crate::layout_ids::indexed()).is_some());

        reg.register(Arc::new(CustomTestLowerer));
        assert!(reg.get(&LayoutId::new("custom.test_layout")).is_some());
    }

    #[test]
    fn e2e_scan_real_vortex_file_with_lazy_projection() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let a = PrimitiveArray::new(buffer![1i32, 2, 3, 4], Validity::NonNullable).into_array();
            let b =
                PrimitiveArray::new(buffer![10i64, 20, 30, 40], Validity::NonNullable).into_array();
            let c = PrimitiveArray::new(buffer![100u32, 200, 300, 400], Validity::NonNullable)
                .into_array();
            let struct_arr =
                StructArray::from_fields(&[("a", a), ("b", b), ("c", c)])?.into_array();

            let mut out = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(Arc::new(FlatLayoutStrategy::default()))
                .write(&mut out, struct_arr.to_array_stream())
                .await?;
            let file_bytes = out.freeze();

            let vxf = session.open_options().open_buffer(file_bytes.clone())?;
            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::nvme(
                "vx-proj-e2e",
                Some(file_bytes.len() as u64),
            ));

            let layout = Arc::clone(vxf.footer().layout());
            let segment_map = Arc::clone(vxf.footer().segment_map());
            let segments = vxf.segment_source();

            // Write with default TableStrategy too to test StructLayout + ZonedLayout + FlatLayout!
            let mut tbl_out = ByteBufferMut::empty();
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(2)
                .with_data_block_target_bytes(None)
                .build();
            let a2 =
                PrimitiveArray::new(buffer![1i32, 2, 3, 4], Validity::NonNullable).into_array();
            let b2 =
                PrimitiveArray::new(buffer![10i64, 20, 30, 40], Validity::NonNullable).into_array();
            let c2 = PrimitiveArray::new(buffer![100u32, 200, 300, 400], Validity::NonNullable)
                .into_array();
            let struct_arr2 =
                StructArray::from_fields(&[("a", a2), ("b", b2), ("c", c2)])?.into_array();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut tbl_out, struct_arr2.to_array_stream())
                .await?;
            let tbl_bytes = tbl_out.freeze();
            let tbl_vxf = session.open_options().open_buffer(tbl_bytes.clone())?;
            let tbl_obj = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-table-e2e"),
                16,
                Some(CoalesceConfig::nvme()),
                Some(tbl_bytes.len() as u64),
            ));

            let _flat_plan = VortexPlanBuilder::new(session.clone(), obj_id).build(
                &layout,
                segments,
                segment_map,
            )?;

            let tbl_plan = VortexPlanBuilder::new(session.clone(), tbl_obj).build(
                tbl_vxf.footer().layout(),
                tbl_vxf.segment_source(),
                Arc::clone(tbl_vxf.footer().segment_map()),
            )?;
            assert_eq!(tbl_plan.row_count(), 4);

            // Project ONLY columns 0 ("a") and 2 ("c"), skipping column 1 ("b")!
            let proj = ColMask::from_indices(vec![FieldId(0), FieldId(2)]);
            let batches = drive_scan_in_memory(tbl_plan, proj, Arc::clone(&scheduler), &tbl_bytes)?;
            assert_eq!(batches.len(), 1);
            let mut exec_ctx = session.create_execution_ctx();
            let st = batches[0].clone().execute::<StructArray>(&mut exec_ctx)?;
            assert_eq!(st.len(), 4);
            assert_eq!(st.struct_fields().nfields(), 2);
            let col_a = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            let col_c = st
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            assert_eq!(col_a.as_slice::<i32>(), &[1, 2, 3, 4]);
            assert_eq!(col_c.as_slice::<u32>(), &[100, 200, 300, 400]);

            Ok(())
        })
    }

    #[test]
    fn e2e_scan_vortex_dict_and_list_layouts() -> VortexResult<()> {
        #[derive(Clone, Debug)]
        struct DictProbeCompressor;
        impl vortex_layout::layouts::compressed::CompressorPlugin for DictProbeCompressor {
            fn compress_chunk(
                &self,
                chunk: &ArrayRef,
                ctx: &mut vortex_array::ExecutionCtx,
            ) -> VortexResult<ArrayRef> {
                let encoded =
                    vortex_array::builders::dict::dict_encode_by_frequency_with_constraints(
                        chunk,
                        &vortex_array::builders::dict::DictConstraints {
                            max_bytes: 2 * 1024 * 1024,
                            max_len: 1024,
                        },
                        ctx,
                    )?;
                Ok(encoded.map_or_else(|| chunk.clone(), IntoArray::into_array))
            }
        }
        #[derive(Clone, Debug)]
        struct NoopCompressor;
        impl vortex_layout::layouts::compressed::CompressorPlugin for NoopCompressor {
            fn compress_chunk(
                &self,
                chunk: &ArrayRef,
                _ctx: &mut vortex_array::ExecutionCtx,
            ) -> VortexResult<ArrayRef> {
                Ok(chunk.clone())
            }
        }

        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);

            // 1. Real DictLayout file (`vortex.dict` with slot 0 = values, slot 1 = codes)
            let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
            let dict_strat = Arc::new(DictStrategy::new(
                ChunkedLayoutStrategy::new(Arc::clone(&flat)),
                Arc::clone(&flat),
                ChunkedLayoutStrategy::new(Arc::clone(&flat)),
                DictLayoutOptions::default(),
                Arc::new(DictProbeCompressor),
            ));
            let s_arr = VarBinViewArray::from_iter_str([
                "alpha", "beta", "alpha", "gamma", "beta", "alpha", "alpha", "beta",
            ])
            .into_array();
            let dict_struct = StructArray::from_fields(&[("tag", s_arr)])?.into_array();
            let mut dict_buf = ByteBufferMut::empty();
            let strat = WriteStrategyBuilder::from_session(&session)
                .with_compressor(NoopCompressor)
                .with_field_writer(FieldPath::from_name("tag"), dict_strat)
                .with_row_block_size(8)
                .with_data_block_target_bytes(None)
                .build();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strat)
                .write(&mut dict_buf, dict_struct.to_array_stream())
                .await?;
            let dict_bytes = dict_buf.freeze();
            let dict_vxf = session.open_options().open_buffer(dict_bytes.clone())?;

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let dict_obj = scheduler.register(ObjectSpec::nvme(
                "vx-dict-e2e",
                Some(dict_bytes.len() as u64),
            ));
            let dict_plan = VortexPlanBuilder::new(session.clone(), dict_obj).build(
                dict_vxf.footer().layout(),
                dict_vxf.segment_source(),
                Arc::clone(dict_vxf.footer().segment_map()),
            )?;
            let dict_batches = drive_scan_in_memory(
                dict_plan,
                ColMask::from_indices(vec![FieldId(0)]),
                Arc::clone(&scheduler),
                &dict_bytes,
            )?;
            let mut exec_ctx = session.create_execution_ctx();
            let decoded_dict = dict_batches[0]
                .clone()
                .execute::<StructArray>(&mut exec_ctx)?;
            let tag_col = decoded_dict
                .unmasked_field(0)
                .clone()
                .execute::<VarBinViewArray>(&mut exec_ctx)?;
            assert_eq!(tag_col.len(), 8);
            assert_eq!(
                dict_vxf.footer().layout().slot(1)?.map(|l| l.encoding_id()),
                Some(crate::layout_ids::dict()),
                "expected DictStrategy to produce vortex.dict layout"
            );

            // 2. Real ListLayout file (`vortex.list` with elements, offsets, validity)
            let elems = PrimitiveArray::new(buffer![10i32, 20, 30, 40, 50], Validity::NonNullable)
                .into_array();
            let offsets =
                PrimitiveArray::new(buffer![0u32, 2, 2, 5], Validity::NonNullable).into_array();
            let list_arr =
                ListArray::try_new(elems, offsets, Validity::NonNullable, &mut exec_ctx)?
                    .into_array();
            let list_struct = StructArray::from_fields(&[("vals", list_arr)])?.into_array();

            let list_strat = Arc::new(ListLayoutStrategy::default());
            let tbl_list_strat = WriteStrategyBuilder::from_session(&session)
                .with_compressor(NoopCompressor)
                .with_field_writer(FieldPath::from_name("vals"), list_strat)
                .with_row_block_size(8)
                .with_data_block_target_bytes(None)
                .build();
            let mut list_buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(tbl_list_strat)
                .write(&mut list_buf, list_struct.to_array_stream())
                .await?;
            let list_bytes = list_buf.freeze();
            let list_vxf = session.open_options().open_buffer(list_bytes.clone())?;

            let list_obj = scheduler.register(ObjectSpec::nvme(
                "vx-list-e2e",
                Some(list_bytes.len() as u64),
            ));
            let list_plan = VortexPlanBuilder::new(session.clone(), list_obj).build(
                list_vxf.footer().layout(),
                list_vxf.segment_source(),
                Arc::clone(list_vxf.footer().segment_map()),
            )?;
            let list_batches = drive_scan_in_memory(
                list_plan,
                ColMask::from_indices(vec![FieldId(0)]),
                Arc::clone(&scheduler),
                &list_bytes,
            )?;
            let decoded_list_st = list_batches[0]
                .clone()
                .execute::<StructArray>(&mut exec_ctx)?;
            let vals_col = decoded_list_st.unmasked_field(0);
            let list_view = vals_col
                .as_opt::<List>()
                .ok_or_else(|| vortex_error::vortex_err!("expected ListArray"))?;
            assert_eq!(list_view.len(), 3);
            let first = list_view
                .list_elements_at(0, &mut exec_ctx)?
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            let third = list_view
                .list_elements_at(2, &mut exec_ctx)?
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            assert_eq!(first.as_slice::<i32>(), &[10, 20]);
            assert_eq!(third.as_slice::<i32>(), &[30, 40, 50]);

            Ok(())
        })
    }

    #[test]
    fn open_sans_io_preloads_tail_and_announces_coalesced_reads() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let col_a = PrimitiveArray::from_iter(0..2048_i64).into_array();
            let col_b = PrimitiveArray::from_iter((0..2048_i64).map(|x| x * 3)).into_array();
            let st = StructArray::from_fields(&[("a", col_a), ("b", col_b)])?.into_array();

            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .write(&mut buf, st.to_array_stream())
                .await?;
            let file_bytes = buf.freeze();

            // Small sub-1-MiB cloud object: `Suffix(1 MiB)` covers the entire file in 1 GET,
            // and `Scan` executes in 0 additional physical reads!
            let scheduler = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
            let obj_id =
                scheduler.register(ObjectSpec::object_storage("s3://bucket/small.vx", None));
            let builder =
                VortexPlanBuilder::new(session.clone(), obj_id).with_target_morsel_rows(None);

            let open_scope = scheduler.scope();
            let mut open_sess = scheduler.session(&open_scope);
            let mut open_gets = 0usize;
            let plan = {
                let mut open_fut = Box::pin(async {
                    let mut io_cx = scandal::plan::IoCx::new(
                        &scheduler,
                        &mut open_sess,
                        Some(&open_scope),
                    );
                    builder.open_sans_io(None, &mut io_cx).await
                });
                loop {
                    let poll_res = std::future::poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                        std::task::Poll::Ready(r) => std::task::Poll::Ready(Some(r)),
                        std::task::Poll::Pending => std::task::Poll::Ready(None),
                    })
                    .await;
                    if let Some(res) = poll_res {
                        break res?.1;
                    }
                    open_gets += ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
            };
            assert_eq!(
                open_gets, 1,
                "sub-1-MiB cloud file must open in 1 Suffix GET"
            );

            let proj = ColMask::from_indices(vec![FieldId(0), FieldId(1)]);
            let scan_scope = scheduler.scope();
            let mut scan_sess = scheduler.session(&scan_scope);
            let announced = VortexPlanBuilder::announce_plan_reads(
                &plan,
                &proj,
                &scheduler,
                &mut scan_sess,
                &scan_scope,
            )?;
            assert_eq!(
                announced, 0,
                "all segments were already covered by tail Suffix GET"
            );

            let bp = Arc::new(Blueprint::compile(plan.dtype(), None, proj)?);
            let scan =
                Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::Unordered);
            let mut worker = scan.worker();
            let mut scan_gets = 0usize;
            let mut rows = 0usize;
            loop {
                match worker.step()? {
                    Progress::Batch(arr) => rows += arr.len(),
                    Progress::Yield => {}
                    Progress::Blocked(_) => {
                        scan_gets += ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                    }
                    Progress::Done => break,
                }
            }
            assert_eq!(rows, 2048);
            assert_eq!(
                scan_gets, 0,
                "tail-preloaded scan must issue 0 additional GETs"
            );
            drop(scan_scope);
            Ok(())
        })
    }

    #[test]
    fn vortex_zero_io_aggregates_and_zoned_pruning() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let n = 32_768_i32;
            let shipdate = PrimitiveArray::from_iter((0..n).map(|i| 8_000 + i)).into_array();
            let discount =
                PrimitiveArray::from_iter((0..n).map(|i| f64::from(i % 10) * 0.01)).into_array();
            let st =
                StructArray::from_fields(&[("l_shipdate", shipdate), ("l_discount", discount)])?
                    .into_array();

            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .write(&mut buf, st.to_array_stream())
                .await?;
            let file_bytes = buf.freeze();

            // 1. 0-I/O Pushdown Aggregates (`COUNT(*)`, `MIN(l_shipdate)`, `MAX(l_shipdate)`):
            // force tiny 4 KiB initial tail so data segments are NOT preloaded, proving 0 data GETs!
            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id =
                scheduler.register(ObjectSpec::nvme("vx-agg", Some(file_bytes.len() as u64)));
            let builder =
                VortexPlanBuilder::new(session.clone(), obj_id).with_initial_read_size(4096);
            let open_scope = scheduler.scope();
            let mut open_sess = scheduler.session(&open_scope);
            let plan = {
                let mut fut = Box::pin(async {
                    let mut io_cx = scandal::plan::IoCx::new(
                        &scheduler,
                        &mut open_sess,
                        Some(&open_scope),
                    );
                    builder
                        .open_sans_io(Some(file_bytes.len() as u64), &mut io_cx)
                        .await
                });
                loop {
                    let poll_res = std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
                        std::task::Poll::Ready(r) => std::task::Poll::Ready(Some(r)),
                        std::task::Poll::Pending => std::task::Poll::Ready(None),
                    })
                    .await;
                    if let Some(res) = poll_res {
                        break res?.1;
                    }
                    let _ = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
            };

            let root_dt = plan.dtype().clone();
            let aggs = vec![
                scandal::plan::AggRequest::row_count(),
                scandal::plan::AggRequest::top_field(
                    &root_dt,
                    FieldId(0),
                    vortex_array::aggregate_fn::AggregateFnVTableExt::bind(
                        &vortex_array::aggregate_fn::fns::min::Min,
                        scandal::plan::NumericalAggregateOpts::default(),
                    ),
                )?,
                scandal::plan::AggRequest::top_field(
                    &root_dt,
                    FieldId(0),
                    vortex_array::aggregate_fn::AggregateFnVTableExt::bind(
                        &vortex_array::aggregate_fn::fns::max::Max,
                        scandal::plan::NumericalAggregateOpts::default(),
                    ),
                )?,
            ];
            let bp = Arc::new(Blueprint::compile_aggregates(None, aggs));
            let scan =
                Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::Unordered);
            let mut worker = scan.worker();
            let mut data_gets = 0usize;
            loop {
                match worker.step()? {
                    Progress::Batch(_) | Progress::Yield => {}
                    Progress::Blocked(_) => {
                        data_gets += ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                    }
                    Progress::Done => break,
                }
            }
            assert_eq!(
                data_gets, 0,
                "0-I/O aggregate pushdown must issue 0 data GETs!"
            );
            let scalars = worker.finish_aggregates()?;
            assert_eq!(scalars[0], vortex_array::scalar::Scalar::from(32_768_u64));
            assert_eq!(
                scalars[1],
                vortex_array::scalar::Scalar::from(Some(8_000_i32))
            );
            assert_eq!(
                scalars[2],
                vortex_array::scalar::Scalar::from(Some(40_767_i32))
            );

            // 2. Per-zone `ZonedLayout` pruning (`l_shipdate >= 35_000 AND l_discount < 0.03`):
            // prunes the first 3 of 4 8,192-row zones (`0..24_576`) before lowering!
            let pred = scandal::plan::bound::and(
                scandal::plan::bound::gt_eq(
                    scandal::plan::bound::col("l_shipdate", root_dt.clone()),
                    scandal::plan::bound::lit(35_000_i32),
                ),
                scandal::plan::bound::compare_with_mode(
                    scandal::plan::CompareOperator::Lt,
                    scandal::plan::ScalarCompareMode::new(
                        scandal::plan::FloatOrder::Ieee754,
                    ),
                    scandal::plan::bound::col("l_discount", root_dt.clone()),
                    scandal::plan::bound::lit(0.03_f64),
                ),
            );
            let bp_flt = Arc::new(Blueprint::compile(
                &root_dt,
                Some(pred),
                ColMask::from_indices(vec![FieldId(0), FieldId(1)]),
            )?);
            let pruned_plan = {
                let mut fut = Box::pin(async {
                    let mut io_cx = scandal::plan::IoCx::new(
                        &scheduler,
                        &mut open_sess,
                        Some(&open_scope),
                    );
                    builder
                        .open_pruned_sans_io(
                            Some(file_bytes.len() as u64),
                            &bp_flt.conjuncts,
                            &mut io_cx,
                        )
                        .await
                });
                loop {
                    let poll_res = std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
                        std::task::Poll::Ready(r) => std::task::Poll::Ready(Some(r)),
                        std::task::Poll::Pending => std::task::Poll::Ready(None),
                    })
                    .await;
                    if let Some(res) = poll_res {
                        break res?.1;
                    }
                    let _ = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
            };
            assert!(
                pruned_plan.row_count() <= 8_192,
                "expected 3 of 4 zones pruned, got row_count={}",
                pruned_plan.row_count()
            );
            let scan_flt = Scan::open_with_scheduler(
                pruned_plan,
                bp_flt,
                Arc::clone(&scheduler),
                OrderMode::Unordered,
            );
            let mut w_flt = scan_flt.worker();
            let mut surv_rows = 0usize;
            loop {
                match w_flt.step()? {
                    Progress::Batch(arr) => surv_rows += arr.len(),
                    Progress::Yield => {}
                    Progress::Blocked(_) => {
                        let _ = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                    }
                    Progress::Done => break,
                }
            }
            let expected = (0..n)
                .filter(|&i| (8_000 + i) >= 35_000 && (f64::from(i % 10) * 0.01) < 0.03)
                .count();
            assert_eq!(surv_rows, expected);
            Ok(())
        })
    }

    /// Slice 2 E2E Proof #1: Deep nested `StructLayout` leaf pruning via `&[FieldMask]`!
    ///
    /// Schema: `Struct { user: Struct { address: Struct { zip: i32, street: Utf8, city: Utf8 }, bio: Utf8 }, payload: i64 }`.
    /// Projects `[FieldMask::Exact(FieldPath(["user", "address", "zip"]))]` with `coalesce: None`,
    /// asserting **0 physical I/O reads** overlap `street`, `city`, `bio`, or `payload` data segments,
    /// and verifying exact pruned nested `StructArray` `{ user: { address: { zip } } }` output!
    #[test]
    fn nested_field_mask_prunes_unreferenced_vortex_struct_leaves_with_zero_io() -> VortexResult<()>
    {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let n = 512_i32;

            let zip = PrimitiveArray::from_iter((0..n).map(|i| 90_000 + (i * 7))).into_array();
            let street = VarBinViewArray::from_iter_str(
                (0..n).map(|i| format!("street_padding_block_{i:064}")),
            )
            .into_array();
            let city = VarBinViewArray::from_iter_str(
                (0..n).map(|i| format!("city_padding_block_{i:064}")),
            )
            .into_array();
            let address =
                StructArray::from_fields(&[("zip", zip), ("street", street), ("city", city)])?
                    .into_array();
            let bio = VarBinViewArray::from_iter_str(
                (0..n).map(|i| format!("biography_heavy_column_{i:064}")),
            )
            .into_array();
            let user =
                StructArray::from_fields(&[("address", address), ("bio", bio)])?.into_array();
            let payload =
                PrimitiveArray::from_iter((0..i64::from(n)).map(|i| i * 1_000_000)).into_array();
            let root =
                StructArray::from_fields(&[("user", user), ("payload", payload)])?.into_array();

            let mut out = ByteBufferMut::empty();
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(256)
                .with_data_block_target_bytes(None)
                .build();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut out, root.to_array_stream())
                .await?;
            let file_bytes = out.freeze();

            let vxf = session.open_options().open_buffer(file_bytes.clone())?;
            let layout = Arc::clone(vxf.footer().layout());
            let segment_map = Arc::clone(vxf.footer().segment_map());
            let segments = vxf.segment_source();

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            // Register with `coalesce: None` so every scheduled `PhysicalRead` reflects exact leaf segment ranges!
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-nested-field-mask"),
                16,
                None,
                Some(file_bytes.len() as u64),
            ));

            let full_plan = VortexPlanBuilder::new(session.clone(), obj_id).build(
                &layout,
                Arc::clone(&segments),
                Arc::clone(&segment_map),
            )?;

            let collect_path_ranges = |path: FieldPath| -> VortexResult<Vec<std::ops::Range<u64>>> {
                let mut reqs = Vec::new();
                super::collect_plan_targets(
                    &full_plan,
                    &[scandal::plan::FieldMask::Exact(path)],
                    &mut reqs,
                )?;
                Ok(reqs
                    .into_iter()
                    .filter_map(|r| match r.target.read {
                        scandal::io::ByteRead::Range { offset, len, .. } => {
                            Some(offset..offset + u64::from(len))
                        }
                        scandal::io::ByteRead::Suffix { .. } => None,
                    })
                    .collect())
            };

            let zip_path = FieldPath::from_name("user").push("address").push("zip");
            let zip_ranges = collect_path_ranges(zip_path.clone())?;
            assert!(!zip_ranges.is_empty());

            let mut forbidden_ranges = Vec::new();
            for forb_path in [
                FieldPath::from_name("user").push("address").push("street"),
                FieldPath::from_name("user").push("address").push("city"),
                FieldPath::from_name("user").push("bio"),
                FieldPath::from_name("payload"),
            ] {
                let r = collect_path_ranges(forb_path.clone())?;
                assert!(
                    !r.is_empty(),
                    "expected non-empty segment ranges for {forb_path:?}"
                );
                forbidden_ranges.extend(r);
            }

            let plan = VortexPlanBuilder::new(session.clone(), obj_id).build(
                &layout,
                segments,
                segment_map,
            )?;

            let masks = vec![scandal::plan::FieldMask::Exact(zip_path.clone())];
            let bp = Arc::new(Blueprint::compile_masks(plan.dtype(), None, &masks)?);
            assert_eq!(
                bp.slot_for_path(&zip_path),
                Some(scandal::plan::SlotId(0))
            );

            let scan =
                Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::RowOrdered);
            let mut worker = scan.worker();
            let mut read_ranges = Vec::new();
            let mut batches = Vec::new();

            for _ in 0..1024_u64 {
                match worker.step()? {
                    Progress::Batch(arr) => batches.push(arr),
                    Progress::Yield => {}
                    Progress::Blocked(_) => {
                        let mut reads = Vec::new();
                        scheduler.take_reads(64, &mut reads);
                        for rd in reads {
                            if let scandal::io::ByteRead::Range { offset, len, .. } = rd.read
                            {
                                read_ranges.push(offset..offset + u64::from(len));
                            }
                            let res = super::slice_in_memory_read(
                                &file_bytes,
                                file_bytes.len() as u64,
                                &rd.read,
                            );
                            scheduler.complete(rd.id, res);
                        }
                    }
                    Progress::Done => break,
                }
            }

            assert!(
                !read_ranges.is_empty(),
                "expected physical segment read for user.address.zip"
            );
            for rd in &read_ranges {
                for forb in &forbidden_ranges {
                    let overlaps = rd.start < forb.end && forb.start < rd.end;
                    assert!(
                        !overlaps,
                        "Projected user.address.zip MUST issue 0 I/O reads on unreferenced sibling leaves! read={rd:?} overlapped forbidden={forb:?}"
                    );
                }
            }

            // Verify output schema & values: `Struct { user: Struct { address: Struct { zip: i32 } } }`!
            let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
            assert_eq!(total_rows, usize::try_from(n).unwrap_or(0));

            let mut actual_zips = Vec::with_capacity(total_rows);
            let mut exec_ctx = session.create_execution_ctx();
            for batch in &batches {
                let root_sf = batch
                    .dtype()
                    .as_struct_fields_opt()
                    .ok_or_else(|| vortex_error::vortex_err!("expected root Struct"))?;
                assert_eq!(root_sf.nfields(), 1);
                assert_eq!(root_sf.field_name(0).map(AsRef::as_ref), Some("user"));

                let root_st = batch
                    .as_opt::<vortex_array::arrays::Struct>()
                    .ok_or_else(|| vortex_error::vortex_err!("expected StructArray"))?;
                let user_arr = root_st.unmasked_field(0);
                let user_sf = user_arr
                    .dtype()
                    .as_struct_fields_opt()
                    .ok_or_else(|| vortex_error::vortex_err!("expected user Struct"))?;
                assert_eq!(user_sf.nfields(), 1);
                assert_eq!(user_sf.field_name(0).map(AsRef::as_ref), Some("address"));

                let user_st = user_arr
                    .as_opt::<vortex_array::arrays::Struct>()
                    .ok_or_else(|| vortex_error::vortex_err!("expected user StructArray"))?;
                let addr_arr = user_st.unmasked_field(0);
                let addr_sf = addr_arr
                    .dtype()
                    .as_struct_fields_opt()
                    .ok_or_else(|| vortex_error::vortex_err!("expected address Struct"))?;
                assert_eq!(addr_sf.nfields(), 1);
                assert_eq!(addr_sf.field_name(0).map(AsRef::as_ref), Some("zip"));

                let addr_st = addr_arr
                    .as_opt::<vortex_array::arrays::Struct>()
                    .ok_or_else(|| vortex_error::vortex_err!("expected address StructArray"))?;
                let zip_arr = addr_st.unmasked_field(0);
                for r in 0..zip_arr.len() {
                    let s = zip_arr.execute_scalar(r, &mut exec_ctx)?;
                    let v = i32::try_from(&s)?;
                    actual_zips.push(v);
                }
            }
            let expected_zips: Vec<i32> = (0..n).map(|i| 90_000 + (i * 7)).collect();
            assert_eq!(actual_zips, expected_zips);
            Ok(())
        })
    }

    #[test]
    fn uniform_prebuilt_zone_pruner_tracks_per_column_satisfiable_cols() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            // 3 zones of 8,192 rows = 24,576 rows:
            // - c0 ("k"): [0..24576) -> zone 0=[0..8191], zone 1=[8192..16383], zone 2=[16384..24575]
            // - c1 ("v"): alternating 0/100 inside every zone -> min=0, max=100 in all 3 zones!
            let n = 24_576_i32;
            let k_arr = PrimitiveArray::from_iter(0..n).into_array();
            let v_arr =
                PrimitiveArray::from_iter((0..n).map(|i| if i % 2 == 0 { 0_i32 } else { 100_i32 }))
                    .into_array();
            let st = StructArray::try_new(
                vortex_array::dtype::FieldNames::from(["k", "v"]),
                vec![k_arr, v_arr],
                usize::try_from(n).unwrap_or(0),
                Validity::NonNullable,
            )?
            .into_array();

            let strategy = WriteStrategyBuilder::from_session(&session).build();
            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut buf, st.to_array_stream())
                .await?;
            let bytes = buf.freeze();
            let vxf = session.open_options().open_buffer(bytes.clone())?;

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-prebuilt-sat-cols"),
                16,
                None,
                Some(bytes.len() as u64),
            ));
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_sess, Some(&scope));

            // Filter: `k >= 8192 AND v < 50`:
            // - `k >= 8192` falsifies zone 0 (`[0..8192)`) and SATISFIES zones 1 & 2 -> `FieldId(0)` IS satisfiable!
            // - `v < 50` neither falsifies nor satisfies any zone (`min=0, max=100`) -> `FieldId(1)` is NOT satisfiable!
            let root_dt = vxf.footer().layout().dtype().clone();
            let pred = vortex_expr::and(
                vortex_expr::gt_eq(vortex_expr::col("k"), vortex_expr::lit(8_192_i32)),
                vortex_expr::lt(vortex_expr::col("v"), vortex_expr::lit(50_i32)),
            )
            .bind(&root_dt)?;
            let bp = Blueprint::compile(&root_dt, Some(pred), ColMask::all())?;

            // Preload all segments into map so `prune_windows_with_satisfiable_cols` runs 0-I/O
            // and exercises both cache populate (pass 1) and `PrebuiltZoneStatColumns` hit (pass 2)!
            let mut preloaded = rustc_hash::FxHashMap::default();
            for (idx, spec) in vxf.footer().segment_map().iter().enumerate() {
                let s = usize::try_from(spec.offset).unwrap_or(0);
                let e = s + usize::try_from(spec.length).unwrap_or(0);
                let slice = bytes.slice(s..e).aligned(spec.alignment);
                preloaded.insert(
                    u32::try_from(idx).unwrap_or(0),
                    vortex_array::buffer::BufferHandle::new_host(slice),
                );
            }
            let z_cache = super::DecodedZoneStatsCache::new();
            for _ in 0..2 {
                let (surviving, sat_cols) =
                    super::VortexZonePruner::prune_windows_with_satisfiable_cols(
                        vxf.footer(),
                        &bp.conjuncts,
                        &preloaded,
                        Some(&z_cache),
                        obj_id,
                        &session,
                        &mut io_cx,
                    )
                    .await?;
                assert_eq!(surviving, vec![8_192..24_576]);
                assert!(sat_cols.contains(&FieldId(0)));
                assert!(!sat_cols.contains(&FieldId(1)));
            }
            Ok(())
        })
    }

    fn make_synthetic_col_layout(col_dtype: &DType, chunk_lens: &[u64]) -> LayoutRef {
        let read_ctx = ReadContext::new(ArrayContext::empty().to_ids());
        if chunk_lens.len() == 1 {
            return FlatLayout::new(chunk_lens[0], col_dtype.clone(), SegmentId::from(0u32), read_ctx)
                .into_layout();
        }
        let total: u64 = chunk_lens.iter().sum();
        let children: Vec<LayoutRef> = chunk_lens
            .iter()
            .enumerate()
            .map(|(idx, &len)| {
                FlatLayout::new(
                    len,
                    col_dtype.clone(),
                    SegmentId::from(u32::try_from(idx).unwrap_or(0)),
                    read_ctx.clone(),
                )
                .into_layout()
            })
            .collect();
        ChunkedLayout::new(total, col_dtype.clone(), layout_children(children)).into_layout()
    }

    fn make_synthetic_struct_layout(col_chunks: &[&[u64]]) -> LayoutRef {
        let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let total: u64 = col_chunks.first().map_or(0, |lens| lens.iter().sum());
        let mut fields = Vec::with_capacity(col_chunks.len());
        let mut children = Vec::with_capacity(col_chunks.len());
        for (i, lens) in col_chunks.iter().enumerate() {
            fields.push((format!("c{i}"), i64_dt.clone()));
            children.push(make_synthetic_col_layout(&i64_dt, lens));
        }
        let struct_dt = DType::struct_(fields, Nullability::NonNullable);
        StructLayout::new(total, struct_dt, children).into_layout()
    }

    #[test]
    fn natural_splits_subdivide_131k_tpch_and_merge_soft_slivers() -> VortexResult<()> {
        let cap_100k = || VortexSharedState::new().with_max_morsel_rows(Some(super::DEFAULT_MAX_MORSEL_ROWS));

        // 1. Single 131,072-row chunk with explicit 100K cap -> subdivided into 2 x 65,536.
        let one_128k = make_synthetic_struct_layout(&[&[131_072]]);
        let bounds_128k = natural_chunk_boundaries(&one_128k, None, &cap_100k())?;
        assert_eq!(bounds_128k.as_ref(), &[0, 65_536, 131_072]);

        let session = make_vortex_session();
        let scheduler = IoScheduler::new(IoLimits::unlimited(), None);
        let obj_id = scheduler.register(ObjectSpec::nvme("vx-split-test", None));
        let registry = VortexLowererRegistry::with_builtins();
        let cx = VortexLowerCx::new(
            &registry,
            Arc::new(UnreachableSegmentSource),
            Arc::from([]),
            &session,
            obj_id,
            super::query_plan::global_next_share_id(),
        )
        .with_target_morsel_rows(None)
        .with_window_and_state(None, Arc::new(cap_100k()));
        let plan_128k = registry.lower(&one_128k, &cx)?;
        match plan_128k.as_ref() {
            Plan::Sequence(seq) => {
                assert_eq!(seq.len(), 2);
                assert_eq!(seq.child_row_range(0), 0..65_536);
                assert_eq!(seq.child_row_range(1), 65_536..131_072);
            }
            other => vortex_error::vortex_bail!("expected Plan::Sequence, got {other:?}"),
        }

        // 2. Default `VortexSharedState::new()` (`None`) preserves exact 7 layout chunks on
        //    `partsupp` (`800,000` rows = 6 x 131,072 + 13,568) without sub-chunk cache churn,
        //    while `Some(100_000)` -> 13 windows and `Some(22_222)` -> >= 36 windows.
        let mut partsupp_chunks = vec![131_072_u64; 6];
        partsupp_chunks.push(13_568);
        let partsupp = make_synthetic_struct_layout(&[&partsupp_chunks]);
        let default_bounds =
            natural_chunk_boundaries(&partsupp, None, &VortexSharedState::new())?;
        assert_eq!(default_bounds.len() - 1, 7);

        let partsupp_bounds = natural_chunk_boundaries(&partsupp, None, &cap_100k())?;
        assert_eq!(partsupp_bounds.len() - 1, 13);
        assert_eq!(partsupp_bounds.last().copied(), Some(800_000));

        let worker_scaled = VortexSharedState::new().with_max_morsel_rows(Some(22_222));
        let scaled_bounds = natural_chunk_boundaries(&partsupp, None, &worker_scaled)?;
        assert!(scaled_bounds.len() - 1 >= 36);
        assert!(scaled_bounds.windows(2).all(|w| w[1] - w[0] <= 22_222));

        // 3. TPC-H `orders` (`1,500,000` = 11 x 131,072 + 58,208) -> 23 windows, and
        //    TPC-H `lineitem` (`6,001,215` = 45 x 131,072 + 102,975) -> 92 zone-aligned windows.
        let mut orders_chunks = vec![131_072_u64; 11];
        orders_chunks.push(58_208);
        let orders = make_synthetic_struct_layout(&[&orders_chunks]);
        let orders_bounds = natural_chunk_boundaries(&orders, None, &cap_100k())?;
        assert_eq!(orders_bounds.len() - 1, 23);

        let mut lineitem_chunks = vec![131_072_u64; 45];
        lineitem_chunks.push(102_975);
        let lineitem = make_synthetic_struct_layout(&[&lineitem_chunks]);
        let lineitem_bounds = natural_chunk_boundaries(&lineitem, None, &cap_100k())?;
        assert_eq!(lineitem_bounds.len() - 1, 92);
        assert_eq!(lineitem_bounds.last().copied(), Some(6_001_215));
        assert!(
            lineitem_bounds
                .windows(2)
                .all(|w| w[1] - w[0] <= super::DEFAULT_MAX_MORSEL_ROWS)
        );
        for &b in &lineitem_bounds[1..lineitem_bounds.len() - 1] {
            assert_eq!(
                b % super::DEFAULT_MIN_MORSEL_ROWS,
                0,
                "interior lineitem split {b} must align to 8,192-row zone boundary"
            );
        }

        // 4. Soft-sliver (< 8,192 rows) merging works by default (`max_morsel_rows = None`),
        //    while unanimous hard (< 8,192 rows) boundaries are preserved:
        let staggered =
            make_synthetic_struct_layout(&[&[65_536, 65_536], &[65_000, 63_000, 3_072]]);
        let staggered_bounds =
            natural_chunk_boundaries(&staggered, None, &VortexSharedState::new())?;
        assert_eq!(staggered_bounds.as_ref(), &[0, 65_000, 131_072]);

        let unanimous_small = make_synthetic_struct_layout(&[&[4_096, 4_096], &[4_096, 4_096]]);
        let unanimous_bounds =
            natural_chunk_boundaries(&unanimous_small, None, &VortexSharedState::new())?;
        assert_eq!(unanimous_bounds.as_ref(), &[0, 4_096, 8_192]);

        Ok(())
    }

    #[test]
    fn nested_list_splits_ignore_unreferenced_element_fields_and_chunked_list_uses_real_fanout()
    -> VortexResult<()> {
        let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
        let u32_dt = DType::Primitive(PType::U32, Nullability::NonNullable);
        let utf8_dt = DType::Utf8(Nullability::NonNullable);

        // Build `lineitem_data: List<Struct<l_commitdate: i32, l_receiptdate: i32, l_comment: utf8>>`
        // over 262,144 rows (1:1 fanout), where `l_comment` has 8 x 32,768-row chunks while
        // `l_commitdate` and `l_receiptdate` are single 262,144-row chunks and `l_orderkey` has
        // 2 x 131,072-row chunks.
        let elem_dt = DType::struct_(
            [
                ("l_commitdate", i32_dt.clone()),
                ("l_receiptdate", i32_dt.clone()),
                ("l_comment", utf8_dt.clone()),
            ],
            Nullability::NonNullable,
        );
        let elems_layout = StructLayout::new(
            262_144,
            elem_dt.clone(),
            vec![
                make_synthetic_col_layout(&i32_dt, &[262_144]),
                make_synthetic_col_layout(&i32_dt, &[262_144]),
                make_synthetic_col_layout(&utf8_dt, &[32_768; 8]),
            ],
        )
        .into_layout();
        let offsets_layout = make_synthetic_col_layout(&u32_dt, &[262_145]);
        let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
        let list_layout =
            ListLayout::new(list_dt.clone(), elems_layout, offsets_layout, None).into_layout();

        let root_dt = DType::struct_(
            [
                ("l_orderkey", i64_dt.clone()),
                ("l_suppkey", i64_dt.clone()),
                ("lineitem_data", list_dt.clone()),
            ],
            Nullability::NonNullable,
        );
        let root = StructLayout::new(
            262_144,
            root_dt.clone(),
            vec![
                make_synthetic_col_layout(&i64_dt, &[131_072, 131_072]),
                make_synthetic_col_layout(&i64_dt, &[262_144]),
                list_layout,
            ],
        )
        .into_layout();

        // Without FieldMask narrowing, `l_comment` fragments into 8 x 32,768-row windows.
        let all_bounds = natural_chunk_boundaries(&root, None, &VortexSharedState::new())?;
        assert_eq!(all_bounds.len() - 1, 8);

        // Projecting only `l_orderkey`, `l_suppkey`, and `lineitem_data.[].{l_commitdate, l_receiptdate}`
        // ignores `l_comment` and preserves the clean 2 x 131,072-row boundaries!
        let masks = vec![
            FieldMask::Exact(FieldPath::from_name("l_orderkey")),
            FieldMask::Exact(FieldPath::from_name("l_suppkey")),
            FieldMask::Exact(
                FieldPath::from_name("lineitem_data")
                    .push(Field::ElementType)
                    .push("l_commitdate"),
            ),
            FieldMask::Exact(
                FieldPath::from_name("lineitem_data")
                    .push(Field::ElementType)
                    .push("l_receiptdate"),
            ),
        ];
        let narrowed_bounds = natural_chunk_boundaries_with_masks(
            &root,
            Some(&[FieldId(0), FieldId(1), FieldId(2)]),
            Some(&masks),
            &VortexSharedState::new(),
        )?;
        assert_eq!(narrowed_bounds.as_ref(), &[0, 131_072, 262_144]);

        // Verify `VortexQueryPlan` -> `StructLowerer` produces the same 2-window `Plan::Sequence`.
        let lambda = scandal::plan::Lambda::new(
            ["x"],
            vortex_expr::pack(
                [
                    ("l_commitdate", vortex_expr::get_item("l_commitdate", vortex_expr::var("x"))),
                    ("l_receiptdate", vortex_expr::get_item("l_receiptdate", vortex_expr::var("x"))),
                ],
                Nullability::NonNullable,
            ),
        )?;
        let proj = vortex_expr::pack(
            [
                ("l_orderkey", vortex_expr::col("l_orderkey")),
                ("l_suppkey", vortex_expr::col("l_suppkey")),
                (
                    "lineitem_data",
                    scandal::plan::list_transform(vortex_expr::col("lineitem_data"), lambda),
                ),
            ],
            Nullability::NonNullable,
        )
        .bind(&root_dt)?;
        let qplan = VortexQueryPlan::compile_project(None, proj, &root_dt);
        let session = make_vortex_session();
        let scheduler = IoScheduler::new(IoLimits::unlimited(), None);
        let obj_id = scheduler.register(ObjectSpec::nvme("vx-nested-split-test", None));
        let registry = VortexLowererRegistry::with_builtins();
        let cx = qplan
            .configure_lower_cx(VortexLowerCx::new(
                &registry,
                Arc::new(UnreachableSegmentSource),
                Arc::from([]),
                &session,
                obj_id,
                super::query_plan::global_next_share_id(),
            ))
            .with_window_and_state(None, Arc::new(VortexSharedState::new()));
        let lowered = registry.lower(&root, &cx)?;
        match lowered.as_ref() {
            Plan::Sequence(seq) => {
                assert_eq!(seq.len(), 2);
                assert_eq!(seq.child_row_range(0), 0..131_072);
                assert_eq!(seq.child_row_range(1), 131_072..262_144);
            }
            other => vortex_error::vortex_bail!("expected 2-window Plan::Sequence, got {other:?}"),
        }

        // Also verify `Chunked<List>` with 1:1 fanout preserves 131,072-row chunks instead of
        // forcing `max_fanout = 64` (2,048-row sub-splits).
        let make_128k_list = || {
            ListLayout::new(
                DType::List(Arc::new(i32_dt.clone()), Nullability::NonNullable),
                make_synthetic_col_layout(&i32_dt, &[131_072]),
                make_synthetic_col_layout(&u32_dt, &[131_073]),
                None,
            )
            .into_layout()
        };
        let chunked_list_dt = DType::List(Arc::new(i32_dt.clone()), Nullability::NonNullable);
        let chunked_list = ChunkedLayout::new(
            262_144,
            chunked_list_dt.clone(),
            layout_children(vec![make_128k_list(), make_128k_list()]),
        )
        .into_layout();
        let chunked_root = StructLayout::new(
            262_144,
            DType::struct_([("vals", chunked_list_dt)], Nullability::NonNullable),
            vec![chunked_list],
        )
        .into_layout();
        let chunked_bounds =
            natural_chunk_boundaries(&chunked_root, None, &VortexSharedState::new())?;
        assert_eq!(chunked_bounds.as_ref(), &[0, 131_072, 262_144]);

        Ok(())
    }

    #[test]
    fn decoded_segment_cache_evicts_transient_entries_and_retains_pinned() -> VortexResult<()> {
        // 1. Default 64 MiB byte-budgeted cache retains > 128 transient entries simultaneously
        //    (e.g. `18 workers * 12 list subfields = 216` active segments on `tpch-nested Q1`)
        //    without thrashing on a 4-per-shard entry cap!
        let default_cache = DecodedSegmentCache::new();
        assert_eq!(
            default_cache.transient_budget_bytes(),
            super::DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES
        );
        for seg_id in 0..256_u32 {
            default_cache.get_or_try_insert_with(seg_id, || {
                Ok(PrimitiveArray::from_iter([i32::try_from(seg_id).unwrap_or(0); 16]).into_array())
            })?;
        }
        assert_eq!(default_cache.transient_len(), 256);
        assert!(default_cache.transient_bytes() <= default_cache.transient_budget_bytes());
        for seg_id in 0..256_u32 {
            assert!(
                default_cache.get(seg_id).is_some(),
                "transient segment {seg_id} should not thrash under 64 MiB budget"
            );
        }

        // 2. Byte-budgeted FIFO eviction (64-byte budget = four 16-byte `[i32; 4]` arrays):
        //    preserves pinned entries, evicts oldest transient entry within/across shards,
        //    subtracts exact bytes on `transient -> pinned` promotion, and bypasses oversized entries.
        let cache = DecodedSegmentCache::with_transient_budget_bytes(64);
        let shard0_ids: Vec<u32> = (0_u32..)
            .filter(|id| ((id.wrapping_mul(0x9E37_79B9)) >> 27) == 0)
            .take(6)
            .collect();
        let shard1_id = (0_u32..)
            .find(|id| ((id.wrapping_mul(0x9E37_79B9)) >> 27) == 1)
            .expect("shard 1 id");

        let pinned_id = shard0_ids[0];
        cache.get_or_try_insert_opts(pinned_id, true, || {
            Ok(PrimitiveArray::from_iter([99_i32; 4]).into_array())
        })?;
        assert_eq!(cache.transient_bytes(), 0);

        for &seg_id in &shard0_ids[1..6] {
            let v = i32::try_from(seg_id).unwrap_or(0);
            cache.get_or_try_insert_with(seg_id, || {
                Ok(PrimitiveArray::from_iter([v; 4]).into_array())
            })?;
        }
        assert_eq!(cache.transient_len(), 4);
        assert_eq!(cache.transient_bytes(), 64);
        assert!(cache.get_pinned(pinned_id).is_some());
        assert!(cache.get(shard0_ids[1]).is_none());
        for &seg_id in &shard0_ids[2..6] {
            assert!(cache.get(seg_id).is_some());
            assert!(cache.get_pinned(seg_id).is_none());
        }

        // Cross-shard overflow eviction: inserting 16 bytes into shard 1 evicts from shard 0 so
        // total `transient_bytes` across all shards stays <= 64.
        cache.get_or_try_insert_with(shard1_id, || {
            Ok(PrimitiveArray::from_iter([77_i32; 4]).into_array())
        })?;
        assert_eq!(cache.transient_len(), 4);
        assert_eq!(cache.transient_bytes(), 64);
        assert!(cache.get(shard1_id).is_some());
        assert!(cache.get(shard0_ids[2]).is_none());

        // Promoting an existing transient entry (`shard0_ids[3]`) to `pinned` subtracts its 16 bytes.
        cache.get_or_try_insert_opts(shard0_ids[3], true, || {
            vortex_error::vortex_bail!("already cached; decode_fn must not run on promotion")
        })?;
        assert!(cache.get_pinned(shard0_ids[3]).is_some());
        assert_eq!(cache.transient_len(), 3);
        assert_eq!(cache.transient_bytes(), 48);

        // Oversized transient entry (`128 bytes > 64-byte budget`) returns decoded array cleanly
        // without exceeding `transient_budget_bytes`.
        let oversized_id = 999_999_u32;
        let oversized = cache.get_or_try_insert_with(oversized_id, || {
            Ok(PrimitiveArray::from_iter([5_i32; 32]).into_array())
        })?;
        assert_eq!(oversized.len(), 32);
        assert!(cache.get(oversized_id).is_none());
        assert!(cache.transient_bytes() <= cache.transient_budget_bytes());
        Ok(())
    }

    #[test]
    fn multi_morsel_nested_list_scan_survives_transient_cache_eviction() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let n = 32_768_i32;
            let shipdate = PrimitiveArray::from_iter(0..n).into_array();
            let elems = StructArray::from_fields(&[
                ("l_qty", PrimitiveArray::from_iter(0..n).into_array()),
                ("l_price", PrimitiveArray::from_iter((0..n).map(|x| x * 10)).into_array()),
                ("l_comment", PrimitiveArray::from_iter((0..n).map(|x| x + 1)).into_array()),
            ])?
            .into_array();
            let offsets = PrimitiveArray::from_iter(0..=u32::try_from(n).unwrap_or(0)).into_array();
            let mut exec_ctx = session.create_execution_ctx();
            let list_arr =
                ListArray::try_new(elems, offsets, Validity::NonNullable, &mut exec_ctx)?
                    .into_array();
            let root = StructArray::from_fields(&[("l_shipdate", shipdate), ("lineitem_data", list_arr)])?
                .into_array();

            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(8_192)
                .with_data_block_target_bytes(None)
                .build();
            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut buf, root.to_array_stream())
                .await?;
            let file_bytes = buf.freeze();
            let vxf = session.open_options().open_buffer(file_bytes.clone())?;
            let root_dt = vxf.dtype().clone();

            let filter = vortex_expr::lt(vortex_expr::col("l_shipdate"), vortex_expr::lit(25_000_i32))
                .bind(&root_dt)?;
            let lambda = scandal::plan::Lambda::new(
                ["x"],
                vortex_expr::pack(
                    [
                        ("l_qty", vortex_expr::get_item("l_qty", vortex_expr::var("x"))),
                        ("l_price", vortex_expr::get_item("l_price", vortex_expr::var("x"))),
                    ],
                    Nullability::NonNullable,
                ),
            )?;
            let proj = vortex_expr::pack(
                [(
                    "lineitem_data",
                    scandal::plan::list_transform(vortex_expr::col("lineitem_data"), lambda),
                )],
                Nullability::NonNullable,
            )
            .bind(&root_dt)?;
            let qplan = VortexQueryPlan::compile_project_with_session(
                Some(filter),
                proj,
                &root_dt,
                &session,
            );

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::nvme(
                "vx-tpch-nested-q1-evict",
                Some(file_bytes.len() as u64),
            ));
            let shared_state = Arc::new(
                VortexSharedState::new()
                    .with_defer_canonical(true)
                    .with_max_morsel_rows(Some(8_192))
                    .with_decoded_segment_budget_bytes(192 * 1024),
            );
            let plan = qplan.lower_file(
                &vxf,
                &session,
                vxf.segment_source(),
                obj_id,
                None,
                None,
                Arc::clone(&shared_state),
            )?;

            let scan = Scan::open_with_scheduler(
                plan,
                Arc::clone(qplan.blueprint()),
                Arc::clone(&scheduler),
                OrderMode::Unordered,
            )
            .with_session(session.clone())
            .with_expected_workers(4);

            let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
            let mut done = [false; 4];
            let mut total_rows = 0usize;
            let mut synthetic_seg = 10_000_u32;

            while !done.iter().all(|&d| d) {
                let mut progressed = false;
                for (idx, w) in workers.iter_mut().enumerate() {
                    if done[idx] {
                        continue;
                    }
                    // Force transient byte-budget evictions across shards between every worker step
                    // to exercise TOCTOU resilience between `VortexFlatLeaf::reads`, `ResolveProjectLists`, and `DecodeLease`.
                    for _ in 0..8 {
                        synthetic_seg += 1;
                        shared_state
                            .decoded_segments()
                            .get_or_try_insert_with(synthetic_seg, || {
                                Ok(PrimitiveArray::from_iter(0..8_192_i32).into_array())
                            })?;
                    }
                    match w.step()? {
                        Progress::Batch(b) => {
                            let st = b
                                .as_opt::<vortex_array::arrays::Struct>()
                                .expect("StructArray batch");
                            assert!(
                                st.unmasked_field(0).is::<List>(),
                                "expected ListArray, got {}",
                                st.unmasked_field(0).encoding_id()
                            );
                            total_rows += b.len();
                            progressed = true;
                        }
                        Progress::Yield => {
                            progressed = true;
                        }
                        Progress::Blocked(_) => {}
                        Progress::Done => {
                            done[idx] = true;
                            progressed = true;
                        }
                    }
                }
                let pumped = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                if !progressed && pumped == 0 {
                    vortex_error::vortex_bail!("stalled waiting on workers");
                }
            }

            assert_eq!(total_rows, 25_000);
            Ok(())
        })
    }

    #[test]
    fn vortex_file_unnest_prunes_element_zones_and_preserves_run_end_parents() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let n_orders = 4_096_i64;
            let elem_per_order = 2_i64;
            let n_elems = n_orders * elem_per_order;

            let o_orderkey = PrimitiveArray::from_iter(0..n_orders).into_array();
            let o_custkey = PrimitiveArray::from_iter((0..n_orders).map(|x| x * 10)).into_array();
            // Only the last 100 elements (`>= n_elems - 100`) have `l_discount >= 500`, so early
            // 512-row element zone blocks in `ZonedLayout` are 100% pruned!
            let l_discount = PrimitiveArray::from_iter((0..n_elems).map(|e| {
                let jitter = i32::try_from(e % 7).unwrap_or(0);
                if e >= n_elems - 100 {
                    600 + jitter
                } else {
                    10 + jitter
                }
            }))
            .into_array();
            let l_price = PrimitiveArray::from_iter((0..n_elems).map(|e| e * 3)).into_array();
            let l_unused = PrimitiveArray::from_iter((0..n_elems).map(|e| e + 99)).into_array();
            let elems = StructArray::from_fields(&[
                ("l_discount", l_discount),
                ("l_price", l_price),
                ("l_unused", l_unused),
            ])?
            .into_array();
            let offsets = PrimitiveArray::from_iter(
                (0..=n_orders).map(|o| u32::try_from(o * elem_per_order).unwrap_or(0)),
            )
            .into_array();
            let mut exec_ctx = session.create_execution_ctx();
            let list_arr =
                ListArray::try_new(elems, offsets, Validity::NonNullable, &mut exec_ctx)?
                    .into_array();
            let root = StructArray::from_fields(&[
                ("o_orderkey", o_orderkey),
                ("o_custkey", o_custkey),
                ("lineitem_data", list_arr),
            ])?
            .into_array();

            // Explicitly attach `ListLayoutStrategy` with a zoned `TableStrategy` (`row_block_size = 512`)
            // on `lineitem_data` (`make_vortex_session()` has no `EditionSession`, so default
            // `WriteStrategyBuilder::from_session` would otherwise leave `use_list_layout == false`!).
            let elem_strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(512)
                .with_data_block_target_bytes(None)
                .build();
            let list_writer: Arc<dyn LayoutStrategy> = Arc::new(
                ListLayoutStrategy::default()
                    .with_elements(Arc::clone(&elem_strategy))
                    .with_offsets(elem_strategy),
            );
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(512)
                .with_data_block_target_bytes(None)
                .with_field_writer(FieldPath::from_name("lineitem_data"), list_writer)
                .build();
            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut buf, root.to_array_stream())
                .await?;
            let file_bytes = buf.freeze();
            let vxf = session.open_options().open_buffer(file_bytes.clone())?;
            let root_dt = vxf.dtype().clone();

            let list_path = FieldPath::from_name("lineitem_data");
            let elem_dt = scandal::plan::UnnestSpec::elem_dtype(&root_dt, &list_path)?;
            let elem_filter = vortex_expr::gt_eq(
                vortex_expr::col("l_discount"),
                vortex_expr::lit(500_i32),
            )
            .bind(&elem_dt)?;
            let vrow_dt = scandal::plan::UnnestSpec::virtual_row_dtype(
                &root_dt,
                &list_path,
                scandal::plan::UnnestNullHandling::Drop,
            )?;
            let proj = vortex_expr::pack(
                [
                    ("o_orderkey", vortex_expr::col("o_orderkey")),
                    (
                        "l_price",
                        vortex_expr::get_item("l_price", vortex_expr::col("lineitem_data")),
                    ),
                ],
                Nullability::NonNullable,
            )
            .bind(&vrow_dt)?;
            let spec = scandal::plan::UnnestSpec::new(list_path, proj)
                .with_element_filter(elem_filter);
            let qplan = VortexQueryPlan::compile_with_session(
                None,
                scandal::plan::Emit::unnest(spec),
                &root_dt,
                &session,
            );

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::nvme(
                "vx-unnest-zoned",
                Some(file_bytes.len() as u64),
            ));
            let shared_state = Arc::new(
                VortexSharedState::new()
                    .with_defer_canonical(true)
                    .with_max_morsel_rows(Some(1_024)),
            );
            let plan = qplan.lower_file(
                &vxf,
                &session,
                vxf.segment_source(),
                obj_id,
                None,
                None,
                Arc::clone(&shared_state),
            )?;

            let scan = Scan::open_with_scheduler(
                plan,
                Arc::clone(qplan.blueprint()),
                Arc::clone(&scheduler),
                OrderMode::RowOrdered,
            )
            .with_session(session.clone());

            let mut worker = scan.worker();
            let mut batches = Vec::new();
            loop {
                match worker.step()? {
                    Progress::Batch(b) => batches.push(b),
                    Progress::Yield => {}
                    Progress::Blocked(_) => {
                        if ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes) == 0 {
                            vortex_error::vortex_bail!("stalled waiting on I/O");
                        }
                    }
                    Progress::Done => break,
                }
            }

            let telemetry = scan.telemetry();
            assert!(
                telemetry.zones_pruned_static > 0,
                "expected ZonedLayout inside ListLayout::elements to prune dead element zones!"
            );

            let mut total_rows = 0usize;
            let mut out_prices = Vec::new();
            for b in batches {
                let st = b
                    .as_opt::<vortex_array::arrays::Struct>()
                    .expect("StructArray batch");
                assert!(
                    st.unmasked_field(0)
                        .is::<vortex_array::arrays::RunEnd>(),
                    "expected o_orderkey to stay RunEndArray, got {}",
                    st.unmasked_field(0).encoding_id()
                );
                total_rows += b.len();
                let exec_st = b.execute::<StructArray>(&mut exec_ctx)?;
                out_prices.extend_from_slice(
                    exec_st
                        .unmasked_field(1)
                        .clone()
                        .execute::<PrimitiveArray>(&mut exec_ctx)?
                        .as_slice::<i64>(),
                );
            }
            assert_eq!(total_rows, 100);
            let expected_prices: Vec<i64> = ((n_elems - 100)..n_elems).map(|e| e * 3).collect();
            assert_eq!(out_prices, expected_prices);
            Ok(())
        })
    }

    #[test]
    fn nested_struct_zoned_field_retains_zone_source_and_prunes_dead_zones_at_zero_io()
    -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let n = 4_096_i32;

            // Root field 0 is `a: Struct { f0, f1, f2, b }` where `b` is nested child index 3
            // (`FieldId(3)` != root `FieldId(0)`!) and `f0` is nested child index 0 (`FieldId(0)`).
            // Zones `0..7` (`rows 0..3_584`) have `a.b < 3_584`; only zone `7` (`3_584..4_096`)
            // satisfies `a.b >= 10_000`.
            let f0 = PrimitiveArray::from_iter((0..n).map(|i| i * 3 + 1)).into_array();
            let f1 = PrimitiveArray::from_iter((0..n).map(|i| i * 5 + 2)).into_array();
            let f2 = PrimitiveArray::from_iter((0..n).map(|i| i * 7 + 3)).into_array();
            let b = PrimitiveArray::from_iter((0..n).map(|i| {
                if i >= 3_584 {
                    20_000 + i
                } else {
                    i
                }
            }))
            .into_array();
            let a_struct =
                StructArray::from_fields(&[("f0", f0), ("f1", f1), ("f2", f2), ("b", b)])?
                    .into_array();
            let pad = PrimitiveArray::from_iter((0..i64::from(n)).map(|i| i * 11)).into_array();
            let root = StructArray::from_fields(&[("a", a_struct), ("pad", pad)])?.into_array();

            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(512)
                .with_data_block_target_bytes(None)
                .build();
            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut buf, root.to_array_stream())
                .await?;
            let file_bytes = buf.freeze();
            let vxf = session.open_options().open_buffer(file_bytes.clone())?;
            let root_dt = vxf.dtype().clone();

            let filter = vortex_expr::gt_eq(
                vortex_expr::get_item("b", vortex_expr::col("a")),
                vortex_expr::lit(10_000_i32),
            )
            .bind(&root_dt)?;
            let proj = vortex_expr::pack(
                [
                    ("f0", vortex_expr::get_item("f0", vortex_expr::col("a"))),
                    ("b", vortex_expr::get_item("b", vortex_expr::col("a"))),
                ],
                Nullability::NonNullable,
            )
            .bind(&root_dt)?;
            let qplan = VortexQueryPlan::compile_project_with_session(
                Some(filter),
                proj,
                &root_dt,
                &session,
            );

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-nested-struct-zoned"),
                16,
                None,
                Some(file_bytes.len() as u64),
            ));
            let shared_state = Arc::new(VortexSharedState::new().with_defer_canonical(true));
            let plan = qplan.lower_file(
                &vxf,
                &session,
                vxf.segment_source(),
                obj_id,
                None,
                None,
                Arc::clone(&shared_state),
            )?;

            // 1. Verify lowered Plan structure directly on window 0:
            //    `a.b` (nested child 3) MUST wrap in `Plan::Indexed` (`VortexZoneSource`), whereas
            //    `a.f0` (nested child 0, same index as root `a`!) MUST NOT wrap in `Plan::Indexed`!
            let first_win = match plan.as_ref() {
                Plan::Sequence(seq) => seq.materialize(0, None)?,
                other => Arc::new(other.clone()),
            };
            let Plan::Struct {
                fields: root_fields,
                ..
            } = first_win.as_ref()
            else {
                vortex_error::vortex_bail!("expected root Plan::Struct, got {first_win:?}");
            };
            let a_plan = root_fields
                .fields(&[FieldMask::Exact(FieldPath::from_name("a"))])?
                .into_iter()
                .find_map(|(idx, p)| (idx == 0).then_some(p))
                .ok_or_else(|| vortex_error::vortex_err!("missing root field a"))?;
            let Plan::Struct { fields: a_fields, .. } = a_plan.as_ref() else {
                vortex_error::vortex_bail!("expected nested Plan::Struct for a, got {a_plan:?}");
            };
            let nested_fields = a_fields.fields(&[
                FieldMask::Exact(FieldPath::from_name("f0")),
                FieldMask::Exact(FieldPath::from_name("b")),
            ])?;
            let f0_plan = nested_fields
                .iter()
                .find_map(|(idx, p)| (*idx == 0).then(|| Arc::clone(p)))
                .ok_or_else(|| vortex_error::vortex_err!("missing nested field a.f0"))?;
            let b_plan = nested_fields
                .iter()
                .find_map(|(idx, p)| (*idx == 3).then(|| Arc::clone(p)))
                .ok_or_else(|| vortex_error::vortex_err!("missing nested field a.b"))?;
            assert!(
                !matches!(f0_plan.as_ref(), Plan::Indexed { .. }),
                "unfiltered nested field a.f0 must NOT retain VortexZoneSource: {f0_plan:?}"
            );
            assert!(
                matches!(b_plan.as_ref(), Plan::Indexed { .. }),
                "filtered nested field a.b (child 3 under root 0) MUST retain VortexZoneSource: {b_plan:?}"
            );

            // Collect exact byte ranges of dead-zone (`chunks 0..7`) leaf data segments of `a.b`
            // and `a.f0` from the file layout so we can prove 0 bytes of dead-zone leaf I/O!
            let seg_map = vxf.footer().segment_map();
            let a_layout = vxf
                .footer()
                .layout()
                .slot(1)?
                .ok_or_else(|| vortex_error::vortex_err!("missing layout slot for a"))?;
            let collect_dead_chunk_ranges = |field_slot: usize| -> VortexResult<Vec<std::ops::Range<u64>>> {
                let col_layout = a_layout
                    .slot(field_slot)?
                    .ok_or_else(|| vortex_error::vortex_err!("missing slot {field_slot}"))?;
                let data_layout = if col_layout.encoding_id() == crate::layout_ids::zoned() {
                    col_layout
                        .slot(0)?
                        .ok_or_else(|| vortex_error::vortex_err!("missing zoned data slot"))?
                } else {
                    col_layout
                };
                let mut ranges = Vec::new();
                if data_layout.encoding_id() == crate::layout_ids::chunked() {
                    for chunk_idx in 0..7 {
                        if let Some(chunk) = data_layout.slot(chunk_idx)? {
                            for sid in chunk.segment_ids() {
                                let spec = &seg_map[usize::try_from(*sid).unwrap_or(0)];
                                if spec.length > 0 {
                                    ranges.push(spec.offset..spec.offset + u64::from(spec.length));
                                }
                            }
                        }
                    }
                }
                Ok(ranges)
            };
            let mut dead_leaf_ranges = collect_dead_chunk_ranges(1)?; // `a.f0` chunks 0..7
            dead_leaf_ranges.extend(collect_dead_chunk_ranges(4)?); // `a.b` chunks 0..7
            assert!(
                dead_leaf_ranges.len() >= 14,
                "expected per-zone FlatLayout chunks for a.f0 and a.b, got {}",
                dead_leaf_ranges.len()
            );

            // 2. Drive end-to-end `Scan` with `coalesce: None` and verify dead zones of `a.b` are
            //    pruned via `VortexZoneSource` with ZERO physical reads on dead leaf segments!
            let scan = Scan::open_with_scheduler(
                plan,
                Arc::clone(qplan.blueprint()),
                Arc::clone(&scheduler),
                OrderMode::RowOrdered,
            )
            .with_session(session.clone());
            let mut worker = scan.worker();
            let mut read_ranges = Vec::new();
            let mut batches = Vec::new();
            loop {
                match worker.step()? {
                    Progress::Batch(arr) => batches.push(arr),
                    Progress::Yield => {}
                    Progress::Blocked(_) => {
                        let mut reads = Vec::new();
                        scheduler.take_reads(64, &mut reads);
                        if reads.is_empty() {
                            vortex_error::vortex_bail!("stalled waiting on I/O");
                        }
                        for rd in reads {
                            if let scandal::io::ByteRead::Range { offset, len, .. } = rd.read
                            {
                                read_ranges.push(offset..offset + u64::from(len));
                            }
                            let res = super::slice_in_memory_read(
                                &file_bytes,
                                file_bytes.len() as u64,
                                &rd.read,
                            );
                            scheduler.complete(rd.id, res);
                        }
                    }
                    Progress::Done => break,
                }
            }

            assert!(
                scan.telemetry().zones_pruned_static >= 7,
                "expected >= 7 dead zones of nested a.b pruned statically, got {}",
                scan.telemetry().zones_pruned_static
            );
            for rd in &read_ranges {
                for dead in &dead_leaf_ranges {
                    let overlaps = rd.start < dead.end && dead.start < rd.end;
                    assert!(
                        !overlaps,
                        "pruned dead zone of nested Struct field MUST issue 0 leaf I/O! read={rd:?} overlapped dead_leaf={dead:?}"
                    );
                }
            }

            let mut exec_ctx = session.create_execution_ctx();
            let mut out_f0 = Vec::new();
            let mut out_b = Vec::new();
            for batch in batches {
                let st = batch.execute::<StructArray>(&mut exec_ctx)?;
                out_f0.extend_from_slice(
                    st.unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut exec_ctx)?
                        .as_slice::<i32>(),
                );
                out_b.extend_from_slice(
                    st.unmasked_field(1)
                        .clone()
                        .execute::<PrimitiveArray>(&mut exec_ctx)?
                        .as_slice::<i32>(),
                );
            }
            let expected_f0: Vec<i32> = (3_584..n).map(|i| i * 3 + 1).collect();
            let expected_b: Vec<i32> = (3_584..n).map(|i| 20_000 + i).collect();
            assert_eq!(out_f0, expected_f0);
            assert_eq!(out_b, expected_b);
            Ok(())
        })
    }

    #[test]
    fn in_list_elements_partial_span_retains_raw_segment_for_single_physical_read()
    -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let n_parents = 4_096_i32;
            let elem_per_parent = 2_i32;
            let n_elems = n_parents * elem_per_parent;

            let ids = PrimitiveArray::from_iter(0..n_parents).into_array();
            let elems = StructArray::from_fields(&[
                ("x", PrimitiveArray::from_iter(0..n_elems).into_array()),
                (
                    "y",
                    PrimitiveArray::from_iter((0..n_elems).map(|e| e * 10)).into_array(),
                ),
            ])?
            .into_array();
            let offsets = PrimitiveArray::from_iter(
                (0..=n_parents).map(|p| u32::try_from(p * elem_per_parent).unwrap_or(0)),
            )
            .into_array();
            let mut exec_ctx = session.create_execution_ctx();
            let list_arr =
                ListArray::try_new(elems, offsets, Validity::NonNullable, &mut exec_ctx)?
                    .into_array();
            let root = StructArray::from_fields(&[("id", ids), ("items", list_arr)])?.into_array();

            // Write `items` (`List<Struct { x, y }>`, matching `tpch-nested`) using
            // `ListLayoutStrategy` with `TableStrategy(FlatLayoutStrategy)` on `elements` so `x`
            // and `y` are each a single `8,192`-element `FlatLayout` segment (`cache_segment == false`,
            // `in_list_elements == true`, `row_count == full_row_count == 8_192`).
            let flat_strat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
            let elem_table_strat: Arc<dyn LayoutStrategy> = Arc::new(
                vortex_layout::layouts::table::TableStrategy::new(
                    Arc::clone(&flat_strat),
                    Arc::clone(&flat_strat),
                ),
            );
            let list_writer: Arc<dyn LayoutStrategy> = Arc::new(
                ListLayoutStrategy::default()
                    .with_elements(elem_table_strat)
                    .with_offsets(flat_strat),
            );
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(1_024)
                .with_data_block_target_bytes(None)
                .with_field_writer(FieldPath::from_name("items"), list_writer)
                .build();
            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut buf, root.to_array_stream())
                .await?;
            let file_bytes = buf.freeze();
            let vxf = session.open_options().open_buffer(file_bytes.clone())?;
            let root_dt = vxf.dtype().clone();

            let lambda = scandal::plan::Lambda::new(
                ["elem"],
                vortex_expr::pack(
                    [("x", vortex_expr::get_item("x", vortex_expr::var("elem")))],
                    Nullability::NonNullable,
                ),
            )?;
            let proj = vortex_expr::pack(
                [(
                    "items",
                    scandal::plan::list_transform(vortex_expr::col("items"), lambda),
                )],
                Nullability::NonNullable,
            )
            .bind(&root_dt)?;
            let qplan =
                VortexQueryPlan::compile_project_with_session(None, proj, &root_dt, &session);

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-list-elem-retain"),
                16,
                None,
                Some(file_bytes.len() as u64),
            ));
            // Partition root into 4 sibling 1,024-row morsels (`2,048 < 8,192` elements each) and
            // set `decoded_segment_budget_bytes = 0` so raw `IoScheduler` retention is isolated!
            let shared_state = Arc::new(
                VortexSharedState::new()
                    .with_defer_canonical(true)
                    .with_max_morsel_rows(Some(1_024))
                    .with_decoded_segment_budget_bytes(0),
            );
            let plan = qplan.lower_file(
                &vxf,
                &session,
                vxf.segment_source(),
                obj_id,
                None,
                None,
                Arc::clone(&shared_state),
            )?;

            // 1. Direct `VortexFlatLeaf::reads` check on `items.elements.x`:
            //    partial span (`0..2_048` of `8_192`) sets `scope_retain == true`, while full span
            //    (`0..8_192`) sets `scope_retain == false`.
            let Plan::Sequence(seq) = plan.as_ref() else {
                vortex_error::vortex_bail!("expected 4-morsel Plan::Sequence, got {plan:?}");
            };
            assert_eq!(seq.len(), 4);
            let morsel0 = seq.materialize(0, None)?;
            let Plan::Struct { fields, .. } = morsel0.as_ref() else {
                vortex_error::vortex_bail!("expected morsel Plan::Struct");
            };
            let items_plan = fields
                .fields(&[FieldMask::Exact(FieldPath::from_name("items"))])?
                .into_iter()
                .find_map(|(idx, p)| (idx == 1).then_some(p))
                .ok_or_else(|| vortex_error::vortex_err!("missing items field"))?;
            let Plan::List { elements, .. } = items_plan.as_ref() else {
                vortex_error::vortex_bail!("expected Plan::List for items, got {items_plan:?}");
            };
            let Plan::Struct {
                fields: elem_fields,
                ..
            } = elements.as_ref()
            else {
                vortex_error::vortex_bail!(
                    "expected Plan::Struct for items.elements, got {elements:?}"
                );
            };
            let elem_x_plan = elem_fields
                .fields(&[FieldMask::Exact(FieldPath::from_name("x"))])?
                .into_iter()
                .find_map(|(idx, p)| (idx == 0).then_some(p))
                .ok_or_else(|| vortex_error::vortex_err!("missing items.elements.x"))?;
            let Plan::Leaf(elem_leaf) = elem_x_plan.as_ref() else {
                vortex_error::vortex_bail!(
                    "expected single-segment Plan::Leaf for items.elements.x, got {elem_x_plan:?}"
                );
            };
            let mut partial_reqs = Vec::new();
            elem_leaf.reads(&super::RowSet::from_range(0..2_048), &mut partial_reqs);
            assert_eq!(partial_reqs.len(), 1);
            assert!(
                partial_reqs[0].scope_retain(),
                "partial-span in_list_elements read (2,048 < 8,192) MUST set scope_retain = true"
            );

            let mut full_reqs = Vec::new();
            elem_leaf.reads(&super::RowSet::from_range(0..8_192), &mut full_reqs);
            assert_eq!(full_reqs.len(), 1);
            assert!(
                !full_reqs[0].scope_retain(),
                "full-span in_list_elements read (8,192 == 8,192) must set scope_retain = false"
            );

            let elem_range = match partial_reqs[0].target.read {
                scandal::io::ByteRead::Range { offset, len, .. } => {
                    offset..offset + u64::from(len)
                }
                scandal::io::ByteRead::Suffix { .. } => {
                    vortex_error::vortex_bail!("expected Range read on items.elements.x")
                }
            };

            // 2. Drive end-to-end 4-morsel `Scan` and verify the shared `items.elements.x` segment
            //    is physically read ONLY ONCE across all 4 sibling parent morsels!
            let scan = Scan::open_with_scheduler(
                plan,
                Arc::clone(qplan.blueprint()),
                Arc::clone(&scheduler),
                OrderMode::RowOrdered,
            )
            .with_session(session.clone());
            let mut worker = scan.worker();
            let mut elem_phys_reads = 0usize;
            let mut total_rows = 0usize;
            loop {
                match worker.step()? {
                    Progress::Batch(b) => total_rows += b.len(),
                    Progress::Yield => {}
                    Progress::Blocked(_) => {
                        let mut reads = Vec::new();
                        scheduler.take_reads(64, &mut reads);
                        if reads.is_empty() {
                            vortex_error::vortex_bail!("stalled waiting on I/O");
                        }
                        for rd in reads {
                            if let scandal::io::ByteRead::Range { offset, len, .. } = rd.read
                            {
                                let r = offset..offset + u64::from(len);
                                if r.start < elem_range.end && elem_range.start < r.end {
                                    elem_phys_reads += 1;
                                }
                            }
                            let res = super::slice_in_memory_read(
                                &file_bytes,
                                file_bytes.len() as u64,
                                &rd.read,
                            );
                            scheduler.complete(rd.id, res);
                        }
                    }
                    Progress::Done => break,
                }
            }

            assert_eq!(total_rows, usize::try_from(n_parents).unwrap_or(0));
            assert_eq!(
                elem_phys_reads, 1,
                "shared ListLayout::elements subfield segment must be physically read only ONCE across 4 sibling morsels"
            );
            Ok(())
        })
    }
}
