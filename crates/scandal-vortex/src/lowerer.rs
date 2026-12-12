//! Built-in Vortex structural layout lowerers (`StructLowerer`, `ChunkedLowerer`, `IndexedLowerer`).

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::SegmentSpec;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::segments::SegmentSource;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::ScanQuery;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::plan::{PartitionIndex, PartitionSource, Plan};

use crate::field_table::{SharedFieldScanQueries, VortexFieldTable};
use crate::registry::{
    VortexLayoutLowerer, VortexLowerCx, VortexLowererRegistry, VortexSharedState,
};
use crate::splits::{compute_natural_chunk_windows, compute_struct_morsel_windows};

/// On-demand synchronous [`PartitionSource`] over the morsel windows of a multi-chunk `StructLayout`.
///
/// Shares the file split index with other windows, uses constant space per sequence,
/// preserves full `N`-worker bisect-on-steal parallelism across `0..indices.len()`, and materializes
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
    shared_field_queries: Option<SharedFieldScanQueries>,
    object_identity: Option<ObjectIdentity>,
    /// 1-entry cache so consecutive windows sharing the same late-narrowed runtime `ScanQuery`
    /// (e.g. after a file-level zone map satisfied a filter conjunct) share one memoized table.
    last_runtime_queries: Mutex<Option<(Arc<ScanQuery>, SharedFieldScanQueries)>>,
    windows: Arc<[Range<u64>]>,
    /// Indices into the shared split index and the file rows covered by this view.
    indices: Range<usize>,
    rows: Range<u64>,
}

impl fmt::Debug for VortexStructSequence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexStructSequence")
            .field("windows", &self.region_count())
            .field("row_count", &self.row_count())
            .finish_non_exhaustive()
    }
}

impl PartitionSource for VortexStructSequence {
    fn preserves_physical_rows(&self) -> bool {
        // With no runtime query every window produces a full struct of
        // exactly the declared extent. Prunable wrappers do not inherit this.
        true
    }

    fn may_open_files(&self) -> bool {
        false
    }

    fn region_count(&self) -> usize {
        self.indices.len()
    }

    fn positions(&self) -> Option<&dyn PartitionIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        self.layout.dtype()
    }

    fn materialize(
        &self,
        idx: usize,
        runtime_query: Option<&ScanQuery>,
    ) -> VortexResult<Arc<Plan>> {
        let Some(win) = self.windows[self.indices.clone()].get(idx) else {
            vortex_bail!(
                "VortexStructSequence index {idx} out of bounds (len={})",
                self.region_count()
            );
        };
        if runtime_query.is_some_and(ScanQuery::is_empty) {
            return Ok(Arc::new(Plan::Empty {
                dtype: self.layout.dtype().clone(),
            }));
        }
        let (scan_query, shared_queries) =
            match (runtime_query, self.fallback_scan_query.as_deref()) {
                (None, _) => (
                    self.fallback_scan_query.clone(),
                    self.shared_field_queries.clone(),
                ),
                (Some(rq), Some(fb)) if rq == fb => (
                    self.fallback_scan_query.clone(),
                    self.shared_field_queries.clone(),
                ),
                (Some(rq), _) => {
                    let mut effective = rq.clone();
                    if let Some(fallback) = self.fallback_scan_query.as_deref() {
                        effective.inherit_restrictions(fallback);
                    }
                    let mut guard = self.last_runtime_queries.lock();
                    if let Some((cached_q, cached_shared)) = guard.as_ref()
                        && cached_q.as_ref() == &effective
                    {
                        (Some(Arc::clone(cached_q)), Some(Arc::clone(cached_shared)))
                    } else {
                        let q_arc = Arc::new(effective);
                        let shared: SharedFieldScanQueries =
                            Arc::new(RwLock::new(FxHashMap::default()));
                        *guard = Some((Arc::clone(&q_arc), Arc::clone(&shared)));
                        (Some(q_arc), Some(shared))
                    }
                }
            };
        let win = win.start.max(self.rows.start)..win.end.min(self.rows.end);
        let win_rows = win.end - win.start;
        let exhaustive = self.exhaustive_morsel_split
            && scan_query
                .as_deref()
                .is_none_or(|q| !q.has_opaque_filters());
        let table = VortexFieldTable::with_window(
            Arc::clone(&self.layout),
            self.registry.clone(),
            Arc::clone(&self.segments),
            Arc::clone(&self.segment_map),
            self.session.clone(),
            self.object_id,
            Arc::clone(&self.next_share_id),
            Some(win),
            Arc::clone(&self.shared_state),
        )
        .with_zone_evidence(self.skip_zone_evidence, self.uses_zone_aggregates)
        .with_exhaustive_morsel_split(exhaustive)
        .with_scan_query(scan_query)
        .with_shared_field_queries(shared_queries)
        .with_object_identity(self.object_identity.clone());
        Ok(Arc::new(Plan::Struct {
            row_count: win_rows,
            fields: Arc::new(table),
        }))
    }
}

impl PartitionIndex for VortexStructSequence {
    fn row_count(&self) -> u64 {
        self.rows.end - self.rows.start
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let win = &self.windows[self.indices.clone()][idx];
        win.start.saturating_sub(self.rows.start)..win.end.min(self.rows.end) - self.rows.start
    }
}

/// `VortexLayoutLowerer` for Vortex `StructLayout` (`vortex.struct`).
///
/// Lowers into `Plan::Struct` backed by a lazy $O(K)$ [`VortexFieldTable`], or partitions
/// top-level multi-block `StructLayout`s into a zero-threshold on-demand `Plan::RowSequence` of
/// chunk/fanout-aligned `Plan::Struct` morsel windows so `Scan` scales across `1..N` worker threads
/// with one shared split index.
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
            .with_scan_query(cx.scan_query_arc().cloned())
            .with_object_identity(cx.object_identity().cloned());
            return Ok(Arc::new(Plan::Struct {
                row_count: win_rows,
                fields: Arc::new(table),
            }));
        }

        let covers_full_struct = cx
            .row_window()
            .is_none_or(|w| w.start == 0 && w.end >= full_rows);
        let exhaustive_morsel_split = covers_full_struct;

        let field_masks = cx.scan_query().map(|q| q.field_masks());
        let target = cx.target_morsel_rows();
        let windows = cx.shared_state().get_or_try_morsel_windows(
            layout,
            cx.split_cols(),
            field_masks,
            target,
            || match target {
                Some(target) => compute_struct_morsel_windows(
                    layout,
                    target,
                    cx.split_cols(),
                    field_masks,
                    cx.shared_state(),
                ),
                None => compute_natural_chunk_windows(
                    layout,
                    cx.split_cols(),
                    field_masks,
                    cx.shared_state(),
                ),
            },
        )?;

        // A pruned scan can call us once per surviving chunk. Keep a view of the shared
        // index so these calls never copy or walk the entire file's split list.
        let (indices, rows) = if let Some(window) = cx.row_window() {
            let rows = window.start.min(full_rows)..window.end.min(full_rows);
            let first = windows.partition_point(|w| w.end <= rows.start);
            let last = windows.partition_point(|w| w.start < rows.end);
            (first..last, rows)
        } else {
            (0..windows.len(), 0..full_rows)
        };

        if indices.is_empty() || (rows.is_empty() && cx.row_window().is_some()) {
            return Ok(Arc::new(Plan::Empty {
                dtype: layout.dtype().clone(),
            }));
        }

        if indices.len() == 1 {
            let win = rows;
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
            .with_scan_query(cx.scan_query_arc().cloned())
            .with_object_identity(cx.object_identity().cloned());
            return Ok(Arc::new(Plan::Struct {
                row_count: win_rows,
                fields: Arc::new(table),
            }));
        }

        let shared_field_queries: Option<SharedFieldScanQueries> = cx
            .scan_query_arc()
            .is_some()
            .then(|| Arc::new(RwLock::new(FxHashMap::default())));

        Ok(Plan::from_partition_source(Arc::new(
            VortexStructSequence {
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
                object_identity: cx.object_identity().cloned(),
                last_runtime_queries: Mutex::new(None),
                windows,
                indices,
                rows,
            },
        )))
    }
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
                        if chunk_start > 0 || chunk_end < full_rows {
                            sub_cx = sub_cx.with_object_identity(None);
                        }
                        if sub_win.is_some()
                            && !cx.is_exhaustive_morsel_split()
                            && let Some(sq) = cx.scan_query()
                            && !sq.has_opaque_filters()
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
            return Plan::try_from_partitions(layout.dtype().clone(), children);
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
                if chunk_start > 0 || chunk_end < full_rows {
                    sub_cx = sub_cx.with_object_identity(None);
                }
                if sub_win.is_some()
                    && !cx.is_exhaustive_morsel_split()
                    && let Some(sq) = cx.scan_query()
                    && !sq.has_opaque_filters()
                {
                    sub_cx = sub_cx
                        .with_scan_query(Some(Arc::new(sq.clone().with_has_opaque_filters(true))));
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
        Plan::try_from_partitions(layout.dtype().clone(), children)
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
