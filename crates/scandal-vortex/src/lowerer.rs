//! Built-in Vortex structural layout lowerers (`StructLowerer`, `ChunkedLowerer`, `IndexedLowerer`).

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::{LayoutId, LayoutRef};

use scandal::format::SubtreeDemand;
use scandal::plan::{
    FieldId, MetadataRequest, PartitionRowIndex, PartitionSource, Plan, ZoneSource,
};

use crate::field_source::{SharedFieldDemands, VortexFieldSource};
use crate::registry::{VortexLayoutLowerer, VortexLowerCx};
use crate::splits::{compute_natural_chunk_windows, compute_struct_morsel_windows};

enum StructWindows {
    Chunks(Arc<[Range<u64>]>),
    Ranked(FieldId, Arc<dyn ZoneSource>),
}

impl StructWindows {
    fn rows(&self, index: usize) -> Option<Range<u64>> {
        match self {
            Self::Chunks(windows) => windows.get(index).cloned(),
            Self::Ranked(_, source) => source.zone_bounds().zone_row_range(index),
        }
    }
}

/// On-demand synchronous [`PartitionSource`] over the morsel windows of a multi-chunk `StructLayout`.
///
/// Shares the file split index with other windows, uses constant space per sequence,
/// preserves full `N`-worker bisect-on-steal parallelism across `0..indices.len()`, and materializes
/// each window's [`VortexFieldSource`] only when a worker actually claims it — with late runtime
/// [`SubtreeDemand`] pushdown.
struct VortexStructSequence {
    layout: LayoutRef,
    physical: VortexLowerCx,
    exhaustive_morsel_split: bool,
    restrictions: Option<scandal::plan::SubtreeRestrictions>,
    /// 1-entry cache so consecutive windows sharing the same late-narrowed runtime `SubtreeDemand`
    /// (e.g. after a file-level zone map satisfied a filter conjunct) share one memoized table.
    last_runtime_demands: Mutex<Option<(Arc<SubtreeDemand>, SharedFieldDemands)>>,
    windows: StructWindows,
    /// Indices into the shared split index and the file rows covered by this view.
    indices: Range<usize>,
    rows: Range<u64>,
}

impl fmt::Debug for VortexStructSequence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexStructSequence")
            .field("windows", &self.partition_count())
            .field("row_count", &self.row_count())
            .finish_non_exhaustive()
    }
}

impl PartitionSource for VortexStructSequence {
    fn proves_all_rows_visible(&self) -> bool {
        // With no runtime query every window produces a full struct of
        // exactly the declared extent. Prunable wrappers do not inherit this.
        true
    }

    fn may_need_expansion_permit(&self) -> bool {
        false
    }

    fn is_chunk_sequence(&self) -> bool {
        true
    }

    fn partition_count(&self) -> usize {
        self.indices.len()
    }

    fn partition_ranking_hints(
        &self,
        request: &MetadataRequest,
        ordinals: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        let StructWindows::Ranked(key, source) = &self.windows else {
            return None;
        };
        if request.physical_field(self.dtype())? != *key {
            return None;
        }
        let indices = ordinals
            .iter()
            .map(|&i| (i < self.indices.len()).then(|| self.indices.start + i))
            .collect::<Option<Vec<_>>>()?;
        source.zone_ranking_hints(&request.on_field()?, &indices)
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        self.layout.dtype()
    }

    fn partition_plan(
        &self,
        idx: usize,
        runtime_demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        let Some(win) = self
            .indices
            .clone()
            .nth(idx)
            .and_then(|i| self.windows.rows(i))
        else {
            vortex_bail!(
                "VortexStructSequence index {idx} out of bounds (len={})",
                self.partition_count()
            );
        };
        if runtime_demand.is_some_and(SubtreeDemand::is_empty) {
            return Ok(Arc::new(Plan::Empty {
                dtype: self.layout.dtype().clone(),
            }));
        }
        // Only the caller can supply demand. A sequence retains the
        // physical window's constraints, never a fallback query.
        let (demand, shared_demands) = if let Some(runtime) = runtime_demand {
            let mut demand = runtime.clone();
            if let Some(scope) = self.restrictions {
                demand.restrict_to(scope);
            }
            let mut guard = self.last_runtime_demands.lock();
            let (cached, fields) = match guard.as_ref() {
                Some((cached, fields)) if cached.as_ref() == &demand => {
                    (Arc::clone(cached), Arc::clone(fields))
                }
                _ => {
                    let demand = Arc::new(demand);
                    let fields = Arc::new(RwLock::new(FxHashMap::default()));
                    *guard = Some((Arc::clone(&demand), Arc::clone(&fields)));
                    (demand, fields)
                }
            };
            (Some(cached), Some(fields))
        } else {
            (None, None)
        };
        let win = win.start.max(self.rows.start)..win.end.min(self.rows.end);
        let win_rows = win.end - win.start;
        let exhaustive = self.exhaustive_morsel_split
            && demand.as_deref().is_none_or(|q| !q.has_opaque_filters());
        let cx = self
            .physical
            .window(Some(win))
            .with_exhaustive_morsel_split(exhaustive)
            .with_demand(demand);
        let table = VortexFieldSource::new(Arc::clone(&self.layout), cx)
            .with_shared_field_demands(shared_demands);
        Ok(Arc::new(Plan::Struct {
            row_count: win_rows,
            fields: Arc::new(table),
        }))
    }
}

impl PartitionRowIndex for VortexStructSequence {
    fn row_count(&self) -> u64 {
        self.rows.end - self.rows.start
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let win = self
            .windows
            .rows(self.indices.start + idx)
            .expect("valid partition index");
        win.start.saturating_sub(self.rows.start)..win.end.min(self.rows.end) - self.rows.start
    }
}

/// `VortexLayoutLowerer` for Vortex `StructLayout` (`vortex.struct`).
///
/// Lowers into `Plan::Struct` backed by a lazy $O(K)$ [`VortexFieldSource`], or partitions
/// top-level multi-block `StructLayout`s into a zero-threshold on-demand `Plan::Concat` of
/// chunk/fanout-aligned `Plan::Struct` morsel windows so `Scan` scales across `1..N` worker threads
/// with one shared split index.
#[derive(Debug, Default)]
pub struct StructLowerer;

impl StructLowerer {
    /// A dynamic ordering key exposes its native cuts lazily. Even a tied
    /// ranking window can make progress one physical partition at a time.
    pub(crate) fn ranked(
        layout: &LayoutRef,
        cx: &VortexLowerCx,
        rows: Range<u64>,
        key: FieldId,
        source: Arc<dyn ZoneSource>,
    ) -> Arc<Plan> {
        let indices = source.zone_bounds().overlapping(rows.clone());
        Self::sequence(
            layout,
            cx,
            StructWindows::Ranked(key, source),
            indices,
            rows,
            false,
        )
    }

    fn sequence(
        layout: &LayoutRef,
        cx: &VortexLowerCx,
        windows: StructWindows,
        indices: Range<usize>,
        rows: Range<u64>,
        exhaustive_morsel_split: bool,
    ) -> Arc<Plan> {
        Plan::from_partition_source(Arc::new(VortexStructSequence {
            layout: Arc::clone(layout),
            physical: cx.clone().with_demand(None),
            exhaustive_morsel_split,
            restrictions: cx.demand().map(SubtreeDemand::restrictions),
            last_runtime_demands: Mutex::new(None),
            windows,
            indices,
            rows,
        }))
    }
}

impl VortexLayoutLowerer for StructLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::struct_()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        let full_rows = layout.row_count();

        if cx.is_partitioned_struct() {
            let clamped = cx
                .row_window()
                .map(|w| w.start.min(full_rows)..w.end.min(full_rows));
            let win_rows = clamped
                .as_ref()
                .map_or(full_rows, |w| w.end.saturating_sub(w.start));
            let table = VortexFieldSource::new(Arc::clone(layout), cx.window(clamped));
            return Ok(Arc::new(Plan::Struct {
                row_count: win_rows,
                fields: Arc::new(table),
            }));
        }

        let covers_full_struct = cx
            .row_window()
            .is_none_or(|w| w.start == 0 && w.end >= full_rows);
        let exhaustive_morsel_split = covers_full_struct;

        let field_masks = cx.demand().map(|q| q.field_masks());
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
            let table = VortexFieldSource::new(
                Arc::clone(layout),
                cx.window(row_window)
                    .with_exhaustive_morsel_split(exhaustive_morsel_split),
            );
            return Ok(Arc::new(Plan::Struct {
                row_count: win_rows,
                fields: Arc::new(table),
            }));
        }

        Ok(Self::sequence(
            layout,
            cx,
            StructWindows::Chunks(windows),
            indices,
            rows,
            exhaustive_morsel_split,
        ))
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

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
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
                        let mut sub_cx = cx.window(sub_win.clone());
                        if chunk_start > 0 || chunk_end < full_rows {
                            sub_cx = sub_cx.with_object_identity(None);
                        }
                        if sub_win.is_some()
                            && !cx.is_exhaustive_morsel_split()
                            && let Some(demand) = cx.demand()
                            && !demand.has_opaque_filters()
                        {
                            sub_cx = sub_cx
                                .with_demand(Some(Arc::new(demand.clone().under_parent_filter())));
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
                let mut sub_cx = cx.window(sub_win.clone());
                if chunk_start > 0 || chunk_end < full_rows {
                    sub_cx = sub_cx.with_object_identity(None);
                }
                if sub_win.is_some()
                    && !cx.is_exhaustive_morsel_split()
                    && let Some(demand) = cx.demand()
                    && !demand.has_opaque_filters()
                {
                    sub_cx =
                        sub_cx.with_demand(Some(Arc::new(demand.clone().under_parent_filter())));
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

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = layout.slot(0)? else {
            vortex_bail!("IndexedLayout missing data child slot 0");
        };
        cx.lower(&data_layout)
    }
}
