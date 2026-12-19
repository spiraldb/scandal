//! `VortexLayoutLowerer` for Vortex `StructLayout` (`vortex.struct`).

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::{LayoutId, LayoutRef};

use scandal::format::SubtreeDemand;
use scandal::plan::{PartitionRowIndex, PartitionSource, Plan, ZoneBounds};

use crate::field_source::{SharedFieldDemands, VortexFieldSource};
use crate::registry::{VortexLayoutLowerer, VortexLowerCx};
use crate::splits::SplitDemand;

enum StructWindows {
    Chunks(Arc<[Range<u64>]>),
    Ranked(ZoneBounds),
}

impl StructWindows {
    fn rows(&self, index: usize) -> Option<Range<u64>> {
        match self {
            Self::Chunks(windows) => windows.get(index).cloned(),
            Self::Ranked(bounds) => bounds.zone_row_range(index),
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
    last_runtime_demands: Mutex<Option<(SubtreeDemand, Arc<SubtreeDemand>, SharedFieldDemands)>>,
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
            let mut guard = self.last_runtime_demands.lock();
            let (cached, fields) = match guard.as_ref() {
                Some((original, cached, fields)) if original == runtime => {
                    (Arc::clone(cached), Arc::clone(fields))
                }
                _ => {
                    let mut demand = runtime.clone();
                    if let Some(scope) = self.restrictions {
                        demand.restrict_to(scope);
                    }
                    let demand = Arc::new(demand);
                    let fields = Arc::new(RwLock::new(FxHashMap::default()));
                    *guard = Some((runtime.clone(), Arc::clone(&demand), Arc::clone(&fields)));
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
        bounds: ZoneBounds,
    ) -> Arc<Plan> {
        let indices = bounds.overlapping(rows.clone());
        Self::sequence(
            layout,
            cx,
            StructWindows::Ranked(bounds),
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

        let demand = SplitDemand::new(cx.demand(), layout.dtype());
        let windows = demand.windows(
            layout,
            cx.split_cols(),
            cx.target_morsel_rows(),
            cx.shared_state(),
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
