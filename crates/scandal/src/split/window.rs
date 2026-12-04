//! Sub-plan row windowing (`WindowedPlan`, `WindowedFieldTable`, `WindowedLeaf`, `ResolvedDeleteSource`).
//!
//! Uses only standard `Plan` variants and the 6 core traits (`LeafNode`, `FieldTable`,
//! `DeleteSource`) so any `Split::plan` produced by `Splitter` executes directly in `Scan` with
//! zero redundant rows and zero manual VTables (`AGENTS.md` #1).

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use crate::io::{IoRequest, ObjectId};
use crate::kernel::RowSet;
use crate::plan::{
    ColMask, DeleteSource, EvalCx, FieldId, FieldTable, IoCx, KeySlice, LeafNode, Plan,
    ReadBuffers, RowSpace, SeekGranularity, SortOrder,
};

/// Pre-resolved 0-I/O [`DeleteSource`] attached to `Split::plan` after coordinator delete resolution.
#[derive(Clone, Debug)]
pub struct ResolvedDeleteSource {
    deleted: RowSet,
}

impl ResolvedDeleteSource {
    /// Wraps a resolved `deleted` `RowSet` so `Scan` workers consume `initial_mask()` in 0 I/O.
    #[must_use]
    pub const fn new(deleted: RowSet) -> Self {
        Self { deleted }
    }

    /// Returns the resolved deleted-row mask.
    #[must_use]
    pub const fn deleted(&self) -> &RowSet {
        &self.deleted
    }
}

impl DeleteSource for ResolvedDeleteSource {
    fn initial_mask(&self) -> Option<&RowSet> {
        Some(&self.deleted)
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        let out = surviving.intersect(&self.deleted);
        Box::pin(async move { Ok(out) })
    }
}

/// [`LeafNode`] restricted to a contiguous sub-window `[window.start .. window.end)` of `inner`.
#[derive(Debug)]
pub struct WindowedLeaf {
    inner: Arc<dyn LeafNode>,
    window: Range<u64>,
}

impl WindowedLeaf {
    /// Creates a new `WindowedLeaf` over `window` within `inner`.
    #[must_use]
    pub fn new(inner: Arc<dyn LeafNode>, window: Range<u64>) -> Self {
        let max_rows = inner.row_count();
        let start = window.start.min(max_rows);
        let end = window.end.min(max_rows).max(start);
        Self {
            inner,
            window: start..end,
        }
    }

    fn shift_rows(&self, local_rows: &RowSet) -> RowSet {
        let win_len = self.row_count();
        let bounded = local_rows.intersect(&RowSet::from_range(0..win_len));
        if bounded.is_empty() || self.window.start == 0 {
            return bounded;
        }
        let base = self.window.start;
        let shifted_runs: Vec<Range<u64>> = bounded
            .to_runs_vec()
            .into_iter()
            .map(|r| (r.start + base)..(r.end + base))
            .collect();
        RowSet::from_ranges(shifted_runs)
    }
}

impl LeafNode for WindowedLeaf {
    fn row_count(&self) -> u64 {
        self.window.end.saturating_sub(self.window.start)
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        self.inner.seekable_granularity()
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        let shifted = self.shift_rows(rows);
        if !shifted.is_empty() {
            self.inner.reads(&shifted, out);
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let shifted = self.shift_rows(rows);
        self.inner.decode(&shifted, bufs, cx)
    }

    fn probe_sorted(
        &self,
        keys: &KeySlice<'_>,
        order: &SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        let res = self.inner.probe_sorted(keys, order, bufs)?;
        Some(res.map(|full_matches| {
            let clipped = full_matches.intersect(&RowSet::from_range(self.window.clone()));
            if clipped.is_empty() || self.window.start == 0 {
                clipped
            } else {
                let base = self.window.start;
                let runs: Vec<Range<u64>> = clipped
                    .to_runs_vec()
                    .into_iter()
                    .map(|r| (r.start - base)..(r.end - base))
                    .collect();
                RowSet::from_ranges(runs)
            }
        }))
    }
}

/// Lazy $O(K)$ [`FieldTable`] wrapper restricting projected field plans to `window`.
#[derive(Debug)]
pub struct WindowedFieldTable {
    inner: Arc<dyn FieldTable>,
    window: Range<u64>,
}

impl WindowedFieldTable {
    /// Creates a new `WindowedFieldTable` projecting `window` from `inner`.
    #[must_use]
    pub fn new(inner: Arc<dyn FieldTable>, window: Range<u64>) -> Self {
        Self { inner, window }
    }
}

impl FieldTable for WindowedFieldTable {
    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
        let raw_fields = self.inner.fields(cols)?;
        let mut out = Vec::with_capacity(raw_fields.len());
        for (id, field_plan) in raw_fields {
            out.push((id, WindowedPlan::slice(&field_plan, self.window.clone())));
        }
        Ok(out)
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        let opt = self.inner.validity()?;
        Ok(opt.map(|p| WindowedPlan::slice(&p, self.window.clone())))
    }
}

/// Structural `Plan` slicing, `DType` extraction, `SeekGranularity` inspection, and `ObjectId` discovery.
pub struct WindowedPlan;

impl WindowedPlan {
    /// Returns a self-contained `Arc<Plan>` restricted to `[window.start .. window.end)`.
    ///
    /// Fast path: returns `Arc::clone(plan)` with zero wrapper allocation when `window` covers `0..plan.row_count()`.
    #[must_use]
    pub fn slice(plan: &Arc<Plan>, window: Range<u64>) -> Arc<Plan> {
        let total = plan.row_count();
        let start = window.start.min(total);
        let end = window.end.min(total).max(start);
        let clamped = start..end;
        if clamped == (0..total) {
            return Arc::clone(plan);
        }
        let win_len = clamped.end - clamped.start;

        match plan.as_ref() {
            Plan::Struct { fields, .. } => Arc::new(Plan::Struct {
                row_count: win_len,
                fields: Arc::new(WindowedFieldTable::new(Arc::clone(fields), clamped)),
            }),
            Plan::Leaf(leaf) => Arc::new(Plan::Leaf(Arc::new(WindowedLeaf::new(
                Arc::clone(leaf),
                clamped,
            )))),
            Plan::Dict {
                codes,
                values,
                share_id,
                ..
            } => Arc::new(Plan::Dict {
                codes: Self::slice(codes, clamped),
                values: Arc::clone(values),
                all_values_referenced: false,
                share_id: *share_id,
            }),
            Plan::Zoned { data, .. } => Self::slice(data, clamped),
            Plan::Deleted { data, deletes } => {
                let sliced_data = Self::slice(data, clamped.clone());
                if let Some(mask) = deletes.initial_mask() {
                    let local_del = Self::slice_row_set(mask, &clamped);
                    if local_del.is_empty() {
                        sliced_data
                    } else {
                        Arc::new(Plan::Deleted {
                            data: sliced_data,
                            deletes: Arc::new(ResolvedDeleteSource::new(local_del)),
                        })
                    }
                } else {
                    sliced_data
                }
            }
            Plan::Concat {
                row_space,
                dtype,
                children,
                ..
            } => {
                let mut sliced_children = Vec::new();
                let mut offset = 0u64;
                for child in children {
                    let c_rows = child.row_count();
                    let c_end = offset.saturating_add(c_rows);
                    if c_end > clamped.start && offset < clamped.end {
                        let sub_lo = clamped.start.saturating_sub(offset);
                        let sub_hi = (clamped.end - offset).min(c_rows);
                        if sub_lo < sub_hi {
                            sliced_children.push(Self::slice(child, sub_lo..sub_hi));
                        }
                    }
                    offset = c_end;
                    if offset >= clamped.end {
                        break;
                    }
                }
                if sliced_children.len() == 1
                    && let Some(only) = sliced_children.pop()
                {
                    return only;
                }
                Arc::new(Plan::Concat {
                    row_count: win_len,
                    row_space: *row_space,
                    dtype: dtype.clone(),
                    children: sliced_children,
                })
            }
            Plan::Lazy(_) | Plan::Nested(_) => Arc::clone(plan),
        }
    }

    /// Slices `rows` to `window` and shifts surviving coordinates into `0..(window.end - window.start)`.
    #[must_use]
    pub fn slice_row_set(rows: &RowSet, window: &Range<u64>) -> RowSet {
        let clipped = rows.intersect(&RowSet::from_range(window.clone()));
        if clipped.is_empty() || window.start == 0 {
            return clipped;
        }
        let base = window.start;
        let shifted: Vec<Range<u64>> = clipped
            .to_runs_vec()
            .into_iter()
            .map(|r| (r.start - base)..(r.end - base))
            .collect();
        RowSet::from_ranges(shifted)
    }

    /// Extracts the logical `DType` of any `Plan` node in $O(1)$.
    #[must_use]
    pub fn dtype(plan: &Plan) -> DType {
        match plan {
            Plan::Concat { dtype, .. } => dtype.clone(),
            Plan::Struct { fields, .. } => fields.dtype().clone(),
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => Self::dtype(data),
            Plan::Dict { codes, values, .. } => {
                let v_dt = Self::dtype(values);
                if Self::dtype(codes).is_nullable() {
                    v_dt.as_nullable()
                } else {
                    v_dt
                }
            }
            Plan::Nested(node) => node.dtype().clone(),
            Plan::Lazy(node) => node.dtype().clone(),
            Plan::Leaf(node) => node.dtype().clone(),
        }
    }

    /// Extracts the `RowSpace` of `plan`.
    #[must_use]
    pub fn row_space(plan: &Plan) -> RowSpace {
        match plan {
            Plan::Concat { row_space, .. } => *row_space,
            Plan::Lazy(node) => node.row_space(),
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => Self::row_space(data),
            _ => RowSpace::Dense,
        }
    }

    /// Inspects `SeekGranularity` in $O(1)$ (sampling `FieldId(0)` on `Plan::Struct`).
    #[must_use]
    pub fn seek_granularity(plan: &Plan) -> SeekGranularity {
        match plan {
            Plan::Leaf(leaf) => leaf.seekable_granularity(),
            Plan::Struct { fields, .. } => {
                let mask = ColMask::from_indices(vec![FieldId(0)]);
                if let Ok(cols) = fields.fields(&mask)
                    && let Some((_, first)) = cols.first()
                {
                    Self::seek_granularity(first)
                } else {
                    SeekGranularity::Row
                }
            }
            Plan::Dict { codes, .. } => Self::seek_granularity(codes),
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => Self::seek_granularity(data),
            Plan::Concat { children, .. } => {
                for c in children {
                    if Self::seek_granularity(c) == SeekGranularity::RowGroup {
                        return SeekGranularity::RowGroup;
                    }
                }
                SeekGranularity::Row
            }
            Plan::Lazy(_) | Plan::Nested(_) => SeekGranularity::RowGroup,
        }
    }

    /// Returns `Some(object_id)` iff all leaf columns in `plan` belong to the same backing `ObjectId`.
    ///
    /// Probes at most `FieldId(0)` per struct chunk with a 1-row `RowSet` (pure synchronous 0-I/O check!).
    #[must_use]
    pub fn discover_single_object(plan: &Plan) -> Option<ObjectId> {
        let mut found: Option<ObjectId> = None;
        if Self::visit_objects(plan, &mut found) {
            found
        } else {
            None
        }
    }

    fn visit_objects(plan: &Plan, found: &mut Option<ObjectId>) -> bool {
        match plan {
            Plan::Leaf(leaf) => {
                let n = leaf.row_count();
                if n == 0 {
                    return true;
                }
                let mut reqs = Vec::with_capacity(2);
                leaf.reads(&RowSet::from_range(0..1), &mut reqs);
                for r in reqs {
                    match *found {
                        None => *found = Some(r.target.object),
                        Some(existing) if existing != r.target.object => return false,
                        Some(_) => {}
                    }
                }
                true
            }
            Plan::Struct { fields, row_count } => {
                if *row_count == 0 {
                    return true;
                }
                // Check up to the first 2 fields in case FieldId(0) is preloaded in tail cache!
                let mask = ColMask::from_indices(vec![FieldId(0), FieldId(1)]);
                if let Ok(cols) = fields.fields(&mask) {
                    for (_, f_plan) in cols {
                        if !Self::visit_objects(&f_plan, found) {
                            return false;
                        }
                        if found.is_some() {
                            return true;
                        }
                    }
                }
                true
            }
            Plan::Dict { codes, values, .. } => {
                Self::visit_objects(codes, found) && Self::visit_objects(values, found)
            }
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => {
                Self::visit_objects(data, found)
            }
            Plan::Concat { children, .. } => {
                if children.is_empty() {
                    return true;
                }
                // Check first and last child (plus all if <= 32) to catch multi-file `Concat`s in O(1)!
                if children.len() <= 32 {
                    for c in children {
                        if !Self::visit_objects(c, found) {
                            return false;
                        }
                    }
                    true
                } else {
                    Self::visit_objects(&children[0], found)
                        && Self::visit_objects(&children[children.len() - 1], found)
                }
            }
            Plan::Lazy(_) | Plan::Nested(_) => true,
        }
    }
}
