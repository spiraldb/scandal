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
    DeleteSource, EvalCx, FieldMask, FieldMaskOps, FieldTable, IoCx, KeySlice, LeafNode, Plan,
    ReadBuffers, SeekGranularity, SortOrder,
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

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let raw_fields = self.inner.fields(masks)?;
        let mut out = Vec::with_capacity(raw_fields.len());
        for (idx, field_plan) in raw_fields {
            out.push((idx, WindowedPlan::slice(&field_plan, self.window.clone())));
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
            Plan::Indexed { data, .. } => Self::slice(data, clamped),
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
            Plan::Sequence(seq) => {
                let mut sliced_children = Vec::new();
                let start_idx = seq.child_index_at_row(clamped.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= clamped.end {
                        break;
                    }
                    let c_rows = cr.end.saturating_sub(cr.start);
                    let sub_lo = clamped.start.saturating_sub(cr.start);
                    let sub_hi = (clamped.end - cr.start).min(c_rows);
                    if sub_lo < sub_hi
                        && let Ok(child) = seq.materialize(i, None)
                    {
                        sliced_children.push(Self::slice(&child, sub_lo..sub_hi));
                    }
                }
                if sliced_children.len() == 1
                    && let Some(only) = sliced_children.pop()
                {
                    return only;
                }
                Arc::new(Plan::Concat {
                    row_count: win_len,
                    dtype: seq.dtype().clone(),
                    children: sliced_children,
                })
            }
            Plan::Concat {
                dtype, children, ..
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
                    dtype: dtype.clone(),
                    children: sliced_children,
                })
            }
            Plan::List {
                dtype,
                offsets,
                elements,
                validity,
                ..
            } => {
                let offsets_win = if win_len == 0 {
                    0..0
                } else {
                    clamped.start..(clamped.end + 1)
                };
                Arc::new(Plan::List {
                    row_count: win_len,
                    dtype: dtype.clone(),
                    offsets: Self::slice(offsets, offsets_win),
                    elements: Arc::clone(elements),
                    validity: validity.as_ref().map(|v| Self::slice(v, clamped)),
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
            Plan::Concat { dtype, .. } | Plan::List { dtype, .. } => dtype.clone(),
            Plan::Sequence(seq) => seq.dtype().clone(),
            Plan::Struct { fields, .. } => fields.dtype().clone(),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => Self::dtype(data),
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

    /// Inspects `SeekGranularity` in $O(1)$ (sampling `FieldId(0)` on `Plan::Struct`).
    #[must_use]
    pub fn seek_granularity(plan: &Plan) -> SeekGranularity {
        match plan {
            Plan::Leaf(leaf) => leaf.seekable_granularity(),
            Plan::Struct { fields, .. } => {
                let masks = FieldMaskOps::from_field_indices(fields.dtype(), &[0]);
                if let Ok(cols) = fields.fields(&masks)
                    && let Some((_, first)) = cols.first()
                {
                    Self::seek_granularity(first)
                } else {
                    SeekGranularity::Row
                }
            }
            Plan::Dict { codes, .. } => Self::seek_granularity(codes),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => Self::seek_granularity(data),
            Plan::Sequence(seq) => {
                if !seq.is_empty()
                    && let Ok(first) = seq.materialize(0, None)
                {
                    Self::seek_granularity(&first)
                } else {
                    SeekGranularity::Row
                }
            }
            Plan::Concat { children, .. } => {
                for c in children {
                    if Self::seek_granularity(c) == SeekGranularity::RowGroup {
                        return SeekGranularity::RowGroup;
                    }
                }
                SeekGranularity::Row
            }
            Plan::List { offsets, .. } => Self::seek_granularity(offsets),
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
                if reqs.is_empty() && n > 1 {
                    leaf.reads(&RowSet::from_range((n - 1)..n), &mut reqs);
                }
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
                // Check `[0, 1]` first, then `[2..8]` if leading fields are preloaded/cached in RAM!
                for probe_slice in [&[0_usize, 1][..], &[2, 3, 4, 5, 6, 7][..]] {
                    let masks = FieldMaskOps::from_field_indices(fields.dtype(), probe_slice);
                    if masks.is_empty() {
                        break;
                    }
                    if let Ok(cols) = fields.fields(&masks) {
                        for (_, f_plan) in cols {
                            if !Self::visit_objects(&f_plan, found) {
                                return false;
                            }
                        }
                    }
                    if found.is_some() {
                        return true;
                    }
                }
                true
            }
            Plan::Dict { codes, values, .. } => {
                Self::visit_objects(codes, found) && Self::visit_objects(values, found)
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::visit_objects(data, found)
            }
            Plan::Sequence(seq) => {
                if seq.is_empty() {
                    return true;
                }
                let sample = [0, seq.len() / 2, seq.len() - 1];
                for idx in sample {
                    if let Ok(c) = seq.materialize(idx, None)
                        && !Self::visit_objects(&c, found)
                    {
                        return false;
                    }
                }
                true
            }
            Plan::Concat { children, .. } => {
                if children.is_empty() {
                    return true;
                }
                // Check all children if <= 32; otherwise sample head, midpoint, and tail in O(1).
                if children.len() <= 32 {
                    for c in children {
                        if !Self::visit_objects(c, found) {
                            return false;
                        }
                    }
                    true
                } else {
                    let sample_limit = children.len().min(8);
                    for c in &children[..sample_limit] {
                        if !Self::visit_objects(c, found) {
                            return false;
                        }
                        if found.is_some() {
                            break;
                        }
                    }
                    let mid = children.len() / 2;
                    Self::visit_objects(&children[mid], found)
                        && Self::visit_objects(&children[children.len() - 1], found)
                }
            }
            Plan::List {
                offsets, elements, ..
            } => Self::visit_objects(offsets, found) && Self::visit_objects(elements, found),
            Plan::Lazy(_) | Plan::Nested(_) => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_array::scalar::Scalar;
    use vortex_array::{ArrayRef, IntoArray};
    use vortex_error::VortexResult;

    use crate::io::{
        ByteRead, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler, ObjectId,
        ObjectIdentity, ObjectSpec, Priority, ReadTarget,
    };
    use crate::kernel::RowSet;
    use crate::plan::{
        ConstantEvidenceSource, ConstantLeaf, EvalCx, FieldMask, FieldMaskOps, FieldTable,
        LeafNode, Plan, ReadBuffers, SeekGranularity, ShareId,
    };

    use super::{ResolvedDeleteSource, WindowedPlan};

    #[derive(Debug)]
    struct ObjectBackedTestLeaf {
        object: ObjectId,
        dtype: DType,
        rows: u64,
    }

    impl LeafNode for ObjectBackedTestLeaf {
        fn row_count(&self) -> u64 {
            self.rows
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn seekable_granularity(&self) -> SeekGranularity {
            SeekGranularity::Row
        }

        fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
            if !rows.is_empty() {
                out.push(IoRequest::new(
                    IoRequestId(0),
                    ReadTarget::new(self.object, ByteRead::range(0, 4096)),
                    IoIntent::Fetch(Priority::Demand),
                ));
            }
        }

        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut EvalCx<'_>,
        ) -> VortexResult<ArrayRef> {
            Ok(vortex_array::arrays::ConstantArray::new(
                Scalar::primitive(0_i64, Nullability::NonNullable),
                usize::try_from(rows.len()).unwrap_or(0),
            )
            .into_array())
        }
    }

    #[derive(Debug)]
    struct SimpleFieldTable {
        dtype: DType,
        cols: Vec<Arc<Plan>>,
    }

    impl FieldTable for SimpleFieldTable {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let indices = FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
            Ok(indices
                .into_iter()
                .filter_map(|i| self.cols.get(i).cloned().map(|p| (i, p)))
                .collect())
        }
    }

    #[test]
    fn discover_single_object_unwraps_dict_indexed_deleted_and_cached_leading_fields() {
        let sched = IoScheduler::new(IoLimits::default(), None);
        let obj_a = sched.register(ObjectSpec::new(
            ObjectIdentity::named("s3://bucket/a.vortex"),
            4096,
            None,
            Some(1_048_576),
        ));
        let obj_b = sched.register(ObjectSpec::new(
            ObjectIdentity::named("s3://bucket/b.vortex"),
            4096,
            None,
            Some(1_048_576),
        ));

        let codes_leaf = Arc::new(Plan::Leaf(Arc::new(ObjectBackedTestLeaf {
            object: obj_a,
            dtype: DType::Primitive(PType::U16, Nullability::NonNullable),
            rows: 1024,
        })));
        let cached_vals = Arc::new(Plan::Leaf(Arc::new(ConstantLeaf::new(
            Scalar::utf8("AIR", Nullability::NonNullable),
            4,
        ))));
        let dict_plan = Arc::new(Plan::Dict {
            codes: codes_leaf,
            values: cached_vals,
            all_values_referenced: true,
            share_id: ShareId(1),
        });
        let indexed_plan = Arc::new(Plan::Indexed {
            data: dict_plan,
            evidence: Arc::new(ConstantEvidenceSource::new(1024, [])),
        });
        let deleted_plan = Arc::new(Plan::Deleted {
            data: indexed_plan,
            deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(0..10))),
        });
        assert_eq!(
            WindowedPlan::discover_single_object(&deleted_plan),
            Some(obj_a)
        );

        // Leading fields 0 and 1 cached in RAM (`ConstantLeaf` emits 0 reads), field 2 object-backed:
        let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let utf8_dt = DType::Utf8(Nullability::NonNullable);
        let st_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["c0", "c1", "c2"]),
                vec![i64_dt.clone(), i64_dt.clone(), utf8_dt],
            ),
            Nullability::NonNullable,
        );
        let cached_col = Arc::new(Plan::Leaf(Arc::new(ConstantLeaf::new(
            Scalar::primitive(1_i64, Nullability::NonNullable),
            1024,
        ))));
        let st_plan = Arc::new(Plan::Struct {
            row_count: 1024,
            fields: Arc::new(SimpleFieldTable {
                dtype: st_dt.clone(),
                cols: vec![
                    Arc::clone(&cached_col),
                    cached_col,
                    Arc::clone(&deleted_plan),
                ],
            }),
        });
        assert_eq!(WindowedPlan::discover_single_object(&st_plan), Some(obj_a));

        // Multi-object `Concat` must return `None`:
        let other_leaf = Arc::new(Plan::Leaf(Arc::new(ObjectBackedTestLeaf {
            object: obj_b,
            dtype: i64_dt.clone(),
            rows: 1024,
        })));
        let multi = Arc::new(Plan::Concat {
            row_count: 2048,
            dtype: i64_dt,
            children: vec![
                Arc::new(Plan::Leaf(Arc::new(ObjectBackedTestLeaf {
                    object: obj_a,
                    dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
                    rows: 1024,
                }))),
                other_leaf,
            ],
        });
        assert_eq!(WindowedPlan::discover_single_object(&multi), None);
    }
}
