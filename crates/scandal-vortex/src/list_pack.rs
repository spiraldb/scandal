//! `LeafNode`, `NestedNode`, and `ListLowerer` / `ListViewLowerer` for Vortex `List` layouts.

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::arrays::{ChunkedArray, ConstantArray, DictArray, ListArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::NumericOperator;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::segments::SegmentSource;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::morsel::ListRegime;
use scandal::plan::{
    EvalCx, IoCx, IoRequest, KeySlice, LeafNode, NestedNode, Plan, ReadBuffers, RowSet,
    SeekGranularity, SortOrder,
};

use super::registry::{VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `ListLayout` (`vortex.list`).
#[derive(Debug, Default)]
pub struct ListLowerer;

impl VortexLayoutLowerer for ListLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.list")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_list_layout(layout, cx)
    }
}

/// Alias `VortexLayoutLowerer` for `"vortex.listview"` custom/legacy layouts.
#[derive(Debug, Default)]
pub struct ListViewLowerer;

impl VortexLayoutLowerer for ListViewLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.listview")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_list_layout(layout, cx)
    }
}

fn lower_list_layout(layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
    let full_rows = layout.row_count();
    let window = cx
        .row_window()
        .map(|w| w.start.min(full_rows)..w.end.min(full_rows))
        .unwrap_or(0..full_rows);
    let row_count = window.end.saturating_sub(window.start);

    let Some(elements_layout) = layout.slot(0)? else {
        vortex_bail!("ListLayout missing elements child slot 0");
    };
    let Some(offsets_layout) = layout.slot(1)? else {
        vortex_bail!("ListLayout missing offsets child slot 1");
    };
    let validity_layout = layout.slot(2)?;

    let offsets_window = if row_count == 0 {
        0..0
    } else {
        window.start..(window.end + 1)
    };
    let offsets = cx
        .with_row_window(Some(offsets_window))
        .lower(&offsets_layout)?;
    // Elements live in element-row space `0..elements_layout.row_count()`, NOT parent row space!
    let elements = cx
        .with_row_window(None)
        .with_retained_segments()
        .lower(&elements_layout)?;
    let validity = match validity_layout {
        Some(v_layout) => Some(cx.with_row_window(Some(window)).lower(&v_layout)?),
        None => None,
    };

    let leaf = VortexListLeaf {
        dtype: layout.dtype().clone(),
        row_count,
        elements,
        offsets,
        validity,
        session: cx.session().clone(),
    };
    Ok(Arc::new(Plan::Leaf(Arc::new(leaf))))
}

/// Sans-IO [`LeafNode`] executing Vortex `ListLayout` (`vortex.list`) across `offsets`,
/// `elements`, and optional `validity` child plans.
#[derive(Debug)]
pub struct VortexListLeaf {
    dtype: DType,
    row_count: u64,
    elements: Arc<Plan>,
    offsets: Arc<Plan>,
    validity: Option<Arc<Plan>>,
    session: VortexSession,
}

impl VortexListLeaf {
    fn collect_plan_reads(plan: &Plan, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() {
            return;
        }
        match plan {
            Plan::Leaf(leaf) => leaf.reads(rows, out),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::collect_plan_reads(data, rows, out);
            }
            Plan::Concat { children, .. } => {
                let mut offset = 0u64;
                for child in children {
                    let len = child.row_count();
                    let end = offset.saturating_add(len);
                    let local = rows.intersect(&RowSet::from_range(offset..end));
                    if !local.is_empty() {
                        let shifted = shift_row_set(&local, offset);
                        Self::collect_plan_reads(child, &shifted, out);
                    }
                    offset = end;
                }
            }
            Plan::Dict { codes, values, .. } => {
                Self::collect_plan_reads(codes, rows, out);
                let val_rows = RowSet::from_range(0..values.row_count());
                Self::collect_plan_reads(values, &val_rows, out);
            }
            _ => {}
        }
    }

    fn decode_child_plan(
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        match plan {
            Plan::Leaf(leaf) => leaf.decode(rows, bufs, cx),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::decode_child_plan(data, rows, bufs, cx)
            }
            Plan::Concat {
                children, dtype, ..
            } => {
                if rows.is_empty() {
                    return Canonical::try_empty(dtype).map(IntoArray::into_array);
                }
                if children.len() == 1 {
                    return Self::decode_child_plan(&children[0], rows, bufs, cx);
                }
                let mut chunks = Vec::new();
                let mut offset = 0u64;
                for child in children {
                    let len = child.row_count();
                    let end = offset.saturating_add(len);
                    let local = rows.intersect(&RowSet::from_range(offset..end));
                    if !local.is_empty() {
                        let shifted = shift_row_set(&local, offset);
                        chunks.push(Self::decode_child_plan(child, &shifted, bufs, cx)?);
                    }
                    offset = end;
                }
                match chunks.len() {
                    0 => Canonical::try_empty(dtype).map(IntoArray::into_array),
                    1 => Ok(chunks.remove(0)),
                    _ => Ok(ChunkedArray::try_new(chunks, dtype.clone())?.into_array()),
                }
            }
            Plan::Dict { codes, values, .. } => {
                let codes_arr = Self::decode_child_plan(codes, rows, bufs, cx)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                let values_arr = Self::decode_child_plan(values, &val_rows, bufs, cx)?;
                Ok(DictArray::try_new(codes_arr, values_arr)?.into_array())
            }
            _ => vortex_bail!("unsupported child plan inside VortexListLeaf"),
        }
    }
}

fn shift_row_set(rows: &RowSet, offset: u64) -> RowSet {
    if offset == 0 {
        return rows.clone();
    }
    let runs: Vec<_> = rows
        .to_runs_vec()
        .into_iter()
        .map(|r| (r.start - offset)..(r.end - offset))
        .collect();
    RowSet::from_ranges(runs)
}

impl LeafNode for VortexListLeaf {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        let Some(bounds) = rows.bounds() else {
            return;
        };
        let lo = bounds.start.min(self.row_count);
        let hi = bounds.end.min(self.row_count);
        if lo >= hi {
            return;
        }
        let offsets_rows = RowSet::from_range(lo..(hi + 1));
        Self::collect_plan_reads(&self.offsets, &offsets_rows, out);

        // Estimate element window conservatively when `elements` is multi-chunk:
        // if uniform/bounded or small chunk count, read all overlapping element chunks;
        // `elements.row_count()` covers all elements in `0..N_elem`.
        let elem_total = self.elements.row_count();
        if elem_total > 0 {
            let elem_rows = RowSet::from_range(0..elem_total);
            Self::collect_plan_reads(&self.elements, &elem_rows, out);
        }

        if let Some(ref val_plan) = self.validity {
            let val_rows = RowSet::from_range(lo..hi);
            Self::collect_plan_reads(val_plan, &val_rows, out);
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let Some(bounds) = rows.bounds() else {
            return Canonical::try_empty(&self.dtype).map(IntoArray::into_array);
        };
        let lo = bounds.start.min(self.row_count);
        let hi = bounds.end.min(self.row_count);
        if lo >= hi {
            return Canonical::try_empty(&self.dtype).map(IntoArray::into_array);
        }

        let offsets_rows = RowSet::from_range(lo..(hi + 1));
        let offsets_raw = Self::decode_child_plan(&self.offsets, &offsets_rows, bufs, cx)?;
        if offsets_raw.is_empty() {
            return Canonical::try_empty(&self.dtype).map(IntoArray::into_array);
        }

        let mut exec_ctx = self.session.create_execution_ctx();
        let elem_start = offsets_raw
            .execute_scalar(0, &mut exec_ctx)?
            .as_primitive()
            .as_::<u64>()
            .ok_or_else(|| vortex_error::vortex_err!("list start offset does not fit in u64"))?;
        let elem_end = offsets_raw
            .execute_scalar(offsets_raw.len() - 1, &mut exec_ctx)?
            .as_primitive()
            .as_::<u64>()
            .ok_or_else(|| vortex_error::vortex_err!("list end offset does not fit in u64"))?;

        let elements = if elem_start < elem_end {
            let elem_rows = RowSet::from_range(elem_start..elem_end);
            Self::decode_child_plan(&self.elements, &elem_rows, bufs, cx)?
        } else {
            let elem_dtype = self
                .dtype
                .as_list_element_opt()
                .map(|d| d.as_ref().clone())
                .ok_or_else(|| vortex_error::vortex_err!("expected List DType"))?;
            Canonical::try_empty(&elem_dtype)?.into_array()
        };

        let rebased_offsets = if elem_start == 0 {
            offsets_raw
        } else {
            let sub = ConstantArray::new(elem_start, offsets_raw.len())
                .into_array()
                .cast(offsets_raw.dtype().clone())?;
            offsets_raw.numeric(sub, NumericOperator::Sub)?
        };

        let validity = match (&self.validity, self.dtype.nullability()) {
            (Some(val_plan), _) => {
                let val_rows = RowSet::from_range(lo..hi);
                Validity::Array(Self::decode_child_plan(val_plan, &val_rows, bufs, cx)?)
            }
            (None, Nullability::Nullable) => Validity::AllValid,
            (None, Nullability::NonNullable) => Validity::NonNullable,
        };

        let mut list =
            ListArray::try_new(elements, rebased_offsets, validity, &mut exec_ctx)?.into_array();

        if let Some(sub_mask) = rows.slice_to_mask(lo..hi)
            && !sub_mask.all_true()
        {
            list = list.filter(sub_mask)?;
        }
        Ok(list)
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

/// [`NestedNode`] for Vortex `List` / `ListView` layouts, classifying list reads
/// via [`ListRegime`] and packing child element ranges via [`ListPack`](scandal::morsel::ListPack).
pub struct VortexListNode {
    layout: LayoutRef,
    dtype: DType,
    row_count: u64,
    segments: Arc<dyn SegmentSource>,
    session: VortexSession,
}

impl fmt::Debug for VortexListNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexListNode")
            .field("dtype", &self.dtype)
            .field("row_count", &self.row_count)
            .finish_non_exhaustive()
    }
}

impl VortexListNode {
    /// Creates a new `VortexListNode`.
    #[must_use]
    pub fn new(
        layout: LayoutRef,
        segments: Arc<dyn SegmentSource>,
        session: VortexSession,
    ) -> Self {
        let dtype = layout.dtype().clone();
        let row_count = layout.row_count();
        Self {
            layout,
            dtype,
            row_count,
            segments,
            session,
        }
    }

    /// Returns the underlying `LayoutRef`.
    #[must_use]
    pub fn layout(&self) -> &LayoutRef {
        &self.layout
    }

    /// Returns the backing `SegmentSource`.
    #[must_use]
    pub fn segments(&self) -> &Arc<dyn SegmentSource> {
        &self.segments
    }

    /// Returns the `VortexSession`.
    #[must_use]
    pub fn session(&self) -> &VortexSession {
        &self.session
    }

    /// Classifies a list read into `Small`, `Medium`, `Large`, or `Giant` using [`ListRegime`].
    #[must_use]
    pub fn classify_regime(total_elements: usize, selected_rows: usize) -> ListRegime {
        ListRegime::classify(
            u64::try_from(total_elements).unwrap_or(u64::MAX),
            u64::try_from(selected_rows).unwrap_or(u64::MAX),
        )
    }
}

impl NestedNode for VortexListNode {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute(
        &self,
        _rows: &RowSet,
        _masks: &[scandal::plan::FieldMask],
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        Box::pin(
            async move { vortex_bail!("VortexListNode::execute requires IoCx segment wiring") },
        )
    }
}
