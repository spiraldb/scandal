//! Sub-plan row windowing (`Plan::slice`, `WindowedFieldSource`, `WindowedLeaf`, `ResolvedDeleteSource`).
//!
//! Uses only standard `Plan` variants and the 6 core traits (`LeafNode`, `FieldSource`,
//! `DeleteSource`) so any `Split::plan` produced by `Splitter` executes directly in `Scan` with
//! zero redundant rows and zero manual VTables (`AGENTS.md` #1).

mod deferred;
mod zones;

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};

use crate::format::SubtreeDemand;
use crate::io::{IoRequest, ObjectId};
use crate::kernel::RowSet;
use crate::plan::{
    BoundExpression, DecodeContext, DeleteSource, Field, FieldMask, FieldOrdinal, FieldSource,
    IoContext, KeySlice, LeafNode, PartitionSequence, Plan, PreloadedDeletes, ReadBuffers,
    ReadDiscovery, RowSpan, SeekGranularity, SortOrder, SplitAdvice, ZoneSource, masks_for_indices,
};
use crate::plan::{ListMapping, PartitionRowIndex, PartitionSource};

/// A hole in the physical domain of a distributed split. It must keep its
/// extent for row addresses without retaining or opening the skipped child.
#[derive(Debug)]
struct SkippedRows {
    dtype: DType,
    count: u64,
}

impl PartitionSource for SkippedRows {
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn partition_count(&self) -> usize {
        1
    }
    fn may_need_expansion_permit(&self) -> bool {
        false
    }

    fn is_chunk_sequence(&self) -> bool {
        true
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }
    fn partition_plan(&self, _: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        Ok(Arc::new(Plan::Empty {
            dtype: self.dtype.clone(),
        }))
    }
}

impl PartitionRowIndex for SkippedRows {
    fn row_count(&self) -> u64 {
        self.count
    }
    fn partition_row_range(&self, _: usize) -> Range<u64> {
        0..self.count
    }
}

pub(super) fn skipped_interval(dtype: &DType, count: u64) -> Arc<Plan> {
    Plan::from_partition_source(Arc::new(SkippedRows {
        dtype: dtype.clone(),
        count,
    }))
}

/// Pre-resolved 0-I/O [`DeleteSource`] attached to `Split::plan` after coordinator delete resolution.
#[derive(Clone, Debug)]
pub struct ResolvedDeleteSource {
    deleted: RowSet,
}

impl ResolvedDeleteSource {
    /// Wraps a resolved `deleted` `RowSet` so `Scan` workers consume `preloaded()` in 0 I/O.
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
    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn preloaded(&self) -> PreloadedDeletes<'_> {
        PreloadedDeletes::Excluded(&self.deleted)
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        let rows = self.deleted.clone();
        let surviving = surviving.clone();
        Box::pin(io.compute(move |_| Ok(surviving.intersect(&rows))))
    }
}

/// Pre-resolved 0-I/O surviving-row [`DeleteSource`] (`PreloadedDeletes::Included`).
#[derive(Clone, Debug)]
pub struct ResolvedKeepDeleteSource {
    keep: RowSet,
}

impl ResolvedKeepDeleteSource {
    /// Wraps a resolved surviving-row `keep` `RowSet` so consumers evaluate `PreloadedDeletes::Included` in 0 I/O.
    #[must_use]
    pub const fn new(keep: RowSet) -> Self {
        Self { keep }
    }
}

impl DeleteSource for ResolvedKeepDeleteSource {
    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn preloaded(&self) -> PreloadedDeletes<'_> {
        PreloadedDeletes::Included(&self.keep)
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        let rows = self.keep.clone();
        let surviving = surviving.clone();
        Box::pin(io.compute(move |_| Ok(surviving.difference(&rows))))
    }
}

/// [`DeleteSource`] restricted to a contiguous sub-window `[window.start .. window.end)` of `deletes`,
/// shifting row coordinates between local `0..win_len` and parent `window.start..window.end` on
/// lazy `fetch_deleted` so lazy `Plan::Deleted` nodes are never stripped by [`Plan::slice`].
#[derive(Debug)]
pub(crate) struct WindowedDeleteSource {
    deletes: Arc<dyn DeleteSource>,
    window: Range<u64>,
}

impl WindowedDeleteSource {
    /// Creates a new `WindowedDeleteSource` projecting `window` from `deletes`.
    #[must_use]
    pub const fn new(deletes: Arc<dyn DeleteSource>, window: Range<u64>) -> Self {
        Self { deletes, window }
    }
}

impl DeleteSource for WindowedDeleteSource {
    fn is_reusable_metadata(&self) -> bool {
        self.deletes.is_reusable_metadata()
    }

    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        RowSpan::new(self.window.clone()).fetch_deleted(self.deletes.as_ref(), surviving, io)
    }
}

/// [`LeafNode`] restricted to a contiguous sub-window `[window.start .. window.end)` of `leaf`.
#[derive(Debug)]
pub(crate) struct WindowedLeaf {
    leaf: Arc<dyn LeafNode>,
    window: Range<u64>,
}

impl WindowedLeaf {
    /// Creates a new `WindowedLeaf` over `window` within `leaf`.
    #[must_use]
    pub fn new(leaf: Arc<dyn LeafNode>, window: Range<u64>) -> Self {
        let max_rows = leaf.row_count();
        let start = window.start.min(max_rows);
        let end = window.end.min(max_rows).max(start);
        Self {
            leaf,
            window: start..end,
        }
    }

    fn shift_rows(&self, local_rows: &RowSet) -> RowSet {
        RowSpan::new(self.window.clone()).selection_to_parent(local_rows)
    }
}

fn shift_split_advice(
    mut advice: SplitAdvice,
    window: &Range<u64>,
    parent_rows: u64,
) -> SplitAdvice {
    let win_rows = window.end.saturating_sub(window.start);
    if win_rows < parent_rows && parent_rows > 0 {
        advice.estimated_bytes = advice.estimated_bytes.saturating_mul(win_rows) / parent_rows;
    }
    if !advice.preferred_cuts.is_empty() {
        let shifted: Vec<u64> = advice
            .preferred_cuts
            .iter()
            .copied()
            .filter(|&c| c > window.start && c < window.end)
            .map(|c| c - window.start)
            .collect();
        advice.preferred_cuts = Arc::from(shifted);
    }
    advice
}

impl LeafNode for WindowedLeaf {
    fn row_count(&self) -> u64 {
        self.window.end.saturating_sub(self.window.start)
    }

    fn dtype(&self) -> &DType {
        self.leaf.dtype()
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        self.leaf.seekable_granularity()
    }

    fn prefers_full_span_eval(&self) -> bool {
        self.leaf.prefers_full_span_eval()
    }

    fn has_fixed_inputs(&self) -> bool {
        self.leaf.has_fixed_inputs()
    }

    fn split_advice(&self) -> SplitAdvice {
        shift_split_advice(
            self.leaf.split_advice(),
            &self.window,
            self.leaf.row_count(),
        )
    }

    fn slice_window(&self, rows: Range<u64>) -> Option<Arc<dyn LeafNode>> {
        let local_len = self.row_count();
        let start = self.window.start.saturating_add(rows.start.min(local_len));
        let end = self
            .window
            .start
            .saturating_add(rows.end.min(local_len))
            .max(start);
        if let Some(sliced) = self.leaf.slice_window(start..end) {
            return Some(sliced);
        }
        Some(Arc::new(Self::new(Arc::clone(&self.leaf), start..end)))
    }

    fn reads(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<ReadDiscovery> {
        let shifted = self.shift_rows(rows);
        if shifted.is_empty() {
            return Ok(ReadDiscovery::Complete);
        }
        self.leaf.reads(&shifted, buffers, out)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let shifted = self.shift_rows(rows);
        self.leaf.decode(&shifted, bufs, cx)
    }

    fn probe_sorted(
        &self,
        keys: &KeySlice<'_>,
        order: &SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        // Neither sortedness nor read coverage extends past the advertised
        // window. Clipping the results of a wider search cannot recover misses.
        if self.row_count() != self.leaf.row_count() {
            return None;
        }
        self.leaf.probe_sorted(keys, order, bufs)
    }
}

/// Lazy $O(K)$ [`FieldSource`] wrapper restricting projected field plans to `window`.
#[derive(Debug)]
pub(crate) struct WindowedFieldSource {
    parent_rows: u64,
    fields: Arc<dyn FieldSource>,
    window: Range<u64>,
    sliced_fields: Box<[OnceLock<Arc<Plan>>]>,
    validity_cache: OnceLock<Option<Arc<Plan>>>,
}

impl WindowedFieldSource {
    /// Creates a new `WindowedFieldSource` projecting `window` from `fields`.
    pub fn new(
        fields: Arc<dyn FieldSource>,
        parent_rows: u64,
        window: Range<u64>,
    ) -> VortexResult<Self> {
        if window.start > window.end || window.end > parent_rows {
            vortex_bail!("field window {window:?} exceeds {parent_rows} physical rows");
        }
        let nfields = fields
            .dtype()
            .as_struct_fields_opt()
            .map_or(0, |sf| sf.nfields());
        Ok(Self {
            fields,
            parent_rows,
            window,
            sliced_fields: (0..nfields).map(|_| OnceLock::new()).collect(),
            validity_cache: OnceLock::new(),
        })
    }

    fn slice(&self, field: &Arc<Plan>) -> VortexResult<Arc<Plan>> {
        let sliced = field.slice(self.window.clone())?;
        Ok(zones::WindowedZones::attach(field, sliced, &self.window))
    }

    fn try_cached_field_plans(&self, masks: &[FieldMask]) -> Option<Vec<(usize, Arc<Plan>)>> {
        if masks.is_empty() {
            return Some(Vec::new());
        }
        let sf = self.fields.dtype().as_struct_fields_opt()?;
        let mut out = Vec::with_capacity(masks.len());
        for mask in masks {
            let fp = match mask {
                FieldMask::Exact(fp) | FieldMask::Prefix(fp) => fp,
                FieldMask::All => return None,
            };
            // Only whole-field masks (`parts.len() == 1`) may use the whole-field cache;
            // nested subfield masks (e.g. `s.a`) may have pruned sibling subfields.
            if fp.parts().len() != 1 {
                return None;
            }
            let Field::Name(name) = fp.parts().first()? else {
                return None;
            };
            let idx = sf.find(name)?;
            let cached = self.sliced_fields.get(idx)?.get()?;
            if !out.iter().any(|(seen, _)| *seen == idx) {
                out.push((idx, Arc::clone(cached)));
            }
        }
        Some(out)
    }

    /// Returns `true` iff `masks` selects the entire field at `idx` (not a pruned subfield).
    fn mask_selects_whole_field(&self, masks: &[FieldMask], idx: usize) -> bool {
        let Some(sf) = self.fields.dtype().as_struct_fields_opt() else {
            return false;
        };
        let Some(field_name) = sf.field_name(idx) else {
            return false;
        };
        masks.iter().any(|mask| match mask {
            FieldMask::All => true,
            FieldMask::Exact(fp) | FieldMask::Prefix(fp) => {
                fp.parts().len() == 1
                    && matches!(fp.parts().first(), Some(Field::Name(n)) if n == field_name)
            }
        })
    }
}

impl FieldSource for WindowedFieldSource {
    fn dtype(&self) -> &DType {
        self.fields.dtype()
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        if let Some(cached) = self.try_cached_field_plans(masks) {
            return Ok(cached);
        }
        let raw = self.fields.field_plans(masks)?;
        let has_dups = raw
            .iter()
            .enumerate()
            .any(|(i, (idx, _))| raw[..i].iter().any(|(prev, _)| prev == idx));
        raw.into_iter()
            .map(|(idx, field)| {
                if !has_dups
                    && self.mask_selects_whole_field(masks, idx)
                    && let Some(slot) = self.sliced_fields.get(idx)
                {
                    if let Some(cached) = slot.get() {
                        return Ok((idx, Arc::clone(cached)));
                    }
                    let sliced = self.slice(&field)?;
                    let _ = slot.set(Arc::clone(&sliced));
                    return Ok((idx, slot.get().map_or(sliced, Arc::clone)));
                }
                Ok((idx, self.slice(&field)?))
            })
            .collect()
    }

    fn resident_field_plan(&self, field: FieldOrdinal) -> Option<Arc<Plan>> {
        if let Some(slot) = self.sliced_fields.get(field.0) {
            if let Some(cached) = slot.get() {
                return Some(Arc::clone(cached));
            }
            let parent = self.fields.resident_field_plan(field)?;
            let sliced = self.slice(&parent).ok()?;
            let _ = slot.set(Arc::clone(&sliced));
            return Some(slot.get().map_or(sliced, Arc::clone));
        }
        self.slice(&self.fields.resident_field_plan(field)?).ok()
    }

    fn field_zones(&self, input: &BoundExpression, rows: u64) -> Option<Arc<dyn ZoneSource>> {
        if self.window.end - self.window.start != rows {
            return None;
        }
        let source = self.fields.field_zones(input, self.parent_rows)?;
        source
            .window(self.window.clone())
            .or_else(|| zones::WindowedZones::clipped(source, self.parent_rows, &self.window))
    }

    fn may_have_field_index(&self, field: FieldOrdinal) -> bool {
        self.fields.may_have_field_index(field)
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        if let Some(cached) = self.validity_cache.get() {
            return Ok(cached.clone());
        }
        let sliced = self
            .fields
            .validity()?
            .map(|p| p.slice(self.window.clone()))
            .transpose()?;
        let _ = self.validity_cache.set(sliced.clone());
        Ok(self.validity_cache.get().map_or(sliced, Clone::clone))
    }

    fn object_ids(&self) -> Option<Vec<crate::io::ObjectId>> {
        self.fields.object_ids()
    }

    fn seek_granularity(&self) -> Option<crate::plan::SeekGranularity> {
        self.fields.seek_granularity()
    }

    fn split_advice(&self, masks: &[FieldMask]) -> Option<SplitAdvice> {
        let advice = self.fields.split_advice(masks)?;
        Some(shift_split_advice(advice, &self.window, self.parent_rows))
    }
}

impl Plan {
    /// Returns a self-contained `Arc<Plan>` restricted to `[window.start .. window.end)`.
    ///
    /// Fast path: returns `Arc::clone(self)` with zero wrapper allocation when `window` covers `0..self.row_domain().exact_rows()`.
    /// Estimated extents cannot locate a window, even if the estimate matches its end.
    pub fn slice(self: &Arc<Self>, window: Range<u64>) -> VortexResult<Arc<Self>> {
        let Some(total) = self.row_domain().exact_rows() else {
            vortex_bail!("windowing requires exact physical row counts");
        };
        let start = window.start.min(total);
        let end = window.end.min(total).max(start);
        let clamped = start..end;
        if clamped == (0..total) {
            return Ok(Arc::clone(self));
        }
        let win_len = clamped.end - clamped.start;

        Ok(match self.as_ref() {
            Plan::Empty { dtype } => Arc::new(Plan::Empty {
                dtype: dtype.clone(),
            }),
            Plan::Struct { fields, .. } => Arc::new(Plan::Struct {
                row_count: win_len,
                fields: Arc::new(WindowedFieldSource::new(
                    Arc::clone(fields),
                    total,
                    clamped,
                )?),
            }),
            Plan::Leaf(leaf) => {
                if let Some(sliced) = leaf.slice_window(clamped.clone()) {
                    Arc::new(Plan::Leaf(sliced))
                } else {
                    Arc::new(Plan::Leaf(Arc::new(WindowedLeaf::new(
                        Arc::clone(leaf),
                        clamped,
                    ))))
                }
            }
            Plan::Dict {
                codes,
                values,
                share_id,
                shared_values,
                ..
            } => Arc::new(
                Plan::dict(codes.slice(clamped)?, Arc::clone(values), *share_id)
                    .with_shared_values(*shared_values),
            ),
            Plan::Zoned { data, zones } => {
                let sliced = data.slice(clamped.clone())?;
                match zones
                    .partition(data)
                    .and_then(|source| source.window(clamped))
                {
                    Some(source) => Arc::new(Plan::zoned(sliced, source)),
                    None => sliced,
                }
            }
            Plan::Indexed { data, .. } => data.slice(clamped)?,
            Plan::Visibility {
                data,
                visibility: crate::plan::RowVisibility::Preloaded(restriction),
            } => {
                restriction.validate(data)?;
                Arc::new(Plan::selected(
                    data.slice(clamped.clone())?,
                    restriction.local(RowSpan::new(clamped)),
                ))
            }
            Plan::Visibility {
                data,
                visibility: crate::plan::RowVisibility::Deferred(deletes),
            } => {
                let sliced_data = data.slice(clamped.clone())?;
                match deletes.preloaded() {
                    PreloadedDeletes::Excluded(mask) => {
                        let local_del = RowSpan::new(clamped).selection_to_local(mask);
                        if local_del.is_empty() {
                            sliced_data
                        } else {
                            Arc::new(Plan::deleted(
                                sliced_data,
                                Arc::new(ResolvedDeleteSource::new(local_del)),
                            ))
                        }
                    }
                    PreloadedDeletes::Included(keep) => {
                        let local_keep = RowSpan::new(clamped).selection_to_local(keep);
                        if local_keep.len() == win_len {
                            sliced_data
                        } else {
                            Arc::new(Plan::deleted(
                                sliced_data,
                                Arc::new(ResolvedKeepDeleteSource::new(local_keep)),
                            ))
                        }
                    }
                    PreloadedDeletes::Lazy => Arc::new(Plan::deleted(
                        sliced_data,
                        Arc::new(WindowedDeleteSource::new(Arc::clone(deletes), clamped)),
                    )),
                }
            }
            Plan::Concat(PartitionSequence::OnDemand(seq)) => Plan::sequence_window(seq, clamped)?,
            Plan::Concat(seq @ PartitionSequence::Stored(children)) => {
                let mut sliced_children = Vec::new();
                // Seek directly to the first overlap when physical boundaries are known.
                let first = children.locate(clamped.start).map_or(0, |(i, _)| i);
                for (index, child) in children.iter().enumerate().skip(first) {
                    let span = seq.partition_span(index)?;
                    if span.parent_row_range().start >= clamped.end {
                        break;
                    }
                    let local = span.range_to_local(clamped.clone());
                    if !local.is_empty() {
                        sliced_children.push(child.slice(local)?);
                    }
                }
                if sliced_children.len() == 1
                    && let Some(only) = sliced_children.pop()
                {
                    return Ok(only);
                }
                Plan::try_from_partitions(children.dtype().clone(), sliced_children)?
            }
            Plan::List {
                dtype,
                mapping,
                elements,
                validity,
                ..
            } => {
                let mapping = match mapping {
                    ListMapping::Offsets(offsets) => {
                        let offsets_win = if win_len == 0 {
                            0..0
                        } else {
                            clamped.start..clamped.end.checked_add(1).ok_or_else(|| {
                                vortex_error::vortex_err!("list offset window overflow")
                            })?
                        };
                        ListMapping::Offsets(offsets.slice(offsets_win)?)
                    }
                    ListMapping::Views { offsets, sizes } => ListMapping::Views {
                        offsets: offsets.slice(clamped.clone())?,
                        sizes: sizes.slice(clamped.clone())?,
                    },
                };
                Arc::new(Plan::List {
                    row_count: win_len,
                    dtype: dtype.clone(),
                    mapping,
                    elements: Arc::clone(elements),
                    validity: validity.as_ref().map(|v| v.slice(clamped)).transpose()?,
                })
            }
            Plan::Lazy(node) => Arc::new(Plan::Lazy(Arc::new(deferred::Window {
                inner: Arc::clone(node),
                rows: clamped,
            }))),
            Plan::AsyncLeaf(node) => Arc::new(Plan::AsyncLeaf(Arc::new(deferred::Window {
                inner: Arc::clone(node),
                rows: clamped,
            }))),
        })
    }

    /// Inspect stored seek hints, sampling the first field of a struct.
    #[must_use]
    pub fn seek_granularity(&self) -> SeekGranularity {
        match self {
            Plan::Leaf(leaf) => leaf.seekable_granularity(),
            Plan::Struct { fields, .. } => {
                if let Some(hint) = fields.seek_granularity() {
                    return hint;
                }
                let masks = masks_for_indices(fields.dtype(), &[0]);
                if let Ok(cols) = fields.field_plans(&masks)
                    && let Some((_, first)) = cols.first()
                {
                    first.seek_granularity()
                } else {
                    SeekGranularity::Row
                }
            }
            Plan::Dict { codes, .. } => codes.seek_granularity(),
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => data.seek_granularity(),
            Plan::Concat(seq @ PartitionSequence::OnDemand(_)) => {
                if seq.partition_count() > 0
                    && let Ok(first) = seq.partition_plan(0, None)
                {
                    first.seek_granularity()
                } else {
                    SeekGranularity::Row
                }
            }
            Plan::Concat(PartitionSequence::Stored(children)) => {
                for c in children {
                    if c.seek_granularity() == SeekGranularity::RowGroup {
                        return SeekGranularity::RowGroup;
                    }
                }
                SeekGranularity::Row
            }
            Plan::List { mapping, .. } => mapping.offsets().seek_granularity(),
            Plan::Lazy(_) | Plan::AsyncLeaf(_) => SeekGranularity::RowGroup,
            Plan::Empty { .. } => SeekGranularity::Row,
        }
    }

    /// Returns format-supplied [`SplitAdvice`] for `self`, peeling wrapper nodes.
    #[must_use]
    pub fn split_advice(&self, masks: &[FieldMask]) -> Option<SplitAdvice> {
        match self {
            Plan::Leaf(leaf) => Some(leaf.split_advice()),
            Plan::Struct { fields, .. } => fields.split_advice(masks),
            Plan::Dict { codes, .. } => codes.split_advice(masks),
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => data.split_advice(masks),
            Plan::Empty { .. }
            | Plan::Concat(_)
            | Plan::List { .. }
            | Plan::Lazy(_)
            | Plan::AsyncLeaf(_) => None,
        }
    }

    /// Return an object hint when sampled leaves agree. Deferred sequences have no hint.
    ///
    /// Probes at most `FieldOrdinal(0)` per struct chunk with a 1-row `RowSet` (pure synchronous 0-I/O check!).
    #[must_use]
    pub fn discover_single_object(&self) -> Option<ObjectId> {
        let mut found: Option<ObjectId> = None;
        if self.visit_objects(&mut found) {
            found
        } else {
            None
        }
    }

    fn visit_objects(&self, found: &mut Option<ObjectId>) -> bool {
        match self {
            Plan::Empty { .. } => true,
            Plan::Leaf(leaf) => {
                let n = leaf.row_count();
                if n == 0 {
                    return true;
                }
                let mut reqs = Vec::with_capacity(2);
                if leaf
                    .collect_fetches(&RowSet::from_range(0..1), &mut reqs)
                    .is_err()
                {
                    return false;
                }
                if reqs.is_empty()
                    && n > 1
                    && leaf
                        .collect_fetches(&RowSet::from_range((n - 1)..n), &mut reqs)
                        .is_err()
                {
                    return false;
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
                if let Some(ids) = fields.object_ids() {
                    for id in ids {
                        match *found {
                            None => *found = Some(id),
                            Some(existing) if existing != id => return false,
                            Some(_) => {}
                        }
                    }
                    return true;
                }
                // Check `[0, 1]` first, then `[2..8]` if leading fields are preloaded/cached in RAM!
                for probe_slice in [&[0_usize, 1][..], &[2, 3, 4, 5, 6, 7][..]] {
                    let masks = masks_for_indices(fields.dtype(), probe_slice);
                    if masks.is_empty() {
                        break;
                    }
                    if let Ok(cols) = fields.field_plans(&masks) {
                        for (_, f_plan) in cols {
                            if !f_plan.visit_objects(found) {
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
                codes.visit_objects(found) && values.visit_objects(found)
            }
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => data.visit_objects(found),
            // Resolving descriptors just to guess the source can open pruned
            // partitions. Discover object IDs after selecting children instead.
            Plan::Concat(PartitionSequence::OnDemand(_)) => false,
            Plan::Concat(PartitionSequence::Stored(children)) => {
                if children.is_empty() {
                    return true;
                }
                // Check all children if <= 32; otherwise sample head, midpoint, and tail in O(1).
                if children.len() <= 32 {
                    for c in children {
                        if !c.visit_objects(found) {
                            return false;
                        }
                    }
                    true
                } else {
                    let sample_limit = children.len().min(8);
                    for c in &children[..sample_limit] {
                        if !c.visit_objects(found) {
                            return false;
                        }
                        if found.is_some() {
                            break;
                        }
                    }
                    let mid = children.len() / 2;
                    children[mid].visit_objects(found)
                        && children[children.len() - 1].visit_objects(found)
                }
            }
            Plan::List {
                mapping,
                elements,
                validity,
                ..
            } => {
                mapping.columns().all(|p| p.visit_objects(found))
                    && validity.as_deref().is_none_or(|p| p.visit_objects(found))
                    && elements.visit_objects(found)
            }
            Plan::Lazy(_) | Plan::AsyncLeaf(_) => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::future::BoxFuture;
    use vortex_array::ExecutionCtx;
    use vortex_array::arrays::{ConstantArray, PrimitiveArray};
    use vortex_array::dtype::{DType, FieldNames, FieldPath, Nullability, PType, StructFields};
    use vortex_array::scalar::Scalar;
    use vortex_array::{ArrayRef, IntoArray};
    use vortex_error::VortexResult;

    use crate::compile::{EvidenceEvaluator, ScanProgram};
    use crate::io::{
        ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectId,
        ObjectIdentity, ObjectSpec, ReadTarget,
    };
    use crate::kernel::RowSet;
    use crate::plan::{
        ConstantEvidenceSource, ConstantLeaf, DecodeContext, DeleteSource, FieldMask, FieldMaskExt,
        FieldOrdinal, FieldSource, IoContext, LeafNode, Plan, PreloadedDeletes, ReadBuffers,
        RowIdLeaf, SeekGranularity, ShareId,
    };
    use crate::scan::{Scan, ScanOrder, ScanWorkerProgress};

    use super::ResolvedDeleteSource;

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

        fn reads(
            &self,
            rows: &RowSet,
            _: &crate::plan::ReadBuffers,
            out: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            if !rows.is_empty() {
                out.push(IoRequest::new(
                    ReadTarget::new(self.object, ByteRead::range(0, 4096)),
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
            Ok(crate::plan::ReadDiscovery::Complete)
        }

        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            Ok(ConstantArray::new(
                Scalar::primitive(0_i64, Nullability::NonNullable),
                usize::try_from(rows.len()).unwrap_or(0),
            )
            .into_array())
        }
    }

    #[derive(Debug)]
    struct SimpleFieldSource {
        dtype: DType,
        cols: Vec<Arc<Plan>>,
    }

    impl FieldSource for SimpleFieldSource {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let indices = masks.resolve_struct_indices(&self.dtype);
            Ok(indices
                .into_iter()
                .filter_map(|i| self.cols.get(i).cloned().map(|p| (i, p)))
                .collect())
        }
    }

    #[test]
    fn discover_single_object_unwraps_dict_zoned_deleted_and_cached_leading_fields() {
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
        let dict_plan = Arc::new(Plan::dict(codes_leaf, cached_vals, ShareId(1)));
        let zoned_plan = ConstantEvidenceSource::wrap(dict_plan, []);
        let deleted_plan = Arc::new(Plan::deleted(
            zoned_plan,
            Arc::new(ResolvedDeleteSource::new(RowSet::from_range(0..10))),
        ));
        assert_eq!(deleted_plan.discover_single_object(), Some(obj_a));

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
            fields: Arc::new(SimpleFieldSource {
                dtype: st_dt.clone(),
                cols: vec![
                    Arc::clone(&cached_col),
                    cached_col,
                    Arc::clone(&deleted_plan),
                ],
            }),
        });
        assert_eq!(st_plan.discover_single_object(), Some(obj_a));

        // Multi-object `PartitionList` must return `None`:
        let other_leaf = Arc::new(Plan::Leaf(Arc::new(ObjectBackedTestLeaf {
            object: obj_b,
            dtype: i64_dt.clone(),
            rows: 1024,
        })));
        let multi = Plan::from_partitions(
            i64_dt,
            vec![
                Arc::new(Plan::Leaf(Arc::new(ObjectBackedTestLeaf {
                    object: obj_a,
                    dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
                    rows: 1024,
                }))),
                other_leaf,
            ],
        );
        assert_eq!(multi.discover_single_object(), None);
    }

    #[derive(Debug)]
    struct KeepOnlyDeleteSource {
        keep: RowSet,
    }

    impl DeleteSource for KeepOnlyDeleteSource {
        fn preloaded(&self) -> PreloadedDeletes<'_> {
            PreloadedDeletes::Included(&self.keep)
        }

        fn fetch_deleted(
            &self,
            _surviving: &RowSet,
            _io: &mut IoContext<'_>,
        ) -> BoxFuture<'_, VortexResult<RowSet>> {
            panic!("PreloadedDeletes::Included must not call fetch_deleted");
        }
    }

    #[derive(Debug)]
    struct LazyOddDeleteSource;

    impl DeleteSource for LazyOddDeleteSource {
        fn fetch_deleted(
            &self,
            surviving: &RowSet,
            _io: &mut IoContext<'_>,
        ) -> BoxFuture<'_, VortexResult<RowSet>> {
            let odds: Vec<u64> = surviving
                .to_runs_vec()
                .into_iter()
                .flatten()
                .filter(|r| r % 2 == 1)
                .collect();
            Box::pin(async move { Ok(RowSet::from_indices(odds).unwrap()) })
        }
    }

    fn drain_scan_u64(plan: Arc<Plan>) -> Vec<u64> {
        let u64_dt = DType::Primitive(PType::U64, Nullability::NonNullable);
        let program = Arc::new(ScanProgram::project_all(&u64_dt, None));
        let scan = Scan::open(
            plan,
            crate::operator::scan::ScanRequest::from_program(program),
            ScanOrder::RowOrdered,
        )
        .expect("valid scan");
        let mut worker = scan.worker();
        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        let mut out = Vec::new();
        loop {
            match worker.step().expect("step") {
                ScanWorkerProgress::Compute(work) => worker.complete(work.execute()).unwrap(),
                ScanWorkerProgress::Batch(arr) => {
                    let prim = arr.execute::<PrimitiveArray>(&mut ctx).expect("prim");
                    out.extend_from_slice(prim.as_slice::<u64>());
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Blocked(_) => panic!("unexpected block on 0-I/O test plan"),
            }
        }
        out
    }

    #[test]
    fn p0_4_windowed_plan_slice_preserves_preloaded_included_and_lazy_deletes() -> VortexResult<()>
    {
        let base_leaf = Arc::new(Plan::Leaf(Arc::new(RowIdLeaf::new(0, 10))));

        // 1. `PreloadedDeletes::Included` (`keep = {1, 4, 6, 8}`) sliced to `[3..9)`
        //    must retain ONLY `{4, 6, 8}` (never silently strip `Plan::Deleted`!).
        let included_plan = Arc::new(Plan::deleted(
            Arc::clone(&base_leaf),
            Arc::new(KeepOnlyDeleteSource {
                keep: RowSet::from_indices(vec![1, 4, 6, 8]).unwrap(),
            }),
        ));
        let sliced_included = included_plan.slice(3..9)?;
        assert_eq!(drain_scan_u64(sliced_included), vec![4, 6, 8]);

        // 2. `PreloadedDeletes::Lazy` (deletes odd parent rows `{1, 3, 5, 7, 9}`) sliced to `[3..8)`
        //    must shift local `0..5` -> parent `3..8`, delete `{3, 5, 7}`, and emit `{4, 6}`!
        let lazy_plan = Arc::new(Plan::deleted(base_leaf, Arc::new(LazyOddDeleteSource)));
        let sliced_lazy = lazy_plan.slice(3..8)?;
        assert_eq!(drain_scan_u64(sliced_lazy), vec![4, 6]);
        Ok(())
    }

    #[test]
    fn split_advice_snap_cut_and_choose_anchor() {
        use crate::plan::{SplitAdvice, SplitCost};

        let page_advice = SplitAdvice {
            interior_cost: SplitCost::Expensive,
            alignment_rows: 8_192,
            preferred_cuts: Arc::from([100_u64, 250, 400]),
            estimated_bytes: 1_024,
        };
        assert_eq!(page_advice.snap_cut(240, 0..500, 20), Some(250));
        assert_eq!(page_advice.snap_cut(240, 0..500, 5), None);
        // Must be strictly inside bounds (100 is at bounds.start, so excluded).
        assert_eq!(page_advice.snap_cut(105, 100..500, 20), None);

        let aligned_advice = SplitAdvice {
            interior_cost: SplitCost::Moderate,
            alignment_rows: 64,
            preferred_cuts: Arc::from([]),
            estimated_bytes: 2_048,
        };
        assert_eq!(aligned_advice.snap_cut(130, 0..300, 10), Some(128));
        assert_eq!(aligned_advice.snap_cut(60, 64..300, 10), None);
        assert_eq!(aligned_advice.snap_cut(60, 0..64, 10), None);

        let anchor = SplitAdvice::choose_anchor([
            aligned_advice,
            SplitAdvice {
                interior_cost: SplitCost::Expensive,
                alignment_rows: 0,
                preferred_cuts: Arc::from([10_u64]),
                estimated_bytes: 512,
            },
            page_advice.clone(),
        ]);
        assert_eq!(anchor, Some(page_advice));
    }

    #[derive(Debug)]
    struct NativeSliceableTestLeaf {
        window: std::ops::Range<u64>,
    }

    impl LeafNode for NativeSliceableTestLeaf {
        fn row_count(&self) -> u64 {
            self.window.end.saturating_sub(self.window.start)
        }

        fn dtype(&self) -> &DType {
            static DT: DType = DType::Primitive(PType::U64, Nullability::NonNullable);
            &DT
        }

        fn slice_window(&self, rows: std::ops::Range<u64>) -> Option<Arc<dyn LeafNode>> {
            let len = self.row_count();
            let start = self.window.start + rows.start.min(len);
            let end = (self.window.start + rows.end.min(len)).max(start);
            Some(Arc::new(Self { window: start..end }))
        }

        fn reads(
            &self,
            _rows: &RowSet,
            _: &crate::plan::ReadBuffers,
            _out: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            Ok(crate::plan::ReadDiscovery::Complete)
        }

        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let vals: Vec<u64> = rows
                .to_runs_vec()
                .into_iter()
                .flatten()
                .map(|r| self.window.start + r)
                .collect();
            Ok(PrimitiveArray::from_iter(vals).into_array())
        }

        fn probe_sorted(
            &self,
            _keys: &crate::plan::KeySlice<'_>,
            _order: &crate::plan::SortOrder,
            _bufs: &ReadBuffers,
        ) -> Option<VortexResult<RowSet>> {
            Some(Ok(RowSet::from_range(0..self.row_count().min(1))))
        }
    }

    #[test]
    fn native_slice_window_preserves_probe_sorted() -> VortexResult<()> {
        let leaf = Arc::new(Plan::Leaf(Arc::new(NativeSliceableTestLeaf {
            window: 0..100,
        })));
        let sliced = leaf.slice(20..50)?;
        let Plan::Leaf(sliced_leaf) = sliced.as_ref() else {
            return Err(vortex_error::vortex_err!("expected Plan::Leaf"));
        };
        assert_eq!(sliced_leaf.row_count(), 30);
        let keys = crate::plan::KeySlice { len: 0, data: &[] };
        let probed = sliced_leaf.probe_sorted(
            &keys,
            &crate::plan::SortOrder::ascending_sql(),
            &ReadBuffers::default(),
        );
        assert!(matches!(probed, Some(Ok(rows)) if rows == RowSet::from_range(0..1)));
        Ok(())
    }

    #[test]
    fn windowed_plan_slice_preserves_dict_shared_values() -> VortexResult<()> {
        let codes = Arc::new(Plan::Leaf(Arc::new(RowIdLeaf::new(0, 100))));
        let values = Arc::new(Plan::Leaf(Arc::new(ConstantLeaf::new(
            Scalar::from(42_i32),
            8,
        ))));
        for shared in [false, true] {
            let dict = Arc::new(
                Plan::dict(Arc::clone(&codes), Arc::clone(&values), ShareId(7))
                    .with_shared_values(shared),
            );
            let sliced = dict.slice(10..40)?;
            match sliced.as_ref() {
                Plan::Dict { shared_values, .. } => assert_eq!(*shared_values, shared),
                other => {
                    return Err(vortex_error::vortex_err!(
                        "expected Plan::Dict, got {other:?}"
                    ));
                }
            }
        }
        Ok(())
    }

    #[test]
    fn windowed_field_source_memoizes_sliced_fields_and_validity() -> VortexResult<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct CountingFields {
            dtype: DType,
            col: Arc<Plan>,
            val: Arc<Plan>,
            field_calls: AtomicUsize,
            validity_calls: AtomicUsize,
        }

        impl FieldSource for CountingFields {
            fn dtype(&self) -> &DType {
                &self.dtype
            }

            fn field_plans(&self, _masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
                self.field_calls.fetch_add(1, Ordering::Relaxed);
                Ok(vec![(0, Arc::clone(&self.col))])
            }

            fn resident_field_plan(&self, field: FieldOrdinal) -> Option<Arc<Plan>> {
                (field.0 == 0).then(|| Arc::clone(&self.col))
            }

            fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
                self.validity_calls.fetch_add(1, Ordering::Relaxed);
                Ok(Some(Arc::clone(&self.val)))
            }
        }

        let schema = DType::Struct(
            StructFields::new(
                FieldNames::from(["a"]),
                vec![DType::Primitive(PType::U64, Nullability::NonNullable)],
            ),
            Nullability::Nullable,
        );
        let inner = Arc::new(CountingFields {
            dtype: schema.clone(),
            col: Arc::new(Plan::Leaf(Arc::new(RowIdLeaf::new(0, 100)))),
            val: Arc::new(Plan::Leaf(Arc::new(ConstantLeaf::new(
                Scalar::from(true),
                100,
            )))),
            field_calls: AtomicUsize::new(0),
            validity_calls: AtomicUsize::new(0),
        });
        let windowed = super::WindowedFieldSource::new(Arc::clone(&inner) as _, 100, 10..60)?;
        let mask_a = [FieldMask::Exact(FieldPath::from_name("a"))];

        let first = windowed.field_plans(&mask_a)?;
        let second = windowed.field_plans(&mask_a)?;
        assert_eq!(first.len(), 1);
        assert_eq!(second.len(), 1);
        assert!(Arc::ptr_eq(&first[0].1, &second[0].1));
        assert_eq!(inner.field_calls.load(Ordering::Relaxed), 1);

        let resident = windowed.resident_field_plan(FieldOrdinal(0)).unwrap();
        assert!(Arc::ptr_eq(&first[0].1, &resident));

        let v1 = windowed.validity()?.unwrap();
        let v2 = windowed.validity()?.unwrap();
        assert!(Arc::ptr_eq(&v1, &v2));
        assert_eq!(inner.validity_calls.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[test]
    fn windowed_field_source_does_not_cache_pruned_nested_subfield_as_whole_field()
    -> VortexResult<()> {
        use crate::plan::Field;
        #[derive(Debug)]
        struct NestedFields {
            dtype: DType,
            only_a: Arc<Plan>,
            only_b: Arc<Plan>,
            whole: Arc<Plan>,
        }

        impl FieldSource for NestedFields {
            fn dtype(&self) -> &DType {
                &self.dtype
            }

            fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
                let plan = if masks.iter().any(|m| matches!(m, FieldMask::All)) {
                    Arc::clone(&self.whole)
                } else if masks.iter().any(|m| match m {
                    FieldMask::Exact(fp) | FieldMask::Prefix(fp) => {
                        fp.parts().len() == 2 && fp.parts()[1] == Field::from("a")
                    }
                    FieldMask::All => false,
                }) {
                    Arc::clone(&self.only_a)
                } else if masks.iter().any(|m| match m {
                    FieldMask::Exact(fp) | FieldMask::Prefix(fp) => {
                        fp.parts().len() == 2 && fp.parts()[1] == Field::from("b")
                    }
                    FieldMask::All => false,
                }) {
                    Arc::clone(&self.only_b)
                } else {
                    Arc::clone(&self.whole)
                };
                Ok(vec![(0, plan)])
            }

            fn resident_field_plan(&self, field: FieldOrdinal) -> Option<Arc<Plan>> {
                (field.0 == 0).then(|| Arc::clone(&self.whole))
            }
        }

        let make_struct_leaf = |names: &[&str]| -> Arc<Plan> {
            let fields = vec![DType::Primitive(PType::I32, Nullability::NonNullable); names.len()];
            let dt = DType::Struct(
                StructFields::new(FieldNames::from_iter(names.iter().copied()), fields),
                Nullability::NonNullable,
            );
            Arc::new(Plan::Empty { dtype: dt })
        };
        let nested_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["a", "b"]),
                vec![
                    DType::Primitive(PType::I32, Nullability::NonNullable),
                    DType::Primitive(PType::I32, Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        );
        let schema = DType::Struct(
            StructFields::new(FieldNames::from(["s"]), vec![nested_dt]),
            Nullability::NonNullable,
        );
        let inner = Arc::new(NestedFields {
            dtype: schema,
            only_a: make_struct_leaf(&["a"]),
            only_b: make_struct_leaf(&["b"]),
            whole: make_struct_leaf(&["a", "b"]),
        });
        let windowed = super::WindowedFieldSource::new(inner, 100, 10..60)?;

        // Querying pruned nested subfield `s.a` must NOT populate `sliced_fields[0]`.
        let mask_sa = [FieldMask::Exact(FieldPath::from_iter([
            Field::from("s"),
            Field::from("a"),
        ]))];
        let pa = windowed.field_plans(&mask_sa)?;
        assert_eq!(pa[0].1.dtype().as_struct_fields_opt().unwrap().nfields(), 1);

        // Subsequent `s.b`, `FieldMask::All`, and `resident_field_plan(0)` must NOT see stale `only_a`.
        let mask_sb = [FieldMask::Exact(FieldPath::from_iter([
            Field::from("s"),
            Field::from("b"),
        ]))];
        let pb = windowed.field_plans(&mask_sb)?;
        assert_eq!(
            pb[0]
                .1
                .dtype()
                .as_struct_fields_opt()
                .unwrap()
                .field_name(0),
            Some(&vortex_array::dtype::FieldName::from("b"))
        );

        let all = windowed.field_plans(&[FieldMask::All])?;
        assert_eq!(
            all[0].1.dtype().as_struct_fields_opt().unwrap().nfields(),
            2
        );

        let resident = windowed.resident_field_plan(FieldOrdinal(0)).unwrap();
        assert_eq!(
            resident.dtype().as_struct_fields_opt().unwrap().nfields(),
            2
        );
        assert!(Arc::ptr_eq(&all[0].1, &resident));
        Ok(())
    }

    #[test]
    fn windowed_leaf_forwards_full_span_eval_and_fixed_inputs() {
        #[derive(Debug)]
        struct FlagLeaf {
            dtype: DType,
            full_span: bool,
            fixed: bool,
        }

        impl LeafNode for FlagLeaf {
            fn row_count(&self) -> u64 {
                10
            }
            fn dtype(&self) -> &DType {
                &self.dtype
            }
            fn prefers_full_span_eval(&self) -> bool {
                self.full_span
            }
            fn has_fixed_inputs(&self) -> bool {
                self.fixed
            }
            fn reads(
                &self,
                _rows: &RowSet,
                _: &crate::plan::ReadBuffers,
                _out: &mut Vec<IoRequest>,
            ) -> VortexResult<crate::plan::ReadDiscovery> {
                Ok(crate::plan::ReadDiscovery::Complete)
            }
            fn decode(
                &self,
                _rows: &RowSet,
                _bufs: &ReadBuffers,
                _cx: &mut DecodeContext<'_>,
            ) -> VortexResult<ArrayRef> {
                unreachable!()
            }
        }

        let dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        for (full_span, fixed) in [(false, false), (true, false), (false, true), (true, true)] {
            let leaf: Arc<dyn LeafNode> = Arc::new(FlagLeaf {
                dtype: dt.clone(),
                full_span,
                fixed,
            });
            let windowed = super::WindowedLeaf::new(leaf, 2..7);
            assert_eq!(windowed.prefers_full_span_eval(), full_span);
            assert_eq!(windowed.has_fixed_inputs(), fixed);
        }
    }
}
