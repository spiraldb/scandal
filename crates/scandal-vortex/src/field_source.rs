//! Lazy $O(K)$ `FieldSource` implementation for Vortex `StructLayout`.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::SegmentSpec;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::struct_::Struct;

use crate::registry::{DecodedSegmentCache, VortexLowerCx, VortexSharedState};
use crate::stats::VortexZoneSource;
use scandal::cache::PlanCacheIdentity;
use scandal::format::SubtreeDemand;
use scandal::io::{ByteRead, FetchPriority, IoIntent, ObjectId, ReadTarget};
use scandal::kernel::{RowSet, ZoneGallop};
use scandal::plan::{
    BoundExpression, BoundFieldExt, FieldMask, FieldMaskExt, FieldOrdinal, FieldSource, IoRequest,
    LeafNode, Plan, ReadPreview, SplitAdvice, SplitCost, ZoneSource,
};

/// Shared memo table of narrowed per-field [`SubtreeDemand`]s across all morsels of one `StructLayout`.
pub type SharedFieldDemands = Arc<RwLock<FxHashMap<usize, Option<Arc<SubtreeDemand>>>>>;

/// Lazy $O(K)$ [`FieldSource`] backed by a Vortex `StructLayout`.
///
/// Only lowers the projected child layouts requested by [`FieldSource::field_plans`],
/// avoiding $O(N)$ work on wide tables (e.g. 1,000+ columns when projecting $K=5$),
/// and caches lowered `Arc<Plan>`s per projected field so `collect_reads` and `decode_plan`
/// never re-lower the same field twice.
pub struct VortexFieldSource {
    layout: LayoutRef,
    cx: VortexLowerCx,
    shared_field_demands: Option<SharedFieldDemands>,
    cached_fields: RwLock<FxHashMap<usize, Arc<Plan>>>,
    cached_validity: RwLock<Option<Option<Arc<Plan>>>>,
}

impl fmt::Debug for VortexFieldSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFieldSource")
            .field("dtype", self.layout.dtype())
            .field("nchildren", &self.layout.nchildren())
            .field("row_window", &self.cx.row_window())
            .finish_non_exhaustive()
    }
}

impl VortexFieldSource {
    /// Defer a struct's fields with the same scope that selected the layout.
    #[must_use]
    pub fn new(layout: LayoutRef, cx: VortexLowerCx) -> Self {
        Self {
            layout,
            cx,
            shared_field_demands: None,
            cached_fields: RwLock::new(FxHashMap::default()),
            cached_validity: RwLock::new(None),
        }
    }

    /// Attaches a shared per-field narrowed [`SubtreeDemand`] cache shared across all morsels of one
    /// `StructLayout`, so `SubtreeDemand::narrow_struct_field` runs at most once per projected field.
    #[must_use]
    pub(crate) fn with_shared_field_demands(mut self, shared: Option<SharedFieldDemands>) -> Self {
        self.shared_field_demands = shared;
        self
    }

    /// Synchronously pre-lowers a small demanded column set for built-in layouts so
    /// [`FieldSource::resident_field_plan`] immediately hits fixed-input fast paths without
    /// compute-queue roundtrips per morsel. Wide projections (`> 32` columns) stay lazy.
    #[must_use]
    pub(crate) fn pre_lower_demanded(self) -> Self {
        const MAX_EAGER_PRELOWER_FIELDS: usize = 32;
        if !self.cx.registry().is_builtin() {
            return self;
        }
        let Some(demand) = self.cx.demand() else {
            return self;
        };
        let num_fields = self.layout.nslots().saturating_sub(1);
        let indices = demand
            .field_masks()
            .resolve_struct_indices(self.layout.dtype());
        if indices.is_empty() || indices.len() > MAX_EAGER_PRELOWER_FIELDS {
            return self;
        }
        for idx in indices {
            if idx < num_fields {
                let _ = self.get_or_lower_field(idx, num_fields);
            }
        }
        self
    }

    fn get_or_lower_field(&self, field_idx: usize, num_fields: usize) -> VortexResult<Arc<Plan>> {
        if field_idx >= num_fields {
            vortex_bail!(
                "FieldOrdinal({field_idx}) out of bounds for StructLayout with {num_fields} fields"
            );
        }
        if let Some(existing) = self.cached_fields.read().get(&field_idx).cloned() {
            return Ok(existing);
        }
        let Some(child) = self
            .cx
            .shared_state()
            .get_or_try_slot(&self.layout, field_idx + 1)?
        else {
            vortex_bail!(
                "missing StructLayout slot {} for FieldOrdinal({field_idx})",
                field_idx + 1
            );
        };
        let cx = self.cx.field_cached(
            self.layout.dtype(),
            field_idx,
            child.dtype(),
            self.shared_field_demands.as_ref(),
        )?;
        let plan = cx.lower(&child)?;
        let mut guard = self.cached_fields.write();
        let entry = guard.entry(field_idx).or_insert_with(|| Arc::clone(&plan));
        Ok(Arc::clone(entry))
    }

    /// Lazily lowers `StructLayout` `slot(0)` validity when the struct is nullable.
    pub fn validity_plan(&self) -> VortexResult<Option<Arc<Plan>>> {
        if let Some(existing) = self.cached_validity.read().as_ref() {
            return Ok(existing.clone());
        }
        let lowered = if self.layout.dtype().is_nullable()
            && let Some(validity_layout) =
                self.cx.shared_state().get_or_try_slot(&self.layout, 0)?
        {
            Some(
                self.cx
                    .metadata(self.cx.row_window())
                    .lower(&validity_layout)?,
            )
        } else {
            None
        };
        *self.cached_validity.write() = Some(lowered.clone());
        Ok(lowered)
    }
}

impl FieldSource for VortexFieldSource {
    fn file_row_offset(&self) -> Option<u64> {
        // Only root layouts still in file coordinates retain object identity.
        // A nested field or chunk may have a different origin.
        self.cx.object_identity()?;
        Some(self.cx.row_window().map_or(0, |rows| rows.start))
    }

    fn flat_field_leaf(&self, field: FieldOrdinal) -> VortexResult<Option<Arc<dyn LeafNode>>> {
        let plan = self.get_or_lower_field(field.0, self.layout.nslots().saturating_sub(1))?;
        let mut node = plan.as_ref();
        while let Plan::Zoned { data, .. } | Plan::Indexed { data, .. } = node {
            node = data.as_ref();
        }
        Ok(match node {
            Plan::Leaf(leaf) => Some(Arc::clone(leaf)),
            _ => None,
        })
    }

    fn field_zones(&self, input: &BoundExpression, rows: u64) -> Option<Arc<dyn ZoneSource>> {
        // A custom lowerer can change the meaning of a child. Only the
        // built-in mapping can answer from descriptors before field lowering.
        if self.cx.should_skip_zone_evidence() || !self.cx.registry().is_builtin() {
            return None;
        }
        let field = input.physical_field(self.layout.dtype())?;
        let child = self
            .cx
            .shared_state()
            .get_or_try_slot(&self.layout, field.0 + 1)
            .ok()??;
        if child.row_count() != self.layout.row_count() || child.dtype() != input.dtype() {
            return None;
        }
        let view = self.cx.row_window().unwrap_or(0..child.row_count());
        if view.end.checked_sub(view.start)? != rows || view.end > child.row_count() {
            return None;
        }
        Some(Arc::new(
            VortexZoneSource::for_layout(&child, &self.cx).ok()??,
        ))
    }

    fn resident_field_plan(&self, field: scandal::plan::FieldOrdinal) -> Option<Arc<Plan>> {
        self.cached_fields.try_read()?.get(&field.0).cloned()
    }

    fn may_have_field_index(&self, _field: FieldOrdinal) -> bool {
        !self.cx.registry().is_builtin()
    }

    fn preview_reads(
        &self,
        field: FieldOrdinal,
        row_count: u64,
        rows: &RowSet,
    ) -> Option<ReadPreview> {
        if !self.cx.registry().is_builtin() {
            return None;
        }
        let view = self.cx.row_window().unwrap_or(0..self.layout.row_count());
        if view.end.checked_sub(view.start)? != row_count || view.end > self.layout.row_count() {
            return None;
        }
        let shared = self.cx.shared_state();
        preview_struct_field_reads(
            &self.layout,
            self.cx.segment_map(),
            self.cx.object_id(),
            &view,
            None,
            Some(shared),
            shared.resident_decoded_segments(),
            field,
            rows,
        )
    }

    fn object_ids(&self) -> Option<Vec<ObjectId>> {
        Some(vec![self.cx.object_id()])
    }

    fn dtype(&self) -> &DType {
        self.layout.dtype()
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        self.validity_plan()
    }

    fn field_plans(
        &self,
        masks: &[scandal::plan::FieldMask],
    ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let num_fields = self.layout.nslots().saturating_sub(1);
        let indices = masks.resolve_struct_indices(self.layout.dtype());
        let mut out = Vec::with_capacity(indices.len());
        for idx in indices {
            if idx < num_fields {
                let plan = self.get_or_lower_field(idx, num_fields)?;
                out.push((idx, plan));
            }
        }
        Ok(out)
    }

    fn split_advice(&self, masks: &[FieldMask]) -> Option<SplitAdvice> {
        let view = self
            .cx
            .row_window()
            .unwrap_or_else(|| 0..self.layout.row_count());
        let mut demand = crate::splits::SplitDemand::new(self.cx.demand(), self.layout.dtype());
        demand.masks = Some(masks);
        let preferred_cuts: Arc<[u64]> =
            match demand.boundaries(&self.layout, None, self.cx.shared_state()) {
                Ok(bounds) => bounds
                    .iter()
                    .copied()
                    .filter(|&c| c > view.start && c < view.end)
                    .map(|c| c - view.start)
                    .collect::<Vec<_>>()
                    .into(),
                Err(_) => Arc::from([]),
            };
        Some(SplitAdvice {
            interior_cost: SplitCost::Moderate,
            alignment_rows: 8_192,
            preferred_cuts,
            estimated_bytes: 0,
        })
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        if self.cx.in_list_elements() {
            return None;
        }
        let object = self.cx.object_identity().cloned()?;
        let full_rows = self.layout.row_count();
        let row_range = self.cx.row_window().unwrap_or(0..full_rows);
        Some(
            PlanCacheIdentity::new("vortex", object, row_range)
                .with_extra(struct_cache_extra(&self.layout)),
        )
    }
}

fn struct_cache_extra(layout: &LayoutRef) -> Vec<u8> {
    let mut extra = Vec::with_capacity(64);
    extra.extend_from_slice(b"vortex.struct:");
    extra.extend_from_slice(layout.encoding_id().as_ref().as_bytes());
    extra.push(0);
    extra.extend_from_slice(&(layout.nchildren() as u64).to_le_bytes());
    if let DType::Struct(sf, _) = layout.dtype() {
        extra.extend_from_slice(&(sf.nfields() as u64).to_le_bytes());
        for name in sf.names().iter().take(16) {
            let bytes = name.as_ref().as_bytes();
            extra.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            extra.extend_from_slice(bytes);
        }
    }
    let mut segs = 0usize;
    for node in layout.depth_first_traversal().flatten() {
        for sid in node.segment_ids() {
            extra.extend_from_slice(&(*sid).to_le_bytes());
            segs += 1;
            if segs >= 8 {
                return extra;
            }
        }
    }
    extra
}

impl VortexLowerCx {
    /// Step into one field. Sibling rows must stay aligned and a nullable
    /// parent's validity still controls membership.
    pub fn field(&self, parent: &DType, field: usize, dtype: &DType) -> VortexResult<Self> {
        self.field_cached(parent, field, dtype, None)
    }

    fn field_cached(
        &self,
        parent: &DType,
        field: usize,
        dtype: &DType,
        cache: Option<&SharedFieldDemands>,
    ) -> VortexResult<Self> {
        let Some(name) = parent
            .as_struct_fields_opt()
            .and_then(|fields| fields.field_name(field).cloned())
        else {
            vortex_bail!("missing field {field} in {parent}");
        };
        let demand = if let Some(cached) = cache.and_then(|cache| cache.read().get(&field).cloned())
        {
            cached
        } else {
            let child = self.demand().map(|q| {
                let demand = if parent.is_nullable() {
                    q.clone()
                        .under_parent_filter()
                        .narrow_struct_field(name, dtype)
                } else {
                    q.narrow_struct_field(name, dtype)
                };
                Arc::new(demand)
            });
            if let Some(cache) = cache {
                cache.write().insert(field, child.clone());
            }
            child
        };
        Ok(self
            .clone()
            .with_target_morsel_rows(None)
            .with_partitioned_struct()
            .with_demand(demand))
    }
}

/// Non-blocking preview of physical reads required for a single top-level struct `field` over
/// `view` and local selection `rows`, without lowering the field or performing I/O.
#[allow(clippy::too_many_arguments)]
pub(crate) fn preview_struct_field_reads(
    root: &LayoutRef,
    segment_map: &[SegmentSpec],
    object_id: ObjectId,
    view: &Range<u64>,
    preloaded: Option<&FxHashMap<u32, BufferHandle>>,
    shared_state: Option<&VortexSharedState>,
    decoded_cache: Option<&DecodedSegmentCache>,
    field: FieldOrdinal,
    rows: &RowSet,
) -> Option<ReadPreview> {
    if root.as_opt::<Struct>().is_none() || view.end > root.row_count() {
        return None;
    }
    let num_fields = root.nslots().saturating_sub(1);
    if field.0 >= num_fields {
        return None;
    }
    if rows.is_empty() || view.is_empty() {
        return Some(ReadPreview::Exact(Vec::new()));
    }
    let child = peek_slot(root, field.0 + 1, shared_state)?;
    if child.row_count() != root.row_count() {
        return None;
    }
    let mut reads = Vec::new();
    let mut is_estimate = false;
    collect_layout_preview_reads(
        &child,
        0,
        view,
        Some(rows),
        segment_map,
        object_id,
        preloaded,
        shared_state,
        decoded_cache,
        &mut reads,
        &mut is_estimate,
    )?;
    Some(if is_estimate {
        ReadPreview::Estimate(reads)
    } else {
        ReadPreview::Exact(reads)
    })
}

fn peek_slot(
    layout: &LayoutRef,
    slot_idx: usize,
    shared_state: Option<&VortexSharedState>,
) -> Option<LayoutRef> {
    match shared_state {
        Some(state) => state.peek_slot(layout, slot_idx).ok()?,
        None => layout.slot(slot_idx).ok()?,
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_layout_preview_reads(
    layout: &LayoutRef,
    layout_offset: u64,
    view: &Range<u64>,
    local_rows: Option<&RowSet>,
    segment_map: &[SegmentSpec],
    object_id: ObjectId,
    preloaded: Option<&FxHashMap<u32, BufferHandle>>,
    shared_state: Option<&VortexSharedState>,
    decoded_cache: Option<&DecodedSegmentCache>,
    out: &mut Vec<IoRequest>,
    is_estimate: &mut bool,
) -> Option<()> {
    let id = layout.encoding_id();
    if id == crate::layout_ids::zoned()
        || id == crate::layout_ids::stats()
        || id == crate::layout_ids::indexed()
    {
        let data = peek_slot(layout, 0, shared_state)?;
        return collect_layout_preview_reads(
            &data,
            layout_offset,
            view,
            local_rows,
            segment_map,
            object_id,
            preloaded,
            shared_state,
            decoded_cache,
            out,
            is_estimate,
        );
    }
    if let Some(flat) = layout.as_opt::<Flat>() {
        let seg_id = *flat.segment_id();
        if preloaded.is_some_and(|p| p.contains_key(&seg_id))
            || shared_state.map_or(Some(false), |s| s.try_is_preloaded(object_id, seg_id))?
        {
            return Some(());
        }
        if let Some(cache) = decoded_cache
            && cache.try_contains_for_object(object_id, seg_id)?
        {
            // A preview retains no array. Either tier can evict this hit before reads().
            *is_estimate = true;
            return Some(());
        }
        let spec = segment_map.get(usize::try_from(seg_id).ok()?)?;
        let target = ReadTarget::new(
            object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        );
        out.push(IoRequest::new(
            target,
            IoIntent::Fetch(FetchPriority::Normal),
        ));
        return Some(());
    }
    if let Some(chunked) = layout.as_opt::<Chunked>() {
        let nchildren = chunked.nchildren();
        if nchildren == 0 {
            return Some(());
        }
        let start = |idx: usize| -> Option<u64> {
            layout_offset.checked_add(chunked.slot_type(idx)?.row_offset()?)
        };
        if start(0).is_some() {
            let first = ZoneGallop::partition_point_from(0, nchildren, |idx| {
                start(idx).is_some_and(|s| s <= view.start)
            });
            for idx in first.saturating_sub(1)..nchildren {
                let pos = start(idx)?;
                if pos >= view.end {
                    break;
                }
                let child_rows = chunked.child_row_count(idx);
                let child_end = pos.checked_add(child_rows)?;
                let ov_start = pos.max(view.start);
                let ov_end = child_end.min(view.end);
                if ov_start < ov_end {
                    let needed = match local_rows {
                        Some(rows) => {
                            rows.overlaps_range((ov_start - view.start)..(ov_end - view.start))
                        }
                        None => true,
                    };
                    if needed {
                        let child = peek_slot(layout, idx, shared_state)?;
                        collect_layout_preview_reads(
                            &child,
                            pos,
                            view,
                            local_rows,
                            segment_map,
                            object_id,
                            preloaded,
                            shared_state,
                            decoded_cache,
                            out,
                            is_estimate,
                        )?;
                    }
                }
            }
            return Some(());
        }
        let mut pos = layout_offset;
        for idx in 0..nchildren {
            if pos >= view.end {
                break;
            }
            let child_rows = chunked.child_row_count(idx);
            let child_end = pos.checked_add(child_rows)?;
            let ov_start = pos.max(view.start);
            let ov_end = child_end.min(view.end);
            if ov_start < ov_end {
                let needed = match local_rows {
                    Some(rows) => {
                        rows.overlaps_range((ov_start - view.start)..(ov_end - view.start))
                    }
                    None => true,
                };
                if needed {
                    let child = peek_slot(layout, idx, shared_state)?;
                    collect_layout_preview_reads(
                        &child,
                        pos,
                        view,
                        local_rows,
                        segment_map,
                        object_id,
                        preloaded,
                        shared_state,
                        decoded_cache,
                        out,
                        is_estimate,
                    )?;
                }
            }
            pos = child_end;
        }
        return Some(());
    }
    if id == crate::layout_ids::dict() {
        // Dictionary values may be shared, already decoded, or read separately.
        *is_estimate = true;
        let values = peek_slot(layout, 0, shared_state)?;
        let codes = peek_slot(layout, 1, shared_state)?;
        let values_view = 0..values.row_count();
        collect_layout_preview_reads(
            &values,
            0,
            &values_view,
            None,
            segment_map,
            object_id,
            preloaded,
            shared_state,
            decoded_cache,
            out,
            is_estimate,
        )?;
        return collect_layout_preview_reads(
            &codes,
            layout_offset,
            view,
            local_rows,
            segment_map,
            object_id,
            preloaded,
            shared_state,
            decoded_cache,
            out,
            is_estimate,
        );
    }
    None
}
