//! Lazy $O(K)$ `FieldSource` implementation for Vortex `StructLayout`.

use std::fmt;
use std::sync::Arc;

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::LayoutRef;

use crate::stats::VortexZoneSource;
use scandal::cache::PlanCacheIdentity;
use scandal::format::SubtreeDemand;
use scandal::plan::{
    BoundExpression, BoundFieldExt, FieldMask, FieldOrdinal, FieldSource, LeafNode, Plan,
    SplitAdvice, SplitCost, ZoneSource,
};

use super::registry::VortexLowerCx;
use scandal::plan::FieldMaskExt;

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
        Some(PlanCacheIdentity::new("vortex", object, row_range))
    }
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
            .with_demand(demand)
            .with_object_identity(None))
    }
}
