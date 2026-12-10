//! Lazy $O(K)$ `FieldTable` implementation for Vortex `StructLayout`.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::SegmentSpec;
use vortex_layout::LayoutRef;
use vortex_layout::segments::SegmentSource;
use vortex_session::VortexSession;

use scandal::cache::PlanCacheIdentity;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::plan::{FieldTable, Plan, ScanQuery};

use super::registry::{VortexLowerCx, VortexLowererRegistry, VortexSharedState};

/// Shared memo table of narrowed per-field [`ScanQuery`]s across all morsels of one `StructLayout`.
pub type SharedFieldScanQueries = Arc<RwLock<FxHashMap<usize, Option<Arc<ScanQuery>>>>>;

/// Lazy $O(K)$ [`FieldTable`] backed by a Vortex `StructLayout`.
///
/// Only lowers the projected child layouts requested by [`FieldTable::fields`],
/// avoiding $O(N)$ work on wide tables (e.g. 1,000+ columns when projecting $K=5$),
/// and caches lowered `Arc<Plan>`s per projected field so `collect_reads` and `decode_plan`
/// never re-lower the same field twice.
pub struct VortexFieldTable {
    layout: LayoutRef,
    registry: VortexLowererRegistry,
    segments: Arc<dyn SegmentSource>,
    segment_map: Arc<[SegmentSpec]>,
    session: VortexSession,
    object_id: ObjectId,
    next_share_id: Arc<AtomicU64>,
    row_window: Option<Range<u64>>,
    in_list_elements: bool,
    is_exhaustive_morsel_split: bool,
    skip_zone_evidence: bool,
    uses_zone_aggregates: bool,
    scan_query: Option<Arc<ScanQuery>>,
    shared_field_queries: Option<SharedFieldScanQueries>,
    object_identity: Option<ObjectIdentity>,
    shared_state: Arc<VortexSharedState>,
    cached_fields: RwLock<FxHashMap<usize, Arc<Plan>>>,
    cached_validity: RwLock<Option<Option<Arc<Plan>>>>,
}

impl fmt::Debug for VortexFieldTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFieldTable")
            .field("dtype", self.layout.dtype())
            .field("nchildren", &self.layout.nchildren())
            .field("row_window", &self.row_window)
            .finish_non_exhaustive()
    }
}

impl VortexFieldTable {
    /// Creates a new lazy `VortexFieldTable` from a Vortex `StructLayout`.
    #[must_use]
    pub fn new(
        layout: LayoutRef,
        registry: VortexLowererRegistry,
        segments: Arc<dyn SegmentSource>,
        segment_map: Arc<[SegmentSpec]>,
        session: VortexSession,
        object_id: ObjectId,
        next_share_id: Arc<AtomicU64>,
    ) -> Self {
        Self::with_window(
            layout,
            registry,
            segments,
            segment_map,
            session,
            object_id,
            next_share_id,
            None,
            Arc::new(VortexSharedState::new()),
        )
    }

    /// Creates a lazy `VortexFieldTable` scoped to an optional `[lo..hi)` row window.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn with_window(
        layout: LayoutRef,
        registry: VortexLowererRegistry,
        segments: Arc<dyn SegmentSource>,
        segment_map: Arc<[SegmentSpec]>,
        session: VortexSession,
        object_id: ObjectId,
        next_share_id: Arc<AtomicU64>,
        row_window: Option<Range<u64>>,
        shared_state: Arc<VortexSharedState>,
    ) -> Self {
        Self {
            layout,
            registry,
            segments,
            segment_map,
            session,
            object_id,
            next_share_id,
            row_window,
            in_list_elements: false,
            is_exhaustive_morsel_split: false,
            skip_zone_evidence: false,
            uses_zone_aggregates: false,
            scan_query: None,
            shared_field_queries: None,
            object_identity: None,
            shared_state,
            cached_fields: RwLock::new(FxHashMap::default()),
            cached_validity: RwLock::new(None),
        }
    }

    /// Configures per-query zone-evidence hints propagated when lazily lowering struct fields.
    #[must_use]
    pub const fn with_zone_evidence(
        mut self,
        skip_zone_evidence: bool,
        uses_zone_aggregates: bool,
    ) -> Self {
        self.skip_zone_evidence = skip_zone_evidence;
        self.uses_zone_aggregates = uses_zone_aggregates;
        self
    }

    /// Marks this struct field table as belonging to a [`Plan::List`] `elements` subtree.
    #[must_use]
    pub const fn with_in_list_elements(mut self, in_list_elements: bool) -> Self {
        self.in_list_elements = in_list_elements;
        self
    }

    /// Marks `self.row_window` as one slice of an exhaustive disjoint morsel split covering `0..full_rows`.
    #[must_use]
    pub const fn with_exhaustive_morsel_split(mut self, exhaustive: bool) -> Self {
        self.is_exhaustive_morsel_split = exhaustive;
        self
    }

    /// Attaches an optional [`ScanQuery`] scoped to this struct, narrowed per child field
    /// when [`FieldTable::fields`] lazily lowers requested fields.
    #[must_use]
    pub fn with_scan_query(mut self, scan_query: Option<Arc<ScanQuery>>) -> Self {
        self.scan_query = scan_query;
        self
    }

    /// Attaches a shared per-field narrowed [`ScanQuery`] cache shared across all morsels of one
    /// `StructLayout`, so `ScanQuery::narrow_struct_field` runs at most once per projected field.
    #[must_use]
    pub fn with_shared_field_queries(mut self, shared: Option<SharedFieldScanQueries>) -> Self {
        self.shared_field_queries = shared;
        self
    }

    /// Attaches an optional physical storage [`ObjectIdentity`] for KV cache identity resolution.
    #[must_use]
    pub fn with_object_identity(mut self, object_identity: Option<ObjectIdentity>) -> Self {
        self.object_identity = object_identity;
        self
    }

    fn narrow_field_scan_query(
        &self,
        field_idx: usize,
        child_dtype: &DType,
    ) -> Option<Arc<ScanQuery>> {
        let req = self.scan_query.as_ref()?;
        if let Some(cache) = &self.shared_field_queries
            && let Some(cached) = cache.read().get(&field_idx)
        {
            return cached.clone();
        }
        let fname = self
            .layout
            .dtype()
            .as_struct_fields_opt()?
            .field_name(field_idx)?;
        let narrowed = if self.layout.dtype().is_nullable() && !req.has_opaque_filters {
            req.as_ref()
                .clone()
                .with_has_opaque_filters(true)
                .narrow_struct_field(fname.clone(), child_dtype)
        } else {
            req.narrow_struct_field(fname.clone(), child_dtype)
        };
        let wrapped = Some(Arc::new(narrowed));
        if let Some(cache) = &self.shared_field_queries {
            cache
                .write()
                .entry(field_idx)
                .or_insert_with(|| wrapped.clone());
        }
        wrapped
    }

    fn get_or_lower_field(&self, field_idx: usize, num_fields: usize) -> VortexResult<Arc<Plan>> {
        if field_idx >= num_fields {
            vortex_bail!(
                "FieldId({field_idx}) out of bounds for StructLayout with {num_fields} fields"
            );
        }
        if let Some(existing) = self.cached_fields.read().get(&field_idx).cloned() {
            return Ok(existing);
        }
        let Some(child) = self
            .shared_state
            .get_or_try_slot(&self.layout, field_idx + 1)?
        else {
            vortex_bail!(
                "missing StructLayout slot {} for FieldId({field_idx})",
                field_idx + 1
            );
        };
        let skip_leaf_query = (self.skip_zone_evidence || self.shared_state.skip_zone_evidence())
            && matches!(
                child.dtype(),
                DType::Null
                    | DType::Bool(_)
                    | DType::Primitive(..)
                    | DType::Decimal(..)
                    | DType::Utf8(_)
                    | DType::Binary(_)
            );
        let child_subtree = if skip_leaf_query {
            None
        } else {
            self.narrow_field_scan_query(field_idx, child.dtype())
        };
        let mut cx = VortexLowerCx::new(
            &self.registry,
            Arc::clone(&self.segments),
            Arc::clone(&self.segment_map),
            &self.session,
            self.object_id,
            Arc::clone(&self.next_share_id),
        )
        .with_window_and_state(self.row_window.clone(), Arc::clone(&self.shared_state))
        .with_partitioned_struct()
        .with_exhaustive_morsel_split(self.is_exhaustive_morsel_split)
        .with_skip_zone_evidence(self.skip_zone_evidence)
        .with_uses_zone_aggregates(self.uses_zone_aggregates)
        .with_scan_query(child_subtree)
        .with_object_identity(None);
        if self.in_list_elements {
            cx = cx.with_in_list_elements();
        }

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
            && let Some(validity_layout) = self.shared_state.get_or_try_slot(&self.layout, 0)?
        {
            let mut cx = VortexLowerCx::new(
                &self.registry,
                Arc::clone(&self.segments),
                Arc::clone(&self.segment_map),
                &self.session,
                self.object_id,
                Arc::clone(&self.next_share_id),
            )
            .with_window_and_state(self.row_window.clone(), Arc::clone(&self.shared_state))
            .with_partitioned_struct()
            .with_exhaustive_morsel_split(self.is_exhaustive_morsel_split)
            .with_skip_zone_evidence(true)
            .with_object_identity(None);
            if self.in_list_elements {
                cx = cx.with_in_list_elements();
            }
            Some(cx.lower(&validity_layout)?)
        } else {
            None
        };
        *self.cached_validity.write() = Some(lowered.clone());
        Ok(lowered)
    }
}

impl FieldTable for VortexFieldTable {
    fn dtype(&self) -> &DType {
        self.layout.dtype()
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        self.validity_plan()
    }

    fn fields(&self, masks: &[scandal::plan::FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let num_fields = self.layout.nslots().saturating_sub(1);
        let indices =
            scandal::plan::FieldMaskOps::resolve_struct_indices(self.layout.dtype(), masks);
        let mut out = Vec::with_capacity(indices.len());
        for idx in indices {
            if idx < num_fields {
                let plan = self.get_or_lower_field(idx, num_fields)?;
                out.push((idx, plan));
            }
        }
        Ok(out)
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        if self.in_list_elements {
            return None;
        }
        let object = self.object_identity.clone()?;
        let full_rows = self.layout.row_count();
        let row_range = self.row_window.clone().unwrap_or(0..full_rows);
        Some(PlanCacheIdentity::new("vortex", object, row_range))
    }
}
