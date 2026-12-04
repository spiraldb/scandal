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

use scandal::io::ObjectId;
use scandal::plan::{ColMask, FieldId, FieldTable, Plan};

use super::registry::{VortexLowerCx, VortexLowererRegistry, VortexSharedState};

/// Lazy $O(K)$ [`FieldTable`] backed by a Vortex `StructLayout`.
///
/// Only lowers the projected child layouts requested by [`FieldTable::fields`],
/// avoiding $O(N)$ work on wide tables (e.g. 1,000+ columns when projecting $K=5$),
/// and caches lowered `Arc<Plan>`s per projected field so `collect_reads` and `decode_plan`
/// never re-lower the same field twice.
pub struct VortexFieldTable {
    layout: LayoutRef,
    dtype: DType,
    registry: VortexLowererRegistry,
    segments: Arc<dyn SegmentSource>,
    segment_map: Arc<[SegmentSpec]>,
    session: VortexSession,
    object_id: ObjectId,
    next_share_id: Arc<AtomicU64>,
    row_window: Option<Range<u64>>,
    shared_state: Arc<VortexSharedState>,
    cached_fields: RwLock<FxHashMap<usize, Arc<Plan>>>,
    cached_validity: RwLock<Option<Option<Arc<Plan>>>>,
}

impl fmt::Debug for VortexFieldTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFieldTable")
            .field("dtype", &self.dtype)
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
        let dtype = layout.dtype().clone();
        Self {
            layout,
            dtype,
            registry,
            segments,
            segment_map,
            session,
            object_id,
            next_share_id,
            row_window,
            shared_state,
            cached_fields: RwLock::new(FxHashMap::default()),
            cached_validity: RwLock::new(None),
        }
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
        let Some(child) = self.layout.slot(field_idx + 1)? else {
            vortex_bail!(
                "missing StructLayout slot {} for FieldId({field_idx})",
                field_idx + 1
            );
        };
        let cx = VortexLowerCx::new(
            &self.registry,
            Arc::clone(&self.segments),
            Arc::clone(&self.segment_map),
            &self.session,
            self.object_id,
            Arc::clone(&self.next_share_id),
        )
        .with_window_and_state(self.row_window.clone(), Arc::clone(&self.shared_state));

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
        let lowered = if self.dtype.is_nullable()
            && let Some(validity_layout) = self.layout.slot(0)?
        {
            let cx = VortexLowerCx::new(
                &self.registry,
                Arc::clone(&self.segments),
                Arc::clone(&self.segment_map),
                &self.session,
                self.object_id,
                Arc::clone(&self.next_share_id),
            )
            .with_window_and_state(self.row_window.clone(), Arc::clone(&self.shared_state));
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
        &self.dtype
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        self.validity_plan()
    }

    fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
        let num_fields = self.layout.nslots().saturating_sub(1);
        match cols.indices() {
            None => {
                let mut out = Vec::with_capacity(num_fields);
                for idx in 0..num_fields {
                    let plan = self.get_or_lower_field(idx, num_fields)?;
                    out.push((FieldId(idx), plan));
                }
                Ok(out)
            }
            Some(ids) => {
                let mut out = Vec::with_capacity(ids.len());
                for &id in ids {
                    let plan = self.get_or_lower_field(id.0, num_fields)?;
                    out.push((id, plan));
                }
                Ok(out)
            }
        }
    }
}
