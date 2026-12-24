//! `LeafNode` and `FlatLowerer` for Vortex `FlatLayout` (`vortex.flat`).

mod probe;
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::{Dict, DictArray, Extension, ExtensionArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::serde::SerializedArray;
use vortex_array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::SegmentSpec;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::segments::SegmentId;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;
use vortex_session::registry::ReadContext;

use crate::cache::SegmentCacheTier;
use scandal::budget::DetachPolicy;
use scandal::cache::PlanCacheIdentity;
use scandal::io::{ByteRead, FetchPriority, IoIntent, ObjectId, ObjectIdentity, ReadTarget};
use scandal::plan::{
    DecodeContext, IoRequest, KeySlice, LeafNode, Plan, ReadBuffers, RowSet, SeekGranularity,
    SortOrder, SplitAdvice, SplitCost,
};

use super::registry::{DecodedSegmentCache, VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `FlatLayout` (`vortex.flat`).
#[derive(Debug, Default)]
pub struct FlatLowerer;

impl VortexLayoutLowerer for FlatLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::flat()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        let Some(flat) = layout.as_opt::<Flat>() else {
            vortex_bail!(
                "expected vortex.flat layout, got `{}`",
                layout.encoding_id()
            );
        };
        let segment_id = flat.segment_id();
        let segment_spec = *cx.segment_map().get(*segment_id as usize).ok_or_else(|| {
            vortex_err!("SegmentId({}) out of bounds for segment map", *segment_id)
        })?;

        let full_row_count = layout.row_count();
        let row_window = cx
            .row_window()
            .map(|w| w.start.min(full_row_count)..w.end.min(full_row_count))
            .unwrap_or(0..full_row_count);
        let row_count = row_window.end.saturating_sub(row_window.start);
        let preloaded = cx
            .shared_state()
            .get_preloaded_for_object(cx.object_id(), *segment_id);

        let object_identity = if cx.in_list_elements() {
            None
        } else {
            cx.object_identity().cloned()
        };

        let leaf = VortexFlatLeaf {
            layout: Arc::clone(layout),
            dtype: layout.dtype().clone(),
            full_row_count,
            row_window,
            row_count,
            segment_id,
            segment_spec,
            preloaded,
            array_ctx: flat.array_ctx().clone(),
            array_tree: flat.array_tree().cloned(),
            cache_tier: cx.segment_cache_tier(),
            in_list_elements: cx.in_list_elements(),
            defer_canonical: cx.shared_state().defer_canonical(),
            host_io_metered: cx.host_io_metered(),
            decoded_cache: Arc::clone(cx.shared_state().decoded_segments()),
            cached_hit: OnceLock::new(),
            object_id: cx.object_id(),
            object_identity,
            session: cx.session().clone(),
        };
        Ok(Arc::new(Plan::Leaf(Arc::new(leaf))))
    }
}

/// [`LeafNode`] backed by a Vortex `FlatLayout` (`vortex.flat`).
///
/// Decodes `SerializedArray` synchronously with zero async/future allocations and caches
/// shared segments (e.g., dictionary `values` or multi-morsel flat blocks) in [`DecodedSegmentCache`].
pub struct VortexFlatLeaf {
    layout: LayoutRef,
    dtype: DType,
    full_row_count: u64,
    row_window: Range<u64>,
    row_count: u64,
    segment_id: SegmentId,
    segment_spec: SegmentSpec,
    preloaded: Option<BufferHandle>,
    array_ctx: ReadContext,
    array_tree: Option<ByteBuffer>,
    cache_tier: SegmentCacheTier,
    in_list_elements: bool,
    defer_canonical: bool,
    host_io_metered: bool,
    decoded_cache: Arc<DecodedSegmentCache>,
    /// Pinned reference to a segment observed in `decoded_cache` (either during `reads()` or on
    /// first decode) so subsequent LRU eviction cannot cause `decode()` to miss a skipped read.
    cached_hit: OnceLock<ArrayRef>,
    object_id: ObjectId,
    object_identity: Option<ObjectIdentity>,
    session: VortexSession,
}

impl fmt::Debug for VortexFlatLeaf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFlatLeaf")
            .field("dtype", &self.dtype)
            .field("row_count", &self.row_count)
            .field("row_window", &self.row_window)
            .field("segment_id", &self.segment_id)
            .field("object_id", &self.object_id)
            .finish_non_exhaustive()
    }
}

impl VortexFlatLeaf {
    /// Returns the underlying Vortex `LayoutRef`.
    #[must_use]
    pub fn layout(&self) -> &LayoutRef {
        &self.layout
    }

    /// Returns the `SegmentId`s referenced by this flat leaf.
    #[must_use]
    pub fn segment_ids(&self) -> &[SegmentId] {
        std::slice::from_ref(&self.segment_id)
    }

    fn should_cache_segment(&self, rows: Option<&RowSet>, shared_owner: bool) -> bool {
        (self.decoded_cache.pinned_budget_bytes() != 0
            || self.decoded_cache.transient_budget_bytes() != 0)
            && self.cache_tier.should_cache(
                self.full_row_count,
                self.row_count,
                rows,
                self.in_list_elements,
                shared_owner,
            )
    }

    fn decode_raw_segment(
        &self,
        rows: Option<&RowSet>,
        shared_owner: bool,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        if let Some(hit) = self.cached_hit.get() {
            return Ok(hit.clone());
        }
        let seg_id = self.segment_id;
        let use_cache = self.should_cache_segment(rows, shared_owner);
        if use_cache
            && let Some(cached) = self.decoded_cache.get_for_object(self.object_id, *seg_id)
        {
            return Ok(cached);
        }

        let spec = self.segment_spec;
        let target = ReadTarget::new(
            self.object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        );
        let buf = match &self.preloaded {
            Some(pre) => pre,
            None => bufs
                .get(&target)
                .ok_or_else(|| vortex_err!("missing segment buffer in ReadBuffers"))?,
        };

        let full_rows = usize::try_from(self.full_row_count)
            .map_err(|e| vortex_err!("FlatLayout row count overflow: {e}"))?;

        let is_pinned = self.cache_tier == SegmentCacheTier::Pinned;
        let decode_fn = || -> VortexResult<ArrayRef> {
            // Only copy-detach when the cached array could otherwise pin a host I/O
            // memory reservation or a much larger coalesced backing slab.
            let buf = if use_cache
                && self.preloaded.is_none()
                && let Some(host) = buf.as_host_opt()
                && (self.host_io_metered
                    || DetachPolicy::should_detach(host.len(), host.backing_capacity()))
            {
                BufferHandle::new_host(host.detach())
            } else {
                buf.clone()
            };
            let parts = match &self.array_tree {
                Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), buf)?,
                None => SerializedArray::try_from(buf)?,
            };
            let mut raw = parts.decode(&self.dtype, full_rows, &self.array_ctx, &self.session)?;
            // For shared cached segments when eager canonicalization is requested (`!defer_canonical`),
            // canonicalize embedded `DictArray::values()` or retained segments ONCE inside
            // `DecodedSegmentCache`. When `defer_canonical` is true, wrap non-canonical embedded
            // dictionary `values` in `Shared` so compressed filter pushdown kernels (`Like(FSST)`,
            // `Like(OnPair)`, compressed comparisons) still run on encoded bytes via
            // `Shared::unwrap_current` while canonicalization on Arrow export or ordered
            // comparisons is memoized once across all sibling morsels.
            if use_cache && self.defer_canonical {
                raw = wrap_embedded_dict_values_shared(raw)?;
            } else if use_cache && !self.defer_canonical {
                if let Some(dict) = raw.as_opt::<Dict>() {
                    let mut exec_ctx = self.session.create_execution_ctx();
                    let canon_vals = dict
                        .values()
                        .clone()
                        .execute::<Canonical>(&mut exec_ctx)?
                        .into_array();
                    raw = DictArray::try_new(dict.codes().clone(), canon_vals)?.into_array();
                } else if is_pinned
                    && !self.dtype.is_struct()
                    && !matches!(self.dtype, DType::List(..))
                {
                    let mut exec_ctx = self.session.create_execution_ctx();
                    raw = raw.execute::<Canonical>(&mut exec_ctx)?.into_array();
                }
            }
            Ok(raw)
        };

        if use_cache {
            self.decoded_cache.decode_segment(
                self.object_id,
                *seg_id,
                is_pinned,
                buf.len(),
                decode_fn,
            )
        } else {
            decode_fn()
        }
    }
}

fn wrap_embedded_dict_values_shared(raw: ArrayRef) -> VortexResult<ArrayRef> {
    if let Some(dict) = raw.as_opt::<Dict>() {
        let vals = dict.values();
        if !vals.is_canonical() && !vals.is::<scandal::morsel::Shared>() {
            let shared_vals = scandal::morsel::Shared::wrap(vals.clone());
            return Ok(DictArray::try_new(dict.codes().clone(), shared_vals)?.into_array());
        }
    } else if let Some(ext) = raw.as_opt::<Extension>() {
        let storage = ext.storage_array();
        if let Some(dict) = storage.as_opt::<Dict>() {
            let vals = dict.values();
            if !vals.is_canonical() && !vals.is::<scandal::morsel::Shared>() {
                let shared_vals = scandal::morsel::Shared::wrap(vals.clone());
                let wrapped_dict =
                    DictArray::try_new(dict.codes().clone(), shared_vals)?.into_array();
                return Ok(ExtensionArray::new(ext.ext_dtype().clone(), wrapped_dict).into_array());
            }
        }
    }
    Ok(raw)
}

impl LeafNode for VortexFlatLeaf {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn split_advice(&self) -> SplitAdvice {
        let mut interior_cost = SplitCost::Cheap;
        for id in self.array_ctx.ids() {
            match id.as_ref() {
                "vortex.zstd" => {
                    interior_cost = SplitCost::Expensive;
                    break;
                }
                "vortex.runend" | "vortex.fsst" | "vortex.dict" => {
                    interior_cost = interior_cost.max(SplitCost::Moderate);
                }
                _ => {}
            }
        }
        let total_bytes = u64::from(self.segment_spec.length);
        let estimated_bytes = if self.full_row_count > 0 && self.row_count < self.full_row_count {
            total_bytes.saturating_mul(self.row_count) / self.full_row_count
        } else {
            total_bytes
        };
        SplitAdvice {
            interior_cost,
            alignment_rows: 8_192,
            preferred_cuts: Arc::from([]),
            estimated_bytes,
        }
    }

    fn slice_window(&self, rows: Range<u64>) -> Option<Arc<dyn LeafNode>> {
        let start = self
            .row_window
            .start
            .saturating_add(rows.start.min(self.row_count));
        let end = self
            .row_window
            .start
            .saturating_add(rows.end.min(self.row_count))
            .max(start);
        let row_count = end.saturating_sub(start);
        Some(Arc::new(Self {
            layout: Arc::clone(&self.layout),
            dtype: self.dtype.clone(),
            full_row_count: self.full_row_count,
            row_window: start..end,
            row_count,
            segment_id: self.segment_id,
            segment_spec: self.segment_spec,
            in_list_elements: self.in_list_elements,
            preloaded: self.preloaded.clone(),
            array_ctx: self.array_ctx.clone(),
            array_tree: self.array_tree.clone(),
            cache_tier: self.cache_tier,
            defer_canonical: self.defer_canonical,
            host_io_metered: self.host_io_metered,
            decoded_cache: Arc::clone(&self.decoded_cache),
            cached_hit: OnceLock::new(),
            object_id: self.object_id,
            object_identity: self.object_identity.clone(),
            session: self.session.clone(),
        }))
    }

    fn prefers_full_span_eval(&self) -> bool {
        true
    }

    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn reads(
        &self,
        rows: &RowSet,
        _buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        if rows.is_empty() || self.row_count == 0 || self.preloaded.is_some() {
            return Ok(scandal::plan::ReadDiscovery::Complete);
        }
        if self.cached_hit.get().is_some() {
            return Ok(scandal::plan::ReadDiscovery::Complete);
        }
        // Check both pinned and transient tiers of `DecodedSegmentCache`, pinning the
        // returned `ArrayRef` locally on this leaf so LRU eviction between `reads()` and
        // `decode()` can never drop a skipped fetch.
        if !self.decoded_cache.is_empty()
            && let Some(hit) = self
                .decoded_cache
                .get_for_object(self.object_id, *self.segment_id)
        {
            let _ = self.cached_hit.set(hit);
            return Ok(scandal::plan::ReadDiscovery::Complete);
        }
        let spec = self.segment_spec;
        let target = ReadTarget::new(
            self.object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        );
        out.push(
            IoRequest::new(target, IoIntent::Fetch(FetchPriority::Normal))
                .with_scope_retain(self.should_cache_segment(Some(rows), false)),
        );
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        // A page of a large flat segment needs a page-sized selection.
        // Slice the dictionary codes or raw array in segment coordinates,
        // then apply any holes in the page's own coordinates.
        let selection = rows.bounds().and_then(|bounds| {
            let range = bounds.start..bounds.end.min(self.row_count);
            rows.slice_to_mask(range.clone()).map(|mask| (range, mask))
        });
        let Some((range, mask)) = selection.filter(|(_, mask)| !mask.all_false()) else {
            return Canonical::try_empty(&self.dtype).map(IntoArray::into_array);
        };
        let window = (self.row_window.start + range.start)..(self.row_window.start + range.end);
        let slice = |a: ArrayRef| -> VortexResult<ArrayRef> {
            if window.start == 0 && window.end == self.full_row_count {
                return Ok(a);
            }
            let lo = usize::try_from(window.start)
                .map_err(|e| vortex_error::vortex_err!("window start overflow: {e}"))?;
            let hi = usize::try_from(window.end)
                .map_err(|e| vortex_error::vortex_err!("window end overflow: {e}"))?;
            a.slice(lo..hi)
        };

        let mut array = self.decode_raw_segment(Some(rows), cx.shared_owner(), bufs)?;
        // Slice codes directly so a lazy slice cannot hide an embedded dictionary.
        let storage_arr_owned: ArrayRef;
        let (ext_dtype, dict_opt) = if let Some(ext) = array.as_opt::<Extension>() {
            storage_arr_owned = ext.storage_array().clone();
            if let Some(dict) = storage_arr_owned.as_opt::<Dict>() {
                (Some(ext.ext_dtype().clone()), Some(dict))
            } else {
                (None, None)
            }
        } else {
            (None, array.as_opt::<Dict>())
        };
        if let Some(dict) = dict_opt {
            let wrap_ext = |inner: ArrayRef| -> ArrayRef {
                match &ext_dtype {
                    Some(ext_dt) => ExtensionArray::new(ext_dt.clone(), inner).into_array(),
                    None => inner,
                }
            };
            // The original dictionary's coverage proof applies only to the
            // full domain. Rebuilding with try_new clears it for every subset.
            if self.defer_canonical && window == (0..self.full_row_count) && mask.all_true() {
                return Ok(array);
            }
            let mut codes = slice(dict.codes().clone())?;
            if !mask.all_true() {
                codes = codes.filter(mask)?;
            }
            // A morsel can be smaller than the shared dictionary. Preserve
            // compressed values across splits instead of executing a fresh
            // take (and FSST decompression) in each morsel.
            if self.defer_canonical {
                return DictArray::try_new(codes, dict.values().clone())
                    .map(IntoArray::into_array)
                    .map(wrap_ext);
            }
            let mut exec_ctx = self.session.create_execution_ctx();
            let canon_codes = codes.execute::<Canonical>(&mut exec_ctx)?.into_array();
            if canon_codes.len() < dict.values().len() {
                let taken = dict.values().take(canon_codes)?;
                return taken
                    .execute::<Canonical>(&mut exec_ctx)
                    .map(IntoArray::into_array)
                    .map(wrap_ext);
            }
            let canon_vals = dict
                .values()
                .clone()
                .execute::<Canonical>(&mut exec_ctx)?
                .into_array();
            return DictArray::try_new(canon_codes, canon_vals)
                .map(IntoArray::into_array)
                .map(wrap_ext);
        }

        array = slice(array)?;
        if !mask.all_true() {
            array = array.filter(mask)?;
        }

        // When `defer_canonical` is false (standalone `Scan` without `vortex-file` session),
        // decompress eagerly using `self.session`; when `defer_canonical` is true (`ScandalExec` /
        // `ScandalAggExec` where `Scan` carries the full `vortex-file` session), keep compressed
        // Vortex encodings (`BitPacked`, `FoR`, `ALP`, `DateTimeParts`) intact so predicate
        // evaluation runs Vortex's compressed SIMD kernels directly!
        if !self.defer_canonical
            && !self.dtype.is_struct()
            && !matches!(self.dtype, DType::List(..))
        {
            let mut exec_ctx = self.session.create_execution_ctx();
            array = array.execute::<Canonical>(&mut exec_ctx)?.into_array();
        }
        Ok(array)
    }

    fn probe_sorted(
        &self,
        keys: &KeySlice<'_>,
        order: &SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        if matches!(
            self.dtype,
            DType::Null | DType::Struct(..) | DType::List(..) | DType::FixedSizeList(..)
        ) {
            return None;
        }
        if keys.len == 0 || self.row_count == 0 {
            return Some(keys.validate_exact(&self.dtype).map(|()| RowSet::empty()));
        }
        Some(self.probe_sorted_inner(keys, *order, bufs))
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        if self.in_list_elements {
            return None;
        }
        let object = self.object_identity.clone()?;
        let mut extra = Vec::with_capacity(28);
        extra.extend_from_slice(b"vortex.flat:");
        extra.extend_from_slice(&(*self.segment_id).to_le_bytes());
        extra.extend_from_slice(&self.segment_spec.offset.to_le_bytes());
        extra.extend_from_slice(&self.segment_spec.length.to_le_bytes());
        Some(PlanCacheIdentity::new("vortex", object, self.row_window.clone()).with_extra(extra))
    }
}
