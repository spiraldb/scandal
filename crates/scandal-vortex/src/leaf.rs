//! `LeafNode` and `FlatLowerer` for Vortex `FlatLayout` (`vortex.flat`).

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use vortex_alp::{ALP, ALPArrayExt};
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::runend::{RunEndArrayExt, RunEndArraySlotsExt, slice_relative_ends};
use vortex_array::arrays::{Dict, DictArray, Extension, ExtensionArray, PrimitiveArray, RunEnd};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::PValue;
use vortex_array::serde::SerializedArray;
use vortex_array::{
    ArrayRef, Canonical, IntoArray, VortexSessionExecute, match_each_unsigned_integer_ptype,
};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::SegmentSpec;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::segments::SegmentId;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;
use vortex_session::registry::ReadContext;

use scandal::cache::PlanCacheIdentity;
use scandal::io::{ByteRead, FetchPriority, IoIntent, ObjectId, ObjectIdentity, ReadTarget};
use scandal::kernel::{
    AlpExponents, AlpF64Chunk, CompressedProbe, FsstChunk, FsstSymbolTable, SortedNullSpan,
};
use scandal::plan::{
    DecodeContext, IoRequest, KeySlice, LeafNode, Plan, ReadBuffers, RowSet, SeekGranularity,
    SortOrder, SplitAdvice, SplitCost,
};

use super::registry::{DecodedSegmentCache, SegmentCacheTier, VortexLayoutLowerer, VortexLowerCx};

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

        let object_identity = if cx.is_partitioned_struct() || cx.in_list_elements() {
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
            decoded_cache: Arc::clone(cx.shared_state().decoded_segments()),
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
    decoded_cache: Arc<DecodedSegmentCache>,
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

    // The row mask is a logical selection, not evidence of multiple
    // consumers. Only physical windows, explicit shared-owner splits from
    // Scandal (`shared_owner`), and retained layouts justify decoded-segment reuse.
    fn should_cache_segment(&self, rows: Option<&RowSet>, shared_owner: bool) -> bool {
        self.cache_tier != SegmentCacheTier::None
            || self.row_count < self.full_row_count
            || (self.in_list_elements && rows.is_some_and(|r| r.len() < self.row_count))
            || (shared_owner
                && self.full_row_count > 65_536
                && rows.is_some_and(|r| !r.is_empty() && r.len() < self.full_row_count))
    }

    fn decode_raw_segment(
        &self,
        rows: Option<&RowSet>,
        shared_owner: bool,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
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
            // An array can retain a view of its input. The decoded cache
            // has an independent lifetime and cannot hold the scheduler's
            // reservation after the last read consumer releases it.
            let buf = if use_cache
                && self.preloaded.is_none()
                && let Some(host) = buf.as_host_opt()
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
            // `DecodedSegmentCache`. When `defer_canonical` is true, preserve compressed encodings
            // (`FSST`, `OnPair`, `BitPacked`, `Dict`) so filter pushdown kernels (`Like(FSST)`,
            // `Like(OnPair)`, compressed comparisons) run directly on encoded bytes while dense
            // projections memoize canonical values on demand via `CanonicalSlots`.
            if use_cache && !self.defer_canonical {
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
            decoded_cache: Arc::clone(&self.decoded_cache),
            object_id: self.object_id,
            object_identity: self.object_identity.clone(),
            session: self.session.clone(),
        }))
    }

    fn prefers_full_span_eval(&self) -> bool {
        true
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() || self.row_count == 0 || self.preloaded.is_some() {
            return;
        }
        // Only suppress `IoRequest`s in `reads()` when the segment is permanently pinned
        // (`self.cache_segment == true` and admitted into `DecodedSegmentCache::pinned`),
        // keeping `reads()` strictly monotonic across concurrent workers even when FIFO-bounded
        // transient entries in `DecodedSegmentCache` are evicted.
        if self.cache_tier == SegmentCacheTier::Pinned
            && self
                .decoded_cache
                .get_pinned_for_object(self.object_id, *self.segment_id)
                .is_some()
        {
            return;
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
            return Some(Ok(RowSet::empty()));
        }
        Some(self.probe_sorted_inner(keys, *order, bufs))
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        let object = self.object_identity.clone()?;
        Some(PlanCacheIdentity::new(
            "vortex",
            object,
            self.row_window.clone(),
        ))
    }
}

impl VortexFlatLeaf {
    fn probe_sorted_inner(
        &self,
        keys: &KeySlice<'_>,
        order: SortOrder,
        bufs: &ReadBuffers,
    ) -> VortexResult<RowSet> {
        let mut raw = self.decode_raw_segment(None, false, bufs)?;
        let mut exec_ctx = self.session.create_execution_ctx();
        let window = usize::try_from(self.row_window.start)?..usize::try_from(self.row_window.end)?;
        let ordered_values = matches!(
            raw.dtype(),
            DType::Primitive(PType::I32 | PType::I64, _) | DType::Utf8(_) | DType::Binary(_)
        );
        // A logical slice can hide the encoding and expand validity to one
        // bit per row. Probe only the physical runs intersecting this leaf.
        if ordered_values && let Some(re) = raw.as_opt::<RunEnd>() {
            return Self::probe_runend_raw(&re, window, keys, order, &mut exec_ctx);
        }

        // The sort guarantee applies only inside this logical leaf.
        if self.row_window != (0..self.full_row_count) {
            raw = raw.slice(window)?;
        }
        let nulls = if raw.dtype().is_nullable() {
            let mask = raw.validity()?.execute_mask(raw.len(), &mut exec_ctx)?;
            SortedNullSpan {
                row_count: raw.len(),
                null_count: mask.false_count(),
            }
        } else {
            SortedNullSpan::non_null(raw.len())
        };

        let enc_id = raw.encoding_id();
        if enc_id.as_ref() == "vortex.alp" && matches!(raw.dtype(), DType::Primitive(PType::F64, _))
        {
            self.probe_alp_f64_raw(&raw, nulls, keys, order, &mut exec_ctx)
        } else if enc_id.as_ref() == "vortex.fsst"
            && matches!(raw.dtype(), DType::Utf8(_) | DType::Binary(_))
        {
            Self::probe_fsst_raw(&raw, nulls, keys, order, &mut exec_ctx)
        } else if (ordered_values || matches!(raw.dtype(), DType::Primitive(PType::F64, _)))
            && let Some(dict) = raw.as_opt::<Dict>()
        {
            Self::probe_dict_raw(&dict, nulls, keys, order, &mut exec_ctx)
        } else {
            Self::probe_canonical_or_clamped(&raw, nulls, keys, order, &mut exec_ctx)
        }
    }

    fn probe_alp_f64_raw(
        &self,
        raw: &ArrayRef,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut vortex_array::ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let f64_keys = keys.decode_fixed(f64::from_le_bytes)?;
        let alp = raw
            .as_opt::<ALP>()
            .ok_or_else(|| vortex_err!("expected ALP array"))?;
        let exponents = alp.exponents();
        let patch_offset = alp.patches().map_or(0, |patches| patches.offset() as u64);

        let encoded_arr = raw
            .slots()
            .first()
            .and_then(Option::as_ref)
            .ok_or_else(|| vortex_err!("vortex.alp missing encoded slot 0"))?
            .clone()
            .execute::<PrimitiveArray>(exec_ctx)?;
        let encoded = encoded_arr.as_slice::<i64>();

        let mut p_indices = Vec::new();
        let mut p_values_arr: Option<PrimitiveArray> = None;
        if let (Some(Some(idx_ref)), Some(Some(val_ref))) = (raw.slots().get(1), raw.slots().get(2))
        {
            let idx_prim = idx_ref.clone().execute::<PrimitiveArray>(exec_ctx)?;
            p_indices = prim_to_u64_vec(&idx_prim, patch_offset, encoded.len())?;
            p_values_arr = Some(val_ref.clone().execute::<PrimitiveArray>(exec_ctx)?);
        }
        let p_values: &[f64] = match &p_values_arr {
            Some(pv) => pv.as_slice::<f64>(),
            None => &[],
        };

        let chunk = AlpF64Chunk {
            encoded,
            exponents: AlpExponents::new(exponents.e, exponents.f),
            patch_indices: &p_indices,
            patch_values: p_values,
            nulls,
        };
        Ok(CompressedProbe::probe_alp_f64_fast(
            &chunk, &f64_keys, false, order,
        ))
    }

    fn probe_fsst_raw(
        raw: &ArrayRef,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut vortex_array::ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let utf8_keys = keys.decode_bytes()?;
        let bufs = raw.buffers();
        if bufs.len() < 3 {
            vortex_bail!("vortex.fsst expected 3 buffers, got {}", bufs.len());
        }
        let sym_bytes = bufs[0].as_slice();
        let sym_lens = bufs[1].as_slice();
        let codes_bytes = bufs[2].as_slice();

        let mut symbols = [0u64; 256];
        let n_sym = sym_lens.len().min(256).min(sym_bytes.len() / 8);
        for (i, chunk) in sym_bytes.as_chunks::<8>().0.iter().take(n_sym).enumerate() {
            symbols[i] = u64::from_le_bytes(*chunk);
        }

        let uncomp_prim = raw
            .slots()
            .first()
            .and_then(Option::as_ref)
            .ok_or_else(|| vortex_err!("vortex.fsst missing uncompressed_lengths slot 0"))?
            .clone()
            .execute::<PrimitiveArray>(exec_ctx)?;
        let offsets_prim = raw
            .slots()
            .get(1)
            .and_then(Option::as_ref)
            .ok_or_else(|| vortex_err!("vortex.fsst missing codes_offsets slot 1"))?
            .clone()
            .execute::<PrimitiveArray>(exec_ctx)?;

        let uncomp_u32 = prim_to_u32_cow(&uncomp_prim)?;
        let offsets_u32 = prim_to_u32_cow(&offsets_prim)?;

        let chunk = FsstChunk {
            table: FsstSymbolTable::new(&symbols[..n_sym], &sym_lens[..n_sym]),
            compressed_bytes: codes_bytes,
            offsets: &offsets_u32,
            uncompressed_lengths: &uncomp_u32,
            nulls,
        };
        CompressedProbe::probe_fsst_utf8(&chunk, &utf8_keys, false, order).map(|(rows, _)| rows)
    }

    fn probe_runend_raw(
        re: &vortex_array::ArrayView<'_, RunEnd>,
        window: Range<usize>,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut vortex_array::ExecutionCtx,
    ) -> VortexResult<RowSet> {
        if window.is_empty() || window.end > re.len() {
            vortex_bail!("invalid RunEnd probe window {window:?}");
        }
        let stop = re
            .offset()
            .checked_add(window.end)
            .ok_or_else(|| vortex_err!("RunEnd probe window overflow"))?;
        let offset = re.offset() + window.start;
        let runs = re.find_physical_range(window.clone(), exec_ctx)?;
        let ends = re
            .ends()
            .slice(runs.clone())?
            .execute::<PrimitiveArray>(exec_ctx)?;
        let vals_ref = re.values().slice(runs)?;

        // slice_relative_ends requires representable bounds and no underflow.
        let adj_ends = match_each_unsigned_integer_ptype!(ends.ptype(), |E| {
            let ends = ends.as_slice::<E>();
            let start = E::try_from(offset)?;
            let stop = E::try_from(stop)?;
            if ends.first().is_none_or(|&end| end <= start)
                || ends.last().is_none_or(|&end| end < stop)
                || !ends.is_sorted_by(|a, b| a < b)
            {
                vortex_bail!("invalid RunEnd bounds for probe window {window:?}");
            }
            slice_relative_ends(ends, offset, window.len())
                .map(|end| end as u64)
                .collect::<Vec<_>>()
        });
        let valid_mask = if vals_ref.dtype().is_nullable() {
            Some(
                vals_ref
                    .validity()?
                    .execute_mask(vals_ref.len(), exec_ctx)?,
            )
        } else {
            None
        };
        let canon = vals_ref.execute::<Canonical>(exec_ctx)?;
        probe_runend_canonical(&adj_ends, canon, valid_mask.as_ref(), keys, order)
    }

    fn probe_dict_raw(
        dict: &vortex_array::ArrayView<'_, Dict>,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut vortex_array::ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let codes_prim = dict.codes().clone().execute::<PrimitiveArray>(exec_ctx)?;
        let codes_u32 = prim_to_u32_cow(&codes_prim)?;
        let vals_canon = dict.values().clone().execute::<Canonical>(exec_ctx)?;
        probe_dict_canonical(&codes_u32, nulls, vals_canon, keys, order)
    }

    fn probe_canonical_or_clamped(
        raw: &ArrayRef,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut vortex_array::ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let (_, valid_range) = nulls.split_ranges(order.nulls);
        if valid_range.is_empty() {
            return Ok(RowSet::empty());
        }

        // O(1) endpoint clamp on compressed integer encodings (`FoR`, `BitPacked`, `Delta`, `Sequence`)
        // BEFORE unpacking any SIMD block (`R10` non-underflowing range check)!
        if !raw.is_canonical()
            && matches!(
                raw.dtype(),
                DType::Primitive(PType::I32 | PType::I64 | PType::U32 | PType::U64, _)
            )
        {
            let first_s = raw.execute_scalar(valid_range.start, exec_ctx)?;
            let last_s = raw.execute_scalar(valid_range.end - 1, exec_ctx)?;
            if keys_disjoint_from_int_endpoints(raw.dtype(), &first_s, &last_s, keys, order) {
                return Ok(RowSet::empty());
            }
        }

        let canon = raw.clone().execute::<Canonical>(exec_ctx)?;
        CompressedProbe::probe_array(&canon, nulls, keys, order, exec_ctx)
    }
}

fn keys_disjoint_from_int_endpoints(
    dtype: &DType,
    first_s: &vortex_array::scalar::Scalar,
    last_s: &vortex_array::scalar::Scalar,
    keys: &KeySlice<'_>,
    order: SortOrder,
) -> bool {
    let DType::Primitive(ptype, _) = dtype else {
        return false;
    };
    match ptype {
        PType::I64 | PType::I32 => {
            let (Some(f_v), Some(l_v)) = (scalar_to_i64(first_s), scalar_to_i64(last_s)) else {
                return false;
            };
            let (Some(k_first), Some(k_last)) = first_last_i64_key(*ptype, keys) else {
                return false;
            };
            // Keys and valid values are both ordered according to `order.direction`:
            // disjoint iff `k_last < f_v` (in `order`) OR `k_first > l_v` (in `order`)!
            order.cmp_ord(&k_last, &f_v) == Ordering::Less
                || order.cmp_ord(&k_first, &l_v) == Ordering::Greater
        }
        PType::U64 | PType::U32 => {
            let (Some(f_v), Some(l_v)) = (scalar_to_u64(first_s), scalar_to_u64(last_s)) else {
                return false;
            };
            let (Some(k_first), Some(k_last)) = first_last_u64_key(*ptype, keys) else {
                return false;
            };
            order.cmp_ord(&k_last, &f_v) == Ordering::Less
                || order.cmp_ord(&k_first, &l_v) == Ordering::Greater
        }
        _ => false,
    }
}

fn scalar_to_i64(s: &vortex_array::scalar::Scalar) -> Option<i64> {
    match s.as_primitive_opt()?.pvalue()? {
        PValue::I8(v) => Some(i64::from(v)),
        PValue::I16(v) => Some(i64::from(v)),
        PValue::I32(v) => Some(i64::from(v)),
        PValue::I64(v) => Some(v),
        _ => None,
    }
}

fn scalar_to_u64(s: &vortex_array::scalar::Scalar) -> Option<u64> {
    match s.as_primitive_opt()?.pvalue()? {
        PValue::U8(v) => Some(u64::from(v)),
        PValue::U16(v) => Some(u64::from(v)),
        PValue::U32(v) => Some(u64::from(v)),
        PValue::U64(v) => Some(v),
        _ => None,
    }
}

fn first_last_i64_key(ptype: PType, keys: &KeySlice<'_>) -> (Option<i64>, Option<i64>) {
    match ptype {
        PType::I32 if keys.data.len() >= 4 && keys.data.len().is_multiple_of(4) => {
            let first = i64::from(i32::from_le_bytes([
                keys.data[0],
                keys.data[1],
                keys.data[2],
                keys.data[3],
            ]));
            let n = keys.data.len();
            let last = i64::from(i32::from_le_bytes([
                keys.data[n - 4],
                keys.data[n - 3],
                keys.data[n - 2],
                keys.data[n - 1],
            ]));
            (Some(first), Some(last))
        }
        PType::I64 if keys.data.len() >= 8 && keys.data.len().is_multiple_of(8) => {
            let first = i64::from_le_bytes([
                keys.data[0],
                keys.data[1],
                keys.data[2],
                keys.data[3],
                keys.data[4],
                keys.data[5],
                keys.data[6],
                keys.data[7],
            ]);
            let n = keys.data.len();
            let last = i64::from_le_bytes([
                keys.data[n - 8],
                keys.data[n - 7],
                keys.data[n - 6],
                keys.data[n - 5],
                keys.data[n - 4],
                keys.data[n - 3],
                keys.data[n - 2],
                keys.data[n - 1],
            ]);
            (Some(first), Some(last))
        }
        _ => (None, None),
    }
}

fn first_last_u64_key(ptype: PType, keys: &KeySlice<'_>) -> (Option<u64>, Option<u64>) {
    match ptype {
        PType::U32 if keys.data.len() >= 4 && keys.data.len().is_multiple_of(4) => {
            let first = u64::from(u32::from_le_bytes([
                keys.data[0],
                keys.data[1],
                keys.data[2],
                keys.data[3],
            ]));
            let n = keys.data.len();
            let last = u64::from(u32::from_le_bytes([
                keys.data[n - 4],
                keys.data[n - 3],
                keys.data[n - 2],
                keys.data[n - 1],
            ]));
            (Some(first), Some(last))
        }
        PType::U64 if keys.data.len() >= 8 && keys.data.len().is_multiple_of(8) => {
            let first = u64::from_le_bytes([
                keys.data[0],
                keys.data[1],
                keys.data[2],
                keys.data[3],
                keys.data[4],
                keys.data[5],
                keys.data[6],
                keys.data[7],
            ]);
            let n = keys.data.len();
            let last = u64::from_le_bytes([
                keys.data[n - 8],
                keys.data[n - 7],
                keys.data[n - 6],
                keys.data[n - 5],
                keys.data[n - 4],
                keys.data[n - 3],
                keys.data[n - 2],
                keys.data[n - 1],
            ]);
            (Some(first), Some(last))
        }
        _ => (None, None),
    }
}

fn probe_dict_canonical(
    codes: &[u32],
    nulls: SortedNullSpan,
    vals_canon: Canonical,
    keys: &KeySlice<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    match vals_canon {
        Canonical::Primitive(prim) => match prim.ptype() {
            PType::I32 => {
                let d = prim.as_slice::<i32>();
                let sorted = d.windows(2).all(|w| w[0] <= w[1]);
                let k = keys.decode_fixed(i32::from_le_bytes)?;
                Ok(CompressedProbe::probe_dict_ord(
                    codes, nulls, d, sorted, &k, false, order,
                ))
            }
            PType::I64 => {
                let d = prim.as_slice::<i64>();
                let sorted = d.windows(2).all(|w| w[0] <= w[1]);
                let k = keys.decode_fixed(i64::from_le_bytes)?;
                Ok(CompressedProbe::probe_dict_ord(
                    codes, nulls, d, sorted, &k, false, order,
                ))
            }
            PType::F64 => {
                let d = prim.as_slice::<f64>();
                let k = keys.decode_fixed(f64::from_le_bytes)?;
                Ok(CompressedProbe::probe_float_slice(
                    |idx| d[codes[idx] as usize],
                    nulls,
                    &k,
                    order,
                ))
            }
            other => vortex_bail!("unsupported Dict value PType {other:?} in probe_sorted"),
        },
        Canonical::VarBinView(vbv) => {
            let views = vbv.views();
            let mut dict_slices: Vec<&[u8]> = Vec::with_capacity(views.len());
            for v in views.iter() {
                if v.is_inlined() {
                    dict_slices.push(v.as_inlined().value());
                } else {
                    let view = v.as_view();
                    let off = view.offset as usize;
                    let len = view.size as usize;
                    dict_slices
                        .push(&vbv.buffer(view.buffer_index as usize).as_slice()[off..off + len]);
                }
            }
            let sorted = dict_slices.windows(2).all(|w| w[0] <= w[1]);
            let utf8_keys = keys.decode_bytes()?;
            Ok(CompressedProbe::probe_dict_ord(
                codes,
                nulls,
                &dict_slices,
                sorted,
                &utf8_keys,
                false,
                order,
            ))
        }
        other => vortex_bail!(
            "unsupported Dict canonical values {:?} in probe_sorted",
            other.into_array().dtype()
        ),
    }
}

fn probe_runend_canonical(
    ends: &[u64],
    vals_canon: Canonical,
    valid_runs: Option<&vortex_mask::Mask>,
    keys: &KeySlice<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    match vals_canon {
        Canonical::Primitive(prim) => match prim.ptype() {
            PType::I32 => {
                let k = keys.decode_fixed(i32::from_le_bytes)?;
                Ok(CompressedProbe::probe_run_end_ord(
                    ends,
                    prim.as_slice::<i32>(),
                    valid_runs,
                    &k,
                    false,
                    order,
                ))
            }
            PType::I64 => {
                let k = keys.decode_fixed(i64::from_le_bytes)?;
                Ok(CompressedProbe::probe_run_end_ord(
                    ends,
                    prim.as_slice::<i64>(),
                    valid_runs,
                    &k,
                    false,
                    order,
                ))
            }
            other => vortex_bail!("unsupported RunEnd value PType {other:?} in probe_sorted"),
        },
        Canonical::VarBinView(vbv) => {
            let views = vbv.views();
            let mut run_slices: Vec<&[u8]> = Vec::with_capacity(views.len());
            for v in views.iter() {
                if v.is_inlined() {
                    run_slices.push(v.as_inlined().value());
                } else {
                    let view = v.as_view();
                    let off = view.offset as usize;
                    let len = view.size as usize;
                    run_slices
                        .push(&vbv.buffer(view.buffer_index as usize).as_slice()[off..off + len]);
                }
            }
            let utf8_keys = keys.decode_bytes()?;
            Ok(CompressedProbe::probe_run_end_ord(
                ends,
                &run_slices,
                valid_runs,
                &utf8_keys,
                false,
                order,
            ))
        }
        other => vortex_bail!(
            "unsupported RunEnd canonical values {:?} in probe_sorted",
            other.into_array().dtype()
        ),
    }
}

fn prim_to_u32_cow(prim: &PrimitiveArray) -> VortexResult<Cow<'_, [u32]>> {
    match prim.ptype() {
        PType::U32 => Ok(Cow::Borrowed(prim.as_slice::<u32>())),
        PType::U8 => Ok(Cow::Owned(
            prim.as_slice::<u8>()
                .iter()
                .map(|&v| u32::from(v))
                .collect(),
        )),
        PType::U16 => Ok(Cow::Owned(
            prim.as_slice::<u16>()
                .iter()
                .map(|&v| u32::from(v))
                .collect(),
        )),
        PType::U64 => prim
            .as_slice::<u64>()
            .iter()
            .map(|&v| u32::try_from(v).map_err(|e| vortex_err!("u64->u32 overflow: {e}")))
            .collect::<VortexResult<Vec<u32>>>()
            .map(Cow::Owned),
        PType::I32 => prim
            .as_slice::<i32>()
            .iter()
            .map(|&v| u32::try_from(v).map_err(|e| vortex_err!("i32->u32 negative: {e}")))
            .collect::<VortexResult<Vec<u32>>>()
            .map(Cow::Owned),
        PType::I64 => prim
            .as_slice::<i64>()
            .iter()
            .map(|&v| u32::try_from(v).map_err(|e| vortex_err!("i64->u32 overflow: {e}")))
            .collect::<VortexResult<Vec<u32>>>()
            .map(Cow::Owned),
        other => vortex_bail!("expected integer PType for u32 conversion, got {other:?}"),
    }
}

fn prim_to_u64_vec(
    prim: &PrimitiveArray,
    sub_offset: u64,
    upper_bound: usize,
) -> VortexResult<Vec<u64>> {
    let raw_iter: Vec<u64> = match prim.ptype() {
        PType::U8 => prim
            .as_slice::<u8>()
            .iter()
            .map(|&v| u64::from(v))
            .collect(),
        PType::U16 => prim
            .as_slice::<u16>()
            .iter()
            .map(|&v| u64::from(v))
            .collect(),
        PType::U32 => prim
            .as_slice::<u32>()
            .iter()
            .map(|&v| u64::from(v))
            .collect(),
        PType::U64 => prim.as_slice::<u64>().to_vec(),
        PType::I32 => prim
            .as_slice::<i32>()
            .iter()
            .filter_map(|&v| u64::try_from(v).ok())
            .collect(),
        PType::I64 => prim
            .as_slice::<i64>()
            .iter()
            .filter_map(|&v| u64::try_from(v).ok())
            .collect(),
        other => vortex_bail!("expected integer PType for u64 conversion, got {other:?}"),
    };
    let bound_u64 = u64::try_from(upper_bound).unwrap_or(u64::MAX);
    Ok(raw_iter
        .into_iter()
        .filter_map(|v| v.checked_sub(sub_offset))
        .filter(|&v| v < bound_u64)
        .collect())
}
