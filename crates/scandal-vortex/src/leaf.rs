//! `LeafNode` and `FlatLowerer` for Vortex `FlatLayout` (`vortex.flat`).

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::runend::{RunEndArrayExt, RunEndArraySlotsExt};
use vortex_array::arrays::{Dict, DictArray, Extension, ExtensionArray, PrimitiveArray, RunEnd};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::PValue;
use vortex_array::serde::SerializedArray;
use vortex_array::session::ArraySessionExt;
use vortex_array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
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
    DecodeCx, IoRequest, KeySlice, LeafNode, Plan, ReadBuffers, RowSet, SeekGranularity, SortOrder,
    SplitAdvice, SplitCost,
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
        let segment_ids = layout.segment_ids();
        let segment_map = cx.segment_map();
        let mut segment_specs = Vec::with_capacity(segment_ids.len());
        for seg_id in &segment_ids {
            let idx =
                usize::try_from(**seg_id).map_err(|e| vortex_err!("SegmentId overflow: {e}"))?;
            let Some(spec) = segment_map.get(idx) else {
                vortex_bail!(
                    "SegmentId({idx}) out of bounds for segment_map (len={})",
                    segment_map.len()
                );
            };
            segment_specs.push(*spec);
        }

        let full_row_count = layout.row_count();
        let row_window = cx
            .row_window()
            .map(|w| w.start.min(full_row_count)..w.end.min(full_row_count))
            .unwrap_or(0..full_row_count);
        let row_count = row_window.end.saturating_sub(row_window.start);
        let preloaded = segment_ids.first().and_then(|seg_id| {
            cx.shared_state()
                .get_preloaded_for_object(cx.object_id(), **seg_id)
        });

        let object_identity = if cx.is_partitioned_struct() || cx.in_list_elements() {
            None
        } else {
            cx.object_identity().cloned()
        };

        let has_zstd = flat
            .array_ctx()
            .ids()
            .iter()
            .any(|id| id.as_ref() == "vortex.zstd");

        let leaf = VortexFlatLeaf {
            layout: Arc::clone(layout),
            dtype: layout.dtype().clone(),
            full_row_count,
            row_window,
            row_count,
            segment_ids,
            segment_specs,
            preloaded,
            array_ctx: flat.array_ctx().clone(),
            array_tree: flat.array_tree().cloned(),
            cache_segment: cx.retain_segments(),
            defer_canonical: cx.shared_state().defer_canonical(),
            has_zstd,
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
    segment_ids: Vec<SegmentId>,
    segment_specs: Vec<SegmentSpec>,
    preloaded: Option<BufferHandle>,
    array_ctx: ReadContext,
    array_tree: Option<ByteBuffer>,
    cache_segment: bool,
    defer_canonical: bool,
    has_zstd: bool,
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
            .field("segment_ids", &self.segment_ids)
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
        &self.segment_ids
    }

    // A split can arrive as a lowered window or as a selection in a
    // shared leaf (ranked spans, list elements, or WindowedPlan). In each
    // case a later consumer can still need the rest of the same segment.
    fn should_cache_segment(&self, rows: Option<&RowSet>) -> bool {
        self.cache_segment
            || self.row_count < self.full_row_count
            || rows
                .and_then(RowSet::bounds)
                .is_some_and(|bounds| bounds.start > 0 || bounds.end < self.row_count)
    }

    fn decode_raw_segment(
        &self,
        rows: Option<&RowSet>,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        let Some(&seg_id) = self.segment_ids.first() else {
            vortex_bail!("VortexFlatLeaf has no segments");
        };
        let use_cache = self.should_cache_segment(rows);
        if use_cache
            && let Some(cached) = self.decoded_cache.get_for_object(self.object_id, *seg_id)
        {
            return Ok(cached);
        }

        let Some(spec) = self.segment_specs.first() else {
            vortex_bail!("VortexFlatLeaf has no segment specs");
        };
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
            // or when `vortex.zstd` is present (`has_zstd`), canonicalize embedded `DictArray`
            // components or retained segments ONCE inside `DecodedSegmentCache` so Zstd frames are
            // not re-decompressed on every morsel slice. When `defer_canonical` is true and
            // `!has_zstd`, preserve compressed encodings (`FSST`, `OnPair`, `BitPacked`, `Dict`)
            // so filter pushdown kernels run directly on encoded bytes while dense projections
            // memoize canonical values on demand via `CanonicalSlots`.
            if use_cache && (!self.defer_canonical || self.has_zstd) {
                if let Some(dict) = raw.as_opt::<Dict>() {
                    let mut exec_ctx = self.session.create_execution_ctx();
                    let canon_vals = dict
                        .values()
                        .clone()
                        .execute::<Canonical>(&mut exec_ctx)?
                        .into_array();
                    let codes = if self.has_zstd {
                        dict.codes()
                            .clone()
                            .execute::<Canonical>(&mut exec_ctx)?
                            .into_array()
                    } else {
                        dict.codes().clone()
                    };
                    raw = DictArray::try_new(codes, canon_vals)?.into_array();
                } else if (self.cache_segment || self.has_zstd)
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
                self.cache_segment,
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
        let total_bytes: u64 = self
            .segment_specs
            .iter()
            .map(|spec| u64::from(spec.length))
            .sum();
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
            segment_ids: self.segment_ids.clone(),
            segment_specs: self.segment_specs.clone(),
            preloaded: self.preloaded.clone(),
            array_ctx: self.array_ctx.clone(),
            array_tree: self.array_tree.clone(),
            cache_segment: self.cache_segment,
            defer_canonical: self.defer_canonical,
            has_zstd: self.has_zstd,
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
        if self.cache_segment
            && let Some(&seg_id) = self.segment_ids.first()
            && self
                .decoded_cache
                .get_pinned_for_object(self.object_id, *seg_id)
                .is_some()
        {
            return;
        }
        let retain_raw = self.should_cache_segment(Some(rows));
        for spec in &self.segment_specs {
            let target = ReadTarget::new(
                self.object_id,
                ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
            );
            out.push(
                IoRequest::new(target, IoIntent::Fetch(FetchPriority::Normal))
                    .with_scope_retain(retain_raw),
            );
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeCx<'_>,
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

        let mut array = self.decode_raw_segment(Some(rows), bufs)?;
        // Handle embedded `DictArray` BEFORE `slice`/`filter` so lazy `SliceArray`/`FilterArray`
        // wrappers never hide `Dict` from predicate pushdown:
        // - When filtered `codes.len() < values.len()` (e.g. 4,915 codes vs 10,000 FSST URLs),
        //   take compressed `values` BEFORE canonicalizing so FSST only decompresses active rows!
        // - Otherwise preserve `DictArray(canon_codes, canon_vals)` for `O(|values|)` pushdown.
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
            let mut codes = slice(dict.codes().clone())?;
            if !mask.all_true() {
                codes = codes.filter(mask)?;
            }
            // When `defer_canonical` is enabled and active row count exceeds dictionary cardinality
            // (e.g. low-cardinality `l_shipinstruct` / `l_shipmode` with 4–7 values across 8,192 rows),
            // keep compressed `BitPacked` codes inside `DictArray` so Vortex's `Dict` kernel evaluates
            // predicates in O(|values|) + compressed `BitPacked` SIMD without unpacking codes!
            if self.defer_canonical && codes.len() >= dict.values().len() {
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
        let mut raw = self.decode_raw_segment(None, bufs)?;
        // The sort guarantee applies only inside this logical leaf.
        // Search the advertised rows, including their own null span.
        if self.row_window != (0..self.full_row_count) {
            raw = raw.slice(
                usize::try_from(self.row_window.start)?..usize::try_from(self.row_window.end)?,
            )?;
        }
        let mut exec_ctx = self.session.create_execution_ctx();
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
        let ordered_values = matches!(
            raw.dtype(),
            DType::Primitive(PType::I32 | PType::I64, _) | DType::Utf8(_) | DType::Binary(_)
        );
        if enc_id.as_ref() == "vortex.alp" && matches!(raw.dtype(), DType::Primitive(PType::F64, _))
        {
            self.probe_alp_f64_raw(&raw, nulls, keys, order, &mut exec_ctx)
        } else if enc_id.as_ref() == "vortex.fsst"
            && matches!(raw.dtype(), DType::Utf8(_) | DType::Binary(_))
        {
            Self::probe_fsst_raw(&raw, nulls, keys, order, &mut exec_ctx)
        } else if ordered_values && let Some(re) = raw.as_opt::<RunEnd>() {
            Self::probe_runend_raw(&re, keys, order, &mut exec_ctx)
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
        let ser = self
            .session
            .array_serialize(raw)?
            .ok_or_else(|| vortex_err!("vortex.alp missing serializer in session"))?;
        let (exp_e, exp_f, patch_offset) = parse_alp_metadata(&ser.metadata)?;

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
            exponents: AlpExponents::new(exp_e, exp_f),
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
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut vortex_array::ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let ends_prim = re.ends().clone().execute::<PrimitiveArray>(exec_ctx)?;
        let raw_ends = prim_to_u64_vec(&ends_prim, 0, usize::MAX)?;
        let offset = u64::try_from(re.offset()).unwrap_or(0);
        let max_len = u64::try_from(re.len()).unwrap_or(u64::MAX);

        let mut skip_runs = 0usize;
        let mut adj_ends = Vec::with_capacity(raw_ends.len());
        for &end in &raw_ends {
            if end <= offset {
                skip_runs += 1;
            } else {
                adj_ends.push((end - offset).min(max_len));
            }
        }
        if adj_ends.is_empty() {
            return Ok(RowSet::empty());
        }

        let mut vals_ref = re.values().clone();
        if skip_runs > 0 || adj_ends.len() < vals_ref.len() {
            vals_ref = vals_ref.slice(skip_runs..skip_runs + adj_ends.len())?;
        }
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

fn read_varint(bytes: &[u8], pos: &mut usize) -> VortexResult<u64> {
    let mut result = 0u64;
    let mut shift = 0u32;
    while *pos < bytes.len() {
        let b = bytes[*pos];
        *pos += 1;
        result |= u64::from(b & 0x7F)
            .checked_shl(shift)
            .ok_or_else(|| vortex_err!("protobuf varint overflow"))?;
        if b & 0x80 == 0 {
            return Ok(result);
        }
        shift += 7;
    }
    vortex_bail!("truncated protobuf varint in ALPMetadata")
}

fn parse_alp_metadata(bytes: &[u8]) -> VortexResult<(u8, u8, u64)> {
    let mut pos = 0usize;
    let mut exp_e = 0u8;
    let mut exp_f = 0u8;
    let mut patch_offset = 0u64;

    while pos < bytes.len() {
        let tag = read_varint(bytes, &mut pos)?;
        let field_num = tag >> 3;
        let wire_type = tag & 0x07;
        match (field_num, wire_type) {
            (1, 0) => {
                exp_e = u8::try_from(read_varint(bytes, &mut pos)?)
                    .map_err(|e| vortex_err!("ALP exp_e overflow: {e}"))?;
            }
            (2, 0) => {
                exp_f = u8::try_from(read_varint(bytes, &mut pos)?)
                    .map_err(|e| vortex_err!("ALP exp_f overflow: {e}"))?;
            }
            (3, 2) => {
                let sub_len = usize::try_from(read_varint(bytes, &mut pos)?)
                    .map_err(|e| vortex_err!("ALP patches len overflow: {e}"))?;
                let end = pos
                    .checked_add(sub_len)
                    .filter(|&e| e <= bytes.len())
                    .ok_or_else(|| vortex_err!("truncated ALP PatchesMetadata"))?;
                let mut sub_pos = pos;
                while sub_pos < end {
                    let p_tag = read_varint(bytes, &mut sub_pos)?;
                    let p_field = p_tag >> 3;
                    let p_wire = p_tag & 0x07;
                    if p_field == 2 && p_wire == 0 {
                        patch_offset = read_varint(bytes, &mut sub_pos)?;
                    } else if p_wire == 0 {
                        let _ = read_varint(bytes, &mut sub_pos)?;
                    } else {
                        break;
                    }
                }
                pos = end;
            }
            (_, 0) => {
                let _ = read_varint(bytes, &mut pos)?;
            }
            (_, 2) => {
                let skip = usize::try_from(read_varint(bytes, &mut pos)?)
                    .map_err(|e| vortex_err!("protobuf skip overflow: {e}"))?;
                pos = pos
                    .checked_add(skip)
                    .filter(|&e| e <= bytes.len())
                    .ok_or_else(|| vortex_err!("truncated protobuf field"))?;
            }
            _ => break,
        }
    }
    Ok((exp_e, exp_f, patch_offset))
}

#[cfg(test)]
mod tests {
    use vortex_array::IntoArray;
    use vortex_array::arrays::ConstantArray;
    use vortex_array::serde::SerializeOptions;

    use super::*;

    #[test]
    fn zstd_flat_leaf_caches_canonical_when_defer_canonical_is_true() -> VortexResult<()> {
        let session = crate::tests::make_vortex_session();
        let arr = ConstantArray::new(42i64, 1000).into_array();
        let write_ctx = vortex_array::ArrayContext::empty();
        let serialized = arr.serialize(&write_ctx, &session, &SerializeOptions::default())?;
        let mut bytes = Vec::new();
        for buf in serialized {
            bytes.extend_from_slice(buf.as_ref());
        }
        let handle = BufferHandle::new_host(ByteBuffer::from(bytes));

        let seg_id = SegmentId::from(0u32);
        let object_id = ObjectId(1);
        let decoded_cache = Arc::new(DecodedSegmentCache::default());
        let array_ctx = ReadContext::new(vec![arr.encoding_id()]);
        let layout = vortex_layout::layouts::flat::FlatLayout::new(
            1000,
            arr.dtype().clone(),
            seg_id,
            array_ctx.clone(),
        )
        .into_layout();

        let leaf = VortexFlatLeaf {
            layout,
            dtype: arr.dtype().clone(),
            full_row_count: 1000,
            row_window: 0..500,
            row_count: 500,
            segment_ids: vec![seg_id],
            segment_specs: vec![SegmentSpec {
                offset: 0,
                length: u32::try_from(handle.len())
                    .map_err(|e| vortex_err!("segment length overflow: {e}"))?,
                alignment: vortex_buffer::Alignment::new(1),
            }],
            preloaded: Some(handle),
            array_ctx,
            array_tree: None,
            cache_segment: false,
            defer_canonical: true,
            has_zstd: true,
            decoded_cache: Arc::clone(&decoded_cache),
            object_id,
            object_identity: None,
            session,
        };

        let decoded = leaf.decode_raw_segment(None, &ReadBuffers::default())?;
        assert_eq!(decoded.encoding_id().as_ref(), "vortex.primitive");
        let cached = decoded_cache
            .get_for_object(object_id, *seg_id)
            .ok_or_else(|| vortex_err!("expected segment to be cached"))?;
        assert_eq!(cached.encoding_id().as_ref(), "vortex.primitive");
        Ok(())
    }
}
