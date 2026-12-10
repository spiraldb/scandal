//! `LeafNode` and `FlatLowerer` for Vortex `FlatLayout` (`vortex.flat`).

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::runend::{RunEndArrayExt, RunEndArraySlotsExt};
use vortex_array::arrays::{
    Dict, DictArray, Extension, ExtensionArray, Filter, PrimitiveArray, RunEnd, Slice,
    VarBinViewArray,
};
use vortex_array::matcher::Matcher;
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
use scandal::io::{
    ByteRead, IoIntent, IoRequestId, ObjectId, ObjectIdentity, Priority, ReadTarget,
};
use scandal::kernel::{
    AlpExponents, AlpF64Chunk, CompressedProbe, FsstChunk, FsstSymbolTable, SortedNullSpan,
    ZoneGallop,
};
use scandal::plan::{
    EvalCx, IoRequest, KeySlice, LeafNode, Plan, ReadBuffers, RowSet, SeekGranularity, SortOrder,
};

use super::registry::{DecodedSegmentCache, VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `FlatLayout` (`vortex.flat`).
#[derive(Debug, Default)]
pub struct FlatLowerer;

impl VortexLayoutLowerer for FlatLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::flat()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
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
    segment_ids: Vec<SegmentId>,
    segment_specs: Vec<SegmentSpec>,
    preloaded: Option<BufferHandle>,
    array_ctx: ReadContext,
    array_tree: Option<ByteBuffer>,
    cache_segment: bool,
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

    #[inline]
    fn consumed_span(&self, rows: Option<&RowSet>) -> u64 {
        if self.in_list_elements
            && let Some(rs) = rows
        {
            rs.bounds()
                .map_or(self.row_count, |b| b.end.saturating_sub(b.start))
                .min(self.row_count)
        } else {
            self.row_count
        }
    }

    #[inline]
    fn should_cache_segment(&self, rows: Option<&RowSet>) -> bool {
        self.cache_segment
            || self.row_window.start > 0
            || self.row_window.end < self.full_row_count
            || (self.in_list_elements
                && rows.is_some_and(|rs| {
                    rs.bounds()
                        .is_some_and(|b| b.start > 0 || b.end < self.row_count)
                }))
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
            let parts = match &self.array_tree {
                Some(tree) => {
                    SerializedArray::from_flatbuffer_and_segment(tree.clone(), buf.clone())?
                }
                None => SerializedArray::try_from(buf.clone())?,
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
                } else if self.cache_segment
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
            self.decoded_cache.get_or_try_insert_for_object_opts(
                self.object_id,
                *seg_id,
                self.cache_segment,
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
        let use_cache = self.should_cache_segment(Some(rows));
        let consumed_span = self.consumed_span(Some(rows));
        let retain_raw = self.cache_segment || (use_cache && consumed_span < self.full_row_count);
        for spec in &self.segment_specs {
            let target = ReadTarget::new(
                self.object_id,
                ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
            );
            out.push(
                IoRequest::new(IoRequestId(0), target, IoIntent::Fetch(Priority::Demand))
                    .with_scope_retain(retain_raw),
            );
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let Some(mask) = rows.slice_to_mask(0..self.row_count) else {
            return Canonical::try_empty(&self.dtype).map(IntoArray::into_array);
        };
        if mask.all_false() {
            return Canonical::try_empty(&self.dtype).map(IntoArray::into_array);
        }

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
            let mut codes = dict.codes().clone();
            if self.row_window.start > 0 || self.row_window.end < self.full_row_count {
                let lo = usize::try_from(self.row_window.start)
                    .map_err(|e| vortex_error::vortex_err!("window start overflow: {e}"))?;
                let hi = usize::try_from(self.row_window.end)
                    .map_err(|e| vortex_error::vortex_err!("window end overflow: {e}"))?;
                codes = codes.slice(lo..hi)?;
            }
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
                if self.defer_canonical && dict.values().encoding_id().as_ref() == "vortex.onpair" {
                    return DictArray::try_new(canon_codes, dict.values().clone())
                        .map(IntoArray::into_array)
                        .map(wrap_ext);
                }
                return dict
                    .values()
                    .take(canon_codes)?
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

        if self.row_window.start > 0 || self.row_window.end < self.full_row_count {
            let lo = usize::try_from(self.row_window.start)
                .map_err(|e| vortex_error::vortex_err!("window start overflow: {e}"))?;
            let hi = usize::try_from(self.row_window.end)
                .map_err(|e| vortex_error::vortex_err!("window end overflow: {e}"))?;
            let is_onpair = self.defer_canonical && array.encoding_id().as_ref() == "vortex.onpair";
            array = array.slice(lo..hi)?;
            if is_onpair {
                struct NonSlice;
                impl Matcher for NonSlice {
                    type Match<'a> = &'a ArrayRef;
                    fn matches(arr: &ArrayRef) -> bool {
                        !arr.is::<Slice>()
                    }
                    fn try_match(arr: &ArrayRef) -> Option<Self::Match<'_>> {
                        (!arr.is::<Slice>()).then_some(arr)
                    }
                }
                let mut exec_ctx = self.session.create_execution_ctx();
                array = array.execute_until::<NonSlice>(&mut exec_ctx)?;
            }
        }

        if !mask.all_true() {
            let is_onpair = self.defer_canonical && array.encoding_id().as_ref() == "vortex.onpair";
            array = array.filter(mask)?;
            if is_onpair {
                struct NonFilter;
                impl Matcher for NonFilter {
                    type Match<'a> = &'a ArrayRef;
                    fn matches(arr: &ArrayRef) -> bool {
                        !arr.is::<Filter>()
                    }
                    fn try_match(arr: &ArrayRef) -> Option<Self::Match<'_>> {
                        (!arr.is::<Filter>()).then_some(arr)
                    }
                }
                let mut exec_ctx = self.session.create_execution_ctx();
                array = array.execute_until::<NonFilter>(&mut exec_ctx)?;
            }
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
        let raw = self.decode_raw_segment(None, bufs)?;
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
        let matched_full = if enc_id.as_ref() == "vortex.alp"
            && matches!(raw.dtype(), DType::Primitive(PType::F64, _))
        {
            self.probe_alp_f64_raw(&raw, nulls, keys, order, &mut exec_ctx)?
        } else if enc_id.as_ref() == "vortex.fsst"
            && matches!(raw.dtype(), DType::Utf8(_) | DType::Binary(_))
        {
            Self::probe_fsst_raw(&raw, nulls, keys, order, &mut exec_ctx)?
        } else if let Some(re) = raw.as_opt::<RunEnd>() {
            Self::probe_runend_raw(&re, keys, order, &mut exec_ctx)?
        } else if let Some(dict) = raw.as_opt::<Dict>() {
            Self::probe_dict_raw(&dict, nulls, keys, order, &mut exec_ctx)?
        } else {
            Self::probe_canonical_or_clamped(&raw, nulls, keys, order, &mut exec_ctx)?
        };

        if self.row_window.start == 0 && self.row_window.end == self.full_row_count {
            return Ok(matched_full);
        }
        let windowed = matched_full.intersect(&RowSet::from_range(self.row_window.clone()));
        if windowed.is_empty() || self.row_window.start == 0 {
            return Ok(windowed);
        }
        let base = self.row_window.start;
        let shifted: Vec<Range<u64>> = windowed
            .to_runs_vec()
            .into_iter()
            .map(|r| (r.start - base)..(r.end - base))
            .collect();
        Ok(RowSet::from_sorted_disjoint_runs(shifted))
    }

    fn probe_alp_f64_raw(
        &self,
        raw: &ArrayRef,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut vortex_array::ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let f64_keys = decode_f64_keys(keys)?;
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
        let utf8_keys = decode_bytes_keys(keys)?;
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
        match canon {
            Canonical::Primitive(prim) => probe_primitive(&prim, nulls, keys, order),
            Canonical::VarBinView(vbv) => probe_varbinview(&vbv, nulls, keys, order),
            other => vortex_bail!(
                "unsupported Canonical variant {:?} in VortexFlatLeaf::probe_sorted",
                other.into_array().dtype()
            ),
        }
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

fn probe_primitive(
    prim: &PrimitiveArray,
    nulls: SortedNullSpan,
    keys: &KeySlice<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    match prim.ptype() {
        PType::I8 => {
            let k = decode_fixed_keys(keys, 1, |b| b[0] as i8)?;
            Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<i8>(),
                nulls,
                &k,
                false,
                order,
            ))
        }
        PType::I16 => {
            let k = decode_fixed_keys(keys, 2, |b| i16::from_le_bytes([b[0], b[1]]))?;
            Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<i16>(),
                nulls,
                &k,
                false,
                order,
            ))
        }
        PType::I32 => {
            let k = decode_fixed_keys(keys, 4, |b| i32::from_le_bytes([b[0], b[1], b[2], b[3]]))?;
            Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<i32>(),
                nulls,
                &k,
                false,
                order,
            ))
        }
        PType::I64 => {
            let k = decode_fixed_keys(keys, 8, |b| {
                i64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
            })?;
            Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<i64>(),
                nulls,
                &k,
                false,
                order,
            ))
        }
        PType::U8 => {
            let k = decode_fixed_keys(keys, 1, |b| b[0])?;
            Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<u8>(),
                nulls,
                &k,
                false,
                order,
            ))
        }
        PType::U16 => {
            let k = decode_fixed_keys(keys, 2, |b| u16::from_le_bytes([b[0], b[1]]))?;
            Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<u16>(),
                nulls,
                &k,
                false,
                order,
            ))
        }
        PType::U32 => {
            let k = decode_fixed_keys(keys, 4, |b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))?;
            Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<u32>(),
                nulls,
                &k,
                false,
                order,
            ))
        }
        PType::U64 => {
            let k = decode_fixed_keys(keys, 8, |b| {
                u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
            })?;
            Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<u64>(),
                nulls,
                &k,
                false,
                order,
            ))
        }
        PType::F32 => {
            let k: Vec<f64> = decode_fixed_keys(keys, 4, |b| {
                f64::from(f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
            })?;
            let vals = prim.as_slice::<f32>();
            Ok(probe_float_slice(
                vals.len(),
                |idx| f64::from(vals[idx]),
                nulls,
                &k,
                order,
            ))
        }
        PType::F64 => {
            let k = decode_f64_keys(keys)?;
            let vals = prim.as_slice::<f64>();
            Ok(probe_float_slice(
                vals.len(),
                |idx| vals[idx],
                nulls,
                &k,
                order,
            ))
        }
        other => vortex_bail!("unsupported float/half PType {other:?} in probe_sorted"),
    }
}

fn probe_float_slice<F>(
    _len: usize,
    val_at: F,
    nulls: SortedNullSpan,
    keys: &[f64],
    order: SortOrder,
) -> RowSet
where
    F: Fn(usize) -> f64,
{
    let (_, valid_range) = nulls.split_ranges(order.nulls);
    if valid_range.is_empty() || keys.is_empty() {
        return RowSet::empty();
    }
    let mut runs = Vec::with_capacity(keys.len());
    let mut cursor = valid_range.start;
    for &key in keys {
        if cursor >= valid_range.end {
            break;
        }
        if key.is_nan() && !order.nan_eq {
            continue;
        }
        let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
            order.cmp_f64_order(val_at(idx), key) == Ordering::Less
        });
        cursor = lo;
        if lo < valid_range.end && order.float_eq(val_at(lo), key) {
            let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                order.float_eq(val_at(idx), key)
            });
            runs.push(lo as u64..hi as u64);
            cursor = hi;
        }
    }
    RowSet::from_ranges(runs)
}

fn probe_varbinview(
    vbv: &VarBinViewArray,
    nulls: SortedNullSpan,
    keys: &KeySlice<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    let utf8_keys = decode_bytes_keys(keys)?;
    let (_, valid_range) = nulls.split_ranges(order.nulls);
    if valid_range.is_empty() || utf8_keys.is_empty() {
        return Ok(RowSet::empty());
    }
    let views = vbv.views();
    let slice_at = |idx: usize| -> &[u8] {
        let v = &views[idx];
        if v.is_inlined() {
            v.as_inlined().value()
        } else {
            let view = v.as_view();
            let off = view.offset as usize;
            let len = view.size as usize;
            &vbv.buffer(view.buffer_index as usize).as_slice()[off..off + len]
        }
    };
    let mut runs = Vec::with_capacity(utf8_keys.len());
    let mut cursor = valid_range.start;
    for &key in &utf8_keys {
        if cursor >= valid_range.end {
            break;
        }
        let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
            order.cmp_ord(&slice_at(idx), &key) == Ordering::Less
        });
        cursor = lo;
        if lo < valid_range.end && slice_at(lo) == key {
            let hi =
                ZoneGallop::partition_point_from(lo, valid_range.end, |idx| slice_at(idx) == key);
            runs.push(lo as u64..hi as u64);
            cursor = hi;
        }
    }
    Ok(RowSet::from_ranges(runs))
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
                let k =
                    decode_fixed_keys(keys, 4, |b| i32::from_le_bytes([b[0], b[1], b[2], b[3]]))?;
                Ok(CompressedProbe::probe_dict_ord(
                    codes, nulls, d, sorted, &k, false, order,
                ))
            }
            PType::I64 => {
                let d = prim.as_slice::<i64>();
                let sorted = d.windows(2).all(|w| w[0] <= w[1]);
                let k = decode_fixed_keys(keys, 8, |b| {
                    i64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
                })?;
                Ok(CompressedProbe::probe_dict_ord(
                    codes, nulls, d, sorted, &k, false, order,
                ))
            }
            PType::F64 => {
                let d = prim.as_slice::<f64>();
                let k = decode_f64_keys(keys)?;
                Ok(probe_float_slice(
                    codes.len(),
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
            let utf8_keys = decode_bytes_keys(keys)?;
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
                let k =
                    decode_fixed_keys(keys, 4, |b| i32::from_le_bytes([b[0], b[1], b[2], b[3]]))?;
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
                let k = decode_fixed_keys(keys, 8, |b| {
                    i64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
                })?;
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
            let utf8_keys = decode_bytes_keys(keys)?;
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

fn decode_fixed_keys<T, F>(keys: &KeySlice<'_>, width: usize, parse: F) -> VortexResult<Vec<T>>
where
    F: Fn(&[u8]) -> T,
{
    if keys.data.len() != keys.len.saturating_mul(width) {
        vortex_bail!(
            "KeySlice byte length {} does not match {} keys * {width}B",
            keys.data.len(),
            keys.len
        );
    }
    Ok(keys.data.chunks_exact(width).map(parse).collect())
}

fn decode_f64_keys(keys: &KeySlice<'_>) -> VortexResult<Vec<f64>> {
    decode_fixed_keys(keys, 8, |b| {
        f64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
    })
}

fn decode_bytes_keys<'a>(keys: &'a KeySlice<'a>) -> VortexResult<Vec<&'a [u8]>> {
    let mut out = Vec::with_capacity(keys.len);
    let mut pos = 0usize;
    let data = keys.data;
    for _ in 0..keys.len {
        let Some(len_bytes) = data.get(pos..pos + 4) else {
            vortex_bail!("truncated length-prefixed KeySlice at byte {pos}");
        };
        let slen =
            u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as usize;
        pos += 4;
        let Some(slice) = data.get(pos..pos + slen) else {
            vortex_bail!("truncated KeySlice payload of {slen}B at byte {pos}");
        };
        out.push(slice);
        pos += slen;
    }
    Ok(out)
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
