//! `LeafNode` and `FlatLowerer` for Vortex `FlatLayout` (`vortex.flat`).

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{Dict, DictArray};
use vortex_array::dtype::DType;
use vortex_array::serde::SerializedArray;
use vortex_array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::SegmentSpec;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::segments::SegmentId;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;
use vortex_session::registry::ReadContext;

use crate::io::{ByteRead, IoIntent, IoRequestId, ObjectId, Priority, ReadTarget};
use crate::plan::{
    EvalCx, IoRequest, KeySlice, LeafNode, Plan, ReadBuffers, RowSet, SeekGranularity, SortOrder,
};

use super::registry::{DecodedSegmentCache, VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `FlatLayout` (`vortex.flat`).
#[derive(Debug, Default)]
pub struct FlatLowerer;

impl VortexLayoutLowerer for FlatLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.flat")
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
            let idx = usize::try_from(**seg_id)
                .map_err(|e| vortex_error::vortex_err!("SegmentId overflow: {e}"))?;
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
        let preloaded = segment_ids
            .first()
            .and_then(|seg_id| cx.shared_state().get_preloaded(**seg_id));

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
            decoded_cache: Arc::clone(cx.shared_state().decoded_segments()),
            object_id: cx.object_id(),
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
    preloaded: Option<vortex_array::buffer::BufferHandle>,
    array_ctx: ReadContext,
    array_tree: Option<ByteBuffer>,
    cache_segment: bool,
    decoded_cache: Arc<DecodedSegmentCache>,
    object_id: ObjectId,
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

    fn decode_raw_segment(&self, bufs: &ReadBuffers) -> VortexResult<ArrayRef> {
        let Some(&seg_id) = self.segment_ids.first() else {
            vortex_bail!("VortexFlatLeaf has no segments");
        };
        let use_cache = self.cache_segment
            || self.row_window.start > 0
            || self.row_window.end < self.full_row_count;
        if use_cache && let Some(cached) = self.decoded_cache.get(*seg_id) {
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
            None => bufs.get(&target).ok_or_else(|| {
                vortex_error::vortex_err!("missing segment buffer in ReadBuffers")
            })?,
        };

        let full_rows = usize::try_from(self.full_row_count)
            .map_err(|e| vortex_error::vortex_err!("FlatLayout row count overflow: {e}"))?;

        let decode_fn = || -> VortexResult<ArrayRef> {
            let parts = match &self.array_tree {
                Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), buf.clone())?,
                None => SerializedArray::try_from(buf.clone())?,
            };
            let mut raw = parts.decode(&self.dtype, full_rows, &self.array_ctx, &self.session)?;
            // For shared cached segments, canonicalize embedded `DictArray::values()` or retained
            // segments ONCE inside `DecodedSegmentCache` so multiple morsels never re-decompress!
            if use_cache {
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
            self.decoded_cache.get_or_try_insert_with(*seg_id, decode_fn)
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

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() || self.row_count == 0 || self.preloaded.is_some() {
            return;
        }
        let use_cache = self.cache_segment
            || self.row_window.start > 0
            || self.row_window.end < self.full_row_count;
        if use_cache
            && let Some(&seg_id) = self.segment_ids.first()
            && self.decoded_cache.get(*seg_id).is_some()
        {
            return;
        }
        for spec in &self.segment_specs {
            let target = ReadTarget::new(
                self.object_id,
                ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
            );
            out.push(IoRequest::new(
                IoRequestId(0),
                target,
                IoIntent::Fetch(Priority::Demand),
            ));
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

        let mut array = self.decode_raw_segment(bufs)?;
        // Handle embedded `DictArray` BEFORE `slice`/`filter` so lazy `SliceArray`/`FilterArray`
        // wrappers never hide `Dict` from predicate pushdown:
        // - When filtered `codes.len() < values.len()` (e.g. 4,915 codes vs 10,000 FSST URLs),
        //   take compressed `values` BEFORE canonicalizing so FSST only decompresses active rows!
        // - Otherwise preserve `DictArray(canon_codes, canon_vals)` for `O(|values|)` pushdown.
        if let Some(dict) = array.as_opt::<Dict>() {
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
            let mut exec_ctx = self.session.create_execution_ctx();
            let canon_codes = codes.execute::<Canonical>(&mut exec_ctx)?.into_array();
            if canon_codes.len() < dict.values().len() {
                let taken = dict.values().take(canon_codes)?;
                return taken.execute::<Canonical>(&mut exec_ctx).map(IntoArray::into_array);
            }
            let canon_vals = dict
                .values()
                .clone()
                .execute::<Canonical>(&mut exec_ctx)?
                .into_array();
            return DictArray::try_new(canon_codes, canon_vals).map(IntoArray::into_array);
        }

        if self.row_window.start > 0 || self.row_window.end < self.full_row_count {
            let lo = usize::try_from(self.row_window.start)
                .map_err(|e| vortex_error::vortex_err!("window start overflow: {e}"))?;
            let hi = usize::try_from(self.row_window.end)
                .map_err(|e| vortex_error::vortex_err!("window end overflow: {e}"))?;
            array = array.slice(lo..hi)?;
        }

        if !mask.all_true() {
            array = array.filter(mask)?;
        }

        // Execute SIMD decompression (`FastLanes`, `ALP`, `FSST`) using `self.session`'s full
        // kernel registry on worker threads.
        if !self.dtype.is_struct() && !matches!(self.dtype, DType::List(..)) {
            let mut exec_ctx = self.session.create_execution_ctx();
            array = array.execute::<Canonical>(&mut exec_ctx)?.into_array();
        }
        Ok(array)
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
