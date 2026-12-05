//! `EvidenceSource`, file-level 0-I/O aggregate pushdown, and per-zone `ZonedLayout` pruning for Vortex.

use std::fmt;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnSatisfaction};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ConstantArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::serde::SerializedArray;
use vortex_array::stats::{Precision, Stat};
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::{FileStatistics, Footer, SegmentSpec};
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED, Zoned};
use vortex_layout::segments::SegmentSource;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
use scandal::io::{ByteRead, ObjectId, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget};
use scandal::plan::{
    AggRequest, EvidenceCost, EvidenceSource, FieldId, FieldMaskOps, IoCx, Plan, ZoneBounds,
    ZoneMask,
};

use super::registry::{VortexLayoutLowerer, VortexLowerCx, VortexSharedState};

/// `VortexLayoutLowerer` for Vortex `ZonedLayout` (`vortex.zoned`).
#[derive(Debug, Default)]
pub struct ZonedLowerer;

impl VortexLayoutLowerer for ZonedLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.zoned")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = layout.slot(0)? else {
            vortex_bail!("ZonedLayout missing data child slot 0");
        };
        let data = cx.lower(&data_layout)?;

        let zone_len = layout
            .as_opt::<Zoned>()
            .map(|z| u64::try_from(z.zone_len()).unwrap_or(8192))
            .unwrap_or(8192)
            .max(1);
        let row_count = data.row_count();
        let stats_layout = layout.slot(1)?;
        let aggregate_fns = layout
            .new_plan()
            .ok()
            .and_then(|p| {
                p.as_opt::<vortex_scan::plan::Zoned>()
                    .map(|z| Arc::clone(z.aggregate_fns()))
            })
            .unwrap_or_default();
        let zone_base_idx = match cx.row_window() {
            None => Some(0usize),
            Some(win)
                if win.start % zone_len == 0
                    && (win.end == layout.row_count() || win.end % zone_len == 0) =>
            {
                usize::try_from(win.start / zone_len).ok()
            }
            Some(_) => None,
        };

        let evidence = Arc::new(VortexZoneSource {
            zone_len,
            row_count,
            col_dtype: data_layout.dtype().clone(),
            aggregate_fns,
            zone_base_idx,
            stats_layout,
            segments: Arc::clone(cx.segments()),
            segment_map: Arc::clone(cx.segment_map()),
            object_id: cx.object_id(),
            shared_state: Arc::clone(cx.shared_state()),
            session: cx.session().clone(),
            cached_stats_table: OnceLock::new(),
            cached_zone_stats: OnceLock::new(),
        });

        Ok(Arc::new(Plan::Indexed { data, evidence }))
    }
}

/// `VortexLayoutLowerer` for legacy Vortex stats layouts (`vortex.stats`).
#[derive(Debug, Default)]
pub struct LegacyStatsLowerer;

impl VortexLayoutLowerer for LegacyStatsLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.stats")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = layout.slot(0)? else {
            vortex_bail!("LegacyStatsLayout missing data child slot 0");
        };
        cx.lower(&data_layout)
    }
}

/// Column-level [`EvidenceSource`] backed by a Vortex `ZonedLayout` stats table.
pub struct VortexZoneSource {
    zone_len: u64,
    row_count: u64,
    col_dtype: DType,
    aggregate_fns: Arc<[AggregateFnRef]>,
    zone_base_idx: Option<usize>,
    stats_layout: Option<LayoutRef>,
    segments: Arc<dyn SegmentSource>,
    segment_map: Arc<[SegmentSpec]>,
    object_id: ObjectId,
    shared_state: Arc<VortexSharedState>,
    session: VortexSession,
    cached_stats_table: OnceLock<Option<StructArray>>,
    cached_zone_stats: OnceLock<Vec<ZoneStats>>,
}

impl fmt::Debug for VortexZoneSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexZoneSource")
            .field("zone_len", &self.zone_len)
            .field("row_count", &self.row_count)
            .field("has_stats", &self.stats_layout.is_some())
            .finish_non_exhaustive()
    }
}

impl VortexZoneSource {
    /// Returns the number of zones in this `VortexZoneSource`.
    #[must_use]
    pub fn num_zones(&self) -> usize {
        self.zone_bounds().len()
    }

    /// Returns the optional auxiliary statistics `LayoutRef`.
    #[must_use]
    pub fn stats_layout(&self) -> Option<&LayoutRef> {
        self.stats_layout.as_ref()
    }

    /// Returns the backing `SegmentSource`.
    #[must_use]
    pub fn segments(&self) -> &Arc<dyn SegmentSource> {
        &self.segments
    }

    /// Returns the `VortexSession`.
    #[must_use]
    pub fn session(&self) -> &VortexSession {
        &self.session
    }

    /// Returns the `AggregateFnRef`s stored in this `ZonedLayout` stats table.
    #[must_use]
    pub fn aggregate_fns(&self) -> &[AggregateFnRef] {
        &self.aggregate_fns
    }

    fn try_decode_preloaded_stats(&self) -> VortexResult<Option<StructArray>> {
        if let Some(cached) = self.cached_stats_table.get() {
            return Ok(cached.clone());
        }
        let Some(ref sl) = self.stats_layout else {
            let _ = self.cached_stats_table.set(None);
            return Ok(None);
        };
        let Some(flat) = sl.as_opt::<Flat>() else {
            return Ok(None);
        };
        let seg_ids = sl.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
            let _ = self.cached_stats_table.set(None);
            return Ok(None);
        };
        let Some(handle) = self.shared_state.get_preloaded(*seg_id) else {
            return Ok(None);
        };
        let decoded = decode_flat_stats_handle(sl, flat, handle, &self.session)?;
        let _ = self.cached_stats_table.set(Some(decoded.clone()));
        Ok(Some(decoded))
    }

    fn stage_stats_table_fetch(&self, io: &mut IoCx<'_>) -> Option<scandal::io::ReadBatch> {
        let sl = self.stats_layout.as_ref()?;
        let _ = sl.as_opt::<Flat>()?;
        let &seg_id = sl.segment_ids().first()?;
        let idx = usize::try_from(*seg_id).unwrap_or(usize::MAX);
        let spec = self.segment_map.get(idx)?;
        let target = ReadTarget::new(
            self.object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        );
        let mut b = ReadBatchBuilder::with_capacity(1);
        b.add_fetch(target);
        let batch = io.session_mut().submit_batch(b, Priority::Pioneer);
        let scheduler = Arc::clone(io.scheduler());
        scheduler.flush(io.session_mut(), None);
        Some(batch)
    }

    async fn resolve_stats_table(
        &self,
        pre_decoded: Option<StructArray>,
        staged_batch: Option<scandal::io::ReadBatch>,
    ) -> VortexResult<Option<StructArray>> {
        if let Some(st) = pre_decoded {
            return Ok(Some(st));
        }
        if let Some(cached) = self.cached_stats_table.get() {
            return Ok(cached.clone());
        }
        let Some(batch) = staged_batch else {
            return Ok(None);
        };
        let Some(ref sl) = self.stats_layout else {
            return Ok(None);
        };
        let Some(flat) = sl.as_opt::<Flat>() else {
            return Ok(None);
        };
        let handle = std::future::poll_fn(|cx| match batch.poll() {
            ReadBatchStep::Ready(Ok(mut bufs)) => {
                if let Some(h) = bufs.pop() {
                    std::task::Poll::Ready(Ok(h))
                } else {
                    std::task::Poll::Ready(Err(vortex_error::vortex_err!("empty zone ReadBatch")))
                }
            }
            ReadBatchStep::Ready(Err(err)) => {
                std::task::Poll::Ready(Err(vortex_error::vortex_err!("{err}")))
            }
            ReadBatchStep::Blocked(waiter) => {
                if waiter.register(cx.waker().clone()) {
                    cx.waker().wake_by_ref();
                }
                std::task::Poll::Pending
            }
        })
        .await?;
        let decoded = decode_flat_stats_handle(sl, flat, handle, &self.session)?;
        let _ = self.cached_stats_table.set(Some(decoded.clone()));
        Ok(Some(decoded))
    }

    fn get_or_extract_zone_stats(&self, st: &StructArray) -> VortexResult<&[ZoneStats]> {
        if let Some(v) = self.cached_zone_stats.get() {
            return Ok(v.as_slice());
        }
        let mut ctx = self.session.create_execution_ctx();
        let extracted = extract_zone_stats_from_struct(st, &self.col_dtype, &mut ctx)?;
        let _ = self.cached_zone_stats.set(extracted);
        self.cached_zone_stats
            .get()
            .map(Vec::as_slice)
            .ok_or_else(|| vortex_error::vortex_err!("OnceLock cached_zone_stats unset"))
    }
}

fn decode_flat_stats_handle(
    sl: &LayoutRef,
    flat: &vortex_layout::layouts::flat::FlatLayout,
    handle: BufferHandle,
    session: &VortexSession,
) -> VortexResult<StructArray> {
    let nzones = usize::try_from(sl.row_count()).unwrap_or(0);
    let parts = match flat.array_tree() {
        Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
        None => SerializedArray::try_from(handle)?,
    };
    let arr = parts.decode(sl.dtype(), nzones, flat.array_ctx(), session)?;
    let mut exec_ctx = session.create_execution_ctx();
    arr.execute::<StructArray>(&mut exec_ctx)
}

impl EvidenceSource for VortexZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.zone_len,
            row_count: self.row_count,
        }
    }

    fn evidence_cost(&self) -> EvidenceCost {
        if self.cached_stats_table.get().is_some() {
            return EvidenceCost::InMemory;
        }
        let Some(ref sl) = self.stats_layout else {
            return EvidenceCost::InMemory;
        };
        let Some(&seg_id) = sl.segment_ids().first() else {
            return EvidenceCost::InMemory;
        };
        if self.shared_state.get_preloaded(*seg_id).is_some() {
            return EvidenceCost::InMemory;
        }
        let idx = usize::try_from(*seg_id).unwrap_or(usize::MAX);
        match self.segment_map.get(idx) {
            Some(spec) => EvidenceCost::IoIndex {
                estimated_bytes: usize::try_from(spec.length).unwrap_or(usize::MAX),
            },
            None => EvidenceCost::InMemory,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let bounds = self.zone_bounds();
        let nzones = bounds.len();
        let is_col_root = FieldMaskOps::pure_field_path(input)
            .is_some_and(|fp| fp.parts().is_empty() && nzones > 0);
        let Some(base_z) = self.zone_base_idx.filter(|_| is_col_root) else {
            return Box::pin(async { Ok(None) });
        };

        let agg = agg.clone();
        let stat_dtype = stat_dtype.clone();
        let (pre_decoded, staged_batch) = match self.try_decode_preloaded_stats() {
            Ok(Some(st)) => (Some(st), None),
            Ok(None) => (None, self.stage_stats_table_fetch(io)),
            Err(e) => return Box::pin(async move { Err(e) }),
        };

        Box::pin(async move {
            let Some(st) = self.resolve_stats_table(pre_decoded, staged_batch).await? else {
                return Ok(None);
            };
            let z_stats = self.get_or_extract_zone_stats(&st)?;
            if base_z.saturating_add(nzones) <= z_stats.len() {
                let slice_opts: Vec<Option<ZoneStats>> = z_stats[base_z..(base_z + nzones)]
                    .iter()
                    .cloned()
                    .map(Some)
                    .collect();
                if let Some(arr) = ZoneStats::bind_stat_array(
                    &slice_opts,
                    &bounds,
                    &self.col_dtype,
                    &agg,
                    &stat_dtype,
                )? {
                    return Ok(Some(arr));
                }
            }

            // Custom `AggregateFnVTable` fallback: match stored `ZonedLayout` columns directly.
            let matched_col = self
                .aggregate_fns
                .iter()
                .find(|stored| stored.can_satisfy(&agg) == AggregateFnSatisfaction::Exact)
                .and_then(|stored| st.unmasked_field_by_name_opt(&stored.to_string()))
                .or_else(|| {
                    self.aggregate_fns
                        .is_empty()
                        .then(|| st.unmasked_field_by_name_opt(&agg.to_string()))
                        .flatten()
                });
            if let Some(col_arr) = matched_col
                && base_z.saturating_add(nzones) <= col_arr.len()
            {
                let sliced = col_arr.slice(base_z..(base_z + nzones))?;
                let target_dt = stat_dtype.as_nullable();
                let aligned = if sliced.dtype() == &target_dt {
                    sliced
                } else {
                    sliced.cast(target_dt)?
                };
                return Ok(Some(aligned));
            }
            Ok(None)
        })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let bounds = self.zone_bounds();
        let req = req.clone();
        let live = live_zones.live.clone();
        let needs_table = !req.is_row_count()
            && self.zone_base_idx.is_some()
            && req
                .pure_field_path()
                .is_some_and(|fp| fp.parts().len() <= 1);
        let (pre_decoded, staged_batch) = if needs_table {
            match self.try_decode_preloaded_stats() {
                Ok(Some(st)) => (Some(st), None),
                Ok(None) => (None, self.stage_stats_table_fetch(io)),
                Err(e) => return Box::pin(async move { Err(e) }),
            }
        } else {
            (None, None)
        };
        Box::pin(async move {
            let n = bounds.len();
            if req.is_row_count() {
                let mut out = Vec::with_capacity(n);
                for (idx, &is_live) in live.iter().enumerate() {
                    if !is_live {
                        out.push(None);
                    } else if let Some(range) = bounds.range(idx) {
                        out.push(req.try_satisfy_from_zone_stats(
                            None,
                            range.end - range.start,
                            None,
                        ));
                    } else {
                        out.push(None);
                    }
                }
                return Ok(out);
            }

            let Some(base_z) = self.zone_base_idx else {
                return Ok(vec![None; n]);
            };
            if !needs_table {
                return Ok(vec![None; n]);
            }
            let Some(st) = self.resolve_stats_table(pre_decoded, staged_batch).await? else {
                return Ok(vec![None; n]);
            };

            let mut ctx = self.session.create_execution_ctx();

            // 1. Direct `can_satisfy` match against stored `ZonedLayout` `AggregateFnRef`s
            //    (covers built-ins + arbitrary custom `AggregateFnVTable`s!).
            let matched_col = self
                .aggregate_fns
                .iter()
                .find(|stored| stored.can_satisfy(&req.func) == AggregateFnSatisfaction::Exact)
                .and_then(|stored| st.unmasked_field_by_name_opt(&stored.to_string()))
                .or_else(|| {
                    self.aggregate_fns
                        .is_empty()
                        .then(|| st.unmasked_field_by_name_opt(&req.func.to_string()))
                        .flatten()
                });

            if let Some(field_arr) = canon_opt(matched_col, &mut ctx)? {
                let mut out = Vec::with_capacity(n);
                for (z, &is_live) in live.iter().enumerate() {
                    if !is_live || base_z + z >= field_arr.len() {
                        out.push(None);
                        continue;
                    }
                    let sc = field_arr.execute_scalar(base_z + z, &mut ctx)?;
                    if sc.is_null() {
                        out.push(None);
                    } else {
                        out.push(Some(sc));
                    }
                }
                return Ok(out);
            }

            // 2. Bridge stored legacy `vortex.sum` + `vortex.null_count` into `SumV2` partial scalars,
            //    and synthesize `Count`, `Min`, `Max`, `NullCount`, `NanCount`, or constant `Sum` from `ZoneStats`.
            let z_stats = self.get_or_extract_zone_stats(&st)?;
            let sum_col = if let Some(sum_v2_opts) = req.func.as_opt::<SumV2>() {
                self.aggregate_fns
                    .iter()
                    .find(|stored| stored.as_opt::<Sum>() == Some(sum_v2_opts))
                    .and_then(|stored| st.unmasked_field_by_name_opt(&stored.to_string()))
                    .map(|c| canon_opt(Some(c), &mut ctx))
                    .transpose()?
                    .flatten()
            } else {
                None
            };

            let mut out = Vec::with_capacity(n);
            for (z, &is_live) in live.iter().enumerate() {
                if !is_live {
                    out.push(None);
                    continue;
                }
                let Some(range) = bounds.range(z) else {
                    out.push(None);
                    continue;
                };
                let zone_rows = range.end - range.start;
                let z_idx = base_z + z;

                if let Some(ref s_col) = sum_col
                    && z_idx < s_col.len()
                    && let Some(nc) = z_stats.get(z_idx).and_then(|zs| zs.null_count)
                {
                    if nc == zone_rows {
                        if let Some(ret_dt) = req.func.return_dtype(&self.col_dtype) {
                            let zero = Scalar::zero_value(&ret_dt.as_nonnullable());
                            out.push(SumV2::partial_from_sum(zero, true).ok());
                            continue;
                        }
                    } else {
                        let sum_sc = s_col.execute_scalar(z_idx, &mut ctx)?;
                        if !sum_sc.is_null()
                            && let Ok(partial) = SumV2::partial_from_sum(sum_sc, false)
                        {
                            out.push(Some(partial));
                            continue;
                        }
                    }
                }

                out.push(req.try_satisfy_from_zone_stats(
                    z_stats.get(z_idx),
                    zone_rows,
                    Some(&self.col_dtype),
                ));
            }
            Ok(out)
        })
    }
}

/// File-level [`EvidenceSource`] wrapping a Vortex root `Plan` with `Footer::statistics()`.
///
/// Answers 0-I/O pushdown aggregates (`COUNT(*)`, `COUNT(col)`, `MIN`, `MAX`, `SUM`, `NULL_COUNT`,
/// and any custom `AggregateFnVTable` recorded in `FileStatistics`) and file-level pruning proofs
/// directly from the deserialized Vortex `Footer` in **0 data GETs** (`R8`).
#[derive(Debug, Clone)]
pub struct VortexFileZoneSource {
    row_count: u64,
    file_stats: Option<Arc<FileStatistics>>,
    dtype: DType,
}

impl VortexFileZoneSource {
    /// Creates a new `VortexFileZoneSource` from footer row count, optional `FileStatistics`, and root `DType`.
    #[must_use]
    pub const fn new(
        row_count: u64,
        file_stats: Option<Arc<FileStatistics>>,
        dtype: DType,
    ) -> Self {
        Self {
            row_count,
            file_stats,
            dtype,
        }
    }

    /// Returns the root `DType` of this file.
    #[must_use]
    pub const fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn lookup_path_stats(
        &self,
        path: &FieldPath,
    ) -> Option<(&vortex_layout::layouts::file_stats::AggregateStats, &DType)> {
        let fs = self.file_stats.as_ref()?;
        fs.get_by_path(path)
    }

    fn satisfy_from_file_stats(&self, req: &AggRequest) -> Option<Scalar> {
        if req.is_row_count() {
            return req.try_satisfy_from_zone_stats(None, self.row_count, None);
        }
        let path = req.pure_field_path()?;
        let (agg_stats, col_dtype) = self.lookup_path_stats(&path)?;

        // 1. Direct `can_satisfy` over recorded `AggregateStat` entries (built-ins + custom `AggregateFnVTable`s!).
        for stat in agg_stats.iter() {
            if stat.aggregate_fn().can_satisfy(&req.func) == AggregateFnSatisfaction::Exact {
                if let Some(partial) = stat.partial() {
                    if !(req.func.is::<Sum>() && partial.is_null()) {
                        return Some(partial.clone());
                    }
                } else if let Precision::Exact(val) = stat.value()
                    && req.func.state_dtype(col_dtype) == req.func.return_dtype(col_dtype)
                    && !(req.func.is::<Sum>() && val.is_null())
                {
                    return Some(val.clone());
                }
            }
        }

        let z_stats = zone_stats_from_aggregate_stats(agg_stats);

        // 2. Bridge recorded `vortex.sum` + `vortex.null_count` into `SumV2` partial scalar!
        if let Some(sum_v2_opts) = req.func.as_opt::<SumV2>()
            && let Some(ref zs) = z_stats
            && let Some(nc) = zs.null_count
        {
            if nc == self.row_count {
                let ret_dt = req.func.return_dtype(col_dtype)?;
                let zero = Scalar::zero_value(&ret_dt.as_nonnullable());
                return SumV2::partial_from_sum(zero, true).ok();
            }
            for stat in agg_stats.iter() {
                if stat.aggregate_fn().as_opt::<Sum>() == Some(sum_v2_opts)
                    && let Precision::Exact(val) = stat.value()
                    && !val.is_null()
                {
                    return SumV2::partial_from_sum(val.clone(), false).ok();
                }
            }
        }

        req.try_satisfy_from_zone_stats(z_stats.as_ref(), self.row_count, Some(col_dtype))
    }
}

impl EvidenceSource for VortexFileZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        if self.row_count == 0 {
            return Box::pin(async { Ok(None) });
        }
        let Some(path) = FieldMaskOps::pure_field_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        let Some((agg_stats, col_dtype)) = self.lookup_path_stats(&path) else {
            return Box::pin(async { Ok(None) });
        };
        let bounds = self.zone_bounds();
        let zs = zone_stats_from_aggregate_stats(agg_stats);
        let built_res = ZoneStats::bind_stat_array(&[zs], &bounds, col_dtype, agg, stat_dtype);
        match built_res {
            Ok(Some(arr)) => return Box::pin(async move { Ok(Some(arr)) }),
            Err(e) => return Box::pin(async move { Err(e) }),
            Ok(None) => {}
        }

        for stat in agg_stats.iter() {
            if stat.aggregate_fn().can_satisfy(agg) == AggregateFnSatisfaction::Exact
                && let Precision::Exact(val) = stat.value()
                && !val.is_null()
            {
                let target_dt = stat_dtype.as_nullable();
                let nullable = val.clone().into_nullable();
                let aligned = if nullable.dtype() == &target_dt {
                    Ok(nullable)
                } else {
                    nullable.cast(&target_dt)
                };
                return Box::pin(async move {
                    let sc = aligned?;
                    Ok(Some(ConstantArray::new(sc, 1).into_array()))
                });
            }
        }
        Box::pin(async { Ok(None) })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let live = live_zones.live.clone();
        let n = self.zone_bounds().len();
        let single = self.satisfy_from_file_stats(req);
        Box::pin(async move {
            let mut out = Vec::with_capacity(n);
            for idx in 0..n {
                if live.get(idx).copied().unwrap_or(false) {
                    out.push(single.clone());
                } else {
                    out.push(None);
                }
            }
            Ok(out)
        })
    }
}

#[derive(Debug)]
struct VortexElementaryZoneEvidence {
    bounds: ZoneBounds,
    root_dtype: DType,
    col_zones: FxHashMap<FieldId, Vec<Option<ZoneStats>>>,
}

impl EvidenceSource for VortexElementaryZoneEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        if !FieldMaskOps::pure_field_path(input).is_some_and(|fp| fp.parts().len() <= 1) {
            return Box::pin(async { Ok(None) });
        }
        let Some(col_id) = FieldMaskOps::top_field_id(input) else {
            return Box::pin(async { Ok(None) });
        };
        let Some(zones) = self.col_zones.get(&col_id) else {
            return Box::pin(async { Ok(None) });
        };
        let col_dtype = match &self.root_dtype {
            DType::Struct(sf, _) => sf
                .field_by_index(col_id.0)
                .unwrap_or_else(|| input.dtype().clone()),
            other => other.clone(),
        };
        let res = ZoneStats::bind_stat_array(zones, &self.bounds, &col_dtype, agg, stat_dtype);
        Box::pin(async move { res })
    }
}

/// Sans-IO file-level and per-zone `ZonedLayout` statistics pruner for Vortex scans.
pub struct VortexZonePruner;

impl VortexZonePruner {
    /// Evaluates `conjuncts` against `Footer::statistics()` (Tier 1, 0 I/O) and per-column
    /// `ZonedLayout` zone maps (Tier 2, resolved from `preloaded` tail buffers or 1 coalesced batch),
    /// returning contiguous surviving row windows in `0..full_rows`.
    pub async fn prune_windows(
        footer: &Footer,
        conjuncts: &[CompiledConjunct],
        preloaded: &FxHashMap<u32, BufferHandle>,
        object_id: ObjectId,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Vec<Range<u64>>> {
        let root_layout = footer.layout();
        let full_rows = root_layout.row_count();
        if full_rows == 0 {
            return Ok(Vec::new());
        }
        if conjuncts.is_empty() || !conjuncts.iter().any(|c| c.falsify_proof.is_some()) {
            return Ok(vec![0..full_rows]);
        }

        // Collect referenced filter columns ONLY from conjuncts with a non-empty `falsify_proof`.
        let num_fields = root_layout.nslots().saturating_sub(1);
        let mut filter_cols: Vec<FieldId> = Vec::new();
        for c in conjuncts {
            if c.falsify_proof.is_none() {
                continue;
            }
            match c.filter_cols.indices() {
                Some(ids) => {
                    for &id in ids {
                        if !filter_cols.contains(&id) {
                            filter_cols.push(id);
                        }
                    }
                }
                None => {
                    for i in 0..num_fields {
                        let id = FieldId(i);
                        if !filter_cols.contains(&id) {
                            filter_cols.push(id);
                        }
                    }
                }
            }
        }

        let mut exec_ctx = session.create_execution_ctx();

        // Tier 1: File-level `Footer::statistics()` falsification (`0` extra GETs!).
        if let Some(file_stats) = footer.statistics() {
            let file_source = VortexFileZoneSource::new(
                full_rows,
                Some(Arc::new(file_stats.clone())),
                root_layout.dtype().clone(),
            );
            let file_bounds = file_source.zone_bounds();
            for c in conjuncts {
                if let Some(ref proof) = c.falsify_proof
                    && let Some(Ok(mask)) = EvidenceEvaluator::eval_proof_now(
                        proof,
                        &file_source,
                        &file_bounds,
                        io,
                        &mut exec_ctx,
                    )
                    && mask.len() > 0
                    && mask.value(0)
                {
                    return Ok(Vec::new());
                }
            }
        }

        // Tier 2: Per-zone `ZonedLayout` auxiliary stats table falsification (supports both
        // single top-level `ZonedLayout` and `ChunkedLayout` of per-group `ZonedLayout` children!).
        let mut col_zone_windows: FxHashMap<FieldId, Vec<(Range<u64>, ZoneStats)>> =
            FxHashMap::default();
        let mut split_points: Vec<u64> = vec![0, full_rows];

        for &col in &filter_cols {
            let Some(field_layout) = root_layout.slot(col.0 + 1)? else {
                continue;
            };
            if let Some(windows) = collect_field_zone_windows(
                &field_layout,
                0,
                footer.segment_map(),
                preloaded,
                object_id,
                session,
                io,
            )
            .await?
                && !windows.is_empty()
            {
                for (r, _) in &windows {
                    split_points.push(r.start);
                    split_points.push(r.end);
                }
                col_zone_windows.insert(col, windows);
            }
        }

        if col_zone_windows.is_empty() {
            return Ok(vec![0..full_rows]);
        }

        split_points.sort_unstable();
        split_points.dedup();

        let spans: Vec<Range<u64>> = split_points
            .windows(2)
            .filter_map(|pair| (pair[0] < pair[1]).then_some(pair[0]..pair[1]))
            .collect();
        if spans.is_empty() {
            return Ok(Vec::new());
        }
        let nzones = spans.len();
        let mut col_zones: FxHashMap<FieldId, Vec<Option<ZoneStats>>> = FxHashMap::default();
        for (&col, z_wins) in &col_zone_windows {
            let mut per_span = Vec::with_capacity(nzones);
            for span in &spans {
                let idx = z_wins.partition_point(|(r, _)| r.end <= span.start);
                let found = z_wins
                    .get(idx)
                    .filter(|(r, _)| r.start <= span.start && span.end <= r.end)
                    .map(|(r, zs)| {
                        zs.project_to_subrange(
                            span.end.saturating_sub(span.start),
                            r.end.saturating_sub(r.start),
                        )
                    });
                per_span.push(found);
            }
            col_zones.insert(col, per_span);
        }

        let elem_evidence = VortexElementaryZoneEvidence {
            bounds: ZoneBounds::Ragged(Arc::from(spans.clone())),
            root_dtype: root_layout.dtype().clone(),
            col_zones,
        };
        let mut falsified = vec![false; nzones];
        for c in conjuncts {
            if let Some(ref proof) = c.falsify_proof
                && let Some(Ok(mask)) = EvidenceEvaluator::eval_proof_now(
                    proof,
                    &elem_evidence,
                    &elem_evidence.bounds,
                    io,
                    &mut exec_ctx,
                )
            {
                for z in 0..nzones.min(mask.len()) {
                    if mask.value(z) {
                        falsified[z] = true;
                    }
                }
            }
        }

        let mut surviving: Vec<Range<u64>> = Vec::new();
        for (z, span) in spans.into_iter().enumerate() {
            if falsified[z] {
                continue;
            }
            if let Some(last) = surviving.last_mut()
                && last.end == span.start
            {
                last.end = span.end;
            } else {
                surviving.push(span);
            }
        }

        Ok(surviving)
    }
}

async fn collect_field_zone_windows(
    layout: &LayoutRef,
    base_row: u64,
    segment_map: &[SegmentSpec],
    preloaded: &FxHashMap<u32, BufferHandle>,
    object_id: ObjectId,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<Option<Vec<(Range<u64>, ZoneStats)>>> {
    let row_count = layout.row_count();
    if row_count == 0 {
        return Ok(Some(Vec::new()));
    }
    if let Some(zoned) = layout.as_opt::<Zoned>() {
        let zone_len = u64::try_from(zoned.zone_len()).unwrap_or(0);
        if zone_len == 0 {
            return Ok(None);
        }
        let Some(zones_layout) = layout.slot(1)? else {
            return Ok(None);
        };
        let Some(stats_vec) = decode_zone_stats_layout(
            &zones_layout,
            layout.dtype(),
            segment_map,
            preloaded,
            object_id,
            session,
            io,
        )
        .await?
        else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(stats_vec.len());
        let mut local_off = 0_u64;
        for zs in stats_vec {
            if local_off >= row_count {
                break;
            }
            let local_end = (local_off + zone_len).min(row_count);
            out.push(((base_row + local_off)..(base_row + local_end), zs));
            local_off = local_end;
        }
        if local_off == row_count {
            return Ok(Some(out));
        }
        return Ok(None);
    }

    if let Some(chunked) = layout.as_opt::<Chunked>() {
        let mut out = Vec::new();
        let mut cur = base_row;
        for idx in 0..chunked.nchildren() {
            let c_len = chunked.child_row_count(idx);
            if c_len > 0 {
                let Some(child) = layout.slot(idx)? else {
                    return Ok(None);
                };
                if let Some(sub) = Box::pin(collect_field_zone_windows(
                    &child,
                    cur,
                    segment_map,
                    preloaded,
                    object_id,
                    session,
                    io,
                ))
                .await?
                {
                    out.extend(sub);
                }
            }
            cur = cur.saturating_add(c_len);
        }
        return Ok(Some(out));
    }

    Ok(None)
}

async fn decode_zone_stats_layout(
    zones_layout: &LayoutRef,
    col_dtype: &DType,
    segment_map: &[SegmentSpec],
    preloaded: &FxHashMap<u32, BufferHandle>,
    object_id: ObjectId,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<Option<Vec<ZoneStats>>> {
    if let Some(flat) = zones_layout.as_opt::<Flat>() {
        let seg_ids = zones_layout.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
            return Ok(None);
        };
        let raw_id = *seg_id;
        let handle = if let Some(pre) = preloaded.get(&raw_id) {
            pre.clone()
        } else {
            let idx = usize::try_from(raw_id).unwrap_or(usize::MAX);
            let Some(spec) = segment_map.get(idx) else {
                return Ok(None);
            };
            let target = ReadTarget::new(
                object_id,
                ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
            );
            fetch_zone_segment(io, target).await?
        };

        let nzones = usize::try_from(zones_layout.row_count()).unwrap_or(0);
        if nzones == 0 {
            return Ok(Some(Vec::new()));
        }
        let parts = match flat.array_tree() {
            Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
            None => SerializedArray::try_from(handle)?,
        };
        let arr = parts.decode(zones_layout.dtype(), nzones, flat.array_ctx(), session)?;
        let mut exec_ctx = session.create_execution_ctx();
        let st = arr.execute::<StructArray>(&mut exec_ctx)?;
        return extract_zone_stats_from_struct(&st, col_dtype, &mut exec_ctx).map(Some);
    }

    if let Some(chunked) = zones_layout.as_opt::<Chunked>() {
        let mut all = Vec::new();
        for idx in 0..chunked.nchildren() {
            if let Some(child) = zones_layout.slot(idx)? {
                let Some(mut sub) = Box::pin(decode_zone_stats_layout(
                    &child,
                    col_dtype,
                    segment_map,
                    preloaded,
                    object_id,
                    session,
                    io,
                ))
                .await?
                else {
                    return Ok(None);
                };
                all.append(&mut sub);
            }
        }
        return Ok(Some(all));
    }

    Ok(None)
}

async fn fetch_zone_segment(io: &mut IoCx<'_>, target: ReadTarget) -> VortexResult<BufferHandle> {
    let mut b = ReadBatchBuilder::with_capacity(1);
    b.add_fetch(target);
    let batch = io.session_mut().submit_batch(b, Priority::Pioneer);
    let scheduler = Arc::clone(io.scheduler());
    scheduler.flush(io.session_mut(), None);
    std::future::poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(Ok(mut bufs)) => {
            if let Some(h) = bufs.pop() {
                std::task::Poll::Ready(Ok(h))
            } else {
                std::task::Poll::Ready(Err(vortex_error::vortex_err!("empty zone ReadBatch")))
            }
        }
        ReadBatchStep::Ready(Err(err)) => {
            std::task::Poll::Ready(Err(vortex_error::vortex_err!("{err}")))
        }
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            std::task::Poll::Pending
        }
    })
    .await
}

fn canon_opt(
    col: Option<&vortex_array::ArrayRef>,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Option<vortex_array::ArrayRef>> {
    match col {
        Some(c) => c
            .clone()
            .execute::<vortex_array::Canonical>(ctx)
            .map(|can| Some(vortex_array::IntoArray::into_array(can))),
        None => Ok(None),
    }
}

fn extract_zone_stats_from_struct(
    st: &StructArray,
    col_dtype: &DType,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Vec<ZoneStats>> {
    let n = st.len();
    let min_col = canon_opt(
        Stat::Min
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(&f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::Min.name())),
        ctx,
    )?;
    let max_col = canon_opt(
        Stat::Max
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(&f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::Max.name())),
        ctx,
    )?;
    let min_trunc_col = canon_opt(st.unmasked_field_by_name_opt(MIN_IS_TRUNCATED), ctx)?;
    let max_trunc_col = canon_opt(st.unmasked_field_by_name_opt(MAX_IS_TRUNCATED), ctx)?;
    let nc_col = canon_opt(
        Stat::NullCount
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(&f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::NullCount.name())),
        ctx,
    )?;
    let nan_col = canon_opt(
        Stat::NaNCount
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(&f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::NaNCount.name())),
        ctx,
    )?;

    let mut out = Vec::with_capacity(n);
    for z in 0..n {
        let min_trunc = match min_trunc_col.as_ref() {
            Some(c) => c
                .execute_scalar(z, ctx)?
                .as_bool_opt()
                .and_then(|b| b.value())
                .unwrap_or(true),
            None => false,
        };
        let max_trunc = match max_trunc_col.as_ref() {
            Some(c) => c
                .execute_scalar(z, ctx)?
                .as_bool_opt()
                .and_then(|b| b.value())
                .unwrap_or(true),
            None => false,
        };

        let raw_min = match min_col.as_ref() {
            Some(c) => {
                let s = c.execute_scalar(z, ctx)?;
                if s.is_null() || s.dtype().is_struct() {
                    None
                } else {
                    Some(ZoneStats::widen_min_zero(&s))
                }
            }
            None => None,
        };
        let raw_max = match max_col.as_ref() {
            Some(c) => {
                let s = c.execute_scalar(z, ctx)?;
                if s.is_null() || s.dtype().is_struct() {
                    None
                } else {
                    Some(ZoneStats::widen_max_zero(&s))
                }
            }
            None => None,
        };

        let null_count = match nc_col.as_ref() {
            Some(c) => scalar_as_u64(&c.execute_scalar(z, ctx)?),
            None => None,
        };
        let nan_count = if !col_dtype.is_float() {
            Some(0)
        } else {
            match nan_col.as_ref() {
                Some(c) => scalar_as_u64(&c.execute_scalar(z, ctx)?),
                None => None,
            }
        };

        out.push(ZoneStats {
            is_exact: !min_trunc && !max_trunc && raw_min.is_some() && raw_max.is_some(),
            min: raw_min,
            max: raw_max,
            null_count,
            nan_count,
        });
    }
    Ok(out)
}

fn zone_stats_from_aggregate_stats(
    agg_st: &vortex_layout::layouts::file_stats::AggregateStats,
) -> Option<ZoneStats> {
    let min_fn = Stat::Min.aggregate_fn()?;
    let max_fn = Stat::Max.aggregate_fn()?;
    let (min, min_exact) = match agg_st.get(&min_fn) {
        Precision::Exact(s) if !s.is_null() => (Some(ZoneStats::widen_min_zero(&s)), true),
        Precision::Inexact(s) if !s.is_null() => (Some(ZoneStats::widen_min_zero(&s)), false),
        _ => (None, false),
    };
    let (max, max_exact) = match agg_st.get(&max_fn) {
        Precision::Exact(s) if !s.is_null() => (Some(ZoneStats::widen_max_zero(&s)), true),
        Precision::Inexact(s) if !s.is_null() => (Some(ZoneStats::widen_max_zero(&s)), false),
        _ => (None, false),
    };
    let null_count = Stat::NullCount
        .aggregate_fn()
        .and_then(|f| match agg_st.get(&f) {
            Precision::Exact(s) => scalar_as_u64(&s),
            _ => None,
        });
    let nan_count = Stat::NaNCount
        .aggregate_fn()
        .and_then(|f| match agg_st.get(&f) {
            Precision::Exact(s) => scalar_as_u64(&s),
            _ => None,
        });
    Some(ZoneStats {
        min,
        max,
        null_count,
        nan_count,
        is_exact: min_exact && max_exact,
    })
}

fn scalar_as_u64(s: &Scalar) -> Option<u64> {
    let p = s.as_primitive_opt()?;
    match p.pvalue()? {
        PValue::U8(v) => Some(u64::from(v)),
        PValue::U16(v) => Some(u64::from(v)),
        PValue::U32(v) => Some(u64::from(v)),
        PValue::U64(v) => Some(v),
        PValue::I8(v) => u64::try_from(v).ok(),
        PValue::I16(v) => u64::try_from(v).ok(),
        PValue::I32(v) => u64::try_from(v).ok(),
        PValue::I64(v) => u64::try_from(v).ok(),
        _ => None,
    }
}
