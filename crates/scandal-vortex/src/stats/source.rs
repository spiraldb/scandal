//! `VortexZoneSource` and `VortexFileZoneSource` [`EvidenceSource`] implementations.

use std::fmt;
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnSatisfaction};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ConstantArray, StructArray};
use vortex_array::dtype::{DType, FieldPath, Nullability};
use vortex_array::expr::{BoundExpression, ExactBoundExpr};
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_err};
use vortex_file::{FileStatistics, SegmentSpec};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::file_stats::{
    AggregateStats, extract_field_or_variant_path,
};
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::zone_map::ZoneMap;
use vortex_layout::segments::SegmentId;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use scandal::compile::{EvidenceEvaluator, ZoneStats};
use scandal::io::{ByteRead, ObjectId, ReadBatch, ReadTarget};
use scandal::plan::{
    AggRequest, DynamicExprUpdates, EvidenceCost, EvidenceSource, FieldMaskOps, IoCx, ZoneBounds,
    ZoneMask,
};

use crate::registry::VortexSharedState;

use super::extract::{
    align_stat_dtype, build_prebuilt_from_struct, canon_opt, extract_zone_stats_from_struct,
    lookup_prebuilt_stat, resolve_zone_stat_column, zone_stats_from_aggregate_stats,
};
use super::{
    await_zone_read_batch, decode_flat_stats_handle, resolve_layout_field_stats_sans_io,
    stage_zone_read_batch,
};

/// Column-level [`EvidenceSource`] backed by a Vortex `ZonedLayout` stats table.
pub struct VortexZoneSource {
    zone_len: u64,
    row_count: u64,
    full_row_count: u64,
    col_dtype: DType,
    aggregate_fns: Arc<[AggregateFnRef]>,
    zone_base_idx: Option<usize>,
    /// `true` when this source backs a strict sub-window of a single whole-column zone
    /// (`zone_len >= full_row_count && row_count < full_row_count`). Zone 0's `min`/`max`
    /// and extreme (`0` or `full_row_count`) null/NaN counts remain sound outer bounds for
    /// pruning/satisfaction, while column-level `eval_aggregate` must decline.
    is_whole_col_subwindow: bool,
    stats_layout: Option<LayoutRef>,
    segment_map: Arc<[SegmentSpec]>,
    object_id: ObjectId,
    shared_state: Arc<VortexSharedState>,
    session: VortexSession,
    cached_stats_table: OnceLock<Option<StructArray>>,
    cached_zone_stats: OnceLock<Arc<[ZoneStats]>>,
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
    #[expect(clippy::too_many_arguments)]
    pub(crate) const fn new(
        zone_len: u64,
        row_count: u64,
        full_row_count: u64,
        col_dtype: DType,
        aggregate_fns: Arc<[AggregateFnRef]>,
        zone_base_idx: Option<usize>,
        is_whole_col_subwindow: bool,
        stats_layout: Option<LayoutRef>,
        segment_map: Arc<[SegmentSpec]>,
        object_id: ObjectId,
        shared_state: Arc<VortexSharedState>,
        session: VortexSession,
    ) -> Self {
        Self {
            zone_len,
            row_count,
            full_row_count,
            col_dtype,
            aggregate_fns,
            zone_base_idx,
            is_whole_col_subwindow,
            stats_layout,
            segment_map,
            object_id,
            shared_state,
            session,
            cached_stats_table: OnceLock::new(),
            cached_zone_stats: OnceLock::new(),
        }
    }

    fn stats_segment_id(&self) -> Option<u32> {
        let sl = self.stats_layout.as_ref()?;
        let _ = sl.as_opt::<Flat>()?;
        sl.segment_ids().first().map(|id| **id)
    }

    fn full_file_view(&self) -> Self {
        Self {
            zone_len: self.zone_len,
            row_count: self.full_row_count,
            full_row_count: self.full_row_count,
            col_dtype: self.col_dtype.clone(),
            aggregate_fns: Arc::clone(&self.aggregate_fns),
            zone_base_idx: Some(0),
            is_whole_col_subwindow: false,
            stats_layout: self.stats_layout.clone(),
            segment_map: Arc::clone(&self.segment_map),
            object_id: self.object_id,
            shared_state: Arc::clone(&self.shared_state),
            session: self.session.clone(),
            cached_stats_table: OnceLock::new(),
            cached_zone_stats: OnceLock::new(),
        }
    }

    fn cache_decoded_stats_table(&self, raw_id: u32, decoded: &StructArray) -> VortexResult<()> {
        let mut ctx = self.session.create_execution_ctx();
        let prebuilt = Arc::new(build_prebuilt_from_struct(
            decoded,
            &self.col_dtype,
            &self.aggregate_fns,
            self.zone_len,
            self.full_row_count,
            &mut ctx,
        )?);
        self.shared_state
            .decoded_zone_stats()
            .insert_with_prebuilt_for_object(
                self.object_id,
                raw_id,
                decoded.clone(),
                Arc::from([]),
                prebuilt,
            );
        Ok(())
    }

    fn try_decode_preloaded_stats(&self) -> VortexResult<Option<StructArray>> {
        if let Some(cached) = self.cached_stats_table.get() {
            return Ok(cached.clone());
        }
        let Some(sl) = &self.stats_layout else {
            let _ = self.cached_stats_table.set(None);
            return Ok(None);
        };
        let Some(flat) = sl.as_opt::<Flat>() else {
            return Ok(None);
        };
        let Some(&seg_id) = sl.segment_ids().first() else {
            let _ = self.cached_stats_table.set(None);
            return Ok(None);
        };
        let raw_id = *seg_id;
        if let Some((table, z_stats)) = self
            .shared_state
            .decoded_zone_stats()
            .get_for_object(self.object_id, raw_id)
        {
            let _ = self.cached_stats_table.set(Some(table.clone()));
            if !z_stats.is_empty() {
                let _ = self.cached_zone_stats.set(z_stats);
            }
            return Ok(Some(table));
        }
        let Some(handle) = self
            .shared_state
            .get_preloaded_for_object(self.object_id, raw_id)
        else {
            return Ok(None);
        };
        let decoded = decode_flat_stats_handle(sl, flat, handle, &self.session)?;
        self.cache_decoded_stats_table(raw_id, &decoded)?;
        let _ = self.cached_stats_table.set(Some(decoded.clone()));
        Ok(Some(decoded))
    }

    fn stage_stats_table_fetch(&self, io: &mut IoCx<'_>) -> Option<ReadBatch> {
        let seg_id = self.stats_segment_id()?;
        let spec = usize::try_from(seg_id)
            .ok()
            .and_then(|idx| self.segment_map.get(idx))?;
        let target = ReadTarget::new(
            self.object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        );
        Some(stage_zone_read_batch(io, target, true))
    }

    fn prepare_stats_table(
        &self,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Option<StructArray>, Option<ReadBatch>)> {
        match self.try_decode_preloaded_stats()? {
            Some(st) => Ok((Some(st), None)),
            None => Ok((None, self.stage_stats_table_fetch(io))),
        }
    }

    async fn resolve_stats_table(
        &self,
        pre_decoded: Option<StructArray>,
        staged_batch: Option<ReadBatch>,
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
        let Some(sl) = &self.stats_layout else {
            return Ok(None);
        };
        let Some(flat) = sl.as_opt::<Flat>() else {
            return Ok(None);
        };
        let handle = await_zone_read_batch(batch).await?;
        if let Some(&seg_id) = sl.segment_ids().first()
            && let Some((existing, z_stats)) = self
                .shared_state
                .decoded_zone_stats()
                .get_for_object(self.object_id, *seg_id)
        {
            if !z_stats.is_empty() {
                let _ = self.cached_zone_stats.set(z_stats);
            }
            let _ = self.cached_stats_table.set(Some(existing.clone()));
            return Ok(Some(existing));
        }
        let decoded = decode_flat_stats_handle(sl, flat, handle, &self.session)?;
        if let Some(&seg_id) = sl.segment_ids().first() {
            self.cache_decoded_stats_table(*seg_id, &decoded)?;
        }
        let _ = self.cached_stats_table.set(Some(decoded.clone()));
        Ok(Some(decoded))
    }

    fn get_or_extract_zone_stats(&self, st: &StructArray) -> VortexResult<&[ZoneStats]> {
        if let Some(v) = self.cached_zone_stats.get() {
            return Ok(v.as_ref());
        }
        let mut ctx = self.session.create_execution_ctx();
        let extracted: Arc<[ZoneStats]> = Arc::from(extract_zone_stats_from_struct(
            st,
            &self.col_dtype,
            &self.aggregate_fns,
            &mut ctx,
        )?);
        let _ = self.cached_zone_stats.set(extracted);
        self.cached_zone_stats
            .get()
            .map(AsRef::as_ref)
            .ok_or_else(|| vortex_err!("OnceLock cached_zone_stats unset"))
    }
}

impl EvidenceSource for VortexZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        let eff_zone_len = if self.is_whole_col_subwindow {
            self.row_count.max(1)
        } else {
            self.zone_len
        };
        ZoneBounds::Fixed {
            zone_len: eff_zone_len,
            row_count: self.row_count,
        }
    }

    fn evidence_cost(&self) -> EvidenceCost {
        if self.cached_stats_table.get().is_some() {
            return EvidenceCost::InMemory;
        }
        let Some(sl) = &self.stats_layout else {
            return EvidenceCost::InMemory;
        };
        let Some(&seg_id) = sl.segment_ids().first() else {
            return EvidenceCost::InMemory;
        };
        if self
            .shared_state
            .decoded_zone_stats()
            .contains_for_object(self.object_id, *seg_id)
            || self
                .shared_state
                .get_preloaded_for_object(self.object_id, *seg_id)
                .is_some()
        {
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
        if !is_col_root {
            return Box::pin(async { Ok(None) });
        }
        if self.is_whole_col_subwindow {
            let agg = agg.clone();
            let stat_dtype = stat_dtype.clone();
            let (pre_decoded, staged_batch) = match self.prepare_stats_table(io) {
                Ok(pair) => pair,
                Err(e) => return Box::pin(async move { Err(e) }),
            };
            return Box::pin(async move {
                let Some(st) = self.resolve_stats_table(pre_decoded, staged_batch).await? else {
                    return Ok(None);
                };
                let z_stats = self.get_or_extract_zone_stats(&st)?;
                let Some(z0) = z_stats.first() else {
                    return Ok(None);
                };
                let projected = z0.project_to_subrange(self.row_count, self.full_row_count);
                ZoneStats::bind_stat_array(
                    &[Some(projected)],
                    &bounds,
                    &self.col_dtype,
                    &agg,
                    &stat_dtype,
                )
            });
        }
        let Some(base_z) = self.zone_base_idx else {
            return Box::pin(async { Ok(None) });
        };

        if let Some(seg_id) = self.stats_segment_id()
            && let Some((st, _, prebuilt)) = self
                .shared_state
                .decoded_zone_stats()
                .get_full_for_object(self.object_id, seg_id)
            && base_z.saturating_add(nzones) <= st.len()
        {
            match lookup_prebuilt_stat(&prebuilt, agg, stat_dtype, Some(base_z..(base_z + nzones)))
            {
                Ok(Some(arr)) => return Box::pin(async move { Ok(Some(arr)) }),
                Err(e) => return Box::pin(async move { Err(e) }),
                Ok(None) => {}
            }
        }

        let agg = agg.clone();
        let stat_dtype = stat_dtype.clone();
        let (pre_decoded, staged_batch) = match self.prepare_stats_table(io) {
            Ok(pair) => pair,
            Err(e) => return Box::pin(async move { Err(e) }),
        };

        Box::pin(async move {
            let Some(st) = self.resolve_stats_table(pre_decoded, staged_batch).await? else {
                return Ok(None);
            };
            if let Some(seg_id) = self.stats_segment_id()
                && let Some((cached_st, _, prebuilt)) = self
                    .shared_state
                    .decoded_zone_stats()
                    .get_full_for_object(self.object_id, seg_id)
                && base_z.saturating_add(nzones) <= cached_st.len()
                && let Some(arr) = lookup_prebuilt_stat(
                    &prebuilt,
                    &agg,
                    &stat_dtype,
                    Some(base_z..(base_z + nzones)),
                )?
            {
                return Ok(Some(arr));
            }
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

            // Custom / approximate `AggregateFnVTable` fallback: match stored `ZonedLayout` columns directly.
            if let Some((col_arr, _)) = resolve_zone_stat_column(&st, &self.aggregate_fns, &agg)?
                && base_z.saturating_add(nzones) <= col_arr.len()
            {
                let sliced = col_arr.slice(base_z..(base_z + nzones))?;
                return align_stat_dtype(sliced, &stat_dtype).map(Some);
            }
            Ok(None)
        })
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        if DynamicExprUpdates::new(proof).is_some() {
            return None;
        }
        let base_z = if self.is_whole_col_subwindow {
            0
        } else {
            self.zone_base_idx?
        };
        let seg_id = self.stats_segment_id()?;
        let cache_seg = if self.is_whole_col_subwindow {
            seg_id | 0x8000_0000
        } else {
            seg_id
        };
        let nzones = bounds.len();
        let full = self.shared_state.get_zone_proof_for_object(
            self.object_id,
            cache_seg,
            &ExactBoundExpr(proof.clone()),
        )?;
        (base_z.saturating_add(nzones) <= full.len()).then(|| full.slice(base_z..(base_z + nzones)))
    }

    fn eval_proof_cached<'a>(
        &'a self,
        proof: &'a BoundExpression,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        if DynamicExprUpdates::new(proof).is_some() {
            return None;
        }
        let seg_id = self.stats_segment_id()?;
        let nzones = bounds.len();
        if self.is_whole_col_subwindow {
            if nzones != 1 {
                return None;
            }
            let cache_seg = seg_id | 0x8000_0000;
            return Some(Box::pin(async move {
                let key = ExactBoundExpr(proof.clone());
                if let Some(cached) =
                    self.shared_state
                        .get_zone_proof_for_object(self.object_id, cache_seg, &key)
                    && cached.len() == 1
                {
                    return Ok(Some(cached));
                }
                let mask =
                    EvidenceEvaluator::eval_proof_uncached(proof, self, bounds, io, ctx).await?;
                self.shared_state.insert_zone_proof_for_object(
                    self.object_id,
                    cache_seg,
                    key,
                    mask.clone(),
                );
                Ok(Some(mask))
            }));
        }
        let base_z = self.zone_base_idx?;
        Some(Box::pin(async move {
            let key = ExactBoundExpr(proof.clone());
            if let Some(full) =
                self.shared_state
                    .get_zone_proof_for_object(self.object_id, seg_id, &key)
                && base_z.saturating_add(nzones) <= full.len()
            {
                return Ok(Some(full.slice(base_z..(base_z + nzones))));
            }
            // Fast column-rooted proof evaluation via upstream `vortex_layout::layouts::zoned::zone_map::ZoneMap`
            // on non-float columns (avoiding per-zone `ZoneStats` unpacking while preserving Scandal's
            // IEEE-754 `±0.0` float widening on float columns).
            let mut zm_mask = None;
            if !self.col_dtype.is_float() {
                let (pre, staged) = self.prepare_stats_table(io)?;
                if let Some(st) = self.resolve_stats_table(pre, staged).await?
                    && let Ok(zm) = ZoneMap::try_new(
                        self.col_dtype.clone(),
                        st,
                        Arc::clone(&self.aggregate_fns),
                        self.zone_len,
                        self.full_row_count,
                    )
                {
                    zm_mask = Some(zm.prune(proof, &self.session)?);
                }
            }
            let full_mask = match zm_mask {
                Some(mask) => mask,
                None => {
                    let full_view = self.full_file_view();
                    let full_bounds = full_view.zone_bounds();
                    EvidenceEvaluator::eval_proof_uncached(proof, &full_view, &full_bounds, io, ctx)
                        .await?
                }
            };
            self.shared_state.insert_zone_proof_for_object(
                self.object_id,
                seg_id,
                key,
                full_mask.clone(),
            );
            Ok((base_z.saturating_add(nzones) <= full_mask.len())
                .then(|| full_mask.slice(base_z..(base_z + nzones))))
        }))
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
            match self.prepare_stats_table(io) {
                Ok(pair) => pair,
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

            // 1. Direct `can_satisfy == Exact` match against stored `ZonedLayout` `AggregateFnRef`s
            //    (covers built-ins + arbitrary custom `AggregateFnVTable`s!).
            let matched_col = match resolve_zone_stat_column(&st, &self.aggregate_fns, &req.func)? {
                Some((arr, true)) => Some(arr),
                _ => None,
            };

            if let Some(field_arr) = canon_opt(matched_col.as_ref(), &mut ctx)? {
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
                    .and_then(|stored| st.unmasked_field_by_name_opt(stored.to_string()))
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

                if let Some(s_col) = &sum_col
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

    fn lookup_path_stats(&self, path: &FieldPath) -> Option<(&AggregateStats, &DType)> {
        let fs = self.file_stats.as_ref()?;
        fs.get_by_path(path)
    }

    fn satisfy_from_file_stats(&self, req: &AggRequest) -> Option<Scalar> {
        if req.is_row_count() {
            return req.try_satisfy_from_zone_stats(None, self.row_count, None);
        }
        let path = req.pure_field_path()?;
        let (agg_stats, col_dtype) = self.lookup_path_stats(&path)?;
        satisfy_from_aggregate_stats(req, agg_stats, col_dtype, self.row_count)
    }
}

pub(crate) fn satisfy_from_aggregate_stats(
    req: &AggRequest,
    agg_stats: &AggregateStats,
    col_dtype: &DType,
    row_count: u64,
) -> Option<Scalar> {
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

    let z_stats = zone_stats_from_aggregate_stats(agg_stats, col_dtype);

    // 2. Bridge recorded `vortex.sum` + `vortex.null_count` into `SumV2` partial scalar!
    if let Some(sum_v2_opts) = req.func.as_opt::<SumV2>()
        && let Some(zs) = &z_stats
        && let Some(nc) = zs.null_count
    {
        if nc == row_count {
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

    let col_req = AggRequest::root(col_dtype.clone(), req.func.clone());
    col_req.try_satisfy_from_zone_stats(z_stats.as_ref(), row_count, Some(col_dtype))
}

pub(crate) fn bind_single_zone_stat_from_aggregates(
    agg_stats: &AggregateStats,
    col_dtype: &DType,
    bounds: &ZoneBounds,
    agg: &AggregateFnRef,
    stat_dtype: &DType,
    subrange_rows: Option<(u64, u64)>,
) -> VortexResult<Option<ArrayRef>> {
    let zs = zone_stats_from_aggregate_stats(agg_stats, col_dtype).map(|z| match subrange_rows {
        Some((sub_rows, full_rows)) if sub_rows < full_rows => {
            z.project_to_subrange(sub_rows, full_rows)
        }
        _ => z,
    });
    if let Some(arr) = ZoneStats::bind_stat_array(&[zs], bounds, col_dtype, agg, stat_dtype)? {
        return Ok(Some(arr));
    }

    if subrange_rows.is_some_and(|(sub_rows, full_rows)| sub_rows < full_rows) {
        // On a strict sub-window, only outer min/max bounds and extreme null/NaN counts
        // (handled above via `project_to_subrange`) are sound.
        if !matches!(
            Stat::from_aggregate_fn(agg),
            Some(Stat::Min | Stat::Max)
        ) {
            return Ok(None);
        }
    }

    if let Precision::Exact(val) = agg_stats.get(agg)
        && !val.is_null()
    {
        let target_dt = stat_dtype.as_nullable();
        let nullable = val.into_nullable();
        let aligned = if nullable.dtype() == &target_dt {
            nullable
        } else {
            nullable.cast(&target_dt)?
        };
        return Ok(Some(ConstantArray::new(aligned, 1).into_array()));
    }
    Ok(None)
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
        let res = bind_single_zone_stat_from_aggregates(
            agg_stats, col_dtype, &bounds, agg, stat_dtype, None,
        );
        Box::pin(async move { res })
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

/// Segment-backed [`EvidenceSource`] for Vortex `FileStatsLayout` (`vortex.file_stats`).
///
/// Decodes the segment-stored [`vortex_layout::layouts::file_stats::FileStatsTable`] from
/// preloaded tail buffers (0 extra GETs) or sans-IO via [`IoCx`], caches it in
/// [`VortexSharedState`], and resolves both top-level / nested struct field stats AND shredded
/// `VariantGet` stats beneath complete `VariantLayout`s for file-level pruning and 0-I/O
/// whole-file `COUNT`/`MIN`/`MAX`/`SUM` pushdown.
pub struct VortexFileStatsSource {
    layout: LayoutRef,
    stats_segment: SegmentId,
    row_count: u64,
    full_row_count: u64,
    is_full_range: bool,
    segment_map: Arc<[SegmentSpec]>,
    object_id: ObjectId,
    shared_state: Arc<VortexSharedState>,
    session: VortexSession,
}

impl fmt::Debug for VortexFileStatsSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFileStatsSource")
            .field("stats_segment", &self.stats_segment)
            .field("row_count", &self.row_count)
            .field("is_full_range", &self.is_full_range)
            .finish_non_exhaustive()
    }
}

impl VortexFileStatsSource {
    /// Creates a new `VortexFileStatsSource` backed by a `FileStatsLayout` (or any layout tree
    /// containing `FileStatsLayout` nodes beneath `layout`).
    #[expect(clippy::too_many_arguments)]
    #[must_use]
    pub const fn new(
        layout: LayoutRef,
        stats_segment: SegmentId,
        row_count: u64,
        full_row_count: u64,
        is_full_range: bool,
        segment_map: Arc<[SegmentSpec]>,
        object_id: ObjectId,
        shared_state: Arc<VortexSharedState>,
        session: VortexSession,
    ) -> Self {
        Self {
            layout,
            stats_segment,
            row_count,
            full_row_count,
            is_full_range,
            segment_map,
            object_id,
            shared_state,
            session,
        }
    }
}

impl EvidenceSource for VortexFileStatsSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        if DynamicExprUpdates::new(proof).is_some() || bounds.len() != 1 {
            return None;
        }
        let cache_rows = if self.is_full_range { self.row_count } else { 0 };
        self.shared_state.get_file_stats_proof(
            self.object_id,
            *self.stats_segment,
            self.is_full_range,
            cache_rows,
            &ExactBoundExpr(proof.clone()),
        )
    }

    fn eval_proof_cached<'a>(
        &'a self,
        proof: &'a BoundExpression,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        if DynamicExprUpdates::new(proof).is_some() || bounds.len() != 1 {
            return None;
        }
        Some(Box::pin(async move {
            let key = ExactBoundExpr(proof.clone());
            let cache_rows = if self.is_full_range { self.row_count } else { 0 };
            if let Some(cached) = self.shared_state.get_file_stats_proof(
                self.object_id,
                *self.stats_segment,
                self.is_full_range,
                cache_rows,
                &key,
            ) {
                return Ok(Some(cached));
            }
            let mask = EvidenceEvaluator::eval_proof_uncached(proof, self, bounds, io, ctx).await?;
            self.shared_state.insert_file_stats_proof(
                self.object_id,
                *self.stats_segment,
                self.is_full_range,
                cache_rows,
                key,
                mask.clone(),
            );
            Ok(Some(mask))
        }))
    }

    fn evidence_cost(&self) -> EvidenceCost {
        let raw_id = *self.stats_segment;
        if self
            .shared_state
            .get_decoded_file_stats_for_object(self.object_id, raw_id)
            .is_some()
            || self
                .shared_state
                .get_preloaded_for_object(self.object_id, raw_id)
                .is_some()
        {
            return EvidenceCost::InMemory;
        }
        let idx = usize::try_from(raw_id).unwrap_or(usize::MAX);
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
        if self.row_count == 0 {
            return Box::pin(async { Ok(None) });
        }
        let Some((path, via_variant_get)) = extract_field_or_variant_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        let input_dtype = input.dtype().clone();
        let agg = agg.clone();
        let stat_dtype = stat_dtype.clone();
        let bounds = self.zone_bounds();
        let subrange = (!self.is_full_range).then_some((self.row_count, self.full_row_count));
        let scheduler = Arc::clone(io.scheduler());
        Box::pin(async move {
            let scope = scheduler.scope();
            let mut owned_sess = scheduler.session(&scope);
            let mut sub_io = IoCx::new(&scheduler, &mut owned_sess, Some(&scope));
            let Some((agg_stats, field_dtype)) = resolve_layout_field_stats_sans_io(
                &self.layout,
                &path,
                &self.segment_map,
                None,
                Some(&self.shared_state),
                self.object_id,
                &self.session,
                &mut sub_io,
            )
            .await?
            else {
                return Ok(None);
            };
            if via_variant_get
                && input_dtype.with_nullability(Nullability::Nullable)
                    != field_dtype.with_nullability(Nullability::Nullable)
            {
                return Ok(None);
            }
            bind_single_zone_stat_from_aggregates(
                &agg_stats,
                &field_dtype,
                &bounds,
                &agg,
                &stat_dtype,
                subrange,
            )
        })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let live = live_zones.live.clone();
        let n = self.zone_bounds().len();
        if req.is_row_count() {
            let single = req.try_satisfy_from_zone_stats(None, self.row_count, None);
            return Box::pin(async move {
                Ok((0..n)
                    .map(|idx| {
                        live.get(idx)
                            .copied()
                            .unwrap_or(false)
                            .then(|| single.clone())
                            .flatten()
                    })
                    .collect())
            });
        }
        if !self.is_full_range || self.row_count == 0 {
            return Box::pin(async move { Ok(vec![None; n]) });
        }
        let Some(input_expr) = req.input.as_ref() else {
            return Box::pin(async move { Ok(vec![None; n]) });
        };
        let Some((path, via_variant_get)) = extract_field_or_variant_path(input_expr) else {
            return Box::pin(async move { Ok(vec![None; n]) });
        };
        let input_dtype = input_expr.dtype().clone();
        let req = req.clone();
        let scheduler = Arc::clone(io.scheduler());
        Box::pin(async move {
            let scope = scheduler.scope();
            let mut owned_sess = scheduler.session(&scope);
            let mut sub_io = IoCx::new(&scheduler, &mut owned_sess, Some(&scope));
            let Some((agg_stats, field_dtype)) = resolve_layout_field_stats_sans_io(
                &self.layout,
                &path,
                &self.segment_map,
                None,
                Some(&self.shared_state),
                self.object_id,
                &self.session,
                &mut sub_io,
            )
            .await?
            else {
                return Ok(vec![None; n]);
            };
            if via_variant_get
                && input_dtype.with_nullability(Nullability::Nullable)
                    != field_dtype.with_nullability(Nullability::Nullable)
            {
                return Ok(vec![None; n]);
            }
            let single =
                satisfy_from_aggregate_stats(&req, &agg_stats, &field_dtype, self.row_count);
            Ok((0..n)
                .map(|idx| {
                    live.get(idx)
                        .copied()
                        .unwrap_or(false)
                        .then(|| single.clone())
                        .flatten()
                })
                .collect())
        })
    }
}
