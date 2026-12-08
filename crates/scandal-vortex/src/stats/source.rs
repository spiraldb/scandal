//! `VortexZoneSource` and `VortexFileZoneSource` [`EvidenceSource`] implementations.

use std::fmt;
use std::future::poll_fn;
use std::sync::{Arc, OnceLock};
use std::task::Poll;

use futures::future::BoxFuture;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnSatisfaction};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ConstantArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldPath};
use vortex_array::expr::{BoundExpression, ExactBoundExpr};
use vortex_array::scalar::Scalar;
use vortex_array::serde::SerializedArray;
use vortex_array::stats::Precision;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_err};
use vortex_file::{FileStatistics, SegmentSpec};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::file_stats::AggregateStats;
use vortex_layout::layouts::flat::{Flat, FlatLayout};
use vortex_layout::segments::SegmentSource;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use scandal::compile::{EvidenceEvaluator, ZoneStats};
use scandal::io::{
    ByteRead, ObjectId, Priority, ReadBatch, ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::plan::{
    AggRequest, DynamicExprUpdates, EvidenceCost, EvidenceSource, FieldMaskOps, IoCx, ZoneBounds,
    ZoneMask,
};

use crate::registry::VortexSharedState;

use super::extract::{
    build_prebuilt_from_struct, canon_opt, extract_zone_stats_from_struct, lookup_prebuilt_stat,
    zone_stats_from_aggregate_stats,
};

/// Column-level [`EvidenceSource`] backed by a Vortex `ZonedLayout` stats table.
pub struct VortexZoneSource {
    zone_len: u64,
    row_count: u64,
    full_row_count: u64,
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
    pub(super) const fn new(
        zone_len: u64,
        row_count: u64,
        full_row_count: u64,
        col_dtype: DType,
        aggregate_fns: Arc<[AggregateFnRef]>,
        zone_base_idx: Option<usize>,
        stats_layout: Option<LayoutRef>,
        segments: Arc<dyn SegmentSource>,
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
            stats_layout,
            segments,
            segment_map,
            object_id,
            shared_state,
            session,
            cached_stats_table: OnceLock::new(),
            cached_zone_stats: OnceLock::new(),
        }
    }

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
            stats_layout: self.stats_layout.clone(),
            segments: Arc::clone(&self.segments),
            segment_map: Arc::clone(&self.segment_map),
            object_id: self.object_id,
            shared_state: Arc::clone(&self.shared_state),
            session: self.session.clone(),
            cached_stats_table: OnceLock::new(),
            cached_zone_stats: OnceLock::new(),
        }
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
        let seg_ids = sl.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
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
        let mut ctx = self.session.create_execution_ctx();
        let prebuilt = Arc::new(build_prebuilt_from_struct(
            &decoded,
            &self.col_dtype,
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
        let _ = self.cached_stats_table.set(Some(decoded.clone()));
        Ok(Some(decoded))
    }

    fn stage_stats_table_fetch(&self, io: &mut IoCx<'_>) -> Option<ReadBatch> {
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
        b.add_fetch_retained(target, true);
        let batch = b.submit_into(io.session_mut(), Priority::Pioneer);
        io.flush();
        Some(batch)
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
        let handle = poll_fn(|cx| {
            loop {
                match batch.poll() {
                    ReadBatchStep::Ready(Ok(mut bufs)) => {
                        if let Some(h) = bufs.pop() {
                            return Poll::Ready(Ok(h));
                        }
                        return Poll::Ready(Err(vortex_err!("empty zone ReadBatch")));
                    }
                    ReadBatchStep::Ready(Err(err)) => {
                        return Poll::Ready(Err(vortex_err!("{err}")));
                    }
                    ReadBatchStep::Blocked(waiter) => {
                        if waiter.register(cx.waker().clone()) {
                            continue;
                        }
                        return Poll::Pending;
                    }
                }
            }
        })
        .await?;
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
            let mut ctx = self.session.create_execution_ctx();
            let prebuilt = Arc::new(build_prebuilt_from_struct(
                &decoded,
                &self.col_dtype,
                &mut ctx,
            )?);
            self.shared_state
                .decoded_zone_stats()
                .insert_with_prebuilt_for_object(
                    self.object_id,
                    *seg_id,
                    decoded.clone(),
                    Arc::from([]),
                    prebuilt,
                );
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
            &mut ctx,
        )?);
        let _ = self.cached_zone_stats.set(extracted);
        self.cached_zone_stats
            .get()
            .map(AsRef::as_ref)
            .ok_or_else(|| vortex_err!("OnceLock cached_zone_stats unset"))
    }
}

fn decode_flat_stats_handle(
    sl: &LayoutRef,
    flat: &FlatLayout,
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
            if let Some(sl) = &self.stats_layout
                && let Some(&seg_id) = sl.segment_ids().first()
                && let Some((st, _, prebuilt)) = self
                    .shared_state
                    .decoded_zone_stats()
                    .get_full_for_object(self.object_id, *seg_id)
                && base_z.saturating_add(nzones) <= st.len()
                && let Some(arr) = lookup_prebuilt_stat(
                    &prebuilt,
                    &agg,
                    &stat_dtype,
                    Some(base_z..(base_z + nzones)),
                )?
            {
                return Ok(Some(arr));
            }

            let Some(st) = self.resolve_stats_table(pre_decoded, staged_batch).await? else {
                return Ok(None);
            };
            if let Some(sl) = &self.stats_layout
                && let Some(&seg_id) = sl.segment_ids().first()
                && let Some((cached_st, _, prebuilt)) = self
                    .shared_state
                    .decoded_zone_stats()
                    .get_full_for_object(self.object_id, *seg_id)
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

            // Custom `AggregateFnVTable` fallback: match stored `ZonedLayout` columns directly.
            let matched_col = self
                .aggregate_fns
                .iter()
                .find(|stored| stored.can_satisfy(&agg) == AggregateFnSatisfaction::Exact)
                .and_then(|stored| st.unmasked_field_by_name_opt(stored.to_string()))
                .or_else(|| {
                    self.aggregate_fns
                        .is_empty()
                        .then(|| st.unmasked_field_by_name_opt(agg.to_string()))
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

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        if DynamicExprUpdates::new(proof).is_some() {
            return None;
        }
        let base_z = self.zone_base_idx?;
        let seg_id = self.stats_segment_id()?;
        let nzones = bounds.len();
        let full = self.shared_state.get_zone_proof_for_object(
            self.object_id,
            seg_id,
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
        let base_z = self.zone_base_idx?;
        let seg_id = self.stats_segment_id()?;
        let nzones = bounds.len();
        Some(Box::pin(async move {
            let key = ExactBoundExpr(proof.clone());
            if let Some(full) =
                self.shared_state
                    .get_zone_proof_for_object(self.object_id, seg_id, &key)
                && base_z.saturating_add(nzones) <= full.len()
            {
                return Ok(Some(full.slice(base_z..(base_z + nzones))));
            }
            let full_view = self.full_file_view();
            let full_bounds = full_view.zone_bounds();
            let full_mask =
                EvidenceEvaluator::eval_proof_uncached(proof, &full_view, &full_bounds, io, ctx)
                    .await?;
            self.shared_state.insert_zone_proof_for_object(
                self.object_id,
                seg_id,
                key,
                full_mask.clone(),
            );
            if base_z.saturating_add(nzones) <= full_mask.len() {
                Ok(Some(full_mask.slice(base_z..(base_z + nzones))))
            } else {
                Ok(None)
            }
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
                .and_then(|stored| st.unmasked_field_by_name_opt(stored.to_string()))
                .or_else(|| {
                    self.aggregate_fns
                        .is_empty()
                        .then(|| st.unmasked_field_by_name_opt(req.func.to_string()))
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
        let zs = zone_stats_from_aggregate_stats(agg_stats, col_dtype);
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
