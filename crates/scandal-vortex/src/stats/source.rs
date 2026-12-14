//! `VortexZoneSource` and `VortexFileZoneSource` [`ZoneSource`] implementations.

use std::fmt;
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnSatisfaction};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ConstantArray, StructArray};
use vortex_array::dtype::{DType, FieldPath};
use vortex_array::expr::{BoundExpression, ExactBoundExpr};
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_err};
use vortex_file::{FileStatistics, SegmentSpec};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::file_stats::AggregateStats;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::zone_map::ZoneMap;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use scandal::compile::evidence::ZoneFacts;
use scandal::compile::{EvidenceEvaluator, ZoneStats};
use scandal::io::{ByteRead, FormatBatch, ObjectId, ReadTarget};
use scandal::plan::{
    AggRequest, DynamicExprUpdates, EvidenceCost, Field, FieldMaskOps, IntegerSum, MetadataRequest,
    NodeIo, ZoneBounds, ZoneSelection, ZoneSource,
};

use crate::registry::VortexSharedState;

use super::extract::{
    align_stat_dtype, build_prebuilt_from_struct, extract_zone_stats_from_struct,
    lookup_prebuilt_stat, resolve_zone_partial, resolve_zone_stat_column,
    zone_stats_from_aggregate_stats,
};
use super::{await_zone_read_batch, decode_flat_stats_handle, stage_zone_read_batch};

mod sums;
#[cfg(test)]
mod tests;

/// Column-level [`ZoneSource`] backed by a Vortex `ZonedLayout` stats table.
pub struct VortexZoneSource {
    zone_len: u64,
    row_count: u64,
    full_row_count: u64,
    col_dtype: DType,
    aggregate_fns: Arc<[AggregateFnRef]>,
    zone_base_idx: Option<usize>,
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
    pub(super) const fn new(
        zone_len: u64,
        row_count: u64,
        full_row_count: u64,
        col_dtype: DType,
        aggregate_fns: Arc<[AggregateFnRef]>,
        zone_base_idx: Option<usize>,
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
            stats_layout,
            segment_map,
            object_id,
            shared_state,
            session,
            cached_stats_table: OnceLock::new(),
            cached_zone_stats: OnceLock::new(),
        }
    }

    // A zone table describes the column itself, even when the column is a
    // struct and a child's aggregate has exactly the same state type.
    fn describes(&self, input: &BoundExpression) -> bool {
        input.is_root() && input.dtype() == &self.col_dtype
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

    fn stage_stats_table_fetch<'s>(&self, io: &mut NodeIo<'s>) -> Option<FormatBatch<'s>> {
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

    fn prepare_stats_table<'s>(
        &self,
        io: &mut NodeIo<'s>,
    ) -> VortexResult<(Option<StructArray>, Option<FormatBatch<'s>>)> {
        match self.try_decode_preloaded_stats()? {
            Some(st) => Ok((Some(st), None)),
            None => Ok((None, self.stage_stats_table_fetch(io))),
        }
    }

    async fn resolve_stats_table(
        &self,
        pre_decoded: Option<StructArray>,
        staged_batch: Option<FormatBatch<'_>>,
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

impl ZoneSource for VortexZoneSource {
    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        let base = self.zone_base_idx?;
        let stats = self.cached_zone_stats.get()?;
        if !self.describes(req.input()?) {
            return None;
        }
        req.zone_ranking_hints(&self.zone_bounds(), zones, |z| {
            stats.get(base.checked_add(z)?)
        })
    }

    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.zone_len,
            row_count: self.row_count,
        }
    }

    fn zone_stat_cost(&self) -> Option<EvidenceCost> {
        if self.cached_stats_table.get().is_some() {
            return Some(EvidenceCost::InMemory);
        }
        let Some(sl) = &self.stats_layout else {
            return Some(EvidenceCost::InMemory);
        };
        let Some(&seg_id) = sl.segment_ids().first() else {
            return Some(EvidenceCost::InMemory);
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
            return Some(EvidenceCost::InMemory);
        }
        let idx = usize::try_from(*seg_id).unwrap_or(usize::MAX);
        Some(match self.segment_map.get(idx) {
            Some(spec) => EvidenceCost::RequiresIo {
                estimated_bytes: usize::try_from(spec.length).unwrap_or(usize::MAX),
            },
            None => EvidenceCost::InMemory,
        })
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        let bounds = self.zone_bounds();
        let nzones = bounds.len();
        let is_col_root = nzones > 0 && self.describes(input);
        let Some(base_z) = self.zone_base_idx.filter(|_| is_col_root) else {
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
        io: &'a mut NodeIo<'_>,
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

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live: &'a ZoneSelection,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        let bounds = self.zone_bounds();
        let n = live.selected_count();
        if n == 0 || live.zone_count() != bounds.len() {
            return Box::pin(async move { Ok(vec![None; n]) });
        }
        let needs_table = self.zone_base_idx.is_some()
            && req
                .input
                .as_ref()
                .is_some_and(|input| self.describes(input));
        let (pre_decoded, staged_batch) = if needs_table {
            match self.prepare_stats_table(io) {
                Ok(pair) => pair,
                Err(e) => return Box::pin(async move { Err(e) }),
            }
        } else {
            (None, None)
        };
        Box::pin(async move {
            if req.is_row_count() {
                return Ok(live
                    .ordinals()
                    .map(|z| {
                        let range = bounds.zone_row_range(z)?;
                        req.try_satisfy_from_zone_stats(None, range.end - range.start, None)
                    })
                    .collect());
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
            if let Some(field_arr) = resolve_zone_partial(&st, &self.aggregate_fns, req) {
                let Some(dtype) = req
                    .partial_dtype()
                    .filter(|dt| field_arr.dtype().eq_ignore_nullability(dt))
                else {
                    return Ok(vec![None; n]);
                };
                let align = field_arr.dtype() != &dtype;
                // Retain decoder state across selected ordinals without requiring
                // a canonical copy of the entire file's statistics column.
                let mut probe = field_arr.repeated_probe();
                let mut out = Vec::with_capacity(n);
                for z in live.ordinals() {
                    let Some(idx) = base_z.checked_add(z).filter(|&i| i < field_arr.len()) else {
                        out.push(None);
                        continue;
                    };
                    let sc = probe.execute_scalar(idx, &mut ctx)?;
                    out.push(if sc.is_null() {
                        None
                    } else if align {
                        sc.cast(&dtype).ok()
                    } else {
                        Some(sc)
                    });
                }
                return Ok(out);
            }

            if req.func.is::<IntegerSum>() {
                return self.integer_sums(&st, req, live, base_z, &mut ctx);
            }

            // A stored legacy sum may satisfy a different SQL partial type.
            let z_stats = self.get_or_extract_zone_stats(&st)?;
            let mut sum_col = if let Some(opts) = req.stored_sum_options() {
                self.aggregate_fns
                    .iter()
                    .find(|stored| stored.as_opt::<Sum>() == Some(&opts))
                    .and_then(|stored| st.unmasked_field_by_name_opt(stored.to_string()))
                    .map(|c| c.repeated_probe())
            } else {
                None
            };

            let mut out = Vec::with_capacity(n);
            for z in live.ordinals() {
                let Some(range) = bounds.zone_row_range(z) else {
                    out.push(None);
                    continue;
                };
                let zone_rows = range.end - range.start;
                let Some(z_idx) = base_z.checked_add(z) else {
                    out.push(None);
                    continue;
                };

                if let Some(s_col) = &mut sum_col
                    && z_idx < s_col.array().len()
                    && z_stats
                        .get(z_idx)
                        .and_then(|zs| zs.null_count)
                        .is_some_and(|n| n < zone_rows)
                    && let Some(partial) =
                        req.partial_from_stored_sum(&s_col.execute_scalar(z_idx, &mut ctx)?, true)
                {
                    out.push(Some(partial));
                    continue;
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

/// File-level [`ZoneSource`] wrapping a Vortex root `Plan` with `Footer::statistics()`.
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
        Self::path_stats(self.file_stats.as_deref()?, &self.dtype, path)
    }

    fn path_stats<'a>(
        file_stats: &'a FileStatistics,
        root: &DType,
        path: &FieldPath,
    ) -> Option<(&'a AggregateStats, &'a DType)> {
        // A non-null child of a nullable struct still has logical nulls.
        // File statistics on its physical values cannot describe that mapping.
        let mut current = root.clone();
        for part in path.parts() {
            if current.is_nullable() {
                return None;
            }
            let Field::Name(name) = part else { return None };
            let fields = current.as_struct_fields_opt()?;
            current = fields.field_by_index(fields.find(name)?)?;
        }
        let (stats, dtype) = file_stats.get_by_path(path)?;
        (dtype == &current).then_some((stats, dtype))
    }

    /// The same sanitized physical column is used for pruning, ranking and
    /// exact aggregate fallback. A non-nullable column needs no stored count.
    pub(crate) fn physical_column_stats(
        stats: &AggregateStats,
        dtype: &DType,
    ) -> Option<ZoneStats> {
        let mut facts = zone_stats_from_aggregate_stats(stats, dtype)?;
        if !dtype.is_nullable() {
            facts.null_count = Some(0);
        }
        Some(facts)
    }

    fn satisfy_from_file_stats(&self, req: &AggRequest) -> Option<Scalar> {
        Self::footer_partial(self.row_count, self.file_stats.as_deref(), &self.dtype, req)
    }

    /// Borrow footer metadata for both lazy summaries and indexed file folds.
    pub(crate) fn footer_partial(
        rows: u64,
        file_stats: Option<&FileStatistics>,
        root: &DType,
        req: &AggRequest,
    ) -> Option<Scalar> {
        if req.is_row_count() {
            return req.try_satisfy_from_zone_stats(None, rows, None);
        }
        let path = req.pure_field_path()?;
        let (agg_stats, col_dtype) = Self::path_stats(file_stats?, root, &path)?;

        if req.input.as_ref()?.dtype() != col_dtype {
            return None;
        }
        let state_dtype = req.partial_dtype()?;

        // 1. Direct `can_satisfy` over recorded `AggregateStat` entries (built-ins + custom `AggregateFnVTable`s!).
        for stat in agg_stats.iter() {
            if stat.aggregate_fn().can_satisfy(&req.func) != AggregateFnSatisfaction::Exact {
                continue;
            }
            let state = match stat.partial() {
                Some(partial) => partial,
                None if req.func.return_dtype(col_dtype).as_ref() == Some(&state_dtype) => {
                    let Precision::Exact(value) = stat.value() else {
                        continue;
                    };
                    value
                }
                None => continue,
            };
            if state.dtype().eq_ignore_nullability(&state_dtype)
                && !(req.func.is::<Sum>() && state.is_null())
            {
                return state.cast(&state_dtype).ok();
            }
        }

        let z_stats = Self::physical_column_stats(agg_stats, col_dtype);

        if let Some(opts) = req.stored_sum_options() {
            let count = z_stats.as_ref().and_then(|zs| zs.null_count);
            let has_values = count.is_some_and(|n| n < rows)
                || (count.is_none()
                    && req.func.is::<IntegerSum>()
                    && rows > 0
                    && Stat::Min.aggregate_fn().is_some_and(|min| {
                        matches!(agg_stats.get(&min), Precision::Exact(s)
                            if !s.is_null() && s.dtype().eq_ignore_nullability(col_dtype))
                    }));
            for stat in agg_stats.iter() {
                // NaN handling cannot distinguish sums of integers.
                if stat
                    .aggregate_fn()
                    .as_opt::<Sum>()
                    .is_some_and(|stored| *stored == opts || req.func.is::<IntegerSum>())
                    && let Precision::Exact(val) = stat.value()
                    && count.is_none_or(|n| n < rows)
                    && let Some(partial) = req.partial_from_stored_sum(val, has_values)
                {
                    return Some(partial);
                }
            }
        }

        req.try_satisfy_from_zone_stats(z_stats.as_ref(), rows, Some(col_dtype))
    }
    /// Synchronously evaluates a file-level aggregate from cached `FileStatistics` (0 I/O).
    #[must_use]
    pub fn eval_aggregate_sync(&self, req: &AggRequest) -> Option<Scalar> {
        self.satisfy_from_file_stats(req)
    }

    /// Synchronously binds a 1-zone file-level stat array from cached `FileStatistics` (0 I/O).
    pub fn bind_zone_stat_sync(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
    ) -> VortexResult<Option<ArrayRef>> {
        if self.row_count == 0 {
            return Ok(None);
        }
        let Some(path) = FieldMaskOps::pure_field_path(input) else {
            return Ok(None);
        };
        let Some((agg_stats, col_dtype)) = self.lookup_path_stats(&path) else {
            return Ok(None);
        };
        if input.dtype() != col_dtype {
            return Ok(None);
        }
        let bounds = self.zone_bounds();
        let zs = Self::physical_column_stats(agg_stats, col_dtype);
        if let Some(arr) = ZoneStats::bind_stat_array(&[zs], &bounds, col_dtype, agg, stat_dtype)? {
            return Ok(Some(arr));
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
}

impl ZoneSource for VortexFileZoneSource {
    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.resident_zone_facts(req.input())
            .ok()??
            .zone_ranking_hints(req, &self.zone_bounds(), zones)
    }

    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        let Some(path) = FieldMaskOps::pure_field_path(input) else {
            return Ok(None);
        };
        if self.row_count == 0
            || path.parts().len() > 1
            || (!path.parts().is_empty() && self.dtype.is_nullable())
        {
            return Ok(None);
        }
        let Some((stats, dtype)) = self.lookup_path_stats(&path) else {
            return Ok(None);
        };
        if input.dtype() != dtype {
            return Ok(None);
        }
        let zones = vec![Self::physical_column_stats(stats, dtype)];
        Ok(Some(Arc::new(ZoneFacts::column(
            self.zone_bounds(),
            input.clone(),
            zones,
        )?)))
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        _io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        let res = self.bind_zone_stat_sync(input, agg, stat_dtype);
        Box::pin(async move { res })
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live_zones: &'a ZoneSelection,
        _io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        Box::pin(async move {
            if live_zones.zone_count() != self.zone_bounds().len() {
                return Ok(vec![None; live_zones.selected_count()]);
            }
            Ok(live_zones
                .ordinals()
                .map(|_| self.satisfy_from_file_stats(req))
                .collect())
        })
    }
}
