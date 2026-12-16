//! Vortex zone tables. One source covers one physical column and one row window.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::StructArray;
use vortex_array::dtype::DType;
use vortex_array::expr::{BoundExpression, ExactBoundExpr};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_err};
use vortex_file::SegmentSpec;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::layouts::zoned::zone_map::ZoneMap;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use scandal::compile::evidence::ZoneFacts;
use scandal::compile::{EvidenceEvaluator, ZoneStats};
use scandal::io::ObjectId;
use scandal::plan::{
    AggRequest, DynamicExprUpdates, EvidenceCost, IoContext, MetadataRequest, ResidentAggregates,
    ZoneBounds, ZoneSelection, ZoneSource, ZoneStatRequest,
};

use crate::registry::{VortexLowerCx, VortexSharedState};

use super::extract::{align_stat_dtype, lookup_prebuilt_stat, resolve_zone_stat_column};

mod aggregate;
mod file;
mod sums;
mod table;
#[cfg(test)]
mod tests;

pub use file::VortexFileZoneSource;
use table::TableInput;

/// The table remains in physical ordinals. A partial first zone shifts
/// every local cut. The last physical zone can itself be short.
#[derive(Clone, Debug)]
struct ZoneWindow {
    zone_len: u64,
    full_rows: u64,
    rows: Range<u64>,
    physical: ZoneBounds,
    local: ZoneBounds,
    ordinals: Range<usize>,
}

impl ZoneWindow {
    fn new(zone_len: u64, full_rows: u64, rows: Range<u64>) -> Option<Self> {
        let physical = ZoneBounds::Fixed {
            rows_per_zone: zone_len,
            row_count: full_rows,
        };
        if rows.is_empty() || rows.end > full_rows || !physical.covers(full_rows) {
            return None;
        }
        let local = if rows.start.is_multiple_of(zone_len) {
            ZoneBounds::Fixed {
                rows_per_zone: zone_len,
                row_count: rows.end - rows.start,
            }
        } else {
            physical.window(&rows)
        };
        let ordinals = physical.overlapping(rows.clone());
        Some(Self {
            zone_len,
            full_rows,
            rows,
            physical,
            local,
            ordinals,
        })
    }

    fn aligned(&self) -> bool {
        self.rows.start.is_multiple_of(self.zone_len)
            && (self.rows.end == self.full_rows || self.rows.end.is_multiple_of(self.zone_len))
    }

    fn coverage(&self, zone: usize) -> Option<(usize, u64, u64)> {
        let child = self.local.zone_row_range(zone)?;
        let idx = self.ordinals.start.checked_add(zone)?;
        let parent = self.physical.zone_row_range(idx)?;
        Some((idx, child.end - child.start, parent.end - parent.start))
    }

    /// Only whole zones authorize reading stored aggregate states.
    fn whole_index(&self, zone: usize) -> Option<usize> {
        let (idx, rows, physical) = self.coverage(zone)?;
        (rows == physical).then_some(idx)
    }

    fn project(&self, stats: &[ZoneStats], zone: usize) -> Option<ZoneStats> {
        let (idx, rows, physical) = self.coverage(zone)?;
        Some(stats.get(idx)?.project_to_subrange(rows, physical))
    }

    fn projected_stats(&self, stats: &[ZoneStats]) -> Vec<Option<ZoneStats>> {
        (0..self.local.len())
            .map(|z| self.project(stats, z))
            .collect()
    }
}

/// Column-level [`ZoneSource`] backed by a Vortex `ZonedLayout` stats table.
#[derive(Clone)]
pub struct VortexZoneSource {
    window: ZoneWindow,
    col_dtype: DType,
    aggregate_fns: Arc<[AggregateFnRef]>,
    stats_layout: LayoutRef,
    segment_id: u32,
    segment_map: Arc<[SegmentSpec]>,
    object_id: ObjectId,
    shared_state: Arc<VortexSharedState>,
    session: VortexSession,
}

impl fmt::Debug for VortexZoneSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexZoneSource")
            .field("zone_len", &self.window.zone_len)
            .field("rows", &self.window.rows)
            .field("segment_id", &self.segment_id)
            .finish_non_exhaustive()
    }
}

impl VortexZoneSource {
    /// A field probe and a lowered data child must expose the same partition.
    pub(crate) fn for_layout(layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Option<Self>> {
        let Some(zoned) = layout.as_opt::<Zoned>() else {
            return Ok(None);
        };
        let Some(spec) = zoned.zone_maps().first() else {
            return Ok(None);
        };
        let rows = layout.row_count();
        let window = cx.row_window().unwrap_or(0..rows);
        let Some(window) =
            ZoneWindow::new(u64::try_from(spec.zone_len()).unwrap_or(0), rows, window)
        else {
            return Ok(None);
        };
        // A descriptor-only field probe may produce a fresh layout each time.
        // Don't pin its address in the lowering cache for a ranking hint.
        let Some(stats_layout) = layout.slot(1)? else {
            return Ok(None);
        };
        if stats_layout.as_opt::<Flat>().is_none()
            || usize::try_from(stats_layout.row_count()).ok() != Some(window.physical.len())
        {
            return Ok(None);
        }
        let Some(&id) = stats_layout.segment_ids().first() else {
            return Ok(None);
        };
        Ok(Some(Self {
            window,
            col_dtype: layout.dtype().clone(),
            aggregate_fns: Arc::clone(spec.aggregate_fns()),
            stats_layout,
            segment_id: *id,
            segment_map: Arc::clone(cx.segment_map()),
            object_id: cx.object_id(),
            shared_state: Arc::clone(cx.shared_state()),
            session: cx.session().clone(),
        }))
    }

    pub(super) fn row_count(&self) -> u64 {
        self.window.rows.end - self.window.rows.start
    }

    // A zone table describes the column itself, even when the column is a
    // struct and a child's aggregate has exactly the same state type.
    fn describes(&self, input: &BoundExpression) -> bool {
        input.is_root() && input.dtype() == &self.col_dtype
    }
}

impl VortexZoneSource {
    fn bind_stat(
        &self,
        table: &StructArray,
        projected: &mut Option<Vec<Option<ZoneStats>>>,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
    ) -> VortexResult<Option<ArrayRef>> {
        let aligned = self.window.aligned();
        if aligned
            && let Some((_, _, prebuilt)) = self
                .shared_state
                .decoded_zone_stats()
                .get_full_for_object(self.object_id, self.segment_id)
            && let Some(arr) = lookup_prebuilt_stat(
                &prebuilt,
                agg,
                stat_dtype,
                Some(self.window.ordinals.clone()),
            )?
        {
            return Ok(Some(arr));
        }
        // Dynamic proofs use the same weakened counts as resident proofs.
        let projected = match projected {
            Some(zones) => zones,
            None => {
                let stats = self.zone_stats()?;
                projected.insert(self.window.projected_stats(&stats))
            }
        };
        if let Some(arr) = ZoneStats::bind_stat_array(
            projected,
            &self.window.local,
            &self.col_dtype,
            agg,
            stat_dtype,
        )? {
            return Ok(Some(arr));
        }
        // An arbitrary custom statistic has no subrange projection.
        if aligned
            && let Some((col, _)) = resolve_zone_stat_column(table, &self.aggregate_fns, agg)?
        {
            return align_stat_dtype(col.slice(self.window.ordinals.clone())?, stat_dtype)
                .map(Some);
        }
        Ok(None)
    }
}

impl ZoneSource for VortexZoneSource {
    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        if !self.describes(req.input()?) {
            return None;
        }
        let stats = self
            .shared_state
            .decoded_zone_stats()
            .try_stats_for_object(self.object_id, self.segment_id)?;
        if stats.len() != self.window.physical.len() {
            return None;
        }
        req.zone_ranking_hints(&self.window.local, zones, |z| {
            self.window.project(&stats, z)
        })
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn zone_bounds(&self) -> ZoneBounds {
        self.window.local.clone()
    }

    fn window(&self, rows: Range<u64>) -> Option<Arc<dyn ZoneSource>> {
        if rows.is_empty() || rows.end > self.row_count() {
            return None;
        }
        let base = self.window.rows.start;
        let window = ZoneWindow::new(
            self.window.zone_len,
            self.window.full_rows,
            base + rows.start..base + rows.end,
        )?;
        Some(Arc::new(Self {
            window,
            ..self.clone()
        }))
    }

    fn zone_stat_cost(&self) -> Option<EvidenceCost> {
        self.cost()
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        if !self.describes(input) {
            return Ok(None);
        }
        let Some(table) = self.resident_table() else {
            return Ok(None);
        };
        if self.decode_table(table)?.is_none() {
            return Ok(None);
        }
        let stats = self.zone_stats()?;
        let zones = self.window.projected_stats(&stats);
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
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        Box::pin(async move {
            let request = ZoneStatRequest {
                input,
                agg,
                stat_dtype,
            };
            Ok(self.bind_zone_stats(&[request], io).await?.pop().flatten())
        })
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        let slots: Vec<_> = requests
            .iter()
            .map(|req| {
                self.describes(req.input)
                    .then(|| (req.agg.clone(), req.stat_dtype.clone()))
            })
            .collect();
        if slots.iter().all(Option::is_none) {
            return Box::pin(std::future::ready(Ok(vec![None; slots.len()])));
        }
        if self.window.aligned()
            && let Some((_, _, prebuilt)) = self
                .shared_state
                .decoded_zone_stats()
                .get_full_for_object(self.object_id, self.segment_id)
        {
            let mut resolved = Vec::with_capacity(slots.len());
            let mut all_hit = true;
            for slot in &slots {
                match slot {
                    Some((agg, dtype)) => match lookup_prebuilt_stat(
                        &prebuilt,
                        agg,
                        dtype,
                        Some(self.window.ordinals.clone()),
                    ) {
                        Ok(Some(arr)) => resolved.push(Some(arr)),
                        Ok(None) => {
                            all_hit = false;
                            break;
                        }
                        Err(e) => return Box::pin(std::future::ready(Err(e))),
                    },
                    None => resolved.push(None),
                }
            }
            if all_hit {
                return Box::pin(std::future::ready(Ok(resolved)));
            }
        }
        let staged = self.prepare_table(self.resident_table(), io);
        let source = self.clone();
        Box::pin(async move {
            let input = staged.resolve().await?;
            io.compute(move |_| {
                let Some(table) = source.decode_table(input)? else {
                    return Ok(vec![None; slots.len()]);
                };
                let mut projected = None;
                slots
                    .into_iter()
                    .map(|slot| match slot {
                        Some((agg, dtype)) => {
                            source.bind_stat(&table, &mut projected, &agg, &dtype)
                        }
                        None => Ok(None),
                    })
                    .collect()
            })
            .await
        })
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        if bounds != &self.window.local || DynamicExprUpdates::new(proof).is_some() {
            return None;
        }
        let full = self.shared_state.get_zone_proof_for_object(
            self.object_id,
            self.segment_id,
            &ExactBoundExpr(proof.clone()),
        )?;
        // A proof for all rows of a physical zone holds on every subrange.
        (full.len() == self.window.physical.len()).then(|| full.slice(self.window.ordinals.clone()))
    }

    fn eval_proof_cached<'a>(
        &'a self,
        proof: &'a BoundExpression,
        bounds: &'a ZoneBounds,
        io: &'a mut IoContext<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        if bounds != &self.window.local || DynamicExprUpdates::new(proof).is_some() {
            return None;
        }
        // Floats require Scandal's ±0.0 widening on the general proof path.
        let staged =
            (!self.col_dtype.is_float()).then(|| self.prepare_table(self.resident_table(), io));
        Some(Box::pin(async move {
            let mut zm_mask = None;
            if let Some(staged) = staged {
                let input = staged.resolve().await?;
                let source = self.clone();
                let proof = proof.clone();
                zm_mask = io
                    .compute(move |_| {
                        let Some(st) = source.decode_table(input)? else {
                            return Ok(None);
                        };
                        let Ok(zm) = ZoneMap::try_new(
                            source.col_dtype.clone(),
                            st,
                            Arc::clone(&source.aggregate_fns),
                            source.window.zone_len,
                            source.window.full_rows,
                        ) else {
                            return Ok(None);
                        };
                        zm.prune(&proof, &source.session).map(Some)
                    })
                    .await?;
            }
            if let Some(mask) = zm_mask {
                if mask.len() != self.window.physical.len() {
                    return Ok(None);
                }
                self.shared_state.insert_zone_proof_for_object(
                    self.object_id,
                    self.segment_id,
                    ExactBoundExpr(proof.clone()),
                    mask.clone(),
                );
                return Ok(Some(mask.slice(self.window.ordinals.clone())));
            }
            let mask = EvidenceEvaluator::eval_proof_uncached(proof, self, bounds, io, ctx).await?;
            if mask.len() != bounds.len() {
                return Ok(None);
            }
            if self.window.rows == (0..self.window.full_rows)
                && mask.len() == self.window.physical.len()
            {
                self.shared_state.insert_zone_proof_for_object(
                    self.object_id,
                    self.segment_id,
                    ExactBoundExpr(proof.clone()),
                    mask.clone(),
                );
            }
            Ok(Some(mask))
        }))
    }

    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        let input = self.aggregate_input(requests, live)?;
        let requests = requests.to_vec();
        let live = live.clone();
        Some(Box::new(move |_| {
            self.aggregate_columns(input, &requests, &live)
        }))
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        live: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        let staged = self.prepare_table(self.aggregate_input(requests, live), io);
        let source = self.clone();
        let requests = requests.to_vec();
        let live = live.clone();
        Box::pin(async move {
            let input = staged.resolve().await?;
            io.compute(move |_| source.aggregate_columns(input, &requests, &live))
                .await
        })
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        let batch = self.eval_aggregates(std::slice::from_ref(req), live, io);
        Box::pin(async move {
            batch
                .await?
                .pop()
                .ok_or_else(|| vortex_err!("missing zone aggregate column"))
        })
    }
}
