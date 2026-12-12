//! Execute resident aggregate requests. No mutation of query state until
//! every partial for a contributing zone has been accounted for.

use super::*;
use crate::scan::group_by::build_zone_folded_group_batch;
use crate::scan::planner::fold::{
    AggregateInputs, FieldBatches, GroupRequest, SumBounds, ZoneFold,
};

type Columns = Vec<Vec<Option<Scalar>>>;

pub(super) struct Reduction {
    pub(super) batch: Option<ArrayRef>,
    pub(super) residual: RowSet,
}

impl Worker {
    /// A missing, deferred or incorrectly shaped answer leaves the exact input
    /// selection to the decode path. Never zip a prefix onto unrelated zones.
    fn resident_partials(
        &mut self,
        source: &dyn EvidenceSource,
        requests: &[AggRequest],
        mask: &ZoneMask,
    ) -> VortexResult<Option<Columns>> {
        let mut io = IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
        let mut task = source.eval_aggregates(requests, mask, &mut io);
        let Poll::Ready(result) = task.as_mut().poll(&mut Context::from_waker(Waker::noop()))
        else {
            return Ok(None);
        };
        let columns = result?;
        if columns.len() != requests.len() || columns.iter().any(|c| c.len() != mask.live.len()) {
            return Ok(None);
        }
        Ok(Some(columns))
    }

    pub(super) fn fold_region(
        &mut self,
        data: &Plan,
        source: &dyn EvidenceSource,
        bounds: &ZoneBounds,
        decision: &RegionDecision,
        satisfaction: &[ConjunctSatisfaction],
    ) -> VortexResult<Option<Reduction>> {
        let bp = &self.planner.request.blueprint;
        if !bp.is_reduction()
            || (decision.restricted && !bp.reorder_partials)
            || source.zone_stat_cost() != EvidenceCost::InMemory
        {
            return Ok(None);
        }
        let bp = Arc::clone(bp);
        let group = GroupRequest::new(&bp);
        if (group.is_none() && !bp.is_aggregate()) || !data.preserves_physical_rows() {
            return Ok(None);
        }
        let Some(fold) = ZoneFold::selected(bounds, data.row_count(), &decision.rows) else {
            return Ok(None);
        };
        let fold = fold.require_proofs(self.planner.residuals(satisfaction), &decision.satisfied);
        let require_all = !bp.reorder_partials;
        if let Some(group) = group {
            if fold.possible(require_all)
                && let Some(columns) =
                    self.resident_partials(source, &group.requests, fold.mask())?
            {
                return Self::fold_groups(&fold, &group, &columns, require_all);
            }
            return Ok(None);
        }
        let live_count = decision.live.iter().filter(|&&v| v).count() as u64;
        let mut folded_count = 0;
        let mut reduction = None;
        if fold.possible(false)
            && let Some(columns) = self.resident_partials(source, bp.aggregates(), fold.mask())?
        {
            let completed = fold.complete(&columns);
            if require_all && (!fold.possible(true) || completed != *fold.mask()) {
                // A checked sum is reorderable only with a proof about all
                // surviving zones, including the ones left to decode.
                let mut proven = false;
                if completed.live.contains(&true)
                    && let Some(proof) = SumBounds::for_requests(bp.aggregates())
                {
                    let live = ZoneMask {
                        live: decision.live.clone(),
                    };
                    if let Some(extrema) = self.resident_partials(source, &proof.requests, &live)? {
                        proven = proof.permits_reordering(&extrema, bounds, &live);
                    }
                }
                if !proven {
                    self.stats.zones_scanned_fallback += live_count;
                    self.flush_telemetry();
                    return Ok(None);
                }
            }
            for (z, &complete) in completed.live.iter().enumerate() {
                if complete {
                    folded_count += 1;
                    for (slot, column) in columns.iter().enumerate() {
                        if let Some(partial) = &column[z] {
                            self.agg_state.fold_partial(slot, partial)?;
                        }
                    }
                }
            }
            if folded_count != 0 {
                reduction = Some(Reduction {
                    batch: None,
                    residual: fold.residual(&completed),
                });
            }
        }
        self.stats.zones_folded_zero_io += folded_count;
        self.stats.zones_scanned_fallback += live_count - folded_count;
        self.flush_telemetry();
        Ok(reduction)
    }

    /// Root and field-level grouping consume the same column order. Only
    /// forward states for zones with a proven constant key.
    fn fold_groups(
        fold: &ZoneFold<'_>,
        group: &GroupRequest<'_>,
        columns: &[Vec<Option<Scalar>>],
        require_all: bool,
    ) -> VortexResult<Option<Reduction>> {
        let [min, max, count, measures @ ..] = columns else {
            return Ok(None);
        };
        let mut folded = fold.complete(measures);
        let mut groups = Vec::new();
        for (z, complete) in folded.live.iter_mut().enumerate() {
            if !*complete {
                continue;
            }
            let Some(span) = fold.bounds().range(z) else {
                return Ok(None);
            };
            let Some(key) = group.constant_key(
                span.end - span.start,
                min[z].as_ref(),
                max[z].as_ref(),
                count[z].as_ref(),
            ) else {
                *complete = false;
                continue;
            };
            groups.push((z, key));
        }
        if groups.is_empty() {
            return Ok(None);
        }
        let residual = fold.residual(&folded);
        if require_all && !residual.is_empty() {
            return Ok(None);
        }
        let aggs = group.aggregates();
        let mut rows = Vec::with_capacity(groups.len());
        for (z, key) in groups {
            let mut state = ScanAggState::try_new(aggs)?;
            for (slot, column) in measures.iter().enumerate() {
                let Some(partial) = &column[z] else {
                    return Ok(None);
                };
                state.fold_partial(slot, partial)?;
            }
            let Some(partials) = state
                .export_partials()?
                .into_iter()
                .collect::<Option<Vec<_>>>()
            else {
                return Ok(None);
            };
            rows.push((key, partials));
        }
        let batch = build_zone_folded_group_batch(group.key, aggs, &rows)?;
        Ok(Some(Reduction {
            batch: Some(batch),
            residual,
        }))
    }

    /// Stage independently covered measures. A generation change can alter
    /// the selection while reads are in flight, so only static selections
    /// may carry partials across the decode boundary.
    pub(super) fn try_fold_struct_indexed_aggregates(
        &mut self,
        state: &mut LeaseState,
    ) -> VortexResult<bool> {
        let lease = &state.lease;
        let bp = Arc::clone(&self.planner.request.blueprint);
        let requests = bp.aggregates();
        if requests.is_empty() || lease.live_rows.is_empty() {
            return Ok(false);
        }
        let Some(fields) = FieldBatches::bind(&lease.plan, requests)? else {
            return Ok(false);
        };
        if fields.batches.is_empty() {
            return Ok(false);
        }
        let mut inputs = AggregateInputs::new(requests.len());
        for slot in fields.counts {
            inputs.count(slot, lease.live_rows.len());
        }
        for field in fields.batches {
            let Some(fold) =
                ZoneFold::selected(&field.bounds, lease.plan.row_count(), &lease.live_rows)
            else {
                continue;
            };
            if !fold.possible(true) {
                continue;
            }
            let Some(columns) =
                self.resident_partials(field.source.as_ref(), &field.requests, fold.mask())?
            else {
                continue;
            };
            for (slot, column) in field.slots.into_iter().zip(columns) {
                inputs.offer(slot, &fold, column);
            }
        }
        if !inputs.complete() {
            if !self.planner.has_any_dynamic_conjunct() {
                state.aggregate_inputs = inputs.residual(requests, lease.plan.dtype());
            }
            return Ok(false);
        }
        let mut cache_state = state
            .pending_result_cache
            .as_ref()
            .map(|_| ScanAggState::try_new(requests))
            .transpose()?;
        let target = cache_state.as_mut().unwrap_or(&mut self.agg_state);
        for idx in 0..requests.len() {
            for partial in inputs.values(idx) {
                target.fold_partial(idx, partial)?;
            }
        }
        if let (Some(rc), Some(mut local)) = (state.pending_result_cache.take(), cache_state) {
            if let Ok(partials) = local.export_partials() {
                self.maybe_enqueue_agg_partials_cache(rc, partials, lease.live_rows.len());
            }
            self.agg_state.merge_from(&mut local)?;
        }
        Ok(true)
    }

    pub(super) fn try_fold_struct_indexed_group_by(
        &mut self,
        state: &mut LeaseState,
    ) -> VortexResult<bool> {
        let bp = Arc::clone(&self.planner.request.blueprint);
        let Some(group) = GroupRequest::new(&bp) else {
            return Ok(false);
        };
        let lease = &state.lease;
        let Some(fields) = FieldBatches::bind(&lease.plan, &group.requests)? else {
            return Ok(false);
        };
        let Some(bounds) = fields.common_bounds(group.requests.len()) else {
            return Ok(false);
        };
        let Some(fold) = ZoneFold::selected(bounds, lease.plan.row_count(), &lease.live_rows)
        else {
            return Ok(false);
        };
        let require_all = !bp.reorder_partials;
        if !fold.possible(require_all) {
            return Ok(false);
        }
        let mut columns = vec![Vec::new(); group.requests.len()];
        for &slot in &fields.counts {
            columns[slot] = fold.counts(&group.requests[slot]);
        }
        for field in &fields.batches {
            let Some(values) =
                self.resident_partials(field.source.as_ref(), &field.requests, fold.mask())?
            else {
                return Ok(false);
            };
            for (&slot, column) in field.slots.iter().zip(values) {
                columns[slot] = column;
            }
        }
        let Some(Reduction {
            batch: Some(batch),
            residual,
        }) = Self::fold_groups(&fold, &group, &columns, require_all)?
        else {
            return Ok(false);
        };
        if residual.is_empty() {
            if let Some(rc) = state.pending_result_cache.take() {
                self.maybe_enqueue_array_result_cache(rc, &batch);
            }
            self.stage_folded_batch(lease.row_range.clone(), state.span_guard.take(), batch)?;
            return Ok(true);
        }
        state.pending_result_cache = None;
        self.push_ready_batch(batch);
        state.lease.live_rows = residual;
        Ok(false)
    }
}
