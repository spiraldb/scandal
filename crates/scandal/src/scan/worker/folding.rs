//! Execute resident aggregate requests. No mutation of query state until
//! every partial for a contributing zone has been accounted for.

use super::*;
use crate::scan::group_by::build_zone_folded_group_batch;
use crate::scan::planner::fold::{
    AggregateInputs, FieldBatches, GroupRequest, MeasureRequests, SumBounds, ZoneFold,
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
        mask: &ZoneSelection,
    ) -> VortexResult<Option<Columns>> {
        let mut io = IoCx::new(&self.io_scope, &mut self.io_session);
        let mut task = source.eval_aggregates(requests, mask, &mut io);
        let Poll::Ready(result) = task.as_mut().poll(&mut Context::from_waker(Waker::noop()))
        else {
            return Ok(None);
        };
        let columns = result?;
        if columns.len() != requests.len()
            || columns.iter().any(|c| c.len() != mask.selected_count())
        {
            return Ok(None);
        }
        Ok(Some(columns))
    }

    pub(super) fn fold_region(
        &mut self,
        lease: &mut Lease,
        selected: bool,
        source: &dyn EvidenceSource,
        bounds: &ZoneBounds,
        decision: &RegionDecision,
        satisfaction: &[ConjunctSatisfaction],
    ) -> VortexResult<Option<Reduction>> {
        let bp = &self.planner.request.blueprint;
        let data = &lease.plan;
        if !bp.is_reduction() || source.zone_stat_cost() != EvidenceCost::InMemory {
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
        let fold = fold.require_proofs(self.planner.residuals(satisfaction));
        let require_all = !bp.can_reorder_all();
        if let Some(group) = group {
            if !(require_all && (selected || decision.restricted))
                && fold.possible(require_all)
                && let Some(columns) =
                    self.resident_partials(source, &group.requests, fold.selection())?
            {
                return Self::fold_groups(&fold, &group, &columns, require_all);
            }
            return Ok(None);
        }
        let live_count = decision.live.count() as u64;
        let requests = bp.aggregates();
        let demand = &mut lease.lease_evidence.aggregates;
        let mut reduction = None;
        let mut folded_count = 0;
        let measures = MeasureRequests::select(requests, |slot| {
            demand.outstanding(slot)
                && self
                    .partials
                    .as_ref()
                    .is_none_or(|window| window.permits(slot, Some(decision.rows.len())))
                && bp.can_fold_slot(slot)
                && (bp.can_reorder_slot(slot)
                    || (demand.shared() && !(selected || decision.restricted)))
        });
        if fold.possible(false)
            && !measures.requests.is_empty()
            && let Some(columns) =
                self.resident_partials(source, &measures.requests, fold.selection())?
        {
            // No worker-local queue snapshot proves that earlier reads have
            // retired. An opaque measure may only replace the original, whole
            // reduction. Mixing requires independent proof of merge order.
            let whole = measures.requests.len() == requests.len()
                && fold.possible(true)
                && columns
                    .iter()
                    .all(|column| column.iter().all(Option::is_some));
            let mut inputs = AggregateInputs::new(requests.len(), demand, &decision.rows);
            for (slot, column) in measures.slots().zip(columns) {
                let mut reorder = bp.can_reorder_slot(slot);
                if !reorder
                    && !whole
                    // Local nonnegative extrema say nothing about an earlier
                    // negative term still outstanding in a sibling domain.
                    && self.reduction_row_count.is_some_and(|rows| data.row_domain().exact_count() == Some(rows))
                    && column.iter().any(Option::is_some)
                    && let Some(proof) =
                        SumBounds::for_requests(std::slice::from_ref(&requests[slot]))
                {
                    let live = ZoneSelection::new(bounds.len(), decision.live.clone());
                    if let Some(extrema) = self.resident_partials(source, &proof.requests, &live)? {
                        reorder = proof.permits_reordering(&extrema, bounds, &live);
                    }
                }
                if reorder || whole {
                    inputs.offer(slot, &fold, column, reorder);
                }
            }
            if inputs.changed() && (inputs.complete() || !self.planner.has_any_dynamic_conjunct()) {
                self.agg_state.fold_partials(&inputs)?;
                self.publish_reduction()?;
                let residual = inputs.split(&decision.rows, demand);
                folded_count = live_count
                    - crate::kernel::zone_set::ZoneSet::touched(bounds, &residual).count() as u64;
                reduction = Some(Reduction {
                    batch: None,
                    residual,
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
        for (z, (ordinal, complete)) in fold.selection().ordinals().zip(&mut folded).enumerate() {
            if !*complete {
                continue;
            }
            let Some(span) = fold.bounds().range(ordinal) else {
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

    /// Finish planning when the lease selection is known. Field facts refine
    /// the same obligations that survived region evidence and lazy summaries.
    pub(super) fn plan_aggregate_inputs(
        &mut self,
        state: &mut LeaseState,
        residual_filter: bool,
    ) -> VortexResult<bool> {
        let lease = &state.lease;
        let bp = Arc::clone(&self.planner.request.blueprint);
        let requests = bp.aggregates();
        let inherited = &lease.lease_evidence.aggregates;
        if requests.is_empty() || lease.live_rows.is_empty() {
            return Ok(false);
        }
        let fields = if residual_filter {
            None
        } else {
            FieldBatches::bind(&lease.plan, requests, |slot| {
                inherited.outstanding(slot)
                    && self
                        .partials
                        .as_ref()
                        .is_none_or(|window| window.permits(slot, Some(lease.live_rows.len())))
                    && bp.can_fold_slot(slot)
                    && (inherited.shared() || bp.can_reorder_slot(slot))
            })?
            .filter(|f| !f.batches.is_empty())
        };
        if fields.is_none() && inherited.shared() {
            return Ok(false);
        }
        let mut inputs = AggregateInputs::new(requests.len(), inherited, &lease.live_rows);
        if let Some(fields) = fields {
            for slot in fields.counts {
                inputs.count(slot);
            }
            for field in fields.batches {
                if field
                    .slots
                    .iter()
                    .all(|&slot| inputs.remaining[slot].is_empty())
                {
                    continue;
                }
                let Some(fold) =
                    ZoneFold::selected(&field.bounds, lease.plan.row_count(), &lease.live_rows)
                        .filter(|fold| fold.possible(false))
                else {
                    continue;
                };
                let Some(columns) = self.resident_partials(
                    field.source.as_ref(),
                    &field.requests,
                    fold.selection(),
                )?
                else {
                    continue;
                };
                for (slot, column) in field.slots.into_iter().zip(columns) {
                    inputs.offer(slot, &fold, column, bp.can_reorder_slot(slot));
                }
            }
        }
        if !inputs.complete() {
            if self.planner.has_any_dynamic_conjunct() {
                // No partial selection can cross a generation boundary.
                if inherited.shared() {
                    return Ok(false);
                }
                inputs = AggregateInputs::new(requests.len(), inherited, &lease.live_rows);
            }
            // Terminal states are combined after decoding. Regrouping a
            // checked sum can still mask an overflow within a zone.
            for slot in 0..requests.len() {
                if !bp.can_reorder_slot(slot) && !inputs.partials[slot].is_empty() {
                    inputs.partials[slot].clear();
                    inputs.remaining[slot] = lease.live_rows.clone();
                }
            }
            if !inherited.shared()
                || inputs
                    .partials
                    .iter()
                    .zip(requests)
                    .any(|(values, req)| !values.is_empty() && !req.is_row_count())
            {
                state.aggregate_inputs =
                    Some(
                        inputs.plan(requests, &lease.plan, &lease.live_rows, |cols| {
                            residual_filter
                                || ReadGoal::Decode
                                    .needs_stage(&lease.plan, &masks_for_plan(&lease.plan, cols))
                        }),
                    );
            }
            return Ok(false);
        }
        let mut cache_state = state
            .pending_result_cache
            .as_ref()
            .map(|_| ScanAggState::try_new(requests))
            .transpose()?;
        let target = cache_state.as_mut().unwrap_or(&mut self.agg_state);
        target.fold_partials(&inputs)?;
        if let (Some(rc), Some(mut local)) = (state.pending_result_cache.take(), cache_state) {
            if let Ok(partials) = local.export_partials() {
                self.maybe_enqueue_agg_partials_cache(rc, partials, lease.live_rows.len());
            }
            self.agg_state.merge_from(&mut local)?;
        }
        self.publish_reduction()?;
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
        let Some(fields) = FieldBatches::bind(&lease.plan, &group.requests, |_| true)? else {
            return Ok(false);
        };
        let Some(bounds) = fields.common_bounds(group.requests.len()) else {
            return Ok(false);
        };
        let Some(fold) = ZoneFold::selected(bounds, lease.plan.row_count(), &lease.live_rows)
        else {
            return Ok(false);
        };
        let require_all = !bp.can_reorder_all();
        if !fold.possible(require_all) {
            return Ok(false);
        }
        let mut columns = vec![Vec::new(); group.requests.len()];
        for &slot in &fields.counts {
            columns[slot] = fold.counts(&group.requests[slot]);
        }
        for field in &fields.batches {
            let Some(values) =
                self.resident_partials(field.source.as_ref(), &field.requests, fold.selection())?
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
