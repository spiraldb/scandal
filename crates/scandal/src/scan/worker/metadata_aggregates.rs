//! Execute resident aggregate requests. No mutation of request state until
//! every partial for a contributing zone has been accounted for.

use super::*;
use crate::compile::program::PartialMergeStrategy;
use crate::kernel::zone_set::ZoneSet;
use crate::plan::SumBounds;
use crate::scan::group_by::build_zone_group_batch;
use crate::scan::planner::metadata_aggregates::{
    AggregateInputs, FieldBatches, GroupRequest, MeasureRequests, ZoneAggregateCoverage,
};

type Columns = Vec<Vec<Option<Scalar>>>;

pub(super) struct ZoneAggregateResult {
    pub(super) batch: Option<ArrayRef>,
    pub(super) residual_rows: RowSet,
}

impl ScanWorker {
    /// A missing, deferred or incorrectly shaped answer leaves the exact input
    /// selection to the decode path. Never zip a prefix onto unrelated zones.
    fn resident_partials(
        &mut self,
        source: &dyn ZoneSource,
        requests: &[AggRequest],
        mask: &ZoneSelection,
    ) -> VortexResult<Option<Columns>> {
        let mut io = IoCx::new(&self.registration.io_scope, &mut self.io_session);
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

    /// A partial's coverage establishes which rows it answers. Its merge
    /// order independently decides whether those rows can be regrouped at
    /// their position, or combined with residual rows in any order.
    fn merge_permission(
        &mut self,
        slot: usize,
        request: &AggRequest,
        source: &dyn ZoneSource,
        coverage: &ZoneAggregateCoverage<'_>,
        whole_domain: Option<&ZoneSelection>,
    ) -> VortexResult<PartialMergeStrategy> {
        let merge_strategy = self.planner.request.partial_merge_strategy(slot);
        if merge_strategy != PartialMergeStrategy::NeedsProof {
            return Ok(merge_strategy);
        }
        let Some(proof) = SumBounds::for_request(request) else {
            return Ok(PartialMergeStrategy::NeedsProof);
        };
        let selected = whole_domain.unwrap_or_else(|| coverage.eligible_zones());
        let Some(columns) = self.resident_partials(source, &proof.requests, selected)? else {
            return Ok(PartialMergeStrategy::NeedsProof);
        };
        if whole_domain.is_some() && proof.permits_reordering(&columns, coverage.bounds(), selected)
        {
            return Ok(PartialMergeStrategy::Reorderable);
        }
        Ok(
            if proof.permits_concatenation(&columns, coverage.bounds(), selected) {
                PartialMergeStrategy::Ordered
            } else {
                PartialMergeStrategy::NeedsProof
            },
        )
    }

    pub(super) fn try_aggregate_zones(
        &mut self,
        subtree: &mut PendingSubtree,
        source: &dyn ZoneSource,
        bounds: &ZoneBounds,
        decision: &PruningResult,
        data_rows: u64,
    ) -> VortexResult<Option<ZoneAggregateResult>> {
        let program = self.planner.request.program();
        let data = &subtree.plan;
        let selected = subtree.selection.is_some();
        if !program.is_aggregate() || source.zone_stat_cost() != Some(EvidenceCost::InMemory) {
            return Ok(None);
        }
        let program = Arc::clone(program);
        let group = GroupRequest::new(&program);
        if (group.is_none() && !program.is_scalar_aggregate()) || !data.proves_all_rows_visible() {
            return Ok(None);
        }
        let Some(coverage) =
            ZoneAggregateCoverage::selected(bounds, data_rows, &decision.candidate_rows)
        else {
            return Ok(None);
        };
        let coverage =
            coverage.require_proofs(self.planner.residuals(&subtree.satisfaction_by_slot));
        if let Some(group) = group {
            if coverage.possible(false)
                && let Some(columns) =
                    self.resident_partials(source, &group.requests, coverage.eligible_zones())?
            {
                return Self::try_group_zones(&coverage, &group, &columns);
            }
            return Ok(None);
        }
        let live_count = decision.live_zones.count() as u64;
        let report = !subtree.subtree_context.reported_aggregate_zones;
        subtree.subtree_context.reported_aggregate_zones = true;
        let requests = program.aggregates();
        let demand = &mut subtree.subtree_context.residual_aggregate_rows;
        let measures = MeasureRequests::select(requests, |slot| {
            demand.outstanding(slot)
                && self
                    .reduction
                    .window()
                    .is_none_or(|window| window.permits(slot, Some(decision.candidate_rows.len())))
                && program.has_stable_aggregate_input(slot)
                && (self.planner.request.can_reorder_slot(slot)
                    || (demand.needs_whole(slot) && !(selected || decision.restricted)))
        });
        if coverage.possible(false)
            && !measures.requests.is_empty()
            && let Some(columns) =
                self.resident_partials(source, &measures.requests, coverage.eligible_zones())?
        {
            // A local overflow bound cannot justify reordering across
            // siblings. Include every live zone for a whole-domain proof.
            let whole_domain = self
                .reduction_row_count
                .filter(|&rows| data_rows == rows)
                .map(|_| ZoneSelection::new(bounds.len(), decision.live_zones.clone()));
            let mut inputs = AggregateInputs::new(requests.len(), demand, &decision.candidate_rows);
            for (slot, column) in measures.slots().zip(columns) {
                if column.iter().any(Option::is_some) {
                    let permission = self.merge_permission(
                        slot,
                        &requests[slot],
                        source,
                        &coverage,
                        whole_domain.as_ref(),
                    )?;
                    inputs.offer(slot, &coverage, column, permission);
                }
            }
            if inputs.changed() && (inputs.complete() || !self.planner.has_any_dynamic_conjunct()) {
                let position = subtree.subtree_context.position.at_row(
                    subtree
                        .subtree_context
                        .row_placement
                        .require_physical_row_range()?
                        .start,
                );
                self.reduce_ready(&position, None, |state, _| state.merge_partials(&inputs))?;
                let residual_rows = inputs.split(&decision.candidate_rows, demand);
                if report {
                    self.record_zone_reduction(bounds, live_count, &residual_rows);
                }
                return Ok(Some(ZoneAggregateResult {
                    batch: None,
                    residual_rows,
                }));
            }
        }
        if report {
            self.stats.zones_with_residual_rows += live_count;
            self.flush_telemetry();
        }
        Ok(None)
    }

    fn record_zone_reduction(&mut self, bounds: &ZoneBounds, live: u64, residual: &RowSet) {
        let pending = ZoneSet::touched(bounds, residual).count() as u64;
        self.stats.zones_answered_from_metadata += live - pending;
        self.stats.zones_with_residual_rows += pending;
        self.flush_telemetry();
    }

    /// Root and field-level grouping consume the same column order. Only
    /// forward states for zones with a proven constant key.
    fn try_group_zones(
        coverage: &ZoneAggregateCoverage<'_>,
        group: &GroupRequest<'_>,
        columns: &[Vec<Option<Scalar>>],
    ) -> VortexResult<Option<ZoneAggregateResult>> {
        let [min, max, count, measures @ ..] = columns else {
            return Ok(None);
        };
        let mut consumed_zones = coverage.complete(measures);
        let mut groups = Vec::new();
        for (z, (ordinal, complete)) in coverage
            .eligible_zones()
            .ordinals()
            .zip(&mut consumed_zones)
            .enumerate()
        {
            if !*complete {
                continue;
            }
            let Some(span) = coverage.bounds().zone_row_range(ordinal) else {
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
        let residual_rows = coverage.residual_rows(&consumed_zones);
        let aggs = group.aggregates();
        let mut rows = Vec::with_capacity(groups.len());
        for (z, key) in groups {
            let mut state = AccumulatorSet::try_new(aggs)?;
            for (slot, column) in measures.iter().enumerate() {
                let Some(partial) = &column[z] else {
                    return Ok(None);
                };
                state.merge_partial(slot, partial)?;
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
        let batch = build_zone_group_batch(group.key, aggs, &rows)?;
        Ok(Some(ZoneAggregateResult {
            batch: Some(batch),
            residual_rows,
        }))
    }

    /// Finish planning when the morsel selection is known. Field facts refine
    /// the same obligations that survived subtree evidence and lazy summaries.
    pub(super) fn plan_aggregate_inputs(
        &mut self,
        execution: &mut MorselExecution,
        residual_filter: bool,
    ) -> VortexResult<bool> {
        let morsel = &execution.morsel;
        let program = Arc::clone(self.planner.request.program());
        let requests = program.aggregates();
        let inherited = &morsel.subtree_context.residual_aggregate_rows;
        if requests.is_empty() || morsel.live_rows.is_empty() {
            return Ok(false);
        }
        let fields = if residual_filter {
            None
        } else {
            FieldBatches::bind(&morsel.plan, requests, |slot| {
                inherited.outstanding(slot)
                    && self
                        .reduction
                        .window()
                        .is_none_or(|window| window.permits(slot, Some(morsel.live_rows.len())))
                    && program.has_stable_aggregate_input(slot)
                    && (inherited.needs_whole(slot) || self.planner.request.can_reorder_slot(slot))
            })?
            .filter(|f| !f.batches.is_empty())
        };
        if fields.is_none() && inherited.uses_common_selection() {
            return Ok(false);
        }
        let mut inputs = AggregateInputs::new(requests.len(), inherited, &morsel.live_rows);
        if let Some(fields) = fields {
            let physical_rows = morsel
                .plan
                .require_exact_physical_rows("field aggregates")?;
            for &slot in &fields.counts {
                inputs.count(slot);
            }
            for field in &fields.batches {
                if field
                    .slots
                    .iter()
                    .all(|&slot| inputs.remaining[slot].is_empty())
                {
                    continue;
                }
                let Some(coverage) = ZoneAggregateCoverage::selected(
                    &field.bounds,
                    physical_rows,
                    &morsel.live_rows,
                )
                .filter(|coverage| coverage.possible(false)) else {
                    continue;
                };
                let Some(columns) = self.resident_partials(
                    field.source.as_ref(),
                    &field.requests,
                    coverage.eligible_zones(),
                )?
                else {
                    continue;
                };
                for ((&slot, request), column) in
                    field.slots.iter().zip(&field.requests).zip(columns)
                {
                    if column.iter().any(Option::is_some) {
                        let permission = self.merge_permission(
                            slot,
                            request,
                            field.source.as_ref(),
                            &coverage,
                            self.reduction_row_count
                                .filter(|&rows| {
                                    physical_rows == rows && morsel.live_rows.len() == rows
                                })
                                .map(|_| coverage.eligible_zones()),
                        )?;
                        inputs.offer(slot, &coverage, column, permission);
                    }
                }
            }
            // Count each live zone once across measures. Differently cut
            // fields have no common ordinal, but still reduce independently.
            if !morsel.subtree_context.reported_aggregate_zones
                && let Some(bounds) = fields.common_bounds(requests.len())
                && bounds.covers(physical_rows)
                && (inputs.complete() || !self.planner.has_any_dynamic_conjunct())
            {
                let live = ZoneSet::touched(bounds, &morsel.live_rows).count() as u64;
                let residual = inputs.residual_rows(&morsel.live_rows);
                self.record_zone_reduction(bounds, live, &residual);
            }
        }
        if !inputs.complete() {
            if self.planner.has_any_dynamic_conjunct() {
                // No partial selection can cross a generation boundary.
                if inherited.uses_common_selection() {
                    return Ok(false);
                }
                inputs = AggregateInputs::new(requests.len(), inherited, &morsel.live_rows);
            }
            // AggregateInputs accepted each partial under that slot's merge
            // order. Decoding a companion cannot revoke an accepted state.
            if !inherited.uses_common_selection()
                || inputs
                    .partials
                    .iter()
                    .zip(requests)
                    .any(|(values, req)| !values.is_empty() && !req.is_row_count())
            {
                execution.aggregate_inputs =
                    Some(
                        inputs.plan(requests, &morsel.plan, &morsel.live_rows, |cols| {
                            residual_filter
                                || ReadGoal::Decode
                                    .needs_stage(&morsel.plan, &masks_for_plan(&morsel.plan, cols))
                        }),
                    );
            }
            return Ok(false);
        }
        let position = morsel
            .subtree_context
            .position
            .at_row(morsel.delivery_row_range().start);
        let cache = execution
            .pending_result_cache
            .take()
            .map(|meta| (meta, morsel.live_rows.len()));
        self.reduce_ready(&position, cache, |state, _| state.merge_partials(&inputs))?;
        Ok(true)
    }

    pub(super) fn try_group_from_field_zones(
        &mut self,
        execution: &mut MorselExecution,
    ) -> VortexResult<bool> {
        let program = Arc::clone(self.planner.request.program());
        let Some(group) = GroupRequest::new(&program) else {
            return Ok(false);
        };
        let morsel = &execution.morsel;
        let Some(fields) = FieldBatches::bind(&morsel.plan, &group.requests, |_| true)? else {
            return Ok(false);
        };
        let Some(bounds) = fields.common_bounds(group.requests.len()) else {
            return Ok(false);
        };
        let Some(coverage) = ZoneAggregateCoverage::selected(
            bounds,
            morsel
                .plan
                .require_exact_physical_rows("group aggregates")?,
            &morsel.live_rows,
        ) else {
            return Ok(false);
        };
        if !coverage.possible(false) {
            return Ok(false);
        }
        let mut columns = vec![Vec::new(); group.requests.len()];
        for &slot in &fields.counts {
            columns[slot] = coverage.counts(&group.requests[slot]);
        }
        for field in &fields.batches {
            let Some(values) = self.resident_partials(
                field.source.as_ref(),
                &field.requests,
                coverage.eligible_zones(),
            )?
            else {
                return Ok(false);
            };
            for (&slot, column) in field.slots.iter().zip(values) {
                columns[slot] = column;
            }
        }
        let Some(ZoneAggregateResult {
            batch: Some(batch),
            residual_rows,
        }) = Self::try_group_zones(&coverage, &group, &columns)?
        else {
            return Ok(false);
        };
        if residual_rows.is_empty() {
            if let Some(rc) = execution.pending_result_cache.take() {
                self.maybe_enqueue_array_result_cache(rc, &batch);
            }
            self.stage_metadata_batch(Some(morsel.delivery_row_range()), batch)?;
            return Ok(true);
        }
        execution.pending_result_cache = None;
        self.push_ready_batch(batch);
        execution.morsel.live_rows = residual_rows;
        Ok(false)
    }
}
