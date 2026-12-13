//! Execute resident aggregate requests. No mutation of query state until
//! every partial for a contributing zone has been accounted for.

use super::*;
use crate::compile::program::MergeLaw;
use crate::plan::SumBounds;
use crate::scan::group_by::build_zone_folded_group_batch;
use crate::scan::planner::fold::{
    AggregateInputs, FieldBatches, GroupRequest, MeasureRequests, ZoneFold,
};

type Columns = Vec<Vec<Option<Scalar>>>;

pub(super) struct Reduction {
    pub(super) batch: Option<ArrayRef>,
    pub(super) residual: RowSet,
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
    /// law independently decides whether those rows can be regrouped at
    /// their position, or combined with residual rows in any order.
    fn merge_permission(
        &mut self,
        slot: usize,
        request: &AggRequest,
        source: &dyn ZoneSource,
        fold: &ZoneFold<'_>,
        whole_domain: Option<&ZoneSelection>,
    ) -> VortexResult<MergeLaw> {
        let law = self.planner.request.merge_law(slot);
        if law != MergeLaw::NeedsProof {
            return Ok(law);
        }
        let Some(proof) = SumBounds::for_request(request) else {
            return Ok(MergeLaw::NeedsProof);
        };
        let selected = whole_domain.unwrap_or_else(|| fold.selection());
        let Some(columns) = self.resident_partials(source, &proof.requests, selected)? else {
            return Ok(MergeLaw::NeedsProof);
        };
        if whole_domain.is_some() && proof.permits_reordering(&columns, fold.bounds(), selected) {
            return Ok(MergeLaw::Reorderable);
        }
        Ok(
            if proof.permits_concatenation(&columns, fold.bounds(), selected) {
                MergeLaw::Ordered
            } else {
                MergeLaw::NeedsProof
            },
        )
    }

    pub(super) fn fold_region(
        &mut self,
        subtree: &mut PendingSubtree,
        source: &dyn ZoneSource,
        bounds: &ZoneBounds,
        decision: &PruningResult,
    ) -> VortexResult<Option<Reduction>> {
        let program = self.planner.request.program();
        let data = &subtree.plan;
        let selected = subtree.selection.is_some();
        if !program.is_reduction() || source.zone_stat_cost() != Some(EvidenceCost::InMemory) {
            return Ok(None);
        }
        let program = Arc::clone(program);
        let group = GroupRequest::new(&program);
        if (group.is_none() && !program.is_aggregate()) || !data.preserves_physical_rows() {
            return Ok(None);
        }
        let Some(fold) = ZoneFold::selected(
            bounds,
            data.estimated_physical_rows(),
            &decision.candidate_rows,
        ) else {
            return Ok(None);
        };
        let fold = fold.require_proofs(self.planner.residuals(&subtree.satisfaction_by_slot));
        let require_all = !self.planner.request.can_reorder_all();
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
        let live_count = decision.live_zones.count() as u64;
        let requests = program.aggregates();
        let demand = &mut subtree.subtree_context.aggregates;
        let mut reduction = None;
        let mut folded_count = 0;
        let measures = MeasureRequests::select(requests, |slot| {
            demand.outstanding(slot)
                && self
                    .reduction
                    .window()
                    .is_none_or(|window| window.permits(slot, Some(decision.candidate_rows.len())))
                && program.can_fold_slot(slot)
                && (self.planner.request.can_reorder_slot(slot)
                    || (demand.needs_whole(slot) && !(selected || decision.restricted)))
        });
        if fold.possible(false)
            && !measures.requests.is_empty()
            && let Some(columns) =
                self.resident_partials(source, &measures.requests, fold.selection())?
        {
            // A local overflow bound cannot justify reordering across
            // siblings. Include every live zone for a whole-domain proof.
            let whole_domain = self
                .reduction_row_count
                .filter(|&rows| data.row_domain().exact_rows() == Some(rows))
                .map(|_| ZoneSelection::new(bounds.len(), decision.live_zones.clone()));
            let mut inputs = AggregateInputs::new(requests.len(), demand, &decision.candidate_rows);
            for (slot, column) in measures.slots().zip(columns) {
                if column.iter().any(Option::is_some) {
                    let permission = self.merge_permission(
                        slot,
                        &requests[slot],
                        source,
                        &fold,
                        whole_domain.as_ref(),
                    )?;
                    inputs.offer(slot, &fold, column, permission);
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
                self.reduce_ready(&position, None, |state, _| state.fold_partials(&inputs))?;
                let residual = inputs.split(&decision.candidate_rows, demand);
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
            let Some(span) = fold.bounds().zone_row_range(ordinal) else {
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

    /// Finish planning when the morsel selection is known. Field facts refine
    /// the same obligations that survived region evidence and lazy summaries.
    pub(super) fn plan_aggregate_inputs(
        &mut self,
        execution: &mut MorselExecution,
        residual_filter: bool,
    ) -> VortexResult<bool> {
        let morsel = &execution.morsel;
        let program = Arc::clone(self.planner.request.program());
        let requests = program.aggregates();
        let inherited = &morsel.subtree_context.aggregates;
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
                    && program.can_fold_slot(slot)
                    && (inherited.needs_whole(slot) || self.planner.request.can_reorder_slot(slot))
            })?
            .filter(|f| !f.batches.is_empty())
        };
        if fields.is_none() && inherited.shared() {
            return Ok(false);
        }
        let mut inputs = AggregateInputs::new(requests.len(), inherited, &morsel.live_rows);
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
                let Some(fold) = ZoneFold::selected(
                    &field.bounds,
                    morsel.plan.estimated_physical_rows(),
                    &morsel.live_rows,
                )
                .filter(|fold| fold.possible(false)) else {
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
                for ((slot, request), column) in
                    field.slots.into_iter().zip(&field.requests).zip(columns)
                {
                    if column.iter().any(Option::is_some) {
                        let permission = self.merge_permission(
                            slot,
                            request,
                            field.source.as_ref(),
                            &fold,
                            self.reduction_row_count
                                .filter(|&rows| {
                                    morsel.plan.row_domain().exact_rows() == Some(rows)
                                        && morsel.live_rows.len() == rows
                                })
                                .map(|_| fold.selection()),
                        )?;
                        inputs.offer(slot, &fold, column, permission);
                    }
                }
            }
        }
        if !inputs.complete() {
            if self.planner.has_any_dynamic_conjunct() {
                // No partial selection can cross a generation boundary.
                if inherited.shared() {
                    return Ok(false);
                }
                inputs = AggregateInputs::new(requests.len(), inherited, &morsel.live_rows);
            }
            // AggregateInputs accepted each partial under that slot's merge
            // law. Decoding a companion cannot revoke an accepted state.
            if !inherited.shared()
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
        self.reduce_ready(&position, cache, |state, _| state.fold_partials(&inputs))?;
        Ok(true)
    }

    pub(super) fn try_fold_struct_indexed_group_by(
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
        let Some(fold) = ZoneFold::selected(
            bounds,
            morsel.plan.estimated_physical_rows(),
            &morsel.live_rows,
        ) else {
            return Ok(false);
        };
        let require_all = !self.planner.request.can_reorder_all();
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
            if let Some(rc) = execution.pending_result_cache.take() {
                self.maybe_enqueue_array_result_cache(rc, &batch);
            }
            self.stage_folded_batch(Some(morsel.delivery_row_range()), batch)?;
            return Ok(true);
        }
        execution.pending_result_cache = None;
        self.push_ready_batch(batch);
        execution.morsel.live_rows = residual;
        Ok(false)
    }
}
