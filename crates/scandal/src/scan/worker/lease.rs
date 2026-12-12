//! Create payload execution state only after discovery and ranking finish.

use super::*;
use crate::scan::compute::PendingResultCacheMeta;
use crate::scan::planner::fields::FieldDemand;

impl Worker {
    pub(super) fn prune_lease(&self, state: LeaseState) {
        // A guarded range advances ordered output when its guard drops.
        if let Some(guard) = state.span_guard {
            drop(guard);
        } else {
            self.shared.output.mark_pruned(state.lease.row_range);
        }
    }

    pub(super) fn start_payload(
        &mut self,
        visit: Visit,
        cache: Option<PendingResultCacheMeta>,
    ) -> VortexResult<()> {
        // Validate before converting a whole input into an addressable mask.
        // In particular, a dictionary's estimated zero cannot answer COUNT(*).
        if let Plan::Dict { codes, .. } = visit.plan.as_ref() {
            codes.require_row_count("dictionary codes")?;
        }
        let (mut lease, satisfaction) = visit.into_lease();
        if !self.prune_live_rows_with_retained_evidence(
            &lease.lease_evidence.placement.physical(),
            &mut lease.live_rows,
            &mut lease.lease_evidence,
        )? {
            self.shared.output.mark_pruned(lease.row_range);
            return Ok(());
        }
        if let Some(order) = self.visit_order()
            && let Some(run) = PartitionRun::ranked_spans(&mut lease, order)?
        {
            self.adopt_partition_run(Arc::new(
                run.with_satisfaction(satisfaction)
                    .with_retained_evidence(lease.lease_evidence),
            ));
            return Ok(());
        }
        let mut state = LeaseState::new(lease, satisfaction);
        state.pending_result_cache = cache;
        if let Some(ob) = self.shared.output.order_buffer() {
            state.span_guard = Some(ob.guard(state.lease.row_range.clone()));
        }

        if !state.lease.lease_evidence.aggregates.shared() {
            // A full-query tuple would count previously folded slots twice.
            state.pending_result_cache = None;
        } else if state.pending_result_cache.is_none()
            && self.try_start_lease_kv_lookup(&mut state)?
        {
            return Ok(());
        }

        self.continue_lease_after_kv_miss(state)
    }

    pub(super) fn continue_lease_after_kv_miss(
        &mut self,
        mut state: LeaseState,
    ) -> VortexResult<()> {
        if !self.resolve_dynamic_snapshots_on_lease(&mut state) {
            return Ok(());
        }
        if !self.shared.output.has_row_limit()
            && !self.planner.request.blueprint().uses_zone_aggregates()
        {
            for (c_idx, conj) in self
                .planner
                .request
                .blueprint()
                .conjuncts
                .iter()
                .enumerate()
            {
                if conj.is_advisory_dynamic()
                    && state.satisfaction.get(c_idx).is_none_or(|s| !s.is_all())
                {
                    let cur_gen = self.conjunct_dyn_gen(c_idx);
                    if self
                        .bindings
                        .ewma
                        .should_skip_advisory_dynamic(c_idx, cur_gen)
                        && let Some(slot) = state.satisfaction.get_mut(c_idx)
                    {
                        *slot = ConjunctSatisfaction::AllAtGen(cur_gen);
                    }
                }
            }
        }

        if FieldDemand::filter_first(
            &state.lease.plan,
            self.has_unsatisfied_conjuncts(&state.satisfaction),
        ) {
            return self.start_filter_then_project(state);
        }

        self.start_project_phase(state, &ReadBuffers::empty())
    }
}
