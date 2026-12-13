//! Refine a lease through wrappers and splits before choosing its first execution phase.

use super::*;
use crate::scan::planner::expansion::ZoneDemand;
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

    fn split_lease(&mut self, mut state: LeaseState) -> VortexResult<()> {
        drop(state.span_guard.take());
        self.push_sliced_leases_with_deletes(
            state.lease.row_range,
            &state.lease.plan,
            state.lease.live_rows,
            &state.satisfaction,
            &state.lease.lease_evidence,
            state.lease.has_opaque_deletes,
        )
    }

    /// The lease can publish a run synchronously. Until then the last
    /// scout still owns discovery, so peers must not observe exhaustion.
    pub(super) fn lease_from_scout(&mut self, state: LeaseState) -> VortexResult<()> {
        let result = self.start_lease(state);
        self.shared.frontier.finish_scout();
        result
    }

    pub(super) fn start_lease(&mut self, mut state: LeaseState) -> VortexResult<()> {
        // Even a cached expansion can reach this point without a scout.
        // COUNT(*) can finish the lease without ever reading the codes.
        if let Plan::Dict { codes, .. } = state.lease.plan.as_ref() {
            codes.require_row_count("dictionary codes")?;
        }
        self.ensure_satisfaction_len(&mut state.satisfaction);
        self.revalidate_satisfaction(&mut state.satisfaction);
        if self.is_past_limit_cutoff(state.lease.row_range.start) {
            self.shared.telemetry.mark_cancelled_early();
            self.prune_lease(state);
            return Ok(());
        }
        let global_range = state.lease.row_range.clone();
        if !self.prune_live_rows_with_retained_evidence(
            &global_range,
            &mut state.lease.live_rows,
            &mut state.lease.lease_evidence,
        )? {
            self.prune_lease(state);
            return Ok(());
        }

        loop {
            state.lease.lease_evidence.bind_index(
                &mut state.lease.plan,
                self.planner.request.deletes().is_some(),
            );
            let cur_plan = Arc::clone(&state.lease.plan);
            if !state.lease.row_range.is_empty() && cur_plan.is_proven_empty() {
                self.prune_lease(state);
                return Ok(());
            }
            match cur_plan.as_ref() {
                Plan::Empty { .. } => {
                    self.prune_lease(state);
                    return Ok(());
                }
                Plan::Deleted { data, deletes } => {
                    let delete_digest = deletes.cache_digest();
                    state.lease.has_opaque_deletes |= delete_digest.is_none();
                    if let DeleteAction::Keep(surviving) =
                        DeleteAction::choose(deletes.preloaded(), &state.lease.live_rows)
                    {
                        state.lease.live_rows = surviving;
                        if state.lease.live_rows.is_empty() {
                            self.prune_lease(state);
                            return Ok(());
                        }
                        state.lease.plan = Arc::clone(data);
                    } else {
                        let task = self
                            .spawn_delete_task(Arc::clone(deletes), state.lease.live_rows.clone());
                        let pending = PendingNode::LeaseDelete {
                            state,
                            data: Arc::clone(data),
                            delete_digest,
                            task,
                        };
                        let _ = self.poll_pending_node_slot(pending, 0)?;
                        return Ok(());
                    }
                }
                Plan::Indexed { data, evidence } => {
                    state.lease.plan = Arc::clone(data);
                    let bounds = evidence.zone_bounds();
                    if bounds.is_empty() || !bounds.covers_plan(data) {
                        continue;
                    }
                    let demand = ZoneDemand::choose(
                        data.row_count(),
                        bounds.len(),
                        self.shared.output.order_buffer().is_some(),
                        || self.has_unsatisfied_conjuncts(&state.satisfaction),
                    );
                    let index = self.index_scope(evidence, bounds);
                    let acquisition =
                        self.acquire_index(&state.lease, &index, &state.satisfaction, demand)?;
                    match acquisition {
                        evidence::Acquisition::Ready(progress) => {
                            let Some(next) = self.apply_lease_evidence(state, index, progress)?
                            else {
                                return Ok(());
                            };
                            state = next;
                        }
                        evidence::Acquisition::Pending { task, bytes } => {
                            let pending = PendingEvidence::Lease { index, state, task };
                            self.poll_pending_evidence_slot(pending, bytes)?;
                            return Ok(());
                        }
                    }
                }
                Plan::Lazy(lazy) => {
                    // A lease already owns physical row indices. Even a full
                    // selection can carry partial proofs in that domain.
                    let query = self.planner.lazy_scan_query(
                        lazy.dtype(),
                        &state.satisfaction,
                        true,
                        &state.lease.lease_evidence.aggregates,
                    );
                    if query.is_empty() || lazy.prune(&query) == crate::plan::PruneDecision::Prune {
                        self.prune_lease(state);
                        return Ok(());
                    }
                    if !(self.planner.request.deletes().is_some() && self.is_lazy_root(lazy))
                        && let Some(files) = Self::directory(lazy.as_ref())?
                    {
                        files.check_extent(lazy.row_count())?;
                        state.lease.plan = Arc::clone(files);
                        continue;
                    }
                    let task = self.spawn_lazy_task(Arc::clone(lazy), query);
                    let pending = PendingNode::LeaseLazy { state, task };
                    let _ = self.poll_pending_node_slot(pending, 0)?;
                    return Ok(());
                }
                Plan::RowSequence(seq) => {
                    if seq.region_count() == 0 {
                        self.prune_lease(state);
                        return Ok(());
                    }
                    if seq.region_count() == 1
                        && (!seq.may_open_files() || state.lease.lease_evidence.grant.is_some())
                    {
                        let runtime_query = self.planner.lazy_scan_query(
                            seq.dtype(),
                            &state.satisfaction,
                            true,
                            &state.lease.lease_evidence.aggregates,
                        );
                        state.lease.lease_evidence.descend_index(seq, 0);
                        state.lease.plan = seq.materialize(0, Some(&runtime_query))?;
                        continue;
                    }
                    return self.split_lease(state);
                }
                _ => break,
            }
        }

        if let Some(order) = self.visit_order()
            && let Some(run) = PartitionRun::ranked_spans(&mut state.lease, order)?
        {
            self.adopt_partition_run(Arc::new(
                run.with_satisfaction(state.satisfaction)
                    .with_retained_evidence(state.lease.lease_evidence),
            ));
            return Ok(());
        }

        if state.span_guard.is_none()
            && let Some(ob) = self.shared.output.order_buffer()
        {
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
