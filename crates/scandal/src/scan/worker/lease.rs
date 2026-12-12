//! Refine a lease through wrappers and splits before choosing its first execution phase.

use super::*;
use crate::scan::planner::fields::FieldDemand;

impl Worker {
    pub(super) fn prune_lease(&self, state: LeaseState) {
        // A guarded range advances ordered output when its guard drops.
        if let Some(guard) = state.span_guard {
            drop(guard);
        } else {
            self.output.mark_pruned(state.lease.row_range);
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

    pub(super) fn start_lease(
        &mut self,
        mut state: LeaseState,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        self.ensure_satisfaction_len(&mut state.satisfaction);
        self.revalidate_satisfaction(&mut state.satisfaction);
        if self.is_past_limit_cutoff(state.lease.row_range.start) {
            self.telemetry.mark_cancelled_early();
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
                    let acquisition = self.acquire_region(
                        evidence,
                        data,
                        &bounds,
                        &state.lease.live_rows,
                        &state.satisfaction,
                    )?;
                    if !self.output.is_reverse_rows()
                        && self.planner.has_any_dynamic_conjunct()
                        && evidence.zone_stat_cost() == EvidenceCost::InMemory
                    {
                        state.lease.lease_evidence.evidence.push(RetainedEvidence {
                            source: Arc::clone(evidence),
                            base_row_offset: state.lease.row_range.start,
                            evaluated_dyn_gens: self.current_dyn_gens(),
                        });
                    }
                    match acquisition {
                        evidence::Acquisition::Ready(progress) => {
                            let Some(next) = self.apply_lease_evidence(
                                state,
                                evidence.as_ref(),
                                &bounds,
                                progress,
                            )?
                            else {
                                return Ok(());
                            };
                            state = next;
                        }
                        evidence::Acquisition::Pending {
                            task,
                            bytes,
                            overlap,
                        } => {
                            let pending = PendingEvidence::Lease {
                                evidence: Arc::clone(evidence),
                                overlap,
                                state,
                                bounds,
                                is_lookahead,
                                task,
                            };
                            self.poll_pending_evidence_slot(pending, bytes)?;
                            return Ok(());
                        }
                    }
                }
                Plan::Lazy(lazy) => {
                    // A lease already owns physical row indices. Even a full
                    // selection can carry partial proofs in that domain.
                    let query =
                        self.planner
                            .lazy_scan_query(lazy.dtype(), &state.satisfaction, true);
                    if query.is_empty() || lazy.prune(&query) == crate::plan::PruneDecision::Prune {
                        self.prune_lease(state);
                        return Ok(());
                    }
                    if !(self.planner.request.deletes.is_some() && self.is_lazy_root(lazy))
                        && let Some(files) = lazy.file_layout()
                    {
                        state.lease.plan = Arc::clone(files);
                        continue;
                    }
                    let task = self.spawn_lazy_task(Arc::clone(lazy), query);
                    let pending = PendingNode::LeaseLazy { state, task };
                    let _ = self.poll_pending_node_slot(pending, 0)?;
                    return Ok(());
                }
                Plan::Sequence(seq) => {
                    if seq.is_empty() {
                        self.prune_lease(state);
                        return Ok(());
                    }
                    if seq.len() == 1
                        && (!seq.may_open_files() || state.lease.lease_evidence.grant.is_some())
                    {
                        let runtime_query =
                            self.planner
                                .sequence_query(seq.dtype(), &state.satisfaction, true);
                        state.lease.plan = seq.materialize(0, runtime_query.as_deref())?;
                        continue;
                    }
                    return self.split_lease(state);
                }
                Plan::Concat(children) => {
                    if children.is_empty() {
                        self.prune_lease(state);
                        return Ok(());
                    }
                    if children.len() == 1
                        && (!crate::scan::frontier::is_file(&children[0])
                            || state.lease.lease_evidence.grant.is_some())
                    {
                        state.lease.plan = Arc::clone(&children[0]);
                        continue;
                    }
                    return self.split_lease(state);
                }
                _ => break,
            }
        }

        if state.span_guard.is_none()
            && let Some(ob) = self.output.order_buffer()
        {
            state.span_guard = Some(ob.guard(state.lease.row_range.clone()));
        }

        if state.pending_result_cache.is_none()
            && self.try_start_lease_kv_lookup(&mut state, is_lookahead)?
        {
            return Ok(());
        }

        self.continue_lease_after_kv_miss(state, is_lookahead)
    }

    pub(super) fn continue_lease_after_kv_miss(
        &mut self,
        mut state: LeaseState,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        if !self.resolve_dynamic_snapshots_on_lease(&mut state) {
            return Ok(());
        }
        if !self.output.has_row_limit() && !self.planner.request.blueprint.uses_zone_aggregates() {
            for (c_idx, conj) in self.planner.request.blueprint.conjuncts.iter().enumerate() {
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
            return self.start_filter_then_project(state, is_lookahead);
        }

        self.start_project_phase(state, &ReadBuffers::empty(), is_lookahead)
    }
}
