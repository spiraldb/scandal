//! Apply a planned zone reduction and publish residual work in the required order.

use super::evidence::IndexScope;
use super::*;

/// The same obligations apply before and after selecting rows. Only
/// retirement differs between a scout and a lease already in execution.
enum Resolution {
    Retire(Option<ArrayRef>),
    Continue,
}

impl Worker {
    fn resolve_index(
        &mut self,
        lease: &mut Lease,
        satisfaction: &mut SatisfactionVec,
        index: &IndexScope,
        progress: Option<EvidenceProgress>,
        selected: bool,
    ) -> VortexResult<Resolution> {
        let IndexScope {
            source: evidence,
            bounds,
            generations,
        } = index;
        let total_rows = lease.plan.row_count();
        if let Some(progress) = progress
            && (self.planner.request.blueprint.is_reduction() || !progress.unchanged())
        {
            let decision = progress.finish(bounds, &lease.live_rows, satisfaction);
            self.record_evidence(&decision, self.planner.request.blueprint.is_aggregate());
            if decision.rows.is_empty() {
                return Ok(Resolution::Retire(None));
            }
            // Earlier leases may still have reads pending. A selected
            // reduction must not overtake an order-sensitive aggregate.
            if (!selected || self.planner.request.blueprint.reorder_partials)
                && let Some(reduction) = self.fold_region(
                    &lease.plan,
                    evidence.as_ref(),
                    bounds,
                    &decision,
                    satisfaction,
                )?
            {
                if reduction.residual.is_empty() {
                    return Ok(Resolution::Retire(reduction.batch));
                }
                if let Some(batch) = reduction.batch {
                    self.push_ready_batch(batch);
                }
                lease.live_rows = reduction.residual;
            } else {
                lease.live_rows = decision.rows;
            }
        }
        if let Some(gens) = generations
            && evidence.zone_stat_cost() == EvidenceCost::InMemory
        {
            lease.lease_evidence.evidence.push(RetainedEvidence::new(
                evidence.clone(),
                bounds.clone(),
                lease.row_range.start,
                gens.clone(),
            ));
        }
        if let Some(order) = self.visit_order() {
            lease
                .lease_evidence
                .offer_order(order, evidence, bounds, total_rows);
        }
        Ok(Resolution::Continue)
    }

    pub(super) fn apply_lease_evidence(
        &mut self,
        mut state: LeaseState,
        index: IndexScope,
        progress: Option<EvidenceProgress>,
    ) -> VortexResult<Option<LeaseState>> {
        let original = state.lease.live_rows.len();
        match self.resolve_index(
            &mut state.lease,
            &mut state.satisfaction,
            &index,
            progress,
            true,
        )? {
            Resolution::Continue => {
                if original != state.lease.live_rows.len() {
                    state.pending_result_cache = None;
                }
                return Ok(Some(state));
            }
            Resolution::Retire(Some(batch)) => {
                self.stage_folded_batch(state.lease.row_range, state.span_guard.take(), batch)?
            }
            Resolution::Retire(None) => self.prune_lease(state),
        }
        Ok(None)
    }

    pub(super) fn finish_scout_indexed(
        &mut self,
        mut lease: Lease,
        index: IndexScope,
        mut satisfaction: SatisfactionVec,
        progress: Option<EvidenceProgress>,
    ) -> VortexResult<()> {
        match self.resolve_index(&mut lease, &mut satisfaction, &index, progress, false)? {
            Resolution::Retire(Some(batch)) => {
                return self.stage_folded_batch(lease.row_range, None, batch);
            }
            Resolution::Retire(None) => {
                self.output.mark_pruned(lease.row_range);
                return Ok(());
            }
            Resolution::Continue => {}
        }
        let bounds = &index.bounds;
        let Lease {
            row_range,
            plan: data,
            live_rows: live_rs,
            lease_evidence: retained_evidence,
            ..
        } = lease;
        let total_rows = data.row_count();
        // Reverse-scan multi-zone `Plan::Indexed`: emit zones back-to-front with exact
        //    reversed `OrderBuffer` ranges while keeping `data` and `live_rs` in original coords.
        if self.output.is_reverse_rows() && self.output.segments().is_none() && bounds.len() > 1 {
            if matches!(data.as_ref(), Plan::RowSequence(_)) {
                self.push_sliced_leases(
                    row_range,
                    &data,
                    live_rs,
                    &satisfaction,
                    &retained_evidence,
                )?;
                return Ok(());
            }
            // A zone-only range gives row_idx and unnest page guards the wrong
            // origin because live rows still address the entire data plan.
            if !plan_has_multi_child_split(&data)
                && !self.planner.request.blueprint.is_unnest()
                && !self.emit_depends_on_global_row_idx()
            {
                for z in 0..bounds.len() {
                    if let Some(zr) = bounds.range(z) {
                        let rev_start = row_range
                            .start
                            .saturating_add(total_rows.saturating_sub(zr.end));
                        let rev_end = row_range
                            .start
                            .saturating_add(total_rows.saturating_sub(zr.start))
                            .min(row_range.end);
                        let rev_range = rev_start..rev_end;
                        let z_live = live_rs.intersect(&RowSet::from_range(zr));
                        if z_live.is_empty() {
                            if rev_range.start < rev_range.end {
                                self.output.mark_pruned(rev_range);
                            }
                        } else {
                            self.frontier.push_lease_with_satisfaction(
                                Lease::with_evidence(
                                    rev_range,
                                    z_live,
                                    Arc::clone(&data),
                                    retained_evidence.clone(),
                                ),
                                satisfaction.clone(),
                            );
                        }
                    }
                }
                return Ok(());
            }
        }

        // Push sliced `Lease`s whenever rows were narrowed OR any conjunct is partially satisfied!
        let has_partial_sat = satisfaction
            .iter()
            .any(|s| matches!(s, ConjunctSatisfaction::Partial(_)));
        if live_rs.len() < total_rows || has_partial_sat {
            self.push_sliced_leases(row_range, &data, live_rs, &satisfaction, &retained_evidence)?;
            return Ok(());
        }

        self.frontier.push_scout_with_context(
            Scout {
                row_range,
                plan: data,
            },
            satisfaction,
            retained_evidence,
        );
        Ok(())
    }
}

fn plan_has_multi_child_split(plan: &Plan) -> bool {
    match plan {
        Plan::RowSequence(seq) => seq.region_count() > 1,
        Plan::Lazy(_) => true,
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => plan_has_multi_child_split(data),
        _ => false,
    }
}
