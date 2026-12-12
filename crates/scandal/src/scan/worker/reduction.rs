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
            && (self.planner.request.blueprint().is_reduction() || !progress.unchanged())
        {
            let decision = progress.finish(bounds, &lease.live_rows, satisfaction);
            self.record_evidence(&decision, self.planner.request.blueprint().is_aggregate());
            if decision.rows.is_empty() {
                return Ok(Resolution::Retire(None));
            }
            // Earlier leases may still have reads pending. A selected
            // reduction must not overtake an order-sensitive aggregate.
            if let Some(reduction) = self.fold_region(
                lease,
                selected,
                evidence.as_ref(),
                bounds,
                &decision,
                satisfaction,
            )? {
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
            && evidence.zone_stat_cost() == Some(EvidenceCost::InMemory)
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
                if original != state.lease.live_rows.len()
                    || !state.lease.lease_evidence.aggregates.shared()
                {
                    state.pending_result_cache = None;
                }
                // Suspend before visiting another index. The residual lease
                // already carries the coverage of the published measures.
                if self.reduction.window().is_some() && !self.ready_batches.is_empty() {
                    self.shared
                        .frontier
                        .push_lease_with_satisfaction(state.lease, state.satisfaction);
                    return Ok(None);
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
                self.shared.output.mark_pruned(lease.row_range);
                return Ok(());
            }
            Resolution::Continue => {}
        }
        let Lease {
            row_range,
            plan: data,
            live_rows: live_rs,
            lease_evidence: retained_evidence,
            ..
        } = lease;
        let total_rows = data.row_count();
        // A zone is a proof domain. Traversal and reverse delivery use the
        // same physical selection as any other source of surviving rows.
        let has_partial_sat = satisfaction
            .iter()
            .any(|s| matches!(s, ConjunctSatisfaction::Partial(_)));
        if live_rs.len() < total_rows || has_partial_sat || !retained_evidence.aggregates.shared() {
            self.push_sliced_leases(row_range, &data, live_rs, &satisfaction, &retained_evidence)?;
            return Ok(());
        }

        self.shared.frontier.push_scout_with_context(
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
