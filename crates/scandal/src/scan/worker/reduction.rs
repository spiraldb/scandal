//! Apply a planned zone reduction and publish residual work in the required order.

use super::evidence::IndexScope;
use super::*;

enum Resolution {
    Retire(Option<ArrayRef>),
    Continue,
}

impl Worker {
    fn reduce_index(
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
                lease.lease_evidence.placement.physical().start,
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

    /// Publish every residual through the same admission boundary. An
    /// order-sensitive partial must be visible before its residual advances.
    pub(super) fn resolve_index(
        &mut self,
        region: IndexedVisit,
        progress: Option<EvidenceProgress>,
    ) -> VortexResult<()> {
        let IndexedVisit {
            mut lease,
            selected,
            mut satisfaction,
            index,
            hold: _hold,
        } = region;
        match self.reduce_index(&mut lease, &mut satisfaction, &index, progress, selected)? {
            Resolution::Retire(Some(batch)) => {
                self.stage_folded_batch(lease.row_range, None, batch)
            }
            Resolution::Retire(None) => {
                self.shared.output.mark_pruned(lease.row_range);
                Ok(())
            }
            Resolution::Continue => {
                let protected = selected
                    || lease.live_rows.len() != lease.plan.row_count()
                    || satisfaction
                        .iter()
                        .any(|s| matches!(s, ConjunctSatisfaction::Partial(_)))
                    || !lease.lease_evidence.aggregates.shared();
                let visit = Visit {
                    plan: lease.plan,
                    context: lease.lease_evidence,
                    satisfaction,
                    selection: protected.then_some(Selection {
                        rows: lease.live_rows,
                        opaque: lease.has_opaque_deletes,
                    }),
                };
                self.shared.frontier.publish(visit, None);
                Ok(())
            }
        }
    }
}
