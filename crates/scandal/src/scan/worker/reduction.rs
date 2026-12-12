//! Apply a planned zone reduction and publish residual work in the required order.

use super::evidence::IndexScope;
use super::*;

impl Worker {
    /// Continue with this same visit unless the index retired its span.
    pub(super) fn resolve_index(
        &mut self,
        visit: &mut Visit,
        index: &IndexScope,
        progress: Option<EvidenceProgress>,
    ) -> VortexResult<bool> {
        let IndexScope {
            source: evidence,
            bounds,
            generations,
        } = index;
        let total_rows = visit.plan.row_count();
        if let Some(progress) = progress
            && (self.planner.request.blueprint().is_reduction() || !progress.unchanged())
        {
            let whole;
            let rows = if let Some(selected) = &visit.selection {
                &selected.rows
            } else {
                whole = RowSet::from_range(0..total_rows);
                &whole
            };
            let decision = progress.finish(bounds, rows, &mut visit.satisfaction);
            self.record_evidence(&decision, self.planner.request.blueprint().is_aggregate());
            if decision.rows.is_empty() {
                self.shared
                    .output
                    .mark_pruned(visit.context.placement.delivery());
                return Ok(false);
            }
            // Earlier leases may still have reads pending. A selected
            // reduction must not overtake an order-sensitive aggregate.
            if let Some(reduction) =
                self.fold_region(visit, evidence.as_ref(), bounds, &decision)?
            {
                if reduction.residual.is_empty() {
                    let range = visit.context.placement.delivery();
                    if let Some(batch) = reduction.batch {
                        self.stage_folded_batch(range, None, batch)?;
                    } else {
                        self.shared.output.mark_pruned(range);
                    }
                    return Ok(false);
                }
                if let Some(batch) = reduction.batch {
                    self.push_ready_batch(batch);
                }
                visit.restrict(reduction.residual);
            } else {
                visit.restrict(decision.rows);
            }
        }
        if let Some(gens) = generations
            && evidence.zone_stat_cost() == Some(EvidenceCost::InMemory)
        {
            visit.context.evidence.push(RetainedEvidence::new(
                evidence.clone(),
                bounds.clone(),
                visit.context.placement.physical().start,
                gens.clone(),
            ));
        }
        if let Some(order) = self.visit_order() {
            visit
                .context
                .offer_order(order, evidence, bounds, total_rows);
        }
        Ok(true)
    }
}
