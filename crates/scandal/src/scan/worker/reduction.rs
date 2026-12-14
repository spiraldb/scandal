//! Apply a planned zone reduction and publish residual work in the required order.

use super::evidence::SubtreeEvidence;
use super::*;

impl ScanWorker {
    /// Continue with this same subtree unless the evidence retired its span.
    pub(super) fn apply_subtree_evidence(
        &mut self,
        subtree: &mut PendingSubtree,
        subtree_evidence: &SubtreeEvidence,
        progress: Option<PruningEvidence>,
    ) -> VortexResult<bool> {
        let zones = subtree_evidence.zones.as_ref();
        let bounds = zones.map(|(_, bounds)| bounds);
        let total_rows = subtree_evidence.physical_rows;
        if let Some(progress) = progress
            && (self.planner.request.program().is_aggregate() || !progress.unchanged())
        {
            let whole;
            let rows = if let Some(selected) = &subtree.selection {
                &selected.live_rows
            } else {
                whole = RowSet::from_range(0..total_rows);
                &whole
            };
            let decision = progress.finish(bounds, rows, &mut subtree.satisfaction_by_slot);
            self.record_evidence(
                &decision,
                self.planner.request.program().is_scalar_aggregate(),
            );
            if decision.candidate_rows.is_empty() {
                self.registration.output.mark_pruned(
                    subtree
                        .subtree_context
                        .row_placement
                        .require_delivery_row_range()?,
                );
                return Ok(false);
            }
            // Earlier morsels may still have reads pending. A selected
            // reduction must not overtake an order-sensitive aggregate.
            if let Some((evidence, bounds)) = zones
                && let Some(reduction) = self.try_aggregate_zones(
                    subtree,
                    evidence.as_ref(),
                    bounds,
                    &decision,
                    total_rows,
                )?
            {
                if reduction.residual_rows.is_empty() {
                    let range = subtree
                        .subtree_context
                        .row_placement
                        .require_delivery_row_range()?;
                    if let Some(batch) = reduction.batch {
                        self.stage_metadata_batch(Some(range), batch)?;
                    } else {
                        self.registration.output.mark_pruned(range);
                    }
                    return Ok(false);
                }
                if let Some(batch) = reduction.batch {
                    self.push_ready_batch(batch);
                }
                subtree.restrict(reduction.residual_rows, total_rows);
            } else {
                subtree.restrict(decision.candidate_rows, total_rows);
            }
        }
        let Some((evidence, bounds)) = zones else {
            return Ok(true);
        };
        if let Some(gens) = &subtree_evidence.generations
            && evidence.zone_stat_cost() == Some(EvidenceCost::InMemory)
        {
            subtree.subtree_context.zone_rechecks.push(ZoneRecheck::new(
                evidence.clone(),
                bounds.clone(),
                subtree
                    .subtree_context
                    .row_placement
                    .require_physical_row_range()?
                    .start,
                gens.clone(),
            ));
        }
        if let Some(order) = self.subtree_ranking.as_ref() {
            subtree
                .subtree_context
                .offer_zone_ranking(order, evidence, bounds, total_rows);
        }
        Ok(true)
    }
}
