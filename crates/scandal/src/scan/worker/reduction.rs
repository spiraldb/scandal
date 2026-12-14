//! Apply a planned zone reduction and publish residual work in the required order.

use super::evidence::SubtreeEvidence;
use super::*;
use crate::scan::compute::metadata::{MetadataOutput, MetadataResult, MetadataScope};

impl ScanWorker {
    /// Continue with this same subtree unless the evidence retired its span.
    pub(super) fn apply_subtree_evidence(
        &mut self,
        mut subtree: PendingSubtree,
        guard: DiscoveryGuard,
        subtree_evidence: &SubtreeEvidence,
        progress: Option<PruningEvidence>,
    ) -> VortexResult<Option<(PendingSubtree, DiscoveryGuard)>> {
        let mut work = None;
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
            let decision = self.commit_evidence(
                None,
                progress,
                bounds,
                rows,
                &mut subtree.satisfaction_by_slot,
            );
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
                return Ok(None);
            }
            if let Some((evidence, bounds)) = zones {
                work = self.subtree_facts(&mut subtree, evidence, bounds, &decision, total_rows)?;
            }
            subtree.restrict(decision.candidate_rows, total_rows);
        }
        let Some((evidence, bounds)) = zones else {
            return Ok(Some((subtree, guard)));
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
        if let Some(facts) = work {
            self.queue_metadata(
                MetadataScope::Subtree {
                    subtree,
                    guard,
                    physical_rows: total_rows,
                },
                facts,
            );
            Ok(None)
        } else {
            Ok(Some((subtree, guard)))
        }
    }

    /// An unissued selection lost a dynamic proof. Nothing was consumed,
    /// so resume from the original selection with the expired proof removed.
    pub(super) fn discard_metadata(&mut self, scope: MetadataScope) -> VortexResult<()> {
        match scope {
            MetadataScope::Subtree {
                subtree,
                guard: _guard,
                ..
            } => {
                self.registration.frontier.publish(subtree, None);
                Ok(())
            }
            MetadataScope::Fields {
                mut execution,
                buffers,
                ..
            } => {
                self.revalidate_satisfaction(&mut execution.satisfaction_by_slot);
                self.rerun_invalidated_dynamic_filter(execution, &buffers)
            }
        }
    }

    pub(super) fn complete_metadata(&mut self, result: MetadataResult) -> VortexResult<()> {
        let MetadataResult {
            scope,
            output,
            zones,
        } = result;
        if let Some(zones) = zones {
            self.stats.zones_answered_from_metadata += zones.answered;
            self.stats.zones_with_residual_rows += zones.residual;
            self.flush_telemetry();
        }
        let range = match &scope {
            MetadataScope::Subtree { subtree, .. } => subtree
                .subtree_context
                .row_placement
                .require_delivery_row_range()?,
            MetadataScope::Fields { execution, .. } => execution.morsel.delivery_row_range(),
        };
        let residual = match output {
            MetadataOutput::Descend(prefix) => {
                if let Some(prefix) = prefix {
                    self.accumulators = prefix;
                }
                None
            }
            MetadataOutput::Grouped(batch, rows) => {
                if rows.is_empty() {
                    if let MetadataScope::Fields { execution, .. } = &scope
                        && let Some(meta) = execution.pending_result_cache
                    {
                        self.maybe_enqueue_array_result_cache(meta, &batch);
                    }
                    return self.stage_metadata_batch(Some(range), batch.into());
                }
                self.push_ready_batch(batch);
                Some(rows)
            }
            MetadataOutput::Scalar(contribution, rows) => {
                if let Some(batch) =
                    self.complete_reduction(contribution, range.clone(), None, None)?
                {
                    self.push_ready_batch(batch);
                }
                if rows.is_empty() {
                    if matches!(scope, MetadataScope::Subtree { .. }) {
                        self.registration.output.mark_pruned(range);
                    }
                    return Ok(());
                }
                Some(rows)
            }
        };
        match scope {
            MetadataScope::Subtree {
                mut subtree,
                guard: _guard,
                physical_rows,
            } => {
                if let Some(rows) = residual {
                    subtree.restrict(rows, physical_rows);
                }
                self.registration.frontier.publish(subtree, None);
                Ok(())
            }
            MetadataScope::Fields {
                mut execution,
                buffers,
                demand,
            } => {
                if let Some(rows) = residual {
                    execution.pending_result_cache = None;
                    execution.morsel.live_rows = rows;
                }
                if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                    execution.aggregate_inputs = None;
                    return self.rerun_invalidated_dynamic_filter(execution, &buffers);
                }
                self.project_remaining(execution, &buffers, demand)
            }
        }
    }
}
