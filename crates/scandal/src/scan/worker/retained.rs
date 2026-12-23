//! Revisit retained facts when dynamic generations advance.

#[cfg(test)]
mod tests;

use super::*;
use crate::compile::evidence::{CompiledProof, ProofBatch};
use crate::kernel::zones::ZoneWindow;
use crate::scan::compute::ResultCacheCandidate;
use crate::scan::frontier::{ExpansionPermit, SharedZoneEvidence};
use crate::scan::scheduling::turn::SchedulingPurpose;
use smallvec::SmallVec;
use vortex_mask::Mask;

type Generations = SmallVec<[u64; 4]>;

#[expect(
    clippy::large_enum_variant,
    reason = "The suspended operation is already boxed and owns this continuation"
)]
pub(super) enum Recheck {
    Claim {
        run: Arc<PartitionRun>,
        ordinal: usize,
        purpose: SchedulingPurpose,
        expansion_permit: Option<Arc<ExpansionPermit>>,
        discovery_guard: DiscoveryGuard,
    },
    Subtree(PendingSubtree, DiscoveryGuard, bool),
    Morsel(PendingSubtree, Option<ResultCacheCandidate>, DiscoveryGuard),
    Filter(MorselExecution, ReadBuffers),
}

pub(super) struct MissingProofs {
    generations: Generations,
    sources: Vec<Arc<SharedZoneEvidence>>,
    proofs: Vec<Arc<CompiledProof>>,
}

impl ScanWorker {
    #[inline]
    pub(super) fn current_dyn_gens(&self) -> SmallVec<[u64; 4]> {
        (0..self.planner.request.program().conjuncts.len())
            .map(|c_idx| self.conjunct_dyn_gen(c_idx))
            .collect()
    }

    /// The proof cache spans siblings. Check it before consuming a claim,
    /// creating a child plan or issuing any dependent payload reads.
    pub(super) fn missing_proofs(&mut self, context: &SubtreeContext) -> Option<MissingProofs> {
        if context.zone_rechecks.is_empty() || !self.planner.has_any_dynamic_conjunct() {
            return None;
        }
        let generations = self.current_dyn_gens();
        let sources: Vec<_> = context
            .zone_rechecks
            .iter()
            .filter(|r| r.evaluated_dyn_gens != generations && r.mask(&generations).is_none())
            .map(|r| Arc::clone(&r.zones))
            .collect();
        if sources.is_empty() {
            return None;
        }
        self.refresh_all_dynamic_proofs();
        let proofs = self
            .planner
            .proofs
            .iter()
            .filter_map(|p| p.as_ref()?.falsify_proof.clone())
            .collect();
        Some(MissingProofs {
            generations,
            sources,
            proofs,
        })
    }

    pub(super) fn schedule_recheck(
        &mut self,
        mut missing: MissingProofs,
        next: Recheck,
    ) -> VortexResult<()> {
        // Fast path: evaluate resident zone statistics directly on this worker's
        // `ExecutionCtx` without boxing a `NodeTask` or allocating a fresh `ExecutionCtx`.
        let mut async_sources = Vec::new();
        for zones in missing.sources.drain(..) {
            let observed = zones.falsified.load_full();
            if observed
                .as_ref()
                .is_some_and(|e| e.0 == missing.generations)
            {
                continue;
            }
            if zones.source.resident_snapshot().is_none() {
                async_sources.push(zones);
                continue;
            }
            let mut batch = ProofBatch::new(
                zones.source.as_ref(),
                &zones.bounds,
                missing.proofs.len() > 1,
            );
            let mut combined = Mask::new_false(zones.bounds.len());
            let mut resolved_sync = true;
            for proof in &missing.proofs {
                match batch.eval_resident_sync(proof, &mut self.exec_ctx)? {
                    Some(mask) => combined = combined | &mask,
                    None => {
                        resolved_sync = false;
                        break;
                    }
                }
            }
            if resolved_sync {
                if observed.as_ref().is_none_or(|e| {
                    e.0.iter()
                        .zip(&missing.generations)
                        .all(|(old, new)| old <= new)
                }) {
                    let entry = Arc::new((missing.generations.clone(), combined));
                    zones.falsified.compare_and_swap(&observed, Some(entry));
                }
            } else {
                async_sources.push(zones);
            }
        }
        if async_sources.is_empty() {
            return self.resume_recheck(next);
        }
        missing.sources = async_sources;

        let bytes = match &next {
            Recheck::Filter(_, buffers) => buffers.total_bytes(),
            _ => 0,
        };
        let session = self.registration.request.session().clone();
        let scope = Arc::clone(&self.registration.io_scope);
        let task = NodeTask::for_worker(Arc::new(missing), (), scope, move |missing, _, io| {
            Box::pin(async move {
                let mut ctx = ExecutionCtx::new(session);
                for zones in &missing.sources {
                    let observed = zones.falsified.load_full();
                    if observed
                        .as_ref()
                        .is_some_and(|e| e.0 == missing.generations)
                    {
                        continue;
                    }
                    let mut batch = ProofBatch::new(
                        zones.source.as_ref(),
                        &zones.bounds,
                        missing.proofs.len() > 1,
                    );
                    let mut combined = Mask::new_false(zones.bounds.len());
                    for proof in &missing.proofs {
                        if let Some(mask) = batch.eval_resident(proof, io, &mut ctx).await? {
                            combined = combined | &mask;
                        }
                    }
                    // A newer generation may have completed on a peer while this
                    // task was suspended. Never replace that peer's answer.
                    if observed.as_ref().is_none_or(|e| {
                        e.0.iter()
                            .zip(&missing.generations)
                            .all(|(old, new)| old <= new)
                    }) {
                        let entry = Arc::new((missing.generations.clone(), combined));
                        zones.falsified.compare_and_swap(&observed, Some(entry));
                    }
                }
                Ok(next)
            })
        });
        self.poll_pending_evidence_slot(PendingEvidence::Retained(task), bytes)?;
        Ok(())
    }

    pub(super) fn resume_recheck(&mut self, next: Recheck) -> VortexResult<()> {
        match next {
            Recheck::Claim {
                run,
                ordinal,
                purpose,
                expansion_permit,
                discovery_guard,
            } => {
                self.resume_claim(&run, ordinal, purpose, expansion_permit, discovery_guard)?;
                Ok(())
            }
            Recheck::Subtree(subtree, guard, ahead) => self.advance_subtree(subtree, guard, ahead),
            Recheck::Morsel(subtree, cache, guard) => self.start_morsel(subtree, cache, guard),
            Recheck::Filter(execution, buffers) => {
                self.resume_invalidated_filter(execution, &buffers)
            }
        }
    }

    /// A whole subtree can skip materialization. Partial rechecks are applied
    /// when a selection becomes available or payload execution starts.
    pub(super) fn fully_pruned_by_retained_evidence(
        &mut self,
        physical: &Range<u64>,
        subtree_context: &SubtreeContext,
    ) -> VortexResult<bool> {
        if !self.planner.has_any_dynamic_conjunct()
            || subtree_context.zone_rechecks.is_empty()
            || physical.start >= physical.end
        {
            return Ok(false);
        }
        let cur_gens = self.current_dyn_gens();

        for recheck in &subtree_context.zone_rechecks {
            if recheck.evaluated_dyn_gens == cur_gens {
                continue;
            }
            let Some(falsified) = recheck.mask(&cur_gens) else {
                continue;
            };
            if falsified.true_count() == 0 {
                continue;
            }
            if let Some(window) = ZoneWindow::new(
                &recheck.zones.bounds,
                &falsified,
                recheck.zones.zone_base_row_offset,
                physical,
            ) && let Some(pruned_zones) = window.fully_pruned()
            {
                if pruned_zones > 0 {
                    self.stats.dynamic_zones_pruned += pruned_zones;
                    self.flush_telemetry();
                }
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Re-evaluates any retained outer [`ZoneSource`]s whose dynamic filter versions have
    /// advanced, subtracting falsified zones from `live_rows` and crediting `dynamic_zones_pruned`.
    /// Returns `Ok(false)` when `live_rows` becomes empty.
    pub(super) fn prune_live_rows_with_retained_evidence(
        &mut self,
        physical_row_range: &Range<u64>,
        live_rows: &mut RowSet,
        subtree_context: &mut SubtreeContext,
    ) -> VortexResult<bool> {
        if !self.planner.has_any_dynamic_conjunct()
            || subtree_context.zone_rechecks.is_empty()
            || live_rows.is_empty()
        {
            return Ok(!live_rows.is_empty());
        }
        let cur_gens = self.current_dyn_gens();
        let prev_pruned = self.stats.dynamic_zones_pruned;

        for recheck in subtree_context.zone_rechecks.iter_mut() {
            if recheck.evaluated_dyn_gens == cur_gens {
                continue;
            }
            let Some(falsified) = recheck.mask(&cur_gens) else {
                continue;
            };
            recheck.evaluated_dyn_gens = cur_gens.clone();
            if falsified.true_count() == 0 {
                continue;
            }
            if let Some(window) = ZoneWindow::new(
                &recheck.zones.bounds,
                &falsified,
                recheck.zones.zone_base_row_offset,
                physical_row_range,
            ) {
                self.stats.dynamic_zones_pruned += window.prune(
                    live_rows,
                    subtree_context.owner_span_start.unwrap_or_default(),
                );
                if live_rows.is_empty() {
                    break;
                }
            }
        }

        if self.stats.dynamic_zones_pruned > prev_pruned {
            self.flush_telemetry();
        }
        Ok(!live_rows.is_empty())
    }
}

impl ZoneRecheck {
    fn mask(&self, generations: &Generations) -> Option<Mask> {
        let observed = self.zones.falsified.load();
        let (version, mask) = observed.as_deref()?;
        (version == generations).then(|| mask.clone())
    }
}
