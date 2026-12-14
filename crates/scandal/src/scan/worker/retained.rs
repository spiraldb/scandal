//! Revisit retained facts when dynamic generations advance.

#[cfg(test)]
mod tests;

use super::*;
use crate::compile::evidence::ProofBatch;
use crate::kernel::zones::ZoneWindow;
use smallvec::SmallVec;
use vortex_mask::Mask;

impl ScanWorker {
    #[inline]
    pub(super) fn current_dyn_gens(&self) -> SmallVec<[u64; 4]> {
        (0..self.planner.request.program().conjuncts.len())
            .map(|c_idx| self.conjunct_dyn_gen(c_idx))
            .collect()
    }

    fn eval_retained_dynamic_falsify(
        &mut self,
        recheck: &ZoneRecheck,
        cur_gens: &SmallVec<[u64; 4]>,
    ) -> VortexResult<Option<Mask>> {
        let zones = &recheck.zones;
        let observed = zones.falsified.load();
        if let Some((gens, mask)) = observed.as_deref()
            && gens == cur_gens
        {
            return Ok(Some(mask.clone()));
        }

        let nzones = zones.bounds.len();
        if nzones == 0 {
            return Ok(None);
        }

        self.refresh_all_dynamic_proofs();
        let mut combined: Option<Mask> = None;
        let num_conjuncts = self.planner.request.program().conjuncts.len();
        let mut batch = ProofBatch::new(zones.source.as_ref(), &zones.bounds, num_conjuncts > 1);
        for c_idx in 0..num_conjuncts {
            let Some(proof) = self
                .planner
                .proofs
                .get(c_idx)
                .and_then(Option::as_ref)
                .and_then(|dp| dp.falsify_proof.clone())
            else {
                continue;
            };
            let mut node_io = IoCx::new(&self.registration.io_scope, &mut self.io_session);
            match batch.eval_now(&proof, &mut node_io, &mut self.exec_ctx) {
                Some(Ok(mask)) => {
                    combined = Some(match combined {
                        None => mask,
                        Some(prev) => prev | &mask,
                    });
                }
                Some(Err(e)) => return Err(e),
                None => {}
            }
        }

        let mask = combined.unwrap_or_else(|| Mask::new_false(nzones));
        // Concurrent misses may compute independently. Never wait on a
        // format callback, or replace a peer's newer result on completion.
        if self.current_dyn_gens() == *cur_gens {
            let entry = Arc::new((cur_gens.clone(), mask.clone()));
            zones.falsified.compare_and_swap(&observed, Some(entry));
        }
        Ok(Some(mask))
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
            let Some(falsified) = self.eval_retained_dynamic_falsify(recheck, &cur_gens)? else {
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
            recheck.evaluated_dyn_gens = cur_gens.clone();
            let Some(falsified) = self.eval_retained_dynamic_falsify(recheck, &cur_gens)? else {
                continue;
            };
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
                    subtree_context.ranked_span_start.unwrap_or_default(),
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
