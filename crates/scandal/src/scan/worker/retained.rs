//! Revisit retained facts when dynamic generations advance.

#[cfg(test)]
mod tests;

use super::*;
use crate::compile::evidence::ProofBatch;
use crate::kernel::zones::ZoneWindow;
use smallvec::SmallVec;
use vortex_mask::Mask;

impl Worker {
    #[inline]
    pub(super) fn current_dyn_gens(&self) -> SmallVec<[u64; 4]> {
        (0..self.planner.request.blueprint().conjuncts.len())
            .map(|c_idx| self.conjunct_dyn_gen(c_idx))
            .collect()
    }

    fn eval_retained_dynamic_falsify(
        &mut self,
        ret: &RetainedEvidence,
        cur_gens: &SmallVec<[u64; 4]>,
    ) -> VortexResult<Option<Mask>> {
        let zones = &ret.zones;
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
        let num_conjuncts = self.planner.request.blueprint().conjuncts.len();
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
            let mut io_cx = IoCx::new(&self.shared.io_scope, &mut self.io_session);
            match batch.eval_now(&proof, &mut io_cx, &mut self.exec_ctx) {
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

    /// Checks whether all overlapping zones of `scout_range` are falsified by `retained_evidence`
    /// after a mid-scan dynamic filter advance. Returns `Ok(true)` if the entire `Scout` span is
    /// pruned (crediting `zones_pruned_dynamic` once per falsified zone starting in `scout_range`).
    /// If any zone survives, leaves `evaluated_dyn_gens` untouched so `start_lease` narrows
    /// `Lease::live_rows` to the exact surviving zones.
    pub(super) fn is_scout_pruned_by_retained_evidence(
        &mut self,
        scout_range: &Range<u64>,
        retained_evidence: &RegionContext,
    ) -> VortexResult<bool> {
        if !self.planner.has_any_dynamic_conjunct()
            || retained_evidence.evidence.is_empty()
            || scout_range.start >= scout_range.end
        {
            return Ok(false);
        }
        let cur_gens = self.current_dyn_gens();

        for ret in &retained_evidence.evidence {
            if ret.evaluated_dyn_gens == cur_gens {
                continue;
            }
            let Some(falsified) = self.eval_retained_dynamic_falsify(ret, &cur_gens)? else {
                continue;
            };
            if falsified.true_count() == 0 {
                continue;
            }
            if let Some(window) = ZoneWindow::new(
                &ret.zones.bounds,
                &falsified,
                ret.zones.base_row_offset,
                scout_range,
            ) && let Some(pruned_zones) = window.fully_pruned()
            {
                if pruned_zones > 0 {
                    self.stats.zones_pruned_dynamic += pruned_zones;
                    self.flush_telemetry();
                }
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Re-evaluates any retained outer [`EvidenceSource`]s whose dynamic filter versions have
    /// advanced, subtracting falsified zones from `live_rows` and crediting `zones_pruned_dynamic`.
    /// Returns `Ok(false)` when `live_rows` becomes empty.
    pub(super) fn prune_live_rows_with_retained_evidence(
        &mut self,
        global_range: &Range<u64>,
        live_rows: &mut RowSet,
        lease_evidence: &mut RegionContext,
    ) -> VortexResult<bool> {
        if !self.planner.has_any_dynamic_conjunct()
            || lease_evidence.evidence.is_empty()
            || live_rows.is_empty()
        {
            return Ok(!live_rows.is_empty());
        }
        let cur_gens = self.current_dyn_gens();
        let prev_pruned = self.stats.zones_pruned_dynamic;

        for ret in lease_evidence.evidence.iter_mut() {
            if ret.evaluated_dyn_gens == cur_gens {
                continue;
            }
            ret.evaluated_dyn_gens = cur_gens.clone();
            let Some(falsified) = self.eval_retained_dynamic_falsify(ret, &cur_gens)? else {
                continue;
            };
            if falsified.true_count() == 0 {
                continue;
            }
            if let Some(window) = ZoneWindow::new(
                &ret.zones.bounds,
                &falsified,
                ret.zones.base_row_offset,
                global_range,
            ) {
                self.stats.zones_pruned_dynamic +=
                    window.prune(live_rows, lease_evidence.visit_offset);
                if live_rows.is_empty() {
                    break;
                }
            }
        }

        if self.stats.zones_pruned_dynamic > prev_pruned {
            self.flush_telemetry();
        }
        Ok(!live_rows.is_empty())
    }
}
