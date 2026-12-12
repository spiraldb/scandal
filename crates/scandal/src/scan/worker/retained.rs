//! Revisit retained facts when dynamic generations advance.

use super::*;
use smallvec::SmallVec;

impl Worker {
    #[inline]
    pub(super) fn current_dyn_gens(&self) -> SmallVec<[u64; 4]> {
        (0..self.planner.request.blueprint.conjuncts.len())
            .map(|c_idx| self.conjunct_dyn_gen(c_idx))
            .collect()
    }

    pub(super) fn eval_retained_dynamic_falsify(
        &mut self,
        source: &Arc<dyn EvidenceSource>,
        cur_gens: &SmallVec<[u64; 4]>,
    ) -> VortexResult<Option<Mask>> {
        let key = PinnedArcKey::new(Arc::clone(source));
        if let Some((cached_key, cached_gens, cached_mask)) = &self.cached_dynamic_zone_falsify
            && cached_key == &key
            && cached_gens == cur_gens
        {
            return Ok(Some(cached_mask.clone()));
        }

        let bounds = source.zone_bounds();
        let nzones = bounds.len();
        if nzones == 0 {
            return Ok(None);
        }

        self.refresh_all_dynamic_proofs();
        let mut combined: Option<Mask> = None;
        let num_conjuncts = self.planner.request.blueprint.conjuncts.len();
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
            let mut io_cx = IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
            match EvidenceEvaluator::eval_compiled_proof_now(
                &proof,
                source.as_ref(),
                &bounds,
                &mut io_cx,
                &mut self.exec_ctx,
            ) {
                Some(Ok(mask)) => {
                    combined = Some(match combined {
                        None => mask,
                        Some(prev) => {
                            Mask::from_buffer(&prev.to_bit_buffer() | &mask.to_bit_buffer())
                        }
                    });
                }
                Some(Err(e)) => return Err(e),
                None => {}
            }
        }

        let mask = combined.unwrap_or_else(|| Mask::new_false(nzones));
        self.cached_dynamic_zone_falsify = Some((key, cur_gens.clone(), mask.clone()));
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
        let span_len = scout_range.end - scout_range.start;

        for ret in &retained_evidence.evidence {
            if ret.evaluated_dyn_gens == cur_gens {
                continue;
            }
            let Some(falsified) = self.eval_retained_dynamic_falsify(&ret.source, &cur_gens)?
            else {
                continue;
            };
            if falsified.true_count() == 0 {
                continue;
            }
            let bounds = ret.source.zone_bounds();
            let nzones = bounds.len().min(falsified.len());
            let rel_off = scout_range.start.saturating_sub(ret.base_row_offset);
            let rel_end = rel_off.saturating_add(span_len);

            let mut remaining = RowSet::from_range(0..span_len);
            let mut pruned_zones = 0u64;
            for z in 0..nzones {
                let Some(zr) = bounds.range(z) else {
                    continue;
                };
                if zr.end <= rel_off || zr.start >= rel_end || !falsified.value(z) {
                    continue;
                }
                let lz_start = zr.start.saturating_sub(rel_off);
                let lz_end = zr.end.min(rel_end).saturating_sub(rel_off);
                if lz_start < lz_end {
                    remaining = remaining.difference(&RowSet::from_range(lz_start..lz_end));
                    if zr.start >= rel_off {
                        pruned_zones += 1;
                    }
                }
            }
            if remaining.is_empty() {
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
        let lease_len = global_range.end.saturating_sub(global_range.start);
        let prev_pruned = self.stats.zones_pruned_dynamic;

        for ret in lease_evidence.evidence.iter_mut() {
            if ret.evaluated_dyn_gens == cur_gens {
                continue;
            }
            ret.evaluated_dyn_gens = cur_gens.clone();
            let Some(falsified) = self.eval_retained_dynamic_falsify(&ret.source, &cur_gens)?
            else {
                continue;
            };
            if falsified.true_count() == 0 {
                continue;
            }
            let bounds = ret.source.zone_bounds();
            let nzones = bounds.len().min(falsified.len());
            let rel_off = global_range.start.saturating_sub(ret.base_row_offset);
            let rel_end = rel_off.saturating_add(lease_len);

            for z in 0..nzones {
                let Some(zr) = bounds.range(z) else {
                    continue;
                };
                if zr.end <= rel_off || zr.start >= rel_end || !falsified.value(z) {
                    continue;
                }
                let lz_start = zr.start.saturating_sub(rel_off);
                let lz_end = zr.end.min(rel_end).saturating_sub(rel_off);
                if lz_start < lz_end {
                    let z_rs = RowSet::from_range(lz_start..lz_end);
                    if !live_rows.intersect(&z_rs).is_empty() {
                        *live_rows = live_rows.difference(&z_rs);
                        if zr.start >= rel_off {
                            self.stats.zones_pruned_dynamic += 1;
                        }
                        if live_rows.is_empty() {
                            self.flush_telemetry();
                            return Ok(false);
                        }
                    }
                }
            }
        }

        if self.stats.zones_pruned_dynamic > prev_pruned {
            self.flush_telemetry();
        }
        Ok(!live_rows.is_empty())
    }
}
