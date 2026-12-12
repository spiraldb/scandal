//! Scout expansion, zone/column evidence evaluation, and secondary-index ROI gating.

use smallvec::SmallVec;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_error::vortex_bail;

use super::*;
use crate::scan::group_by::{
    build_zone_folded_group_batch, finalize_zone_agg_partials, try_fold_constant_zone_group,
};

impl Worker {
    #[inline]
    pub(super) fn current_dyn_gens(&self) -> SmallVec<[u64; 4]> {
        (0..self.request.blueprint.conjuncts.len())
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
        let num_conjuncts = self.request.blueprint.conjuncts.len();
        for c_idx in 0..num_conjuncts {
            let Some(proof) = self
                .conjunct_dyn_proofs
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
    fn is_scout_pruned_by_retained_evidence(
        &mut self,
        scout_range: &Range<u64>,
        retained_evidence: &LeaseEvidenceVec,
    ) -> VortexResult<bool> {
        if !self.has_any_dynamic_conjunct()
            || retained_evidence.is_empty()
            || scout_range.start >= scout_range.end
        {
            return Ok(false);
        }
        let cur_gens = self.current_dyn_gens();
        let span_len = scout_range.end - scout_range.start;

        for ret in retained_evidence {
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
        lease_evidence: &mut LeaseEvidenceVec,
    ) -> VortexResult<bool> {
        if !self.has_any_dynamic_conjunct() || lease_evidence.is_empty() || live_rows.is_empty() {
            return Ok(!live_rows.is_empty());
        }
        let cur_gens = self.current_dyn_gens();
        let lease_len = global_range.end.saturating_sub(global_range.start);
        let prev_pruned = self.stats.zones_pruned_dynamic;

        for ret in lease_evidence.iter_mut() {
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

    pub(super) fn expand_scout(
        &mut self,
        scout: Scout,
        mut satisfaction: SatisfactionVec,
        retained_evidence: LeaseEvidenceVec,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        self.ensure_satisfaction_len(&mut satisfaction);
        self.revalidate_satisfaction(&mut satisfaction);
        if self.is_past_limit_cutoff(scout.row_range.start) {
            self.telemetry.mark_cancelled_early();
            self.output.mark_pruned(scout.row_range);
            self.frontier.finish_scout();
            return Ok(());
        }
        if self.is_scout_pruned_by_retained_evidence(&scout.row_range, &retained_evidence)? {
            self.output.mark_pruned(scout.row_range);
            self.frontier.finish_scout();
            return Ok(());
        }

        match scout.plan.as_ref() {
            Plan::Empty { .. } => {
                self.output.mark_pruned(scout.row_range);
                self.frontier.finish_scout();
                Ok(())
            }
            Plan::Concat { children, .. } => {
                if children.len() > 1 {
                    let run = if self.output.order_buffer().is_none()
                        && let Some(ordered) = self.priority_order.as_ref().and_then(|po| {
                            po.order_concat_children(scout.row_range.start, children)
                        }) {
                        ConcatRun::from_ordered_children(ordered, SeekGranularity::Row)
                    } else if self.output.is_reverse_rows() {
                        ConcatRun::new(
                            scout.row_range.start,
                            children.iter().rev().cloned().collect(),
                            SeekGranularity::Row,
                        )
                    } else {
                        ConcatRun::new(
                            scout.row_range.start,
                            children.clone(),
                            SeekGranularity::Row,
                        )
                    };
                    self.adopt_concat_run(Arc::new(
                        run.with_satisfaction(satisfaction)
                            .with_retained_evidence(retained_evidence),
                    ));
                } else {
                    let mut offset = scout.row_range.start;
                    for child in children {
                        let len = child.row_count();
                        let end = offset.saturating_add(len);
                        self.frontier.push_scout_with_context(
                            Scout {
                                row_range: offset..end,
                                plan: Arc::clone(child),
                            },
                            satisfaction.clone(),
                            retained_evidence.clone(),
                        );
                        offset = end;
                    }
                }
                self.frontier.finish_scout();
                Ok(())
            }
            Plan::Sequence(seq) => {
                if seq.is_empty() {
                    self.output.mark_pruned(scout.row_range);
                } else if seq.len() > 1 {
                    let eff_seq: Arc<dyn crate::plan::PlanSequence> =
                        if self.output.is_reverse_rows() {
                            Arc::new(crate::scan::driver::ReversedPlanSequence::new(Arc::clone(
                                seq,
                            )))
                        } else {
                            Arc::clone(seq)
                        };
                    let run = ConcatRun::from_sequence(
                        scout.row_range.start,
                        eff_seq,
                        SeekGranularity::Row,
                    );
                    self.adopt_concat_run(Arc::new(
                        run.with_satisfaction(satisfaction)
                            .with_retained_evidence(retained_evidence),
                    ));
                } else {
                    let runtime_query = if !satisfaction.iter().all(ConjunctSatisfaction::is_none)
                        || self.has_any_dynamic_conjunct()
                    {
                        Some(self.lazy_scan_query(seq.dtype(), &satisfaction, false))
                    } else {
                        None
                    };
                    let child = match seq.materialize(0, runtime_query.as_deref()) {
                        Ok(c) => c,
                        Err(e) => {
                            self.frontier.finish_scout();
                            return Err(e);
                        }
                    };
                    let r = seq.child_row_range(0);
                    let start = scout.row_range.start.saturating_add(r.start);
                    let end = scout.row_range.start.saturating_add(r.end);
                    self.frontier.push_scout_with_context(
                        Scout {
                            row_range: start..end,
                            plan: child,
                        },
                        satisfaction,
                        retained_evidence,
                    );
                }
                self.frontier.finish_scout();
                Ok(())
            }
            Plan::Indexed { data, evidence } => {
                let bounds = evidence.zone_bounds();
                let nzones = bounds.len();
                let total_rows = data.row_count();
                if nzones == 0 || total_rows == 0 {
                    if total_rows == 0 && self.output.order_buffer().is_some() {
                        self.output.mark_pruned(scout.row_range);
                        self.frontier.finish_scout();
                        return Ok(());
                    }
                    self.frontier.push_scout_with_context(
                        Scout {
                            row_range: scout.row_range,
                            plan: Arc::clone(data),
                        },
                        satisfaction,
                        retained_evidence,
                    );
                    self.frontier.finish_scout();
                    return Ok(());
                }

                let live_rows = RowSet::from_range(0..total_rows);
                if self.request.blueprint.conjuncts.is_empty()
                    || !self.has_unsatisfied_conjuncts(&satisfaction)
                {
                    let empty_res = ResolvedEvidence {
                        falsified_zones: vec![false; nzones],
                        falsified_dynamic: vec![false; nzones],
                        satisfied_per_conjunct: vec![None; self.request.blueprint.conjuncts.len()],
                        index_per_conjunct: vec![
                            IndexEvidence::Unknown;
                            self.request.blueprint.conjuncts.len()
                        ],
                    };
                    let out = self.finish_scout_indexed(
                        scout.row_range,
                        Arc::clone(data),
                        Arc::clone(evidence),
                        satisfaction,
                        retained_evidence,
                        &bounds,
                        empty_res,
                    );
                    self.frontier.finish_scout();
                    return out;
                }

                if evidence.zone_stat_cost() == EvidenceCost::InMemory
                    && let Some(sync_res) = self.try_eval_evidence_sync(
                        evidence,
                        data,
                        &bounds,
                        0..total_rows,
                        &live_rows,
                        &satisfaction,
                        None,
                    )
                {
                    let resolved = match sync_res {
                        Ok(r) => r,
                        Err(e) => {
                            self.frontier.finish_scout();
                            return Err(e);
                        }
                    };
                    let res = self.finish_scout_indexed(
                        scout.row_range,
                        Arc::clone(data),
                        Arc::clone(evidence),
                        satisfaction,
                        retained_evidence,
                        &bounds,
                        resolved,
                    );
                    self.frontier.finish_scout();
                    return res;
                }

                let est_bytes = match evidence.zone_stat_cost() {
                    EvidenceCost::InMemory => self.estimate_scout_index_bytes(evidence.as_ref()),
                    EvidenceCost::IoIndex { estimated_bytes } => estimated_bytes,
                };
                let task = self.spawn_evidence_task(
                    Arc::clone(evidence),
                    data,
                    &bounds,
                    0..total_rows,
                    &live_rows,
                    &satisfaction,
                    None,
                );
                let pending = PendingEvidence::Scout {
                    row_range: scout.row_range,
                    data: Arc::clone(data),
                    evidence: Arc::clone(evidence),
                    satisfaction,
                    retained_evidence,
                    bounds,
                    task,
                };
                let _ = self.poll_pending_evidence_slot(pending, est_bytes)?;
                Ok(())
            }
            Plan::Deleted { data, deletes } => {
                let delete_digest = deletes.cache_digest();
                let is_opaque_del = delete_digest.is_none();
                let len = scout.row_range.end.saturating_sub(scout.row_range.start);
                let live = RowSet::from_range(0..len);
                let preloaded = match deletes.preloaded() {
                    PreloadedDeletes::Included(keep) => Some(keep.intersect(&live)),
                    PreloadedDeletes::Excluded(init) => Some(live.difference(init)),
                    PreloadedDeletes::Lazy => None,
                };
                if let Some(surviving) = preloaded {
                    if surviving.is_empty() {
                        self.output.mark_pruned(scout.row_range);
                        self.frontier.finish_scout();
                        return Ok(());
                    }
                    self.frontier.finish_scout();
                    if matches!(data.as_ref(), Plan::Concat { .. } | Plan::Sequence(_)) {
                        self.push_sliced_leases_with_deletes(
                            scout.row_range,
                            data,
                            surviving,
                            &satisfaction,
                            &retained_evidence,
                            is_opaque_del,
                        )?;
                        return Ok(());
                    }
                    return self.start_lease(
                        LeaseState::new(
                            Lease::with_evidence(
                                scout.row_range,
                                surviving,
                                Arc::clone(data),
                                retained_evidence,
                            )
                            .with_opaque_deletes(is_opaque_del),
                            satisfaction,
                        ),
                        is_lookahead,
                    );
                }
                let task = self.spawn_delete_task(Arc::clone(deletes), live.clone());
                let pending = PendingNode::ScoutDelete {
                    row_range: scout.row_range,
                    data: Arc::clone(data),
                    satisfaction,
                    retained_evidence,
                    live_rows: live,
                    delete_digest,
                    task,
                };
                let _ = self.poll_pending_node_slot(pending, 0)?;
                Ok(())
            }
            Plan::Lazy(lazy) => {
                if lazy
                    .summarize(&AggRequest::row_count())
                    .and_then(|s| s.as_primitive_opt()?.as_::<u64>())
                    == Some(0)
                {
                    self.output.mark_pruned(scout.row_range);
                    self.frontier.finish_scout();
                    return Ok(());
                }
                let has_any_filter = self.has_unsatisfied_conjuncts(&satisfaction);
                // Neither the node's summary nor its cache identity includes
                // deletes supplied by the caller at expansion time.
                let pending_deletes = self.request.deletes.is_some() && self.is_lazy_root(lazy);
                if !pending_deletes && self.request.blueprint.is_aggregate() && !has_any_filter {
                    let bp = Arc::clone(&self.request.blueprint);
                    let reqs = bp.aggregates();
                    let summaries: Vec<Option<Scalar>> =
                        reqs.iter().map(|req| lazy.summarize(req)).collect();
                    if summaries.iter().all(Option::is_some) {
                        for (idx, part_opt) in summaries.into_iter().enumerate() {
                            if let Some(partial) = &part_opt {
                                self.agg_state.fold_partial(idx, partial)?;
                            }
                        }
                        self.stats.zones_folded_zero_io += 1;
                        self.flush_telemetry();
                        self.output.mark_pruned(scout.row_range);
                        self.frontier.finish_scout();
                        return Ok(());
                    }
                }
                if !pending_deletes
                    && self.try_start_scout_lazy_kv_lookup(
                        &scout.row_range,
                        lazy,
                        &satisfaction,
                        &retained_evidence,
                    )?
                {
                    return Ok(());
                }
                let query = self.lazy_scan_query(lazy.dtype(), &satisfaction, false);
                if query.is_empty() || lazy.prune(&query) == crate::plan::PruneDecision::Prune {
                    self.output.mark_pruned(scout.row_range);
                    self.frontier.finish_scout();
                    return Ok(());
                }
                let lazy_cache_meta = if pending_deletes {
                    None
                } else {
                    self.build_scout_lazy_fallback_cache_meta(lazy, &satisfaction)
                };
                let task = self.spawn_lazy_task(Arc::clone(lazy), query);
                let pending = PendingNode::ScoutLazy {
                    row_range: scout.row_range,
                    satisfaction,
                    retained_evidence,
                    lazy_cache_meta,
                    task,
                };
                let _ = self.poll_pending_node_slot(pending, 0)?;
                Ok(())
            }
            Plan::Struct { .. }
            | Plan::Leaf(_)
            | Plan::Dict { .. }
            | Plan::List { .. }
            | Plan::Nested(_) => {
                let len = scout.row_range.end.saturating_sub(scout.row_range.start);
                self.frontier.finish_scout();
                self.start_lease(
                    LeaseState::new(
                        Lease::with_evidence(
                            scout.row_range,
                            RowSet::from_range(0..len),
                            scout.plan,
                            retained_evidence,
                        ),
                        satisfaction,
                    ),
                    is_lookahead,
                )
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn finish_scout_indexed(
        &mut self,
        row_range: Range<u64>,
        data: Arc<Plan>,
        evidence: Arc<dyn EvidenceSource>,
        mut satisfaction: SatisfactionVec,
        mut retained_evidence: LeaseEvidenceVec,
        bounds: &ZoneBounds,
        resolved: ResolvedEvidence,
    ) -> VortexResult<()> {
        if !self.output.is_reverse_rows()
            && self.has_any_dynamic_conjunct()
            && evidence.zone_stat_cost() == EvidenceCost::InMemory
        {
            retained_evidence.push(RetainedEvidence {
                source: Arc::clone(&evidence),
                base_row_offset: row_range.start,
                evaluated_dyn_gens: self.current_dyn_gens(),
            });
        }
        let nzones = bounds.len();
        let total_rows = data.row_count();
        let mut zone_live = vec![true; nzones];
        let prev_pruned = self.stats.zones_pruned_static + self.stats.zones_pruned_dynamic;

        for (z, &falsified) in resolved.falsified_zones.iter().enumerate().take(nzones) {
            if falsified {
                zone_live[z] = false;
                if self.request.blueprint.is_aggregate() {
                    self.stats.zones_folded_zero_io += 1;
                }
                if resolved.falsified_dynamic.get(z).copied().unwrap_or(false) {
                    self.stats.zones_pruned_dynamic += 1;
                } else {
                    self.stats.zones_pruned_static += 1;
                }
            }
        }

        let mut index_narrowed: Option<RowSet> = None;
        let mut any_dyn_index = false;
        for (c_idx, idx_ev) in resolved.index_per_conjunct.iter().enumerate() {
            match idx_ev {
                IndexEvidence::Unknown => {}
                IndexEvidence::Candidates(cand) => {
                    if self
                        .conjunct_dyn_updates
                        .get(c_idx)
                        .and_then(Option::as_ref)
                        .is_some()
                    {
                        any_dyn_index = true;
                    }
                    let base = index_narrowed.unwrap_or_else(|| RowSet::from_range(0..total_rows));
                    index_narrowed = Some(base.intersect(cand));
                }
                IndexEvidence::Exact(exact) => {
                    if self
                        .conjunct_dyn_updates
                        .get(c_idx)
                        .and_then(Option::as_ref)
                        .is_some()
                    {
                        any_dyn_index = true;
                    }
                    let base = index_narrowed.unwrap_or_else(|| RowSet::from_range(0..total_rows));
                    index_narrowed = Some(base.intersect(exact));
                    if let Some(slot) = satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                }
            }
        }
        if let Some(idx_rows) = &index_narrowed {
            for (z, is_live) in zone_live.iter_mut().enumerate() {
                if *is_live
                    && let Some(r) = bounds.range(z)
                    && idx_rows.intersect(&RowSet::from_range(r)).is_empty()
                {
                    *is_live = false;
                    if self.request.blueprint.is_aggregate() {
                        self.stats.zones_folded_zero_io += 1;
                    }
                    if any_dyn_index {
                        self.stats.zones_pruned_dynamic += 1;
                    } else {
                        self.stats.zones_pruned_static += 1;
                    }
                }
            }
        }

        if zone_live.iter().all(|&b| !b) {
            self.flush_telemetry();
            self.output.mark_pruned(row_range);
            return Ok(());
        }

        if self.stats.zones_pruned_static + self.stats.zones_pruned_dynamic > prev_pruned {
            self.flush_telemetry();
        }

        let surviving_zone_ranges: Vec<Range<u64>> = (0..nzones)
            .filter(|&z| zone_live[z])
            .filter_map(|z| bounds.range(z))
            .collect();
        let mut live_rs = RowSet::from_ranges(surviving_zone_ranges);
        if let Some(idx_rows) = index_narrowed {
            live_rs = live_rs.intersect(&idx_rows);
        }
        if live_rs.is_empty() {
            self.output.mark_pruned(row_range);
            return Ok(());
        }

        for (c_idx, sat_mask_opt) in resolved.satisfied_per_conjunct.iter().enumerate() {
            if satisfaction
                .get(c_idx)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                continue;
            }
            let Some(sat_mask) = sat_mask_opt else {
                continue;
            };
            let live_zone_count = zone_live.iter().filter(|&&b| b).count();
            let mut sat_ranges = Vec::new();
            let mut sat_live_count = 0usize;
            for (z, &is_live) in zone_live.iter().enumerate() {
                if is_live && z < sat_mask.len() && sat_mask.value(z) {
                    sat_live_count += 1;
                    if let Some(r) = bounds.range(z) {
                        sat_ranges.push(r);
                    }
                }
            }
            if live_zone_count > 0 && sat_live_count == live_zone_count {
                satisfaction[c_idx] = ConjunctSatisfaction::All;
            } else if !sat_ranges.is_empty() {
                let sat_rs = RowSet::from_ranges(sat_ranges);
                satisfaction[c_idx].merge_satisfied(&sat_rs, &live_rs);
            }
        }

        // 3. Zero-I/O aggregate summaries on per-zone satisfied zones.
        if self.request.blueprint.is_aggregate()
            && data.preserves_physical_rows()
            && resolved
                .index_per_conjunct
                .iter()
                .all(|ev| matches!(ev, IndexEvidence::Unknown))
        {
            let zone_satisfied: Vec<bool> = (0..nzones)
                .map(|z| {
                    zone_live[z]
                        && crate::scan::ScanAggState::can_pushdown(
                            !self.has_unsatisfied_conjuncts(&satisfaction)
                                || (0..self.request.blueprint.conjuncts.len()).all(|c_idx| {
                                    satisfaction
                                        .get(c_idx)
                                        .is_some_and(ConjunctSatisfaction::is_all)
                                        || resolved
                                            .satisfied_per_conjunct
                                            .get(c_idx)
                                            .and_then(Option::as_ref)
                                            .is_some_and(|m| z < m.len() && m.value(z))
                                }),
                        )
                })
                .collect();

            if zone_satisfied.iter().any(|&b| b) {
                let live_mask = ZoneMask {
                    live: zone_satisfied.clone(),
                };
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);

                let bp = Arc::clone(&self.request.blueprint);
                let reqs = bp.aggregates();
                let per_agg_partials: Vec<Option<Vec<Option<Scalar>>>> = {
                    let mut fut = evidence.eval_aggregates(reqs, &live_mask, &mut io_cx);
                    match fut.as_mut().poll(&mut cx) {
                        Poll::Ready(Ok(batches)) if batches.len() == reqs.len() => batches
                            .into_iter()
                            .map(|s| (s.len() == nzones).then_some(s))
                            .collect(),
                        Poll::Ready(Err(e)) => return Err(e),
                        _ => vec![None; reqs.len()],
                    }
                };

                let mut fallback_rows = RowSet::empty();
                for z in 0..nzones {
                    if !zone_live[z] {
                        continue;
                    }
                    let all_ok = zone_satisfied[z]
                        && per_agg_partials.iter().all(|opt| {
                            opt.as_ref()
                                .and_then(|v| v.get(z))
                                .and_then(Option::as_ref)
                                .is_some()
                        });
                    if all_ok {
                        self.stats.zones_folded_zero_io += 1;
                        for (idx, opt) in per_agg_partials.iter().enumerate() {
                            if let Some(partial) =
                                opt.as_ref().and_then(|v| v.get(z)).and_then(Option::as_ref)
                            {
                                self.agg_state.fold_partial(idx, partial)?;
                            }
                        }
                    } else if let Some(r) = bounds.range(z) {
                        self.stats.zones_scanned_fallback += 1;
                        fallback_rows = fallback_rows.union(&RowSet::from_range(r));
                    }
                }
                self.flush_telemetry();

                if fallback_rows.is_empty() {
                    self.output.mark_pruned(row_range);
                    return Ok(());
                }
                self.push_sliced_leases(
                    row_range,
                    &data,
                    fallback_rows,
                    &satisfaction,
                    &retained_evidence,
                )?;
                return Ok(());
            } else {
                let live_cnt = zone_live.iter().filter(|&&b| b).count() as u64;
                if live_cnt > 0 {
                    self.stats.zones_scanned_fallback += live_cnt;
                    self.flush_telemetry();
                }
            }
        }

        // 3b. Zero-I/O constant-zone folding for single-key `Emit::GroupBy` (`GROUP BY` / `DISTINCT`).
        if let crate::plan::Emit::GroupBy { keys, aggs } = self.request.blueprint.emit.clone()
            && keys.len() == 1
            && !keys[0].dtype().is_float()
            && data.preserves_physical_rows()
            && resolved
                .index_per_conjunct
                .iter()
                .all(|ev| matches!(ev, IndexEvidence::Unknown))
        {
            let key_expr = &keys[0];
            let zone_satisfied: Vec<bool> = (0..nzones)
                .map(|z| {
                    zone_live[z]
                        && crate::scan::ScanAggState::can_pushdown(
                            !self.has_unsatisfied_conjuncts(&satisfaction)
                                || (0..self.request.blueprint.conjuncts.len()).all(|c_idx| {
                                    satisfaction
                                        .get(c_idx)
                                        .is_some_and(ConjunctSatisfaction::is_all)
                                        || resolved
                                            .satisfied_per_conjunct
                                            .get(c_idx)
                                            .and_then(Option::as_ref)
                                            .is_some_and(|m| z < m.len() && m.value(z))
                                }),
                        )
                })
                .collect();

            let can_try_fold = zone_satisfied.iter().any(|&b| b)
                && (self.output.order_buffer().is_none()
                    || (0..nzones).all(|z| !zone_live[z] || zone_satisfied[z]));

            if can_try_fold {
                let live_mask = ZoneMask {
                    live: zone_satisfied.clone(),
                };
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);

                static MIN_FN: std::sync::LazyLock<vortex_array::aggregate_fn::AggregateFnRef> =
                    std::sync::LazyLock::new(|| Min.bind(NumericalAggregateOpts::default()));
                static MAX_FN: std::sync::LazyLock<vortex_array::aggregate_fn::AggregateFnRef> =
                    std::sync::LazyLock::new(|| Max.bind(NumericalAggregateOpts::default()));
                static COUNT_FN: std::sync::LazyLock<vortex_array::aggregate_fn::AggregateFnRef> =
                    std::sync::LazyLock::new(|| Count.bind(NumericalAggregateOpts::default()));
                let min_req = AggRequest::expr(key_expr.clone(), MIN_FN.clone());
                let max_req = AggRequest::expr(key_expr.clone(), MAX_FN.clone());
                let cnt_req = AggRequest::expr(key_expr.clone(), COUNT_FN.clone());

                let mut all_reqs = Vec::with_capacity(3 + aggs.len());
                all_reqs.push(min_req);
                all_reqs.push(max_req);
                all_reqs.push(cnt_req);
                all_reqs.extend(aggs.iter().cloned());

                let mut batched = {
                    let mut fut = evidence.eval_aggregates(&all_reqs, &live_mask, &mut io_cx);
                    match fut.as_mut().poll(&mut cx) {
                        Poll::Ready(Ok(batches)) if batches.len() == all_reqs.len() => batches
                            .into_iter()
                            .map(|s| (s.len() == nzones).then_some(s))
                            .collect::<Vec<_>>(),
                        Poll::Ready(Err(e)) => return Err(e),
                        _ => vec![None; all_reqs.len()],
                    }
                };
                let mut iter = batched.drain(..);
                let min_vals = iter.next().flatten();
                let max_vals = iter.next().flatten();
                let cnt_vals = iter.next().flatten();
                let per_agg_partials: Vec<Option<Vec<Option<Scalar>>>> = iter.collect();

                let mut folded_rows = Vec::new();
                let mut fallback_rows = RowSet::empty();
                for z in 0..nzones {
                    if !zone_live[z] {
                        continue;
                    }
                    let Some(zr) = bounds.range(z) else {
                        continue;
                    };
                    let zrows = zr.end.saturating_sub(zr.start);
                    let mut folded_this_zone = None;
                    if zone_satisfied[z] && zrows > 0 {
                        let key_nc = cnt_vals
                            .as_ref()
                            .and_then(|v| v.get(z))
                            .and_then(Option::as_ref)
                            .and_then(Scalar::as_primitive_opt)
                            .and_then(|p| p.as_::<u64>())
                            .and_then(|c| zrows.checked_sub(c))
                            .or_else(|| (!key_expr.dtype().is_nullable()).then_some(0));
                        let key_min = min_vals
                            .as_ref()
                            .and_then(|v| v.get(z))
                            .and_then(Option::as_ref);
                        let key_max = max_vals
                            .as_ref()
                            .and_then(|v| v.get(z))
                            .and_then(Option::as_ref);
                        let zone_partials: Vec<Option<Scalar>> = per_agg_partials
                            .iter()
                            .map(|opt| opt.as_ref().and_then(|v| v.get(z)).cloned().flatten())
                            .collect();
                        if let Some(fin_aggs) = finalize_zone_agg_partials(&aggs, &zone_partials)? {
                            folded_this_zone = try_fold_constant_zone_group(
                                zrows,
                                key_min,
                                key_max,
                                key_nc,
                                key_expr.dtype(),
                                &fin_aggs,
                            );
                        }
                    }
                    if let Some(row) = folded_this_zone {
                        folded_rows.push(row);
                    } else {
                        fallback_rows = fallback_rows.union(&RowSet::from_range(zr));
                    }
                }

                if !folded_rows.is_empty()
                    && (self.output.order_buffer().is_none() || fallback_rows.is_empty())
                {
                    let batch =
                        build_zone_folded_group_batch(key_expr.dtype(), &aggs, &folded_rows)?;
                    if fallback_rows.is_empty() {
                        self.stage_folded_batch(row_range, None, batch)?;
                        return Ok(());
                    }
                    self.push_ready_batch(batch);
                    self.push_sliced_leases(
                        row_range,
                        &data,
                        fallback_rows,
                        &satisfaction,
                        &retained_evidence,
                    )?;
                    return Ok(());
                }
            }
        }

        // 4. Advisory best-first zone scheduling (`PriorityOrder`) for `OrderMode::Unordered`:
        // when `>= 2` surviving zones meet `min_zone_rows` and `eval_aggregate` resolves from
        // in-memory zone stats without extra I/O, push zones best-first onto `Frontier`.
        if self.output.order_buffer().is_none()
            && let Some(po) = self.priority_order.clone()
        {
            let surviving_zones: Vec<usize> = (0..nzones).filter(|&z| zone_live[z]).collect();
            let avg_zone_rows = total_rows / u64::try_from(nzones.max(1)).unwrap_or(1);
            if surviving_zones.len() >= 2 && avg_zone_rows >= po.min_zone_rows {
                let live_mask = ZoneMask {
                    live: zone_live.clone(),
                };
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);
                let req = po.agg_request();
                let mut fut = evidence.eval_aggregate(&req, &live_mask, &mut io_cx);
                let poll_res = fut.as_mut().poll(&mut cx);
                drop(fut);
                if let Poll::Ready(Ok(vals)) = poll_res
                    && vals.len() == nzones
                    && surviving_zones
                        .iter()
                        .any(|&z| vals[z].as_ref().is_some_and(|s| !s.is_null()))
                {
                    let mut ordered_zones = surviving_zones;
                    ordered_zones.sort_by(|&a, &b| {
                        PriorityOrder::compare_scalars(
                            vals[a].as_ref(),
                            vals[b].as_ref(),
                            po.descending,
                        )
                    });
                    // `Frontier::push_lease` pushes to the front (LIFO), so push in reverse order
                    // so the best-scoring zone is claimed first.
                    for z in ordered_zones.into_iter().rev() {
                        if let Some(zr) = bounds.range(z) {
                            let z_live = live_rs.intersect(&RowSet::from_range(zr));
                            if !z_live.is_empty() {
                                self.push_sliced_leases(
                                    row_range.clone(),
                                    &data,
                                    z_live,
                                    &satisfaction,
                                    &retained_evidence,
                                )?;
                            }
                        }
                    }
                    return Ok(());
                }
            }
        }

        // 5. Reverse-scan multi-zone `Plan::Indexed`: emit zones back-to-front with exact
        //    reversed `OrderBuffer` ranges while keeping `data` and `live_rs` in original coords.
        if self.output.is_reverse_rows() && bounds.len() > 1 {
            if matches!(data.as_ref(), Plan::Concat { .. } | Plan::Sequence(_)) {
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
                && !self.request.blueprint.is_unnest()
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

        // 6. Push sliced `Lease`s whenever rows were narrowed OR any conjunct is partially satisfied!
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

    /// Returns `true` if evaluating single-path `Plan::Indexed` evidence for `c_idx` can either
    /// falsify or satisfy zones under `any_ancestor_nullable`.
    ///
    /// When an enclosing `Plan::Struct` along the path is nullable (`any_ancestor_nullable == true`),
    /// `satisfy` is always suppressed and `falsify`/`eval_index` are suppressed whenever a `NULL`
    /// leaf can satisfy the predicate (`null_can_satisfy == true`, e.g. `IS NULL`).
    pub(super) fn can_use_path_evidence(
        &mut self,
        c_idx: usize,
        any_ancestor_nullable: bool,
    ) -> bool {
        if !any_ancestor_nullable {
            return true;
        }
        self.refresh_all_dynamic_proofs();
        if let Some(dp) = self.conjunct_dyn_proofs.get(c_idx).and_then(Option::as_ref) {
            return !dp.single_path_null_can_satisfy;
        }
        !self.request.blueprint.conjuncts[c_idx].single_path_null_can_satisfy
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn try_eval_evidence_sync(
        &mut self,
        evidence: &Arc<dyn EvidenceSource>,
        data: &Plan,
        bounds: &ZoneBounds,
        row_range: Range<u64>,
        live_rows: &RowSet,
        satisfaction: &[ConjunctSatisfaction],
        only_conjunct: Option<(usize, bool)>,
    ) -> Option<VortexResult<ResolvedEvidence>> {
        self.refresh_all_dynamic_proofs();
        let nzones = bounds.len();
        let n_conj = self.request.blueprint.conjuncts.len();
        let mut falsified_zones = vec![false; nzones];
        let mut falsified_dynamic = vec![false; nzones];
        let mut satisfied_per_conjunct = vec![None; n_conj];
        let mut index_per_conjunct = vec![IndexEvidence::Unknown; n_conj];

        let waker = Waker::noop();
        let mut task_cx = Context::from_waker(waker);

        for c_idx in 0..n_conj {
            if only_conjunct.is_some_and(|(only, _)| only != c_idx) {
                continue;
            }
            if satisfaction
                .get(c_idx)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                continue;
            }
            let conj = &self.request.blueprint.conjuncts[c_idx];
            let dyn_proof = self.conjunct_dyn_proofs.get(c_idx).and_then(Option::as_ref);
            let is_dynamic = dyn_proof.is_some();
            let (eval_expr, falsify_opt, satisfy_opt, roi_cols, allow_index) =
                if let Some((_, any_ancestor_nullable)) = only_conjunct {
                    if let Some(dp) = dyn_proof {
                        let Some(path_expr) = dp.single_path_snap_eval.clone() else {
                            continue;
                        };
                        let allow_falsify =
                            !any_ancestor_nullable || !dp.single_path_null_can_satisfy;
                        (
                            path_expr,
                            allow_falsify
                                .then(|| dp.single_path_falsify.clone())
                                .flatten(),
                            None,
                            ColMask::all(),
                            allow_falsify,
                        )
                    } else {
                        let Some((_, path_expr)) = &conj.single_path_expr else {
                            continue;
                        };
                        let allow_falsify =
                            !any_ancestor_nullable || !conj.single_path_null_can_satisfy;
                        let allow_satisfy = !any_ancestor_nullable;
                        (
                            path_expr.clone(),
                            allow_falsify
                                .then(|| conj.single_path_falsify.clone())
                                .flatten(),
                            allow_satisfy
                                .then(|| conj.single_path_satisfy.clone())
                                .flatten(),
                            ColMask::all(),
                            allow_falsify,
                        )
                    }
                } else if let Some(dp) = dyn_proof {
                    (
                        dp.snap_eval.clone(),
                        dp.falsify_proof.clone(),
                        None,
                        conj.filter_cols.clone(),
                        true,
                    )
                } else {
                    (
                        conj.eval.clone(),
                        conj.falsify_proof.clone(),
                        conj.satisfy_proof.clone(),
                        conj.filter_cols.clone(),
                        true,
                    )
                };

            if let Some(proof) = &falsify_opt {
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                match EvidenceEvaluator::eval_compiled_proof_now(
                    proof,
                    evidence.as_ref(),
                    bounds,
                    &mut io_cx,
                    &mut self.exec_ctx,
                ) {
                    Some(Ok(mask)) => {
                        for (z, f_slot) in falsified_zones
                            .iter_mut()
                            .enumerate()
                            .take(nzones.min(mask.len()))
                        {
                            if mask.value(z) && !*f_slot {
                                *f_slot = true;
                                if is_dynamic {
                                    falsified_dynamic[z] = true;
                                }
                            }
                        }
                        if falsified_zones.iter().all(|&b| b) {
                            return Some(Ok(ResolvedEvidence {
                                falsified_zones,
                                falsified_dynamic,
                                satisfied_per_conjunct,
                                index_per_conjunct,
                            }));
                        }
                    }
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                }
            }

            if let Some(proof) = &satisfy_opt {
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                match EvidenceEvaluator::eval_compiled_proof_now(
                    proof,
                    evidence.as_ref(),
                    bounds,
                    &mut io_cx,
                    &mut self.exec_ctx,
                ) {
                    Some(Ok(mask)) => satisfied_per_conjunct[c_idx] = Some(mask),
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                }
            }

            let downgrade_exact_index = only_conjunct.is_some_and(|(_, anc_null)| anc_null);
            if allow_index {
                let prepared_opt = self.get_or_prepare_index(evidence, c_idx);
                if let Some((cost, prepared)) = prepared_opt {
                    if self.passes_index_cost_roi_gate(cost, data, None, live_rows, &roi_cols) {
                        if cost != EvidenceCost::InMemory {
                            return None;
                        }
                        let mut io_cx =
                            IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                        let mut fut = prepared.eval(row_range.clone(), &mut io_cx);
                        match fut.as_mut().poll(&mut task_cx) {
                            Poll::Ready(Ok(ev)) => {
                                index_per_conjunct[c_idx] = match ev {
                                    IndexEvidence::Exact(rows) if downgrade_exact_index => {
                                        IndexEvidence::Candidates(rows)
                                    }
                                    other => other,
                                };
                            }
                            Poll::Ready(Err(e)) => return Some(Err(e)),
                            Poll::Pending => return None,
                        }
                    }
                } else if self.passes_eval_index_roi_gate(
                    evidence.as_ref(),
                    &eval_expr,
                    data,
                    live_rows,
                    &roi_cols,
                ) {
                    if evidence.index_cost(&eval_expr) != Some(EvidenceCost::InMemory) {
                        return None;
                    }
                    let mut io_cx =
                        IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                    let mut fut = evidence.eval_index(&eval_expr, row_range.clone(), &mut io_cx);
                    match fut.as_mut().poll(&mut task_cx) {
                        Poll::Ready(Ok(ev)) => {
                            index_per_conjunct[c_idx] = match ev {
                                IndexEvidence::Exact(rows) if downgrade_exact_index => {
                                    IndexEvidence::Candidates(rows)
                                }
                                other => other,
                            };
                        }
                        Poll::Ready(Err(e)) => return Some(Err(e)),
                        Poll::Pending => return None,
                    }
                }
            }
        }

        Some(Ok(ResolvedEvidence {
            falsified_zones,
            falsified_dynamic,
            satisfied_per_conjunct,
            index_per_conjunct,
        }))
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn spawn_evidence_task(
        &mut self,
        evidence: Arc<dyn EvidenceSource>,
        data: &Plan,
        bounds: &ZoneBounds,
        row_range: Range<u64>,
        live_rows: &RowSet,
        satisfaction: &[ConjunctSatisfaction],
        only_conjunct: Option<(usize, bool)>,
    ) -> PinnedNodeFuture<dyn EvidenceSource, EvidenceTaskArgs, VortexResult<ResolvedEvidence>>
    {
        self.refresh_all_dynamic_proofs();
        let blueprint = Arc::clone(&self.request.blueprint);
        let mut conj_specs = Vec::with_capacity(blueprint.conjuncts.len());
        for (c_idx, conj) in blueprint.conjuncts.iter().enumerate() {
            let skip = only_conjunct.is_some_and(|(only, _)| only != c_idx)
                || satisfaction
                    .get(c_idx)
                    .is_some_and(ConjunctSatisfaction::is_all);
            let roi_cols = if only_conjunct.is_some() {
                ColMask::all()
            } else {
                conj.filter_cols.clone()
            };
            let prepared_opt = (!skip)
                .then(|| self.get_or_prepare_index(&evidence, c_idx))
                .flatten();
            let dyn_proof = self.conjunct_dyn_proofs.get(c_idx).and_then(Option::as_ref);
            let eval_for_roi = if only_conjunct.is_some() {
                dyn_proof
                    .and_then(|dp| dp.single_path_snap_eval.as_ref())
                    .or_else(|| conj.single_path_expr.as_ref().map(|(_, pe)| pe))
            } else {
                dyn_proof.map(|dp| &dp.snap_eval).or(Some(&conj.eval))
            };
            let (run_idx, prepared_idx) = if let Some((cost, prepared)) = prepared_opt {
                let passes =
                    self.passes_index_cost_roi_gate(cost, data, None, live_rows, &roi_cols);
                (passes, passes.then_some(prepared))
            } else {
                let passes = !skip
                    && eval_for_roi.is_some_and(|pred| {
                        self.passes_eval_index_roi_gate(
                            evidence.as_ref(),
                            pred,
                            data,
                            live_rows,
                            &roi_cols,
                        )
                    });
                (passes, None)
            };
            let is_dynamic = dyn_proof.is_some();
            let skipped_spec = || EvidenceConjunctSpec {
                eval_expr: conj.eval.clone(),
                falsify_opt: None,
                satisfy_opt: None,
                skip: true,
                run_idx: false,
                prepared_idx: None,
                downgrade_exact_index: false,
                is_dynamic: false,
            };
            if let Some((_, any_ancestor_nullable)) = only_conjunct {
                if !skip {
                    if let Some(dp) = dyn_proof {
                        if let Some(path_expr) = &dp.single_path_snap_eval {
                            let allow_falsify =
                                !any_ancestor_nullable || !dp.single_path_null_can_satisfy;
                            conj_specs.push(EvidenceConjunctSpec {
                                eval_expr: path_expr.clone(),
                                falsify_opt: allow_falsify
                                    .then(|| dp.single_path_falsify.clone())
                                    .flatten(),
                                satisfy_opt: None,
                                skip,
                                run_idx: run_idx && allow_falsify,
                                prepared_idx: allow_falsify.then_some(prepared_idx).flatten(),
                                downgrade_exact_index: any_ancestor_nullable,
                                is_dynamic: true,
                            });
                        } else {
                            conj_specs.push(skipped_spec());
                        }
                    } else if let Some((_, path_expr)) = &conj.single_path_expr {
                        let allow_falsify =
                            !any_ancestor_nullable || !conj.single_path_null_can_satisfy;
                        let allow_satisfy = !any_ancestor_nullable;
                        conj_specs.push(EvidenceConjunctSpec {
                            eval_expr: path_expr.clone(),
                            falsify_opt: allow_falsify
                                .then(|| conj.single_path_falsify.clone())
                                .flatten(),
                            satisfy_opt: allow_satisfy
                                .then(|| conj.single_path_satisfy.clone())
                                .flatten(),
                            skip,
                            run_idx: run_idx && allow_falsify,
                            prepared_idx: allow_falsify.then_some(prepared_idx).flatten(),
                            downgrade_exact_index: any_ancestor_nullable,
                            is_dynamic: false,
                        });
                    } else {
                        conj_specs.push(skipped_spec());
                    }
                } else {
                    conj_specs.push(skipped_spec());
                }
            } else if let Some(dp) = dyn_proof {
                conj_specs.push(EvidenceConjunctSpec {
                    eval_expr: dp.snap_eval.clone(),
                    falsify_opt: dp.falsify_proof.clone(),
                    satisfy_opt: None,
                    skip,
                    run_idx,
                    prepared_idx,
                    downgrade_exact_index: false,
                    is_dynamic: true,
                });
            } else {
                conj_specs.push(EvidenceConjunctSpec {
                    eval_expr: conj.eval.clone(),
                    falsify_opt: conj.falsify_proof.clone(),
                    satisfy_opt: conj.satisfy_proof.clone(),
                    skip,
                    run_idx,
                    prepared_idx,
                    downgrade_exact_index: false,
                    is_dynamic,
                });
            }
        }

        let args = EvidenceTaskArgs {
            bounds: bounds.clone(),
            row_range,
            conjuncts: conj_specs,
            session: self.session.clone(),
        };

        PinnedNodeFuture::new(evidence, args, &self.scheduler, |src, a, io_cx| {
            Box::pin(async move {
                let nzones = a.bounds.len();
                let n_conj = a.conjuncts.len();
                let mut falsified_zones = vec![false; nzones];
                let mut falsified_dynamic = vec![false; nzones];
                let mut satisfied_per_conjunct = vec![None; n_conj];
                let mut index_per_conjunct = vec![IndexEvidence::Unknown; n_conj];
                let mut exec_ctx = ExecutionCtx::new(a.session.clone());

                for (c_idx, spec) in a.conjuncts.iter().enumerate() {
                    if spec.skip {
                        continue;
                    }
                    if let Some(proof) = &spec.falsify_opt {
                        let mask = EvidenceEvaluator::eval_compiled_proof(
                            proof,
                            src,
                            &a.bounds,
                            io_cx,
                            &mut exec_ctx,
                        )
                        .await?;
                        for (z, f_slot) in falsified_zones
                            .iter_mut()
                            .enumerate()
                            .take(nzones.min(mask.len()))
                        {
                            if mask.value(z) && !*f_slot {
                                *f_slot = true;
                                if spec.is_dynamic {
                                    falsified_dynamic[z] = true;
                                }
                            }
                        }
                        if falsified_zones.iter().all(|&b| b) {
                            return Ok(ResolvedEvidence {
                                falsified_zones,
                                falsified_dynamic,
                                satisfied_per_conjunct,
                                index_per_conjunct,
                            });
                        }
                    }
                    if let Some(proof) = &spec.satisfy_opt {
                        let mask = EvidenceEvaluator::eval_compiled_proof(
                            proof,
                            src,
                            &a.bounds,
                            io_cx,
                            &mut exec_ctx,
                        )
                        .await?;
                        satisfied_per_conjunct[c_idx] = Some(mask);
                    }
                    if spec.run_idx {
                        let ev = if let Some(prepared) = &spec.prepared_idx {
                            prepared.eval(a.row_range.clone(), io_cx).await?
                        } else {
                            src.eval_index(&spec.eval_expr, a.row_range.clone(), io_cx)
                                .await?
                        };
                        index_per_conjunct[c_idx] = match ev {
                            IndexEvidence::Exact(rows) if spec.downgrade_exact_index => {
                                IndexEvidence::Candidates(rows)
                            }
                            other => other,
                        };
                    }
                }

                Ok(ResolvedEvidence {
                    falsified_zones,
                    falsified_dynamic,
                    satisfied_per_conjunct,
                    index_per_conjunct,
                })
            })
        })
    }

    pub(super) fn poll_pending_evidence_slot(
        &mut self,
        mut pending: PendingEvidence,
        est_bytes: usize,
    ) -> VortexResult<bool> {
        let waker = Waker::from(Arc::clone(&self.wake_bridge));
        let mut cx = Context::from_waker(&waker);

        match &mut pending {
            PendingEvidence::PreFilterWave {
                state,
                active_rows,
                tasks,
                ..
            } => {
                let mut idx = 0;
                let mut any_done = false;
                while idx < tasks.len() {
                    match tasks[idx].task.poll(&mut cx) {
                        Poll::Pending => idx += 1,
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Ready(Ok(resolved)) => {
                            any_done = true;
                            let done = tasks.swap_remove(idx);
                            if !self.apply_column_evidence(
                                done.c_idx,
                                &done.bounds,
                                resolved,
                                active_rows,
                                &mut state.satisfaction,
                            ) {
                                return Ok(true);
                            }
                        }
                    }
                }
                if tasks.is_empty() {
                    let PendingEvidence::PreFilterWave {
                        state,
                        order,
                        active_rows,
                        ..
                    } = pending
                    else {
                        vortex_error::vortex_bail!("PendingEvidence variant mismatch");
                    };
                    self.advance_filter_step(
                        state,
                        order,
                        0,
                        active_rows,
                        &ReadBuffers::empty(),
                        false,
                    )?;
                    return Ok(true);
                }
                self.slots
                    .push(PipelineSlot::PendingEvidence { pending, est_bytes });
                Ok(any_done)
            }
            PendingEvidence::Scout { task, .. } | PendingEvidence::Column { task, .. } => {
                match task.poll(&mut cx) {
                    Poll::Pending => {
                        self.slots
                            .push(PipelineSlot::PendingEvidence { pending, est_bytes });
                        Ok(false)
                    }
                    Poll::Ready(Err(e)) => {
                        if matches!(pending, PendingEvidence::Scout { .. }) {
                            self.frontier.finish_scout();
                        }
                        Err(e)
                    }
                    Poll::Ready(Ok(resolved)) => match pending {
                        PendingEvidence::Scout {
                            row_range,
                            data,
                            evidence,
                            satisfaction,
                            retained_evidence,
                            bounds,
                            ..
                        } => {
                            let res = self.finish_scout_indexed(
                                row_range,
                                data,
                                evidence,
                                satisfaction,
                                retained_evidence,
                                &bounds,
                                resolved,
                            );
                            self.frontier.finish_scout();
                            res?;
                            Ok(true)
                        }
                        PendingEvidence::Column {
                            mut state,
                            order,
                            step,
                            mut active_rows,
                            carried_bufs,
                            bounds,
                            ..
                        } => {
                            let c_idx = order[step];
                            if !self.apply_column_evidence(
                                c_idx,
                                &bounds,
                                resolved,
                                &mut active_rows,
                                &mut state.satisfaction,
                            ) {
                                return Ok(true);
                            }
                            self.advance_filter_step(
                                state,
                                order,
                                step,
                                active_rows,
                                &carried_bufs,
                                false,
                            )?;
                            Ok(true)
                        }
                        PendingEvidence::PreFilterWave { .. } => {
                            vortex_bail!("PendingEvidence variant mismatch")
                        }
                    },
                }
            }
        }
    }

    fn estimate_scout_index_bytes(&mut self, evidence: &dyn EvidenceSource) -> usize {
        self.refresh_all_dynamic_proofs();
        let mut total = 0usize;
        for (c_idx, conj) in self.request.blueprint.conjuncts.iter().enumerate() {
            let eval_expr = self
                .conjunct_dyn_proofs
                .get(c_idx)
                .and_then(Option::as_ref)
                .map_or(&conj.eval, |dp| &dp.snap_eval);
            if let Some(EvidenceCost::IoIndex { estimated_bytes }) = evidence.index_cost(eval_expr)
            {
                total = total.saturating_add(estimated_bytes);
            }
        }
        total
    }

    pub(super) fn passes_eval_index_roi_gate(
        &self,
        evidence: &dyn EvidenceSource,
        predicate: &BoundExpression,
        data: &Plan,
        live_rows: &RowSet,
        filter_cols: &ColMask,
    ) -> bool {
        self.passes_eval_index_roi_gate_with_fallback(
            evidence,
            predicate,
            data,
            None,
            live_rows,
            filter_cols,
        )
    }

    pub(super) fn passes_eval_index_roi_gate_with_fallback(
        &self,
        evidence: &dyn EvidenceSource,
        predicate: &BoundExpression,
        data: &Plan,
        fallback_plan: Option<&Plan>,
        live_rows: &RowSet,
        filter_cols: &ColMask,
    ) -> bool {
        let Some(cost) = evidence.index_cost(predicate) else {
            return false;
        };
        self.passes_index_cost_roi_gate(cost, data, fallback_plan, live_rows, filter_cols)
    }

    pub(super) fn passes_index_cost_roi_gate(
        &self,
        cost: EvidenceCost,
        data: &Plan,
        fallback_plan: Option<&Plan>,
        live_rows: &RowSet,
        filter_cols: &ColMask,
    ) -> bool {
        match cost {
            EvidenceCost::InMemory => true,
            EvidenceCost::IoIndex { estimated_bytes } => {
                let est_leaf_bytes = self.estimate_leaf_bytes(data, live_rows, filter_cols);
                if est_leaf_bytes == 0 {
                    return false;
                }
                if (estimated_bytes as f64) > (est_leaf_bytes as f64) * IO_INDEX_MAX_COST_RATIO {
                    return false;
                }
                let is_object_store = WindowedPlan::discover_single_object(data)
                    .or_else(|| fallback_plan.and_then(WindowedPlan::discover_single_object))
                    .and_then(|oid| self.scheduler.latency_profile(oid))
                    .is_some_and(|p| p.is_high_latency());
                !is_object_store || est_leaf_bytes >= OBJECT_STORE_MIN_LEAF_BYTES_FOR_IO_INDEX
            }
        }
    }

    pub(super) fn estimate_leaf_bytes(
        &self,
        data: &Plan,
        live_rows: &RowSet,
        filter_cols: &ColMask,
    ) -> u64 {
        let mut reqs = Vec::new();
        let empty_state = LeaseState::new(
            Lease::new(
                0..0,
                RowSet::empty(),
                Arc::new(Plan::Concat {
                    row_count: 0,
                    dtype: DType::Null,
                    children: Vec::new(),
                }),
            ),
            SatisfactionVec::new(),
        );
        if empty_state
            .collect_reads_masked(
                &self.request.blueprint,
                data,
                live_rows,
                filter_cols,
                &mut reqs,
            )
            .is_ok()
            && !reqs.is_empty()
        {
            let mut seen = FxHashSet::default();
            let mut total = 0_u64;
            for r in reqs {
                if seen.insert(r.target) {
                    let len = match r.target.read {
                        ByteRead::Range { len, .. } | ByteRead::Suffix { len } => u64::from(len),
                    };
                    total = total.saturating_add(len);
                }
            }
            if total > 0 {
                return total;
            }
        }
        let elem_bytes = Self::leaf_row_elem_bytes(data, filter_cols);
        live_rows.len().saturating_mul(elem_bytes)
    }

    pub(super) fn leaf_row_elem_bytes(data: &Plan, filter_cols: &ColMask) -> u64 {
        match data {
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::leaf_row_elem_bytes(data, filter_cols)
            }
            Plan::Dict { codes, .. } => Self::dtype_elem_bytes(&WindowedPlan::dtype(codes)),
            _ => match plan_dtype(data) {
                Some(DType::Struct(sf, _)) => {
                    let masks = filter_cols.to_field_masks(data.dtype());
                    let indices = FieldMaskOps::resolve_struct_indices(data.dtype(), &masks);
                    indices
                        .into_iter()
                        .filter_map(|idx| sf.field_by_index(idx))
                        .map(|dt| Self::dtype_elem_bytes(&dt))
                        .sum::<u64>()
                        .max(1)
                }
                Some(dt) => Self::dtype_elem_bytes(dt),
                None => 4,
            },
        }
    }

    pub(super) fn dtype_elem_bytes(dt: &DType) -> u64 {
        match dt {
            DType::Bool(_) => 1,
            DType::Primitive(pt, _) => u64::try_from(pt.byte_width()).unwrap_or(8),
            DType::Utf8(_) | DType::Binary(_) => 16,
            DType::Decimal(d, _) => {
                if d.precision() <= 18 {
                    8
                } else {
                    16
                }
            }
            DType::FixedSizeBinary(sz, _) => u64::from(*sz),
            DType::FixedSizeList(elem, sz, _) => {
                Self::dtype_elem_bytes(elem).saturating_mul(u64::from(*sz))
            }
            DType::Extension(ext) => Self::dtype_elem_bytes(ext.storage_dtype()),
            _ => 8,
        }
    }

    pub(super) fn apply_column_evidence(
        &mut self,
        c_idx: usize,
        bounds: &ZoneBounds,
        resolved: ResolvedEvidence,
        active_rows: &mut RowSet,
        satisfaction: &mut SatisfactionVec,
    ) -> bool {
        let nzones = bounds.len();
        let mut falsified_ranges = Vec::new();
        let is_dyn = self
            .conjunct_dyn_updates
            .get(c_idx)
            .and_then(Option::as_ref)
            .is_some();
        let prev_pruned = self.stats.zones_pruned_static + self.stats.zones_pruned_dynamic;
        for (z, &falsified) in resolved.falsified_zones.iter().enumerate().take(nzones) {
            if falsified
                && let Some(r) = bounds.range(z)
                && !active_rows
                    .intersect(&RowSet::from_range(r.clone()))
                    .is_empty()
            {
                falsified_ranges.push(r);
                if is_dyn || resolved.falsified_dynamic.get(z).copied().unwrap_or(false) {
                    self.stats.zones_pruned_dynamic += 1;
                } else {
                    self.stats.zones_pruned_static += 1;
                }
            }
        }
        if self.stats.zones_pruned_static + self.stats.zones_pruned_dynamic > prev_pruned {
            self.flush_telemetry();
        }
        if !falsified_ranges.is_empty() {
            *active_rows = active_rows.difference(&RowSet::from_ranges(falsified_ranges));
            if active_rows.is_empty() {
                if is_dyn {
                    let cur_gen = self.conjunct_dyn_gen(c_idx);
                    self.ewma.record(c_idx, 0, 100, 0);
                    self.ewma.record_dynamic_selectivity(c_idx, cur_gen, 0);
                }
                return false;
            }
        }

        if let Some(idx_ev) = resolved.index_per_conjunct.get(c_idx) {
            match idx_ev {
                IndexEvidence::Unknown => {}
                IndexEvidence::Candidates(cand) => {
                    let before = active_rows.clone();
                    *active_rows = active_rows.intersect(cand);
                    if *active_rows != before {
                        let mut newly_dead = 0_u64;
                        for z in 0..nzones {
                            if let Some(r) = bounds.range(z) {
                                let rs = RowSet::from_range(r);
                                if !before.intersect(&rs).is_empty()
                                    && active_rows.intersect(&rs).is_empty()
                                {
                                    newly_dead += 1;
                                }
                            }
                        }
                        if newly_dead > 0 {
                            if is_dyn {
                                self.stats.zones_pruned_dynamic += newly_dead;
                            } else {
                                self.stats.zones_pruned_static += newly_dead;
                            }
                            self.flush_telemetry();
                        }
                    }
                    if active_rows.is_empty() {
                        return false;
                    }
                }
                IndexEvidence::Exact(exact) => {
                    let before = active_rows.clone();
                    *active_rows = active_rows.intersect(exact);
                    if *active_rows != before {
                        let mut newly_dead = 0_u64;
                        for z in 0..nzones {
                            if let Some(r) = bounds.range(z) {
                                let rs = RowSet::from_range(r);
                                if !before.intersect(&rs).is_empty()
                                    && active_rows.intersect(&rs).is_empty()
                                {
                                    newly_dead += 1;
                                }
                            }
                        }
                        if newly_dead > 0 {
                            if is_dyn {
                                self.stats.zones_pruned_dynamic += newly_dead;
                            } else {
                                self.stats.zones_pruned_static += newly_dead;
                            }
                            self.flush_telemetry();
                        }
                    }
                    if active_rows.is_empty() {
                        return false;
                    }
                    if let Some(slot) = satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                    return true;
                }
            }
        }

        if let Some(Some(sat_mask)) = resolved.satisfied_per_conjunct.get(c_idx) {
            let mut sat_ranges = Vec::new();
            for z in 0..nzones.min(sat_mask.len()) {
                if sat_mask.value(z)
                    && let Some(r) = bounds.range(z)
                {
                    sat_ranges.push(r);
                }
            }
            if !sat_ranges.is_empty()
                && let Some(slot) = satisfaction.get_mut(c_idx)
            {
                slot.merge_satisfied(&RowSet::from_ranges(sat_ranges), active_rows);
            }
        }
        true
    }

    pub(super) fn push_sliced_leases(
        &mut self,
        row_range: Range<u64>,
        plan: &Arc<Plan>,
        live_rows: RowSet,
        satisfaction: &[ConjunctSatisfaction],
        retained_evidence: &LeaseEvidenceVec,
    ) -> VortexResult<()> {
        self.push_sliced_leases_with_deletes(
            row_range,
            plan,
            live_rows,
            satisfaction,
            retained_evidence,
            false,
        )
    }

    pub(super) fn push_sliced_leases_with_deletes(
        &mut self,
        row_range: Range<u64>,
        plan: &Arc<Plan>,
        live_rows: RowSet,
        satisfaction: &[ConjunctSatisfaction],
        retained_evidence: &LeaseEvidenceVec,
        has_opaque_deletes: bool,
    ) -> VortexResult<()> {
        if let Plan::Sequence(seq) = plan.as_ref() {
            if let RowSet::Indices(idxs) = &live_rows
                && seq.len() > 16
                && self.output.order_buffer().is_none()
            {
                let mut sub_leases: Vec<(Range<u64>, Arc<Plan>, RowSet, SatisfactionVec)> =
                    Vec::new();
                let mut pos = 0usize;
                while pos < idxs.len() {
                    let row = idxs[pos];
                    let Some(c_idx) = seq.child_index_at_row(row) else {
                        break;
                    };
                    let cr = seq.child_row_range(c_idx);
                    let chunk_start = cr.start;
                    let chunk_end = cr.end;
                    let child_len = chunk_end.saturating_sub(chunk_start);
                    let mut group_end = pos + 1;
                    while group_end < idxs.len() && idxs[group_end] < chunk_end {
                        group_end += 1;
                    }
                    let local: Vec<u64> = idxs[pos..group_end]
                        .iter()
                        .map(|&r| r - chunk_start)
                        .collect();
                    let shifted = RowSet::from_indices(local);
                    let sub_sat: SatisfactionVec = satisfaction
                        .iter()
                        .map(|s| s.slice_to_window(chunk_start, chunk_end, &shifted))
                        .collect();
                    let has_row_restriction = shifted.len() < child_len;
                    let runtime_query = if has_row_restriction
                        || !sub_sat.iter().all(ConjunctSatisfaction::is_none)
                        || self.has_any_dynamic_conjunct()
                    {
                        Some(self.lazy_scan_query(seq.dtype(), &sub_sat, has_row_restriction))
                    } else {
                        None
                    };
                    let sub_plan = seq.materialize(c_idx, runtime_query.as_deref())?;
                    let global_range = row_range.start.saturating_add(chunk_start)
                        ..row_range.start.saturating_add(chunk_end).min(row_range.end);
                    sub_leases.push((global_range, sub_plan, shifted, sub_sat));
                    pos = group_end;
                }
                for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases.into_iter().rev() {
                    self.push_sliced_leases_with_deletes(
                        sub_range,
                        &sub_plan,
                        sub_rows,
                        &sub_sat,
                        retained_evidence,
                        has_opaque_deletes,
                    )?;
                }
                return Ok(());
            }

            let reverse_rows = self.output.is_reverse_rows();
            let total_seq_rows = seq.row_count();
            let mut sub_leases: Vec<(Range<u64>, Arc<Plan>, RowSet, SatisfactionVec)> = Vec::new();
            for i in 0..seq.len() {
                let cr = seq.child_row_range(i);
                let offset = cr.start;
                let end = cr.end;
                let child_len = end.saturating_sub(offset);
                let global_range = if reverse_rows {
                    row_range
                        .start
                        .saturating_add(total_seq_rows.saturating_sub(end))
                        ..row_range
                            .start
                            .saturating_add(total_seq_rows.saturating_sub(offset))
                            .min(row_range.end)
                } else {
                    row_range.start.saturating_add(offset)
                        ..row_range.start.saturating_add(end).min(row_range.end)
                };
                let local_rows = live_rows.intersect(&RowSet::from_range(offset..end));
                if local_rows.is_empty() {
                    if global_range.start < global_range.end {
                        self.output.mark_pruned(global_range);
                    }
                } else {
                    let shifted = local_rows.shifted_back(offset);
                    let sub_sat: SatisfactionVec = satisfaction
                        .iter()
                        .map(|s| s.slice_to_window(offset, end, &shifted))
                        .collect();
                    let has_row_restriction = shifted.len() < child_len;
                    let runtime_query = if has_row_restriction
                        || !sub_sat.iter().all(ConjunctSatisfaction::is_none)
                        || self.has_any_dynamic_conjunct()
                    {
                        Some(self.lazy_scan_query(seq.dtype(), &sub_sat, has_row_restriction))
                    } else {
                        None
                    };
                    let child = seq.materialize(i, runtime_query.as_deref())?;
                    sub_leases.push((global_range, child, shifted, sub_sat));
                }
            }
            if reverse_rows {
                for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases {
                    self.push_sliced_leases(
                        sub_range,
                        &sub_plan,
                        sub_rows,
                        &sub_sat,
                        retained_evidence,
                    )?;
                }
            } else {
                for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases.into_iter().rev() {
                    self.push_sliced_leases(
                        sub_range,
                        &sub_plan,
                        sub_rows,
                        &sub_sat,
                        retained_evidence,
                    )?;
                }
            }
            return Ok(());
        }

        if let Plan::Concat { children, .. } = plan.as_ref() {
            // Fast path for sparse point-row selections (`RowSet::Indices`) on multi-chunk plans:
            // binary-search cumulative chunk ends in O(K log C) instead of intersecting every chunk.
            if let RowSet::Indices(idxs) = &live_rows
                && children.len() > 16
                && self.output.order_buffer().is_none()
            {
                let mut ends = Vec::with_capacity(children.len());
                let mut off = 0_u64;
                for child in children {
                    off = off.saturating_add(child.row_count());
                    ends.push(off);
                }
                let mut sub_leases: Vec<(Range<u64>, Arc<Plan>, RowSet, SatisfactionVec)> =
                    Vec::new();
                let mut pos = 0usize;
                while pos < idxs.len() {
                    let row = idxs[pos];
                    let c_idx = ends.partition_point(|&end| end <= row);
                    if c_idx >= children.len() {
                        break;
                    }
                    let chunk_start = if c_idx == 0 { 0 } else { ends[c_idx - 1] };
                    let chunk_end = ends[c_idx];
                    let mut group_end = pos + 1;
                    while group_end < idxs.len() && idxs[group_end] < chunk_end {
                        group_end += 1;
                    }
                    let local: Vec<u64> = idxs[pos..group_end]
                        .iter()
                        .map(|&r| r - chunk_start)
                        .collect();
                    let shifted = RowSet::from_indices(local);
                    let sub_sat: SatisfactionVec = satisfaction
                        .iter()
                        .map(|s| s.slice_to_window(chunk_start, chunk_end, &shifted))
                        .collect();
                    let global_range = row_range.start.saturating_add(chunk_start)
                        ..row_range.start.saturating_add(chunk_end).min(row_range.end);
                    sub_leases.push((global_range, Arc::clone(&children[c_idx]), shifted, sub_sat));
                    pos = group_end;
                }
                for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases.into_iter().rev() {
                    self.push_sliced_leases_with_deletes(
                        sub_range,
                        &sub_plan,
                        sub_rows,
                        &sub_sat,
                        retained_evidence,
                        has_opaque_deletes,
                    )?;
                }
                return Ok(());
            }

            let reverse_rows = self.output.is_reverse_rows();
            let total_concat_rows = plan.row_count();
            let mut offset = 0_u64;
            let mut sub_leases: Vec<(Range<u64>, Arc<Plan>, RowSet, SatisfactionVec)> =
                Vec::with_capacity(children.len());
            for child in children {
                let child_len = child.row_count();
                let end = offset.saturating_add(child_len);
                let global_range = if reverse_rows {
                    row_range
                        .start
                        .saturating_add(total_concat_rows.saturating_sub(end))
                        ..row_range
                            .start
                            .saturating_add(total_concat_rows.saturating_sub(offset))
                            .min(row_range.end)
                } else {
                    row_range.start.saturating_add(offset)
                        ..row_range.start.saturating_add(end).min(row_range.end)
                };
                let local_rows = live_rows.intersect(&RowSet::from_range(offset..end));
                if local_rows.is_empty() {
                    if global_range.start < global_range.end {
                        self.output.mark_pruned(global_range);
                    }
                } else {
                    let shifted = local_rows.shifted_back(offset);
                    let sub_sat: SatisfactionVec = satisfaction
                        .iter()
                        .map(|s| s.slice_to_window(offset, end, &shifted))
                        .collect();
                    sub_leases.push((global_range, Arc::clone(child), shifted, sub_sat));
                }
                offset = end;
            }
            if reverse_rows {
                for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases {
                    self.push_sliced_leases_with_deletes(
                        sub_range,
                        &sub_plan,
                        sub_rows,
                        &sub_sat,
                        retained_evidence,
                        has_opaque_deletes,
                    )?;
                }
            } else {
                for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases.into_iter().rev() {
                    self.push_sliced_leases_with_deletes(
                        sub_range,
                        &sub_plan,
                        sub_rows,
                        &sub_sat,
                        retained_evidence,
                        has_opaque_deletes,
                    )?;
                }
            }
            return Ok(());
        }
        self.frontier.push_lease_with_satisfaction(
            Lease::with_evidence(
                row_range,
                live_rows,
                Arc::clone(plan),
                retained_evidence.clone(),
            )
            .with_opaque_deletes(has_opaque_deletes),
            satisfaction.iter().cloned().collect(),
        );
        Ok(())
    }

    pub(super) fn apply_sync_lease_indexed(
        &mut self,
        state: &mut LeaseState,
        data: &Arc<Plan>,
        evidence: &Arc<dyn EvidenceSource>,
    ) -> VortexResult<bool> {
        let bounds = evidence.zone_bounds();
        let nzones = bounds.len();
        if nzones == 0 {
            state.lease.plan = Arc::clone(data);
            return Ok(true);
        }
        let local_span = 0..data.row_count();
        if let Some(res) = self.try_eval_evidence_sync(
            evidence,
            data,
            &bounds,
            local_span,
            &state.lease.live_rows,
            &state.satisfaction,
            None,
        ) {
            let resolved = res?;
            let mut zone_live: Vec<bool> = (0..nzones)
                .map(|z| {
                    bounds.range(z).is_some_and(|r| {
                        !state
                            .lease
                            .live_rows
                            .intersect(&RowSet::from_range(r))
                            .is_empty()
                    })
                })
                .collect();
            let prev_pruned = self.stats.zones_pruned_static + self.stats.zones_pruned_dynamic;
            let mut pruned_any = false;
            for (z, &falsified) in resolved.falsified_zones.iter().enumerate().take(nzones) {
                if zone_live[z] && falsified {
                    zone_live[z] = false;
                    pruned_any = true;
                    if resolved.falsified_dynamic.get(z).copied().unwrap_or(false) {
                        self.stats.zones_pruned_dynamic += 1;
                    } else {
                        self.stats.zones_pruned_static += 1;
                    }
                }
            }
            for (c_idx, idx_ev) in resolved.index_per_conjunct.iter().enumerate() {
                match idx_ev {
                    IndexEvidence::Unknown => {}
                    IndexEvidence::Candidates(cand) => {
                        state.lease.live_rows = state.lease.live_rows.intersect(cand);
                        pruned_any = true;
                    }
                    IndexEvidence::Exact(exact) => {
                        state.lease.live_rows = state.lease.live_rows.intersect(exact);
                        pruned_any = true;
                        if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                            *slot = ConjunctSatisfaction::All;
                        }
                    }
                }
            }
            if self.stats.zones_pruned_static + self.stats.zones_pruned_dynamic > prev_pruned {
                self.flush_telemetry();
            }
            if zone_live.iter().all(|&b| !b) || state.lease.live_rows.is_empty() {
                return Ok(false);
            }
            if pruned_any {
                let surviving: Vec<_> = (0..nzones)
                    .filter(|&z| zone_live[z])
                    .filter_map(|z| bounds.range(z))
                    .collect();
                state.lease.live_rows = state
                    .lease
                    .live_rows
                    .intersect(&RowSet::from_ranges(surviving));
                if state.lease.live_rows.is_empty() {
                    return Ok(false);
                }
            }
            for (c_idx, sat_opt) in resolved.satisfied_per_conjunct.iter().enumerate() {
                if let Some(sat_mask) = sat_opt
                    && let Some(slot) = state.satisfaction.get_mut(c_idx)
                    && !slot.is_all()
                {
                    let sat_ranges: Vec<_> = (0..nzones.min(sat_mask.len()))
                        .filter(|&z| zone_live[z] && sat_mask.value(z))
                        .filter_map(|z| bounds.range(z))
                        .collect();
                    if !sat_ranges.is_empty() {
                        slot.merge_satisfied(
                            &RowSet::from_ranges(sat_ranges),
                            &state.lease.live_rows,
                        );
                    }
                }
            }
        }
        if !self.output.is_reverse_rows()
            && self.has_any_dynamic_conjunct()
            && evidence.zone_stat_cost() == EvidenceCost::InMemory
        {
            state.lease.lease_evidence.push(RetainedEvidence {
                source: Arc::clone(evidence),
                base_row_offset: state.lease.row_range.start,
                evaluated_dyn_gens: self.current_dyn_gens(),
            });
        }
        state.lease.plan = Arc::clone(data);
        Ok(true)
    }
}

fn plan_has_multi_child_split(plan: &Plan) -> bool {
    match plan {
        Plan::Concat { children, .. } => children.len() > 1,
        Plan::Sequence(seq) => seq.len() > 1,
        Plan::Lazy(_) => true,
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => plan_has_multi_child_split(data),
        _ => false,
    }
}
