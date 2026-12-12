//! Advance a scout until it publishes work or awaits a format operation.

use super::evidence::Acquisition;
use super::*;
use crate::scan::planner::expansion::ZoneDemand;

impl Worker {
    pub(super) fn partition_run(&self, start: u64, plan: &Plan) -> Option<PartitionRun> {
        let priority = if self.output.order_buffer().is_none() {
            self.priority_order.as_ref()
        } else {
            None
        };
        PartitionRun::for_plan(start, plan, self.output.is_reverse_rows(), priority)
    }

    /// An estimate can drive discovery, but cannot place rows in an
    /// ordered output or rebase an ancestor's evidence. Whole-partition
    /// pruning retires the original range even when no rows remain.
    pub(super) fn check_scout_domain(
        &self,
        plan: &Plan,
        range: &Range<u64>,
        context: &RegionContext,
    ) -> VortexResult<()> {
        if self.planner.request.needs.row_address || !context.evidence.is_empty() {
            plan.check_extent(range.end - range.start)?;
        }
        Ok(())
    }

    pub(super) fn expand_scout(
        &mut self,
        scout: Scout,
        mut satisfaction: SatisfactionVec,
        retained_evidence: RegionContext,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        self.check_scout_domain(&scout.plan, &scout.row_range, &retained_evidence)
            .inspect_err(|_| self.frontier.finish_scout())?;
        self.ensure_satisfaction_len(&mut satisfaction);
        self.revalidate_satisfaction(&mut satisfaction);
        if !scout.row_range.is_empty() && scout.plan.is_proven_empty() {
            self.output.mark_pruned(scout.row_range);
            self.frontier.finish_scout();
            return Ok(());
        }
        if self.is_past_limit_cutoff(scout.row_range.start) {
            self.telemetry.mark_cancelled_early();
            self.output.mark_pruned(scout.row_range);
            self.frontier.finish_scout();
            return Ok(());
        }
        if self
            .is_scout_pruned_by_retained_evidence(&scout.row_range, &retained_evidence)
            .inspect_err(|_| self.frontier.finish_scout())?
        {
            self.output.mark_pruned(scout.row_range);
            self.frontier.finish_scout();
            return Ok(());
        }

        if let Some(run) = self.partition_run(scout.row_range.start, &scout.plan) {
            self.adopt_partition_run(Arc::new(
                run.with_satisfaction(satisfaction)
                    .with_retained_evidence(retained_evidence),
            ));
            self.frontier.finish_scout();
            return Ok(());
        }

        match scout.plan.as_ref() {
            Plan::Empty { .. } => {
                self.output.mark_pruned(scout.row_range);
                self.frontier.finish_scout();
                Ok(())
            }
            Plan::RowSequence(seq) => {
                // Multi-child sequences were published as runs above.
                if seq.region_count() == 0 {
                    self.output.mark_pruned(scout.row_range);
                } else {
                    let query = self.planner.sequence_query(
                        seq.dtype(),
                        &satisfaction,
                        !retained_evidence.evidence.is_empty(),
                    );
                    let child = seq
                        .discover(0, query.as_deref())
                        .inspect_err(|_| self.frontier.finish_scout())?;
                    self.frontier.push_scout_with_context(
                        Scout {
                            row_range: seq.domain().visit_range(scout.row_range, &child),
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
                let total_rows = data.row_count();
                let nzones = if bounds.covers_plan(data) {
                    bounds.len()
                } else {
                    0
                };
                let demand = ZoneDemand::choose(
                    total_rows,
                    nzones,
                    self.output.order_buffer().is_some(),
                    || self.has_unsatisfied_conjuncts(&satisfaction),
                );
                if matches!(demand, ZoneDemand::Prune | ZoneDemand::Descend) {
                    if demand == ZoneDemand::Prune {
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
                let acquisition = if demand == ZoneDemand::FoldOnly {
                    Ok(Acquisition::Ready(EvidenceProgress::new(
                        nzones,
                        self.planner.request.blueprint.conjuncts.len(),
                    )))
                } else {
                    self.acquire_region(evidence, data, &bounds, &live_rows, &satisfaction)
                };
                let (task, est_bytes, overlap) = match acquisition {
                    Ok(Acquisition::Pending {
                        task,
                        bytes,
                        overlap,
                    }) => (task, bytes, overlap),
                    Err(error) => {
                        self.frontier.finish_scout();
                        return Err(error);
                    }
                    Ok(Acquisition::Ready(progress)) => {
                        let result = self.finish_scout_indexed(
                            scout.row_range,
                            Arc::clone(data),
                            Arc::clone(evidence),
                            satisfaction,
                            retained_evidence,
                            &bounds,
                            progress,
                        );
                        self.frontier.finish_scout();
                        return result;
                    }
                };
                let pending = PendingEvidence::Scout {
                    row_range: scout.row_range,
                    data: Arc::clone(data),
                    evidence: Arc::clone(evidence),
                    satisfaction,
                    retained_evidence,
                    overlap,
                    bounds,
                    task,
                };
                let _ = self.poll_pending_evidence_slot(pending, est_bytes)?;
                Ok(())
            }
            Plan::Deleted { data, deletes } => {
                data.require_row_count("positional deletes")
                    .inspect_err(|_| self.frontier.finish_scout())?;
                let delete_digest = deletes.cache_digest();
                let is_opaque_del = delete_digest.is_none();
                let len = scout.row_range.end.saturating_sub(scout.row_range.start);
                let live = RowSet::from_range(0..len);
                if let DeleteAction::Keep(surviving) =
                    DeleteAction::choose(deletes.preloaded(), &live)
                {
                    if surviving.is_empty() {
                        self.output.mark_pruned(scout.row_range);
                        self.frontier.finish_scout();
                        return Ok(());
                    }
                    self.frontier.finish_scout();
                    if matches!(data.as_ref(), Plan::RowSequence(_)) {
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
                // Neither the node's summary nor its cache identity includes
                // deletes supplied by the caller at expansion time.
                let pending_deletes =
                    self.planner.request.deletes.is_some() && self.is_lazy_root(lazy);
                if !pending_deletes && lazy.discovery().is_some() {
                    let speculative = is_lookahead && self.output.order_buffer().is_none();
                    let pending = PendingNode::ScoutLazy {
                        row_range: scout.row_range,
                        satisfaction,
                        retained_evidence,
                        step: if speculative {
                            LazyStep::Prefetch(Arc::clone(lazy))
                        } else {
                            LazyStep::Metadata
                        },
                        task: self.open_metadata(Arc::clone(lazy), speculative),
                    };
                    self.poll_pending_node_slot(pending, 0)?;
                    return Ok(());
                }
                if lazy
                    .summarize(&AggRequest::row_count())
                    .and_then(|s| s.as_primitive_opt()?.as_::<u64>())
                    == Some(0)
                {
                    self.output.mark_pruned(scout.row_range);
                    self.frontier.finish_scout();
                    return Ok(());
                }
                if let Some(reqs) = self
                    .planner
                    .request
                    .summary_requests(self.planner.residuals(&satisfaction), pending_deletes)
                    && let Some(partials) = reqs
                        .iter()
                        .map(|req| lazy.summarize(req))
                        .collect::<Option<Vec<_>>>()
                {
                    for (idx, partial) in partials.iter().enumerate() {
                        self.agg_state
                            .fold_partial(idx, partial)
                            .inspect_err(|_| self.frontier.finish_scout())?;
                    }
                    self.stats.zones_folded_zero_io += 1;
                    self.flush_telemetry();
                    self.output.mark_pruned(scout.row_range);
                    self.frontier.finish_scout();
                    return Ok(());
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
                let query = self.planner.lazy_scan_query(
                    lazy.dtype(),
                    &satisfaction,
                    !retained_evidence.evidence.is_empty(),
                );
                if query.is_empty() || lazy.prune(&query) == crate::plan::PruneDecision::Prune {
                    self.output.mark_pruned(scout.row_range);
                    self.frontier.finish_scout();
                    return Ok(());
                }
                if !pending_deletes && let Some(files) = lazy.file_layout() {
                    // A directory can resolve an unplaced lazy node without
                    // going through the pending expansion path.
                    let row_range = scout.plan.row_domain().visit_range(scout.row_range, files);
                    self.frontier.push_scout_with_context(
                        Scout {
                            row_range,
                            plan: Arc::clone(files),
                        },
                        satisfaction,
                        retained_evidence,
                    );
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
                    step: LazyStep::Expand(lazy_cache_meta),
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
}
