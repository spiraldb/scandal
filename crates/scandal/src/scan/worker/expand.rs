//! Advance a scout until it publishes work or awaits a format operation.

use super::evidence::Acquisition;
use super::*;
use crate::scan::planner::expansion::ZoneDemand;

impl Worker {
    pub(super) fn partition_run(&self, start: u64, plan: &Plan) -> Option<PartitionRun> {
        PartitionRun::for_plan(start, plan, self.shared.output.is_reverse_rows(), None)
    }

    pub(super) fn visit_order(&self) -> Option<&PriorityOrder> {
        self.priority_order
            .as_ref()
            .filter(|_| self.shared.output.order_buffer().is_none())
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
        if self.planner.request.needs().row_address || !context.evidence.is_empty() {
            plan.check_extent(range.end - range.start)?;
        }
        Ok(())
    }

    pub(super) fn expand_scout(
        &mut self,
        mut scout: Scout,
        mut satisfaction: SatisfactionVec,
        mut retained_evidence: RegionContext,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        self.check_scout_domain(&scout.plan, &scout.row_range, &retained_evidence)
            .inspect_err(|_| self.shared.frontier.finish_scout())?;
        self.ensure_satisfaction_len(&mut satisfaction);
        self.revalidate_satisfaction(&mut satisfaction);
        if !scout.row_range.is_empty() && scout.plan.is_proven_empty() {
            self.shared.output.mark_pruned(scout.row_range);
            self.shared.frontier.finish_scout();
            return Ok(());
        }
        if self.is_past_limit_cutoff(scout.row_range.start) {
            self.shared.telemetry.mark_cancelled_early();
            self.shared.output.mark_pruned(scout.row_range);
            self.shared.frontier.finish_scout();
            return Ok(());
        }
        if self
            .is_scout_pruned_by_retained_evidence(&scout.row_range, &retained_evidence)
            .inspect_err(|_| self.shared.frontier.finish_scout())?
        {
            self.shared.output.mark_pruned(scout.row_range);
            self.shared.frontier.finish_scout();
            return Ok(());
        }

        if let Some(run) = self.partition_run(scout.row_range.start, &scout.plan) {
            self.adopt_partition_run(Arc::new(
                run.with_satisfaction(satisfaction)
                    .bind_region(retained_evidence, self.visit_order()),
            ));
            self.shared.frontier.finish_scout();
            return Ok(());
        }

        // A directory distributes the offer alongside its other region
        // context. Consume it before a child can compact rows, preserving
        // the native evidence and lazy object identities underneath.
        if retained_evidence.index.is_some() {
            let descends = match scout.plan.as_ref() {
                Plan::RowSequence(_) => true,
                Plan::Lazy(node) => {
                    node.file_layout().is_some() && self.planner.request.deletes().is_none()
                }
                _ => false,
            };
            if !descends
                && let Some(index) = retained_evidence.index.take()
                && scout.plan.row_domain().exact_count()
                    == Some(scout.row_range.end - scout.row_range.start)
            {
                let rows = match self.shared.output.reverse_row_count() {
                    Some(total) => total - scout.row_range.end..total - scout.row_range.start,
                    None => scout.row_range.clone(),
                };
                if let Some(evidence) = index.bind(rows) {
                    scout.plan = Arc::new(Plan::Indexed {
                        data: scout.plan,
                        evidence,
                    });
                }
            }
        }
        match scout.plan.as_ref() {
            Plan::Empty { .. } => {
                self.shared.output.mark_pruned(scout.row_range);
                self.shared.frontier.finish_scout();
                Ok(())
            }
            Plan::RowSequence(seq) => {
                // Multi-child sequences were published as runs above.
                if seq.region_count() == 0 {
                    self.shared.output.mark_pruned(scout.row_range);
                } else {
                    let query = self.planner.lazy_scan_query(
                        seq.dtype(),
                        &satisfaction,
                        !retained_evidence.evidence.is_empty(),
                        &retained_evidence.aggregates,
                    );
                    let child = seq
                        .discover(0, Some(&query))
                        .inspect_err(|_| self.shared.frontier.finish_scout())?;
                    self.shared.frontier.push_scout_with_context(
                        Scout {
                            row_range: seq.domain().visit_range(scout.row_range, &child),
                            plan: child,
                        },
                        satisfaction,
                        retained_evidence,
                    );
                }
                self.shared.frontier.finish_scout();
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
                    self.shared.output.order_buffer().is_some(),
                    || self.has_unsatisfied_conjuncts(&satisfaction),
                );
                if matches!(demand, ZoneDemand::Prune | ZoneDemand::Descend) {
                    if demand == ZoneDemand::Prune {
                        self.shared.output.mark_pruned(scout.row_range);
                        self.shared.frontier.finish_scout();
                        return Ok(());
                    }
                    self.shared.frontier.push_scout_with_context(
                        Scout {
                            row_range: scout.row_range,
                            plan: Arc::clone(data),
                        },
                        satisfaction,
                        retained_evidence,
                    );
                    self.shared.frontier.finish_scout();
                    return Ok(());
                }

                let lease = Lease::with_evidence(
                    scout.row_range,
                    RowSet::from_range(0..total_rows),
                    data.clone(),
                    retained_evidence,
                );
                let index = self.index_scope(evidence, bounds);
                let acquisition = self.acquire_index(&lease, &index, &satisfaction, demand);
                let (task, est_bytes) = match acquisition {
                    Ok(Acquisition::Pending { task, bytes }) => (task, bytes),
                    Err(error) => {
                        self.shared.frontier.finish_scout();
                        return Err(error);
                    }
                    Ok(Acquisition::Ready(progress)) => {
                        let result =
                            self.finish_scout_indexed(lease, index, satisfaction, progress);
                        self.shared.frontier.finish_scout();
                        return result;
                    }
                };
                let pending = PendingEvidence::Scout {
                    lease,
                    index,
                    satisfaction,
                    task,
                };
                let _ = self.poll_pending_evidence_slot(pending, est_bytes)?;
                Ok(())
            }
            Plan::Deleted { data, deletes } => {
                data.require_row_count("positional deletes")
                    .inspect_err(|_| self.shared.frontier.finish_scout())?;
                let delete_digest = deletes.cache_digest();
                let is_opaque_del = delete_digest.is_none();
                let len = scout.row_range.end.saturating_sub(scout.row_range.start);
                let live = RowSet::from_range(0..len);
                if let DeleteAction::Keep(surviving) =
                    DeleteAction::choose(deletes.preloaded(), &live)
                {
                    if surviving.is_empty() {
                        self.shared.output.mark_pruned(scout.row_range);
                        self.shared.frontier.finish_scout();
                        return Ok(());
                    }
                    return self.lease_from_scout(LeaseState::new(
                        Lease::with_evidence(
                            scout.row_range,
                            surviving,
                            Arc::clone(data),
                            retained_evidence,
                        )
                        .with_opaque_deletes(is_opaque_del),
                        satisfaction,
                    ));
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
                    self.planner.request.deletes().is_some() && self.is_lazy_root(lazy);
                if !pending_deletes && lazy.discovery().is_some() {
                    let speculative = is_lookahead && self.shared.output.order_buffer().is_none();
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
                    self.shared.output.mark_pruned(scout.row_range);
                    self.shared.frontier.finish_scout();
                    return Ok(());
                }
                let demand = &mut retained_evidence.aggregates;
                if let Some(requests) = self
                    .planner
                    .request
                    .summary_requests(self.planner.residuals(&satisfaction), pending_deletes)
                {
                    let mut summaries: Vec<_> = (0..requests.len())
                        .filter_map(|slot| {
                            if demand.needs_whole(slot)
                                && self.reduction.window().is_none_or(|window| {
                                    window.permits(
                                        slot,
                                        lazy.has_exact_row_count().then(|| lazy.row_count()),
                                    )
                                })
                            {
                                self.planner
                                    .request
                                    .summary_partial(slot, lazy.as_ref())
                                    .map(|partial| (slot, partial))
                            } else {
                                None
                            }
                        })
                        .collect();
                    // Each summary covers this slot's entire subtree. Its merge
                    // law was checked above, independently of missing siblings.
                    // Only a generation change could retract a partial answer.
                    if summaries.len() != requests.len() && self.planner.has_any_dynamic_conjunct()
                    {
                        summaries.clear();
                    }
                    let count = requests.len();
                    if !summaries.is_empty() {
                        let position = retained_evidence.position.at_row(scout.row_range.start);
                        self.reduce_ready(&position, None, |state, _| {
                            for (slot, partial) in summaries {
                                state.fold_partial(slot, &partial)?;
                                demand.consume_whole(slot, count);
                            }
                            Ok(())
                        })
                        .inspect_err(|_| self.shared.frontier.finish_scout())?;
                    }
                    let complete = !(0..count).any(|slot| demand.outstanding(slot));
                    if complete {
                        self.stats.zones_folded_zero_io += 1;
                        self.flush_telemetry();
                        self.shared.output.mark_pruned(scout.row_range);
                        self.shared.frontier.finish_scout();
                        return Ok(());
                    }
                }
                if !pending_deletes
                    && demand.shared()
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
                    &retained_evidence.aggregates,
                );
                if query.is_empty() || lazy.prune(&query) == crate::plan::PruneDecision::Prune {
                    self.shared.output.mark_pruned(scout.row_range);
                    self.shared.frontier.finish_scout();
                    return Ok(());
                }
                if !pending_deletes && let Some(files) = lazy.file_layout() {
                    // A directory can resolve an unplaced lazy node without
                    // going through the pending expansion path.
                    let row_range = scout.plan.row_domain().visit_range(scout.row_range, files);
                    self.shared.frontier.push_scout_with_context(
                        Scout {
                            row_range,
                            plan: Arc::clone(files),
                        },
                        satisfaction,
                        retained_evidence,
                    );
                    self.shared.frontier.finish_scout();
                    return Ok(());
                }
                let lazy_cache_meta = if pending_deletes || !retained_evidence.aggregates.shared() {
                    None
                } else {
                    self.build_scout_lazy_fallback_cache_meta(
                        lazy,
                        &satisfaction,
                        &retained_evidence,
                    )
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
                self.lease_from_scout(LeaseState::new(
                    Lease::with_evidence(
                        scout.row_range,
                        RowSet::from_range(0..len),
                        scout.plan,
                        retained_evidence,
                    ),
                    satisfaction,
                ))
            }
        }
    }
}
