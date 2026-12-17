//! All subtrees, including selections, use the same wrapper traversal.
//! A pending operation keeps its discovery guard until publication or retirement.
use super::evidence::{Sources, SubtreeEvidence};
use super::*;
use crate::scan::planner::expansion::EvidenceUse;

impl ScanWorker {
    /// Resolve each new physical input once, before it can be published.
    /// A failed speculative open must leave the original descriptor intact.
    pub(super) fn resolve_row_placement(
        &self,
        subtree_context: &mut SubtreeContext,
        selected: bool,
        plan: &Plan,
        domain: crate::RowDomain,
    ) -> VortexResult<()> {
        let required = self.planner.request.requires_positions()
            || selected
            || !subtree_context.zone_rechecks.is_empty();
        subtree_context
            .row_placement
            .resolve(plan, domain, required)
    }

    pub(super) fn recheck_subtree(
        &mut self,
        subtree_context: &mut SubtreeContext,
        selection: &mut Option<SubtreeSelection>,
    ) -> VortexResult<bool> {
        let Some(physical) = subtree_context.row_placement.physical_row_range() else {
            // No positions to recheck until discovery establishes a domain.
            return Ok(selection.as_ref().is_none_or(|s| !s.live_rows.is_empty()));
        };
        match selection {
            Some(selection) => self.prune_live_rows_with_retained_evidence(
                &physical,
                &mut selection.live_rows,
                subtree_context,
            ),
            None => Ok(!self.fully_pruned_by_retained_evidence(&physical, subtree_context)?),
        }
    }

    pub(super) fn advance_subtree(
        &mut self,
        mut subtree: PendingSubtree,
        mut discovery_guard: DiscoveryGuard,
        ahead: bool,
    ) -> VortexResult<()> {
        self.ensure_satisfaction_len(&mut subtree.satisfaction_by_slot);
        self.revalidate_satisfaction(&mut subtree.satisfaction_by_slot);
        let range = subtree.subtree_context.row_placement.delivery_row_range();
        if range
            .as_ref()
            .is_some_and(|rows| self.is_past_limit_cutoff(rows.start))
        {
            self.registration.telemetry.mark_cancelled_early();
            self.registration.output.retire_if_placed(range);
            return Ok(());
        }
        if let Some(missing) = self.missing_proofs(&subtree.subtree_context) {
            return self
                .schedule_recheck(missing, Recheck::Subtree(subtree, discovery_guard, ahead));
        }
        if !self.recheck_subtree(&mut subtree.subtree_context, &mut subtree.selection)? {
            self.registration.output.retire_if_placed(range);
            return Ok(());
        }
        // Only a lazy head was admitted as an open. Wrappers may reveal
        // one, in which case it must compete for open capacity.
        let admitted_expansion = matches!(subtree.plan.execution_data().as_ref(), Plan::Lazy(_));
        for _ in 0..dispatch::PLANNING_QUANTUM {
            let domain = subtree.plan.row_domain();
            if domain.exact_rows() == Some(0) {
                self.registration.output.retire_if_placed(range);
                return Ok(());
            }
            if !Arc::ptr_eq(&subtree.plan, subtree.plan.execution_data()) {
                subtree.plan = Arc::clone(subtree.plan.execution_data());
            }
            subtree
                .subtree_context
                .bind_root_index(&mut subtree.plan, self.planner.request.deletes().is_some());
            let cache = subtree.cache.take();
            let plan = subtree.plan.clone();
            match plan.as_ref() {
                Plan::Empty { .. } => {
                    self.registration.output.retire_if_placed(range);
                    return Ok(());
                }
                Plan::Concat(sequence) => {
                    if sequence.partition_count() == 0 {
                        if range.is_some_and(|rows| !rows.is_empty()) {
                            vortex_error::vortex_bail!(
                                "empty directory declares a nonempty physical extent"
                            );
                        }
                        return Ok(());
                    }
                    let mut run = PartitionRun::from_subtree(sequence, subtree.subtree_context);
                    if let Some(selection) = subtree.selection {
                        let covered;
                        (run, covered) =
                            run.with_selection(selection.live_rows, selection.has_opaque_deletes)?;
                        let range = range.ok_or_else(|| {
                            vortex_error::vortex_err!("selected sequence lacks a delivery interval")
                        })?;
                        if range.start < covered.start {
                            self.registration
                                .output
                                .mark_pruned(range.start..covered.start);
                        }
                        if covered.end < range.end {
                            self.registration.output.mark_pruned(covered.end..range.end);
                        }
                    }
                    self.adopt_partition_run(Arc::new(
                        run.with_satisfaction(subtree.satisfaction_by_slot)
                            .bind_subtree(self.subtree_ranking.as_ref()),
                    ));
                    return Ok(());
                }
                Plan::Selected { data, restriction } => {
                    let count = restriction.validate(data)?;
                    let selection = subtree.selection.get_or_insert_with(|| SubtreeSelection {
                        live_rows: RowSet::from_range(0..count),
                        has_opaque_deletes: false,
                    });
                    selection.live_rows = restriction.apply(&selection.live_rows);
                    if selection.live_rows.is_empty() {
                        self.registration.output.retire_if_placed(range);
                        return Ok(());
                    }
                    subtree.subtree_context.request_restricted = true;
                    subtree.plan = Arc::clone(data);
                }
                Plan::Deleted { data, deletes } => {
                    let count = match subtree.subtree_context.row_placement.exact_physical_rows() {
                        Some(rows) => rows,
                        None => data.require_exact_physical_rows("positional deletes")?,
                    };
                    subtree.plan = Arc::clone(data);
                    let selection = subtree.selection.get_or_insert_with(|| {
                        self.stats.rows_scanned = self.stats.rows_scanned.saturating_add(count);
                        SubtreeSelection {
                            live_rows: RowSet::from_range(0..count),
                            has_opaque_deletes: false,
                        }
                    });
                    selection.has_opaque_deletes |= deletes.cache_digest().is_none();
                    let before_deletes = selection.live_rows.len();
                    match DeleteAction::choose(deletes.preloaded(), &selection.live_rows) {
                        DeleteAction::Keep(rows) => {
                            let pruned = before_deletes.saturating_sub(rows.len());
                            self.stats.rows_pruned_deletes =
                                self.stats.rows_pruned_deletes.saturating_add(pruned);
                            if rows.is_empty() {
                                self.registration.output.retire_if_placed(range);
                                return Ok(());
                            }
                            selection.live_rows = rows;
                        }
                        DeleteAction::Fetch => {
                            return self.check_before_delete(
                                subtree,
                                discovery_guard,
                                count,
                                Arc::clone(deletes),
                            );
                        }
                    }
                }
                Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => {
                    // Empty domains (including ordered spans) were retired above.
                    let dynamic = self.planner.has_any_dynamic_conjunct();
                    let aggregate = self.planner.request.program().is_aggregate();
                    let demand = EvidenceUse::choose(
                        domain.exact_rows(),
                        aggregate || dynamic || self.subtree_ranking.is_some(),
                        || self.has_unsatisfied_conjuncts(&subtree.satisfaction_by_slot),
                    );
                    let Some(rows) = domain
                        .exact_rows()
                        .filter(|_| demand != EvidenceUse::Descend)
                    else {
                        subtree.plan = data.clone();
                        continue;
                    };
                    let generations = dynamic.then(|| self.current_dyn_gens());
                    let known = Sources::known(&subtree.plan, rows);
                    let (sources, data) = match known {
                        Some(pair) if demand == EvidenceUse::PartitionOnly => pair,
                        other => {
                            return self.acquire_subtree_evidence(
                                subtree,
                                discovery_guard,
                                other,
                                rows,
                                generations,
                                demand,
                            );
                        }
                    };
                    subtree.plan = data;
                    let progress = sources
                        .zones
                        .as_ref()
                        .filter(|_| aggregate)
                        .map(|(_, bounds)| PruningEvidence::new(bounds.len()));
                    let evidence = SubtreeEvidence {
                        physical_rows: rows,
                        zones: sources.zones,
                        generations,
                    };
                    if let Some(progress) = progress {
                        return self.finish_subtree_evidence(
                            subtree,
                            discovery_guard,
                            evidence,
                            progress,
                        );
                    }
                    let Some(next) =
                        self.apply_subtree_evidence(subtree, discovery_guard, &evidence, None)?
                    else {
                        return Ok(());
                    };
                    (subtree, discovery_guard) = next;
                    if !self.ready_batches.is_empty() {
                        self.registration.publish(subtree, None);
                        return Ok(());
                    }
                }
                Plan::Lazy(_) if !admitted_expansion => break,
                Plan::Lazy(lazy) => {
                    return self.expand_subtree(subtree, discovery_guard, lazy, ahead);
                }
                Plan::Struct { .. }
                | Plan::Leaf(_)
                | Plan::Dict { .. }
                | Plan::List { .. }
                | Plan::AsyncLeaf(_) => {
                    return self.start_morsel(subtree, cache);
                }
            }
        }
        self.registration.publish(subtree, None);
        Ok(())
    }

    fn expand_subtree(
        &mut self,
        mut subtree: PendingSubtree,
        discovery_guard: DiscoveryGuard,
        lazy: &Arc<dyn LazyNode>,
        ahead: bool,
    ) -> VortexResult<()> {
        let pending_deletes = self.planner.request.deletes().is_some() && self.is_lazy_root(lazy);
        let range = subtree.subtree_context.row_placement.delivery_row_range();
        let whole = subtree.selection.is_none();
        if !pending_deletes && lazy.metadata_source().is_some() {
            // A descriptor can reject the subtree before a required open.
            // Speculation does not bind the subtree request or commit a proof.
            let speculative = whole
                && ahead
                && subtree.subtree_context.resources.expansion_permit.is_none()
                && self.registration.output.order_buffer().is_none();
            if !speculative {
                let subtree_request = self.planner.subtree_request(
                    lazy.dtype(),
                    &subtree.satisfaction_by_slot,
                    !whole || !subtree.subtree_context.zone_rechecks.is_empty(),
                    &subtree.subtree_context.residual_aggregate_rows,
                );
                if subtree_request.is_empty()
                    || lazy.prune(&subtree_request) == crate::plan::PruneDecision::CannotMatch
                {
                    self.registration.output.retire_if_placed(range);
                    return Ok(());
                }
            }
            let (step, task) = self.load_metadata(lazy.clone(), speculative);
            self.poll_pending_node_slot(
                PendingNodeTask::Lazy {
                    subtree,
                    discovery_guard,
                    task,
                    step,
                },
                0,
            )?;
            return Ok(());
        }
        if whole {
            if crate::operator::scan::Cardinality::of_node(lazy.as_ref())
                == crate::operator::scan::Cardinality::Exact(0)
            {
                self.registration.output.retire_if_placed(range);

                return Ok(());
            }
            let demand = &subtree.subtree_context.residual_aggregate_rows;
            if let Some(requests) = self.planner.request.summary_requests(
                self.planner.residuals(&subtree.satisfaction_by_slot),
                pending_deletes,
            ) {
                let physical_rows = lazy.row_domain().exact_rows();
                let mut summaries: Vec<_> = (0..requests.len())
                    .filter_map(|slot| {
                        if demand.needs_whole(slot)
                            && self
                                .partial_window()
                                .is_none_or(|window| window.permits(slot, physical_rows))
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
                if summaries.len() != requests.len() && self.planner.has_any_dynamic_conjunct() {
                    summaries.clear();
                }
                if !summaries.is_empty() {
                    self.push_ready_compute(
                        ReadyCompute::summary(
                            Arc::clone(&self.registration.bindings),
                            subtree,
                            discovery_guard,
                            summaries,
                        ),
                        0,
                    );
                    return Ok(());
                }
            }
        }
        let subtree_request = self.planner.subtree_request(
            lazy.dtype(),
            &subtree.satisfaction_by_slot,
            !whole || !subtree.subtree_context.zone_rechecks.is_empty(),
            &subtree.subtree_context.residual_aggregate_rows,
        );
        if subtree_request.is_empty()
            || lazy.prune(&subtree_request) == crate::plan::PruneDecision::CannotMatch
        {
            self.registration.output.retire_if_placed(range);
            return Ok(());
        }
        if !pending_deletes && let Some(resident) = lazy.resident_plan() {
            if resident.dtype() != lazy.dtype() {
                vortex_error::vortex_bail!(
                    "resident plan changed its declared type from {} to {}",
                    lazy.dtype(),
                    resident.dtype()
                );
            }
            let domain = resident.row_domain();
            subtree
                .subtree_context
                .row_placement
                .check_discovery(&subtree.plan, domain)?;
            subtree.expanded(crate::plan::ExpansionScope::Container);
            subtree.plan = resident.clone();
            self.resolve_row_placement(
                &mut subtree.subtree_context,
                subtree.selection.is_some(),
                &subtree.plan,
                domain,
            )?;
            self.registration.publish(subtree, None);
            return Ok(());
        }
        let cache = if whole
            && !pending_deletes
            && subtree
                .subtree_context
                .residual_aggregate_rows
                .uses_common_selection()
        {
            self.lazy_result_meta(
                lazy,
                &subtree.satisfaction_by_slot,
                &subtree.subtree_context,
            )
        } else {
            None
        };
        let cache = match cache {
            Some(meta) => {
                if let Some(kv) = self.lazy_lookup(&meta, range.as_ref()) {
                    return self.lookup_subtree_result(
                        kv,
                        subtree,
                        discovery_guard,
                        subtree_request,
                        meta,
                    );
                }
                Some(meta)
            }
            None => None,
        };
        let task = self.spawn_lazy_task(lazy.clone(), subtree_request);
        self.poll_pending_node_slot(
            PendingNodeTask::Lazy {
                subtree,
                discovery_guard,
                task,
                step: ExpansionStep::Expand {
                    scope: lazy.expansion_scope(),
                    cache,
                },
            },
            0,
        )?;
        Ok(())
    }
}
