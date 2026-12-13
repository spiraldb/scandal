//! All visits, including selections, use the same wrapper traversal.
//! A pending operation keeps its discovery hold until publication or retirement.
use super::evidence::Acquisition;
use super::*;
use crate::scan::planner::expansion::ZoneDemand;

impl Worker {
    pub(super) fn visit_order(&self) -> Option<&PriorityOrder> {
        self.priority_order.as_ref()
    }

    /// Resolve each new physical input once, before it can be published.
    /// A failed speculative open must leave the original descriptor intact.
    pub(super) fn bind_placement(
        &self,
        context: &mut RegionContext,
        selected: bool,
        plan: &Plan,
    ) -> VortexResult<()> {
        let required =
            self.planner.request.needs().row_address || selected || !context.evidence.is_empty();
        context.placement.resolve(plan, required)
    }

    pub(super) fn recheck_region(
        &mut self,
        context: &mut RegionContext,
        selection: &mut Option<Selection>,
    ) -> VortexResult<bool> {
        let physical = context.placement.physical();
        match selection {
            Some(selection) => {
                self.prune_live_rows_with_retained_evidence(&physical, &mut selection.rows, context)
            }
            None => Ok(!self.fully_pruned_by_retained_evidence(&physical, context)?),
        }
    }

    pub(super) fn advance_visit(
        &mut self,
        mut visit: Visit,
        hold: DiscoveryHold,
        ahead: bool,
    ) -> VortexResult<()> {
        self.ensure_satisfaction_len(&mut visit.satisfaction);
        self.revalidate_satisfaction(&mut visit.satisfaction);
        let range = visit.context.placement.delivery();
        if self.is_past_limit_cutoff(range.start) {
            self.shared.telemetry.mark_cancelled_early();
            self.shared.output.mark_pruned(range);
            return Ok(());
        }
        if !self.recheck_region(&mut visit.context, &mut visit.selection)? {
            self.shared.output.mark_pruned(range);
            return Ok(());
        }
        // Only a lazy head was admitted as an open. Wrappers may reveal
        // one, in which case it must compete for opening capacity.
        let admitted_open = matches!(visit.plan.as_ref(), Plan::Lazy(_));
        for _ in 0..dispatch::PLANNING_QUANTUM {
            if visit.plan.is_proven_empty() {
                self.shared.output.mark_pruned(range);
                return Ok(());
            }
            visit
                .context
                .bind_index(&mut visit.plan, self.planner.request.deletes().is_some());
            let cache = visit.cache.take();
            let plan = visit.plan.clone();
            match plan.as_ref() {
                Plan::Empty { .. } => {
                    self.shared.output.mark_pruned(range);
                    return Ok(());
                }
                Plan::RowSequence(sequence) => {
                    if sequence.region_count() == 0 {
                        if !range.is_empty() {
                            vortex_error::vortex_bail!(
                                "empty directory declares a nonempty physical extent"
                            );
                        }
                        return Ok(());
                    }
                    let mut run = PartitionRun::for_region(sequence, visit.context);
                    if let Some(selection) = visit.selection {
                        let covered;
                        (run, covered) = run.with_selection(selection.rows, selection.opaque)?;
                        if range.start < covered.start {
                            self.shared.output.mark_pruned(range.start..covered.start);
                        }
                        if covered.end < range.end {
                            self.shared.output.mark_pruned(covered.end..range.end);
                        }
                    }
                    self.adopt_partition_run(Arc::new(
                        run.with_satisfaction(visit.satisfaction)
                            .bind_region(self.visit_order()),
                    ));
                    return Ok(());
                }
                Plan::Deleted { data, deletes } => {
                    let count = match visit.context.placement.count() {
                        Some(rows) => rows,
                        None => data.require_row_count("positional deletes")?,
                    };
                    visit.plan = Arc::clone(data);
                    let selection = visit.selection.get_or_insert_with(|| Selection {
                        rows: RowSet::from_range(0..count),
                        opaque: false,
                    });
                    selection.opaque |= deletes.cache_digest().is_none();
                    match DeleteAction::choose(deletes.preloaded(), &selection.rows) {
                        DeleteAction::Keep(rows) => {
                            if rows.is_empty() {
                                self.shared.output.mark_pruned(range);
                                return Ok(());
                            }
                            selection.rows = rows;
                        }
                        DeleteAction::Fetch => {
                            let task =
                                self.spawn_delete_task(Arc::clone(deletes), selection.rows.clone());
                            self.poll_pending_node_slot(
                                PendingNode::Delete { visit, hold, task },
                                0,
                            )?;
                            return Ok(());
                        }
                    }
                }
                Plan::Indexed { data, evidence } => {
                    visit.plan = data.clone();
                    // An index over an unresolved descriptor cannot prove
                    // an empty input, even when its cost estimate is zero.
                    if !data.has_exact_row_count() {
                        continue;
                    }
                    let bounds = evidence.zone_bounds();
                    let demand = ZoneDemand::choose(
                        data.row_count(),
                        if bounds.covers_plan(data) {
                            bounds.len()
                        } else {
                            0
                        },
                        self.shared.output.order_buffer().is_some(),
                        || self.has_unsatisfied_conjuncts(&visit.satisfaction),
                    );
                    match demand {
                        ZoneDemand::Descend => continue,
                        ZoneDemand::Prune => {
                            self.shared.output.mark_pruned(range);
                            return Ok(());
                        }
                        ZoneDemand::Evaluate | ZoneDemand::FoldOnly => {}
                    }
                    let index = self.index_scope(evidence, bounds);
                    match self.acquire_index(&visit, &index, demand)? {
                        Acquisition::Ready(progress) => {
                            if !self.resolve_index(&mut visit, &index, progress)? {
                                return Ok(());
                            }
                            if !self.ready_batches.is_empty() {
                                self.shared.frontier.publish(visit, None);
                                return Ok(());
                            }
                        }
                        Acquisition::Pending { task, bytes } => {
                            self.poll_pending_evidence_slot(
                                PendingEvidence::Index {
                                    visit,
                                    index,
                                    hold,
                                    task,
                                },
                                bytes,
                            )?;
                            return Ok(());
                        }
                    }
                }
                Plan::Lazy(_) if !admitted_open => break,
                Plan::Lazy(lazy) => return self.open_visit(visit, hold, lazy, ahead),
                Plan::Struct { .. }
                | Plan::Leaf(_)
                | Plan::Dict { .. }
                | Plan::List { .. }
                | Plan::Nested(_) => {
                    return self.start_payload(visit, cache);
                }
            }
        }
        self.shared.frontier.publish(visit, None);
        Ok(())
    }

    fn open_visit(
        &mut self,
        mut visit: Visit,
        hold: DiscoveryHold,
        lazy: &Arc<dyn LazyNode>,
        ahead: bool,
    ) -> VortexResult<()> {
        let pending_deletes = self.planner.request.deletes().is_some() && self.is_lazy_root(lazy);
        let range = visit.context.placement.delivery();
        let whole = visit.selection.is_none();
        if !pending_deletes && matches!(lazy.layout(), crate::plan::LazyLayout::Descriptor(_)) {
            // A descriptor can reject the region before a required open.
            // Speculation does not bind the query or commit a proof.
            let speculative = whole
                && ahead
                && visit.context.resources.file.is_none()
                && self.shared.output.order_buffer().is_none();
            if !speculative {
                let query = self.planner.lazy_scan_query(
                    lazy.dtype(),
                    &visit.satisfaction,
                    !whole || !visit.context.evidence.is_empty(),
                    &visit.context.aggregates,
                );
                if query.is_empty() || lazy.prune(&query) == crate::plan::PruneDecision::Prune {
                    self.shared.output.mark_pruned(range);
                    return Ok(());
                }
            }
            let task = self.open_metadata(lazy.clone(), speculative);
            let step = if speculative {
                LazyStep::Prefetch
            } else {
                LazyStep::Metadata
            };
            self.poll_pending_node_slot(
                PendingNode::Lazy {
                    visit,
                    hold,
                    task,
                    step,
                },
                0,
            )?;
            return Ok(());
        }
        if whole {
            if lazy
                .summarize(&AggRequest::row_count())
                .and_then(|s| s.as_primitive_opt()?.as_::<u64>())
                == Some(0)
            {
                self.shared.output.mark_pruned(range);

                return Ok(());
            }
            let demand = &mut visit.context.aggregates;
            if let Some(requests) = self
                .planner
                .request
                .summary_requests(self.planner.residuals(&visit.satisfaction), pending_deletes)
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
                if summaries.len() != requests.len() && self.planner.has_any_dynamic_conjunct() {
                    summaries.clear();
                }
                let count = requests.len();
                if !summaries.is_empty() {
                    let position = visit.context.position.at_row(range.start);
                    self.reduce_ready(&position, None, |state, _| {
                        for (slot, partial) in summaries {
                            state.fold_partial(slot, &partial)?;
                            demand.consume_whole(slot, count);
                        }
                        Ok(())
                    })?;
                }
                let complete = !(0..count).any(|slot| demand.outstanding(slot));
                if complete {
                    self.stats.zones_folded_zero_io += 1;
                    self.flush_telemetry();
                    self.shared.output.mark_pruned(range);

                    return Ok(());
                }
            }
        }
        let query = self.planner.lazy_scan_query(
            lazy.dtype(),
            &visit.satisfaction,
            !whole || !visit.context.evidence.is_empty(),
            &visit.context.aggregates,
        );
        if query.is_empty() || lazy.prune(&query) == crate::plan::PruneDecision::Prune {
            self.shared.output.mark_pruned(range);
            return Ok(());
        }
        if !pending_deletes && let Some(files) = Self::directory(lazy.as_ref())? {
            visit
                .context
                .placement
                .check_discovery(&visit.plan, files)?;
            visit.opened(true);
            visit.plan = files.clone();
            self.bind_placement(&mut visit.context, visit.selection.is_some(), &visit.plan)?;
            self.shared.frontier.publish(visit, None);
            return Ok(());
        }
        let cache = if whole && !pending_deletes && visit.context.aggregates.shared() {
            self.lazy_result_meta(lazy, &visit.satisfaction, &visit.context)
        } else {
            None
        };
        let cache = match cache {
            Some(meta) => {
                if let Some(kv) = self.lazy_lookup(&meta, &range) {
                    return self.lookup_visit(kv, visit, hold, query, meta);
                }
                Some(meta)
            }
            None => None,
        };
        let task = self.spawn_lazy_task(lazy.clone(), query);
        self.poll_pending_node_slot(
            PendingNode::Lazy {
                visit,
                hold,
                task,
                step: LazyStep::Expand(cache),
            },
            0,
        )?;
        Ok(())
    }
}
