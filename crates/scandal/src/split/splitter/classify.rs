//! Synchronous discovery. Peel wrappers and launch independent metadata
//! requests until each segment is ready or waiting on an operation.

use std::sync::Arc;

use vortex_error::VortexResult;

use crate::format::ExpansionRequest;
use crate::io::IoScheduler;
use crate::kernel::RowSet;
use crate::plan::{NodeTask, PartitionSequence, Plan, PreloadedDeletes};
use crate::split::prune::{lookup_rows, prune_zones};

use super::frontier::{Frontier, FrontierSlot};
use super::segment::PlanSegment;
use super::{ExpansionDepth, SplitterStats};

impl Frontier {
    fn expand_partitions(
        seg: &PlanSegment,
        seq: &PartitionSequence,
        request: &ExpansionRequest,
        next: &mut Vec<FrontierSlot>,
    ) -> VortexResult<()> {
        let live = seg.live_rows();
        let demand = if seg.has_restrictions() {
            request
                .for_window(seg.plan.dtype())
                .demand_for(seg.plan.dtype())
        } else {
            request.demand_for(seg.plan.dtype())
        };
        for part in seq.selected(&live) {
            let part = part?;
            let child = part.partition_plan(Some(&demand))?;
            if !child.is_proven_empty() {
                next.push(FrontierSlot::Unresolved(
                    seg.child(part.parent_row_span, child),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn classify_candidates(
        &mut self,
        target_splits: usize,
        expansion_depth: ExpansionDepth,
        scheduler: &Arc<IoScheduler>,
        stats: &mut SplitterStats,
    ) -> VortexResult<()> {
        let candidates = &mut self.candidates;
        let request = &self.request;
        let has_filters = !request.open_conjuncts().is_empty();
        // Loop synchronously to flatten row sequences and peel `Deleted` / `Zoned` wrappers
        // until every candidate is either an active async task or `Ready`.
        loop {
            let total_est: u64 = candidates.iter().map(FrontierSlot::estimated_rows).sum();
            let k_u64 = (target_splits as u64).max(1);
            let ideal_split_rows = total_est.div_ceil(k_u64).max(1);
            let can_stop_lazy = expansion_depth == ExpansionDepth::MinimalHierarchy
                && !has_filters
                && candidates.len() >= target_splits
                && candidates
                    .iter()
                    .all(|s| FrontierSlot::estimated_rows(s) <= ideal_split_rows);

            let mut next = Vec::with_capacity(candidates.len());

            let mut pending = std::mem::take(candidates).into_iter();
            while let Some(candidate) = pending.next() {
                let current_count = next.len() + 1 + pending.len();
                let FrontierSlot::Unresolved(mut seg) = candidate else {
                    next.push(candidate);
                    continue;
                };

                if seg.estimated_live_rows == 0 || seg.physical_rows() == 0 {
                    continue;
                }

                let needs_more_parts =
                    current_count < target_splits || seg.estimated_live_rows > ideal_split_rows;
                let plan_ref = Arc::clone(&seg.plan);
                if has_filters
                    && matches!(plan_ref.as_ref(), Plan::Zoned { .. } | Plan::Indexed { .. })
                {
                    // Collect lookups before zone runs can slice away their mapping.
                    let (indexes, data) = plan_ref.detach_indexes();
                    if !indexes.is_empty() {
                        seg.plan = data;
                        let task = lookup_rows(
                            indexes,
                            Arc::clone(request),
                            seg.physical_rows(),
                            scheduler,
                        );
                        next.push(FrontierSlot::LookingUpRows { seg, task });
                        continue;
                    }
                }
                match plan_ref.as_ref() {
                    Plan::Empty { .. } => {
                        stats.segments_pruned += 1;
                        continue;
                    }
                    Plan::Indexed { data, .. } => {
                        seg.plan = Arc::clone(data);
                        next.push(FrontierSlot::Unresolved(seg));
                    }
                    Plan::Lazy(lazy) => {
                        let Some(bound) = seg.lazy_demand(lazy.as_ref(), request) else {
                            stats.segments_pruned += 1;
                            stats.pruned_rows =
                                stats.pruned_rows.saturating_add(seg.estimated_live_rows);
                            continue;
                        };
                        if can_stop_lazy && seg.pending_deletes.is_none() {
                            next.push(FrontierSlot::Ready(seg));
                        } else {
                            stats.lazy_expansions += 1;
                            let task = NodeTask::new(
                                Arc::clone(lazy),
                                bound,
                                scheduler,
                                |node, q, node_io| Box::pin(q.expand_checked(node, node_io)),
                            );
                            next.push(FrontierSlot::ExpandingLazy { seg, task });
                        }
                    }
                    Plan::Visibility {
                        data,
                        visibility: crate::plan::RowVisibility::Preloaded(restriction),
                    } => {
                        restriction.validate(data)?;
                        let before = seg.estimated_live_rows;
                        seg.plan = Arc::clone(data);
                        seg.restrict(restriction.clone());
                        stats.pruned_rows = stats
                            .pruned_rows
                            .saturating_add(before.saturating_sub(seg.estimated_live_rows));
                        if seg.estimated_live_rows == 0 {
                            stats.segments_pruned += 1;
                        } else {
                            next.push(FrontierSlot::Unresolved(seg));
                        }
                    }
                    Plan::Visibility {
                        data,
                        visibility: crate::plan::RowVisibility::Deferred(deletes),
                    } => {
                        match deletes.preloaded() {
                            PreloadedDeletes::Excluded(init_mask) => {
                                seg.plan = Arc::clone(data);
                                if let Some(ready) = seg.apply_delete_mask(init_mask, stats) {
                                    next.push(FrontierSlot::Unresolved(ready));
                                }
                            }
                            PreloadedDeletes::Included(keep) => {
                                seg.plan = Arc::clone(data);
                                let excluded =
                                    RowSet::from_range(0..seg.physical_rows()).difference(keep);
                                if let Some(ready) = seg.apply_delete_mask(&excluded, stats) {
                                    next.push(FrontierSlot::Unresolved(ready));
                                }
                            }
                            PreloadedDeletes::Lazy if seg.pending_deletes.is_some() => {
                                // Resolve the outer mask before descending into another source.
                                Self::finalize_or_fetch_deletes(seg, scheduler, &mut next);
                            }
                            PreloadedDeletes::Lazy => {
                                // Prune data before requesting delete-file I/O.
                                seg.plan = Arc::clone(data);
                                seg.pending_deletes = Some(Arc::clone(deletes));
                                next.push(FrontierSlot::Unresolved(seg));
                            }
                        }
                    }
                    Plan::Zoned {
                        data,
                        zones: evidence,
                    } => {
                        let Some(evidence) = evidence.partition(data) else {
                            seg.plan = Arc::clone(data);
                            next.push(FrontierSlot::Unresolved(seg));
                            continue;
                        };
                        if let Some(bounds) = has_filters
                            .then(|| evidence.zone_bounds())
                            .filter(|bounds| !bounds.is_empty() && bounds.covers_plan(data))
                        {
                            stats.zones_evaluated += bounds.len();
                            let task = prune_zones(
                                Arc::clone(evidence),
                                bounds,
                                Arc::clone(data),
                                seg.live_rows(),
                                Arc::clone(request),
                                scheduler,
                            );
                            next.push(FrontierSlot::PruningZones {
                                seg,
                                data: Arc::clone(data),
                                task,
                            });
                        } else if request.program().is_scalar_aggregate()
                            && seg.estimated_live_rows <= ideal_split_rows
                            && !Self::contains_unresolved_inner(data, false, !can_stop_lazy)
                        {
                            // Keep the zone summary available for a whole-segment aggregate.
                            Self::finalize_or_fetch_deletes(seg, scheduler, &mut next);
                        } else if Self::should_descend_sequence(
                            data,
                            needs_more_parts,
                            has_filters,
                            !can_stop_lazy,
                        ) {
                            seg.plan = Arc::clone(data);
                            next.push(FrontierSlot::Unresolved(seg));
                        } else {
                            Self::finalize_or_fetch_deletes(seg, scheduler, &mut next);
                        }
                    }
                    Plan::Concat(seq) => {
                        if let PartitionSequence::OnDemand(source) = seq
                            && (expansion_depth == ExpansionDepth::MinimalHierarchy
                                || source.is_chunk_sequence())
                            && !has_filters
                            && !seg.has_restrictions()
                            && seq.partition_count() > target_splits
                        {
                            seg.split_virtual_runs(ideal_split_rows, target_splits, &mut next)?;
                        } else if seg.pending_deletes.is_none()
                            && (seg.has_restrictions()
                                && matches!(seq, PartitionSequence::OnDemand(_))
                                || Self::should_descend_sequence(
                                    &seg.plan,
                                    needs_more_parts,
                                    has_filters,
                                    !can_stop_lazy,
                                ))
                        {
                            Self::expand_partitions(&seg, seq, request, &mut next)?;
                        } else {
                            Self::finalize_or_fetch_deletes(seg, scheduler, &mut next);
                        }
                    }
                    Plan::Struct { .. } if has_filters => {
                        seg.apply_field_proofs(request, stats)?;
                        if seg.estimated_live_rows == 0 {
                            stats.segments_pruned += 1;
                        } else {
                            Self::finalize_or_fetch_deletes(seg, scheduler, &mut next);
                        }
                    }
                    Plan::Struct { .. }
                    | Plan::Leaf(_)
                    | Plan::Dict { .. }
                    | Plan::List { .. }
                    | Plan::AsyncLeaf(_) => {
                        Self::finalize_or_fetch_deletes(seg, scheduler, &mut next);
                    }
                }
            }

            *candidates = next;
            if !candidates
                .iter()
                .any(|s| matches!(s, FrontierSlot::Unresolved(_)))
            {
                return Ok(());
            }
        }
    }

    fn finalize_or_fetch_deletes(
        mut seg: PlanSegment,
        scheduler: &Arc<IoScheduler>,
        next: &mut Vec<FrontierSlot>,
    ) {
        let Some(del_src) = seg.pending_deletes.take() else {
            next.push(FrontierSlot::Ready(seg));
            return;
        };
        let surviving = seg.live_rows();
        let task = NodeTask::new(del_src, surviving, scheduler, |ds, surv, node_io| {
            ds.fetch_deleted(surv, node_io)
        });
        next.push(FrontierSlot::FetchingDeletes { seg, task });
    }

    fn should_descend_sequence(
        plan: &Plan,
        needs_more_parts: bool,
        has_filters: bool,
        expand_lazy: bool,
    ) -> bool {
        if Self::contains_unresolved_inner(plan, has_filters, expand_lazy) {
            return true;
        }
        if let Plan::Zoned { data, zones } = plan
            && zones.partition(data).is_none()
        {
            return Self::should_descend_sequence(data, needs_more_parts, has_filters, expand_lazy);
        }
        let Plan::Concat(seq) = plan else {
            return false;
        };
        // Look through stored singletons without opening deferred descriptors.
        if let PartitionSequence::Stored(children) = seq
            && let [only] = &children[..]
        {
            return Self::should_descend_sequence(only, needs_more_parts, has_filters, expand_lazy);
        }
        needs_more_parts && seq.partition_count() > 0
    }

    fn contains_unresolved_inner(plan: &Plan, has_filters: bool, expand_lazy: bool) -> bool {
        match plan {
            Plan::Zoned { data, zones } if zones.partition(data).is_none() => {
                Self::contains_unresolved_inner(data, has_filters, expand_lazy)
            }
            Plan::Lazy(_) => expand_lazy,
            Plan::Visibility { .. } => true,
            Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => {
                has_filters || Self::contains_unresolved_inner(data, has_filters, expand_lazy)
            }
            Plan::Concat(PartitionSequence::Stored(children)) => children
                .iter()
                .any(|c| Self::contains_unresolved_inner(c, has_filters, expand_lazy)),
            Plan::Concat(PartitionSequence::OnDemand(source)) => {
                has_filters || (expand_lazy && !source.is_chunk_sequence())
            }
            _ => false,
        }
    }
}
