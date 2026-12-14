//! Resume suspended subtrees and payloads when their format operations complete.

use vortex_error::vortex_bail;

use super::*;

impl Worker {
    pub(super) fn poll_pending_node_slot(
        &mut self,
        mut pending: PendingNode,
        est_bytes: usize,
    ) -> VortexResult<bool> {
        let waker = Waker::from(Arc::clone(&self.wake_queue));
        let mut cx = Context::from_waker(&waker);

        match &mut pending {
            PendingNode::Delete { task, .. } => match task.poll(&mut cx) {
                Poll::Pending => {}
                Poll::Ready(result) => {
                    let deleted = result?;
                    let PendingNode::Delete {
                        mut subtree,
                        discovery_guard: _discovery_guard,
                        ..
                    } = pending
                    else {
                        unreachable!()
                    };
                    let Some(selection) = subtree.selection.as_mut() else {
                        vortex_bail!("deferred delete lost its addressed rows")
                    };
                    selection.live_rows = selection.live_rows.difference(&deleted);
                    if selection.live_rows.is_empty() {
                        self.shared
                            .output
                            .mark_pruned(subtree.subtree_context.row_placement.delivery());
                    } else {
                        self.shared.frontier.publish(subtree, None);
                    }
                    return Ok(true);
                }
            },
            PendingNode::Lazy { task, .. } => match task.poll(&mut cx) {
                Poll::Pending => {}
                Poll::Ready(result) => {
                    let PendingNode::Lazy {
                        mut subtree,
                        discovery_guard: _discovery_guard,
                        step,
                        ..
                    } = pending
                    else {
                        unreachable!()
                    };
                    let result = result.and_then(|plan| {
                        if !matches!(step, LazyStep::Expand(_)) {
                            subtree
                                .subtree_context
                                .row_placement
                                .check_discovery(&subtree.plan, &plan)?;
                        }
                        self.resolve_row_placement(
                            &mut subtree.subtree_context,
                            subtree.selection.is_some(),
                            &plan,
                        )?;
                        let directory = matches!(
                            subtree.plan.lazy_layout(),
                            Some(crate::plan::LazyLayout::Directory)
                        );
                        subtree.opened(directory);
                        Ok(plan)
                    });
                    subtree.plan = match result {
                        Err(_) if matches!(step, LazyStep::Prefetch) => {
                            self.shared.frontier.retry_open(subtree);
                            return Ok(true);
                        }
                        result => result?,
                    };
                    if subtree.plan.is_proven_empty() {
                        if let LazyStep::Expand(Some(meta)) = step {
                            self.maybe_enqueue_empty_result_cache(meta);
                        }
                        self.shared
                            .output
                            .mark_pruned(subtree.subtree_context.row_placement.delivery());
                    } else {
                        if let LazyStep::Expand(meta) = step
                            && subtree.plan.cache_identity().is_none()
                        {
                            subtree.cache = meta;
                        }
                        self.shared
                            .frontier
                            .publish(subtree, self.priority_order.as_ref());
                    }
                    return Ok(true);
                }
            },
            PendingNode::UnnestElemZones { task, .. } => match task.poll(&mut cx) {
                Poll::Pending => {}
                Poll::Ready(Err(e)) => return Err(e),
                Poll::Ready(Ok((pruned_rows, pruned_zones))) => {
                    let PendingNode::UnnestElemZones {
                        mut state,
                        target,
                        offsets_plan,
                        rem_offsets,
                        carried_bufs,
                        ..
                    } = pending
                    else {
                        vortex_bail!("PendingNode variant mismatch");
                    };
                    if self.revalidate_satisfaction(&mut state.conjunct_satisfaction) {
                        self.rerun_invalidated_dynamic_filter(state, &carried_bufs)?;
                        return Ok(true);
                    }
                    if pruned_zones > 0 {
                        self.stats.zones_pruned_static += pruned_zones;
                        self.flush_telemetry();
                    }
                    self.after_unnest_elem_zones_pruned(
                        state,
                        target,
                        offsets_plan,
                        rem_offsets,
                        pruned_rows,
                        &carried_bufs,
                    )?;
                    return Ok(true);
                }
            },
            PendingNode::LeaseNested { state, tasks, .. } => {
                let mut i = 0;
                while i < tasks.len() {
                    match tasks[i].1.poll(&mut cx) {
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Ready(Ok(arr)) => {
                            let (key, _) = tasks.swap_remove(i);
                            state.selection.insert_nested(key, arr);
                        }
                        Poll::Pending => {
                            i += 1;
                        }
                    }
                }
                if tasks.is_empty() {
                    let PendingNode::LeaseNested {
                        state,
                        carried_bufs,
                        phase,
                        ..
                    } = pending
                    else {
                        vortex_bail!("PendingNode variant mismatch");
                    };
                    self.resume_phase(state, phase, carried_bufs)?;
                    return Ok(true);
                }
            }
            PendingNode::NestedFilter { task, .. } => {
                let Poll::Ready(outcome) = task.poll(&mut cx)? else {
                    self.slots
                        .push(PipelineSlot::PendingNode { pending, est_bytes });
                    return Ok(false);
                };
                let PendingNode::NestedFilter {
                    generation,
                    mut state,
                    order,
                    step,
                    active_rows,
                    eval_rows,
                    is_partial,
                    carried_bufs,
                    ..
                } = pending
                else {
                    vortex_bail!("PendingNode variant mismatch");
                };
                let c_idx = order[step];
                let next_active = if let Some(matched) = outcome {
                    self.apply_nested_filter(
                        &mut state,
                        c_idx,
                        generation,
                        &active_rows,
                        &eval_rows,
                        is_partial,
                        matched,
                    )
                } else {
                    active_rows
                };
                if next_active.is_empty() {
                    self.prune_lease(state);
                    return Ok(true);
                }
                if self.revalidate_satisfaction(&mut state.conjunct_satisfaction) {
                    state.lease.live_rows = next_active;
                    self.rerun_invalidated_dynamic_filter(state, &carried_bufs)?;
                    return Ok(true);
                }
                self.advance_filter_step(state, order, step + 1, next_active, &carried_bufs)?;
                return Ok(true);
            }
        };
        self.slots
            .push(PipelineSlot::PendingNode { pending, est_bytes });
        Ok(false)
    }
}
