//! Resume suspended subtrees and payloads when their format operations complete.

use vortex_error::vortex_bail;

use super::*;

impl ScanWorker {
    pub(super) fn poll_pending_node_slot(
        &mut self,
        mut pending: PendingNodeTask,
        estimated_bytes: usize,
    ) -> VortexResult<bool> {
        let waker = Waker::from(Arc::clone(&self.wake_queue));
        let mut cx = Context::from_waker(&waker);

        match &mut pending {
            PendingNodeTask::Delete { task, .. } => match task.poll(&mut cx) {
                Poll::Pending => {}
                Poll::Ready(result) => {
                    let deleted = result?;
                    let PendingNodeTask::Delete {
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
                        self.registration.output.retire_if_placed(
                            subtree.subtree_context.row_placement.delivery_row_range(),
                        );
                    } else {
                        self.registration.frontier.publish(subtree, None);
                    }
                    return Ok(true);
                }
            },
            PendingNodeTask::Lazy { task, .. } => match task.poll(&mut cx) {
                Poll::Pending => {}
                Poll::Ready(result) => {
                    let PendingNodeTask::Lazy {
                        mut subtree,
                        discovery_guard: _discovery_guard,
                        step,
                        ..
                    } = pending
                    else {
                        unreachable!()
                    };
                    let result = result.and_then(|plan| {
                        let domain = plan.row_domain();
                        if !matches!(step, ExpansionStep::Expand { .. }) {
                            subtree
                                .subtree_context
                                .row_placement
                                .check_discovery(&subtree.plan, domain)?;
                        }
                        self.resolve_row_placement(
                            &mut subtree.subtree_context,
                            subtree.selection.is_some(),
                            &plan,
                            domain,
                        )?;
                        // A metadata load continues the same expansion. Its permit
                        // remains provisional until children are actually published.
                        if let ExpansionStep::Expand { scope, .. } = &step {
                            subtree.expanded(*scope);
                        }
                        Ok((plan, domain))
                    });
                    let (plan, domain) = match result {
                        Err(_) if matches!(step, ExpansionStep::SpeculativeMetadata) => {
                            self.registration.frontier.retry_metadata_load(subtree);
                            return Ok(true);
                        }
                        result => result?,
                    };
                    subtree.plan = plan;
                    if domain.exact_rows() == Some(0) {
                        if let ExpansionStep::Expand {
                            cache: Some(meta), ..
                        } = step
                        {
                            self.maybe_enqueue_empty_result_cache(meta);
                        }
                        self.registration.output.retire_if_placed(
                            subtree.subtree_context.row_placement.delivery_row_range(),
                        );
                    } else {
                        if let ExpansionStep::Expand { cache: meta, .. } = step
                            && subtree.plan.cache_identity().is_none()
                        {
                            subtree.cache = meta;
                        }
                        self.registration
                            .frontier
                            .publish(subtree, self.subtree_ranking.as_ref());
                    }
                    return Ok(true);
                }
            },
            PendingNodeTask::UnnestElemZones { task, .. } => match task.poll(&mut cx) {
                Poll::Pending => {}
                Poll::Ready(Err(e)) => return Err(e),
                Poll::Ready(Ok((pruned_rows, pruned_zones))) => {
                    let PendingNodeTask::UnnestElemZones {
                        mut execution,
                        target,
                        offsets_plan,
                        rem_offsets,
                        carried_bufs,
                        ..
                    } = pending
                    else {
                        vortex_bail!("PendingNodeTask variant mismatch");
                    };
                    if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                        self.rerun_invalidated_dynamic_filter(execution, &carried_bufs)?;
                        return Ok(true);
                    }
                    if pruned_zones > 0 {
                        self.stats.static_zones_pruned += pruned_zones;
                        self.flush_telemetry();
                    }
                    self.after_unnest_elem_zones_pruned(
                        execution,
                        target,
                        offsets_plan,
                        rem_offsets,
                        pruned_rows,
                        &carried_bufs,
                    )?;
                    return Ok(true);
                }
            },
            PendingNodeTask::MorselNested {
                execution, tasks, ..
            } => {
                let mut i = 0;
                while i < tasks.len() {
                    match tasks[i].1.poll(&mut cx) {
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Ready(Ok(arr)) => {
                            let (key, _) = tasks.swap_remove(i);
                            execution.decode_cache.insert_nested(key, arr);
                        }
                        Poll::Pending => {
                            i += 1;
                        }
                    }
                }
                if tasks.is_empty() {
                    let PendingNodeTask::MorselNested {
                        execution,
                        carried_bufs,
                        resume_point,
                        ..
                    } = pending
                    else {
                        vortex_bail!("PendingNodeTask variant mismatch");
                    };
                    self.resume_morsel(execution, resume_point, carried_bufs)?;
                    return Ok(true);
                }
            }
            PendingNodeTask::NestedFilter { task, .. } => {
                let Poll::Ready(outcome) = task.poll(&mut cx)? else {
                    self.slots.push(WorkerTask::PendingNodeTask {
                        pending,
                        estimated_bytes,
                    });
                    return Ok(false);
                };
                let PendingNodeTask::NestedFilter {
                    generation,
                    mut execution,
                    order,
                    step,
                    active_rows,
                    eval_rows,
                    is_partial,
                    carried_bufs,
                    ..
                } = pending
                else {
                    vortex_bail!("PendingNodeTask variant mismatch");
                };
                let c_idx = order[step];
                let next_active = if let Some(matched) = outcome {
                    self.apply_nested_filter(
                        &mut execution,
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
                    self.prune_morsel(execution);
                    return Ok(true);
                }
                if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                    execution.morsel.live_rows = next_active;
                    self.rerun_invalidated_dynamic_filter(execution, &carried_bufs)?;
                    return Ok(true);
                }
                self.advance_filter_step(execution, order, step + 1, next_active, &carried_bufs)?;
                return Ok(true);
            }
        };
        self.slots.push(WorkerTask::PendingNodeTask {
            pending,
            estimated_bytes,
        });
        Ok(false)
    }
}
