//! Resume suspended visits and payloads when their format operations complete.

use vortex_error::vortex_bail;

use super::*;

impl Worker {
    pub(super) fn poll_pending_node_slot(
        &mut self,
        mut pending: PendingNode,
        est_bytes: usize,
    ) -> VortexResult<bool> {
        let mut progressed = false;
        loop {
            let waiter = self.wake_queue.waiter();
            let waker = Waker::from(Arc::clone(&self.wake_bridge));
            let mut cx = Context::from_waker(&waker);

            let (flushed, operation) = match &mut pending {
                PendingNode::Delete { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => (task.flushed_fetches() > 0, "DeleteSource::fetch_deleted"),
                    Poll::Ready(result) => {
                        let deleted = result?;
                        let PendingNode::Delete {
                            mut visit,
                            hold: _hold,
                            ..
                        } = pending
                        else {
                            unreachable!()
                        };
                        let Some(selection) = visit.selection.as_mut() else {
                            vortex_bail!("deferred delete lost its addressed rows")
                        };
                        selection.rows = selection.rows.difference(&deleted);
                        if selection.rows.is_empty() {
                            self.shared
                                .output
                                .mark_pruned(visit.context.placement.delivery());
                        } else {
                            self.shared.frontier.publish(visit, None);
                        }
                        return Ok(true);
                    }
                },
                PendingNode::Lazy { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => (task.flushed_fetches() > 0, "LazyNode::expand"),
                    Poll::Ready(result) => {
                        let PendingNode::Lazy {
                            mut visit,
                            hold: _hold,
                            step,
                            ..
                        } = pending
                        else {
                            unreachable!()
                        };
                        let result = result.and_then(|plan| {
                            if !matches!(step, LazyStep::Expand(_)) {
                                visit
                                    .context
                                    .placement
                                    .check_discovery(&visit.plan, &plan)?;
                            }
                            self.bind_placement(
                                &mut visit.context,
                                visit.selection.is_some(),
                                &plan,
                            )?;
                            // A directory releases capacity before publishing
                            // its children, even a singleton behind a mask.
                            if matches!(
                                visit.plan.lazy_layout(),
                                Some(crate::plan::LazyLayout::Directory(_))
                            ) {
                                visit.context.grant = None;
                            }
                            Ok(plan)
                        });
                        visit.plan = match result {
                            Err(_) if matches!(step, LazyStep::Prefetch) => {
                                self.shared.frontier.retry_open(visit);
                                return Ok(true);
                            }
                            result => result?,
                        };
                        if visit.plan.is_proven_empty() {
                            if let LazyStep::Expand(Some(meta)) = step {
                                self.maybe_enqueue_empty_result_cache(meta);
                            }
                            self.shared
                                .output
                                .mark_pruned(visit.context.placement.delivery());
                        } else {
                            if let LazyStep::Expand(meta) = step
                                && visit.plan.cache_identity().is_none()
                            {
                                visit.cache = meta;
                            }
                            self.shared.frontier.publish(visit, self.visit_order());
                        }
                        return Ok(true);
                    }
                },
                PendingNode::UnnestElemZones { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => (task.flushed_fetches() > 0, "EvidenceSource::bind_zone_stat"),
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
                        if self.revalidate_satisfaction(&mut state.satisfaction) {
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
                    let mut any_ready = false;
                    let mut any_flushed = false;
                    while i < tasks.len() {
                        match tasks[i].1.poll(&mut cx) {
                            Poll::Ready(Err(e)) => return Err(e),
                            Poll::Ready(Ok(arr)) => {
                                let (key, _) = tasks.swap_remove(i);
                                state.selection.insert_nested(key, arr);
                                any_ready = true;
                            }
                            Poll::Pending => {
                                if tasks[i].1.flushed_fetches() > 0 {
                                    any_flushed = true;
                                }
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
                    if any_ready {
                        progressed = true;
                        continue;
                    }
                    (any_flushed, "NestedNode::execute")
                }
                PendingNode::NestedFilter { task, .. } => {
                    let (result, advanced) = self.poll_nested_filter(task)?;
                    let Poll::Ready(outcome) = result else {
                        self.slots
                            .push(PipelineSlot::PendingNode { pending, est_bytes });
                        return Ok(advanced);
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
                        let _ = state.span_guard.take();
                        return Ok(true);
                    }
                    if self.revalidate_satisfaction(&mut state.satisfaction) {
                        state.lease.live_rows = next_active;
                        self.rerun_invalidated_dynamic_filter(state, &carried_bufs)?;
                        return Ok(true);
                    }
                    self.advance_filter_step(state, order, step + 1, next_active, &carried_bufs)?;
                    return Ok(true);
                }
            };
            if waiter.has_advanced() {
                progressed = true;
                continue;
            }
            if !flushed && !self.shared.scheduler.has_pending_io() && !waiter.has_advanced() {
                vortex_bail!(
                    "{operation} returned Poll::Pending with zero I/O submitted or in flight"
                );
            }
            self.slots
                .push(PipelineSlot::PendingNode { pending, est_bytes });
            return Ok(progressed);
        }
    }
}
