//! Resume suspended scouts and leases when their format operations complete.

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
                PendingNode::ScoutDelete { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => (task.flushed_fetches() > 0, "DeleteSource::fetch_deleted"),
                    Poll::Ready(Err(e)) => {
                        self.frontier.finish_scout();
                        return Err(e);
                    }
                    Poll::Ready(Ok(deleted)) => {
                        let PendingNode::ScoutDelete {
                            row_range,
                            data,
                            satisfaction,
                            retained_evidence,
                            live_rows,
                            delete_digest,
                            ..
                        } = pending
                        else {
                            vortex_bail!("PendingNode variant mismatch");
                        };
                        let surviving = live_rows.difference(&deleted);
                        if surviving.is_empty() {
                            self.output.mark_pruned(row_range);
                            self.frontier.finish_scout();
                            return Ok(true);
                        }
                        self.frontier.push_lease_with_satisfaction(
                            Lease::with_evidence(row_range, surviving, data, retained_evidence)
                                .with_opaque_deletes(delete_digest.is_none()),
                            satisfaction,
                        );
                        self.frontier.finish_scout();
                        return Ok(true);
                    }
                },
                PendingNode::ScoutLazy { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => (task.flushed_fetches() > 0, "LazyNode::expand"),
                    Poll::Ready(Err(e)) => {
                        self.frontier.finish_scout();
                        return Err(e);
                    }
                    Poll::Ready(Ok(expanded)) => {
                        let PendingNode::ScoutLazy {
                            row_range,
                            satisfaction,
                            retained_evidence,
                            lazy_cache_meta,
                            ..
                        } = pending
                        else {
                            vortex_bail!("PendingNode variant mismatch");
                        };
                        let expanded_rows = expanded.row_count();
                        if expanded.is_proven_empty() {
                            if let Some(rc) = lazy_cache_meta {
                                self.maybe_enqueue_empty_result_cache(rc);
                            }
                            self.output.mark_pruned(row_range);
                        } else {
                            let effective_range = if self.output.order_buffer().is_none() {
                                row_range.start..row_range.start.saturating_add(expanded_rows)
                            } else {
                                row_range
                            };
                            if let Plan::Sequence(seq) = expanded.as_ref()
                                && seq.len() > 1
                            {
                                let eff_seq: Arc<dyn crate::plan::PlanSequence> =
                                    if self.output.is_reverse_rows() {
                                        Arc::new(crate::scan::driver::ReversedPlanSequence::new(
                                            Arc::clone(seq),
                                        ))
                                    } else {
                                        Arc::clone(seq)
                                    };
                                let run = Arc::new(
                                    ConcatRun::from_sequence(
                                        effective_range.start,
                                        eff_seq,
                                        SeekGranularity::Row,
                                    )
                                    .with_satisfaction(satisfaction)
                                    .with_retained_evidence(retained_evidence),
                                );
                                self.adopt_concat_run(run);
                            } else if let Plan::Concat(children) = expanded.as_ref()
                                && children.len() > 1
                            {
                                let eff_children = if self.output.is_reverse_rows() {
                                    children.iter().rev().cloned().collect()
                                } else {
                                    children.to_vec()
                                };
                                let run = Arc::new(
                                    ConcatRun::new(
                                        effective_range.start,
                                        eff_children,
                                        SeekGranularity::Row,
                                    )
                                    .with_satisfaction(satisfaction)
                                    .with_retained_evidence(retained_evidence),
                                );
                                self.adopt_concat_run(run);
                            } else if let Some(rc) = lazy_cache_meta
                                && expanded.cache_identity().is_none()
                                && matches!(
                                    expanded.as_ref(),
                                    Plan::Struct { .. }
                                        | Plan::Leaf(_)
                                        | Plan::Dict { .. }
                                        | Plan::List { .. }
                                        | Plan::Nested(_)
                                )
                            {
                                let mut state = LeaseState::new(
                                    Lease::with_evidence(
                                        effective_range,
                                        RowSet::from_range(0..expanded_rows),
                                        expanded,
                                        retained_evidence,
                                    ),
                                    satisfaction,
                                );
                                state.pending_result_cache = Some(rc);
                                self.frontier.finish_scout();
                                self.start_lease(state, false)?;
                                return Ok(true);
                            } else {
                                self.frontier.push_scout_with_context(
                                    Scout {
                                        row_range: effective_range,
                                        plan: expanded,
                                    },
                                    satisfaction,
                                    retained_evidence,
                                );
                            }
                        }
                        self.frontier.finish_scout();
                        return Ok(true);
                    }
                },
                PendingNode::LeaseDelete { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => (task.flushed_fetches() > 0, "DeleteSource::fetch_deleted"),
                    Poll::Ready(Err(e)) => return Err(e),
                    Poll::Ready(Ok(deleted)) => {
                        let PendingNode::LeaseDelete {
                            mut state,
                            data,
                            delete_digest,
                            ..
                        } = pending
                        else {
                            vortex_bail!("PendingNode variant mismatch");
                        };
                        state.lease.has_opaque_deletes |= delete_digest.is_none();
                        state.lease.live_rows = state.lease.live_rows.difference(&deleted);
                        if state.lease.live_rows.is_empty() {
                            self.prune_lease(state);
                            return Ok(true);
                        }
                        state.lease.plan = data;
                        self.start_lease(state, false)?;
                        return Ok(true);
                    }
                },
                PendingNode::LeaseLazy { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => (task.flushed_fetches() > 0, "LazyNode::expand"),
                    Poll::Ready(Err(e)) => return Err(e),
                    Poll::Ready(Ok(expanded)) => {
                        let PendingNode::LeaseLazy { mut state, .. } = pending else {
                            vortex_bail!("PendingNode variant mismatch");
                        };
                        state.lease.plan = expanded;
                        self.start_lease(state, false)?;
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
                            false,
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
                                state.nested_cache.push((key, arr));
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
                            mut state,
                            carried_bufs,
                            continuation,
                            ..
                        } = pending
                        else {
                            vortex_bail!("PendingNode variant mismatch");
                        };
                        if self.revalidate_satisfaction(&mut state.satisfaction) {
                            self.rerun_invalidated_dynamic_filter(state, &carried_bufs)?;
                            return Ok(true);
                        }
                        self.queue_decode(state, carried_bufs, continuation);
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
                        is_lookahead,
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
                    self.advance_filter_step(
                        state,
                        order,
                        step + 1,
                        next_active,
                        &carried_bufs,
                        is_lookahead,
                    )?;
                    return Ok(true);
                }
            };
            if waiter.has_advanced() {
                progressed = true;
                continue;
            }
            if !flushed && !self.scheduler.has_pending_io() && !waiter.has_advanced() {
                if matches!(
                    pending,
                    PendingNode::ScoutDelete { .. } | PendingNode::ScoutLazy { .. }
                ) {
                    self.frontier.finish_scout();
                }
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
