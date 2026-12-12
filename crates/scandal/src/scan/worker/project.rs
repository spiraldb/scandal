//! Lease dispatch, project/decode phase, async node polling, and struct-level aggregate folding.

use std::mem;

use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::Nullability;
use vortex_error::{vortex_bail, vortex_err};
use vortex_session::VortexSession;

use super::*;
use crate::plan::{Emit, ScanQuery};
use crate::scan::group_by::{
    build_zone_folded_group_batch, finalize_zone_agg_partials, try_fold_constant_zone_group,
};
use crate::scan::planner::fields::{FieldDemand, Projection};

impl Worker {
    pub(super) fn spawn_delete_task(
        &self,
        deletes: Arc<dyn DeleteSource>,
        live_rows: RowSet,
    ) -> NodeTask<VortexResult<RowSet>> {
        NodeTask::new(deletes, live_rows, &self.scheduler, |del, rows, io_cx| {
            del.fetch_deleted(rows, io_cx)
        })
    }

    pub(super) fn is_lazy_root(&self, lazy: &Arc<dyn LazyNode>) -> bool {
        self.root
            .as_ref()
            .is_some_and(|root| std::ptr::addr_eq(Arc::as_ptr(root), Arc::as_ptr(lazy)))
    }

    pub(super) fn spawn_lazy_task(
        &self,
        lazy: Arc<dyn LazyNode>,
        query: Arc<ScanQuery>,
    ) -> NodeTask<VortexResult<Arc<Plan>>> {
        let request = if self.is_lazy_root(&lazy) {
            (*self.planner.request).clone().with_region(query)
        } else {
            self.planner.request.below(query)
        };
        NodeTask::new_in_scope(
            lazy,
            request,
            Arc::clone(&self.io_scope),
            |node, q, io_cx| node.expand(q, io_cx),
        )
    }

    pub(super) fn spawn_nested_task(
        &self,
        nested: Arc<dyn NestedNode>,
        rows: RowSet,
        masks: Vec<FieldMask>,
    ) -> NodeTask<VortexResult<ArrayRef>> {
        let gate = self.late_mat_gate;
        NodeTask::new_in_scope(
            nested,
            (rows, masks),
            Arc::clone(&self.io_scope),
            move |node, (r, m), io_cx| {
                io_cx.set_late_mat_gate(gate);
                node.execute(r, m, io_cx)
            },
        )
    }

    pub(super) fn spawn_nested_tasks(
        &self,
        uncached_nested: Vec<PendingNestedNode>,
    ) -> Vec<(NestedCacheKey, NodeTask<VortexResult<ArrayRef>>)> {
        uncached_nested
            .into_iter()
            .map(|(path, rows, masks, node)| {
                let task =
                    self.spawn_nested_task(Arc::clone(node.arc()), rows.clone(), masks.clone());
                ((path, rows, masks), task)
            })
            .collect()
    }

    pub(super) fn spawn_nested_filter_task(
        &self,
        nested: Arc<dyn NestedNode>,
        rows: RowSet,
        predicate: BoundExpression,
    ) -> NodeTask<Option<VortexResult<RowSet>>> {
        let gate = self.late_mat_gate;
        NodeTask::new_in_scope(
            nested,
            (rows, predicate),
            Arc::clone(&self.io_scope),
            move |node, (r, pred), io_cx| {
                io_cx.set_late_mat_gate(gate);
                Box::pin(async move { Some(node.eval_filter(r, pred, io_cx)?.await) })
            },
        )
    }

    pub(super) fn poll_nested_filter(
        &self,
        task: &mut NodeTask<Option<VortexResult<RowSet>>>,
    ) -> VortexResult<(Poll<Option<RowSet>>, bool)> {
        let mut progressed = false;
        let waker = Waker::from(Arc::clone(&self.wake_bridge));
        let mut cx = Context::from_waker(&waker);
        loop {
            let waiter = self.wake_queue.waiter();
            if let Poll::Ready(outcome) = task.poll(&mut cx) {
                return Ok((Poll::Ready(outcome.transpose()?), true));
            }
            let has_io = task.flushed_fetches() > 0 || self.scheduler.has_pending_io();
            if waiter.has_advanced() {
                progressed = true;
                continue;
            }
            if !has_io {
                vortex_bail!(
                    "NestedNode::eval_filter returned Poll::Pending with zero I/O submitted or in flight"
                );
            }
            return Ok((Poll::Pending, progressed));
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn apply_nested_filter(
        &mut self,
        state: &mut LeaseState,
        c_idx: usize,
        generation: Option<u64>,
        active_rows: &RowSet,
        eval_rows: &RowSet,
        is_partial: bool,
        matched: RowSet,
    ) -> RowSet {
        let matched = matched.intersect(eval_rows);
        let next_active = if is_partial {
            active_rows.difference(eval_rows).union(&matched)
        } else {
            matched
        };
        self.bindings
            .ewma
            .record(c_idx, next_active.len(), active_rows.len().max(1), 0);
        if let Some(slot) = state.satisfaction.get_mut(c_idx) {
            *slot = ConjunctSatisfaction::satisfied_for(generation);
        }
        next_active
    }

    pub(super) fn spawn_unnest_elem_zones_task(
        &self,
        elem_plan: Arc<Plan>,
        elem_rows: RowSet,
        elem_conjuncts: Vec<CompiledConjunct>,
    ) -> NodeTask<VortexResult<(RowSet, u64)>> {
        let args = UnnestElemZonesTaskArgs {
            elem_rows,
            elem_conjuncts,
            session: self.session.clone(),
        };
        NodeTask::new(elem_plan, args, &self.scheduler, |plan, a, io_cx| {
            Box::pin(async move {
                let mut exec_ctx = ExecutionCtx::new(a.session.clone());
                super::unnest::prune_elem_zones_async(
                    plan,
                    a.elem_rows.clone(),
                    &a.elem_conjuncts,
                    io_cx,
                    &mut exec_ctx,
                )
                .await
            })
        })
    }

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

            match &mut pending {
                PendingNode::ScoutDelete { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            progressed = true;
                            continue;
                        }
                        if task.flushed_fetches() == 0
                            && !self.scheduler.has_pending_io()
                            && !waiter.has_advanced()
                        {
                            self.frontier.finish_scout();
                            vortex_bail!(
                                "DeleteSource::fetch_deleted returned Poll::Pending with zero I/O submitted or in flight"
                            );
                        }
                        self.slots
                            .push(PipelineSlot::PendingNode { pending, est_bytes });
                        return Ok(progressed);
                    }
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
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            progressed = true;
                            continue;
                        }
                        if task.flushed_fetches() == 0
                            && !self.scheduler.has_pending_io()
                            && !waiter.has_advanced()
                        {
                            self.frontier.finish_scout();
                            vortex_bail!(
                                "LazyNode::expand returned Poll::Pending with zero I/O submitted or in flight"
                            );
                        }
                        self.slots
                            .push(PipelineSlot::PendingNode { pending, est_bytes });
                        return Ok(progressed);
                    }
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
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            progressed = true;
                            continue;
                        }
                        if task.flushed_fetches() == 0
                            && !self.scheduler.has_pending_io()
                            && !waiter.has_advanced()
                        {
                            vortex_bail!(
                                "DeleteSource::fetch_deleted returned Poll::Pending with zero I/O submitted or in flight"
                            );
                        }
                        self.slots
                            .push(PipelineSlot::PendingNode { pending, est_bytes });
                        return Ok(progressed);
                    }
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
                            if let Some(guard) = state.span_guard.take() {
                                drop(guard);
                            } else {
                                self.output.mark_pruned(state.lease.row_range);
                            }
                            return Ok(true);
                        }
                        state.lease.plan = data;
                        self.start_lease(state, false)?;
                        return Ok(true);
                    }
                },
                PendingNode::LeaseLazy { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            progressed = true;
                            continue;
                        }
                        if task.flushed_fetches() == 0
                            && !self.scheduler.has_pending_io()
                            && !waiter.has_advanced()
                        {
                            vortex_bail!(
                                "LazyNode::expand returned Poll::Pending with zero I/O submitted or in flight"
                            );
                        }
                        self.slots
                            .push(PipelineSlot::PendingNode { pending, est_bytes });
                        return Ok(progressed);
                    }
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
                        match continuation {
                            LeaseNestedContinuation::DecodeLease => {
                                self.queue_decode_lease_compute(state, carried_bufs);
                            }
                            LeaseNestedContinuation::DistinctDictValues {
                                values_plan,
                                key_dtype,
                            } => {
                                let est_bytes = carried_bufs.total_bytes();
                                let work = ComputeWork::new(
                                    false,
                                    self.lease_runtime(),
                                    state,
                                    carried_bufs,
                                    ComputeKind::DecodeDistinctDictValues {
                                        values_plan,
                                        key_dtype,
                                    },
                                );
                                self.push_ready_compute(work, est_bytes);
                            }
                            LeaseNestedContinuation::UnnestDecode { target, final_plan } => {
                                let est_bytes = carried_bufs.total_bytes();
                                let work = ComputeWork::new(
                                    false,
                                    self.lease_runtime(),
                                    state,
                                    carried_bufs,
                                    ComputeKind::UnnestDecode { target, final_plan },
                                );
                                self.push_ready_compute(work, est_bytes);
                            }
                        }
                        return Ok(true);
                    }
                    if any_ready || waiter.has_advanced() {
                        progressed = true;
                        continue;
                    }
                    if !any_flushed && !self.scheduler.has_pending_io() && !waiter.has_advanced() {
                        vortex_bail!(
                            "NestedNode::execute returned Poll::Pending with zero I/O submitted or in flight"
                        );
                    }
                    self.slots
                        .push(PipelineSlot::PendingNode { pending, est_bytes });
                    return Ok(progressed);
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
                PendingNode::UnnestElemZones { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            progressed = true;
                            continue;
                        }
                        if task.flushed_fetches() == 0
                            && !self.scheduler.has_pending_io()
                            && !waiter.has_advanced()
                        {
                            vortex_bail!(
                                "EvidenceSource::bind_zone_stat returned Poll::Pending with zero I/O submitted or in flight"
                            );
                        }
                        self.slots
                            .push(PipelineSlot::PendingNode { pending, est_bytes });
                        return Ok(progressed);
                    }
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
            }
        }
    }

    pub(super) fn start_lease(
        &mut self,
        mut state: LeaseState,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        self.ensure_satisfaction_len(&mut state.satisfaction);
        self.revalidate_satisfaction(&mut state.satisfaction);
        if self.is_past_limit_cutoff(state.lease.row_range.start) {
            self.telemetry.mark_cancelled_early();
            if let Some(guard) = state.span_guard.take() {
                drop(guard);
            } else {
                self.output.mark_pruned(state.lease.row_range);
            }
            return Ok(());
        }
        let global_range = state.lease.row_range.clone();
        if !self.prune_live_rows_with_retained_evidence(
            &global_range,
            &mut state.lease.live_rows,
            &mut state.lease.lease_evidence,
        )? {
            if let Some(guard) = state.span_guard.take() {
                drop(guard);
            } else {
                self.output.mark_pruned(state.lease.row_range);
            }
            return Ok(());
        }

        loop {
            let cur_plan = Arc::clone(&state.lease.plan);
            if !state.lease.row_range.is_empty() && cur_plan.is_proven_empty() {
                if state.span_guard.is_none() {
                    self.output.mark_pruned(state.lease.row_range);
                }
                return Ok(());
            }
            match cur_plan.as_ref() {
                Plan::Empty { .. } => {
                    if let Some(guard) = state.span_guard.take() {
                        drop(guard);
                    } else {
                        self.output.mark_pruned(state.lease.row_range);
                    }
                    return Ok(());
                }
                Plan::Deleted { data, deletes } => {
                    let delete_digest = deletes.cache_digest();
                    state.lease.has_opaque_deletes |= delete_digest.is_none();
                    if let DeleteAction::Keep(surviving) =
                        DeleteAction::choose(deletes.preloaded(), &state.lease.live_rows)
                    {
                        state.lease.live_rows = surviving;
                        if state.lease.live_rows.is_empty() {
                            if let Some(guard) = state.span_guard.take() {
                                drop(guard);
                            } else {
                                self.output.mark_pruned(state.lease.row_range);
                            }
                            return Ok(());
                        }
                        state.lease.plan = Arc::clone(data);
                    } else {
                        let task = self
                            .spawn_delete_task(Arc::clone(deletes), state.lease.live_rows.clone());
                        let pending = PendingNode::LeaseDelete {
                            state,
                            data: Arc::clone(data),
                            delete_digest,
                            task,
                        };
                        let _ = self.poll_pending_node_slot(pending, 0)?;
                        return Ok(());
                    }
                }
                Plan::Indexed { data, evidence } => {
                    state.lease.plan = Arc::clone(data);
                    let bounds = evidence.zone_bounds();
                    if bounds.is_empty() || !bounds.covers_plan(data) {
                        continue;
                    }
                    let acquisition = self.acquire_region(
                        evidence,
                        data,
                        &bounds,
                        &state.lease.live_rows,
                        &state.satisfaction,
                    )?;
                    if !self.output.is_reverse_rows()
                        && self.planner.has_any_dynamic_conjunct()
                        && evidence.zone_stat_cost() == EvidenceCost::InMemory
                    {
                        state.lease.lease_evidence.evidence.push(RetainedEvidence {
                            source: Arc::clone(evidence),
                            base_row_offset: state.lease.row_range.start,
                            evaluated_dyn_gens: self.current_dyn_gens(),
                        });
                    }
                    match acquisition {
                        evidence::Acquisition::Ready(progress) => {
                            if !self.apply_lease_evidence(&mut state, &bounds, progress) {
                                return Ok(());
                            }
                        }
                        evidence::Acquisition::Pending {
                            task,
                            bytes,
                            overlap,
                        } => {
                            let pending = PendingEvidence::Lease {
                                overlap,
                                state,
                                bounds,
                                is_lookahead,
                                task,
                            };
                            self.poll_pending_evidence_slot(pending, bytes)?;
                            return Ok(());
                        }
                    }
                }
                Plan::Lazy(lazy) => {
                    // A lease already owns physical row indices. Even a full
                    // selection can carry partial proofs in that domain.
                    let query =
                        self.planner
                            .lazy_scan_query(lazy.dtype(), &state.satisfaction, true);
                    if query.is_empty() || lazy.prune(&query) == crate::plan::PruneDecision::Prune {
                        if let Some(guard) = state.span_guard.take() {
                            drop(guard);
                        } else {
                            self.output.mark_pruned(state.lease.row_range);
                        }
                        return Ok(());
                    }
                    if !(self.planner.request.deletes.is_some() && self.is_lazy_root(lazy))
                        && let Some(files) = lazy.file_layout()
                    {
                        state.lease.plan = Arc::clone(files);
                        continue;
                    }
                    let task = self.spawn_lazy_task(Arc::clone(lazy), query);
                    let pending = PendingNode::LeaseLazy { state, task };
                    let _ = self.poll_pending_node_slot(pending, 0)?;
                    return Ok(());
                }
                Plan::Sequence(seq) => {
                    if seq.is_empty() {
                        if let Some(guard) = state.span_guard.take() {
                            drop(guard);
                        } else {
                            self.output.mark_pruned(state.lease.row_range);
                        }
                        return Ok(());
                    }
                    if seq.len() == 1
                        && (!seq.may_open_files() || state.lease.lease_evidence.grant.is_some())
                    {
                        let runtime_query =
                            self.planner
                                .sequence_query(seq.dtype(), &state.satisfaction, true);
                        state.lease.plan = seq.materialize(0, runtime_query.as_deref())?;
                        continue;
                    }
                    let _ = state.span_guard.take();
                    self.push_sliced_leases_with_deletes(
                        state.lease.row_range,
                        &cur_plan,
                        state.lease.live_rows,
                        &state.satisfaction,
                        &state.lease.lease_evidence,
                        state.lease.has_opaque_deletes,
                    )?;
                    return Ok(());
                }
                Plan::Concat(children) => {
                    if children.is_empty() {
                        if let Some(guard) = state.span_guard.take() {
                            drop(guard);
                        } else {
                            self.output.mark_pruned(state.lease.row_range);
                        }
                        return Ok(());
                    }
                    if children.len() == 1
                        && (!crate::scan::frontier::is_file(&children[0])
                            || state.lease.lease_evidence.grant.is_some())
                    {
                        state.lease.plan = Arc::clone(&children[0]);
                        continue;
                    }
                    let _ = state.span_guard.take();
                    self.push_sliced_leases_with_deletes(
                        state.lease.row_range,
                        &cur_plan,
                        state.lease.live_rows,
                        &state.satisfaction,
                        &state.lease.lease_evidence,
                        state.lease.has_opaque_deletes,
                    )?;
                    return Ok(());
                }
                _ => break,
            }
        }

        if state.span_guard.is_none()
            && let Some(ob) = self.output.order_buffer()
        {
            state.span_guard = Some(ob.guard(state.lease.row_range.clone()));
        }

        if state.pending_result_cache.is_none()
            && self.try_start_lease_kv_lookup(&mut state, is_lookahead)?
        {
            return Ok(());
        }

        self.continue_lease_after_kv_miss(state, is_lookahead)
    }

    pub(super) fn continue_lease_after_kv_miss(
        &mut self,
        mut state: LeaseState,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        if !self.resolve_dynamic_snapshots_on_lease(&mut state) {
            return Ok(());
        }
        if !self.output.has_row_limit() && !self.planner.request.blueprint.uses_zone_aggregates() {
            for (c_idx, conj) in self.planner.request.blueprint.conjuncts.iter().enumerate() {
                if conj.is_advisory_dynamic()
                    && state.satisfaction.get(c_idx).is_none_or(|s| !s.is_all())
                {
                    let cur_gen = self.conjunct_dyn_gen(c_idx);
                    if self
                        .bindings
                        .ewma
                        .should_skip_advisory_dynamic(c_idx, cur_gen)
                        && let Some(slot) = state.satisfaction.get_mut(c_idx)
                    {
                        *slot = ConjunctSatisfaction::AllAtGen(cur_gen);
                    }
                }
            }
        }

        if FieldDemand::filter_first(
            &state.lease.plan,
            self.has_unsatisfied_conjuncts(&state.satisfaction),
        ) {
            return self.start_filter_then_project(state, is_lookahead);
        }

        self.start_project_phase(state, &ReadBuffers::empty(), is_lookahead)
    }

    fn maybe_append_speculative_list_reads(
        &self,
        state: &LeaseState,
        needed_cols: &ColMask,
        bufs: &ReadBuffers,
        missing: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        if self.planner.request.blueprint.is_unnest()
            || self.late_mat_gate.mode == crate::kernel::LateMaterializationMode::AlwaysLate
        {
            return Ok(());
        }
        let mut candidates = Vec::new();
        state.collect_speculative_list_candidates(
            &self.planner.request.blueprint,
            &state.lease.plan,
            &state.lease.live_rows,
            needed_cols,
            &mut candidates,
        )?;
        if candidates.is_empty() {
            return Ok(());
        }
        let headroom_bytes = self.scheduler.prefetch_headroom_bytes() as u64;
        let pipelined_morsels = self.estimate_pipelined_wave_morsels();
        let mut used_headroom = 0_u64;
        for cand in candidates {
            let mut deduped: Vec<IoRequest> = Vec::new();
            for req in cand.reqs {
                if bufs.satisfies_request(&req) {
                    continue;
                }
                let placement = req.placement();
                if let Some(existing) = missing
                    .iter_mut()
                    .chain(deduped.iter_mut())
                    .find(|r| r.target == req.target && r.placement() == placement)
                {
                    if req.alignment() > existing.alignment() {
                        *existing = existing.with_alignment(req.alignment());
                    }
                    if req.scope_retain() && !existing.scope_retain() {
                        *existing = existing.with_scope_retain(true);
                    }
                    continue;
                }
                deduped.push(req);
            }
            if deduped.is_empty() {
                continue;
            }
            let elem_bytes: u64 = deduped
                .iter()
                .map(|r| r.target.read.len() as u64)
                .fold(0_u64, u64::saturating_add);
            let obj_id = deduped[0].target.object;
            let profile = self
                .scheduler
                .latency_profile(obj_id)
                .unwrap_or_else(crate::kernel::ObjectLatencyProfile::in_memory);
            let rem_headroom = headroom_bytes.saturating_sub(used_headroom);
            let decision = self.late_mat_gate.evaluate_list_elements_prefetch(
                profile,
                elem_bytes,
                cand.live_rows_len,
                cand.list_row_count,
                cand.single_segment_elements,
                rem_headroom,
                pipelined_morsels,
            );
            if decision.should_fuse() {
                used_headroom = used_headroom.saturating_add(elem_bytes);
                missing.extend(deduped);
            }
        }
        Ok(())
    }

    // A later generation may require residual filtering on decoded parents.
    // Array-level UNNEST cannot resume a partly emitted physical list, so use
    // the array path from the outset for these dynamic parent predicates.
    fn needs_nested_parent_decode(&self, plan: &Plan) -> bool {
        self.planner.has_any_dynamic_conjunct()
            && self
                .planner
                .request
                .blueprint
                .conjuncts
                .iter()
                .zip(self.planner.updates.iter())
                .any(|(conj, updates)| {
                    updates.is_some()
                        && Self::contains_nested_plan_masked(
                            plan,
                            &masks_for_plan(plan, &conj.filter_cols),
                        )
                })
    }

    pub(super) fn start_project_phase(
        &mut self,
        mut state: LeaseState,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let FieldDemand {
            columns: needed_cols,
            projection,
        } = FieldDemand::choose(
            &self.planner.request.blueprint,
            self.planner.residuals(&state.satisfaction),
        );
        match projection {
            Projection::RowsOnly => {
                self.queue_decode_lease_compute(state, bufs.clone());
                return Ok(());
            }
            Projection::FoldAggregates => {
                if self.try_fold_struct_indexed_aggregates(&mut state)? {
                    let _ = state.span_guard.take();
                    return Ok(());
                }
            }
            Projection::FoldGroups => {
                if self.try_fold_struct_indexed_group_by(&mut state)? {
                    return Ok(());
                }
                if let Some((values_plan, key_dtype)) = FieldDemand::distinct_values(
                    &self.planner.request.blueprint,
                    &state.lease.plan,
                    state.lease.live_rows.len(),
                )? {
                    return self.start_distinct_dict_values_phase(
                        state,
                        values_plan,
                        key_dtype,
                        bufs,
                        is_lookahead,
                    );
                }
            }
            Projection::Unnest => {
                if !self.needs_nested_parent_decode(&state.lease.plan)
                    && let Some(spec) = self.planner.request.blueprint.unnest_spec()
                    && let Some(target) = super::unnest::try_resolve_unnest_list_target(
                        &state.lease.plan,
                        &spec.list_path,
                    )?
                {
                    return self.start_unnest_offsets_phase(state, target, bufs, is_lookahead);
                }
            }
            Projection::Decode => {}
        }

        let masks = masks_for_plan(&state.lease.plan, &needed_cols);
        if state.has_ready_unresolved_lists(
            &self.planner.request.blueprint,
            &state.lease.plan,
            &state.lease.live_rows,
            &masks,
            true,
            bufs,
        )? {
            let est_bytes = bufs.total_bytes();
            let work = ComputeWork::new(
                true,
                self.lease_runtime(),
                state,
                bufs.clone(),
                ComputeKind::ResolveProjectLists { masks },
            );
            self.push_ready_compute(work, est_bytes);
            return Ok(());
        }

        let mut reqs = Vec::new();
        state.collect_reads_masked(
            &self.planner.request.blueprint,
            &state.lease.plan,
            &state.lease.live_rows,
            &needed_cols,
            &mut reqs,
        )?;
        let mut missing: Vec<_> = reqs
            .iter()
            .filter(|r| !bufs.satisfies_request(r))
            .cloned()
            .collect();
        if !missing.is_empty() {
            self.maybe_append_speculative_list_reads(&state, &needed_cols, bufs, &mut missing)?;
            return self.submit_io(
                state,
                LeasePhase::Project,
                missing,
                bufs.clone(),
                is_lookahead,
            );
        }
        if !reqs.is_empty() {
            let mut next_bufs = bufs.clone();
            for r in &reqs {
                let _ = next_bufs.ensure_subrange_entry(r);
            }
            return self.finish_project_io(state, &next_bufs, false, is_lookahead);
        }
        self.finish_project_io(state, bufs, false, is_lookahead)
    }

    pub(super) fn finish_project_io(
        &mut self,
        state: LeaseState,
        bufs: &ReadBuffers,
        check_missing_reads: bool,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let needed_cols = FieldDemand::choose(
            &self.planner.request.blueprint,
            self.planner.residuals(&state.satisfaction),
        )
        .columns;
        let masks = masks_for_plan(&state.lease.plan, &needed_cols);
        if state.has_ready_unresolved_lists(
            &self.planner.request.blueprint,
            &state.lease.plan,
            &state.lease.live_rows,
            &masks,
            true,
            bufs,
        )? {
            let est_bytes = bufs.total_bytes();
            let work = ComputeWork::new(
                true,
                self.lease_runtime(),
                state,
                bufs.clone(),
                ComputeKind::ResolveProjectLists { masks },
            );
            self.push_ready_compute(work, est_bytes);
            return Ok(());
        }

        if check_missing_reads {
            let mut reqs = Vec::new();
            state.collect_reads_masked(
                &self.planner.request.blueprint,
                &state.lease.plan,
                &state.lease.live_rows,
                &needed_cols,
                &mut reqs,
            )?;
            let mut missing: Vec<_> = reqs
                .iter()
                .filter(|r| !bufs.satisfies_request(r))
                .cloned()
                .collect();
            if !missing.is_empty() {
                self.maybe_append_speculative_list_reads(&state, &needed_cols, bufs, &mut missing)?;
                return self.submit_io(
                    state,
                    LeasePhase::Project,
                    missing,
                    bufs.clone(),
                    is_lookahead,
                );
            }
            if !reqs.is_empty() {
                let mut next_bufs = bufs.clone();
                for r in &reqs {
                    let _ = next_bufs.ensure_subrange_entry(r);
                }
                return self.finish_project_io(state, &next_bufs, false, is_lookahead);
            }
        }

        let mut uncached_nested = Vec::new();
        state.collect_uncached_nested_nodes(
            &self.planner.request.blueprint,
            &state.lease.plan,
            &state.lease.live_rows,
            &masks,
            true,
            &mut uncached_nested,
        )?;
        if !uncached_nested.is_empty() {
            let tasks = self.spawn_nested_tasks(uncached_nested);
            let est_bytes = bufs.total_bytes();
            let pending = PendingNode::LeaseNested {
                state,
                carried_bufs: bufs.clone(),
                tasks,
                continuation: LeaseNestedContinuation::DecodeLease,
            };
            let _ = self.poll_pending_node_slot(pending, est_bytes)?;
            return Ok(());
        }

        self.queue_decode_lease_compute(state, bufs.clone());
        Ok(())
    }

    fn start_distinct_dict_values_phase(
        &mut self,
        state: LeaseState,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let val_rows = RowSet::from_range(0..values_plan.row_count());
        let mut reqs = Vec::new();
        state.collect_reads(
            &self.planner.request.blueprint,
            &values_plan,
            &val_rows,
            &mut reqs,
        )?;
        let missing: Vec<_> = reqs
            .into_iter()
            .filter(|r| !bufs.satisfies_request(r))
            .collect();
        if !missing.is_empty() {
            return self.submit_io(
                state,
                LeasePhase::DistinctDictValues {
                    values_plan,
                    key_dtype,
                },
                missing,
                bufs.clone(),
                is_lookahead,
            );
        }
        self.finish_distinct_dict_values_io(state, values_plan, key_dtype, bufs)
    }

    pub(super) fn finish_distinct_dict_values_io(
        &mut self,
        state: LeaseState,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        let val_rows = RowSet::from_range(0..values_plan.row_count());
        let mut uncached_nested = Vec::new();
        state.collect_uncached_nested_nodes(
            &self.planner.request.blueprint,
            &values_plan,
            &val_rows,
            &[FieldMask::All],
            false,
            &mut uncached_nested,
        )?;
        if !uncached_nested.is_empty() {
            let tasks = self.spawn_nested_tasks(uncached_nested);
            let est_bytes = bufs.total_bytes();
            let pending = PendingNode::LeaseNested {
                state,
                carried_bufs: bufs.clone(),
                tasks,
                continuation: LeaseNestedContinuation::DistinctDictValues {
                    values_plan,
                    key_dtype,
                },
            };
            let _ = self.poll_pending_node_slot(pending, est_bytes)?;
            return Ok(());
        }

        let est_bytes = bufs.total_bytes();
        let work = ComputeWork::new(
            false,
            self.lease_runtime(),
            state,
            bufs.clone(),
            ComputeKind::DecodeDistinctDictValues {
                values_plan,
                key_dtype,
            },
        );
        self.push_ready_compute(work, est_bytes);
        Ok(())
    }

    pub(super) fn queue_decode_lease_compute(&mut self, state: LeaseState, bufs: ReadBuffers) {
        let est_bytes = bufs.total_bytes();
        let work = ComputeWork::new(
            false,
            self.lease_runtime(),
            state,
            bufs,
            ComputeKind::DecodeLease,
        );
        self.push_ready_compute(work, est_bytes);
    }

    pub(super) fn start_unnest_offsets_phase(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let mut reqs = Vec::new();
        super::unnest::collect_unnest_offsets_reads(
            &state,
            &self.planner.request.blueprint,
            &target,
            &state.lease.live_rows,
            &mut reqs,
        )?;
        let missing: Vec<_> = reqs
            .into_iter()
            .filter(|r| !bufs.satisfies_request(r))
            .collect();
        if !missing.is_empty() {
            return self.submit_io(
                state,
                LeasePhase::UnnestOffsets { target },
                missing,
                bufs.clone(),
                is_lookahead,
            );
        }
        self.finish_unnest_offsets_io(state, target, bufs.clone())
    }

    pub(super) fn finish_unnest_offsets_io(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        bufs: ReadBuffers,
    ) -> VortexResult<()> {
        let est_bytes = bufs.total_bytes();
        let work = ComputeWork::new(
            true,
            self.lease_runtime(),
            state,
            bufs,
            ComputeKind::UnnestResolveOffsets { target },
        );
        self.push_ready_compute(work, est_bytes);
        Ok(())
    }

    pub(super) fn finish_terminal_empty_unnest(
        &mut self,
        mut state: LeaseState,
    ) -> VortexResult<()> {
        if !state.pending_unnest_subpages.is_empty() {
            let chunks = mem::take(&mut state.pending_unnest_subpages);
            let batch = LeaseState::combine_unnest_pages(chunks, self.output.is_reverse_rows())?;
            let span_guard = state.span_guard.take();
            return self.stage_folded_batch(state.lease.row_range, span_guard, batch);
        }
        if let Some(guard) = state.span_guard.take() {
            drop(guard);
        } else {
            self.output.mark_pruned(state.lease.row_range);
        }
        Ok(())
    }

    fn on_empty_unnest_page(
        &mut self,
        mut state: LeaseState,
        target: super::unnest::UnnestListTarget,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        if let Some(next_offsets) = rem_offsets {
            state.nested_cache.clear();
            return self.after_unnest_offsets_resolved(
                state,
                target,
                *next_offsets,
                bufs,
                is_lookahead,
            );
        }
        self.finish_terminal_empty_unnest(state)
    }

    pub(super) fn after_unnest_offsets_resolved(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        mut offsets_plan: super::unnest::UnnestOffsetsPlan,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        if self.cancelled.load(Ordering::Acquire) || self.output.is_done() {
            return self.finish_terminal_empty_unnest(state);
        }
        let Some(cu) = self.planner.request.blueprint.compiled_unnest().cloned() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest Blueprint");
        };
        let has_elem_or_post_filter = !cu.elem_conjuncts.is_empty()
            || self
                .planner
                .request
                .blueprint
                .unnest_spec()
                .is_some_and(|s| s.post_filter.is_some());
        let page_raw_rows = if has_elem_or_post_filter {
            self.chunking.max_rows().saturating_mul(4)
        } else {
            self.chunking.max_rows()
        };
        let Some(page_offsets) =
            offsets_plan.take_next_page(page_raw_rows, self.output.is_reverse_rows())
        else {
            return self.finish_terminal_empty_unnest(state);
        };
        let rem_offsets = (!offsets_plan.is_exhausted()).then(|| Box::new(offsets_plan));

        if !page_offsets.raw_elem_rows.is_empty() && !cu.elem_conjuncts.is_empty() {
            let elem_conjuncts = snapshot_elem_conjuncts(&cu.elem_conjuncts, &self.session);
            let sync_res = {
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                super::unnest::try_prune_elem_zones_sync(
                    &target.elements,
                    &page_offsets.raw_elem_rows,
                    &elem_conjuncts,
                    &mut io_cx,
                    &mut self.exec_ctx,
                )
            };
            match sync_res {
                Some(Ok((surv_rows, pruned_zones))) => {
                    if pruned_zones > 0 {
                        self.stats.zones_pruned_static += pruned_zones;
                        self.flush_telemetry();
                    }
                    return self.after_unnest_elem_zones_pruned(
                        state,
                        target,
                        page_offsets,
                        rem_offsets,
                        surv_rows,
                        bufs,
                        is_lookahead,
                    );
                }
                Some(Err(e)) => return Err(e),
                None => {
                    let task = self.spawn_unnest_elem_zones_task(
                        Arc::clone(&target.elements),
                        page_offsets.raw_elem_rows.clone(),
                        elem_conjuncts,
                    );
                    let est_bytes = bufs.total_bytes();
                    let pending = PendingNode::UnnestElemZones {
                        state,
                        target,
                        offsets_plan: page_offsets,
                        rem_offsets,
                        carried_bufs: bufs.clone(),
                        task,
                    };
                    let _ = self.poll_pending_node_slot(pending, est_bytes)?;
                    return Ok(());
                }
            }
        }
        let raw_rows = page_offsets.raw_elem_rows.clone();
        self.after_unnest_elem_zones_pruned(
            state,
            target,
            page_offsets,
            rem_offsets,
            raw_rows,
            bufs,
            is_lookahead,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn after_unnest_elem_zones_pruned(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        elem_rows: RowSet,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.blueprint.compiled_unnest().cloned() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest Blueprint");
        };
        if elem_rows.is_empty() {
            if !offsets_plan.has_any_synth_null {
                return self.on_empty_unnest_page(state, target, rem_offsets, bufs, is_lookahead);
            }
            let raw_elem_dtype = target
                .list_dtype
                .as_list_element_opt()
                .map(|d| d.as_ref().clone())
                .ok_or_else(|| vortex_err!("expected List DType on UnnestListTarget"))?;
            let keep_synth_nulls = super::unnest::synth_null_passes_elem_filter(
                &raw_elem_dtype,
                &cu.elem_conjuncts,
                &mut self.exec_ctx,
            )?;
            if !keep_synth_nulls {
                return self.on_empty_unnest_page(state, target, rem_offsets, bufs, is_lookahead);
            }
            let Some(mut final_plan) =
                super::unnest::build_unnest_final_plan(&offsets_plan, RowSet::empty(), None, true)?
            else {
                return self.on_empty_unnest_page(state, target, rem_offsets, bufs, is_lookahead);
            };
            final_plan.remaining_offsets = rem_offsets;
            return self.start_unnest_project_phase(state, target, final_plan, bufs, is_lookahead);
        }

        if cu.elem_conjuncts.is_empty() {
            let Some(mut final_plan) =
                super::unnest::build_unnest_final_plan(&offsets_plan, elem_rows, None, true)?
            else {
                return self.on_empty_unnest_page(state, target, rem_offsets, bufs, is_lookahead);
            };
            final_plan.remaining_offsets = rem_offsets;
            return self.start_unnest_project_phase(state, target, final_plan, bufs, is_lookahead);
        }

        self.start_unnest_elem_filter_phase(
            state,
            target,
            offsets_plan,
            rem_offsets,
            elem_rows,
            bufs,
            is_lookahead,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn start_unnest_elem_filter_phase(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        elem_rows: RowSet,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.blueprint.compiled_unnest().cloned() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest Blueprint");
        };
        if state.has_ready_unresolved_lists(
            &self.planner.request.blueprint,
            &target.elements,
            &elem_rows,
            &cu.masks.elem_filter_masks,
            false,
            bufs,
        )? {
            let est_bytes = bufs.total_bytes();
            let work = ComputeWork::new(
                true,
                self.lease_runtime(),
                state,
                bufs.clone(),
                ComputeKind::ResolveUnnestElemFilterLists {
                    target,
                    offsets_plan,
                    elem_rows,
                    rem_offsets,
                },
            );
            self.push_ready_compute(work, est_bytes);
            return Ok(());
        }

        let mut reqs = Vec::new();
        state.collect_reads_with_masks(
            &self.planner.request.blueprint,
            &target.elements,
            &elem_rows,
            &cu.masks.elem_filter_masks,
            false,
            &mut reqs,
        )?;
        let missing: Vec<_> = reqs
            .into_iter()
            .filter(|r| !bufs.satisfies_request(r))
            .collect();
        if !missing.is_empty() {
            return self.submit_io(
                state,
                LeasePhase::UnnestElemFilter {
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                },
                missing,
                bufs.clone(),
                is_lookahead,
            );
        }
        self.finish_unnest_elem_filter_io(
            state,
            target,
            offsets_plan,
            rem_offsets,
            elem_rows,
            bufs,
            is_lookahead,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn finish_unnest_elem_filter_io(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        elem_rows: RowSet,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.blueprint.compiled_unnest().cloned() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest Blueprint");
        };
        if state.has_ready_unresolved_lists(
            &self.planner.request.blueprint,
            &target.elements,
            &elem_rows,
            &cu.masks.elem_filter_masks,
            false,
            bufs,
        )? {
            let est_bytes = bufs.total_bytes();
            let work = ComputeWork::new(
                true,
                self.lease_runtime(),
                state,
                bufs.clone(),
                ComputeKind::ResolveUnnestElemFilterLists {
                    target,
                    offsets_plan,
                    elem_rows,
                    rem_offsets,
                },
            );
            self.push_ready_compute(work, est_bytes);
            return Ok(());
        }

        let mut reqs = Vec::new();
        state.collect_reads_with_masks(
            &self.planner.request.blueprint,
            &target.elements,
            &elem_rows,
            &cu.masks.elem_filter_masks,
            false,
            &mut reqs,
        )?;
        let missing: Vec<_> = reqs
            .into_iter()
            .filter(|r| !bufs.satisfies_request(r))
            .collect();
        if !missing.is_empty() {
            return self.submit_io(
                state,
                LeasePhase::UnnestElemFilter {
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                },
                missing,
                bufs.clone(),
                is_lookahead,
            );
        }

        let est_bytes = bufs.total_bytes();
        let work = ComputeWork::new(
            true,
            self.lease_runtime(),
            state,
            bufs.clone(),
            ComputeKind::UnnestEvalElemFilter {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            },
        );
        self.push_ready_compute(work, est_bytes);
        Ok(())
    }

    pub(super) fn start_unnest_project_phase(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        self.finish_unnest_project_io(state, target, final_plan, bufs, true, is_lookahead)
    }

    pub(super) fn finish_unnest_project_io(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
        bufs: &ReadBuffers,
        check_missing_reads: bool,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.blueprint.compiled_unnest().cloned() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest Blueprint");
        };

        let parent_has_lists = !cu.masks.parent_masks.is_empty()
            && !final_plan.surviving_parent_rows.is_empty()
            && state.has_ready_unresolved_lists(
                &self.planner.request.blueprint,
                &state.lease.plan,
                &final_plan.surviving_parent_rows,
                &cu.masks.parent_masks,
                true,
                bufs,
            )?;
        let elem_has_lists = !cu.masks.elem_remaining_project_masks.is_empty()
            && !final_plan.final_elem_rows.is_empty()
            && state.has_ready_unresolved_lists(
                &self.planner.request.blueprint,
                &target.elements,
                &final_plan.final_elem_rows,
                &cu.masks.elem_remaining_project_masks,
                false,
                bufs,
            )?;
        if parent_has_lists || elem_has_lists {
            let est_bytes = bufs.total_bytes();
            let work = ComputeWork::new(
                true,
                self.lease_runtime(),
                state,
                bufs.clone(),
                ComputeKind::ResolveUnnestProjectLists { target, final_plan },
            );
            self.push_ready_compute(work, est_bytes);
            return Ok(());
        }

        if check_missing_reads {
            let mut reqs = Vec::new();
            super::unnest::collect_unnest_project_reads(
                &state,
                &self.planner.request.blueprint,
                &state.lease.plan,
                &target,
                &final_plan,
                &cu,
                &mut reqs,
            )?;
            let missing: Vec<_> = reqs
                .into_iter()
                .filter(|r| !bufs.satisfies_request(r))
                .collect();
            if !missing.is_empty() {
                return self.submit_io(
                    state,
                    LeasePhase::UnnestProject { target, final_plan },
                    missing,
                    bufs.clone(),
                    is_lookahead,
                );
            }
        }

        let mut uncached_nested = Vec::new();
        if !cu.masks.parent_masks.is_empty() && !final_plan.surviving_parent_rows.is_empty() {
            state.collect_uncached_nested_nodes(
                &self.planner.request.blueprint,
                &state.lease.plan,
                &final_plan.surviving_parent_rows,
                &cu.masks.parent_masks,
                true,
                &mut uncached_nested,
            )?;
        }
        if !cu.masks.elem_remaining_project_masks.is_empty()
            && !final_plan.final_elem_rows.is_empty()
        {
            state.collect_uncached_nested_nodes(
                &self.planner.request.blueprint,
                &target.elements,
                &final_plan.final_elem_rows,
                &cu.masks.elem_remaining_project_masks,
                false,
                &mut uncached_nested,
            )?;
        }
        if !uncached_nested.is_empty() {
            let tasks = self.spawn_nested_tasks(uncached_nested);
            let est_bytes = bufs.total_bytes();
            let pending = PendingNode::LeaseNested {
                state,
                carried_bufs: bufs.clone(),
                tasks,
                continuation: LeaseNestedContinuation::UnnestDecode { target, final_plan },
            };
            let _ = self.poll_pending_node_slot(pending, est_bytes)?;
            return Ok(());
        }

        let est_bytes = bufs.total_bytes();
        let work = ComputeWork::new(
            false,
            self.lease_runtime(),
            state,
            bufs.clone(),
            ComputeKind::UnnestDecode { target, final_plan },
        );
        self.push_ready_compute(work, est_bytes);
        Ok(())
    }

    pub(super) fn submit_io(
        &mut self,
        mut state: LeaseState,
        phase: LeasePhase,
        reqs: Vec<IoRequest>,
        carried_bufs: ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let mut deduped: Vec<(ReadTarget, MemoryPlacement, bool)> = Vec::with_capacity(reqs.len());
        for r in reqs {
            let placement = r.placement();
            let retain = r.scope_retain();
            if let Some(existing) = deduped
                .iter_mut()
                .find(|(t, p, _)| *t == r.target && *p == placement)
            {
                if r.alignment() > existing.0.read.alignment() {
                    existing.0 = existing.0.with_alignment(r.alignment());
                }
                existing.2 |= retain;
            } else {
                deduped.push((r.target, placement, retain));
            }
        }
        let mut req_bytes = 0usize;
        let mut targets = Vec::with_capacity(deduped.len());
        let mut builder = ReadBatchBuilder::with_capacity(deduped.len());
        for (target, placement, retain) in deduped {
            req_bytes = req_bytes.saturating_add(target.read.len());
            targets.push((target, placement));
            builder.add_fetch_placed_opts(target, placement, retain);
        }
        state.record_storage_bytes_read(u64::try_from(req_bytes).unwrap_or(u64::MAX));
        if let Some((first_target, _)) = targets.first()
            && let Some(spec) = self.scheduler.registration(first_target.object)
        {
            self.last_coalesce_max_size = Some(
                spec.coalesce
                    .map_or(0, |cfg| usize::try_from(cfg.max_size).unwrap_or(usize::MAX)),
            );
            self.last_object_rtt_ns = spec.latency_profile().rtt_ns;
        }

        // Stage coalescing-only `IoIntent::Announce` hints during filter/dict-values reads so
        // `IoScheduler` captures sibling bytes that a coalesced `Fetch` already spans (avoiding
        // double-reading gaps in Wave 2) while NEVER issuing standalone reads for skipped chunks:
        // - `LeasePhase::DictValues`: announce `codes_plan` once EWMA observes `ppm > 0` (chunk 0
        //   is already covered by `IoScheduler`'s `gap_slabs` without calling `codes.reads()` on
        //   `AllFalse` chunks); also announce sibling projected columns once EWMA confirms `> 50%`.
        // - `LeasePhase::Filter`: announce sibling projected columns once EWMA confirms high
        //   selectivity (`> 50%`).
        match &phase {
            LeasePhase::DictValues {
                order,
                step,
                active_rows,
                ancestor_validities,
                codes_plan,
                ..
            } => {
                let sel_ppm = order
                    .get(*step)
                    .and_then(|&c_idx| self.bindings.ewma.selectivity_ppm(c_idx, 0));
                let mut announce_reqs = Vec::new();
                if sel_ppm.is_some_and(|ppm| ppm > 0)
                    && state
                        .collect_reads(
                            &self.planner.request.blueprint,
                            codes_plan,
                            active_rows,
                            &mut announce_reqs,
                        )
                        .is_ok()
                {
                    for val_plan in ancestor_validities {
                        let _ = state.collect_reads(
                            &self.planner.request.blueprint,
                            val_plan,
                            active_rows,
                            &mut announce_reqs,
                        );
                    }
                    for ar in announce_reqs.drain(..) {
                        let placement = ar.placement();
                        if !carried_bufs.satisfies_request(&ar)
                            && !targets.contains(&(ar.target, placement))
                        {
                            let _ = self.io_session.submit_placed(
                                ar.target,
                                IoIntent::Announce,
                                placement,
                            );
                        }
                    }
                }
                if sel_ppm.is_some_and(|ppm| ppm > 500_000) {
                    let decode_cols = self
                        .planner
                        .request
                        .blueprint
                        .masks
                        .decode_cols(self.planner.request.blueprint.is_aggregate());
                    if state
                        .collect_reads_masked(
                            &self.planner.request.blueprint,
                            &state.lease.plan,
                            active_rows,
                            decode_cols,
                            &mut announce_reqs,
                        )
                        .is_ok()
                    {
                        for ar in announce_reqs {
                            let placement = ar.placement();
                            if !carried_bufs.satisfies_request(&ar)
                                && !targets.contains(&(ar.target, placement))
                            {
                                let _ = self.io_session.submit_placed(
                                    ar.target,
                                    IoIntent::Announce,
                                    placement,
                                );
                            }
                        }
                    }
                }
            }
            LeasePhase::Filter {
                order,
                step,
                active_rows,
            } if order
                .get(*step)
                .and_then(|&c_idx| self.bindings.ewma.selectivity_ppm(c_idx, 0))
                .is_some_and(|ppm| ppm > 500_000) =>
            {
                let decode_cols = self
                    .planner
                    .request
                    .blueprint
                    .masks
                    .decode_cols(self.planner.request.blueprint.is_aggregate());
                let mut announce_reqs = Vec::new();
                if state
                    .collect_reads_masked(
                        &self.planner.request.blueprint,
                        &state.lease.plan,
                        active_rows,
                        decode_cols,
                        &mut announce_reqs,
                    )
                    .is_ok()
                {
                    for ar in announce_reqs {
                        let placement = ar.placement();
                        if !carried_bufs.satisfies_request(&ar)
                            && !targets.contains(&(ar.target, placement))
                        {
                            let _ = self.io_session.submit_placed(
                                ar.target,
                                IoIntent::Announce,
                                placement,
                            );
                        }
                    }
                }
            }
            _ => {}
        }

        let priority = if self.is_pioneer(state.lease.row_range.start) {
            Priority::Pioneer
        } else if is_lookahead {
            Priority::Prefetch
        } else {
            Priority::Demand
        };
        let batch = builder.submit_into(&mut self.io_session, priority);
        self.io_dirty = true;
        let est_bytes = carried_bufs.total_bytes().saturating_add(req_bytes);
        self.push_pending_io(
            PendingIo {
                state,
                phase,
                batch,
                targets,
                carried_bufs,
            },
            est_bytes,
        );
        Ok(())
    }

    pub(super) fn try_fold_struct_indexed_aggregates(
        &mut self,
        state: &mut LeaseState,
    ) -> VortexResult<bool> {
        let lease = &state.lease;
        if !matches!(lease.plan.as_ref(), Plan::Struct { .. }) {
            return Ok(false);
        }
        if lease.live_rows.is_empty() {
            return Ok(false);
        }
        let bp = Arc::clone(&self.planner.request.blueprint);
        let reqs = bp.aggregates();
        if reqs.is_empty() {
            return Ok(false);
        }
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut staged_partials: Vec<Vec<Scalar>> = Vec::with_capacity(reqs.len());

        for req in reqs {
            if req.is_row_count() {
                if let Some(sc) = req.try_satisfy_from_zone_stats(None, lease.live_rows.len(), None)
                {
                    staged_partials.push(vec![sc]);
                    continue;
                }
                return Ok(false);
            }
            let Some(agg_fp) = req.pure_field_path() else {
                return Ok(false);
            };
            if agg_fp.is_root() {
                return Ok(false);
            }
            let Some(resolved) = resolve_path_in_plan(&lease.plan, &agg_fp)? else {
                return Ok(false);
            };
            if resolved.any_ancestor_nullable {
                return Ok(false);
            }
            let Plan::Indexed { data, evidence } = resolved.leaf_plan.as_ref() else {
                return Ok(false);
            };
            if !matches!(evidence.zone_stat_cost(), EvidenceCost::InMemory) {
                return Ok(false);
            }
            let bounds = evidence.zone_bounds();
            let nzones = bounds.len();
            if nzones == 0
                || data.row_count() != lease.plan.row_count()
                || !bounds.covers(data.row_count())
                || !data.preserves_physical_rows()
            {
                return Ok(false);
            }
            let mut live_mask = vec![false; nzones];
            let mut covered_rows = 0u64;
            for (z, live_slot) in live_mask.iter_mut().enumerate() {
                let Some(zr) = bounds.range(z) else {
                    return Ok(false);
                };
                let zlen = zr.end.saturating_sub(zr.start);
                let inter = lease.live_rows.intersect(&RowSet::from_range(zr));
                if inter.is_empty() {
                    continue;
                }
                if inter.len() != zlen {
                    return Ok(false);
                }
                *live_slot = true;
                covered_rows = covered_rows.saturating_add(zlen);
            }
            if covered_rows != lease.live_rows.len() {
                return Ok(false);
            }
            let col_req = AggRequest::root(data.dtype().clone(), req.func.clone());
            let zm = ZoneMask {
                live: live_mask.clone(),
            };
            let mut io_cx = IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
            let mut fut = evidence.eval_aggregate(&col_req, &zm, &mut io_cx);
            let partials = match fut.as_mut().poll(&mut cx) {
                Poll::Ready(Ok(p)) => p,
                Poll::Ready(Err(e)) => return Err(e),
                Poll::Pending => return Ok(false),
            };
            if partials.len() != nzones {
                return Ok(false);
            }
            let mut zone_scalars = Vec::new();
            for (z, &is_live) in live_mask.iter().enumerate() {
                if !is_live {
                    continue;
                }
                let Some(Some(sc)) = partials.get(z) else {
                    return Ok(false);
                };
                zone_scalars.push(sc.clone());
            }
            staged_partials.push(zone_scalars);
        }

        if let Some(rc) = state.pending_result_cache.take() {
            let mut lease_agg = ScanAggState::try_new(reqs)?;
            for (idx, zone_scalars) in staged_partials.into_iter().enumerate() {
                for sc in &zone_scalars {
                    lease_agg.fold_partial(idx, sc)?;
                }
            }
            if let Ok(partials) = lease_agg.export_partials() {
                self.maybe_enqueue_agg_partials_cache(rc, partials, state.lease.live_rows.len());
            }
            self.agg_state.merge_from(&mut lease_agg)?;
        } else {
            for (idx, zone_scalars) in staged_partials.into_iter().enumerate() {
                for sc in &zone_scalars {
                    self.agg_state.fold_partial(idx, sc)?;
                }
            }
        }
        Ok(true)
    }

    pub(super) fn try_fold_struct_indexed_group_by(
        &mut self,
        state: &mut LeaseState,
    ) -> VortexResult<bool> {
        let Plan::Struct { fields, .. } = state.lease.plan.as_ref() else {
            return Ok(false);
        };
        if state.lease.live_rows.is_empty() || fields.validity()?.is_some() {
            return Ok(false);
        }
        let Emit::GroupBy { keys, aggs } = self.planner.request.blueprint.emit.clone() else {
            return Ok(false);
        };
        if keys.len() != 1 || keys[0].dtype().is_float() {
            return Ok(false);
        }
        let key_expr = &keys[0];
        let Some(key_fp) = FieldMaskOps::pure_field_path(key_expr) else {
            return Ok(false);
        };
        if key_fp.is_root() {
            return Ok(false);
        }
        let Some(key_resolved) = resolve_path_in_plan(&state.lease.plan, &key_fp)? else {
            return Ok(false);
        };
        if key_resolved.any_ancestor_nullable {
            return Ok(false);
        }
        let Plan::Indexed {
            data: key_data,
            evidence: key_ev,
        } = key_resolved.leaf_plan.as_ref()
        else {
            return Ok(false);
        };
        if !matches!(key_ev.zone_stat_cost(), EvidenceCost::InMemory) {
            return Ok(false);
        }
        let bounds = key_ev.zone_bounds();
        let nzones = bounds.len();
        if nzones == 0
            || key_data.row_count() != state.lease.plan.row_count()
            || !bounds.covers(key_data.row_count())
            || !key_data.preserves_physical_rows()
        {
            return Ok(false);
        }

        let mut zone_full_live = vec![false; nzones];
        let mut fallback_rows = RowSet::empty();
        let mut accounted_rows = 0u64;
        for (z, full_slot) in zone_full_live.iter_mut().enumerate() {
            let Some(zr) = bounds.range(z) else {
                return Ok(false);
            };
            let zlen = zr.end.saturating_sub(zr.start);
            let inter = state.lease.live_rows.intersect(&RowSet::from_range(zr));
            if inter.is_empty() {
                continue;
            }
            accounted_rows = accounted_rows.saturating_add(inter.len());
            if inter.len() == zlen && zlen > 0 {
                *full_slot = true;
            } else {
                if self.output.order_buffer().is_some() {
                    return Ok(false);
                }
                fallback_rows = fallback_rows.union(&inter);
            }
        }
        if accounted_rows != state.lease.live_rows.len() || !zone_full_live.iter().any(|&b| b) {
            return Ok(false);
        }

        let zm = ZoneMask {
            live: zone_full_live.clone(),
        };
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        static MIN_FN: std::sync::LazyLock<vortex_array::aggregate_fn::AggregateFnRef> =
            std::sync::LazyLock::new(|| Min.bind(NumericalAggregateOpts::default()));
        static MAX_FN: std::sync::LazyLock<vortex_array::aggregate_fn::AggregateFnRef> =
            std::sync::LazyLock::new(|| Max.bind(NumericalAggregateOpts::default()));
        static COUNT_FN: std::sync::LazyLock<vortex_array::aggregate_fn::AggregateFnRef> =
            std::sync::LazyLock::new(|| Count.bind(NumericalAggregateOpts::default()));
        let min_req = AggRequest::root(key_data.dtype().clone(), MIN_FN.clone());
        let max_req = AggRequest::root(key_data.dtype().clone(), MAX_FN.clone());
        let cnt_req = AggRequest::root(key_data.dtype().clone(), COUNT_FN.clone());
        let (min_vals, max_vals, cnt_vals) = {
            let mut io_cx = IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
            let mn = match key_ev
                .eval_aggregate(&min_req, &zm, &mut io_cx)
                .as_mut()
                .poll(&mut cx)
            {
                Poll::Ready(Ok(v)) if v.len() == nzones => Some(v),
                Poll::Ready(Err(e)) => return Err(e),
                _ => None,
            };
            let mx = match key_ev
                .eval_aggregate(&max_req, &zm, &mut io_cx)
                .as_mut()
                .poll(&mut cx)
            {
                Poll::Ready(Ok(v)) if v.len() == nzones => Some(v),
                Poll::Ready(Err(e)) => return Err(e),
                _ => None,
            };
            let cn = match key_ev
                .eval_aggregate(&cnt_req, &zm, &mut io_cx)
                .as_mut()
                .poll(&mut cx)
            {
                Poll::Ready(Ok(v)) if v.len() == nzones => Some(v),
                Poll::Ready(Err(e)) => return Err(e),
                _ => None,
            };
            (mn, mx, cn)
        };

        let mut per_agg_partials: Vec<Option<Vec<Option<Scalar>>>> = Vec::with_capacity(aggs.len());
        for req in &aggs {
            if req.is_row_count() {
                let mut rc_vec = Vec::with_capacity(nzones);
                for (z, &is_full) in zone_full_live.iter().enumerate() {
                    if is_full && let Some(zr) = bounds.range(z) {
                        rc_vec.push(Some(Scalar::primitive(
                            zr.end.saturating_sub(zr.start),
                            Nullability::NonNullable,
                        )));
                    } else {
                        rc_vec.push(None);
                    }
                }
                per_agg_partials.push(Some(rc_vec));
                continue;
            }
            let Some(agg_fp) = req.pure_field_path() else {
                return Ok(false);
            };
            if agg_fp.is_root() {
                return Ok(false);
            }
            let Some(resolved) = resolve_path_in_plan(&state.lease.plan, &agg_fp)? else {
                return Ok(false);
            };
            if resolved.any_ancestor_nullable {
                return Ok(false);
            }
            let Plan::Indexed { data, evidence } = resolved.leaf_plan.as_ref() else {
                return Ok(false);
            };
            if !matches!(evidence.zone_stat_cost(), EvidenceCost::InMemory)
                || data.row_count() != key_data.row_count()
                || !data.preserves_physical_rows()
                || evidence.zone_bounds() != bounds
            {
                return Ok(false);
            }
            let col_req = AggRequest::root(data.dtype().clone(), req.func.clone());
            let mut io_cx = IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
            let partials = match evidence
                .eval_aggregate(&col_req, &zm, &mut io_cx)
                .as_mut()
                .poll(&mut cx)
            {
                Poll::Ready(Ok(p)) if p.len() == nzones => Some(p),
                Poll::Ready(Err(e)) => return Err(e),
                _ => None,
            };
            per_agg_partials.push(partials);
        }

        let mut folded_rows = Vec::new();
        for (z, &is_full) in zone_full_live.iter().enumerate() {
            if !is_full {
                continue;
            }
            let Some(zr) = bounds.range(z) else {
                return Ok(false);
            };
            let zrows = zr.end.saturating_sub(zr.start);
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
            let mut folded_this_zone = None;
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
            if let Some(row) = folded_this_zone {
                folded_rows.push(row);
            } else {
                fallback_rows = fallback_rows.union(&RowSet::from_range(zr));
            }
        }

        if folded_rows.is_empty()
            || (self.output.order_buffer().is_some() && !fallback_rows.is_empty())
        {
            return Ok(false);
        }

        let batch = build_zone_folded_group_batch(key_expr.dtype(), &aggs, &folded_rows)?;
        if fallback_rows.is_empty() {
            if let Some(rc) = state.pending_result_cache.take() {
                self.maybe_enqueue_array_result_cache(rc, &batch);
            }
            let span_guard = state.span_guard.take();
            self.stage_folded_batch(state.lease.row_range.clone(), span_guard, batch)?;
            return Ok(true);
        }
        state.pending_result_cache = None;
        self.push_ready_batch(batch);
        state.lease.live_rows = fallback_rows;
        Ok(false)
    }
}

fn snapshot_elem_conjuncts(
    elem_conjuncts: &[CompiledConjunct],
    session: &VortexSession,
) -> Vec<CompiledConjunct> {
    let mut exec_ctx: Option<ExecutionCtx> = None;
    elem_conjuncts
        .iter()
        .map(|conj| {
            let snap_eval = Blueprint::snapshot_dynamic_expr(&conj.eval);
            if snap_eval == conj.eval {
                return conj.clone();
            }
            let compile_falsify = |expr: &BoundExpression| {
                if let Some(sc) = expr.as_opt::<Literal>()
                    && let Some(b) = sc.as_bool_opt()
                {
                    match b.value() {
                        Some(true) => None,
                        Some(false) | None => Some(bound_lit(true)),
                    }
                } else {
                    EvidenceEvaluator::compile_falsify_with_session(expr, session)
                }
            };
            let falsify_proof = compile_falsify(&snap_eval);
            let (single_col_expr, single_col_falsify) = match &conj.single_col_expr {
                Some((fid, col_expr)) => {
                    let col_snap = Blueprint::snapshot_dynamic_expr(col_expr);
                    let col_falsify = compile_falsify(&col_snap);
                    (Some((*fid, col_snap)), col_falsify)
                }
                None => (None, None),
            };
            let (single_path_expr, single_path_falsify, single_path_null_can_satisfy) = match &conj
                .single_path_expr
            {
                Some((fp, path_expr)) => {
                    let path_snap = Blueprint::snapshot_dynamic_expr(path_expr);
                    let path_falsify = compile_falsify(&path_snap);
                    let ctx = exec_ctx.get_or_insert_with(|| ExecutionCtx::new(session.clone()));
                    let null_sat = Blueprint::leaf_expr_null_can_satisfy(&path_snap, ctx);
                    (Some((fp.clone(), path_snap)), path_falsify, null_sat)
                }
                None => (None, None, true),
            };
            let mut updated = conj.clone();
            updated.eval = snap_eval;
            updated.falsify_proof = falsify_proof.and_then(|p| {
                crate::compile::evidence::CompiledProof::compile(p)
                    .ok()
                    .map(Arc::new)
            });
            updated.satisfy_proof = None;
            updated.single_col_expr = single_col_expr;
            updated.single_col_falsify = single_col_falsify.and_then(|p| {
                crate::compile::evidence::CompiledProof::compile(p)
                    .ok()
                    .map(Arc::new)
            });
            updated.single_col_satisfy = None;
            updated.single_path_expr = single_path_expr;
            updated.single_path_falsify = single_path_falsify.and_then(|p| {
                crate::compile::evidence::CompiledProof::compile(p)
                    .ok()
                    .map(Arc::new)
            });
            updated.single_path_satisfy = None;
            updated.single_path_null_can_satisfy = single_path_null_can_satisfy;
            updated
        })
        .collect()
}
