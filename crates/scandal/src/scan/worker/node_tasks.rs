//! Start format operations and route their decoded arrays to the waiting lease.

use vortex_error::vortex_bail;

use super::*;
use crate::format::Region;
use crate::plan::LazyLayout;

impl Worker {
    pub(super) fn spawn_delete_task(
        &self,
        deletes: Arc<dyn DeleteSource>,
        live_rows: RowSet,
    ) -> NodeTask<VortexResult<RowSet>> {
        NodeTask::new_in_scope(
            deletes,
            live_rows,
            Arc::new(self.shared.io_scope.child()),
            |del, rows, io_cx| del.fetch_deleted(rows, io_cx),
        )
    }

    pub(super) fn is_lazy_root(&self, lazy: &Arc<dyn LazyNode>) -> bool {
        self.root
            .as_ref()
            .is_some_and(|root| Arc::ptr_eq(root, lazy))
    }

    /// A resident directory is available before any projection. Its
    /// descriptors must describe the same input as the parent.
    pub(super) fn directory(node: &dyn LazyNode) -> VortexResult<Option<&Arc<Plan>>> {
        let LazyLayout::Directory(layout) = node.layout() else {
            return Ok(None);
        };
        if let Some(files) = layout
            && files.dtype() != node.dtype()
        {
            vortex_bail!(
                "directory changed its declared type from {} to {}",
                node.dtype(),
                files.dtype()
            );
        }
        Ok(layout)
    }

    pub(super) fn open_metadata(
        &self,
        lazy: Arc<dyn LazyNode>,
        speculative: bool,
    ) -> NodeTask<VortexResult<Arc<Plan>>> {
        NodeTask::new_in_scope(
            lazy,
            self.planner.request.keep_opened.clone(),
            if speculative {
                // A declined batch may still have other published slots.
                // Drop just this visit's remaining interest on completion.
                Arc::new(self.shared.io_scope.speculative_child())
            } else {
                Arc::clone(&self.shared.io_scope)
            },
            |node, keep, io| {
                Box::pin(async move {
                    let LazyLayout::Descriptor(source) = node.layout() else {
                        vortex_bail!("file no longer offers metadata discovery");
                    };
                    let file = source.open(keep.as_deref(), io).await?;
                    if file.dtype() != node.dtype() {
                        vortex_bail!(
                            "opened metadata changed the descriptor type from {} to {}",
                            node.dtype(),
                            file.dtype()
                        );
                    }
                    if !matches!(file.layout(), LazyLayout::File | LazyLayout::InFile) {
                        vortex_bail!("metadata discovery must return the opened file");
                    }
                    Ok(Arc::new(Plan::Lazy(file)))
                })
            },
        )
    }

    pub(super) fn spawn_lazy_task(
        &self,
        lazy: Arc<dyn LazyNode>,
        query: Region,
    ) -> NodeTask<VortexResult<Arc<Plan>>> {
        let mut request = query.into_request();
        if !self.is_lazy_root(&lazy) {
            request = request.after_file_expansion();
        }
        NodeTask::new_in_scope(
            lazy,
            request,
            Arc::clone(&self.shared.io_scope),
            |node, q, io_cx| {
                Box::pin(async move {
                    let plan = node.expand(q, io_cx).await?;
                    if !plan.is_proven_empty() && !q.accepts_expansion(node.dtype(), plan.dtype()) {
                        vortex_bail!(
                            "expanded root changed its declared type from {} to {}",
                            node.dtype(),
                            plan.dtype()
                        );
                    }
                    Ok(plan)
                })
            },
        )
    }

    fn spawn_nested_task(
        &self,
        nested: Arc<dyn NestedNode>,
        rows: RowSet,
        masks: Vec<FieldMask>,
    ) -> NodeTask<VortexResult<ArrayRef>> {
        let gate = self.late_mat_gate;
        NodeTask::new_in_scope(
            nested,
            (rows, masks),
            Arc::clone(&self.shared.io_scope),
            move |node, (r, m), io_cx| {
                io_cx.set_late_mat_gate(gate);
                node.execute(r, m, io_cx)
            },
        )
    }

    fn spawn_nested_tasks(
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
            Arc::clone(&self.shared.io_scope),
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
            let has_io = task.flushed_fetches() > 0 || self.shared.scheduler.has_pending_io();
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
            session: self.shared.request.session().clone(),
        };
        NodeTask::new_in_scope(
            elem_plan,
            args,
            Arc::new(self.shared.io_scope.child()),
            |plan, a, io_cx| {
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
            },
        )
    }

    /// A nested operation can unlock another stage of discovery. Resume
    /// the same phase as a completed physical read and recheck its inputs.
    pub(super) fn submit_nested(
        &mut self,
        state: LeaseState,
        bufs: &ReadBuffers,
        uncached: Vec<PendingNestedNode>,
        phase: LeasePhase,
    ) -> VortexResult<()> {
        let pending = PendingNode::LeaseNested {
            state,
            carried_bufs: bufs.clone(),
            tasks: self.spawn_nested_tasks(uncached),
            phase,
        };
        self.poll_pending_node_slot(pending, bufs.total_bytes())?;
        Ok(())
    }

    pub(super) fn queue_decode(&mut self, state: LeaseState, bufs: ReadBuffers, kind: ComputeKind) {
        let est_bytes = bufs.total_bytes();
        let work = ComputeWork::new(false, self.lease_runtime(), state, bufs, kind);
        self.push_ready_compute(work, est_bytes);
    }
}
