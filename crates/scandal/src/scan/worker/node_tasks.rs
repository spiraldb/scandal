//! Start format operations and route their decoded arrays to the waiting morsel.

use vortex_error::vortex_bail;

use super::*;
use crate::format::SubtreeRequest;
use crate::plan::LazyLayout;

impl ScanWorker {
    pub(super) fn spawn_delete_task(
        &self,
        deletes: Arc<dyn DeleteSource>,
        live_rows: RowSet,
    ) -> NodeTask<RowSet> {
        NodeTask::for_worker(
            deletes,
            live_rows,
            Arc::new(self.registration.io_scope.child()),
            |del, rows, node_io| del.fetch_deleted(rows, node_io),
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
        let LazyLayout::ResidentDirectory(files) = node.layout() else {
            return Ok(None);
        };
        if files.dtype() != node.dtype() {
            vortex_bail!(
                "directory changed its declared type from {} to {}",
                node.dtype(),
                files.dtype()
            );
        }
        Ok(Some(files))
    }

    pub(super) fn open_metadata(
        &self,
        lazy: Arc<dyn LazyNode>,
        speculative: bool,
    ) -> (OpenStep, NodeTask<Arc<Plan>>) {
        // Keep the scope's funding policy paired with the failure path.
        let (step, scope) = if speculative {
            // A declined batch may still have other published slots.
            // Drop just this subtree's remaining interest on completion.
            (
                OpenStep::SpeculativeMetadata,
                Arc::new(self.registration.io_scope.speculative_child()),
            )
        } else {
            (
                OpenStep::RequiredMetadata,
                Arc::clone(&self.registration.io_scope),
            )
        };
        let task = NodeTask::for_worker(
            lazy,
            self.planner.request.file_metadata_sink.clone(),
            scope,
            |node, sink, io| {
                Box::pin(async move {
                    let LazyLayout::Descriptor(source) = node.layout() else {
                        vortex_bail!("file no longer offers metadata discovery");
                    };
                    let file = source.open(sink.as_deref(), io).await?;
                    if file.dtype() != node.dtype() {
                        vortex_bail!(
                            "opened metadata changed the descriptor type from {} to {}",
                            node.dtype(),
                            file.dtype()
                        );
                    }
                    file.layout().validate_opened()?;
                    Ok(Arc::new(Plan::Lazy(file)))
                })
            },
        );
        (step, task)
    }

    pub(super) fn spawn_lazy_task(
        &self,
        lazy: Arc<dyn LazyNode>,
        subtree_request: SubtreeRequest,
    ) -> NodeTask<Arc<Plan>> {
        let mut request = subtree_request.into_expansion_request();
        if !self.is_lazy_root(&lazy) {
            request = request.after_file_expansion();
        }
        NodeTask::for_worker(
            lazy,
            request,
            Arc::clone(&self.registration.io_scope),
            |node, q, node_io| {
                Box::pin(async move {
                    let plan = node.expand(q, node_io).await?;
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
    ) -> NodeTask<ArrayRef> {
        let gate = self.registration.options.late_mat_gate;
        NodeTask::for_worker(
            nested,
            (rows, masks),
            Arc::clone(&self.registration.io_scope),
            move |node, (r, m), node_io| {
                node_io.set_late_mat_gate(gate);
                node.execute(r, m, node_io)
            },
        )
    }

    fn spawn_nested_tasks(
        &self,
        uncached_nested: Vec<PendingNestedNode>,
    ) -> Vec<(NestedCacheKey, NodeTask<ArrayRef>)> {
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
    ) -> NodeTask<Option<RowSet>> {
        let gate = self.registration.options.late_mat_gate;
        NodeTask::for_worker(
            nested,
            (rows, predicate),
            Arc::clone(&self.registration.io_scope),
            move |node, (r, pred), node_io| {
                node_io.set_late_mat_gate(gate);
                Box::pin(async move {
                    match node.eval_filter(r, pred, node_io) {
                        None => Ok(None),
                        Some(task) => task.await.map(Some),
                    }
                })
            },
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn apply_nested_filter(
        &mut self,
        execution: &mut MorselExecution,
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
        self.registration.bindings.ewma.record(
            c_idx,
            next_active.len(),
            active_rows.len().max(1),
            0,
        );
        if let Some(slot) = execution.satisfaction_by_slot.get_mut(c_idx) {
            *slot = ConjunctSatisfaction::satisfied_for(generation);
        }
        next_active
    }

    pub(super) fn spawn_unnest_elem_zones_task(
        &self,
        elem_plan: Arc<Plan>,
        elem_rows: RowSet,
        elem_conjuncts: Vec<CompiledConjunct>,
    ) -> NodeTask<(RowSet, u64)> {
        let args = UnnestElemZonesTaskArgs {
            elem_rows,
            elem_conjuncts,
            session: self.registration.request.session().clone(),
        };
        NodeTask::for_worker(
            elem_plan,
            args,
            Arc::new(self.registration.io_scope.child()),
            |plan, a, node_io| {
                Box::pin(async move {
                    let mut exec_ctx = ExecutionCtx::new(a.session.clone());
                    super::unnest::prune_elem_zones(
                        plan,
                        a.elem_rows.clone(),
                        &a.elem_conjuncts,
                        node_io,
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
        execution: MorselExecution,
        buffers: &ReadBuffers,
        uncached: Vec<PendingNestedNode>,
        resume_point: MorselResumePoint,
    ) -> VortexResult<()> {
        let pending = PendingNodeTask::MorselNested {
            execution,
            carried_bufs: buffers.clone(),
            tasks: self.spawn_nested_tasks(uncached),
            resume_point,
        };
        self.poll_pending_node_slot(pending, buffers.total_bytes())?;
        Ok(())
    }

    pub(super) fn queue_decode(
        &mut self,
        execution: MorselExecution,
        buffers: ReadBuffers,
        operation: MorselOperation,
    ) {
        let estimated_bytes = buffers.total_bytes();
        let work = ReadyCompute::new(self.compute_snapshot(), execution, buffers, operation);
        self.push_ready_compute(work, estimated_bytes);
    }
}

// Local format work follows the continuation, unlike a stealable payload.
// Visit every sibling because each may have stopped at a different read.
impl WorkerTask {
    pub(super) fn sponsor(&self, wait: &Arc<InputWait>) -> bool {
        match self {
            Self::PendingEvidence { pending, .. } => match pending {
                PendingEvidence::Subtree { task, .. } => task.node.sponsor(wait),
                PendingEvidence::Fields { tasks, .. } => {
                    let mut active = false;
                    for field in tasks {
                        active |= field.task.node.sponsor(wait);
                    }
                    active
                }
            },
            Self::PendingNodeTask { pending, .. } => match pending {
                PendingNodeTask::Delete { task, .. } => task.sponsor(wait),
                PendingNodeTask::Lazy { task, .. } => task.sponsor(wait),
                PendingNodeTask::NestedFilter { task, .. } => task.sponsor(wait),
                PendingNodeTask::UnnestElemZones { task, .. } => task.sponsor(wait),
                PendingNodeTask::MorselNested { tasks, .. } => {
                    let mut active = false;
                    for (_, task) in tasks {
                        active |= task.sponsor(wait);
                    }
                    active
                }
            },
            Self::AwaitHead(_) | Self::PendingKv { .. } | Self::ReadyCompute { .. } => false,
        }
    }
}
