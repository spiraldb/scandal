//! Start format operations and route their decoded arrays to the waiting morsel.

use vortex_array::arrays::BoolArray;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_error::vortex_bail;
use vortex_expr::ArrayExprExt;
use vortex_mask::Mask;

use super::*;
use crate::Emit;
use crate::format::SubtreeRequest;
use crate::scan::planner::fields::ProjectInput;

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

    pub(super) fn load_metadata(
        &self,
        lazy: Arc<dyn LazyNode>,
        speculative: bool,
    ) -> (ExpansionStep, NodeTask<Arc<Plan>>) {
        // Keep the scope's funding policy paired with the failure path.
        let (step, scope) = if speculative {
            // A declined batch may still have other published slots.
            // Drop just this subtree's remaining interest on completion.
            (
                ExpansionStep::SpeculativeMetadata,
                Arc::new(self.registration.io_scope.speculative_child()),
            )
        } else {
            (
                ExpansionStep::RequiredMetadata,
                Arc::clone(&self.registration.io_scope),
            )
        };
        let task = NodeTask::for_worker(lazy, (), scope, |node, (), io| {
            Box::pin(async move {
                let Some(source) = node.metadata_source() else {
                    vortex_bail!("node no longer offers metadata discovery");
                };
                let scope = node.expansion_scope();
                let loaded = source.load(&mut io.for_metadata()).await?;
                if loaded.dtype() != node.dtype() {
                    vortex_bail!(
                        "loaded metadata changed the descriptor type from {} to {}",
                        node.dtype(),
                        loaded.dtype()
                    );
                }
                if loaded.metadata_source().is_some() || loaded.expansion_scope() != scope {
                    vortex_bail!("metadata discovery must terminate in the same expansion scope");
                }
                Ok(Arc::new(Plan::Lazy(loaded)))
            })
        });
        (step, task)
    }

    pub(super) fn spawn_lazy_task(
        &self,
        lazy: Arc<dyn LazyNode>,
        subtree_request: SubtreeRequest,
        peer_partitions: usize,
    ) -> NodeTask<Arc<Plan>> {
        let mut request = subtree_request.into_expansion_request();
        if !self.is_lazy_root(&lazy) {
            request = request.after_file_expansion();
        }
        if peer_partitions > 1 {
            let per_file = request.hints().expected_workers.div_ceil(peer_partitions);
            request = request.with_expected_workers(per_file);
        }
        NodeTask::for_worker(
            lazy,
            request,
            Arc::clone(&self.registration.io_scope),
            |node, q, node_io| Box::pin(q.expand_checked(node, node_io)),
        )
    }

    fn spawn_async_leaf_task(
        &self,
        async_leaf: Arc<dyn AsyncLeafNode>,
        rows: RowSet,
        masks: Vec<FieldMask>,
        span: Option<(RowSet, Mask)>,
    ) -> NodeTask<ArrayRef> {
        NodeTask::for_worker(
            async_leaf,
            (rows, masks),
            Arc::clone(&self.registration.io_scope),
            move |node, (r, m), node_io| {
                let Some((span, mask)) = span else {
                    return node.execute(r, m, node_io);
                };
                Box::pin(async move {
                    let array = node.execute(&span, m, node_io).await?;
                    // Keep the original row set as the cache key. Only the
                    // format sees the wider selection, never the expression.
                    node_io.compute(move |_| array.filter(mask)).await
                })
            },
        )
    }

    fn spawn_async_leaf_tasks(
        &self,
        uncached_async_leaves: Vec<PendingAsyncLeaf>,
        selection: &RowSet,
        span: Option<(RowSet, Mask)>,
    ) -> Vec<(AsyncLeafCacheKey, NodeTask<ArrayRef>)> {
        uncached_async_leaves
            .into_iter()
            .map(|(key, node)| {
                let (path, rows, masks) = &key;
                let task = self.spawn_async_leaf_task(
                    node,
                    rows.clone(),
                    masks.clone(),
                    span.as_ref()
                        .filter(|_| path.is_top_level() && rows == selection)
                        .cloned(),
                );
                (key, task)
            })
            .collect()
    }

    pub(super) fn spawn_async_leaf_filter_task(
        &self,
        async_leaf: Arc<dyn AsyncLeafNode>,
        rows: RowSet,
        predicate: BoundExpression,
    ) -> NodeTask<RowSet> {
        NodeTask::for_worker(
            async_leaf,
            (rows, predicate),
            Arc::clone(&self.registration.io_scope),
            move |node, (r, pred), node_io| {
                Box::pin(async move {
                    let values = node.execute(r, &[FieldMask::All], node_io).await?;
                    let predicate = pred.clone();
                    let rows = r.clone();
                    node_io
                        .compute(move |ctx| {
                            let mask = values
                                .apply_bound(&predicate)?
                                .execute::<BoolArray>(ctx)?
                                .to_mask_fill_null_false(ctx)?;
                            rows.try_intersect_by_rank(&mask)
                        })
                        .await
                })
            },
        )
    }

    pub(super) fn apply_async_leaf_filter(
        &mut self,
        execution: &mut MorselExecution,
        c_idx: usize,
        generation: Option<u64>,
        eval_rows: &RowSet,
        matched: RowSet,
    ) {
        let next_active = Selection::survivors(&execution.morsel.live_rows, eval_rows, &matched);
        Selection::new(&next_active, &mut execution.satisfaction_by_slot)
            .resolve(c_idx, generation);
        execution.morsel.live_rows = next_active;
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

    /// An async leaf can unlock another stage of discovery. Resume
    /// the same phase as a completed physical read and recheck its inputs.
    pub(super) fn submit_async_leaves(
        &mut self,
        execution: MorselExecution,
        buffers: &ReadBuffers,
        uncached: Vec<PendingAsyncLeaf>,
        resume_point: MorselContinuation,
    ) -> VortexResult<()> {
        let allow_span = matches!(&resume_point, MorselContinuation::Project(resume)
                if matches!(resume.input, ProjectInput::Output(_)))
            && matches!(self.registration.bindings.program.emit(), Emit::Project(_))
            && !self.planner.has_any_dynamic_conjunct()
            && !self.has_unsatisfied_conjuncts(&execution.satisfaction_by_slot);
        let rows = &execution.morsel.live_rows;
        let span = allow_span.then(|| rows.projection_span()).flatten();
        let tasks = self.spawn_async_leaf_tasks(uncached, rows, span);
        let pending = PendingNodeTask::AsyncLeafReads {
            execution,
            carried_bufs: buffers.clone(),
            tasks,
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
// A sibling may finish while the host holds a reduction. Its reply only
// becomes runnable when the selection can accept the next answer.
impl WorkerTask {
    fn visit_nodes<T>(
        &self,
        include_parked: bool,
        mut visit: impl FnMut(&crate::plan::NodeResources) -> Option<T>,
    ) -> Option<T> {
        match self {
            Self::PendingEvidence { pending, .. } => match pending {
                PendingEvidence::Resident(task) => visit(&task.resources),
                PendingEvidence::Retained(task) => visit(&task.resources),
                PendingEvidence::Subtree { task, .. } => visit(&task.node.resources),
                PendingEvidence::Fields {
                    tasks, selection, ..
                } => {
                    if let FieldSelection::Applying(task) = selection {
                        let found = visit(&task.resources);
                        if found.is_some() || !include_parked {
                            return found;
                        }
                    }
                    tasks
                        .iter()
                        .find_map(|field| visit(&field.task.node.resources))
                }
            },
            Self::PendingNodeTask { pending, .. } => match pending {
                PendingNodeTask::Delete { task, .. } => visit(&task.resources),
                PendingNodeTask::Lazy { task, .. } => visit(&task.resources),
                PendingNodeTask::AsyncLeafFilter { task, .. } => visit(&task.resources),
                PendingNodeTask::UnnestElemZones { task, .. } => visit(&task.resources),
                PendingNodeTask::AsyncLeafReads { tasks, .. } => {
                    tasks.iter().find_map(|(_, task)| visit(&task.resources))
                }
            },
            Self::AwaitHead(_) | Self::PendingKv { .. } | Self::ReadyCompute { .. } => None,
        }
    }

    pub(super) fn take_format_job(&self) -> Option<crate::plan::FormatJob> {
        self.visit_nodes(false, |node| node.compute.as_ref()?.take())
    }

    pub(super) fn has_runnable_node(&self) -> bool {
        self.visit_nodes(false, |node| {
            node.compute.as_ref()?.runnable().then_some(())
        })
        .is_some()
    }

    pub(super) fn queued_format_jobs(&self) -> usize {
        let mut count = 0;
        self.visit_nodes::<()>(false, |node| {
            count += node.compute.as_ref()?.ready();
            None
        });
        count
    }

    pub(super) fn sponsor(&self, wait: &Arc<InputWait>) -> bool {
        let mut active = false;
        // Pending reads keep their sponsor while their sibling owns the selection.
        self.visit_nodes::<()>(true, |node| {
            active |= node.sponsor(wait);
            None
        });
        active
    }
}
