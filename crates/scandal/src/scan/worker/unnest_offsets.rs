//! Resolve parent offsets, page the element domain and prune elements with zone proofs.

use vortex_error::vortex_bail;

use super::*;
use crate::compile::evidence::CompiledProof;

#[derive(Debug)]
pub(super) struct PendingUnnestPage {
    pub(super) execution: MorselExecution,
    target: super::unnest::UnnestListTarget,
    page: super::unnest::UnnestOffsetsPlan,
    tail: Option<Box<super::unnest::UnnestOffsetsPlan>>,
    pub(super) buffers: ReadBuffers,
}

impl ScanWorker {
    pub(super) fn resume_unnest_page(&mut self, page: PendingUnnestPage) -> VortexResult<()> {
        let PendingUnnestPage {
            mut execution,
            target,
            page,
            tail,
            buffers,
        } = page;
        if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
            return self.rerun_invalidated_dynamic_filter(execution, &buffers);
        }
        self.start_unnest_page(execution, target, page, tail, &buffers)
    }

    /// Publishing a parent interval is separate from consuming a physical
    /// page. A single parent may span several pages in either direction.
    pub(super) fn complete_unnest_page<const INLINE: bool>(
        &mut self,
        mut execution: MorselExecution,
        target: super::unnest::UnnestListTarget,
        mut next_offsets: super::unnest::UnnestOffsetsPlan,
        page: Option<OutputBatch>,
    ) -> VortexResult<Option<ArrayRef>> {
        if !self.registration.needs_input() {
            return Ok(None);
        }
        let reverse = self.registration.output.is_reverse_rows();
        if self.planner.has_any_dynamic_conjunct() {
            execution.unnest_resume = Some(next_offsets.resume_point(reverse));
        }
        // No sibling can interleave with this interval. Keep its original
        // position until the last page, including after dynamic revalidation.
        let ready = if let Some(arr) = page {
            if let Some(buffer) = self.registration.output.order_buffer() {
                self.publish_ordered(buffer, execution.morsel.delivery_row_range(), arr, false);
                if INLINE {
                    self.try_pop_ordered_batch()?
                } else {
                    None
                }
            } else {
                self.push_ready_batch(arr);
                if INLINE {
                    self.pop_ready_batch()?
                } else {
                    None
                }
            }
        } else {
            None
        };
        if self.registration.needs_input() {
            // Retain parent-side ReadBuffers across unnest pages (consumed element buffers were dropped).
            let parent_bufs = next_offsets.take_retained_parent_buffers();
            // Only inline execution can have claimed a batch before setup.
            let next =
                self.after_unnest_offsets_resolved(execution, target, next_offsets, &parent_bufs);
            self.settle_input(next)?;
            if !self.has_ready_unlock() {
                self.flush_io_if_dirty();
            }
        }
        Ok(ready)
    }

    pub(super) fn start_unnest_offsets_phase(
        &mut self,
        execution: MorselExecution,
        target: super::unnest::UnnestListTarget,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let mut reqs = Vec::new();
        let mut scan_reads = crate::scan::compute::ScanReads::new(buffers, &mut reqs);
        super::unnest::collect_unnest_offsets_reads(
            &execution,
            self.planner.request.program(),
            &target,
            &execution.morsel.live_rows,
            &mut scan_reads,
        )?;
        let revisit = scan_reads.revisit;
        let before = buffers.len();
        let (carried, missing) = buffers.prepare_reads(reqs);
        if !missing.is_empty() {
            return self.submit_io(
                execution,
                MorselContinuation::UnnestOffsets { target, revisit },
                missing,
                carried,
            );
        }
        if revisit {
            if carried.len() > before {
                return self.start_unnest_offsets_phase(execution, target, &carried);
            }
            vortex_bail!("Unnest offsets leaf requested a revisit without missing inputs");
        }
        self.finish_unnest_offsets_io(execution, target, carried)
    }

    pub(super) fn finish_unnest_offsets_io(
        &mut self,
        execution: MorselExecution,
        target: super::unnest::UnnestListTarget,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        let estimated_bytes = buffers.total_bytes();
        let work = ReadyCompute::new(
            self.compute_snapshot(),
            execution,
            buffers,
            MorselOperation::UnnestResolveOffsets { target },
        );
        self.push_ready_compute(work, estimated_bytes);
        Ok(())
    }

    pub(super) fn after_unnest_offsets_resolved(
        &mut self,
        execution: MorselExecution,
        target: super::unnest::UnnestListTarget,
        mut offsets_plan: super::unnest::UnnestOffsetsPlan,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        if !self.registration.needs_input() {
            return Ok(());
        }
        let Some(cu) = self.planner.request.program().compiled_unnest() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest ScanProgram");
        };
        let has_elem_or_post_filter = !cu.elem_conjuncts.is_empty()
            || self
                .planner
                .request
                .program()
                .unnest_spec()
                .is_some_and(|s| s.post_filter.is_some());
        let unnest_max_rows = self.registration.options.unnest_max_rows.max(1);
        let page_raw_rows = if has_elem_or_post_filter {
            unnest_max_rows.saturating_mul(4)
        } else {
            unnest_max_rows
        };
        let Some(page_offsets) =
            offsets_plan.take_next_page(page_raw_rows, self.registration.output.is_reverse_rows())
        else {
            self.prune_morsel(execution);
            return Ok(());
        };
        let rem_offsets = (!offsets_plan.is_exhausted()).then(|| Box::new(offsets_plan));

        // A staged page may already satisfy LIMIT. Defer further element
        // reads and their possible errors until delivery has claimed it.
        let await_delivery = match self.registration.output.order_buffer() {
            Some(buffer) => buffer.await_head(
                execution.morsel.delivery_row_range().start,
                rem_offsets.is_some(),
            ),
            None => self.registration.output.has_row_limit() && !self.ready_batches.is_empty(),
        };
        if await_delivery {
            self.pipeline
                .push_local(WorkerTask::AwaitHead(Box::new(PendingUnnestPage {
                    execution,
                    target,
                    page: page_offsets,
                    tail: rem_offsets,
                    buffers: buffers.clone(),
                })));
            Ok(())
        } else {
            self.start_unnest_page(execution, target, page_offsets, rem_offsets, buffers)
        }
    }

    fn start_unnest_page(
        &mut self,
        execution: MorselExecution,
        mut target: super::unnest::UnnestListTarget,
        page_offsets: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.program().compiled_unnest_arc() else {
            vortex_bail!("missing compiled UNNEST");
        };
        if !page_offsets.raw_elem_rows.is_empty() && !cu.elem_conjuncts.is_empty() {
            let has_dynamic = cu.updates().next().is_some();
            let elem_conjuncts = if !has_dynamic {
                let any_proof = cu
                    .elem_conjuncts
                    .iter()
                    .any(|c| c.falsify_proof.is_some() || c.single_path_falsify.is_some());
                if !any_proof {
                    let raw_rows = page_offsets.raw_elem_rows.clone();
                    return self.after_unnest_elem_zones_pruned(
                        execution,
                        target,
                        page_offsets,
                        rem_offsets,
                        raw_rows,
                        buffers,
                    );
                }
                cu.elem_conjuncts.clone()
            } else {
                let gens: SmallVec<[u64; 4]> = cu.updates().map(|u| u.version()).collect();
                let session = self.registration.request.session();
                target.cached_elem_conjuncts(&gens, || {
                    snapshot_elem_conjuncts(&cu.elem_conjuncts, session)
                })
            };
            let task = self.spawn_unnest_elem_zones_task(
                Arc::clone(&target.elements),
                page_offsets.raw_elem_rows.clone(),
                elem_conjuncts,
            );
            let estimated_bytes = buffers.total_bytes();
            let pending = PendingNodeTask::UnnestElemZones {
                execution,
                target,
                offsets_plan: page_offsets,
                rem_offsets,
                carried_bufs: buffers.clone(),
                task,
            };
            let _ = self.poll_pending_node_slot(pending, estimated_bytes)?;
            return Ok(());
        }
        let raw_rows = page_offsets.raw_elem_rows.clone();
        self.after_unnest_elem_zones_pruned(
            execution,
            target,
            page_offsets,
            rem_offsets,
            raw_rows,
            buffers,
        )
    }

    pub(super) fn after_unnest_elem_zones_pruned(
        &mut self,
        execution: MorselExecution,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        elem_rows: RowSet,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.program().compiled_unnest() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest ScanProgram");
        };
        if elem_rows.is_empty() && rem_offsets.is_none() && !offsets_plan.has_any_synth_null {
            self.prune_morsel(execution);
            return Ok(());
        }

        // Even a fully pruned page must evaluate potential synthetic NULLs.
        // Resume remaining pages through compute completion so a run of
        // immediately available proofs consumes bounded worker turns.
        if elem_rows.is_empty() || cu.elem_conjuncts.is_empty() {
            let work = ReadyCompute::new(
                self.compute_snapshot(),
                execution,
                buffers.clone(),
                MorselOperation::UnnestEvalElemFilter {
                    target,
                    offsets_plan,
                    elem_rows,
                    rem_offsets,
                },
            );
            self.push_ready_compute(work, buffers.total_bytes());
            return Ok(());
        }
        self.finish_unnest_elem_filter_io(
            execution,
            target,
            offsets_plan,
            rem_offsets,
            elem_rows,
            buffers,
        )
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
            let snap_eval = ScanProgram::snapshot_dynamic_expr(&conj.eval);
            if snap_eval == conj.eval {
                return conj.clone();
            }
            let compile_falsify = |expr: &BoundExpression| {
                let proof = if let Some(sc) = expr.as_opt::<Literal>()
                    && let Some(b) = sc.as_bool_opt()
                {
                    match b.value() {
                        Some(true) => None,
                        Some(false) | None => Some(bound_lit(true)),
                    }
                } else {
                    EvidenceEvaluator::compile_falsify_with_session(expr, session)
                }?;
                CompiledProof::compile(proof).ok().map(Arc::new)
            };
            let falsify_proof = compile_falsify(&snap_eval);
            let (single_col_expr, single_col_falsify) = match &conj.single_col_expr {
                Some((fid, col_expr)) => {
                    let col_snap = ScanProgram::snapshot_dynamic_expr(col_expr);
                    let col_falsify = compile_falsify(&col_snap);
                    (Some((*fid, col_snap)), col_falsify)
                }
                None => (None, None),
            };
            let (single_path_expr, single_path_falsify, single_path_null_can_satisfy) = match &conj
                .single_path_expr
            {
                Some((fp, path_expr)) => {
                    let path_snap = ScanProgram::snapshot_dynamic_expr(path_expr);
                    let path_falsify = compile_falsify(&path_snap);
                    let ctx = exec_ctx.get_or_insert_with(|| ExecutionCtx::new(session.clone()));
                    let null_sat = ScanProgram::leaf_expr_null_can_satisfy(&path_snap, ctx);
                    (Some((fp.clone(), path_snap)), path_falsify, null_sat)
                }
                None => (None, None, true),
            };
            let mut updated = conj.clone();
            updated.eval = snap_eval;
            updated.falsify_proof = falsify_proof;
            updated.satisfy_proof = None;
            updated.single_col_expr = single_col_expr;
            updated.single_col_falsify = single_col_falsify;
            updated.single_col_satisfy = None;
            updated.single_path_expr = single_path_expr;
            updated.single_path_falsify = single_path_falsify;
            updated.single_path_satisfy = None;
            updated.single_path_null_can_satisfy = single_path_null_can_satisfy;
            updated
        })
        .collect()
}
