//! Resolve parent offsets, page the element domain and prune elements with zone proofs.

use vortex_error::vortex_bail;

use super::*;
use crate::compile::evidence::CompiledProof;

impl Worker {
    /// Publishing a parent interval is separate from consuming a physical
    /// page. A single parent may span several pages in either direction.
    pub(super) fn complete_unnest_page(
        &mut self,
        mut state: LeaseState,
        target: super::unnest::UnnestListTarget,
        next_offsets: super::unnest::UnnestOffsetsPlan,
        page: Option<ArrayRef>,
    ) -> VortexResult<Option<ArrayRef>> {
        if self.shared.cancelled.load(Ordering::Acquire) || self.shared.output.is_done() {
            return Ok(None);
        }
        let reverse = self.shared.output.is_reverse_rows();
        if self.planner.has_any_dynamic_conjunct() {
            state.unnest_resume = Some(next_offsets.resume_point(reverse));
        }
        let mut ready = None;
        let mut limited = None;
        if let Some(ob) = self.shared.output.order_buffer().cloned() {
            let rows = state.lease.row_range();
            let remaining = state.remaining_delivery();
            let boundary = next_offsets
                .next_parent_offset(reverse, rows.end - rows.start)
                .map(|offset| rows.start + offset)
                .filter(|&end| remaining.start < end && end < remaining.end);
            let at_head = remaining.start == ob.next_expected_row();
            if let Some(arr) = page {
                if boundary.is_none()
                    && at_head
                    && !self.shared.output.has_row_limit()
                    && state.pending_unnest_subpages.is_empty()
                {
                    // The head may stream a split parent without advancing its
                    // delivery position until the final slice is known.
                    ready = Some(self.in_delivery_order(arr)?);
                } else {
                    state.pending_unnest_subpages.push(arr);
                }
            }
            if let Some(end) = boundary {
                let chunks = mem::take(&mut state.pending_unnest_subpages);
                if chunks.is_empty() {
                    self.shared.output.mark_pruned(remaining.start..end);
                } else {
                    let combined = LeaseState::combine_unnest_pages(chunks, reverse)?;
                    self.stage_folded_batch(remaining.start..end, combined)?;
                }
                state.commit_parents(end);
            } else if at_head
                && ob.row_limit().initial_limit().is_some_and(|limit| {
                    state
                        .pending_unnest_subpages
                        .iter()
                        .map(|arr| arr.len() as u64)
                        .sum::<u64>()
                        >= limit
                })
            {
                self.finish_terminal_empty_unnest(state)?;
                return self.try_pop_ordered_batch();
            }
        } else if let Some(arr) = page {
            if self.shared.output.has_row_limit() {
                self.stage_emitted_chunks(arr, None)?;
                limited = self.pop_ready_batch()?;
            } else {
                ready = Some(arr);
            }
        }

        if !self.shared.output.is_done() {
            self.after_unnest_offsets_resolved(state, target, next_offsets, &ReadBuffers::empty())?;
            if !self.has_ready_unlock() {
                self.flush_io_if_dirty();
            }
        }
        if let Some(arr) = ready {
            if self.ready_batches.is_empty() && arr.len() <= self.unnest_chunk_max_rows() {
                return Ok(Some(arr));
            }
            self.stage_emitted_chunks(arr, None)?;
            return self.pop_ready_batch();
        }
        if limited.is_some() {
            return Ok(limited);
        }
        self.try_pop_ordered_batch()
    }

    pub(super) fn start_unnest_offsets_phase(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        let mut reqs = Vec::new();
        super::unnest::collect_unnest_offsets_reads(
            &state,
            self.planner.request.blueprint(),
            &target,
            &state.lease.live_rows,
            &mut reqs,
        )?;
        let (carried, missing) = bufs.prepare_reads(reqs);
        if !missing.is_empty() {
            return self.submit_io(
                state,
                LeasePhase::UnnestOffsets { target },
                missing,
                carried,
            );
        }
        self.finish_unnest_offsets_io(state, target, carried)
    }

    pub(super) fn finish_unnest_offsets_io(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        bufs: ReadBuffers,
    ) -> VortexResult<()> {
        let est_bytes = bufs.total_bytes();
        let work = ReadyCompute::new(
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
            let batch =
                LeaseState::combine_unnest_pages(chunks, self.shared.output.is_reverse_rows())?;
            return self.stage_folded_batch(state.remaining_delivery(), batch);
        }
        self.prune_lease(state);
        Ok(())
    }

    pub(super) fn after_unnest_offsets_resolved(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        mut offsets_plan: super::unnest::UnnestOffsetsPlan,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        if self.shared.cancelled.load(Ordering::Acquire) || self.shared.output.is_done() {
            return self.finish_terminal_empty_unnest(state);
        }
        let Some(cu) = self.planner.request.blueprint().compiled_unnest().cloned() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest Blueprint");
        };
        let has_elem_or_post_filter = !cu.elem_conjuncts.is_empty()
            || self
                .planner
                .request
                .blueprint()
                .unnest_spec()
                .is_some_and(|s| s.post_filter.is_some());
        let page_raw_rows = if has_elem_or_post_filter {
            self.chunking.max_rows().saturating_mul(4)
        } else {
            self.chunking.max_rows()
        };
        let Some(page_offsets) =
            offsets_plan.take_next_page(page_raw_rows, self.shared.output.is_reverse_rows())
        else {
            return self.finish_terminal_empty_unnest(state);
        };
        let rem_offsets = (!offsets_plan.is_exhausted()).then(|| Box::new(offsets_plan));

        if !page_offsets.raw_elem_rows.is_empty() && !cu.elem_conjuncts.is_empty() {
            let elem_conjuncts =
                snapshot_elem_conjuncts(&cu.elem_conjuncts, self.shared.request.session());
            let sync_res = {
                let mut io_cx = IoCx::new(&self.shared.io_scope, &mut self.io_session);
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
        )
    }

    pub(super) fn after_unnest_elem_zones_pruned(
        &mut self,
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        elem_rows: RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        let Some(cu) = self.planner.request.blueprint().compiled_unnest().cloned() else {
            vortex_bail!("Internal error: unnest phase on non-Unnest Blueprint");
        };
        if elem_rows.is_empty() && rem_offsets.is_none() && !offsets_plan.has_any_synth_null {
            return self.finish_terminal_empty_unnest(state);
        }

        if !elem_rows.is_empty()
            && cu.elem_conjuncts.is_empty()
            && let Some(mut final_plan) = super::unnest::build_unnest_final_plan(
                &offsets_plan,
                elem_rows.clone(),
                None,
                true,
            )?
        {
            final_plan.remaining_offsets = rem_offsets;
            return self.start_unnest_project_phase(state, target, final_plan, bufs);
        }

        // Even a fully pruned page must evaluate potential synthetic NULLs.
        // Resume remaining pages through compute completion so a run of
        // immediately available proofs consumes bounded worker turns.
        if elem_rows.is_empty() {
            let work = ReadyCompute::new(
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
            self.push_ready_compute(work, bufs.total_bytes());
            return Ok(());
        }
        self.finish_unnest_elem_filter_io(state, target, offsets_plan, rem_offsets, elem_rows, bufs)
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
