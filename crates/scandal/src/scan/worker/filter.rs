//! Static & dynamic filter stepping, dictionary pushdown cache, and pre-filter evidence waves.

mod bind;
mod offers;
use super::evidence::{FieldWave, Resident};
use super::reads::ReadDependencies;
use super::*;
use crate::scan::compute::{LiveInputs, should_use_full_span};
use crate::scan::planner::evaluation::{DictionaryInput, Evaluation};
use crate::scan::planner::fields::FieldDemand;
pub(super) use bind::{BoundFields, Prepared};
use bind::{DictionaryValues, Exact};
pub(super) use offers::{Admission, Offers};

impl ScanWorker {
    pub(super) fn lookup_dict_filter_cache(
        &self,
        share_id: ShareId,
        values_plan: &Arc<Plan>,
        c_idx: usize,
    ) -> Option<CachedDictFilter> {
        let values_key = DictValuesKey::from_values_plan(values_plan);
        let cur_gen = self.conjunct_dyn_gen(c_idx);
        self.registration
            .bindings
            .dictionaries
            .get(&(share_id, values_key, c_idx), cur_gen)
    }

    #[inline]
    pub(super) fn conjunct_dyn_gen(&self, c_idx: usize) -> u64 {
        match self.planner.updates.get(c_idx).and_then(Option::as_ref) {
            Some(updates) => updates.version(),
            None => 0,
        }
    }

    pub(super) fn start_filter_then_project(
        &mut self,
        execution: MorselExecution,
    ) -> VortexResult<()> {
        let order = self
            .registration
            .bindings
            .ewma
            .ordered_conjuncts_with_priors(
                self.planner.request.program().conjuncts.len(),
                0,
                &self.planner.request.program().conjunct_priors,
            );
        let active_rows = execution.morsel.live_rows.clone();
        if order.len() > 1 && matches!(execution.morsel.plan.as_ref(), Plan::Struct { .. }) {
            return self.start_prefilter_evidence_wave(execution, order.to_vec(), active_rows);
        }
        self.advance_filter_step(
            execution,
            order.to_vec(),
            0,
            active_rows,
            &ReadBuffers::empty(),
        )
    }

    pub(super) fn start_prefilter_evidence_wave(
        &mut self,
        mut execution: MorselExecution,
        order: Vec<usize>,
        active_rows: RowSet,
    ) -> VortexResult<()> {
        let program = Arc::clone(self.planner.request.program());
        let mut wave = FieldWave::default();

        // Apply resident proofs before pricing any optional cold work.
        for &c_idx in &order {
            Selection::new(&active_rows, &mut execution.satisfaction_by_slot).promote(c_idx);
            if self
                .planner
                .residuals(&execution.satisfaction_by_slot)
                .covers(c_idx)
            {
                continue;
            }
            let conjunct = &program.conjuncts[c_idx];
            if self
                .planner
                .updates
                .get(c_idx)
                .and_then(Option::as_ref)
                .is_some()
            {
                let live_eval = ScanProgram::snapshot_dynamic_expr(&conjunct.eval);
                if live_eval
                    .as_opt::<Literal>()
                    .and_then(|s| s.as_bool_opt())
                    .is_some_and(|b| b.value() != Some(true))
                {
                    let cur_gen = self.conjunct_dyn_gen(c_idx);
                    self.registration.bindings.ewma.record(c_idx, 0, 100, 0);
                    self.registration
                        .bindings
                        .ewma
                        .record_dynamic_selectivity(c_idx, cur_gen, 0);
                    self.prune_morsel(execution);
                    return Ok(());
                }
            }
            self.path_evidence(c_idx, &mut execution, &mut wave)?;
        }
        self.start_field_wave(wave, execution, order, 0, active_rows, ReadBuffers::empty())
    }

    pub(super) fn accept_filter(&mut self, prepared: Prepared) -> VortexResult<()> {
        let Prepared {
            mut execution,
            order,
            step,
            active_rows,
            buffers,
            exact,
        } = prepared;
        // A new predicate snapshot invalidates proof-derived scope and
        // cached answers. A physical column binding remains usable. The
        // code evaluator already refreshes its mask against the live version.
        let stale_mask = matches!(&exact, Exact::Dictionary(_, DictionaryValues::Cached(cached))
            if cached.dyn_gen != self.conjunct_dyn_gen(order[step]));
        if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) || stale_mask {
            execution.morsel.live_rows = active_rows;
            return self.rerun_invalidated_dynamic_filter(execution, &buffers);
        }
        self.advance_bound(execution, order, step, active_rows, &buffers, Some(exact))
    }

    /// The cursor only orders attempts. A declined strategy does not
    /// discharge the predicate. Projection derives its own inputs from
    /// the remaining proofs, including attempts before this cursor.
    pub(super) fn advance_filter_step(
        &mut self,
        execution: MorselExecution,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        self.advance_bound(execution, order, step, active_rows, buffers, None)
    }

    fn advance_bound(
        &mut self,
        mut execution: MorselExecution,
        order: Vec<usize>,
        mut step: usize,
        mut active_rows: RowSet,
        buffers: &ReadBuffers,
        mut prepared: Option<Exact>,
    ) -> VortexResult<()> {
        if !self.resolve_dynamic_snapshots_on_morsel(&mut execution) {
            return Ok(());
        }
        let program = Arc::clone(self.planner.request.program());

        while step < order.len() {
            let c_idx = order[step];
            Selection::new(&active_rows, &mut execution.satisfaction_by_slot).promote(c_idx);
            if self
                .planner
                .residuals(&execution.satisfaction_by_slot)
                .covers(c_idx)
            {
                prepared = None;
                step += 1;
                continue;
            }
            let conjunct = &program.conjuncts[c_idx];
            if self
                .planner
                .updates
                .get(c_idx)
                .and_then(Option::as_ref)
                .is_some()
            {
                let live_eval = ScanProgram::snapshot_dynamic_expr(&conjunct.eval);
                if live_eval
                    .as_opt::<Literal>()
                    .and_then(|s| s.as_bool_opt())
                    .is_some_and(|b| b.value() != Some(true))
                {
                    let cur_gen = self.conjunct_dyn_gen(c_idx);
                    self.registration.bindings.ewma.record(c_idx, 0, 100, 0);
                    self.registration
                        .bindings
                        .ewma
                        .record_dynamic_selectivity(c_idx, cur_gen, 0);
                    self.prune_morsel(execution);
                    return Ok(());
                }
            }

            let exact = if let Some(exact) = prepared.take() {
                exact
            } else {
                let mut wave = FieldWave::default();
                self.path_evidence(c_idx, &mut execution, &mut wave)?;
                if !wave.is_empty() {
                    return self.start_field_wave(
                        wave,
                        execution,
                        order,
                        step,
                        active_rows,
                        buffers.clone(),
                    );
                }
                let eval_rows = self
                    .planner
                    .residuals(&execution.satisfaction_by_slot)
                    .outstanding(c_idx, &active_rows)
                    .into_owned();
                if eval_rows.is_empty() {
                    Selection::new(&active_rows, &mut execution.satisfaction_by_slot)
                        .promote(c_idx);
                    step += 1;
                    continue;
                }

                // A cached bitmap can discharge this predicate before any filter reads.
                if let Some((kv, key)) = self.bitmap_lookup(&mut execution, c_idx) {
                    let active = Self::spawn_kv_lookup(
                        &kv,
                        key,
                        KvLookupContinuation::MorselFilterBitmap {
                            execution,
                            order,
                            step,
                            c_idx,
                            active_rows,
                            carried_bufs: buffers.clone(),
                        },
                    );
                    self.poll_pending_kv_slot(active, buffers.total_bytes())?;
                    return Ok(());
                }

                let snapshot = self.compute_snapshot();
                let direct = match execution.morsel.plan.as_ref() {
                    Plan::Leaf(leaf) => leaf.has_fixed_inputs(),
                    Plan::AsyncLeaf(_) => true,
                    _ => false,
                };
                if !direct {
                    let buffers = buffers.clone();
                    let is_partial_hint = eval_rows.len() < active_rows.len();
                    let kv_store_meta = self.build_filter_bitmap_store_meta(
                        &execution,
                        c_idx,
                        &eval_rows,
                        is_partial_hint,
                        0,
                    );
                    return self.poll_resident(buffers.total_bytes(), move |io| {
                        Box::pin(async move {
                            io.compute(move |exec_ctx| {
                                let exact = Exact::bind(
                                    &snapshot,
                                    &execution,
                                    c_idx,
                                    &active_rows,
                                    eval_rows,
                                )?;
                                if let Exact::Fields(binding, requests) = exact {
                                    if !binding.lists
                                        && requests.iter().all(|req| buffers.satisfies_request(req))
                                    {
                                        let carried = if requests.is_empty() {
                                            buffers
                                        } else {
                                            let (carried, _) = buffers.prepare_reads(requests);
                                            carried
                                        };
                                        let kv_store_meta = kv_store_meta.map(|mut meta| {
                                            meta.storage_bytes_read = binding.filter_req_bytes;
                                            meta
                                        });
                                        let output =
                                            crate::scan::compute::execute_filter_step_outcome(
                                                snapshot,
                                                execution,
                                                carried,
                                                order,
                                                step,
                                                active_rows,
                                                binding.eval_rows,
                                                binding.is_partial,
                                                binding.is_struct_root,
                                                binding.root_validity_plan,
                                                binding.filter_fields,
                                                binding.col_needs_full,
                                                binding.use_full_span,
                                                kv_store_meta,
                                                exec_ctx,
                                            )?;
                                        return Ok(Resident::Outcome(Box::new(output)));
                                    }
                                    let prepared = Box::new(Prepared {
                                        execution,
                                        order,
                                        step,
                                        active_rows,
                                        buffers,
                                        exact: Exact::Fields(binding, requests),
                                    });
                                    return Ok(Resident::Filter(prepared));
                                }
                                let prepared = Box::new(Prepared {
                                    execution,
                                    order,
                                    step,
                                    active_rows,
                                    buffers,
                                    exact,
                                });
                                Ok(Resident::Filter(prepared))
                            })
                            .await
                        })
                    });
                }
                Exact::bind(&snapshot, &execution, c_idx, &active_rows, eval_rows)?
            };
            match exact {
                Exact::WithProjection => {
                    step += 1;
                    continue;
                }
                Exact::AsyncLeaf(node, predicate) => {
                    let eval_rows = self
                        .planner
                        .residuals(&execution.satisfaction_by_slot)
                        .outstanding(c_idx, &active_rows)
                        .into_owned();
                    let generation = self
                        .planner
                        .updates
                        .get(c_idx)
                        .and_then(Option::as_ref)
                        .map(|updates| updates.version());
                    let mut task =
                        self.spawn_async_leaf_filter_task(node, eval_rows.clone(), predicate);
                    // Keep immediate completions in this loop, including unsupported hooks.
                    // Only a suspended filter needs to own the morsel and its continuation.
                    let waker = Waker::from(Arc::clone(&self.wake_queue));
                    match task.poll(&mut Context::from_waker(&waker))? {
                        Poll::Pending => {
                            self.slots.push(WorkerTask::PendingNodeTask {
                                estimated_bytes: buffers.total_bytes(),
                                pending: PendingNodeTask::AsyncLeafFilter {
                                    generation,
                                    execution,
                                    order,
                                    step,
                                    active_rows,
                                    eval_rows,
                                    carried_bufs: buffers.clone(),
                                    task,
                                },
                            });
                            return Ok(());
                        }
                        Poll::Ready(None) => {} // Leave the conjunct in the residual.
                        Poll::Ready(Some(matched)) => {
                            active_rows = self.apply_async_leaf_filter(
                                &mut execution,
                                c_idx,
                                generation,
                                &active_rows,
                                &eval_rows,
                                matched,
                            );
                            if active_rows.is_empty() {
                                self.prune_morsel(execution);
                                return Ok(());
                            }
                            if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                                execution.morsel.live_rows = active_rows;
                                return self.rerun_invalidated_dynamic_filter(execution, buffers);
                            }
                            if !self.resolve_dynamic_snapshots_on_morsel(&mut execution) {
                                return Ok(());
                            }
                        }
                    }
                    step += 1;
                    continue;
                }
                Exact::Dictionary(
                    DictionaryInput {
                        target_path,
                        top_col,
                        ancestor_validities,
                        codes_plan,
                        values_plan,
                        share_id,
                    },
                    values,
                ) => {
                    let val_reqs = match values {
                        DictionaryValues::Cached(cached) => {
                            return self.apply_cached_dict_values_step(
                                execution,
                                order,
                                step,
                                active_rows,
                                target_path,
                                top_col,
                                ancestor_validities,
                                codes_plan,
                                share_id,
                                cached,
                                buffers,
                            );
                        }
                        DictionaryValues::Reads(requests) => requests,
                    };
                    let (carried, missing_vals) = buffers.prepare_reads(val_reqs);
                    if !missing_vals.is_empty() {
                        return self.submit_filter_io(
                            execution,
                            MorselResumePoint::DictValues {
                                order,
                                step,
                                active_rows,
                                target_path,
                                top_col,
                                ancestor_validities,
                                codes_plan,
                                values_plan,
                                share_id,
                            },
                            missing_vals,
                            carried,
                        );
                    }
                    return self.queue_dict_values_compute(
                        execution,
                        order,
                        step,
                        active_rows,
                        target_path,
                        top_col,
                        ancestor_validities,
                        codes_plan,
                        values_plan,
                        share_id,
                        carried,
                    );
                }

                Exact::Codes {
                    target_path,
                    top_col,
                    ancestor_validities,
                    codes_plan,
                    share_id,
                    cached,
                    scope,
                    reads,
                } => {
                    let kv_store_meta = self.build_filter_bitmap_store_meta(
                        &execution,
                        c_idx,
                        &scope,
                        scope.len() < active_rows.len(),
                        ReadDependencies::bytes(&reads),
                    );
                    let (carried, missing) = buffers.prepare_reads(reads);
                    let resume = MorselResumePoint::DictCodes {
                        order,
                        step,
                        active_rows,
                        target_path,
                        top_col,
                        ancestor_validities,
                        codes_plan,
                        share_id,
                        cached,
                        kv_store_meta,
                    };
                    if missing.is_empty() {
                        return self.resume_morsel(execution, resume, carried);
                    }
                    return self.submit_filter_io(execution, resume, missing, carried);
                }
                Exact::Fields(binding, requests) => {
                    let (carried, missing) = buffers.prepare_reads(requests);
                    if missing.is_empty() {
                        return self.queue_bound_filter(
                            execution,
                            order,
                            step,
                            active_rows,
                            carried,
                            binding,
                        );
                    }
                    return self.submit_filter_io(
                        execution,
                        MorselResumePoint::Filter {
                            order,
                            step,
                            active_rows,
                            binding: Box::new(binding),
                        },
                        missing,
                        carried,
                    );
                }
            }
        }

        execution.morsel.live_rows = active_rows;
        self.start_project_phase(execution, buffers)
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn queue_dict_values_compute(
        &mut self,
        execution: MorselExecution,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        values_plan: Arc<Plan>,
        share_id: ShareId,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        let c_idx = order[step];
        if let Some(cached) = self.lookup_dict_filter_cache(share_id, &values_plan, c_idx) {
            return self.apply_cached_dict_values_step(
                execution,
                order,
                step,
                active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                share_id,
                cached,
                &buffers,
            );
        }
        let gen_before = self.conjunct_dyn_gen(c_idx);
        let estimated_bytes = buffers.total_bytes();
        let work = ReadyCompute::new(
            self.compute_snapshot(),
            execution,
            buffers,
            MorselOperation::DictValues {
                order,
                step,
                active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                values_plan,
                share_id,
                gen_before,
            },
        );
        self.push_ready_compute(work, estimated_bytes);
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn apply_cached_dict_values_step(
        &mut self,
        mut execution: MorselExecution,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        share_id: ShareId,
        cached: CachedDictFilter,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let program = Arc::clone(self.planner.request.program());
        let c_idx = order[step];
        let is_dyn = self
            .planner
            .updates
            .get(c_idx)
            .and_then(Option::as_ref)
            .is_some();
        let residual = self.planner.residuals(&execution.satisfaction_by_slot);
        let scope = residual.outstanding(c_idx, &active_rows);
        let partial = scope.len() < active_rows.len();
        let decode_cols = FieldDemand::payload(&program, &execution.morsel);
        let live = LiveInputs::new(
            &program,
            &decode_cols,
            residual,
            Some(c_idx),
            &execution.morsel.plan,
        );
        if cached.val_mask.true_count() == 0 {
            self.registration.bindings.ewma.record(c_idx, 0, 1_000, 0);
            if is_dyn {
                self.registration.bindings.ewma.record_dynamic_selectivity(
                    c_idx,
                    cached.dyn_gen,
                    0,
                );
            }
            if partial {
                let kept = live.apply_scoped_matches(
                    &mut execution.decode_cache.col_cache,
                    &active_rows,
                    &scope,
                    &RowSet::empty(),
                );
                Selection::new(&kept, &mut execution.satisfaction_by_slot).resolve(c_idx, None);
                return self.advance_filter_step(execution, order, step + 1, kept, buffers);
            }
            self.prune_morsel(execution);
            return Ok(());
        }
        let still_needed = crate::scan::compute::col_mask_contains_path(
            &decode_cols,
            &target_path,
            execution.morsel.plan.dtype(),
        ) || live.filter_path(top_col, &target_path);
        if cached.val_mask.all_true()
            && !WindowedPlan::dtype(&codes_plan).is_nullable()
            && ancestor_validities.is_empty()
            && !still_needed
        {
            self.registration
                .bindings
                .ewma
                .record(c_idx, 0, 1_000, 1_000_000);
            if is_dyn {
                self.registration.bindings.ewma.record_dynamic_selectivity(
                    c_idx,
                    cached.dyn_gen,
                    1_000_000,
                );
            }
            Selection::new(&active_rows, &mut execution.satisfaction_by_slot)
                .resolve(c_idx, is_dyn.then_some(cached.dyn_gen));
            return self.advance_filter_step(execution, order, step + 1, active_rows, buffers);
        }
        // Only a surviving mask can demand codes. Its selection may need
        // page planning, including an independently encoded ancestor validity.
        let scope = scope.into_owned();
        let buffers = buffers.clone();
        self.poll_resident(buffers.total_bytes(), move |io| {
            Box::pin(async move {
                let prepared = io
                    .compute(move |_| {
                        let mut reads = Vec::new();
                        execution.collect_reads(&program, &codes_plan, &scope, &mut reads)?;
                        for validity in &ancestor_validities {
                            execution.collect_reads(&program, validity, &scope, &mut reads)?;
                        }
                        Ok(Box::new(Prepared {
                            execution,
                            order,
                            step,
                            active_rows,
                            buffers,
                            exact: Exact::Codes {
                                target_path,
                                top_col,
                                ancestor_validities,
                                codes_plan,
                                share_id,
                                cached,
                                scope,
                                reads,
                            },
                        }))
                    })
                    .await?;
                Ok(Resident::Filter(prepared))
            })
        })
    }

    /// Estimates the live pipelined morsel concurrency (`>= 1`) sharing the object's transfer
    /// bandwidth during this scan (`active_slots + deque_slots + local_run_remaining + frontier_unclaimed`),
    /// capped at `late_mat_gate.max_wave_amortization_ways`.
    pub(super) fn estimate_pipelined_wave_morsels(&self) -> u64 {
        let cap = self
            .registration
            .options
            .late_mat_gate
            .max_wave_amortization_ways
            .max(1);
        if cap <= 1 {
            return 1;
        }
        let dq = self.registration.deque.summary();
        let in_flight_slots = self
            .slots
            .len()
            .saturating_add(dq.pending_count)
            .saturating_add(dq.ready_count);
        let mut total = (in_flight_slots as u64).saturating_add(1);
        if total >= cap {
            return cap;
        }
        for run in &self.local_runs {
            total = total.saturating_add(run.cursor.remaining() as u64);
            if total >= cap {
                return cap;
            }
        }
        let unclaimed =
            u64::try_from(self.registration.frontier.unclaimed_work()).unwrap_or(u64::MAX);
        total.saturating_add(unclaimed).min(cap)
    }
}
