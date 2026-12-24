//! Static & dynamic filter stepping, dictionary pushdown cache, and pre-filter evidence waves.

mod bind;
mod offers;
use super::evidence::FieldWave;
use super::reads::ReadDependencies;
use super::*;
use crate::scan::compute::LiveInputs;
pub(super) use crate::scan::planner::evaluation::BoundFilterInputs;
use crate::scan::planner::evaluation::FilterCursor;
use crate::scan::planner::evaluation::{
    DictionaryInput, DictionaryValues, ExactFilterPlan, PredicateStep,
};
use crate::scan::planner::fields::FieldDemand;
pub(super) use offers::has_only_fixed_input_leaves_for_selection;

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
        order: Vec<usize>,
    ) -> VortexResult<()> {
        self.advance_filter_step(execution, FilterCursor::new(order), &ReadBuffers::empty())
    }

    pub(super) fn accept_filter(
        &mut self,
        mut execution: MorselExecution,
        cursor: FilterCursor,
        buffers: ReadBuffers,
        exact: ExactFilterPlan,
    ) -> VortexResult<()> {
        // A new predicate snapshot invalidates proof-derived scope and
        // cached answers. A physical column binding remains usable. The
        // code evaluator already refreshes its mask against the live version.
        let stale_mask = matches!(&exact, ExactFilterPlan::Dictionary(_, DictionaryValues::Cached(cached))
            if cached.dyn_gen != self.conjunct_dyn_gen(cursor.current()));
        if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) || stale_mask {
            return self.rerun_invalidated_dynamic_filter(execution, &buffers);
        }
        self.advance_bound(execution, cursor, &buffers, Some(exact))
    }

    /// The cursor only orders attempts. A declined strategy does not
    /// discharge the predicate. Projection derives its own inputs from
    /// the remaining proofs, including attempts before this cursor.
    pub(super) fn advance_filter_step(
        &mut self,
        execution: MorselExecution,
        cursor: FilterCursor,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        self.advance_bound(execution, cursor, buffers, None)
    }

    fn advance_bound(
        &mut self,
        mut execution: MorselExecution,
        mut cursor: FilterCursor,
        buffers: &ReadBuffers,
        mut prepared: Option<ExactFilterPlan>,
    ) -> VortexResult<()> {
        if !self.resolve_dynamic_snapshots_on_morsel(&mut execution) {
            return Ok(());
        }

        while !cursor.remaining().is_empty() {
            let c_idx = cursor.current();
            let exact = if let Some(exact) = prepared.take() {
                if self
                    .planner
                    .residuals(&execution.satisfaction_by_slot)
                    .covers(c_idx)
                {
                    cursor.advance();
                    continue;
                }
                exact
            } else {
                let eval_rows = match self
                    .planner
                    .predicate_step(&mut execution, cursor.remaining())
                {
                    PredicateStep::Satisfied => {
                        cursor.advance();
                        continue;
                    }
                    PredicateStep::Acquire(slots) => {
                        let mut wave = FieldWave::default();
                        for slot in slots {
                            self.path_evidence(slot, &mut execution, &mut wave)?;
                        }
                        if wave.is_empty() {
                            continue;
                        }
                        return self.start_field_wave(wave, execution, cursor, buffers.clone());
                    }
                    PredicateStep::Evaluate(rows) => rows,
                };

                // A cached bitmap can discharge this predicate before any filter reads.
                if let Some((kv, key)) = self.bitmap_lookup(&mut execution, c_idx) {
                    let active = Self::spawn_kv_lookup(
                        &kv,
                        key,
                        KvLookupContinuation::MorselFilterBitmap {
                            execution,
                            cursor,
                            carried_bufs: buffers.clone(),
                        },
                    );
                    self.poll_pending_kv_slot(active, buffers.total_bytes())?;
                    return Ok(());
                }

                let direct = offers::has_only_fixed_input_leaves_for_selection(
                    execution.morsel.plan.as_ref(),
                    &self.planner.request.program().masks.filter_cols[c_idx],
                );
                if !direct {
                    let can_chain = self.registration.options.kv_cache.is_none()
                        && !self.planner.has_any_dynamic_conjunct();
                    self.queue_decode(
                        execution,
                        buffers.clone(),
                        MorselOperation::BindFilter {
                            cursor,
                            eval_rows,
                            can_chain,
                        },
                    );
                    return Ok(());
                }
                ExactFilterPlan::bind(
                    &self.compute_snapshot(),
                    &execution,
                    buffers,
                    c_idx,
                    &execution.morsel.live_rows,
                    eval_rows,
                )?
            };
            let (binding, carried, missing) = match exact {
                ExactFilterPlan::WithProjection => {
                    cursor.advance();
                    continue;
                }
                ExactFilterPlan::AsyncLeaf(node, predicate, eval_rows) => {
                    if !node.supports_decoded_filter() {
                        cursor.advance();
                        continue;
                    }
                    let generation = self
                        .planner
                        .updates
                        .get(c_idx)
                        .and_then(Option::as_ref)
                        .map(|updates| updates.version());
                    let mut task =
                        self.spawn_async_leaf_filter_task(node, eval_rows.clone(), predicate);
                    // Keep immediate completions in this loop.
                    // Only a suspended filter needs to own the morsel and its continuation.
                    let waker = Waker::from(Arc::clone(&self.wake_queue));
                    match task.poll(&mut Context::from_waker(&waker))? {
                        Poll::Pending => {
                            self.pipeline.push_local(WorkerTask::PendingNodeTask {
                                estimated_bytes: buffers.total_bytes(),
                                pending: PendingNodeTask::AsyncLeafFilter {
                                    generation,
                                    execution,
                                    cursor,
                                    eval_rows,
                                    carried_bufs: buffers.clone(),
                                    task,
                                },
                            });
                            return Ok(());
                        }
                        Poll::Ready(matched) => {
                            self.apply_async_leaf_filter(
                                &mut execution,
                                c_idx,
                                generation,
                                &eval_rows,
                                matched,
                            );
                            if execution.morsel.live_rows.is_empty() {
                                self.prune_morsel(execution);
                                return Ok(());
                            }
                            if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                                return self.rerun_invalidated_dynamic_filter(execution, buffers);
                            }
                            if !self.resolve_dynamic_snapshots_on_morsel(&mut execution) {
                                return Ok(());
                            }
                        }
                    }
                    cursor.advance();
                    continue;
                }
                ExactFilterPlan::Dictionary(dictionary, values) => {
                    let (val_reqs, revisit) = match values {
                        DictionaryValues::Cached(cached) => {
                            return self.apply_cached_dict_values_step(
                                execution, cursor, dictionary, cached, buffers,
                            );
                        }
                        DictionaryValues::Reads { requests, revisit } => (requests, revisit),
                    };
                    let before = buffers.len();
                    let (carried, missing_vals) = buffers.prepare_reads(val_reqs);
                    if !missing_vals.is_empty() {
                        return self.submit_filter_io(
                            execution,
                            FilterContinuation::DictValues {
                                cursor,
                                dictionary,
                                revisit,
                            },
                            missing_vals,
                            carried,
                        );
                    }
                    if revisit {
                        if carried.len() > before {
                            return self.advance_bound(execution, cursor, &carried, None);
                        }
                        vortex_error::vortex_bail!(
                            "Dictionary values leaf requested a revisit without missing inputs"
                        );
                    }
                    return self.queue_dict_values_compute(execution, cursor, dictionary, carried);
                }

                ExactFilterPlan::Codes {
                    dictionary,
                    cached,
                    scope,
                    reads,
                    revisit,
                } => {
                    let kv_store_meta = self.build_filter_bitmap_store_meta(
                        &execution,
                        c_idx,
                        &scope,
                        scope.len() < execution.morsel.live_rows.len(),
                        ReadDependencies::bytes(&reads),
                    );
                    let before = buffers.len();
                    let (carried, missing) = buffers.prepare_reads(reads);
                    let resume = FilterContinuation::DictCodes {
                        cursor,
                        dictionary,
                        cached,
                        kv_store_meta,
                        revisit,
                    };
                    if missing.is_empty() {
                        if revisit {
                            if carried.len() > before {
                                return self.resume_morsel(
                                    execution,
                                    MorselContinuation::Filter(resume),
                                    carried,
                                );
                            }
                            vortex_error::vortex_bail!(
                                "Dictionary codes leaf requested a revisit without missing inputs"
                            );
                        }
                        return self.resume_morsel(
                            execution,
                            MorselContinuation::Filter(resume),
                            carried,
                        );
                    }
                    return self.submit_filter_io(execution, resume, missing, carried);
                }
                ExactFilterPlan::Fields(binding, requests) => {
                    let before = buffers.len();
                    let (carried, missing) = buffers.prepare_reads(requests);
                    if missing.is_empty() {
                        if binding.revisit && !binding.lists {
                            if carried.len() > before {
                                return self.advance_bound(execution, cursor, &carried, None);
                            }
                            vortex_error::vortex_bail!(
                                "Filter leaf requested a revisit without missing inputs"
                            );
                        }
                        return self.queue_bound_filter(execution, cursor, carried, binding);
                    }
                    (binding, carried, missing)
                }
                ExactFilterPlan::MissingFields(binding, missing) => {
                    (binding, buffers.clone(), missing)
                }
            };
            return self.submit_filter_io(
                execution,
                FilterContinuation::Fields {
                    cursor,
                    binding: Box::new(binding),
                },
                missing,
                carried,
            );
        }

        self.start_project_phase(execution, buffers)
    }

    pub(super) fn queue_dict_values_compute(
        &mut self,
        execution: MorselExecution,
        cursor: FilterCursor,
        dictionary: DictionaryInput,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        let c_idx = cursor.current();
        if let Some(cached) =
            self.lookup_dict_filter_cache(dictionary.share_id, &dictionary.values_plan, c_idx)
        {
            return self
                .apply_cached_dict_values_step(execution, cursor, dictionary, cached, &buffers);
        }
        let gen_before = self.conjunct_dyn_gen(c_idx);
        let estimated_bytes = buffers.total_bytes();
        let work = ReadyCompute::new(
            self.compute_snapshot(),
            execution,
            buffers,
            MorselOperation::DictValues {
                cursor,
                dictionary,
                gen_before,
            },
        );
        self.push_ready_compute(work, estimated_bytes);
        Ok(())
    }

    pub(super) fn apply_cached_dict_values_step(
        &mut self,
        mut execution: MorselExecution,
        mut cursor: FilterCursor,
        dictionary: DictionaryInput,
        cached: CachedDictFilter,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let program = Arc::clone(self.planner.request.program());
        let c_idx = cursor.current();
        let is_dyn = self
            .planner
            .updates
            .get(c_idx)
            .and_then(Option::as_ref)
            .is_some();
        let residual = self.planner.residuals(&execution.satisfaction_by_slot);
        let scope = residual.outstanding(c_idx, &execution.morsel.live_rows);
        let partial = scope.len() < execution.morsel.live_rows.len();
        let decode_cols = FieldDemand::payload(&program, &execution.morsel);
        let live = LiveInputs::new(
            &program,
            &decode_cols,
            residual,
            Some(c_idx),
            &execution.morsel.plan,
        );
        if cached.val_mask.true_count() == 0 {
            if partial {
                let kept = live.apply_scoped_matches(
                    &mut execution.decode_cache.col_cache,
                    &execution.morsel.live_rows,
                    &scope,
                    &RowSet::empty(),
                );
                Selection::new(&kept, &mut execution.satisfaction_by_slot).resolve(c_idx, None);
                execution.morsel.live_rows = kept;
                cursor.advance();
                return self.advance_filter_step(execution, cursor, buffers);
            }
            self.prune_morsel(execution);
            return Ok(());
        }
        let still_needed = crate::scan::compute::selection_contains_path(
            &decode_cols,
            &dictionary.target_path,
            execution.morsel.plan.dtype(),
        ) || live.filter_path(dictionary.top_col, &dictionary.target_path);
        if cached.val_mask.all_true()
            && !dictionary.codes_plan.dtype().is_nullable()
            && dictionary.ancestor_validities.is_empty()
            && !still_needed
        {
            Selection::new(
                &execution.morsel.live_rows,
                &mut execution.satisfaction_by_slot,
            )
            .resolve(c_idx, is_dyn.then_some(cached.dyn_gen));
            cursor.advance();
            return self.advance_filter_step(execution, cursor, buffers);
        }
        // Only a surviving mask can demand codes. Inline code-read collection when
        // codes and ancestor validities are all fixed-input leaves, avoiding a boxed
        // `MorselOperation::BindCodes` round-trip that stalls cross-morsel coalescing.
        let scope = scope.into_owned();
        let fixed_codes = offers::has_only_fixed_input_leaves(&dictionary.codes_plan)
            && dictionary
                .ancestor_validities
                .iter()
                .all(|v| offers::has_only_fixed_input_leaves(v));
        if fixed_codes {
            let mut reads = Vec::new();
            let mut scan_reads = crate::scan::compute::ScanReads::new(buffers, &mut reads);
            execution.collect_dictionary_codes(
                &program,
                &dictionary.codes_plan,
                &dictionary.ancestor_validities,
                &scope,
                &mut scan_reads,
            )?;
            let revisit = scan_reads.revisit;
            let kv_store_meta = self.build_filter_bitmap_store_meta(
                &execution,
                c_idx,
                &scope,
                scope.len() < execution.morsel.live_rows.len(),
                ReadDependencies::bytes(&reads),
            );
            let before = buffers.len();
            let (carried, missing) = buffers.prepare_reads(reads);
            let resume = FilterContinuation::DictCodes {
                cursor,
                dictionary,
                cached,
                kv_store_meta,
                revisit,
            };
            if missing.is_empty() {
                if revisit {
                    if carried.len() > before {
                        return self.resume_morsel(
                            execution,
                            MorselContinuation::Filter(resume),
                            carried,
                        );
                    }
                    vortex_error::vortex_bail!(
                        "Dictionary codes leaf requested a revisit without missing inputs"
                    );
                }
                return self.resume_morsel(execution, MorselContinuation::Filter(resume), carried);
            }
            return self.submit_filter_io(execution, resume, missing, carried);
        }
        self.queue_decode(
            execution,
            buffers.clone(),
            MorselOperation::BindCodes {
                cursor,
                dictionary,
                cached,
                scope,
            },
        );
        Ok(())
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
            .pipeline
            .local()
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
            u64::try_from(self.registration.frontier.unclaimed_work_hint()).unwrap_or(u64::MAX);
        total.saturating_add(unclaimed).min(cap)
    }
}
