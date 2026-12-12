//! Static & dynamic filter stepping, dictionary pushdown cache, and pre-filter evidence waves.

use super::*;
use crate::scan::compute::should_use_full_span;

impl Worker {
    pub(super) fn lookup_dict_filter_cache(
        &self,
        share_id: ShareId,
        values_plan: &Arc<Plan>,
        c_idx: usize,
    ) -> Option<CachedDictFilter> {
        let values_key = DictValuesKey::from_values_plan(values_plan);
        let cur_gen = self.conjunct_dyn_gen(c_idx);
        self.dict_filter_cache
            .get(&(share_id, values_key, c_idx), cur_gen)
    }

    pub(super) fn insert_dict_filter_cache(
        &mut self,
        share_id: ShareId,
        values_plan: &Arc<Plan>,
        c_idx: usize,
        dyn_gen: u64,
        cached: CachedDictFilter,
    ) {
        let values_key = DictValuesKey::from_values_plan(values_plan);
        self.dict_filter_cache
            .insert((share_id, values_key, c_idx), dyn_gen, cached);
    }

    #[inline]
    pub(super) fn conjunct_dyn_gen(&self, c_idx: usize) -> u64 {
        match self
            .conjunct_dyn_updates
            .get(c_idx)
            .and_then(Option::as_ref)
        {
            Some(updates) => updates.version(),
            None => 0,
        }
    }

    pub(super) fn start_filter_then_project(
        &mut self,
        state: LeaseState,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let order = self.ewma.ordered_conjuncts_with_priors(
            self.request.blueprint.conjuncts.len(),
            0,
            &self.request.blueprint.conjunct_priors,
        );
        let active_rows = state.lease.live_rows.clone();
        if order.len() > 1 && matches!(state.lease.plan.as_ref(), Plan::Struct { .. }) {
            return self.start_prefilter_evidence_wave(
                state,
                order.to_vec(),
                active_rows,
                is_lookahead,
            );
        }
        self.advance_filter_step(
            state,
            order.to_vec(),
            0,
            active_rows,
            &ReadBuffers::empty(),
            is_lookahead,
        )
    }

    pub(super) fn start_prefilter_evidence_wave(
        &mut self,
        mut state: LeaseState,
        order: Vec<usize>,
        mut active_rows: RowSet,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let plan = Arc::clone(&state.lease.plan);
        let Plan::Struct { .. } = plan.as_ref() else {
            return self.advance_filter_step(
                state,
                order,
                0,
                active_rows,
                &ReadBuffers::empty(),
                is_lookahead,
            );
        };
        let bp = Arc::clone(&self.request.blueprint);
        let mut io_candidates: Vec<(
            usize,
            bool,
            BoundExpression,
            Arc<dyn EvidenceSource>,
            Arc<Plan>,
            ZoneBounds,
        )> = Vec::new();

        // Pass 1: evaluate all in-memory zone maps synchronously (0 I/O, 0 task allocs).
        for &c_idx in &order {
            if state
                .satisfaction
                .get(c_idx)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                continue;
            }
            let conjunct = &bp.conjuncts[c_idx];
            if self
                .conjunct_dyn_updates
                .get(c_idx)
                .and_then(Option::as_ref)
                .is_some()
            {
                let live_eval = Blueprint::snapshot_dynamic_expr(&conjunct.eval);
                if live_eval
                    .as_opt::<Literal>()
                    .and_then(|s| s.as_bool_opt())
                    .is_some_and(|b| b.value() != Some(true))
                {
                    let cur_gen = self.conjunct_dyn_gen(c_idx);
                    self.ewma.record(c_idx, 0, 100, 0);
                    self.ewma.record_dynamic_selectivity(c_idx, cur_gen, 0);
                    return Ok(());
                }
            }
            let Some((target_path, path_expr)) = &conjunct.single_path_expr else {
                continue;
            };
            let Some(resolved_path) = resolve_path_in_plan(&plan, target_path)? else {
                continue;
            };
            let Plan::Indexed {
                data: col_data,
                evidence: col_ev,
            } = resolved_path.leaf_plan.as_ref()
            else {
                continue;
            };
            if !self.can_use_path_evidence(c_idx, resolved_path.any_ancestor_nullable) {
                continue;
            }
            let bounds = col_ev.zone_bounds();
            let cur_gen = self.conjunct_dyn_gen(c_idx);
            if bounds.is_empty()
                || !state
                    .evaluated_col_evidence
                    .insert((c_idx, target_path.clone(), cur_gen))
            {
                continue;
            }
            let col_span = 0..col_data.row_count();
            if col_ev.zone_stat_cost() == EvidenceCost::InMemory
                && let Some(sync_res) = self.try_eval_evidence_sync(
                    col_ev,
                    col_data,
                    &bounds,
                    col_span,
                    &active_rows,
                    &state.satisfaction,
                    Some((c_idx, resolved_path.any_ancestor_nullable)),
                )
            {
                let resolved = sync_res?;
                if !self.apply_column_evidence(
                    c_idx,
                    &bounds,
                    resolved,
                    &mut active_rows,
                    &mut state.satisfaction,
                ) {
                    return Ok(());
                }
                continue;
            }
            if col_ev.zone_stat_cost() == EvidenceCost::InMemory
                || self.passes_eval_index_roi_gate_with_fallback(
                    col_ev.as_ref(),
                    path_expr,
                    col_data,
                    Some(&plan),
                    &active_rows,
                    &ColMask::all(),
                )
            {
                io_candidates.push((
                    c_idx,
                    resolved_path.any_ancestor_nullable,
                    path_expr.clone(),
                    Arc::clone(col_ev),
                    Arc::clone(col_data),
                    bounds,
                ));
            }
        }

        // Pass 2: launch all remaining ROI-approved `IoIndex` columns together in 1 parallel wave.
        if !io_candidates.is_empty() {
            let mut est_bytes = 0usize;
            let mut tasks = Vec::with_capacity(io_candidates.len());
            for (c_idx, any_ancestor_nullable, path_expr, col_ev, col_data, bounds) in io_candidates
            {
                if let EvidenceCost::IoIndex { estimated_bytes } = col_ev.zone_stat_cost() {
                    est_bytes = est_bytes.saturating_add(estimated_bytes);
                } else if let Some(EvidenceCost::IoIndex { estimated_bytes }) =
                    col_ev.index_cost(&path_expr)
                {
                    est_bytes = est_bytes.saturating_add(estimated_bytes);
                }
                let col_span = 0..col_data.row_count();
                let task = self.spawn_evidence_task(
                    col_ev,
                    &col_data,
                    &bounds,
                    col_span,
                    &active_rows,
                    &state.satisfaction,
                    Some((c_idx, any_ancestor_nullable)),
                );
                tasks.push(PreFilterEvidenceTask {
                    c_idx,
                    bounds,
                    task,
                });
            }
            let _ = self.poll_pending_evidence_slot(
                PendingEvidence::PreFilterWave {
                    state,
                    order,
                    active_rows,
                    tasks,
                },
                est_bytes,
            )?;
            return Ok(());
        }

        self.advance_filter_step(
            state,
            order,
            0,
            active_rows,
            &ReadBuffers::empty(),
            is_lookahead,
        )
    }

    pub(super) fn advance_filter_step(
        &mut self,
        mut state: LeaseState,
        order: Vec<usize>,
        mut step: usize,
        mut active_rows: RowSet,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        if !self.resolve_dynamic_snapshots_on_lease(&mut state) {
            return Ok(());
        }
        let bp = Arc::clone(&self.request.blueprint);
        let decode_cols = bp.masks.decode_cols(bp.is_aggregate());
        let root_dtype = plan_dtype(&state.lease.plan).cloned();

        while step < order.len() {
            let c_idx = order[step];
            if state
                .satisfaction
                .get(c_idx)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                step += 1;
                continue;
            }
            let conjunct = &bp.conjuncts[c_idx];
            if self
                .conjunct_dyn_updates
                .get(c_idx)
                .and_then(Option::as_ref)
                .is_some()
            {
                let live_eval = Blueprint::snapshot_dynamic_expr(&conjunct.eval);
                if live_eval
                    .as_opt::<Literal>()
                    .and_then(|s| s.as_bool_opt())
                    .is_some_and(|b| b.value() != Some(true))
                {
                    let cur_gen = self.conjunct_dyn_gen(c_idx);
                    self.ewma.record(c_idx, 0, 100, 0);
                    self.ewma.record_dynamic_selectivity(c_idx, cur_gen, 0);
                    return Ok(());
                }
            }

            let is_struct_root = matches!(state.lease.plan.as_ref(), Plan::Struct { .. });
            let (filter_fields_opt, root_validity_plan): (
                Option<Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)>>,
                Option<Arc<Plan>>,
            ) = match state.lease.plan.as_ref() {
                Plan::Struct { fields, .. } => {
                    let val_plan = fields.validity()?;
                    let f_masks = conjunct.filter_cols.to_field_masks(fields.dtype());
                    let sf_opt = fields.dtype().as_struct_fields_opt();
                    let resolved: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)> = fields
                        .fields(&f_masks)?
                        .into_iter()
                        .map(|(idx, p)| {
                            let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                                Some(name) => {
                                    FieldMaskOps::step(&f_masks, &Field::Name(name.clone()))
                                }
                                None => vec![FieldMask::All],
                            };
                            (FieldId(idx), p, child_masks)
                        })
                        .collect();
                    let val_has_nested = val_plan
                        .as_deref()
                        .is_some_and(|vp| Self::contains_nested_plan_masked(vp, &[FieldMask::All]));
                    if val_has_nested
                        || resolved
                            .iter()
                            .any(|(_, p, m)| Self::contains_nested_plan_masked(p, m))
                    {
                        // If this conjunct targets a single `Plan::Nested` column (with no
                        // struct-level validity) and the `NestedNode` implements `eval_filter`,
                        // evaluate it early during Wave-1 filtering so rejected rows never
                        // trigger decoding of projected sibling columns.
                        if val_plan.is_none()
                            && resolved.len() == 1
                            && let Plan::Nested(nested_node) = resolved[0].1.as_ref()
                            && let Some((_, col_expr)) = &conjunct.single_col_expr
                        {
                            let eval_rows = state.satisfaction.get(c_idx).map_or_else(
                                || active_rows.clone(),
                                |s| s.unsatisfied_rows(&active_rows),
                            );
                            let is_partial = eval_rows.len() < active_rows.len();
                            if let Some(task) = self.spawn_nested_filter_task(
                                Arc::clone(nested_node),
                                eval_rows.clone(),
                                col_expr.clone(),
                            ) {
                                let est_bytes = bufs.total_bytes();
                                let pending = PendingNode::NestedFilter {
                                    state,
                                    order,
                                    step,
                                    active_rows,
                                    eval_rows,
                                    is_partial,
                                    carried_bufs: bufs.clone(),
                                    is_lookahead,
                                    task,
                                };
                                self.poll_pending_node_slot(pending, est_bytes)?;
                                return Ok(());
                            }
                        }
                        (None, None)
                    } else {
                        (Some(resolved), val_plan)
                    }
                }
                Plan::Nested(nested_node) => {
                    let eval_rows = state
                        .satisfaction
                        .get(c_idx)
                        .map_or_else(|| active_rows.clone(), |s| s.unsatisfied_rows(&active_rows));
                    let is_partial = eval_rows.len() < active_rows.len();
                    if let Some(task) = self.spawn_nested_filter_task(
                        Arc::clone(nested_node),
                        eval_rows.clone(),
                        conjunct.eval.clone(),
                    ) {
                        let est_bytes = bufs.total_bytes();
                        let pending = PendingNode::NestedFilter {
                            state,
                            order,
                            step,
                            active_rows,
                            eval_rows,
                            is_partial,
                            carried_bufs: bufs.clone(),
                            is_lookahead,
                            task,
                        };
                        self.poll_pending_node_slot(pending, est_bytes)?;
                        return Ok(());
                    }
                    (None, None)
                }
                Plan::Leaf(_) => {
                    let cols = if conjunct.filter_cols.is_empty() {
                        Vec::new()
                    } else {
                        vec![(
                            FieldId(0),
                            Arc::clone(&state.lease.plan),
                            vec![FieldMask::All],
                        )]
                    };
                    (Some(cols), None)
                }
                _ if peel_dict_plan(&state.lease.plan).is_some() => {
                    let cols = if conjunct.filter_cols.is_empty() {
                        Vec::new()
                    } else {
                        vec![(
                            FieldId(0),
                            Arc::clone(&state.lease.plan),
                            vec![FieldMask::All],
                        )]
                    };
                    (Some(cols), None)
                }
                _ => (None, None),
            };

            if let Some(filter_fields) = filter_fields_opt {
                // 1. Per-column / nested-path `Plan::Indexed` inspection.
                let cur_gen = self.conjunct_dyn_gen(c_idx);
                if filter_fields.len() == 1
                    && let Some((target_path, path_expr)) = &conjunct.single_path_expr
                    && let Some(resolved_path) =
                        resolve_path_in_plan(&state.lease.plan, target_path)?
                    && let Plan::Indexed {
                        data: col_data,
                        evidence: col_ev,
                    } = resolved_path.leaf_plan.as_ref()
                    && self.can_use_path_evidence(c_idx, resolved_path.any_ancestor_nullable)
                    && state
                        .evaluated_col_evidence
                        .insert((c_idx, target_path.clone(), cur_gen))
                {
                    let bounds = col_ev.zone_bounds();
                    if !bounds.is_empty() {
                        let col_span = 0..col_data.row_count();
                        if col_ev.zone_stat_cost() == EvidenceCost::InMemory
                            && let Some(sync_res) = self.try_eval_evidence_sync(
                                col_ev,
                                col_data,
                                &bounds,
                                col_span.clone(),
                                &active_rows,
                                &state.satisfaction,
                                Some((c_idx, resolved_path.any_ancestor_nullable)),
                            )
                        {
                            let resolved = sync_res?;
                            if !self.apply_column_evidence(
                                c_idx,
                                &bounds,
                                resolved,
                                &mut active_rows,
                                &mut state.satisfaction,
                            ) {
                                return Ok(());
                            }
                            if state
                                .satisfaction
                                .get(c_idx)
                                .is_some_and(ConjunctSatisfaction::is_all)
                            {
                                step += 1;
                                continue;
                            }
                        } else if col_ev.zone_stat_cost() == EvidenceCost::InMemory
                            || self.passes_eval_index_roi_gate_with_fallback(
                                col_ev.as_ref(),
                                path_expr,
                                col_data,
                                Some(&state.lease.plan),
                                &active_rows,
                                &ColMask::all(),
                            )
                        {
                            let est_bytes = match col_ev.zone_stat_cost() {
                                EvidenceCost::InMemory => match col_ev.index_cost(path_expr) {
                                    Some(EvidenceCost::IoIndex { estimated_bytes }) => {
                                        estimated_bytes
                                    }
                                    _ => 0,
                                },
                                EvidenceCost::IoIndex { estimated_bytes } => estimated_bytes,
                            };
                            let task = self.spawn_evidence_task(
                                Arc::clone(col_ev),
                                col_data,
                                &bounds,
                                col_span,
                                &active_rows,
                                &state.satisfaction,
                                Some((c_idx, resolved_path.any_ancestor_nullable)),
                            );
                            let _ = self.poll_pending_evidence_slot(
                                PendingEvidence::Column {
                                    state,
                                    order,
                                    step,
                                    active_rows,
                                    carried_bufs: bufs.clone(),
                                    bounds,
                                    task,
                                },
                                est_bytes,
                            )?;
                            return Ok(());
                        }
                    }
                }

                let eval_rows = state
                    .satisfaction
                    .get(c_idx)
                    .map_or_else(|| active_rows.clone(), |s| s.unsatisfied_rows(&active_rows));
                if eval_rows.is_empty() {
                    if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                    step += 1;
                    continue;
                }

                let is_partial = eval_rows.len() < active_rows.len();

                // 1b. Tier-1 (`PredicateBitmap`) KV cache probe before submitting filter I/O.
                if self.try_start_filter_bitmap_kv_lookup(
                    &mut state,
                    &order,
                    step,
                    c_idx,
                    &active_rows,
                    bufs,
                    is_lookahead,
                )? {
                    return Ok(());
                }

                // 2. `Plan::Dict` value pushdown with cross-morsel cache (supports arbitrary `FieldPath`).
                if !is_partial
                    && filter_fields.len() == 1
                    && let Some((cand_path, _)) = &conjunct.single_path_expr
                    && let Some(resolved_path) = resolve_path_in_plan(&state.lease.plan, cand_path)?
                    && let Some((codes_plan, values_plan, share_id)) =
                        peel_dict_plan(&resolved_path.leaf_plan)
                {
                    let effective_nullable = WindowedPlan::dtype(codes_plan).is_nullable()
                        || resolved_path.any_ancestor_nullable;
                    let elig = match conjunct.dict_pushdown_path() {
                        DictPathPushdownEligibility::Eligible(p) => {
                            DictPathPushdownEligibility::Eligible(p.clone())
                        }
                        DictPathPushdownEligibility::Ineligible(
                            IneligibleReason::NotNullStrict,
                        ) if !effective_nullable => {
                            DictPushdownCompiler::check_path_with_nullability(&conjunct.eval, false)
                        }
                        DictPathPushdownEligibility::Ineligible(
                            IneligibleReason::NotNullStrict,
                        ) if self
                            .conjunct_dyn_updates
                            .get(c_idx)
                            .and_then(Option::as_ref)
                            .is_some() =>
                        {
                            DictPushdownCompiler::check_path_with_nullability(
                                &Blueprint::snapshot_dynamic_expr(&conjunct.eval),
                                effective_nullable,
                            )
                        }
                        other => other.clone(),
                    };
                    let top_col = resolved_path.top_field_id;
                    let top_cached = state
                        .col_cache
                        .get(bp.slot_for_field_id(top_col), &active_rows)
                        .is_some();
                    let path_cached = bp
                        .slot_for_path(cand_path)
                        .is_some_and(|s| state.col_cache.has(s, &active_rows));
                    if let DictPathPushdownEligibility::Eligible(target_path) = elig
                        && &target_path == cand_path
                        && filter_fields[0].0 == top_col
                        && !top_cached
                        && !path_cached
                    {
                        let codes_plan = Arc::clone(codes_plan);
                        let ancestor_validities = resolved_path.ancestor_validities;
                        if let Some(cached) =
                            self.lookup_dict_filter_cache(share_id, values_plan, c_idx)
                        {
                            return self.apply_cached_dict_values_step(
                                state,
                                order,
                                step,
                                active_rows,
                                target_path,
                                top_col,
                                ancestor_validities,
                                codes_plan,
                                share_id,
                                cached,
                                bufs,
                                is_lookahead,
                            );
                        }
                        let values_plan = Arc::clone(values_plan);
                        let val_rows = RowSet::from_range(0..values_plan.row_count());
                        let mut val_reqs = Vec::new();
                        state.collect_reads(
                            &self.request.blueprint,
                            &values_plan,
                            &val_rows,
                            &mut val_reqs,
                        )?;
                        let mut missing_vals: Vec<_> = val_reqs
                            .into_iter()
                            .filter(|r| !bufs.satisfies_request(r))
                            .collect();
                        if !missing_vals.is_empty() {
                            let fused = self.maybe_fuse_late_mat_reads(
                                &mut state,
                                &order,
                                step,
                                &active_rows,
                                bufs,
                                Some((&codes_plan, &ancestor_validities)),
                                &mut missing_vals,
                            )?;
                            if fused {
                                self.flush_telemetry();
                            }
                            return self.submit_io(
                                state,
                                LeasePhase::DictValues {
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
                                bufs.clone(),
                                is_lookahead,
                            );
                        }
                        return self.queue_dict_values_compute(
                            state,
                            order,
                            step,
                            active_rows,
                            target_path,
                            top_col,
                            ancestor_validities,
                            codes_plan,
                            values_plan,
                            share_id,
                            bufs.clone(),
                        );
                    }
                }

                // 3. Projected-filter coalescing & read collection.
                let morsel_rows = state.lease.plan.row_count();
                let use_full_span = should_use_full_span(
                    &state,
                    &bp,
                    conjunct,
                    is_struct_root,
                    root_validity_plan.as_ref(),
                    &filter_fields,
                    &active_rows,
                    morsel_rows,
                );
                let full_rows = use_full_span.then(|| RowSet::from_range(0..morsel_rows));
                let mut col_needs_full: Vec<bool> = Vec::with_capacity(filter_fields.len());
                let mut reqs = Vec::new();
                for (id, child, child_masks) in &filter_fields {
                    if let Some(full_rs) = &full_rows {
                        col_needs_full.push(true);
                        let slot = bp.slot_for_field_id(*id);
                        if state.col_cache.get_full(slot, morsel_rows).is_none() {
                            let field_plan_path = PlanPath::root_field(id.0);
                            state.collect_reads_at_plan_path(
                                &self.request.blueprint,
                                child,
                                full_rs,
                                child_masks,
                                &field_plan_path,
                                None,
                                &mut reqs,
                            )?;
                        }
                        continue;
                    }
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    let in_decode = match root_dtype.as_ref() {
                        Some(dt) => decode_cols.contains_in_dtype(*id, dt),
                        None => decode_cols.contains(*id),
                    };
                    let in_later_outside = is_partial
                        && order[step + 1..].iter().any(|&next_c| {
                            let next_referenced = match root_dtype.as_ref() {
                                Some(dt) => {
                                    bp.conjuncts[next_c].filter_cols.contains_in_dtype(*id, dt)
                                }
                                None => bp.conjuncts[next_c].filter_cols.contains(*id),
                            };
                            next_referenced
                                && state.satisfaction.get(next_c).is_none_or(|s| {
                                    !s.unsatisfied_rows(&active_rows)
                                        .difference(&eval_rows)
                                        .is_empty()
                                })
                        });
                    let read_full =
                        !is_partial || (is_full_child && (in_decode || in_later_outside));
                    col_needs_full.push(read_full);
                    let target_rows = if read_full { &active_rows } else { &eval_rows };
                    let slot = bp.slot_for_field_id(*id);
                    if !state.col_cache.has(slot, target_rows)
                        && (!is_partial || !state.col_cache.has(slot, &active_rows))
                    {
                        let field_plan_path = PlanPath::root_field(id.0);
                        state.collect_reads_at_plan_path(
                            &self.request.blueprint,
                            child,
                            target_rows,
                            child_masks,
                            &field_plan_path,
                            None,
                            &mut reqs,
                        )?;
                    }
                }
                if let Some(vp) = &root_validity_plan {
                    let val_plan_path = PlanPath::root_validity();
                    state.collect_reads_at_plan_path(
                        &self.request.blueprint,
                        vp,
                        &eval_rows,
                        &[FieldMask::All],
                        &val_plan_path,
                        None,
                        &mut reqs,
                    )?;
                }

                let filter_req_bytes: u64 = reqs
                    .iter()
                    .map(|r| u64::try_from(r.target.read.len()).unwrap_or(u64::MAX))
                    .fold(0_u64, u64::saturating_add);
                let mut missing: Vec<_> = reqs
                    .iter()
                    .filter(|r| !bufs.satisfies_request(r))
                    .cloned()
                    .collect();
                if !missing.is_empty() {
                    let fused = self.maybe_fuse_late_mat_reads(
                        &mut state,
                        &order,
                        step,
                        &active_rows,
                        bufs,
                        None,
                        &mut missing,
                    )?;
                    if fused {
                        self.flush_telemetry();
                    }
                    return self.submit_io(
                        state,
                        LeasePhase::Filter {
                            order,
                            step,
                            active_rows,
                        },
                        missing,
                        bufs.clone(),
                        is_lookahead,
                    );
                }

                // Check if any filter column has unresolved `Plan::List` offsets ready to decode.
                let mut has_ready_list = false;
                for ((id, child, child_masks), &read_full) in
                    filter_fields.iter().zip(&col_needs_full)
                {
                    let target_rows = if read_full { &active_rows } else { &eval_rows };
                    let slot = bp.slot_for_field_id(*id);
                    if !state.col_cache.has(slot, target_rows)
                        && (!is_partial || !state.col_cache.has(slot, &active_rows))
                        && state.has_ready_unresolved_lists_at_plan_path(
                            &self.request.blueprint,
                            child,
                            target_rows,
                            child_masks,
                            &PlanPath::root_field(id.0),
                            false,
                            bufs,
                        )?
                    {
                        has_ready_list = true;
                        break;
                    }
                }
                if !has_ready_list
                    && let Some(vp) = &root_validity_plan
                    && state.has_ready_unresolved_lists_at_plan_path(
                        &self.request.blueprint,
                        vp,
                        &eval_rows,
                        &[FieldMask::All],
                        &PlanPath::root_validity(),
                        false,
                        bufs,
                    )?
                {
                    has_ready_list = true;
                }
                if has_ready_list {
                    let mut next_bufs = bufs.clone();
                    for r in &reqs {
                        let _ = next_bufs.ensure_subrange_entry(r);
                    }
                    let est_bytes = next_bufs.total_bytes();
                    let work = ComputeWork::new(
                        true,
                        self.lease_runtime(),
                        state,
                        bufs.clone(),
                        ComputeKind::ResolveFilterLists {
                            order,
                            step,
                            active_rows,
                            eval_rows,
                            is_partial,
                            root_validity_plan,
                            filter_fields,
                            col_needs_full,
                        },
                    );
                    self.push_ready_compute(work, est_bytes);
                    return Ok(());
                }

                // Hand pure-CPU filter decode + evaluation back to the host as `ComputeWork`!
                let kv_store_meta = self.build_filter_bitmap_store_meta(
                    &state,
                    c_idx,
                    &eval_rows,
                    is_partial,
                    filter_req_bytes,
                );
                let mut next_bufs = bufs.clone();
                for r in &reqs {
                    let _ = next_bufs.ensure_subrange_entry(r);
                }
                let est_bytes = next_bufs.total_bytes();
                let work = ComputeWork::new(
                    true,
                    self.lease_runtime(),
                    state,
                    next_bufs,
                    ComputeKind::FilterStep {
                        order,
                        step,
                        active_rows,
                        eval_rows,
                        is_partial,
                        is_struct_root,
                        root_dtype,
                        root_validity_plan,
                        filter_fields,
                        col_needs_full,
                        use_full_span,
                        kv_store_meta,
                    },
                );
                self.push_ready_compute(work, est_bytes);
                return Ok(());
            }
            step += 1;
        }

        state.lease.live_rows = active_rows;
        self.start_project_phase(state, bufs, is_lookahead)
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn queue_dict_values_compute(
        &mut self,
        state: LeaseState,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        values_plan: Arc<Plan>,
        share_id: ShareId,
        bufs: ReadBuffers,
    ) -> VortexResult<()> {
        let c_idx = order[step];
        if let Some(cached) = self.lookup_dict_filter_cache(share_id, &values_plan, c_idx) {
            return self.apply_cached_dict_values_step(
                state,
                order,
                step,
                active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                share_id,
                cached,
                &bufs,
                false,
            );
        }
        let gen_before = self.conjunct_dyn_gen(c_idx);
        let est_bytes = bufs.total_bytes();
        let work = ComputeWork::new(
            true,
            self.lease_runtime(),
            state,
            bufs,
            ComputeKind::DictValues {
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
        self.push_ready_compute(work, est_bytes);
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn apply_cached_dict_values_step(
        &mut self,
        mut state: LeaseState,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        share_id: ShareId,
        cached: CachedDictFilter,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let bp = Arc::clone(&self.request.blueprint);
        let c_idx = order[step];
        let is_dyn = self
            .conjunct_dyn_updates
            .get(c_idx)
            .and_then(Option::as_ref)
            .is_some();
        if cached.val_mask.true_count() == 0 {
            self.ewma.record(c_idx, 0, 1_000, 0);
            if is_dyn {
                self.ewma
                    .record_dynamic_selectivity(c_idx, cached.dyn_gen, 0);
            }
            return Ok(());
        }
        let root_dtype = plan_dtype(&state.lease.plan).cloned();
        let decode_cols = bp.masks.decode_cols(bp.is_aggregate());
        let in_decode = col_mask_contains_path(decode_cols, &target_path, root_dtype.as_ref());
        let still_needed = in_decode
            || order[step + 1..].iter().any(|&next_c| {
                state.satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                    && col_mask_contains_path(
                        &bp.conjuncts[next_c].filter_cols,
                        &target_path,
                        root_dtype.as_ref(),
                    )
            });
        if cached.val_mask.all_true()
            && !WindowedPlan::dtype(&codes_plan).is_nullable()
            && ancestor_validities.is_empty()
            && !still_needed
        {
            self.ewma.record(c_idx, 0, 1_000, 1_000_000);
            if is_dyn {
                self.ewma
                    .record_dynamic_selectivity(c_idx, cached.dyn_gen, 1_000_000);
            }
            if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                *slot = ConjunctSatisfaction::satisfied_for(is_dyn.then_some(cached.dyn_gen));
            }
            return self.advance_filter_step(
                state,
                order,
                step + 1,
                active_rows,
                bufs,
                is_lookahead,
            );
        }
        let mut codes_reqs = Vec::new();
        state.collect_reads(
            &self.request.blueprint,
            &codes_plan,
            &active_rows,
            &mut codes_reqs,
        )?;
        for val_plan in &ancestor_validities {
            state.collect_reads(
                &self.request.blueprint,
                val_plan,
                &active_rows,
                &mut codes_reqs,
            )?;
        }
        let codes_req_bytes: u64 = codes_reqs
            .iter()
            .map(|r| u64::try_from(r.target.read.len()).unwrap_or(u64::MAX))
            .fold(0_u64, u64::saturating_add);
        let kv_store_meta = self.build_filter_bitmap_store_meta(
            &state,
            c_idx,
            &active_rows,
            false,
            codes_req_bytes,
        );
        let mut missing_codes: Vec<_> = codes_reqs
            .iter()
            .filter(|r| !bufs.satisfies_request(r))
            .cloned()
            .collect();
        if !missing_codes.is_empty() {
            let fused = self.maybe_fuse_late_mat_reads(
                &mut state,
                &order,
                step,
                &active_rows,
                bufs,
                None,
                &mut missing_codes,
            )?;
            if fused {
                self.flush_telemetry();
            }
            return self.submit_io(
                state,
                LeasePhase::DictCodes {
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
                },
                missing_codes,
                bufs.clone(),
                is_lookahead,
            );
        }
        let mut next_bufs = bufs.clone();
        for r in &codes_reqs {
            let _ = next_bufs.ensure_subrange_entry(r);
        }
        let est_bytes = next_bufs.total_bytes();
        let work = ComputeWork::new(
            true,
            self.lease_runtime(),
            state,
            next_bufs,
            ComputeKind::DictCodes {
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
            },
        );
        self.push_ready_compute(work, est_bytes);
        Ok(())
    }

    pub(super) fn contains_nested_plan_masked(plan: &Plan, masks: &[FieldMask]) -> bool {
        if masks.is_empty() {
            return false;
        }
        match plan {
            Plan::Nested(_) => true,
            Plan::Leaf(_) => false,
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::contains_nested_plan_masked(data, masks)
            }
            Plan::Dict { codes, values, .. } => {
                Self::contains_nested_plan_masked(codes, &[FieldMask::All])
                    || Self::contains_nested_plan_masked(values, masks)
            }
            Plan::List {
                offsets,
                elements,
                validity,
                ..
            } => {
                let elem_masks = step_list_element_masks(masks);
                Self::contains_nested_plan_masked(offsets, &[FieldMask::All])
                    || Self::contains_nested_plan_masked(elements, &elem_masks)
                    || validity
                        .as_deref()
                        .is_some_and(|v| Self::contains_nested_plan_masked(v, &[FieldMask::All]))
            }
            Plan::Concat { children, .. } => children
                .iter()
                .any(|c| Self::contains_nested_plan_masked(c, masks)),
            Plan::Sequence(_) => false,
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                let child_has_nested = fields.fields(masks).is_ok_and(|cols| {
                    cols.into_iter().any(|(idx, p)| {
                        let sub = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                            Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                            None => vec![FieldMask::All],
                        };
                        Self::contains_nested_plan_masked(&p, &sub)
                    })
                });
                child_has_nested
                    || fields
                        .validity()
                        .ok()
                        .flatten()
                        .is_some_and(|v| Self::contains_nested_plan_masked(&v, &[FieldMask::All]))
            }
            Plan::Lazy(_) | Plan::Empty { .. } => false,
        }
    }

    pub(super) fn contains_nested_or_list_plan_masked(plan: &Plan, masks: &[FieldMask]) -> bool {
        if masks.is_empty() {
            return false;
        }
        match plan {
            Plan::Nested(_) | Plan::List { .. } => true,
            Plan::Leaf(_) | Plan::Sequence(_) | Plan::Lazy(_) | Plan::Empty { .. } => false,
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::contains_nested_or_list_plan_masked(data, masks)
            }
            Plan::Dict { codes, values, .. } => {
                Self::contains_nested_or_list_plan_masked(codes, &[FieldMask::All])
                    || Self::contains_nested_or_list_plan_masked(values, masks)
            }
            Plan::Concat { children, .. } => children
                .iter()
                .any(|c| Self::contains_nested_or_list_plan_masked(c, masks)),
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                let child_has = fields.fields(masks).is_ok_and(|cols| {
                    cols.into_iter().any(|(idx, p)| {
                        let sub = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                            Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                            None => vec![FieldMask::All],
                        };
                        Self::contains_nested_or_list_plan_masked(&p, &sub)
                    })
                });
                child_has
                    || fields.validity().ok().flatten().is_some_and(|v| {
                        Self::contains_nested_or_list_plan_masked(&v, &[FieldMask::All])
                    })
            }
        }
    }

    /// Estimates the live pipelined morsel concurrency (`>= 1`) sharing the object's transfer
    /// bandwidth during this scan (`active_slots + deque_slots + local_run_remaining + frontier_unclaimed`),
    /// capped at `late_mat_gate.max_wave_amortization_ways`.
    pub(super) fn estimate_pipelined_wave_morsels(&self) -> u64 {
        let cap = self.late_mat_gate.max_wave_amortization_ways.max(1);
        if cap <= 1 {
            return 1;
        }
        let dq = self.deque.summary();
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
            total = total.saturating_add(u64::from(run.cursor.remaining()));
            if total >= cap {
                return cap;
            }
        }
        let unclaimed = u64::try_from(self.frontier.unclaimed_work()).unwrap_or(u64::MAX);
        total.saturating_add(unclaimed).min(cap)
    }

    /// Evaluates [`LateMatCostGate`] when entering a filter I/O step on `state`, fusing remaining
    /// filter conjuncts and projected payload column reads into `filter_reqs` (`1-RTT` single
    /// `IoIntent::Fetch` wave) when `expected_saved_bytes / bandwidth < rtt_penalty`, or keeping
    /// `2-RTT` late materialization otherwise.
    #[expect(clippy::too_many_arguments)]
    fn maybe_fuse_late_mat_reads(
        &mut self,
        state: &mut LeaseState,
        order: &[usize],
        step: usize,
        active_rows: &RowSet,
        bufs: &ReadBuffers,
        dict_codes: Option<(&Arc<Plan>, &[Arc<Plan>])>,
        filter_reqs: &mut Vec<IoRequest>,
    ) -> VortexResult<bool> {
        if self.request.blueprint.is_unnest() || filter_reqs.is_empty() || state.late_mat_recorded {
            return Ok(false);
        }
        let first_obj_id = filter_reqs[0].target.object;
        let profile = self
            .scheduler
            .latency_profile(first_obj_id)
            .unwrap_or_else(ObjectLatencyProfile::in_memory);
        match self.late_mat_gate.mode {
            crate::kernel::LateMaterializationMode::AlwaysLate => {
                state.late_mat_recorded = true;
                self.stats.late_mat_morsels += 1;
                return Ok(false);
            }
            crate::kernel::LateMaterializationMode::Adaptive
                if !self.late_mat_gate.can_consider_adaptive_fusion(profile) =>
            {
                state.late_mat_recorded = true;
                self.stats.late_mat_morsels += 1;
                return Ok(false);
            }
            _ => {}
        }
        let mut observed_ppms: SmallVec<[Option<u64>; 8]> = SmallVec::new();
        for &c_idx in order.get(step..).unwrap_or(&[]) {
            if state
                .satisfaction
                .get(c_idx)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                continue;
            }
            observed_ppms.push(self.ewma.selectivity_ppm(c_idx, 0));
        }
        let decode_cols = self
            .request
            .blueprint
            .masks
            .decode_cols(self.request.blueprint.is_aggregate());
        let row_sel_ppm = self.late_mat_gate.combined_selectivity_ppm(&observed_ppms);
        let remaining_conjuncts = order.get((step + 1)..).map_or(0, |s| s.len() as u64);
        let decode_col_count = decode_cols
            .indices()
            .map(<[_]>::len)
            .or_else(|| decode_cols.field_masks().map(<[_]>::len))
            .unwrap_or(1) as u64;
        let remaining_cols = remaining_conjuncts.saturating_add(decode_col_count).max(1);
        let remaining_bytes = state
            .lease
            .live_rows
            .len()
            .saturating_mul(8)
            .saturating_mul(remaining_cols);
        let step_sel_ppm = observed_ppms.first().copied().flatten().unwrap_or(500_000);
        if self.late_mat_gate.mode == crate::kernel::LateMaterializationMode::Adaptive
            && profile.rtt_ns < self.late_mat_gate.min_rtt_ns_for_fusion
            && remaining_conjuncts == 0
            && self
                .late_mat_gate
                .should_short_circuit_nvme(&profile, remaining_bytes, row_sel_ppm)
        {
            state.late_mat_recorded = true;
            self.stats.late_mat_morsels += 1;
            return Ok(false);
        }

        // Skip fusion when all projected/aggregated outputs can fold without payload leaf reads
        // (e.g. `COUNT(*)` with empty `decode_cols`).
        if decode_cols.is_empty() && dict_codes.is_none() && step + 1 >= order.len() {
            return Ok(false);
        }

        // Guard against opaque `Plan::Nested` tasks on projected columns (which execute their own
        // async I/O inside `NestedNode::execute`), while allowing `Plan::List` columns to fuse
        // their Wave-1 offsets + speculative elements when `LateMatCostGate` approves total bytes.
        let decode_masks = masks_for_plan(&state.lease.plan, decode_cols);
        if Self::contains_nested_plan_masked(&state.lease.plan, &decode_masks) {
            if !state.late_mat_recorded {
                state.late_mat_recorded = true;
                self.stats.late_mat_morsels += 1;
            }
            return Ok(false);
        }
        for &next_c in order.get((step + 1)..).unwrap_or(&[]) {
            if state
                .satisfaction
                .get(next_c)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                continue;
            }
            let next_masks = masks_for_plan(
                &state.lease.plan,
                &self.request.blueprint.conjuncts[next_c].filter_cols,
            );
            if Self::contains_nested_or_list_plan_masked(&state.lease.plan, &next_masks) {
                if !state.late_mat_recorded {
                    state.late_mat_recorded = true;
                    self.stats.late_mat_morsels += 1;
                }
                return Ok(false);
            }
        }

        // On high-RTT storage (`profile.rtt_ns >= min_rtt_ns_for_fusion`), even when the cost gate
        // defers the large payload column to Wave 2 (`DeferTwoRtt`), fusing the remaining small
        // filter conjunct columns (`extra_filter_dedup`) into Wave 1 avoids sequential 50 ms RTT
        // hops across multi-conjunct filters (`f0 -> f1 -> f2`) at negligible byte cost!
        let mut extra_filter_raw = Vec::new();
        let mut extra_payload_raw = Vec::new();
        if let Some((codes_plan, ancestor_validities)) = dict_codes {
            state.collect_reads(
                &self.request.blueprint,
                codes_plan,
                active_rows,
                &mut extra_filter_raw,
            )?;
            for val_plan in ancestor_validities {
                state.collect_reads(
                    &self.request.blueprint,
                    val_plan,
                    active_rows,
                    &mut extra_filter_raw,
                )?;
            }
        }
        for &next_c in order.get((step + 1)..).unwrap_or(&[]) {
            if state
                .satisfaction
                .get(next_c)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                continue;
            }
            state.collect_reads_masked(
                &self.request.blueprint,
                &state.lease.plan,
                active_rows,
                &self.request.blueprint.conjuncts[next_c].filter_cols,
                &mut extra_filter_raw,
            )?;
        }
        let headroom_bytes = self.scheduler.prefetch_headroom_bytes() as u64;
        let pipelined_morsels = self.estimate_pipelined_wave_morsels();

        if !decode_cols.is_empty() {
            state.collect_reads_masked(
                &self.request.blueprint,
                &state.lease.plan,
                active_rows,
                decode_cols,
                &mut extra_payload_raw,
            )?;
            let mut list_cands = Vec::new();
            state.collect_speculative_list_candidates(
                &self.request.blueprint,
                &state.lease.plan,
                active_rows,
                decode_cols,
                &mut list_cands,
            )?;
            // Pre-gate each `Plan::List` candidate using proportional element-span selectivity
            // (`expected_live_rows = active_rows * row_sel_ppm / 1e6`) so large multi-segment
            // element columns neither over-fuse nor block sibling scalar/offset reads from fusing.
            let mut used_list_headroom = 0_u64;
            for cand in list_cands {
                let elem_bytes: u64 = cand
                    .reqs
                    .iter()
                    .filter(|r| !bufs.satisfies_request(r))
                    .map(|r| r.target.read.len() as u64)
                    .fold(0_u64, u64::saturating_add);
                if elem_bytes == 0 {
                    continue;
                }
                let cand_obj = cand.reqs[0].target.object;
                let cand_profile = self
                    .scheduler
                    .latency_profile(cand_obj)
                    .unwrap_or_else(ObjectLatencyProfile::in_memory);
                let expected_live = ((u128::from(cand.live_rows_len)
                    .saturating_mul(u128::from(row_sel_ppm)))
                    / 1_000_000) as u64;
                let expected_live = expected_live.max(1).min(cand.list_row_count.max(1));
                let rem_headroom = headroom_bytes.saturating_sub(used_list_headroom);
                if self
                    .late_mat_gate
                    .evaluate_list_elements_prefetch(
                        cand_profile,
                        elem_bytes,
                        expected_live,
                        cand.list_row_count,
                        cand.single_segment_elements,
                        rem_headroom,
                        pipelined_morsels,
                    )
                    .should_fuse()
                {
                    used_list_headroom = used_list_headroom.saturating_add(elem_bytes);
                    extra_payload_raw.extend(cand.reqs);
                }
            }
        }

        let dedup_into = |cands: Vec<IoRequest>,
                          base: &mut Vec<IoRequest>,
                          other: &mut Vec<IoRequest>,
                          dest: &mut Vec<IoRequest>| {
            for cand in cands {
                if bufs.satisfies_request(&cand) {
                    continue;
                }
                let cand_placement = cand.placement();
                if let Some(existing) = base
                    .iter_mut()
                    .chain(other.iter_mut())
                    .chain(dest.iter_mut())
                    .find(|r| r.target == cand.target && r.placement() == cand_placement)
                {
                    if cand.alignment() > existing.alignment() {
                        *existing = existing.with_alignment(cand.alignment());
                    }
                    if cand.scope_retain() && !existing.scope_retain() {
                        *existing = existing.with_scope_retain(true);
                    }
                    continue;
                }
                dest.push(cand);
            }
        };

        let mut extra_filter_dedup: Vec<IoRequest> = Vec::new();
        let mut empty_other: Vec<IoRequest> = Vec::new();
        dedup_into(
            extra_filter_raw,
            filter_reqs,
            &mut empty_other,
            &mut extra_filter_dedup,
        );
        let mut extra_payload_dedup: Vec<IoRequest> = Vec::new();
        dedup_into(
            extra_payload_raw,
            filter_reqs,
            &mut extra_filter_dedup,
            &mut extra_payload_dedup,
        );

        if extra_filter_dedup.is_empty() && extra_payload_dedup.is_empty() {
            return Ok(false);
        }

        let filter_extra_bytes: u64 = extra_filter_dedup
            .iter()
            .map(|r| r.target.read.len() as u64)
            .fold(0_u64, u64::saturating_add);
        let payload_only_bytes: u64 = extra_payload_dedup
            .iter()
            .map(|r| r.target.read.len() as u64)
            .fold(0_u64, u64::saturating_add);
        let total_extra_bytes = filter_extra_bytes.saturating_add(payload_only_bytes);
        let obj_id = extra_payload_dedup
            .first()
            .or_else(|| extra_filter_dedup.first())
            .map_or(filter_reqs[0].target.object, |r| r.target.object);
        let profile = self
            .scheduler
            .latency_profile(obj_id)
            .unwrap_or_else(ObjectLatencyProfile::in_memory);

        let eval_bytes = if payload_only_bytes > 0 {
            total_extra_bytes
        } else {
            filter_extra_bytes
        };
        let decision = self.late_mat_gate.evaluate_pipelined(
            profile,
            eval_bytes,
            active_rows.len(),
            row_sel_ppm,
            headroom_bytes,
            pipelined_morsels,
        );

        if decision.should_fuse() {
            if !extra_filter_dedup.is_empty() {
                state.wave1_fused_filters = true;
            }
            filter_reqs.extend(extra_filter_dedup);
            filter_reqs.extend(extra_payload_dedup);
            state.late_mat_recorded = true;
            state.wave1_fused_payload = true;
            self.stats.fused_single_rtt_morsels += 1;
            Ok(true)
        } else {
            // Payload stays in Wave 2 (`2-RTT` late materialization), but if `extra_filter_dedup`
            // alone passes the 1-RTT cost gate on high-RTT storage (e.g. `32 KiB` of sibling filter
            // conjuncts on 50 ms S3), coalesce all filter conjuncts into Wave 1 so multi-conjunct
            // 2-RTT late materialization takes strictly 2 RTTs (`filter wave` -> `payload wave`)
            // instead of `K + 1` sequential RTTs!
            if !extra_filter_dedup.is_empty()
                && self.late_mat_gate.mode == crate::kernel::LateMaterializationMode::Adaptive
                && (self
                    .late_mat_gate
                    .evaluate_pipelined(
                        profile,
                        filter_extra_bytes,
                        active_rows.len(),
                        row_sel_ppm,
                        headroom_bytes,
                        pipelined_morsels,
                    )
                    .should_fuse()
                    || self.late_mat_gate.should_fuse_filter_reads(
                        step_sel_ppm,
                        true,
                        filter_extra_bytes,
                        usize::try_from(pipelined_morsels).unwrap_or(usize::MAX),
                        headroom_bytes,
                    ))
            {
                filter_reqs.extend(extra_filter_dedup);
                state.wave1_fused_filters = true;
            }
            if step == 0 {
                state.late_mat_recorded = true;
                self.stats.late_mat_morsels += 1;
            }
            Ok(false)
        }
    }
}
