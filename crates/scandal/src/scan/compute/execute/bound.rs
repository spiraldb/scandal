use super::super::{
    ComputeSnapshot, LiveInputs, MorselExecution, PlanPath, cache_remaining_filter_cols,
    decode_plan_at_plan_path, eval_conjunct_mask, subset_positional_mask,
};
use crate::plan::{DecodeContext, FieldMask, FieldOrdinal, Plan, ReadBuffers, RowSet};
use crate::scan::planner::Selection;
use crate::scan::planner::evaluation::{
    BoundFilterField, BoundFilterInputs, EvaluationScope, FilterRoot, ReadExtent,
};
use crate::scan::planner::fields::FieldDemand;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, StructArray};
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_mask::Mask;

impl BoundFilterInputs {
    pub(super) fn evaluate(
        self,
        execution: &mut MorselExecution,
        snapshot: &ComputeSnapshot,
        c_idx: usize,
        active_rows: &mut RowSet,
        buffers: &ReadBuffers,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        let count = self.eval_rows.len();
        let is_disjunctive = !self.is_partial()
            && snapshot.bindings.program.conjuncts[c_idx]
                .disjunctive
                .is_some();
        snapshot.run_filter(
            c_idx,
            active_rows,
            count,
            count == execution.incoming_rows,
            |active_rows| {
                if is_disjunctive {
                    self.evaluate_disjunctive(
                        execution,
                        snapshot,
                        c_idx,
                        active_rows,
                        buffers,
                        exec_ctx,
                    )
                } else {
                    match self.scope {
                        EvaluationScope::FullSpan(len) => self.evaluate_full_span(
                            execution,
                            snapshot,
                            c_idx,
                            active_rows,
                            buffers,
                            exec_ctx,
                            len,
                        ),
                        _ => self.evaluate_selected(
                            execution,
                            snapshot,
                            c_idx,
                            active_rows,
                            buffers,
                            exec_ctx,
                        ),
                    }
                }
            },
        )
    }
    #[expect(clippy::too_many_arguments)]
    fn evaluate_full_span(
        self,
        execution: &mut MorselExecution,
        snapshot: &ComputeSnapshot,
        c_idx: usize,
        active_rows: &mut RowSet,
        buffers: &ReadBuffers,
        exec_ctx: &mut ExecutionCtx,
        morsel_rows: u64,
    ) -> VortexResult<bool> {
        let program = snapshot.bindings.program.as_ref();
        let decode_cols = &FieldDemand::payload(program, &execution.morsel);
        let is_struct_root = matches!(self.root, FilterRoot::Struct(_));
        let filter_fields = self.fields;
        let conjunct = &program.conjuncts[c_idx];
        let static_values = snapshot
            .generation(c_idx)
            .is_none()
            .then_some(&snapshot.bindings.dictionaries.values);

        let morsel_len = usize::try_from(morsel_rows).unwrap_or(0);
        let full_rows = RowSet::from_range(0..morsel_rows);
        let mut eval_cols: Vec<(FieldOrdinal, ArrayRef)> = Vec::with_capacity(filter_fields.len());

        for BoundFilterField {
            id,
            plan: child,
            masks: child_masks,
            ..
        } in filter_fields
        {
            let slot = program.slot_for_field_ordinal(id);
            if let Some(full_arr) = execution.decode_cache.col_cache.get_full(slot, morsel_rows) {
                eval_cols.push((id, full_arr));
                continue;
            }
            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
            let full_arr = decode_plan_at_plan_path(
                execution,
                snapshot,
                &child,
                &full_rows,
                buffers,
                &child_masks,
                &PlanPath::root_field(id.0),
                None,
                false,
                exec_ctx,
            )?;
            if is_full_child {
                let live = LiveInputs::new(
                    program,
                    decode_cols,
                    snapshot.residuals(&execution.satisfaction_by_slot),
                    Some(c_idx),
                    &execution.morsel.plan,
                );
                if live.field(id) {
                    execution.decode_cache.col_cache.insert_full(
                        slot,
                        morsel_rows,
                        full_arr.clone(),
                    );
                }
            }
            eval_cols.push((id, full_arr));
        }

        let full_eval_mask = eval_conjunct_mask(
            conjunct,
            static_values,
            &eval_cols,
            morsel_len,
            execution.morsel.plan.dtype(),
            None,
            is_struct_root,
            exec_ctx,
        )?;
        snapshot.observe_exact(
            execution,
            c_idx,
            morsel_rows,
            full_eval_mask.true_count() as u64,
        );
        if matches!(full_eval_mask, Mask::AllTrue(_) | Mask::AllFalse(_)) {
            return Ok(matches!(full_eval_mask, Mask::AllTrue(_)));
        }
        let active_mask = active_rows
            .slice_to_mask(0..morsel_rows)
            .unwrap_or_else(|| Mask::new_false(morsel_len));

        let combined = &full_eval_mask.to_bit_buffer() & &active_mask.to_bit_buffer();
        let surv = combined.true_count();
        let active_len = usize::try_from(active_rows.len()).unwrap_or(1).max(1);
        if surv == 0 {
            return Ok(false);
        }
        if surv < active_len {
            let prev_rows = active_rows.clone();
            *active_rows = RowSet::from_mask(0, Mask::from_buffer(combined))?;
            if !execution.decode_cache.col_cache.is_empty() {
                let live = LiveInputs::new(
                    program,
                    decode_cols,
                    snapshot.residuals(&execution.satisfaction_by_slot),
                    Some(c_idx),
                    &execution.morsel.plan,
                );
                if execution
                    .decode_cache
                    .col_cache
                    .has_live_narrowed(|slot| live.slot(slot))
                {
                    let rel_mask = subset_positional_mask(&prev_rows, active_rows);
                    execution.decode_cache.col_cache.narrow_rows_live(
                        &prev_rows,
                        active_rows,
                        &rel_mask,
                        |slot| live.slot(slot),
                    );
                } else {
                    execution
                        .decode_cache
                        .col_cache
                        .retain_live(|slot| live.slot(slot));
                }
            }
        }
        Ok(true)
    }

    fn evaluate_selected(
        self,
        execution: &mut MorselExecution,
        snapshot: &ComputeSnapshot,
        c_idx: usize,
        active_rows: &mut RowSet,
        buffers: &ReadBuffers,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        let is_partial = self.is_partial();
        let root_validity_plan = self.root.validity();
        let eval_rows = &self.eval_rows;
        let program = snapshot.bindings.program.as_ref();
        let decode_cols = &FieldDemand::payload(program, &execution.morsel);
        let is_struct_root = matches!(self.root, FilterRoot::Struct(_));
        let filter_fields = self.fields;
        let conjunct = &program.conjuncts[c_idx];
        let static_values = snapshot
            .generation(c_idx)
            .is_none()
            .then_some(&snapshot.bindings.dictionaries.values);

        let eval_pos_mask = if is_partial {
            Some(subset_positional_mask(active_rows, eval_rows))
        } else {
            None
        };

        if !is_partial
            && is_struct_root
            && root_validity_plan.is_none()
            && filter_fields.len() == 1
            && let BoundFilterField {
                id,
                plan: child,
                masks: child_masks,
                ..
            } = &filter_fields[0]
            && let Plan::Leaf(leaf) = child.as_ref()
            && child_masks.iter().any(FieldMask::matches_all)
        {
            let live = LiveInputs::new(
                program,
                decode_cols,
                snapshot.residuals(&execution.satisfaction_by_slot),
                Some(c_idx),
                &execution.morsel.plan,
            );
            let slot = program.slot_for_field_ordinal(*id);
            if !live.field(*id) && !execution.decode_cache.col_cache.has(slot, active_rows) {
                let mut decode_cx = DecodeContext::new(
                    &snapshot.bindings.dictionaries.values,
                    &mut execution.decode_cache.col_cache,
                );
                let pred_expr = conjunct
                    .single_col_expr
                    .as_ref()
                    .filter(|(col_id, _)| *col_id == *id)
                    .map_or(&conjunct.eval, |(_, e)| e);
                if let Some(res) = leaf.eval_filter(active_rows, pred_expr, buffers, &mut decode_cx)
                {
                    let survived = res?;
                    snapshot.observe_exact(execution, c_idx, active_rows.len(), survived.len());
                    if survived.is_empty() {
                        *active_rows = survived;
                        return Ok(false);
                    }
                    if survived.len() < active_rows.len() {
                        let prev_rows = std::mem::replace(active_rows, survived);
                        if execution
                            .decode_cache
                            .col_cache
                            .has_live_narrowed(|s| live.slot(s))
                        {
                            let rel_mask = subset_positional_mask(&prev_rows, active_rows);
                            execution.decode_cache.col_cache.narrow_rows_live(
                                &prev_rows,
                                active_rows,
                                &rel_mask,
                                |s| live.slot(s),
                            );
                        } else {
                            execution
                                .decode_cache
                                .col_cache
                                .retain_live(|s| live.slot(s));
                        }
                    }
                    return Ok(true);
                }
            }
        }

        let mut eval_cols: Vec<(FieldOrdinal, ArrayRef)> = Vec::with_capacity(filter_fields.len());
        let mut full_decoded_cols: Vec<(FieldOrdinal, ArrayRef)> = Vec::new();

        for BoundFilterField {
            id,
            plan: child,
            masks: child_masks,
            read_extent,
        } in filter_fields
        {
            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
            let slot = program.slot_for_field_ordinal(id);
            let field_plan_path = PlanPath::root_field(id.0);
            if let Some(full_arr) = execution
                .decode_cache
                .col_cache
                .get_or_materialize(slot, active_rows)?
            {
                let sub_arr = match &eval_pos_mask {
                    Some(pm) => full_arr.filter(pm.clone())?,
                    None => full_arr.clone(),
                };
                full_decoded_cols.push((id, full_arr));
                eval_cols.push((id, sub_arr));
            } else if read_extent == ReadExtent::Live {
                let full_arr = decode_plan_at_plan_path(
                    execution,
                    snapshot,
                    &child,
                    active_rows,
                    buffers,
                    &child_masks,
                    &field_plan_path,
                    None,
                    false,
                    exec_ctx,
                )?;
                let sub_arr = match &eval_pos_mask {
                    Some(pm) => full_arr.filter(pm.clone())?,
                    None => full_arr.clone(),
                };
                if is_full_child {
                    full_decoded_cols.push((id, full_arr));
                }
                eval_cols.push((id, sub_arr));
            } else {
                let sub_arr = if let Some(cached_sub) = execution
                    .decode_cache
                    .col_cache
                    .get_or_materialize(slot, eval_rows)?
                {
                    cached_sub
                } else {
                    decode_plan_at_plan_path(
                        execution,
                        snapshot,
                        &child,
                        eval_rows,
                        buffers,
                        &child_masks,
                        &field_plan_path,
                        None,
                        false,
                        exec_ctx,
                    )?
                };
                eval_cols.push((id, sub_arr));
            }
        }

        let root_validity = match root_validity_plan {
            Some(vp) => {
                let val_arr = decode_plan_at_plan_path(
                    execution,
                    snapshot,
                    vp,
                    eval_rows,
                    buffers,
                    &[FieldMask::All],
                    &PlanPath::root_validity(),
                    None,
                    false,
                    exec_ctx,
                )?;
                let bool_arr = val_arr.execute::<BoolArray>(exec_ctx)?;
                Some(Validity::from(bool_arr.to_bit_buffer()))
            }
            None => None,
        };

        let eval_len = usize::try_from(eval_rows.len()).unwrap_or(0);
        let eval_mask = eval_conjunct_mask(
            conjunct,
            static_values,
            &eval_cols,
            eval_len,
            execution.morsel.plan.dtype(),
            root_validity,
            is_struct_root,
            exec_ctx,
        )?;
        let surv_eval_count = eval_mask.true_count();
        snapshot.observe_exact(execution, c_idx, eval_rows.len(), surv_eval_count as u64);

        if surv_eval_count > 0
            && !program.cse_exprs.is_empty()
            && let DType::Struct(fields_dtype, _) = execution.morsel.plan.dtype()
        {
            let mut names = Vec::with_capacity(eval_cols.len());
            let mut arrays = Vec::with_capacity(eval_cols.len());
            for (id, arr) in &eval_cols {
                if let Some(name) = fields_dtype.field_name(id.0) {
                    names.push(name.clone());
                    arrays.push(arr.clone());
                }
            }
            if let Ok(sub_struct) =
                StructArray::try_new(names.into(), arrays, eval_len, Validity::NonNullable)
            {
                let sub_arr = sub_struct.into_array();
                for (cse_idx, cse_expr) in program.cse_exprs.iter().enumerate() {
                    if execution
                        .decode_cache
                        .col_cache
                        .get_expr(cse_idx, eval_rows)
                        .is_none()
                        && let Ok(applied) =
                            crate::compile::apply_bound_rebound(sub_arr.clone(), cse_expr)
                        && let Ok(executed) = applied.execute::<vortex_array::Canonical>(exec_ctx)
                    {
                        execution.decode_cache.col_cache.insert_expr(
                            cse_idx,
                            eval_rows.clone(),
                            executed.into_array(),
                        );
                    }
                }
            }
        }

        if !is_partial {
            if surv_eval_count == 0 {
                return Ok(false);
            }
            if surv_eval_count < eval_len {
                let prev_rows = active_rows.clone();
                *active_rows = prev_rows.intersect_by_rank(&eval_mask);
                if !execution.decode_cache.col_cache.is_empty() {
                    let live = LiveInputs::new(
                        program,
                        decode_cols,
                        snapshot.residuals(&execution.satisfaction_by_slot),
                        Some(c_idx),
                        &execution.morsel.plan,
                    );
                    execution.decode_cache.col_cache.narrow_rows_live(
                        &prev_rows,
                        active_rows,
                        &eval_mask,
                        |slot| live.slot(slot),
                    );
                }
                cache_remaining_filter_cols(
                    execution,
                    snapshot,
                    program,
                    decode_cols,
                    c_idx,
                    &prev_rows,
                    active_rows,
                    full_decoded_cols,
                    Some(&eval_mask),
                );
            } else {
                cache_remaining_filter_cols(
                    execution,
                    snapshot,
                    program,
                    decode_cols,
                    c_idx,
                    active_rows,
                    active_rows,
                    full_decoded_cols,
                    None,
                );
            }
            Ok(true)
        } else if surv_eval_count < eval_len {
            let surv_eval_rows = eval_rows.intersect_by_rank(&eval_mask);
            let new_active = Selection::survivors(active_rows, eval_rows, &surv_eval_rows);
            if new_active.is_empty() {
                return Ok(false);
            }
            let keep_mask = subset_positional_mask(active_rows, &new_active);
            if !execution.decode_cache.col_cache.is_empty() {
                let live = LiveInputs::new(
                    program,
                    decode_cols,
                    snapshot.residuals(&execution.satisfaction_by_slot),
                    Some(c_idx),
                    &execution.morsel.plan,
                );
                execution.decode_cache.col_cache.narrow_rows_live(
                    active_rows,
                    &new_active,
                    &keep_mask,
                    |slot| live.slot(slot),
                );
            }
            if !full_decoded_cols.is_empty() {
                cache_remaining_filter_cols(
                    execution,
                    snapshot,
                    program,
                    decode_cols,
                    c_idx,
                    active_rows,
                    &new_active,
                    full_decoded_cols,
                    Some(&keep_mask),
                );
            }
            *active_rows = new_active;
            Ok(true)
        } else {
            cache_remaining_filter_cols(
                execution,
                snapshot,
                program,
                decode_cols,
                c_idx,
                active_rows,
                active_rows,
                full_decoded_cols,
                None,
            );
            Ok(true)
        }
    }

    fn evaluate_disjunctive(
        self,
        execution: &mut MorselExecution,
        snapshot: &ComputeSnapshot,
        c_idx: usize,
        active_rows: &mut RowSet,
        buffers: &ReadBuffers,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        let program = snapshot.bindings.program.as_ref();
        let decode_cols = &FieldDemand::payload(program, &execution.morsel);
        let is_struct_root = matches!(self.root, FilterRoot::Struct(_));
        let root_validity_plan = self.root.validity();
        let conjunct = &program.conjuncts[c_idx];
        let Some(disjunctive) = &conjunct.disjunctive else {
            return self.evaluate_selected(
                execution,
                snapshot,
                c_idx,
                active_rows,
                buffers,
                exec_ctx,
            );
        };

        let root_validity_full = match root_validity_plan {
            Some(vp) => {
                let val_arr = decode_plan_at_plan_path(
                    execution,
                    snapshot,
                    vp,
                    active_rows,
                    buffers,
                    &[FieldMask::All],
                    &PlanPath::root_validity(),
                    None,
                    false,
                    exec_ctx,
                )?;
                let bool_arr = val_arr.execute::<BoolArray>(exec_ctx)?;
                Some((
                    active_rows.clone(),
                    Validity::from(bool_arr.to_bit_buffer()),
                ))
            }
            None => None,
        };

        let mut remaining = active_rows.clone();
        let mut survived = RowSet::empty();

        for branch in &disjunctive.branches {
            if remaining.is_empty() {
                break;
            }
            let mut eval_cols: Vec<(FieldOrdinal, ArrayRef)> = Vec::new();
            for BoundFilterField {
                id,
                plan: child,
                masks: child_masks,
                ..
            } in &self.fields
            {
                let in_branch = branch.filter_cols.is_all()
                    || branch
                        .filter_cols
                        .indices()
                        .is_none_or(|ids| ids.contains(id));
                if !in_branch {
                    continue;
                }
                let slot = program.slot_for_field_ordinal(*id);
                let field_plan_path = PlanPath::root_field(id.0);
                let arr = if let Some(cached) = execution
                    .decode_cache
                    .col_cache
                    .get_or_materialize(slot, &remaining)?
                {
                    cached
                } else {
                    decode_plan_at_plan_path(
                        execution,
                        snapshot,
                        child,
                        &remaining,
                        buffers,
                        child_masks,
                        &field_plan_path,
                        None,
                        false,
                        exec_ctx,
                    )?
                };
                eval_cols.push((*id, arr));
            }

            let branch_validity = root_validity_full.as_ref().and_then(|(base_rows, val)| {
                if base_rows == &remaining {
                    Some(val.clone())
                } else {
                    let mask = subset_positional_mask(base_rows, &remaining);
                    val.filter(&mask).ok()
                }
            });

            let eval_len = usize::try_from(remaining.len()).unwrap_or(0);
            let branch_mask = super::super::eval_branch_mask(
                &branch.eval,
                branch.sub_struct_expr.as_ref(),
                &eval_cols,
                eval_len,
                execution.morsel.plan.dtype(),
                branch_validity,
                is_struct_root,
                exec_ctx,
            )?;

            let matched = remaining.intersect_by_rank(&branch_mask);
            survived = survived.union(&matched);
            remaining = remaining.difference(&matched);
        }

        snapshot.observe_exact(execution, c_idx, active_rows.len(), survived.len());

        if survived.is_empty() {
            return Ok(false);
        }
        if survived.len() < active_rows.len() && !execution.decode_cache.col_cache.is_empty() {
            let live = LiveInputs::new(
                program,
                decode_cols,
                snapshot.residuals(&execution.satisfaction_by_slot),
                Some(c_idx),
                &execution.morsel.plan,
            );
            let keep_mask = subset_positional_mask(active_rows, &survived);
            execution.decode_cache.col_cache.narrow_rows_live(
                active_rows,
                &survived,
                &keep_mask,
                |slot| live.slot(slot),
            );
        }
        *active_rows = survived;
        Ok(true)
    }
}
