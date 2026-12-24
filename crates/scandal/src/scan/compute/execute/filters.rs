use super::super::project::decode_morsel;
use super::super::{
    CachedDictFilter, ComputeOutcome, ComputeSnapshot, DictValuesKey, MorselExecution, PlanPath,
    ReadGoal, ResultCacheCandidate, apply_dict_codes_filter, decode_column_plan,
    eval_dict_values_mask, masks_for_plan, resolve_ready_lists_at_plan_path,
};
use super::MorselComputeContext;
use crate::compile::ScanProgram;
use crate::morsel::Shared;
use crate::plan::{FieldMask, FieldOrdinal, Plan, ReadBuffers, RowSet};
use crate::scan::planner::Selection;
use crate::scan::planner::evaluation::DictionaryInput;
use crate::scan::planner::evaluation::{
    BoundFilterField, BoundFilterInputs, DictionaryValues, EvaluationScope, ExactFilterPlan,
    FilterCursor, ReadExtent,
};
use std::sync::Arc;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::Mask;
impl MorselComputeContext {
    pub(super) fn filter_step(
        self,
        cursor: FilterCursor,
        binding: BoundFilterInputs,
        kv_store_meta: Option<ResultCacheCandidate>,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;
        let c_idx = cursor.current();
        if !binding.is_partial()
            && let Some((_, dyn_snap)) = snapshot.dynamic_conjunct_snapshot(c_idx)
            && dyn_snap.is_const_false
        {
            return Ok(ComputeOutcome::Pruned {
                delivery_row_range: execution.morsel.delivery_row_range(),
                kv_empty_filter: None,
                result_cache: None,
            });
        }
        let mut rows = std::mem::take(&mut execution.morsel.live_rows);
        let survived = binding.evaluate(
            &mut execution,
            &snapshot,
            c_idx,
            &mut rows,
            &buffers,
            exec_ctx,
        )?;
        Self {
            snapshot,
            execution,
            buffers,
        }
        .finish_filter(cursor, survived.then_some(rows), kv_store_meta, exec_ctx)
    }
    pub(super) fn dict_values(
        self,
        cursor: FilterCursor,
        dictionary: DictionaryInput,
        gen_before: u64,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            mut buffers,
        } = self;

        let program = Arc::clone(&snapshot.bindings.program);
        let c_idx = cursor.current();
        let values_key = DictValuesKey::from_values_plan(&dictionary.values_plan);
        let cached_hit = snapshot.bindings.dictionaries.get(
            &(dictionary.share_id, values_key.clone(), c_idx),
            gen_before,
        );
        let cached = if let Some(hit) = cached_hit {
            hit
        } else {
            let conjunct = &program.conjuncts[c_idx];
            let val_rows = dictionary.values_plan.dictionary_value_rows()?;
            let values_arr = if dictionary.shared_values {
                snapshot.bindings.dictionaries.values.get_or_decode_values(
                    dictionary.share_id,
                    &dictionary.values_plan,
                    || {
                        decode_column_plan(
                            &mut execution,
                            &snapshot,
                            &dictionary.values_plan,
                            &val_rows,
                            &buffers,
                            exec_ctx,
                        )
                        .map(Shared::wrap)
                    },
                )?
            } else {
                decode_column_plan(
                    &mut execution,
                    &snapshot,
                    &dictionary.values_plan,
                    &val_rows,
                    &buffers,
                    exec_ctx,
                )?
            };
            let val_len = values_arr.len();
            let val_mask = if val_len == 0 {
                Mask::new_false(0)
            } else {
                eval_dict_values_mask(conjunct, &dictionary.target_path, &values_arr, exec_ctx)?
            };
            let cached = CachedDictFilter {
                values_arr,
                val_mask,
                dyn_gen: gen_before,
            };
            // Cache dictionary value evaluations only when the format declares the dictionary
            // values may be shared across multiple morsels (`Plan::Dict::shared_values`).
            // Single-morsel unretained dictionaries hold a scheduler reservation and must be
            // dropped when the morsel finishes.
            if dictionary.shared_values {
                snapshot
                    .bindings
                    .dictionaries
                    .insert((dictionary.share_id, values_key, c_idx), cached.clone());
            }
            cached
        };
        if matches!(cached.val_mask, Mask::Values(_))
            && execution.wave1_fused_filters
            && execution.kv_probed_conjuncts.is_empty()
            && execution.pending_result_cache.is_none()
        {
            let scope = snapshot
                .residuals(&execution.satisfaction_by_slot)
                .outstanding(c_idx, &execution.morsel.live_rows);
            let mut reads = Vec::new();
            let mut scan_reads = super::super::InputReads::new(&buffers, &mut reads);
            let codes_ready = execution
                .collect_dictionary_codes(
                    &program,
                    &dictionary.codes_plan,
                    &dictionary.ancestor_validities,
                    &scope,
                    &mut scan_reads,
                )
                .is_ok()
                && !scan_reads.revisit
                && !scan_reads.lists
                && reads.iter().all(|r| buffers.satisfies_request(r));
            if codes_ready {
                for r in &reads {
                    let _ = buffers.ensure_subrange_entry(r);
                }
                return Self {
                    snapshot,
                    execution,
                    buffers,
                }
                .dict_codes(cursor, dictionary, cached, None, exec_ctx);
            }
        }
        Ok(ComputeOutcome::DictValues {
            execution,
            cursor,
            dictionary,
            cached,
            buffers,
        })
    }
    pub(super) fn dict_codes(
        self,
        cursor: FilterCursor,
        dictionary: DictionaryInput,
        cached: CachedDictFilter,
        kv_store_meta: Option<ResultCacheCandidate>,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;

        let c_idx = cursor.current();
        let mut active_rows = std::mem::take(&mut execution.morsel.live_rows);
        let survived = apply_dict_codes_filter(
            &mut execution,
            &snapshot,
            c_idx,
            &mut active_rows,
            &dictionary,
            cached,
            &buffers,
            exec_ctx,
        )?;

        Self {
            snapshot,
            execution,
            buffers,
        }
        .finish_filter(
            cursor,
            survived.then_some(active_rows),
            kv_store_meta,
            exec_ctx,
        )
    }
    pub(super) fn resolve_filter_lists(
        self,
        cursor: FilterCursor,
        binding: BoundFilterInputs,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;
        let active_rows = std::mem::take(&mut execution.morsel.live_rows);
        let eval_rows = &binding.eval_rows;
        let is_partial = binding.is_partial();
        let program = &snapshot.bindings.program;
        let mut resolved = false;
        let full_span = match binding.scope {
            EvaluationScope::FullSpan(len) => Some(RowSet::from_range(0..len)),
            _ => None,
        };
        if binding.lists {
            for BoundFilterField {
                id,
                plan: child,
                masks: child_masks,
                read_extent,
            } in &binding.fields
            {
                let target_rows = full_span.as_ref().unwrap_or(match read_extent {
                    ReadExtent::Live => &active_rows,
                    ReadExtent::Evaluated => eval_rows,
                });
                let slot = program.slot_for_field_ordinal(*id);
                if !execution.decode_cache.col_cache.has(slot, target_rows)
                    && (!is_partial || !execution.decode_cache.col_cache.has(slot, &active_rows))
                {
                    resolved |= resolve_ready_lists_at_plan_path(
                        &mut execution,
                        &snapshot,
                        child,
                        target_rows,
                        child_masks,
                        &PlanPath::root_field(id.0),
                        false,
                        &buffers,
                        exec_ctx,
                    )?;
                }
            }
            if let Some(vp) = binding.root.validity() {
                resolved |= resolve_ready_lists_at_plan_path(
                    &mut execution,
                    &snapshot,
                    vp,
                    eval_rows,
                    &[FieldMask::All],
                    &PlanPath::root_validity(),
                    false,
                    &buffers,
                    exec_ctx,
                )?;
            }
            if !resolved {
                vortex_bail!("Filter has an unresolved list without pending inputs");
            }
        }

        execution.morsel.live_rows = active_rows;
        Ok(ComputeOutcome::FilterStep {
            execution,
            cursor,
            buffers,
            kv_filter_bitmap: None,
        })
    }

    /// All exact evaluators publish their selection before this transition.
    /// A pending bitmap write must observe precisely this predicate's survivors.
    fn finish_filter(
        self,
        mut cursor: FilterCursor,
        survivors: Option<RowSet>,
        kv_store_meta: Option<ResultCacheCandidate>,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            mut buffers,
        } = self;
        let mut survivors = survivors;
        if let Some(rows) = &mut survivors {
            snapshot.resolve(&mut execution, cursor.current(), rows);
            cursor.advance();
            if kv_store_meta.is_none()
                && !run_sync_filter_loop(
                    &mut execution,
                    &snapshot,
                    &mut cursor,
                    rows,
                    &mut buffers,
                    exec_ctx,
                )?
            {
                survivors = None;
            }
        }
        let Some(rows) = survivors else {
            return Ok(ComputeOutcome::Pruned {
                delivery_row_range: execution.morsel.delivery_row_range(),
                kv_empty_filter: kv_store_meta,
                result_cache: execution.pending_result_cache.take(),
            });
        };
        execution.morsel.live_rows = rows;
        if cursor.remaining().is_empty()
            && kv_store_meta.is_none()
            && let Some(outcome) = try_chain_morsel_decode(
                &mut execution,
                &snapshot,
                &snapshot.bindings.program,
                &mut buffers,
                exec_ctx,
            )?
        {
            return Ok(outcome);
        }
        Ok(ComputeOutcome::FilterStep {
            execution,
            cursor,
            buffers,
            kv_filter_bitmap: kv_store_meta,
        })
    }
}
fn run_sync_filter_loop(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    cursor: &mut FilterCursor,
    active_rows: &mut RowSet,
    buffers: &mut ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let program = &snapshot.bindings.program;
    let plan_arc = Arc::clone(&execution.morsel.plan);
    let Plan::Struct { fields, .. } = plan_arc.as_ref() else {
        return Ok(true);
    };
    if cursor.remaining().is_empty()
        || (!execution.wave1_fused_filters && execution.decode_cache.col_cache.is_empty())
        || !execution.kv_probed_conjuncts.is_empty()
        || execution.pending_result_cache.is_some()
    {
        return Ok(true);
    }
    // Only the worker schedules root validity for each conjunct's rows and
    // includes it among the ancestors when applying cached dictionary masks.
    if fields.validity()?.is_some() {
        return Ok(true);
    }

    while let Some(&next_c) = cursor.remaining().first() {
        let next_eval_rows = snapshot
            .residuals(&execution.satisfaction_by_slot)
            .outstanding(next_c, active_rows);
        if next_eval_rows.is_empty() {
            Selection::new(active_rows, &mut execution.satisfaction_by_slot).promote(next_c);
            cursor.advance();
            continue;
        }
        if snapshot
            .conjunct_dyn_gens
            .as_ref()
            .and_then(|g| g.get(next_c))
            .and_then(Option::as_ref)
            .is_some()
        {
            break;
        }
        // This turn may only consume inputs already in hand. Missing
        // dependencies and staged work resume through the normal worker.
        let Ok(binding) = ExactFilterPlan::bind(
            snapshot,
            execution,
            buffers,
            next_c,
            active_rows,
            next_eval_rows.into_owned(),
        ) else {
            break;
        };
        let (fields, reqs) = match binding {
            ExactFilterPlan::Fields(fields, reads) if !fields.lists && !fields.revisit => {
                (fields, reads)
            }
            ExactFilterPlan::Dictionary(dict, DictionaryValues::Cached(cached))
                if matches!(cached.val_mask, Mask::Values(_))
                    && dict.ancestor_validities.is_empty() =>
            {
                let mut reads = Vec::new();
                let mut scan_reads = super::super::InputReads::new(buffers, &mut reads);
                let codes_ready = execution
                    .collect_dictionary_codes(
                        program,
                        &dict.codes_plan,
                        &dict.ancestor_validities,
                        active_rows,
                        &mut scan_reads,
                    )
                    .is_ok()
                    && !scan_reads.revisit
                    && !scan_reads.lists
                    && reads.iter().all(|r| buffers.satisfies_request(r));
                if !codes_ready {
                    break;
                }
                for r in &reads {
                    let _ = buffers.ensure_subrange_entry(r);
                }
                let survived = apply_dict_codes_filter(
                    execution,
                    snapshot,
                    next_c,
                    active_rows,
                    &dict,
                    cached,
                    buffers,
                    exec_ctx,
                )?;
                cursor.advance();
                if !survived {
                    return Ok(false);
                }
                snapshot.resolve(execution, next_c, active_rows);
                continue;
            }
            _ => break,
        };
        if reqs.iter().any(|r| !buffers.satisfies_request(r)) {
            break;
        }

        for r in &reqs {
            let _ = buffers.ensure_subrange_entry(r);
        }
        let survived =
            fields.evaluate(execution, snapshot, next_c, active_rows, buffers, exec_ctx)?;
        cursor.advance();
        if !survived {
            return Ok(false);
        }
        snapshot.resolve(execution, next_c, active_rows);
    }
    Ok(true)
}
fn try_chain_morsel_decode(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    program: &ScanProgram,
    buffers: &mut ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ComputeOutcome>> {
    let active_rows = &execution.morsel.live_rows;
    if program.is_aggregate() || program.is_unnest() || snapshot.needs_residual_filter(execution) {
        return Ok(None);
    }
    let decode_cols = &program.masks.output_cols;
    // A packed leaf caches its entire root under one physical slot,
    // independent of which logical fields the projection selects.
    let packed_ready = matches!(execution.morsel.plan.as_ref(), Plan::Leaf(_))
        && !decode_cols.is_empty()
        && execution
            .decode_cache
            .col_cache
            .has(program.slot_for_field_ordinal(FieldOrdinal(0)), active_rows);
    if !execution.wave1_fused_payload && !packed_ready {
        let all_cached = decode_cols.indices().is_some_and(|ids| {
            ids.iter().all(|&id| {
                execution
                    .decode_cache
                    .col_cache
                    .has(program.slot_for_field_ordinal(id), active_rows)
            })
        });
        // Try a resident sibling on this compute turn. Still check
        // actual projected groups, validity and required reads below.
        if !all_cached && !execution.resident_leaves(decode_cols, |_| true) {
            return Ok(None);
        }
    }
    if !packed_ready
        && ReadGoal::Decode.needs_stage(
            &execution.morsel.plan,
            &masks_for_plan(&execution.morsel.plan, decode_cols),
        )
    {
        return Ok(None);
    }
    let mut decode_reqs = Vec::new();
    let decode_ready = if packed_ready {
        true
    } else {
        let mut scan_reads = super::super::InputReads::new(buffers, &mut decode_reqs);
        execution
            .collect_reads_masked(
                program,
                &execution.morsel.plan,
                active_rows,
                decode_cols,
                &mut scan_reads,
            )
            .is_ok()
            && !scan_reads.revisit
            && !scan_reads.lists
            && decode_reqs.iter().all(|r| buffers.satisfies_request(r))
    };
    if !decode_ready {
        return Ok(None);
    }
    for r in &decode_reqs {
        let _ = buffers.ensure_subrange_entry(r);
    }

    let decoded = decode_morsel(execution, snapshot, buffers, exec_ctx)?;
    let delivery_row_range = execution.morsel.delivery_row_range();
    let result_cache = execution.pending_result_cache.take();
    Ok(Some(ComputeOutcome::Decoded {
        delivery_row_range,
        output: decoded,
        result_cache,
    }))
}
