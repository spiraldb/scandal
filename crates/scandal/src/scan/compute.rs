//! Decoupled sans-IO CPU work units (`Step`, `ComputeWork`, `ComputeResult`) and per-lease state.
//!
//! `Worker::poll()` runs only cheap metadata/planning work and I/O submission, returning
//! concrete, `Send`, zero-I/O [`ComputeWork`] units for the host to execute (typically inline right
//! after kicking `IoScheduler`, or offloaded to a compute/GPU pool) and feed back via
//! [`super::Worker::complete`].

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::{DictArrayExt, DictArraySlotsExt};
use vortex_array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex_array::arrays::list::{ListArrayExt, ListArraySlotsExt};
use vortex_array::arrays::listview::{ListViewArrayExt, ListViewArraySlotsExt};
use vortex_array::arrays::runend::{RunEndArrayExt, RunEndArraySlotsExt};
use vortex_array::arrays::scalar_fn::{AnyScalarFn, ScalarFnArrayExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    BoolArray, ChunkedArray, ConstantArray, DictArray, FixedSizeListArray, ListArray,
    ListViewArray, PrimitiveArray, RunEnd, StructArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames, FieldPath, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{NumericOperator, Scalar};
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_expr::traversal::{NodeExt, Transformed};
use vortex_functions::select::{FieldSelection, Select};
use vortex_mask::Mask;

use crate::compile::{
    Blueprint, CompiledConjunct, DictPushdownCompiler, apply_bound_rebound, rebind_bound_expr,
};
use crate::io::IoRequest;
use crate::morsel::{CanonicalSlots, ColumnCache, ConjunctEwmaTable};
use crate::plan::{
    ColMask, ConjunctSatisfaction, EvalCx, Field, FieldId, FieldMask, FieldMaskOps, NestedNode,
    Plan, ReadBuffers, RowSet, ShareId,
};
use crate::sync::{SpanGuard, Waiter};

use super::frontier::{Lease, SatisfactionVec};

pub(crate) const MAX_DICT_FILTER_CACHE_ENTRIES: usize = 64;

/// Result of one non-blocking planning step (`Worker::poll()`).
///
/// Keeps the host integration surface to 4 arms: `Worker::poll` loops internally over cheap
/// metadata transitions and submits I/O up to `SegmentBudget` headroom, returning as soon as
/// an output `Batch`, a ready pure-CPU `ComputeWork`, a `Blocked(Waiter)`, or `Done` is reached.
#[derive(Debug)]
pub enum Step {
    /// A ready output batch (e.g., drained from `OrderBuffer` or zero-CPU fast path).
    Batch(ArrayRef),
    /// A ready pure-CPU work unit (`Send`, zero I/O, zero blocking).
    ///
    /// The host kicks `IoScheduler` so newly planned reads are in flight, runs `work.execute()`
    /// (inline or on a compute/GPU pool), and passes the result to [`super::Worker::complete`].
    Compute(ComputeWork),
    /// All active pipelines are waiting on I/O, `SegmentBudget`, `OrderBuffer`, or `Frontier`.
    Blocked(Waiter),
    /// Scan is exhausted or cancelled.
    Done,
}

/// Terminal or blocking outcome of [`super::Worker::drive`].
///
/// Hides [`Step::Compute`] scheduling and `IoScheduler` overlap kicks inside `scandal` so
/// host engines only handle batches, I/O waits, and completion.
#[derive(Debug)]
pub enum DriveStep {
    /// A ready output batch.
    Batch(ArrayRef),
    /// All active pipelines are waiting on I/O, `SegmentBudget`, `OrderBuffer`, or `Frontier`.
    Blocked(Waiter),
    /// Scan is exhausted or cancelled.
    Done,
}

/// Minimal host execution hooks for [`super::Worker::drive`].
///
/// Hosts implement only non-blocking I/O submission (`kick_io`) and optionally override
/// `execute_compute` to offload [`ComputeWork`] onto a custom CPU/GPU pool.
pub trait WorkerExecutor {
    /// Non-blocking opportunity to submit newly queued reads from `IoScheduler` into the host
    /// I/O layer. Called automatically right before CPU decode/filter work and whenever a batch
    /// is emitted with formable lookahead reads staged.
    fn kick_io(&mut self) {}

    /// Runs a pure-CPU [`ComputeWork`] unit. Defaults to inline execution reusing `exec_ctx`.
    fn execute_compute(
        &mut self,
        work: ComputeWork,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeResult> {
        work.execute_with(exec_ctx)
    }
}

/// Default [`WorkerExecutor`] that runs [`ComputeWork`] inline with a no-op `kick_io`.
#[derive(Copy, Clone, Debug, Default)]
pub struct InlineExecutor;

impl WorkerExecutor for InlineExecutor {}

struct ComputeWorkInner {
    runtime: LeaseRuntime,
    state: LeaseState,
    bufs: ReadBuffers,
    kind: ComputeKind,
}

/// Concrete, `Send`, zero-I/O CPU work unit emitted by [`super::Worker::poll`].
///
/// Internal stages (filter evaluation, dict pushdown, dynamic filter, list offset compaction,
/// terminal projection/aggregate decode) stay private inside `scandal`.
pub struct ComputeWork {
    unlocks_io: bool,
    row_start: u64,
    inner: Box<ComputeWorkInner>,
}

impl fmt::Debug for ComputeWork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeWork")
            .field("unlocks_io", &self.unlocks_io)
            .field("row_start", &self.row_start)
            .finish_non_exhaustive()
    }
}

impl ComputeWork {
    #[inline]
    pub(crate) fn new(
        unlocks_io: bool,
        runtime: LeaseRuntime,
        state: LeaseState,
        bufs: ReadBuffers,
        kind: ComputeKind,
    ) -> Self {
        let row_start = state.lease.row_range.start;
        Self {
            unlocks_io,
            row_start,
            inner: Box::new(ComputeWorkInner {
                runtime,
                state,
                bufs,
                kind,
            }),
        }
    }

    /// Returns `true` if completing this work unit can unlock downstream I/O (e.g. filter
    /// narrowing or list-offset compaction) rather than emitting a terminal batch.
    #[inline]
    #[must_use]
    pub const fn unlocks_io(&self) -> bool {
        self.unlocks_io
    }

    /// Reclaims the underlying `(Lease, SatisfactionVec)` when this work unit is unordered
    /// (`span_guard.is_none()`) so an early-retiring `Worker` can return it to `Frontier`.
    pub(super) fn into_reclaimable_lease(self) -> Option<(Lease, SatisfactionVec)> {
        let state = self.inner.state;
        if state.span_guard.is_some() {
            return None;
        }
        Some((state.lease, state.satisfaction))
    }

    /// Logical starting row of the underlying lease (used for Pioneer / FIFO prioritization).
    #[inline]
    #[must_use]
    pub const fn row_start(&self) -> u64 {
        self.row_start
    }

    /// Executes this pure-CPU work unit (zero I/O, zero blocking) and returns a [`ComputeResult`]
    /// to pass back to [`super::Worker::complete`].
    pub fn execute(self) -> VortexResult<ComputeResult> {
        let mut ctx = ExecutionCtx::new(self.inner.runtime.session.clone());
        self.execute_with(&mut ctx)
    }

    /// Executes this pure-CPU work unit reusing an existing [`ExecutionCtx`].
    pub fn execute_with(self, exec_ctx: &mut ExecutionCtx) -> VortexResult<ComputeResult> {
        let ComputeWorkInner {
            runtime,
            mut state,
            bufs,
            kind,
        } = *self.inner;

        let outcome = match kind {
            ComputeKind::FilterStep {
                order,
                step,
                mut active_rows,
                eval_rows,
                is_partial,
                is_struct_root,
                root_dtype,
                filter_fields,
                col_needs_full,
            } => {
                let bp = Arc::clone(&runtime.blueprint);
                let c_idx = order[step];
                let conjunct = &bp.conjuncts[c_idx];
                if !is_partial
                    && runtime
                        .conjunct_dyn_gens
                        .as_ref()
                        .and_then(|g| g.get(c_idx))
                        .and_then(Option::as_ref)
                        .is_some()
                {
                    let live_eval = Blueprint::snapshot_dynamic_expr(&conjunct.eval);
                    if live_eval
                        .as_opt::<vortex_array::scalar_fn::builtin::literal::Literal>()
                        .and_then(|s| s.as_bool_opt())
                        .is_some_and(|b| b.value() != Some(true))
                    {
                        runtime.record_conjunct_ewma(c_idx, 100, 0);
                        drop(bufs);
                        drop(state);
                        return Ok(ComputeResult {
                            outcome: Box::new(ComputeOutcome::Pruned),
                        });
                    }
                }
                let decode_cols = bp.masks.decode_cols(bp.is_aggregate());

                let eval_pos_mask = if is_partial {
                    Some(subset_positional_mask(&active_rows, &eval_rows))
                } else {
                    None
                };

                let mut eval_cols: Vec<(FieldId, ArrayRef)> =
                    Vec::with_capacity(filter_fields.len());
                let mut full_decoded_cols: Vec<(FieldId, ArrayRef)> = Vec::new();

                for ((id, child, child_masks), read_full) in
                    filter_fields.into_iter().zip(col_needs_full)
                {
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    let slot = bp.slot_for_field_id(id);
                    if let Some(cached_full) = state.col_cache.get(slot, &active_rows) {
                        let full_arr = cached_full.clone();
                        let sub_arr = match &eval_pos_mask {
                            Some(pm) => full_arr.filter(pm.clone())?,
                            None => full_arr.clone(),
                        };
                        full_decoded_cols.push((id, full_arr));
                        eval_cols.push((id, sub_arr));
                    } else if read_full {
                        let full_arr = decode_plan_with_masks(
                            &mut state,
                            &runtime,
                            &child,
                            &active_rows,
                            &bufs,
                            &child_masks,
                            false,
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
                        let sub_arr =
                            if let Some(cached_sub) = state.col_cache.get(slot, &eval_rows) {
                                cached_sub.clone()
                            } else {
                                decode_plan_with_masks(
                                    &mut state,
                                    &runtime,
                                    &child,
                                    &eval_rows,
                                    &bufs,
                                    &child_masks,
                                    false,
                                    false,
                                    exec_ctx,
                                )?
                            };
                        eval_cols.push((id, sub_arr));
                    }
                }

                let eval_len = usize::try_from(eval_rows.len()).unwrap_or(0);
                let eval_mask = eval_conjunct_mask(
                    conjunct,
                    &eval_cols,
                    eval_len,
                    root_dtype.as_ref(),
                    is_struct_root,
                    exec_ctx,
                )?;
                let surv_eval_count = eval_mask.true_count();
                let num_filter_cols = u64::try_from(eval_cols.len().max(1)).unwrap_or(1);
                let sel_ppm = (surv_eval_count * 1_000_000)
                    .checked_div(eval_len)
                    .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
                runtime.record_conjunct_ewma(
                    c_idx,
                    num_filter_cols.saturating_mul(1_000),
                    sel_ppm,
                );

                let survived = if !is_partial {
                    if surv_eval_count == 0 {
                        false
                    } else {
                        if surv_eval_count < eval_len {
                            let prev_rows = active_rows;
                            active_rows =
                                narrow_active_rows(&prev_rows, &eval_mask, surv_eval_count);
                            state
                                .col_cache
                                .narrow_rows(&prev_rows, &active_rows, &eval_mask);
                            cache_remaining_filter_cols(
                                &mut state,
                                &runtime,
                                &bp,
                                decode_cols,
                                root_dtype.as_ref(),
                                &order,
                                step,
                                &active_rows,
                                full_decoded_cols,
                                Some(&eval_mask),
                            );
                        } else {
                            cache_remaining_filter_cols(
                                &mut state,
                                &runtime,
                                &bp,
                                decode_cols,
                                root_dtype.as_ref(),
                                &order,
                                step,
                                &active_rows,
                                full_decoded_cols,
                                None,
                            );
                        }
                        true
                    }
                } else if surv_eval_count < eval_len {
                    let surv_eval_rows = if surv_eval_count == 0 {
                        RowSet::empty()
                    } else {
                        narrow_active_rows(&eval_rows, &eval_mask, surv_eval_count)
                    };
                    let failed_rows = eval_rows.difference(&surv_eval_rows);
                    let new_active = active_rows.difference(&failed_rows);
                    if new_active.is_empty() {
                        false
                    } else {
                        let keep_mask = subset_positional_mask(&active_rows, &new_active);
                        state
                            .col_cache
                            .narrow_rows(&active_rows, &new_active, &keep_mask);
                        if !full_decoded_cols.is_empty() {
                            cache_remaining_filter_cols(
                                &mut state,
                                &runtime,
                                &bp,
                                decode_cols,
                                root_dtype.as_ref(),
                                &order,
                                step,
                                &new_active,
                                full_decoded_cols,
                                Some(&keep_mask),
                            );
                        }
                        active_rows = new_active;
                        true
                    }
                } else {
                    cache_remaining_filter_cols(
                        &mut state,
                        &runtime,
                        &bp,
                        decode_cols,
                        root_dtype.as_ref(),
                        &order,
                        step,
                        &active_rows,
                        full_decoded_cols,
                        None,
                    );
                    true
                };

                if survived {
                    if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                    if let Some(gens) = &runtime.conjunct_dyn_gens
                        && let Some(Some(dg)) = gens.get(c_idx)
                    {
                        state.note_satisfied_dyn_gen(c_idx, *dg);
                    }
                    ComputeOutcome::FilterStep {
                        state,
                        order,
                        next_step: step + 1,
                        active_rows,
                        bufs,
                    }
                } else {
                    drop(bufs);
                    drop(state);
                    ComputeOutcome::Pruned
                }
            }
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
            } => {
                let bp = Arc::clone(&runtime.blueprint);
                let c_idx = order[step];
                let (values_ptr, owner) = DictValuesOwner::from_values_plan(&values_plan);
                let cached_hit = {
                    let guard = runtime.dict_filter_cache.read();
                    guard.get(&(share_id, values_ptr, c_idx)).and_then(|entry| {
                        if entry.dyn_gen == gen_before
                            && entry.owner.is_alive()
                            && entry.owner.ptr_eq(&owner)
                        {
                            Some(entry.cached.clone())
                        } else {
                            None
                        }
                    })
                };
                let cached = if let Some(hit) = cached_hit {
                    hit
                } else {
                    let conjunct = &bp.conjuncts[c_idx];
                    let val_rows = RowSet::from_range(0..values_plan.row_count());
                    let values_arr = decode_column_plan(
                        &mut state,
                        &runtime,
                        &values_plan,
                        &val_rows,
                        &bufs,
                        exec_ctx,
                    )?;
                    let val_len = values_arr.len();
                    let val_mask = if val_len == 0 {
                        Mask::new_false(0)
                    } else {
                        eval_dict_values_mask(conjunct, &target_path, &values_arr, exec_ctx)?
                    };
                    let val_bools = BoolArray::new(val_mask.to_bit_buffer(), Validity::NonNullable)
                        .into_array();
                    CachedDictFilter {
                        values_arr,
                        val_mask,
                        val_bools,
                        dyn_gen: gen_before,
                    }
                };
                ComputeOutcome::DictValues {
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
                    gen_before,
                    cached,
                    bufs,
                }
            }
            ComputeKind::DictCodes {
                order,
                step,
                mut active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                share_id,
                cached,
            } => {
                let bp = Arc::clone(&runtime.blueprint);
                let c_idx = order[step];
                let root_dtype = plan_dtype(&state.lease.plan).cloned();
                let survived = apply_dict_codes_filter(
                    &mut state,
                    &runtime,
                    &bp,
                    c_idx,
                    &order,
                    step,
                    &mut active_rows,
                    &target_path,
                    top_col,
                    &ancestor_validities,
                    &codes_plan,
                    share_id,
                    cached,
                    &bufs,
                    root_dtype.as_ref(),
                    exec_ctx,
                )?;
                if survived {
                    if let Some(slot) = state.satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                    if let Some(gens) = &runtime.conjunct_dyn_gens
                        && let Some(Some(dg)) = gens.get(c_idx)
                    {
                        state.note_satisfied_dyn_gen(c_idx, *dg);
                    }
                    ComputeOutcome::FilterStep {
                        state,
                        order,
                        next_step: step + 1,
                        active_rows,
                        bufs,
                    }
                } else {
                    drop(bufs);
                    drop(state);
                    ComputeOutcome::Pruned
                }
            }
            ComputeKind::ResolveFilterLists {
                order,
                step,
                active_rows,
                eval_rows,
                is_partial,
                filter_fields,
                col_needs_full,
            } => {
                let bp = Arc::clone(&runtime.blueprint);
                for ((id, child, child_masks), read_full) in
                    filter_fields.iter().zip(col_needs_full)
                {
                    let target_rows = if read_full { &active_rows } else { &eval_rows };
                    let slot = bp.slot_for_field_id(*id);
                    if state.col_cache.get(slot, target_rows).is_none()
                        && (!is_partial || state.col_cache.get(slot, &active_rows).is_none())
                    {
                        let _ = resolve_ready_lists(
                            &mut state,
                            &runtime,
                            child,
                            target_rows,
                            child_masks,
                            false,
                            &bufs,
                            exec_ctx,
                        )?;
                    }
                }
                ComputeOutcome::FilterStep {
                    state,
                    order,
                    next_step: step,
                    active_rows,
                    bufs,
                }
            }
            ComputeKind::ResolveProjectLists { masks } => {
                let plan = Arc::clone(&state.lease.plan);
                let rows = state.lease.live_rows.clone();
                let _ = resolve_ready_lists(
                    &mut state, &runtime, &plan, &rows, &masks, true, &bufs, exec_ctx,
                )?;
                ComputeOutcome::ProjectListsResolved { state, bufs }
            }
            ComputeKind::DecodeDistinctDictValues {
                values_plan,
                key_dtype,
            } => {
                let val_rows = RowSet::from_range(0..values_plan.row_count());
                let mut values_arr = decode_column_plan(
                    &mut state,
                    &runtime,
                    &values_plan,
                    &val_rows,
                    &bufs,
                    exec_ctx,
                )?;
                if values_arr.dtype() != &key_dtype {
                    values_arr = values_arr.cast(key_dtype)?;
                }
                let n = values_arr.len();
                let decoded = if n == 0 {
                    DecodedOutput::Empty
                } else {
                    let st = StructArray::try_new(
                        super::group_by::group_by_field_names(1, 0),
                        vec![values_arr],
                        n,
                        Validity::NonNullable,
                    )?
                    .into_array();
                    DecodedOutput::Project(st)
                };
                let row_range = state.lease.row_range.clone();
                let span_guard = state.span_guard.take();
                drop(bufs);
                drop(state);
                ComputeOutcome::Decoded {
                    row_range,
                    span_guard,
                    output: decoded,
                }
            }
            ComputeKind::DecodeLease => {
                let decoded = execute_decode_lease(&mut state, &runtime, &bufs, exec_ctx)?;
                let row_range = state.lease.row_range.clone();
                let span_guard = state.span_guard.take();
                // Drop `bufs` and per-lease caches immediately so `SegmentBudget` permits return
                // right when CPU decode completes!
                drop(bufs);
                drop(state);
                ComputeOutcome::Decoded {
                    row_range,
                    span_guard,
                    output: decoded,
                }
            }
            ComputeKind::UnnestResolveOffsets { target } => {
                let Some(spec) = runtime.blueprint.unnest_spec().cloned() else {
                    vortex_error::vortex_bail!(
                        "Internal error: UnnestResolveOffsets on non-Unnest Blueprint"
                    );
                };
                let offsets_plan = super::unnest::resolve_unnest_offsets(
                    &mut state, &runtime, &target, &spec, &bufs, exec_ctx,
                )?;
                if offsets_plan.raw_elem_rows.is_empty() && !offsets_plan.has_any_synth_null {
                    let row_range = state.lease.row_range.clone();
                    let span_guard = state.span_guard.take();
                    drop(bufs);
                    drop(state);
                    ComputeOutcome::Decoded {
                        row_range,
                        span_guard,
                        output: DecodedOutput::Empty,
                    }
                } else {
                    ComputeOutcome::UnnestOffsetsResolved {
                        state,
                        target,
                        offsets_plan,
                        bufs,
                    }
                }
            }
            ComputeKind::ResolveUnnestElemFilterLists {
                target,
                offsets_plan,
                elem_rows,
            } => {
                if let Some(cu) = runtime.blueprint.compiled_unnest() {
                    let _ = resolve_ready_lists(
                        &mut state,
                        &runtime,
                        &target.elements,
                        &elem_rows,
                        &cu.masks.elem_filter_masks,
                        false,
                        &bufs,
                        exec_ctx,
                    )?;
                }
                ComputeOutcome::UnnestElemFilterListsResolved {
                    state,
                    target,
                    offsets_plan,
                    elem_rows,
                    bufs,
                }
            }
            ComputeKind::UnnestEvalElemFilter {
                target,
                offsets_plan,
                elem_rows,
            } => {
                let Some(cu) = runtime.blueprint.compiled_unnest().cloned() else {
                    vortex_error::vortex_bail!(
                        "Internal error: UnnestEvalElemFilter on non-Unnest Blueprint"
                    );
                };
                let final_opt = super::unnest::eval_unnest_elem_filter(
                    &mut state,
                    &runtime,
                    &target,
                    &offsets_plan,
                    elem_rows,
                    &cu,
                    &bufs,
                    exec_ctx,
                )?;
                if let Some(final_plan) = final_opt {
                    ComputeOutcome::UnnestElemFiltered {
                        state,
                        target,
                        final_plan,
                        bufs,
                    }
                } else {
                    let row_range = state.lease.row_range.clone();
                    let span_guard = state.span_guard.take();
                    drop(bufs);
                    drop(state);
                    ComputeOutcome::Decoded {
                        row_range,
                        span_guard,
                        output: DecodedOutput::Empty,
                    }
                }
            }
            ComputeKind::ResolveUnnestProjectLists { target, final_plan } => {
                if let Some(cu) = runtime.blueprint.compiled_unnest() {
                    let root_plan = Arc::clone(&state.lease.plan);
                    if !cu.masks.parent_masks.is_empty()
                        && !final_plan.surviving_parent_rows.is_empty()
                    {
                        let _ = resolve_ready_lists(
                            &mut state,
                            &runtime,
                            &root_plan,
                            &final_plan.surviving_parent_rows,
                            &cu.masks.parent_masks,
                            true,
                            &bufs,
                            exec_ctx,
                        )?;
                    }
                    if !cu.masks.elem_remaining_project_masks.is_empty()
                        && !final_plan.final_elem_rows.is_empty()
                    {
                        let _ = resolve_ready_lists(
                            &mut state,
                            &runtime,
                            &target.elements,
                            &final_plan.final_elem_rows,
                            &cu.masks.elem_remaining_project_masks,
                            false,
                            &bufs,
                            exec_ctx,
                        )?;
                    }
                }
                ComputeOutcome::UnnestElemFiltered {
                    state,
                    target,
                    final_plan,
                    bufs,
                }
            }
            ComputeKind::UnnestDecode { target, final_plan } => {
                let decoded = super::unnest::execute_unnest_decode(
                    &mut state,
                    &runtime,
                    &target,
                    final_plan,
                    &bufs,
                    exec_ctx,
                )?;
                let row_range = state.lease.row_range.clone();
                let span_guard = state.span_guard.take();
                drop(bufs);
                drop(state);
                ComputeOutcome::Decoded {
                    row_range,
                    span_guard,
                    output: decoded,
                }
            }
        };

        Ok(ComputeResult {
            outcome: Box::new(outcome),
        })
    }
}

/// Opaque result returned by [`ComputeWork::execute`] and consumed by [`super::Worker::complete`].
pub struct ComputeResult {
    pub(crate) outcome: Box<ComputeOutcome>,
}

impl fmt::Debug for ComputeResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeResult").finish_non_exhaustive()
    }
}

/// Wave-1 resolved state for one [`Plan::List`] node within a lease: holds the exact
/// element rows to fetch in Wave 2 alongside pre-rebased/compacted offsets and validity so Wave 2
/// coalesces all list elements into one `ReadBatch` and final decode just calls `ListArray::try_new`.
#[derive(Clone, Debug)]
pub(crate) struct ResolvedListOffsets {
    pub(crate) elem_rows: RowSet,
    pub(crate) offsets: ArrayRef,
    pub(crate) validity: Validity,
}

#[derive(Clone, Debug)]
pub(crate) enum DictValuesOwner {
    Leaf(std::sync::Weak<dyn crate::plan::LeafNode>),
    Plan(std::sync::Weak<Plan>),
}

impl DictValuesOwner {
    pub(crate) fn from_values_plan(values: &Arc<Plan>) -> (usize, Self) {
        match values.as_ref() {
            Plan::Leaf(leaf) => (
                Arc::as_ptr(leaf) as *const () as usize,
                Self::Leaf(Arc::downgrade(leaf)),
            ),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => Self::from_values_plan(data),
            _ => (
                Arc::as_ptr(values) as *const () as usize,
                Self::Plan(Arc::downgrade(values)),
            ),
        }
    }

    #[inline]
    pub(crate) fn is_alive(&self) -> bool {
        match self {
            Self::Leaf(w) => w.strong_count() > 0,
            Self::Plan(w) => w.strong_count() > 0,
        }
    }

    #[inline]
    pub(crate) fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Leaf(a), Self::Leaf(b)) => std::sync::Weak::ptr_eq(a, b),
            (Self::Plan(a), Self::Plan(b)) => std::sync::Weak::ptr_eq(a, b),
            _ => false,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CachedDictFilter {
    pub(crate) values_arr: ArrayRef,
    pub(crate) val_mask: Mask,
    pub(crate) val_bools: ArrayRef,
    pub(crate) dyn_gen: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct CachedDictFilterEntry {
    pub(crate) owner: DictValuesOwner,
    pub(crate) dyn_gen: u64,
    pub(crate) cached: CachedDictFilter,
}

/// Scan-shared cache of dictionary-values filter evaluations (`(ShareId, values_ptr, c_idx)` ->
/// `(values_arr, val_mask, val_bools)`), avoiding duplicate `Like(OnPair)` / `Like(FSST)` work
/// across concurrent worker threads scanning the same file.
pub(crate) type SharedDictFilterCache =
    Arc<parking_lot::RwLock<FxHashMap<(ShareId, usize, usize), CachedDictFilterEntry>>>;

pub(crate) type NestedCacheKey = (usize, RowSet, Vec<FieldMask>);
pub(crate) type PendingNestedNode = (usize, RowSet, Vec<FieldMask>, Arc<dyn NestedNode>);

/// Self-contained per-lease state so a [`super::Worker`] can advance multiple leases concurrently
/// and move an individual lease cleanly into a `Send` [`ComputeWork`].
#[derive(Debug)]
pub(crate) struct LeaseState {
    pub(crate) lease: Lease,
    pub(crate) satisfaction: SatisfactionVec,
    pub(crate) satisfied_dyn_gens: Vec<Option<u64>>,
    pub(crate) span_guard: Option<SpanGuard<ArrayRef>>,
    pub(crate) col_cache: ColumnCache,
    pub(crate) nested_cache: Vec<(NestedCacheKey, ArrayRef)>,
    pub(crate) list_resolved: FxHashMap<usize, Vec<(RowSet, ResolvedListOffsets)>>,
    pub(crate) evaluated_col_evidence: FxHashSet<(usize, usize)>,
}

impl LeaseState {
    #[must_use]
    pub(crate) fn new(lease: Lease, satisfaction: SatisfactionVec) -> Self {
        Self {
            lease,
            satisfaction,
            satisfied_dyn_gens: Vec::new(),
            span_guard: None,
            col_cache: ColumnCache::new(),
            nested_cache: Vec::new(),
            list_resolved: FxHashMap::default(),
            evaluated_col_evidence: FxHashSet::default(),
        }
    }

    #[inline]
    pub(crate) fn note_satisfied_dyn_gen(&mut self, c_idx: usize, dyn_gen: u64) {
        if self.satisfied_dyn_gens.len() <= c_idx {
            self.satisfied_dyn_gens.resize(c_idx + 1, None);
        }
        self.satisfied_dyn_gens[c_idx] = Some(dyn_gen);
    }

    #[inline]
    pub(crate) fn get_resolved_list(
        &self,
        ptr: usize,
        rows: &RowSet,
    ) -> Option<&ResolvedListOffsets> {
        self.list_resolved
            .get(&ptr)
            .and_then(|entries| entries.iter().find(|(r, _)| r == rows).map(|(_, v)| v))
    }

    #[inline]
    pub(crate) fn insert_resolved_list(
        &mut self,
        ptr: usize,
        rows: RowSet,
        resolved: ResolvedListOffsets,
    ) {
        let entries = self.list_resolved.entry(ptr).or_default();
        if let Some((_, existing)) = entries.iter_mut().find(|(r, _)| r == &rows) {
            *existing = resolved;
        } else {
            entries.push((rows, resolved));
        }
    }

    pub(crate) fn collect_reads(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        self.collect_reads_with_masks(blueprint, plan, rows, &[FieldMask::All], false, out)
    }

    pub(crate) fn collect_reads_masked(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        cols: &ColMask,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        let masks = masks_for_plan(plan, cols);
        self.collect_reads_with_masks(blueprint, plan, rows, &masks, true, out)
    }

    pub(crate) fn collect_reads_with_masks(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        let root_path = FieldPath::root();
        self.collect_reads_with_path(
            blueprint,
            plan,
            rows,
            masks,
            is_root.then_some(&root_path),
            out,
        )
    }

    pub(crate) fn collect_reads_with_path(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        cur_path: Option<&FieldPath>,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        let is_root = cur_path.is_some_and(FieldPath::is_root);
        match plan {
            Plan::Leaf(leaf) => {
                let cached = is_root
                    && self
                        .col_cache
                        .get(blueprint.slot_for_field_id(FieldId(0)), rows)
                        .is_some();
                if !masks.is_empty() && !cached {
                    leaf.reads(rows, out);
                }
                Ok(())
            }
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in fields.fields(masks)? {
                    let name_opt = sf_opt.and_then(|sf| sf.field_name(idx));
                    let child_masks = match name_opt {
                        Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                        None => vec![FieldMask::All],
                    };
                    let child_path = match (cur_path, name_opt) {
                        (Some(p), Some(name)) => Some(p.clone().push(Field::Name(name.clone()))),
                        _ => None,
                    };
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    let cached_slot = if is_root {
                        Some(blueprint.slot_for_field_id(FieldId(idx)))
                    } else {
                        child_path.as_ref().and_then(|cp| blueprint.slot_for_path(cp))
                    };
                    if !(is_full_child
                        && cached_slot.is_some_and(|s| self.col_cache.get(s, rows).is_some()))
                    {
                        self.collect_reads_with_path(
                            blueprint,
                            &child,
                            rows,
                            &child_masks,
                            child_path.as_ref(),
                            out,
                        )?;
                    }
                }
                if let Some(val_plan) = fields.validity()? {
                    self.collect_reads_with_path(
                        blueprint,
                        &val_plan,
                        rows,
                        &[FieldMask::All],
                        None,
                        out,
                    )?;
                }
                Ok(())
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.collect_reads_with_path(blueprint, data, rows, masks, cur_path, out)
            }
            Plan::Sequence(seq) => {
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                    if !shifted.is_empty() {
                        let child = seq.materialize(i, None)?;
                        self.collect_reads_with_path(
                            blueprint, &child, &shifted, masks, cur_path, out,
                        )?;
                    }
                }
                Ok(())
            }
            Plan::Concat { children, .. } => {
                if children.len() == 1 {
                    return self.collect_reads_with_path(
                        blueprint,
                        &children[0],
                        rows,
                        masks,
                        cur_path,
                        out,
                    );
                }
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let mut offset = 0_u64;
                for child in children {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    if end <= bounds.start {
                        offset = end;
                        continue;
                    }
                    if offset >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                    if !shifted.is_empty() {
                        self.collect_reads_with_path(
                            blueprint, child, &shifted, masks, cur_path, out,
                        )?;
                    }
                    offset = end;
                }
                Ok(())
            }
            Plan::Dict { codes, values, .. } => {
                if masks.is_empty() {
                    return Ok(());
                }
                self.collect_reads_with_path(
                    blueprint,
                    codes,
                    rows,
                    &[FieldMask::All],
                    None,
                    out,
                )?;
                let val_rows = RowSet::from_range(0..values.row_count());
                self.collect_reads_with_path(blueprint, values, &val_rows, masks, None, out)
            }
            Plan::List {
                row_count,
                offsets,
                elements,
                validity,
                ..
            } => {
                if masks.is_empty() || rows.is_empty() {
                    return Ok(());
                }
                let ptr = Arc::as_ptr(offsets) as usize;
                if let Some(resolved) = self.get_resolved_list(ptr, rows) {
                    if !resolved.elem_rows.is_empty() {
                        let elem_rows = resolved.elem_rows.clone();
                        let elem_masks = step_list_element_masks(masks);
                        return self.collect_reads_with_masks(
                            blueprint,
                            elements,
                            &elem_rows,
                            &elem_masks,
                            false,
                            out,
                        );
                    }
                    return Ok(());
                }
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let lo = bounds.start.min(*row_count);
                let hi = bounds.end.min(*row_count);
                if lo >= hi {
                    return Ok(());
                }
                let offsets_rows = RowSet::from_range(lo..(hi + 1));
                self.collect_reads_with_masks(
                    blueprint,
                    offsets,
                    &offsets_rows,
                    &[FieldMask::All],
                    false,
                    out,
                )?;
                if let Some(val_plan) = validity {
                    let val_rows = RowSet::from_range(lo..hi);
                    self.collect_reads_with_masks(
                        blueprint,
                        val_plan,
                        &val_rows,
                        &[FieldMask::All],
                        false,
                        out,
                    )?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn collect_uncached_nested_nodes(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        out: &mut Vec<PendingNestedNode>,
    ) -> VortexResult<()> {
        match plan {
            Plan::Leaf(_) => Ok(()),
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in fields.fields(masks)? {
                    let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                        Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                        None => vec![FieldMask::All],
                    };
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    let slot = blueprint.slot_for_field_id(FieldId(idx));
                    if !(is_root && is_full_child && self.col_cache.get(slot, rows).is_some()) {
                        self.collect_uncached_nested_nodes(
                            blueprint,
                            &child,
                            rows,
                            &child_masks,
                            false,
                            out,
                        )?;
                    }
                }
                if let Some(val_plan) = fields.validity()? {
                    self.collect_uncached_nested_nodes(
                        blueprint,
                        &val_plan,
                        rows,
                        &[FieldMask::All],
                        false,
                        out,
                    )?;
                }
                Ok(())
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.collect_uncached_nested_nodes(blueprint, data, rows, masks, is_root, out)
            }
            Plan::Sequence(seq) => {
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                    if !shifted.is_empty() {
                        let child = seq.materialize(i, None)?;
                        self.collect_uncached_nested_nodes(
                            blueprint, &child, &shifted, masks, is_root, out,
                        )?;
                    }
                }
                Ok(())
            }
            Plan::Concat { children, .. } => {
                if children.len() == 1 {
                    return self.collect_uncached_nested_nodes(
                        blueprint,
                        &children[0],
                        rows,
                        masks,
                        is_root,
                        out,
                    );
                }
                let Some(bounds) = rows.bounds() else {
                    return Ok(());
                };
                let mut offset = 0_u64;
                for child in children {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    if end <= bounds.start {
                        offset = end;
                        continue;
                    }
                    if offset >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                    if !shifted.is_empty() {
                        self.collect_uncached_nested_nodes(
                            blueprint, child, &shifted, masks, is_root, out,
                        )?;
                    }
                    offset = end;
                }
                Ok(())
            }
            Plan::Dict { codes, values, .. } => {
                if masks.is_empty() {
                    return Ok(());
                }
                self.collect_uncached_nested_nodes(
                    blueprint,
                    codes,
                    rows,
                    &[FieldMask::All],
                    false,
                    out,
                )?;
                let val_rows = RowSet::from_range(0..values.row_count());
                self.collect_uncached_nested_nodes(blueprint, values, &val_rows, masks, false, out)
            }
            Plan::List {
                offsets, elements, ..
            } => {
                if masks.is_empty() || rows.is_empty() {
                    return Ok(());
                }
                let ptr = Arc::as_ptr(offsets) as usize;
                if let Some(resolved) = self.get_resolved_list(ptr, rows)
                    && !resolved.elem_rows.is_empty()
                {
                    let elem_rows = resolved.elem_rows.clone();
                    let elem_masks = step_list_element_masks(masks);
                    return self.collect_uncached_nested_nodes(
                        blueprint,
                        elements,
                        &elem_rows,
                        &elem_masks,
                        false,
                        out,
                    );
                }
                Ok(())
            }
            Plan::Nested(nested) => {
                let ptr_id = Arc::as_ptr(nested) as *const () as usize;
                let already_cached = self
                    .nested_cache
                    .iter()
                    .any(|((p, r, m), _)| *p == ptr_id && r == rows && m.as_slice() == masks);
                if !already_cached {
                    out.push((ptr_id, rows.clone(), masks.to_vec(), Arc::clone(nested)));
                }
                Ok(())
            }
            Plan::Lazy(_) => Ok(()),
        }
    }

    /// Returns `true` if `plan` contains at least one unresolved [`Plan::List`] node whose
    /// `offsets` (+ optional `validity`) bytes are already present in `bufs` (ready for CPU
    /// offset resolution without issuing additional I/O).
    pub(crate) fn has_ready_unresolved_lists(
        &self,
        blueprint: &Blueprint,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        bufs: &ReadBuffers,
    ) -> VortexResult<bool> {
        if masks.is_empty() || rows.is_empty() || !dtype_contains_list(plan.dtype()) {
            return Ok(false);
        }
        match plan {
            Plan::Leaf(_) | Plan::Nested(_) | Plan::Lazy(_) => Ok(false),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.has_ready_unresolved_lists(blueprint, data, rows, masks, is_root, bufs)
            }
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in fields.fields(masks)? {
                    let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                        Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                        None => vec![FieldMask::All],
                    };
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    if is_root && is_full_child {
                        let slot = blueprint.slot_for_field_id(FieldId(idx));
                        if self.col_cache.get(slot, rows).is_some() {
                            continue;
                        }
                    }
                    if self.has_ready_unresolved_lists(
                        blueprint,
                        &child,
                        rows,
                        &child_masks,
                        false,
                        bufs,
                    )? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Plan::Sequence(seq) => {
                let Some(bounds) = rows.bounds() else {
                    return Ok(false);
                };
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                    if !shifted.is_empty() {
                        let child = seq.materialize(i, None)?;
                        if self.has_ready_unresolved_lists(
                            blueprint, &child, &shifted, masks, is_root, bufs,
                        )? {
                            return Ok(true);
                        }
                    }
                }
                Ok(false)
            }
            Plan::Concat { children, .. } => {
                if children.len() == 1 {
                    return self.has_ready_unresolved_lists(
                        blueprint,
                        &children[0],
                        rows,
                        masks,
                        is_root,
                        bufs,
                    );
                }
                let Some(bounds) = rows.bounds() else {
                    return Ok(false);
                };
                let mut offset = 0_u64;
                for child in children {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    if end <= bounds.start {
                        offset = end;
                        continue;
                    }
                    if offset >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                    if !shifted.is_empty()
                        && self.has_ready_unresolved_lists(
                            blueprint, child, &shifted, masks, is_root, bufs,
                        )?
                    {
                        return Ok(true);
                    }
                    offset = end;
                }
                Ok(false)
            }
            Plan::Dict { codes, values, .. } => {
                if self.has_ready_unresolved_lists(
                    blueprint,
                    codes,
                    rows,
                    &[FieldMask::All],
                    false,
                    bufs,
                )? {
                    return Ok(true);
                }
                let val_rows = RowSet::from_range(0..values.row_count());
                self.has_ready_unresolved_lists(blueprint, values, &val_rows, masks, false, bufs)
            }
            Plan::List {
                row_count,
                offsets,
                elements,
                validity,
                ..
            } => {
                let Some(bounds) = rows.bounds() else {
                    return Ok(false);
                };
                let lo = bounds.start.min(*row_count);
                let hi = bounds.end.min(*row_count);
                if lo >= hi {
                    return Ok(false);
                }
                let ptr = Arc::as_ptr(offsets) as usize;
                if let Some(existing) = self.get_resolved_list(ptr, rows) {
                    if existing.elem_rows.is_empty() {
                        return Ok(false);
                    }
                    let elem_masks = step_list_element_masks(masks);
                    return self.has_ready_unresolved_lists(
                        blueprint,
                        elements,
                        &existing.elem_rows,
                        &elem_masks,
                        false,
                        bufs,
                    );
                }
                let offsets_rows = RowSet::from_range(lo..(hi + 1));
                let mut offset_reqs = Vec::new();
                self.collect_reads_with_masks(
                    blueprint,
                    offsets,
                    &offsets_rows,
                    &[FieldMask::All],
                    false,
                    &mut offset_reqs,
                )?;
                if let Some(val_plan) = validity {
                    let val_rows = RowSet::from_range(lo..hi);
                    self.collect_reads_with_masks(
                        blueprint,
                        val_plan,
                        &val_rows,
                        &[FieldMask::All],
                        false,
                        &mut offset_reqs,
                    )?;
                }
                Ok(offset_reqs.iter().all(|r| bufs.get_request(r).is_some()))
            }
        }
    }
}

/// Immutable shared handles carried by a `Send` [`ComputeWork`].
#[derive(Clone)]
pub(crate) struct LeaseRuntime {
    pub(crate) blueprint: Arc<Blueprint>,
    pub(crate) canonical_slots: Arc<CanonicalSlots>,
    pub(crate) ewma: Arc<ConjunctEwmaTable>,
    pub(crate) dict_filter_cache: SharedDictFilterCache,
    pub(crate) conjunct_dyn_gens: Option<Arc<[Option<u64>]>>,
    pub(crate) row_idx_offset: u64,
    pub(crate) session: vortex_session::VortexSession,
}

impl LeaseRuntime {
    #[inline]
    pub(crate) fn has_unsatisfied_conjuncts(&self, sat: &[ConjunctSatisfaction]) -> bool {
        (0..self.blueprint.conjuncts.len()).any(|idx| sat.get(idx).is_none_or(|s| !s.is_all()))
    }

    #[inline]
    pub(crate) fn needs_residual_filter(&self, state: &LeaseState) -> bool {
        self.has_unsatisfied_conjuncts(&state.satisfaction)
    }

    #[inline]
    pub(crate) fn record_conjunct_ewma(&self, c_idx: usize, cost_ns: u64, sel_ppm: u64) {
        self.ewma.record(c_idx, 0, cost_ns, sel_ppm);
        if let Some(gens) = &self.conjunct_dyn_gens
            && let Some(Some(dyn_gen)) = gens.get(c_idx)
        {
            self.ewma
                .record_dynamic_selectivity(c_idx, *dyn_gen, sel_ppm);
        }
    }
}

pub(crate) enum ComputeKind {
    FilterStep {
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        eval_rows: RowSet,
        is_partial: bool,
        is_struct_root: bool,
        root_dtype: Option<DType>,
        filter_fields: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)>,
        col_needs_full: Vec<bool>,
    },
    DictValues {
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        values_plan: Arc<Plan>,
        share_id: ShareId,
        gen_before: u64,
    },
    DictCodes {
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        share_id: ShareId,
        cached: CachedDictFilter,
    },
    ResolveFilterLists {
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        eval_rows: RowSet,
        is_partial: bool,
        filter_fields: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)>,
        col_needs_full: Vec<bool>,
    },
    ResolveProjectLists {
        masks: Vec<FieldMask>,
    },
    DecodeDistinctDictValues {
        values_plan: Arc<Plan>,
        key_dtype: DType,
    },
    DecodeLease,
    UnnestResolveOffsets {
        target: super::unnest::UnnestListTarget,
    },
    ResolveUnnestElemFilterLists {
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        elem_rows: RowSet,
    },
    UnnestEvalElemFilter {
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        elem_rows: RowSet,
    },
    ResolveUnnestProjectLists {
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
    },
    UnnestDecode {
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
    },
}

pub(crate) enum DecodedOutput {
    Empty,
    Project(ArrayRef),
    AggregateRows(u64),
    AggregateBatch(ArrayRef),
}

pub(crate) enum ComputeOutcome {
    Pruned,
    FilterStep {
        state: LeaseState,
        order: Vec<usize>,
        next_step: usize,
        active_rows: RowSet,
        bufs: ReadBuffers,
    },
    DictValues {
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
        gen_before: u64,
        cached: CachedDictFilter,
        bufs: ReadBuffers,
    },
    ProjectListsResolved {
        state: LeaseState,
        bufs: ReadBuffers,
    },
    UnnestOffsetsResolved {
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        bufs: ReadBuffers,
    },
    UnnestElemFilterListsResolved {
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        elem_rows: RowSet,
        bufs: ReadBuffers,
    },
    UnnestElemFiltered {
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
        bufs: ReadBuffers,
    },
    Decoded {
        row_range: Range<u64>,
        span_guard: Option<SpanGuard<ArrayRef>>,
        output: DecodedOutput,
    },
}

// ---------------------------------------------------------------------------
// Pure-CPU helper functions shared by `ComputeWork::execute_with` and `Worker`
// ---------------------------------------------------------------------------

#[inline]
pub(crate) fn plan_dtype(plan: &Plan) -> Option<&DType> {
    match plan {
        Plan::Leaf(leaf) => Some(leaf.dtype()),
        Plan::Struct { fields, .. } => Some(fields.dtype()),
        Plan::Concat { dtype, .. } | Plan::List { dtype, .. } => Some(dtype),
        Plan::Sequence(seq) => Some(seq.dtype()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => plan_dtype(data),
        Plan::Dict { values, .. } => plan_dtype(values),
        Plan::Nested(nested) => Some(nested.dtype()),
        Plan::Lazy(lazy) => Some(lazy.dtype()),
    }
}

#[inline]
pub(crate) fn masks_for_plan(plan: &Plan, cols: &ColMask) -> Vec<FieldMask> {
    match plan_dtype(plan) {
        Some(dt) => cols.to_field_masks(dt),
        None => vec![FieldMask::All],
    }
}

/// Steps `masks` into a `Plan::List`'s element plane (`Field::ElementType`), falling back to
/// `[FieldMask::All]` when `masks` selects the whole list rather than specific element subfields.
#[inline]
pub(crate) fn step_list_element_masks(masks: &[FieldMask]) -> Vec<FieldMask> {
    let sub = FieldMaskOps::step(masks, &Field::ElementType);
    if sub.is_empty() {
        vec![FieldMask::All]
    } else {
        sub
    }
}

#[inline]
pub(crate) fn peel_dict_plan(plan: &Plan) -> Option<(&Arc<Plan>, &Arc<Plan>, ShareId)> {
    match plan {
        Plan::Dict {
            codes,
            values,
            share_id,
            ..
        } => Some((codes, values, *share_id)),
        Plan::Indexed { data, .. } => peel_dict_plan(data),
        _ => None,
    }
}

pub(crate) fn dtype_contains_list(dtype: &DType) -> bool {
    match dtype {
        DType::List(..) | DType::FixedSizeList(..) => true,
        DType::Struct(sf, _) => sf.fields().any(|f| dtype_contains_list(&f)),
        DType::Extension(ext) => dtype_contains_list(ext.storage_dtype()),
        _ => false,
    }
}

#[inline]
pub(crate) fn slice_and_shift_rows(
    rows: &RowSet,
    bounds: &Range<u64>,
    offset: u64,
    end: u64,
) -> RowSet {
    let can_shift_directly = bounds.start >= offset
        && bounds.end <= end
        && !matches!(rows, RowSet::Bitmap { base, .. } if *base < offset);
    if can_shift_directly {
        return shift_rows_left(rows, offset);
    }
    let local_rows = rows.intersect(&RowSet::from_range(offset..end));
    if local_rows.is_empty() {
        RowSet::Empty
    } else {
        shift_rows_left(&local_rows, offset)
    }
}

pub(crate) fn shift_rows_left(rows: &RowSet, offset: u64) -> RowSet {
    if offset == 0 {
        return rows.clone();
    }
    match rows {
        RowSet::Empty => RowSet::Empty,
        RowSet::Range(range) => RowSet::from_range((range.start - offset)..(range.end - offset)),
        RowSet::Bitmap { base, mask } => RowSet::Bitmap {
            base: base - offset,
            mask: mask.clone(),
        },
        RowSet::Runs(runs) => {
            let shifted: Arc<[Range<u64>]> = runs
                .iter()
                .map(|r| (r.start - offset)..(r.end - offset))
                .collect();
            RowSet::Runs(shifted)
        }
        RowSet::Indices(indices) => {
            let shifted: Arc<[u64]> = indices.iter().map(|&r| r - offset).collect();
            RowSet::Indices(shifted)
        }
        RowSet::Roaring(_) => {
            let ranges: Vec<_> = rows
                .to_runs_vec()
                .into_iter()
                .map(|r| (r.start - offset)..(r.end - offset))
                .collect();
            RowSet::from_ranges(ranges)
        }
    }
}

pub(crate) fn narrow_active_rows(active_rows: &RowSet, mask: &Mask, surv: usize) -> RowSet {
    if surv == 0 {
        return RowSet::Empty;
    }
    if surv == mask.len() {
        return active_rows.clone();
    }
    match active_rows {
        RowSet::Range(range)
            if range.end.saturating_sub(range.start)
                == u64::try_from(mask.len()).unwrap_or(u64::MAX) =>
        {
            return RowSet::from_mask(range.start, mask.clone());
        }
        RowSet::Bitmap { base, mask: prev } if prev.true_count() == mask.len() => {
            return RowSet::from_mask(*base, prev.intersect_by_rank(mask));
        }
        _ => {}
    }
    let runs = active_rows.to_runs_vec();
    let mut narrowed = Vec::with_capacity(surv);
    let mut run_idx = 0usize;
    let mut prefix = 0usize;
    for pos in mask.to_bit_buffer().set_indices() {
        while run_idx < runs.len() {
            let r_len = usize::try_from(runs[run_idx].end - runs[run_idx].start).unwrap_or(0);
            if pos < prefix + r_len {
                narrowed.push(runs[run_idx].start + u64::try_from(pos - prefix).unwrap_or(0));
                break;
            }
            prefix += r_len;
            run_idx += 1;
        }
    }
    RowSet::from_indices(narrowed)
}

pub(crate) fn subset_positional_mask(superset: &RowSet, subset: &RowSet) -> Mask {
    let total = usize::try_from(superset.len()).unwrap_or(0);
    if subset.is_empty() || total == 0 {
        return Mask::new_false(total);
    }
    if subset.len() == superset.len() {
        return Mask::new_true(total);
    }
    if let RowSet::Range(range) = superset
        && let Some(mask) = subset.slice_to_mask(range.clone())
    {
        return mask;
    }
    let sub_runs = subset.to_runs_vec();
    let mut sub_idx = 0usize;
    let mut bits = BitBufferMut::with_capacity(total);
    for run in superset.to_runs_vec() {
        for ord in run {
            while sub_idx < sub_runs.len() && sub_runs[sub_idx].end <= ord {
                sub_idx += 1;
            }
            let hit = sub_idx < sub_runs.len() && sub_runs[sub_idx].start <= ord;
            bits.append(hit);
        }
    }
    Mask::from_buffer(bits.freeze())
}

#[expect(clippy::too_many_arguments)]
fn cache_remaining_filter_cols(
    state: &mut LeaseState,
    _runtime: &LeaseRuntime,
    bp: &Blueprint,
    decode_cols: &ColMask,
    root_dtype: Option<&DType>,
    order: &[usize],
    step: usize,
    target_rows: &RowSet,
    full_decoded_cols: Vec<(FieldId, ArrayRef)>,
    filter_mask: Option<&Mask>,
) {
    for (id, full_arr) in full_decoded_cols {
        let slot = bp.slot_for_field_id(id);
        if state.col_cache.get(slot, target_rows).is_some() {
            continue;
        }
        let in_decode = match root_dtype {
            Some(dt) => decode_cols.contains_in_dtype(id, dt),
            None => decode_cols.contains(id),
        };
        let still_needed = in_decode
            || order[step + 1..].iter().any(|&next_c| {
                state.satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                    && bp.conjuncts[next_c].filter_cols.contains(id)
            });
        if !still_needed {
            continue;
        }
        match filter_mask {
            Some(mask) => {
                if let Ok(filtered) = full_arr.filter(mask.clone()) {
                    state.col_cache.insert(slot, target_rows.clone(), filtered);
                }
            }
            None => {
                state.col_cache.insert(slot, target_rows.clone(), full_arr);
            }
        }
    }
}

fn eval_conjunct_mask(
    conjunct: &crate::compile::CompiledConjunct,
    cols: &[(FieldId, ArrayRef)],
    len: usize,
    root_dtype: Option<&DType>,
    is_struct_root: bool,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    if len == 0 {
        return Ok(Mask::new_false(0));
    }
    if cols.is_empty() {
        let dummy = ConstantArray::new(Scalar::null(DType::Null), len).into_array();
        return dummy
            .apply_bound(&conjunct.eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }
    if !is_struct_root {
        return apply_bound_rebound(cols[0].1.clone(), &conjunct.eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }
    if let Some((col_id, col_expr)) = &conjunct.single_col_expr
        && let Some((_, col_arr)) = cols.iter().find(|(id, _)| id == col_id)
    {
        return apply_bound_rebound(col_arr.clone(), col_expr)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }

    let sf_opt = root_dtype.and_then(DType::as_struct_fields_opt);
    let mut names = Vec::with_capacity(cols.len());
    let mut arrays = Vec::with_capacity(cols.len());
    for (id, arr) in cols {
        let fname = sf_opt
            .and_then(|sf| sf.field_name(id.0).cloned())
            .unwrap_or_else(|| format!("c_{}", id.0).into());
        names.push(fname);
        arrays.push(arr.clone());
    }
    let scope = StructArray::try_new(FieldNames::from(names), arrays, len, Validity::NonNullable)?
        .into_array();
    apply_bound_rebound(scope, &conjunct.eval)?
        .execute::<BoolArray>(exec_ctx)?
        .to_mask_fill_null_false(exec_ctx)
}

#[derive(Clone, Debug)]
pub(crate) struct ResolvedFieldPathPlan {
    pub(crate) leaf_plan: Arc<Plan>,
    pub(crate) top_field_id: FieldId,
    pub(crate) any_ancestor_nullable: bool,
    pub(crate) ancestor_validities: Vec<Arc<Plan>>,
}

/// Walks `path` down nested `Plan::Struct`s from `root_plan`, tracking whether any enclosing
/// `Plan::Struct` is nullable and collecting any explicit enclosing `Plan::Struct` validity plans.
pub(crate) fn resolve_path_in_plan(
    root_plan: &Arc<Plan>,
    path: &FieldPath,
) -> VortexResult<Option<ResolvedFieldPathPlan>> {
    if path.parts().is_empty() {
        if matches!(root_plan.as_ref(), Plan::Struct { .. }) {
            return Ok(None);
        }
        return Ok(Some(ResolvedFieldPathPlan {
            leaf_plan: Arc::clone(root_plan),
            top_field_id: FieldId(0),
            any_ancestor_nullable: false,
            ancestor_validities: Vec::new(),
        }));
    }
    let mut cur = Arc::clone(root_plan);
    let mut any_ancestor_nullable = false;
    let mut ancestor_validities = Vec::new();
    let mut top_field_id = None;
    for (hop, part) in path.parts().iter().enumerate() {
        let Field::Name(fname) = part else {
            return Ok(None);
        };
        if hop > 0 {
            while let Plan::Indexed { data, .. } = cur.as_ref() {
                cur = Arc::clone(data);
            }
        }
        let Plan::Struct { fields, .. } = cur.as_ref() else {
            return Ok(None);
        };
        if fields.dtype().is_nullable() {
            any_ancestor_nullable = true;
        }
        if let Some(val_plan) = fields.validity()? {
            any_ancestor_nullable = true;
            ancestor_validities.push(val_plan);
        }
        let Some(sf) = fields.dtype().as_struct_fields_opt() else {
            return Ok(None);
        };
        let Some(idx) = sf.find(fname) else {
            return Ok(None);
        };
        if hop == 0 {
            top_field_id = Some(FieldId(idx));
        }
        let step_masks = FieldMaskOps::from_field_indices(fields.dtype(), &[idx]);
        let Some((_, child)) = fields.fields(&step_masks)?.into_iter().next() else {
            return Ok(None);
        };
        cur = child;
    }
    let Some(top_field_id) = top_field_id else {
        return Ok(None);
    };
    Ok(Some(ResolvedFieldPathPlan {
        leaf_plan: cur,
        top_field_id,
        any_ancestor_nullable,
        ancestor_validities,
    }))
}

/// Walks non-empty `path` down nested `Plan::Struct`s from borrowed `&Plan` (for `unnest.rs`
/// element structs), returning `(leaf_plan, any_ancestor_nullable)`.
pub(crate) fn resolve_path_in_struct_ref(
    root_plan: &Plan,
    path: &FieldPath,
) -> VortexResult<Option<(Arc<Plan>, bool)>> {
    let Some((first, rest)) = path.parts().split_first() else {
        return Ok(None);
    };
    let Field::Name(first_name) = first else {
        return Ok(None);
    };
    let Plan::Struct { fields, .. } = root_plan else {
        return Ok(None);
    };
    let mut any_ancestor_nullable = fields.dtype().is_nullable() || fields.validity()?.is_some();
    let Some(sf) = fields.dtype().as_struct_fields_opt() else {
        return Ok(None);
    };
    let Some(first_idx) = sf.find(first_name) else {
        return Ok(None);
    };
    let first_masks = FieldMaskOps::from_field_indices(fields.dtype(), &[first_idx]);
    let Some((_, mut cur)) = fields.fields(&first_masks)?.into_iter().next() else {
        return Ok(None);
    };
    for part in rest {
        let Field::Name(fname) = part else {
            return Ok(None);
        };
        while let Plan::Indexed { data, .. } = cur.as_ref() {
            cur = Arc::clone(data);
        }
        let Plan::Struct { fields: sub_f, .. } = cur.as_ref() else {
            return Ok(None);
        };
        if sub_f.dtype().is_nullable() || sub_f.validity()?.is_some() {
            any_ancestor_nullable = true;
        }
        let Some(sub_sf) = sub_f.dtype().as_struct_fields_opt() else {
            return Ok(None);
        };
        let Some(idx) = sub_sf.find(fname) else {
            return Ok(None);
        };
        let step_masks = FieldMaskOps::from_field_indices(sub_f.dtype(), &[idx]);
        let Some((_, child)) = sub_f.fields(&step_masks)?.into_iter().next() else {
            return Ok(None);
        };
        cur = child;
    }
    Ok(Some((cur, any_ancestor_nullable)))
}

#[must_use]
pub(crate) fn col_mask_contains_path(
    col_mask: &ColMask,
    path: &FieldPath,
    root_dtype: Option<&DType>,
) -> bool {
    if col_mask.is_empty() {
        return false;
    }
    if col_mask.is_all() {
        return true;
    }
    if let Some(fms) = col_mask.field_masks() {
        if path.parts().is_empty() {
            return !fms.is_empty();
        }
        let mut cur: Vec<FieldMask> = fms.to_vec();
        for part in path.parts() {
            cur = FieldMaskOps::step(&cur, part);
            if cur.is_empty() {
                return false;
            }
        }
        return true;
    }
    let top_id = match (path.parts().first(), root_dtype) {
        (None, _) => FieldId(0),
        (Some(Field::Name(name)), Some(DType::Struct(sf, _))) => {
            let Some(idx) = sf.find(name) else {
                return false;
            };
            FieldId(idx)
        }
        _ => return true,
    };
    col_mask.contains(top_id)
}

fn eval_dict_values_mask(
    conjunct: &CompiledConjunct,
    target_path: &FieldPath,
    values_arr: &ArrayRef,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    if values_arr.is_empty() {
        return Ok(Mask::new_false(0));
    }
    if let Some((fp, leaf_expr)) = &conjunct.single_path_expr
        && fp == target_path
    {
        return apply_bound_rebound(values_arr.clone(), leaf_expr)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx);
    }
    apply_bound_rebound(values_arr.clone(), &conjunct.eval)?
        .execute::<BoolArray>(exec_ctx)?
        .to_mask_fill_null_false(exec_ctx)
}

#[expect(clippy::too_many_arguments)]
fn apply_dict_codes_filter(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    bp: &Blueprint,
    c_idx: usize,
    order: &[usize],
    step: usize,
    active_rows: &mut RowSet,
    target_path: &FieldPath,
    top_col: FieldId,
    ancestor_validities: &[Arc<Plan>],
    codes_plan: &Plan,
    share_id: ShareId,
    cached: CachedDictFilter,
    bufs: &ReadBuffers,
    root_dtype: Option<&DType>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let codes_arr = decode_column_plan(state, runtime, codes_plan, active_rows, bufs, exec_ctx)?;
    let len = codes_arr.len();
    let val_bools = if let Some(gens) = &runtime.conjunct_dyn_gens
        && let Some(Some(cur_gen)) = gens.get(c_idx)
        && *cur_gen != cached.dyn_gen
    {
        let fresh_mask =
            eval_dict_values_mask(&bp.conjuncts[c_idx], target_path, &cached.values_arr, exec_ctx)?;
        BoolArray::new(fresh_mask.to_bit_buffer(), Validity::NonNullable).into_array()
    } else {
        cached.val_bools
    };
    let row_bools = DictArray::try_new(codes_arr.clone(), val_bools)?.into_array();
    let mut mask = row_bools
        .execute::<BoolArray>(exec_ctx)?
        .to_mask_fill_null_false(exec_ctx)?;
    for val_plan in ancestor_validities {
        let anc_arr = decode_column_plan(state, runtime, val_plan, active_rows, bufs, exec_ctx)?;
        let anc_mask = anc_arr
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        mask = Mask::from_buffer(&mask.to_bit_buffer() & &anc_mask.to_bit_buffer());
    }
    let surv = mask.true_count();
    let sel_ppm = (surv * 1_000_000)
        .checked_div(len)
        .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
    runtime.record_conjunct_ewma(c_idx, 1_000, sel_ppm);
    if surv == 0 {
        return Ok(false);
    }
    let decode_cols = bp.masks.decode_cols(bp.is_aggregate());
    let in_decode = col_mask_contains_path(decode_cols, target_path, root_dtype);
    let still_needed = in_decode
        || order[step + 1..].iter().any(|&next_c| {
            state.satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                && col_mask_contains_path(&bp.conjuncts[next_c].filter_cols, target_path, root_dtype)
        });
    let canon_col = bp.should_canonicalize_dict_path(target_path);
    let target_slot_opt = if target_path.parts().len() <= 1 {
        Some(bp.slot_for_field_id(top_col))
    } else {
        bp.slot_for_path(target_path)
    };
    if surv < len {
        let prev_rows = active_rows.clone();
        *active_rows = narrow_active_rows(&prev_rows, &mask, surv);
        state.col_cache.narrow_rows(&prev_rows, active_rows, &mask);
        if still_needed && let Some(target_slot) = target_slot_opt {
            let filtered_codes = codes_arr.filter(mask)?;
            let mut values_arr = cached.values_arr;
            if in_decode
                && canon_col
                && !values_arr.is_canonical()
                && !CanonicalSlots::should_sparse_take(filtered_codes.len(), values_arr.len())
            {
                values_arr = runtime.canonical_slots.get_or_insert_with(
                    share_id,
                    &values_arr,
                    |v| {
                        v.clone()
                            .execute::<Canonical>(exec_ctx)
                            .map(IntoArray::into_array)
                    },
                )?;
            }
            let filtered_dict = DictArray::try_new(filtered_codes, values_arr)?.into_array();
            state
                .col_cache
                .insert(target_slot, active_rows.clone(), filtered_dict);
        }
    } else if still_needed && let Some(target_slot) = target_slot_opt {
        let mut values_arr = cached.values_arr;
        if in_decode
            && canon_col
            && !values_arr.is_canonical()
            && !CanonicalSlots::should_sparse_take(codes_arr.len(), values_arr.len())
        {
            values_arr = runtime.canonical_slots.get_or_insert_with(
                share_id,
                &values_arr,
                |v| {
                    v.clone()
                        .execute::<Canonical>(exec_ctx)
                        .map(IntoArray::into_array)
                },
            )?;
        }
        let full_dict = DictArray::try_new(codes_arr, values_arr)?.into_array();
        state
            .col_cache
            .insert(target_slot, active_rows.clone(), full_dict);
    }
    Ok(true)
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn resolve_ready_lists(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    masks: &[FieldMask],
    is_root: bool,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    if masks.is_empty() || rows.is_empty() || !dtype_contains_list(plan.dtype()) {
        return Ok(false);
    }
    match plan {
        Plan::Leaf(_) | Plan::Nested(_) | Plan::Lazy(_) => Ok(false),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            resolve_ready_lists(state, runtime, data, rows, masks, is_root, bufs, exec_ctx)
        }
        Plan::Struct { fields, .. } => {
            let sf_opt = fields.dtype().as_struct_fields_opt();
            let mut resolved_any = false;
            for (idx, child) in fields.fields(masks)? {
                let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                    Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                    None => vec![FieldMask::All],
                };
                let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                if is_root && is_full_child {
                    let slot = runtime.blueprint.slot_for_field_id(FieldId(idx));
                    if state.col_cache.get(slot, rows).is_some() {
                        continue;
                    }
                }
                if resolve_ready_lists(
                    state,
                    runtime,
                    &child,
                    rows,
                    &child_masks,
                    false,
                    bufs,
                    exec_ctx,
                )? {
                    resolved_any = true;
                }
            }
            Ok(resolved_any)
        }
        Plan::Sequence(seq) => {
            let Some(bounds) = rows.bounds() else {
                return Ok(false);
            };
            let mut resolved_any = false;
            let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
            for i in start_idx..seq.len() {
                let cr = seq.child_row_range(i);
                if cr.start >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                if !shifted.is_empty() {
                    let child = seq.materialize(i, None)?;
                    if resolve_ready_lists(
                        state, runtime, &child, &shifted, masks, is_root, bufs, exec_ctx,
                    )? {
                        resolved_any = true;
                    }
                }
            }
            Ok(resolved_any)
        }
        Plan::Concat { children, .. } => {
            if children.len() == 1 {
                return resolve_ready_lists(
                    state,
                    runtime,
                    &children[0],
                    rows,
                    masks,
                    is_root,
                    bufs,
                    exec_ctx,
                );
            }
            let Some(bounds) = rows.bounds() else {
                return Ok(false);
            };
            let mut offset = 0_u64;
            let mut resolved_any = false;
            for child in children {
                let child_len = child.row_count();
                let end = offset.saturating_add(child_len);
                if end <= bounds.start {
                    offset = end;
                    continue;
                }
                if offset >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                if !shifted.is_empty()
                    && resolve_ready_lists(
                        state, runtime, child, &shifted, masks, is_root, bufs, exec_ctx,
                    )?
                {
                    resolved_any = true;
                }
                offset = end;
            }
            Ok(resolved_any)
        }
        Plan::Dict { codes, values, .. } => {
            let mut resolved_any = resolve_ready_lists(
                state,
                runtime,
                codes,
                rows,
                &[FieldMask::All],
                false,
                bufs,
                exec_ctx,
            )?;
            let val_rows = RowSet::from_range(0..values.row_count());
            if resolve_ready_lists(
                state, runtime, values, &val_rows, masks, false, bufs, exec_ctx,
            )? {
                resolved_any = true;
            }
            Ok(resolved_any)
        }
        Plan::List {
            row_count,
            dtype,
            offsets,
            elements,
            validity,
        } => {
            let Some(bounds) = rows.bounds() else {
                return Ok(false);
            };
            let lo = bounds.start.min(*row_count);
            let hi = bounds.end.min(*row_count);
            if lo >= hi {
                return Ok(false);
            }
            let ptr = Arc::as_ptr(offsets) as usize;
            if let Some(existing) = state.get_resolved_list(ptr, rows) {
                if existing.elem_rows.is_empty() {
                    return Ok(false);
                }
                let elem_rows = existing.elem_rows.clone();
                let elem_masks = step_list_element_masks(masks);
                return resolve_ready_lists(
                    state,
                    runtime,
                    elements,
                    &elem_rows,
                    &elem_masks,
                    false,
                    bufs,
                    exec_ctx,
                );
            }

            let offsets_rows = RowSet::from_range(lo..(hi + 1));
            let mut offset_reqs = Vec::new();
            state.collect_reads_with_masks(
                &runtime.blueprint,
                offsets,
                &offsets_rows,
                &[FieldMask::All],
                false,
                &mut offset_reqs,
            )?;
            if let Some(val_plan) = validity {
                let val_rows = RowSet::from_range(lo..hi);
                state.collect_reads_with_masks(
                    &runtime.blueprint,
                    val_plan,
                    &val_rows,
                    &[FieldMask::All],
                    false,
                    &mut offset_reqs,
                )?;
            }
            if offset_reqs.iter().any(|r| bufs.get_request(r).is_none()) {
                return Ok(false);
            }
            let offsets_raw = decode_plan_with_masks(
                state,
                runtime,
                offsets,
                &offsets_rows,
                bufs,
                &[FieldMask::All],
                false,
                false,
                exec_ctx,
            )?;
            let raw_validity = match (validity, dtype.nullability()) {
                (Some(val_plan), _) => {
                    let val_rows = RowSet::from_range(lo..hi);
                    Validity::Array(decode_plan_with_masks(
                        state,
                        runtime,
                        val_plan,
                        &val_rows,
                        bufs,
                        &[FieldMask::All],
                        false,
                        false,
                        exec_ctx,
                    )?)
                }
                (None, Nullability::Nullable) => Validity::AllValid,
                (None, Nullability::NonNullable) => Validity::NonNullable,
            };

            let dense_span = hi.saturating_sub(lo);
            let resolved = if offsets_raw.is_empty() {
                ResolvedListOffsets {
                    elem_rows: RowSet::empty(),
                    offsets: offsets_raw,
                    validity: raw_validity,
                }
            } else if rows.len() < dense_span {
                let offsets_u64 = offsets_raw
                    .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                    .execute::<PrimitiveArray>(exec_ctx)?;
                let offsets_slice = offsets_u64.as_slice::<u64>();
                let mut elem_runs: Vec<Range<u64>> = Vec::new();
                let mut new_offsets: Vec<u64> =
                    Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0).saturating_add(1));
                let mut cur_off = 0u64;
                new_offsets.push(0);

                for run in rows.to_runs_vec() {
                    let r_lo = run.start.max(lo);
                    let r_hi = run.end.min(hi);
                    if r_lo >= r_hi {
                        continue;
                    }
                    let rel_lo = usize::try_from(r_lo - lo).unwrap_or(0);
                    let rel_hi = usize::try_from(r_hi - lo).unwrap_or(0);
                    let e_start = offsets_slice[rel_lo];
                    let e_end = offsets_slice[rel_hi];
                    if e_start < e_end {
                        if let Some(last) = elem_runs.last_mut()
                            && last.end == e_start
                        {
                            last.end = e_end;
                        } else {
                            elem_runs.push(e_start..e_end);
                        }
                    }
                    for idx in rel_lo..rel_hi {
                        let len = offsets_slice[idx + 1].saturating_sub(offsets_slice[idx]);
                        cur_off = cur_off.saturating_add(len);
                        new_offsets.push(cur_off);
                    }
                }

                let filtered_validity = match raw_validity {
                    Validity::Array(v_arr) => {
                        if let Some(sub_mask) = rows.slice_to_mask(lo..hi)
                            && !sub_mask.all_true()
                        {
                            Validity::Array(v_arr.filter(sub_mask)?)
                        } else {
                            Validity::Array(v_arr)
                        }
                    }
                    other => other,
                };
                let offsets_arr = PrimitiveArray::from_iter(new_offsets)
                    .into_array()
                    .cast(offsets_raw.dtype().clone())?;
                ResolvedListOffsets {
                    elem_rows: if elem_runs.is_empty() {
                        RowSet::empty()
                    } else {
                        RowSet::from_ranges(elem_runs)
                    },
                    offsets: offsets_arr,
                    validity: filtered_validity,
                }
            } else {
                let elem_start = offsets_raw
                    .execute_scalar(0, exec_ctx)?
                    .as_primitive()
                    .as_::<u64>()
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("list start offset does not fit in u64")
                    })?;
                let elem_end = offsets_raw
                    .execute_scalar(offsets_raw.len() - 1, exec_ctx)?
                    .as_primitive()
                    .as_::<u64>()
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("list end offset does not fit in u64")
                    })?;
                let rebased_offsets = if elem_start == 0 {
                    offsets_raw
                } else {
                    let sub = ConstantArray::new(elem_start, offsets_raw.len())
                        .into_array()
                        .cast(offsets_raw.dtype().clone())?;
                    offsets_raw.numeric(sub, NumericOperator::Sub)?
                };
                ResolvedListOffsets {
                    elem_rows: if elem_start < elem_end {
                        RowSet::from_range(elem_start..elem_end)
                    } else {
                        RowSet::empty()
                    },
                    offsets: rebased_offsets,
                    validity: raw_validity,
                }
            };

            state.insert_resolved_list(ptr, rows.clone(), resolved);
            Ok(true)
        }
    }
}

fn apply_residual_filters_to_decoded(
    state: &LeaseState,
    runtime: &LeaseRuntime,
    decoded: &mut ArrayRef,
    live_rows: &mut RowSet,
    _root_dtype: Option<&DType>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let mut cur_rows = live_rows.clone();
    for (c_idx, conj) in runtime.blueprint.conjuncts.iter().enumerate() {
        if state
            .satisfaction
            .get(c_idx)
            .is_some_and(ConjunctSatisfaction::is_all)
        {
            continue;
        }
        let len = decoded.len();
        if len == 0 {
            return Ok(false);
        }
        let eval_mask = apply_bound_rebound(decoded.clone(), &conj.eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        let final_mask = match state.satisfaction.get(c_idx) {
            Some(ConjunctSatisfaction::Partial(sat_rs)) => {
                let sat_inter = cur_rows.intersect(sat_rs);
                if sat_inter.is_empty() {
                    eval_mask
                } else {
                    let sat_pos = subset_positional_mask(&cur_rows, &sat_inter);
                    Mask::from_buffer(&eval_mask.to_bit_buffer() | &sat_pos.to_bit_buffer())
                }
            }
            _ => eval_mask,
        };
        let surv = final_mask.true_count();
        let sel_ppm = (surv * 1_000_000)
            .checked_div(len)
            .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
        runtime.record_conjunct_ewma(c_idx, 1_000, sel_ppm);
        if surv == 0 {
            return Ok(false);
        }
        if surv < len {
            *decoded = decoded.filter(final_mask.clone())?;
            cur_rows = narrow_active_rows(&cur_rows, &final_mask, surv);
        }
    }

    *live_rows = cur_rows;
    Ok(!decoded.is_empty())
}

fn execute_decode_lease(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<DecodedOutput> {
    let residual = runtime.needs_residual_filter(state);
    let root_dtype = plan_dtype(&state.lease.plan).cloned();
    let plan = Arc::clone(&state.lease.plan);
    let live_rows_orig = state.lease.live_rows.clone();

    if runtime.blueprint.is_aggregate() {
        let agg_cols = runtime.blueprint.masks.agg_cols.clone();
        if !residual && agg_cols.is_empty() {
            return Ok(DecodedOutput::AggregateRows(live_rows_orig.len()));
        }
        let needed = if residual {
            runtime.blueprint.masks.total_cols.clone()
        } else {
            agg_cols.clone()
        };
        let slot0 = runtime.blueprint.slot_for_field_id(FieldId(0));
        let mut agg_arr = if !residual
            && (peel_dict_plan(&plan).is_some() || matches!(plan.as_ref(), Plan::Leaf(_)))
            && let Some(cached) = state.col_cache.get(slot0, &live_rows_orig)
        {
            cached.clone()
        } else {
            decode_plan_with_cols(
                state,
                runtime,
                &plan,
                &live_rows_orig,
                bufs,
                &needed,
                exec_ctx,
            )?
        };
        if residual
            && !apply_residual_filters_to_decoded(
                state,
                runtime,
                &mut agg_arr,
                &mut live_rows_orig.clone(),
                root_dtype.as_ref(),
                exec_ctx,
            )?
        {
            return Ok(DecodedOutput::Empty);
        }
        if agg_cols.is_empty() {
            return Ok(DecodedOutput::AggregateRows(
                u64::try_from(agg_arr.len()).unwrap_or(0),
            ));
        }
        return Ok(DecodedOutput::AggregateBatch(agg_arr));
    }

    let slot0 = runtime.blueprint.slot_for_field_id(FieldId(0));
    let mut decoded = if !residual
        && runtime.blueprint.masks.project_cols.is_empty()
        && !matches!(plan.as_ref(), Plan::Struct { .. })
    {
        let row_len = usize::try_from(live_rows_orig.len()).unwrap_or(0);
        StructArray::try_new(
            FieldNames::empty(),
            Vec::new(),
            row_len,
            Validity::NonNullable,
        )?
        .into_array()
    } else if !residual
        && (peel_dict_plan(&plan).is_some() || matches!(plan.as_ref(), Plan::Leaf(_)))
        && let Some(cached) = state.col_cache.get(slot0, &live_rows_orig)
    {
        cached.clone()
    } else if residual {
        let needed = runtime.blueprint.masks.total_cols.clone();
        decode_plan_with_cols(
            state,
            runtime,
            &plan,
            &live_rows_orig,
            bufs,
            &needed,
            exec_ctx,
        )?
    } else {
        let proj = runtime.blueprint.masks.project_cols.clone();
        decode_plan_with_cols(
            state,
            runtime,
            &plan,
            &live_rows_orig,
            bufs,
            &proj,
            exec_ctx,
        )?
    };

    let mut live_rows = live_rows_orig;
    if residual
        && !apply_residual_filters_to_decoded(
            state,
            runtime,
            &mut decoded,
            &mut live_rows,
            root_dtype.as_ref(),
            exec_ctx,
        )?
    {
        return Ok(DecodedOutput::Empty);
    }

    match runtime.blueprint.emit.clone() {
        crate::plan::Emit::Project(proj_expr) => {
            let arr = if is_direct_projection(&proj_expr, decoded.dtype()) {
                decoded
            } else if expr_contains_row_idx(&proj_expr) {
                let base = runtime
                    .row_idx_offset
                    .saturating_add(state.lease.row_range.start);
                let mut row_ids = Vec::with_capacity(decoded.len());
                for run in live_rows.to_runs_vec() {
                    for r in run {
                        row_ids.push(base.saturating_add(r));
                    }
                }
                let row_ids_arr = PrimitiveArray::from_iter(row_ids).into_array();
                let rebound = rebind_bound_expr(&proj_expr, decoded.dtype())?;
                let applied = if runtime.blueprint.has_dict_projection_pushdown() {
                    eval_expr_with_dict_pushdown(
                        &rebound,
                        &decoded,
                        Some(&row_ids_arr),
                        runtime,
                        exec_ctx,
                    )?
                } else {
                    apply_bound_with_row_idx(&rebound, &decoded, &row_ids_arr)?
                };
                execute_projected_array(applied, exec_ctx)?
            } else if runtime.blueprint.has_dict_projection_pushdown() {
                let rebound = rebind_bound_expr(&proj_expr, decoded.dtype())?;
                let applied =
                    eval_expr_with_dict_pushdown(&rebound, &decoded, None, runtime, exec_ctx)?;
                execute_projected_array(applied, exec_ctx)?
            } else {
                let applied = apply_bound_rebound(decoded, &proj_expr)?;
                execute_projected_array(applied, exec_ctx)?
            };
            Ok(DecodedOutput::Project(arr))
        }
        crate::plan::Emit::GroupBy { keys, aggs } => {
            let partial = super::group_by::eval_group_by_chunk(&decoded, &keys, &aggs, exec_ctx)?;
            if partial.is_empty() {
                Ok(DecodedOutput::Empty)
            } else {
                Ok(DecodedOutput::Project(partial))
            }
        }
        crate::plan::Emit::Unnest(_) => {
            super::unnest::execute_unnest_on_decoded_batch(decoded, runtime, exec_ctx)
        }
        crate::plan::Emit::Aggregate(_) => {
            vortex_error::vortex_bail!("Unexpected Emit::Aggregate in non-aggregate decode_lease")
        }
    }
}

fn is_direct_projection(proj_expr: &BoundExpression, decoded_dtype: &DType) -> bool {
    if proj_expr.is_root() {
        return true;
    }
    if let Some(FieldSelection::Include(_)) = proj_expr.as_opt::<Select>()
        && proj_expr.children().len() == 1
        && proj_expr.child(0).is_root()
        && decoded_dtype == proj_expr.dtype()
    {
        return true;
    }
    false
}

fn contains_scalar_fn(arr: &ArrayRef) -> bool {
    if arr.is::<AnyScalarFn>() {
        return true;
    }
    arr.children().iter().any(contains_scalar_fn)
}

struct NonScalarFn;

impl vortex_array::matcher::Matcher for NonScalarFn {
    type Match<'a> = &'a ArrayRef;

    #[inline]
    fn matches(array: &ArrayRef) -> bool {
        !array.is::<AnyScalarFn>()
    }

    #[inline]
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        (!array.is::<AnyScalarFn>()).then_some(array)
    }
}

pub(super) fn execute_projected_array(arr: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    let arr = if arr.is::<AnyScalarFn>() {
        // When `ListTransform` wraps a child `ScalarFn` (e.g. `GetItem("lineitem_data", batch)`),
        // evaluate that child to a non-`ScalarFn` array first so `ListTransform::execute` sees
        // `ListArray` directly (`try_downcast::<List>()` == `Ok`) instead of falling back to
        // `execute::<ListViewArray>()`, and stop execution at `NonScalarFn` rather than `Columnar`
        // (`AnyCanonical`) so `ListArray` is not eagerly converted into `ListViewArray`.
        let stepped = if let Some(sf) = arr.as_opt::<vortex_array::arrays::ScalarFn>()
            && sf
                .scalar_fn()
                .is::<vortex_functions::list_transform::ListTransform>()
            && sf.child_count() == 1
            && sf.child_at(0).is::<AnyScalarFn>()
        {
            let child0 = execute_projected_array(sf.child_at(0).clone(), ctx)?;
            let fn_ref = sf.scalar_fn().clone();
            Some(vortex_array::arrays::ScalarFnArray::try_new(fn_ref, vec![child0])?.into_array())
        } else {
            None
        };
        stepped.unwrap_or(arr).execute_until::<NonScalarFn>(ctx)?
    } else {
        arr
    };
    if !contains_scalar_fn(&arr) {
        return Ok(arr);
    }
    if let Some(st) = arr.as_opt::<vortex_array::arrays::Struct>() {
        let nfields = st.struct_fields().nfields();
        let names = st.names().clone();
        let len = arr.len();
        let validity = st.struct_validity();
        let mut new_fields = Vec::with_capacity(nfields);
        for i in 0..nfields {
            new_fields.push(execute_projected_array(st.unmasked_field(i).clone(), ctx)?);
        }
        return Ok(StructArray::try_new(names, new_fields, len, validity)?.into_array());
    }
    if let Some(dict) = arr.as_opt::<vortex_array::arrays::Dict>() {
        let codes = execute_projected_array(dict.codes().clone(), ctx)?;
        let values = execute_projected_array(dict.values().clone(), ctx)?;
        return Ok(DictArray::try_new(codes, values)?.into_array());
    }
    if let Some(re) = arr.as_opt::<vortex_array::arrays::RunEnd>() {
        let ends = execute_projected_array(re.ends().clone(), ctx)?;
        let values = execute_projected_array(re.values().clone(), ctx)?;
        if ends.len() == re.ends().len() && values.len() == re.values().len() {
            // SAFETY: `ends`, `offset`, and `len` come from a valid `RunEndArray`, and `values.len()`
            // is preserved by element-wise projection.
            return Ok(
                unsafe { RunEnd::new_unchecked(ends, values, re.offset(), re.len()) }.into_array(),
            );
        }
        return RunEnd::try_new(ends, values, ctx).map(IntoArray::into_array);
    }
    if let Some(list) = arr.as_opt::<vortex_array::arrays::List>() {
        let elements = execute_projected_array(list.elements().clone(), ctx)?;
        let offsets = execute_projected_array(list.offsets().clone(), ctx)?;
        let validity = list.list_validity();
        if ArrayRef::ptr_eq(&offsets, list.offsets()) && elements.len() == list.elements().len() {
            // SAFETY: `offsets` and `validity` come from a valid `ListArray`, and `elements.len()`
            // is preserved by element-wise projection.
            return Ok(unsafe { ListArray::new_unchecked(elements, offsets, validity) }.into_array());
        }
        return Ok(ListArray::try_new(elements, offsets, validity, ctx)?.into_array());
    }
    if let Some(view) = arr.as_opt::<vortex_array::arrays::ListView>() {
        let elements = execute_projected_array(view.elements().clone(), ctx)?;
        let offsets = execute_projected_array(view.offsets().clone(), ctx)?;
        let sizes = execute_projected_array(view.sizes().clone(), ctx)?;
        let validity = view.listview_validity();
        let zctl = view.is_zero_copy_to_list();
        if ArrayRef::ptr_eq(&offsets, view.offsets())
            && ArrayRef::ptr_eq(&sizes, view.sizes())
            && elements.len() == view.elements().len()
        {
            // SAFETY: `offsets`, `sizes`, `validity`, and `is_zero_copy_to_list` come from a
            // valid `ListViewArray`, and `elements.len()` is preserved.
            return Ok(unsafe {
                ListViewArray::new_unchecked(elements, offsets, sizes, validity)
                    .with_zero_copy_to_list(zctl)
            }
            .into_array());
        }
        return Ok(ListViewArray::try_new(elements, offsets, sizes, validity, ctx)?.into_array());
    }
    if let Some(fsl) = arr.as_opt::<vortex_array::arrays::FixedSizeList>() {
        let elements = execute_projected_array(fsl.elements().clone(), ctx)?;
        let list_size = fsl.list_size();
        let validity = fsl.fixed_size_list_validity();
        let len = arr.len();
        return Ok(FixedSizeListArray::try_new(elements, list_size, validity, len)?.into_array());
    }
    Ok(arr.execute::<Canonical>(ctx)?.into_array())
}

pub(super) fn expr_contains_row_idx(expr: &BoundExpression) -> bool {
    if expr
        .as_scalar()
        .is_some_and(|sf| sf.id().as_ref() == "vortex.row_idx")
    {
        return true;
    }
    expr.children().iter().any(expr_contains_row_idx)
}

pub(super) fn apply_bound_with_row_idx(
    expr: &BoundExpression,
    decoded: &ArrayRef,
    row_ids: &ArrayRef,
) -> VortexResult<ArrayRef> {
    if expr
        .as_scalar()
        .is_some_and(|sf| sf.id().as_ref() == "vortex.row_idx")
    {
        return Ok(row_ids.clone());
    }
    if !expr_contains_row_idx(expr) {
        return decoded.clone().apply_bound(expr);
    }
    if let Some(sf) = expr.as_scalar() {
        let mut children = Vec::with_capacity(expr.children().len());
        for child in expr.children() {
            children.push(apply_bound_with_row_idx(child, decoded, row_ids)?);
        }
        return Ok(
            vortex_array::arrays::ScalarFnArray::try_new(sf.clone(), children)?.into_array(),
        );
    }
    decoded.clone().apply_bound(expr)
}

fn decode_column_plan(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    decode_plan_with_masks(
        state,
        runtime,
        plan,
        rows,
        bufs,
        &[FieldMask::All],
        false,
        false,
        exec_ctx,
    )
}

fn try_resolve_dict_target(
    node: &BoundExpression,
    decoded: &ArrayRef,
) -> Option<(ArrayRef, BoundExpression)> {
    let (fp, leaf_expr) = DictPushdownCompiler::rewrite_single_field_path(node)?;
    let mut cur = decoded.clone();
    for (idx_in_path, part) in fp.parts().iter().enumerate() {
        if cur.is::<vortex_array::arrays::Dict>() {
            let mut sub_expr = BoundExpression::new_root(cur.dtype().clone());
            for rem in &fp.parts()[idx_in_path..] {
                let Field::Name(fname) = rem else {
                    return None;
                };
                sub_expr = BoundExpression::try_new(GetItem.bind(fname.clone()), [sub_expr]).ok()?;
            }
            let rewrapped = leaf_expr
                .transform_down(|n| {
                    if n.is_root() {
                        return Ok(Transformed::yes(sub_expr.clone()));
                    }
                    Ok(Transformed::no(n))
                })
                .ok()?
                .into_inner();
            return Some((cur, rewrapped));
        }
        let Field::Name(fname) = part else {
            return None;
        };
        let st = cur.as_opt::<vortex_array::arrays::Struct>()?;
        if cur.dtype().is_nullable()
            && !matches!(
                st.struct_validity(),
                Validity::NonNullable | Validity::AllValid
            )
        {
            return None;
        }
        cur = st.unmasked_field_by_name(fname).ok()?.clone();
    }
    Some((cur, leaf_expr))
}

fn subtree_has_dict_pushdown(node: &BoundExpression, decoded: &ArrayRef) -> bool {
    if let Some((target_arr, col_expr)) = try_resolve_dict_target(node, decoded)
        && let Some(dict) = target_arr.as_opt::<vortex_array::arrays::Dict>()
        && Blueprint::is_dict_pushable_col_expr(&col_expr, dict.codes().dtype().is_nullable())
    {
        return true;
    }
    node.children()
        .iter()
        .any(|c| subtree_has_dict_pushdown(c, decoded))
}

pub(super) fn eval_expr_with_dict_pushdown(
    node: &BoundExpression,
    decoded: &ArrayRef,
    row_ids: Option<&ArrayRef>,
    runtime: &LeaseRuntime,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let Some((target_arr, col_expr)) = try_resolve_dict_target(node, decoded)
        && let Some(dict) = target_arr.as_opt::<vortex_array::arrays::Dict>()
        && Blueprint::is_dict_pushable_col_expr(&col_expr, dict.codes().dtype().is_nullable())
    {
        let mut eval_values =
            runtime
                .canonical_slots
                .eval_or_insert_with(dict.values(), &col_expr, |raw_vals| {
                    let applied = apply_bound_rebound(raw_vals.clone(), &col_expr)?;
                    execute_projected_array(applied, exec_ctx)
                })?;
        if node.dtype().is_nullable()
            && !eval_values.dtype().is_nullable()
            && !dict.codes().dtype().is_nullable()
        {
            eval_values = execute_projected_array(
                eval_values.cast(eval_values.dtype().as_nullable())?,
                exec_ctx,
            )?;
        }
        let mut out_dict_arr = DictArray::try_new(dict.codes().clone(), eval_values)?;
        if dict.has_all_values_referenced() {
            // SAFETY: evaluating a per-entry scalar expression preserves 1-to-1 value indexing.
            out_dict_arr = unsafe { out_dict_arr.set_all_values_referenced(true) };
        }
        let mut out_dict = out_dict_arr.into_array();
        if out_dict.dtype() != node.dtype() && out_dict.dtype().eq_ignore_nullability(node.dtype())
        {
            out_dict = out_dict.cast(node.dtype().clone())?;
        }
        return Ok(out_dict);
    }

    if !subtree_has_dict_pushdown(node, decoded) {
        return match row_ids {
            Some(rids) => apply_bound_with_row_idx(node, decoded, rids),
            None => decoded.clone().apply_bound(node),
        };
    }

    if let Some(rids) = row_ids
        && node
            .as_scalar()
            .is_some_and(|sf| sf.id().as_ref() == "vortex.row_idx")
    {
        return Ok(rids.clone());
    }

    if let Some(sf) = node.as_scalar() {
        let mut children = Vec::with_capacity(node.children().len());
        for child in node.children() {
            children.push(eval_expr_with_dict_pushdown(
                child, decoded, row_ids, runtime, exec_ctx,
            )?);
        }
        return Ok(
            vortex_array::arrays::ScalarFnArray::try_new(sf.clone(), children)?.into_array(),
        );
    }

    match row_ids {
        Some(rids) => apply_bound_with_row_idx(node, decoded, rids),
        None => decoded.clone().apply_bound(node),
    }
}

fn decode_plan_with_cols(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    bufs: &ReadBuffers,
    project_cols: &ColMask,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let masks = masks_for_plan(plan, project_cols);
    let root_path = FieldPath::root();
    decode_plan_with_path(
        state,
        runtime,
        plan,
        rows,
        bufs,
        &masks,
        Some(&root_path),
        true,
        exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(super) fn decode_plan_with_masks(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    bufs: &ReadBuffers,
    masks: &[FieldMask],
    is_root: bool,
    canonicalize_dict_values: bool,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let root_path = FieldPath::root();
    decode_plan_with_path(
        state,
        runtime,
        plan,
        rows,
        bufs,
        masks,
        is_root.then_some(&root_path),
        canonicalize_dict_values,
        exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(super) fn decode_plan_with_path(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    rows: &RowSet,
    bufs: &ReadBuffers,
    masks: &[FieldMask],
    cur_path: Option<&FieldPath>,
    allow_canonicalize: bool,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let is_root = cur_path.is_some_and(FieldPath::is_root);
    match plan {
        Plan::Leaf(leaf) => {
            let mut cx = EvalCx::new(&runtime.canonical_slots, &mut state.col_cache);
            leaf.decode(rows, bufs, &mut cx)
        }
        Plan::Struct { fields, .. } => {
            let projected = fields.fields(masks)?;
            let mut names = Vec::with_capacity(projected.len());
            let mut cols = Vec::with_capacity(projected.len());
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in projected {
                let name = sf_opt
                    .and_then(|sf| sf.field_name(idx).cloned())
                    .unwrap_or_else(|| format!("c_{idx}").into());
                let child_masks = FieldMaskOps::step(masks, &Field::Name(name.clone()));
                let child_path = cur_path.map(|p| p.clone().push(Field::Name(name.clone())));
                let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                let top_slot = runtime.blueprint.slot_for_field_id(FieldId(idx));
                let cached_slot = if is_root {
                    Some(top_slot)
                } else {
                    child_path
                        .as_ref()
                        .and_then(|cp| runtime.blueprint.slot_for_path(cp))
                };
                names.push(name);
                if is_full_child
                    && let Some(slot) = cached_slot
                    && let Some(cached) = state.col_cache.get(slot, rows)
                {
                    cols.push(cached.clone());
                } else {
                    let arr = decode_plan_with_path(
                        state,
                        runtime,
                        &child,
                        rows,
                        bufs,
                        &child_masks,
                        child_path.as_ref(),
                        allow_canonicalize,
                        exec_ctx,
                    )?;
                    if is_root && is_full_child {
                        state.col_cache.insert(top_slot, rows.clone(), arr.clone());
                    }
                    cols.push(arr);
                }
            }
            let len = cols
                .first()
                .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
            let validity = if let Some(val_plan) = fields.validity()? {
                let val_arr = decode_plan_with_path(
                    state,
                    runtime,
                    &val_plan,
                    rows,
                    bufs,
                    &[FieldMask::All],
                    None,
                    false,
                    exec_ctx,
                )?;
                let bool_arr = val_arr.execute::<BoolArray>(exec_ctx)?;
                Validity::from(bool_arr.to_bit_buffer())
            } else if fields.dtype().is_nullable() {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            let field_names: FieldNames = names.into_iter().collect();
            Ok(StructArray::try_new(field_names, cols, len, validity)?.into_array())
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => decode_plan_with_path(
            state,
            runtime,
            data,
            rows,
            bufs,
            masks,
            cur_path,
            allow_canonicalize,
            exec_ctx,
        ),
        Plan::Sequence(seq) => {
            let Some(bounds) = rows.bounds() else {
                let out_dtype = FieldMaskOps::project_dtype(seq.dtype(), masks);
                return Canonical::try_empty(&out_dtype).map(IntoArray::into_array);
            };
            let mut chunks = Vec::new();
            let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
            for i in start_idx..seq.len() {
                let cr = seq.child_row_range(i);
                if cr.start >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(rows, &bounds, cr.start, cr.end);
                if !shifted.is_empty() {
                    if is_root {
                        state.col_cache.clear();
                    }
                    let child = seq.materialize(i, None)?;
                    chunks.push(decode_plan_with_path(
                        state,
                        runtime,
                        &child,
                        &shifted,
                        bufs,
                        masks,
                        cur_path,
                        allow_canonicalize,
                        exec_ctx,
                    )?);
                    if is_root {
                        state.col_cache.clear();
                    }
                }
            }
            if chunks.len() == 1 {
                return Ok(chunks.remove(0));
            }
            let out_dtype = match chunks.first() {
                Some(first) => first.dtype().clone(),
                None => FieldMaskOps::project_dtype(seq.dtype(), masks),
            };
            Ok(ChunkedArray::try_new(chunks, out_dtype)?.into_array())
        }
        Plan::Concat {
            children, dtype, ..
        } => {
            if children.len() == 1 {
                return decode_plan_with_path(
                    state,
                    runtime,
                    &children[0],
                    rows,
                    bufs,
                    masks,
                    cur_path,
                    allow_canonicalize,
                    exec_ctx,
                );
            }
            let Some(bounds) = rows.bounds() else {
                let out_dtype = FieldMaskOps::project_dtype(dtype, masks);
                return Canonical::try_empty(&out_dtype).map(IntoArray::into_array);
            };
            let mut chunks = Vec::new();
            let mut offset = 0_u64;
            for child in children {
                let child_len = child.row_count();
                let end = offset.saturating_add(child_len);
                if end <= bounds.start {
                    offset = end;
                    continue;
                }
                if offset >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(rows, &bounds, offset, end);
                if !shifted.is_empty() {
                    if is_root {
                        state.col_cache.clear();
                    }
                    chunks.push(decode_plan_with_path(
                        state,
                        runtime,
                        child,
                        &shifted,
                        bufs,
                        masks,
                        cur_path,
                        allow_canonicalize,
                        exec_ctx,
                    )?);
                    if is_root {
                        state.col_cache.clear();
                    }
                }
                offset = end;
            }
            if chunks.len() == 1 {
                return Ok(chunks.remove(0));
            }
            let out_dtype = match chunks.first() {
                Some(first) => first.dtype().clone(),
                None => FieldMaskOps::project_dtype(dtype, masks),
            };
            Ok(ChunkedArray::try_new(chunks, out_dtype)?.into_array())
        }
        Plan::Dict {
            codes,
            values,
            all_values_referenced,
            share_id,
        } => {
            let codes_arr = decode_plan_with_path(
                state,
                runtime,
                codes,
                rows,
                bufs,
                &[FieldMask::All],
                None,
                false,
                exec_ctx,
            )?;
            let mut values_arr = if masks.iter().any(FieldMask::matches_all) {
                runtime
                    .canonical_slots
                    .get_or_decode_values(*share_id, values, || {
                        let val_rows = RowSet::from_range(0..values.row_count());
                        decode_plan_with_path(
                            state, runtime, values, &val_rows, bufs, masks, None, false, exec_ctx,
                        )
                    })?
            } else {
                let val_rows = RowSet::from_range(0..values.row_count());
                decode_plan_with_path(
                    state, runtime, values, &val_rows, bufs, masks, None, false, exec_ctx,
                )?
            };
            let canon_this_dict = allow_canonicalize
                && cur_path.is_none_or(|p| runtime.blueprint.should_canonicalize_dict_path(p));
            if canon_this_dict
                && masks.iter().any(FieldMask::matches_all)
                && !values_arr.is_canonical()
                && !CanonicalSlots::should_sparse_take(codes_arr.len(), values_arr.len())
            {
                values_arr =
                    runtime
                        .canonical_slots
                        .get_or_insert_with(*share_id, &values_arr, |v| {
                            v.clone()
                                .execute::<Canonical>(exec_ctx)
                                .map(IntoArray::into_array)
                        })?;
            }
            let mut dict_arr = DictArray::try_new(codes_arr, values_arr)?;
            if *all_values_referenced && dict_arr.len() as u64 == codes.row_count() {
                // SAFETY: `Plan::Dict` guarantees all values are referenced on an unfiltered full read.
                dict_arr = unsafe { dict_arr.set_all_values_referenced(true) };
            }
            Ok(dict_arr.into_array())
        }
        Plan::List {
            row_count,
            dtype,
            offsets,
            elements,
            ..
        } => {
            let Some(bounds) = rows.bounds() else {
                let pruned = FieldMaskOps::project_dtype(dtype, masks);
                return Canonical::try_empty(&pruned).map(IntoArray::into_array);
            };
            let lo = bounds.start.min(*row_count);
            let hi = bounds.end.min(*row_count);
            if lo >= hi {
                let pruned = FieldMaskOps::project_dtype(dtype, masks);
                return Canonical::try_empty(&pruned).map(IntoArray::into_array);
            }
            let ptr = Arc::as_ptr(offsets) as usize;
            let resolved = state.get_resolved_list(ptr, rows).cloned().ok_or_else(|| {
                vortex_error::vortex_err!(
                    "Internal error: unresolved Plan::List in ComputeWork::execute"
                )
            })?;
            let elem_masks = step_list_element_masks(masks);
            let elements_arr = if resolved.elem_rows.is_empty() {
                let elem_dtype = dtype
                    .as_list_element_opt()
                    .map(|d| FieldMaskOps::project_dtype(d.as_ref(), &elem_masks))
                    .ok_or_else(|| vortex_error::vortex_err!("expected List DType"))?;
                Canonical::try_empty(&elem_dtype)?.into_array()
            } else {
                decode_plan_with_masks(
                    state,
                    runtime,
                    elements,
                    &resolved.elem_rows,
                    bufs,
                    &elem_masks,
                    false,
                    allow_canonicalize,
                    exec_ctx,
                )?
            };
            Ok(
                ListArray::try_new(elements_arr, resolved.offsets, resolved.validity, exec_ctx)?
                    .into_array(),
            )
        }
        Plan::Nested(nested) => {
            let ptr_id = Arc::as_ptr(nested) as *const () as usize;
            if let Some((_, arr)) = state
                .nested_cache
                .iter()
                .find(|((p, r, m), _)| *p == ptr_id && r == rows && m.as_slice() == masks)
            {
                return Ok(arr.clone());
            }
            vortex_error::vortex_bail!(
                "Internal error: NestedNode cache miss in ComputeWork::execute"
            )
        }
        Plan::Lazy(_) => {
            vortex_error::vortex_bail!(
                "Internal error: unexpanded Plan::Lazy in ComputeWork::execute"
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile::EvidenceEvaluator;
    use crate::plan::{Lambda, col, get_item, list_transform, pack, var};

    #[test]
    fn slice_and_shift_rows_handles_bitmap_with_base_below_offset() {
        // Bitmap starts at base=0, but only rows 100..103 are true (`bounds == 100..103`).
        let mut bits = vec![false; 128];
        bits[100] = true;
        bits[101] = true;
        bits[102] = true;
        let rows = RowSet::from_mask(0, Mask::from_iter(bits));
        let bounds = rows.bounds().expect("non-empty bitmap bounds");
        assert_eq!(bounds, 100..103);

        // Child chunk covers `100..128` (`offset == 100 > base == 0`).
        let shifted = slice_and_shift_rows(&rows, &bounds, 100, 128);
        assert_eq!(shifted.len(), 3);
        assert_eq!(shifted.to_runs_vec(), vec![0..3]);

        // Runs and Indices inside child chunk shift without re-sorting.
        let runs = RowSet::from_ranges(vec![100..102, 105..107]);
        let runs_bounds = runs.bounds().unwrap();
        let shifted_runs = slice_and_shift_rows(&runs, &runs_bounds, 100, 128);
        assert_eq!(shifted_runs.to_runs_vec(), vec![0..2, 5..7]);
    }

    #[test]
    fn execute_projected_array_preserves_list_and_fixed_size_list_encodings() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());

        let elem_struct = StructArray::try_new(
            FieldNames::from(["a", "b"]),
            vec![
                PrimitiveArray::from_iter([10_i32, 20, 30, 40]).into_array(),
                PrimitiveArray::from_iter([1_i64, 2, 3, 4]).into_array(),
            ],
            4,
            Validity::NonNullable,
        )?
        .into_array();

        let list = ListArray::try_new(
            elem_struct.clone(),
            PrimitiveArray::from_iter([0_u32, 2, 2, 4]).into_array(),
            Validity::from_iter([true, false, true]),
            &mut ctx,
        )?
        .into_array();

        let batch = StructArray::try_new(
            FieldNames::from(["items"]),
            vec![list],
            3,
            Validity::NonNullable,
        )?
        .into_array();

        let lambda = Lambda::new(
            ["x"],
            pack([("a", get_item("a", var("x")))], Nullability::NonNullable),
        )?;
        let proj = pack(
            [("items", list_transform(col("items"), lambda))],
            Nullability::NonNullable,
        );
        let lazy_projected = batch.apply(&proj)?;
        let executed = execute_projected_array(lazy_projected, &mut ctx)?;
        assert!(!contains_scalar_fn(&executed));

        let out_st = executed
            .as_opt::<vortex_array::arrays::Struct>()
            .expect("outer StructArray");
        let out_items = out_st.unmasked_field(0);
        assert!(
            out_items.is::<vortex_array::arrays::List>(),
            "expected ListArray to stay List (not ListView), got {}",
            out_items.encoding_id()
        );
        let out_list = out_items.as_::<vortex_array::arrays::List>();
        assert_eq!(out_list.len(), 3);
        assert_eq!(
            out_list.validity()?.execute_mask(3, &mut ctx)?,
            Mask::from_iter([true, false, true])
        );
        let inner_elems = out_list
            .elements()
            .as_opt::<vortex_array::arrays::Struct>()
            .expect("projected inner StructArray");
        assert_eq!(inner_elems.names(), &FieldNames::from(["a"]));

        // Also verify FixedSizeListArray wrapping a lazy Pack element expression stays FixedSizeList.
        let lazy_elems = elem_struct.apply(&pack([("a", col("a"))], Nullability::NonNullable))?;
        let fsl = FixedSizeListArray::try_new(
            lazy_elems,
            2,
            Validity::from_iter([true, false]),
            2,
        )?
        .into_array();
        let executed_fsl = execute_projected_array(fsl, &mut ctx)?;
        assert!(!contains_scalar_fn(&executed_fsl));
        assert!(executed_fsl.is::<vortex_array::arrays::FixedSizeList>());
        assert_eq!(
            executed_fsl.validity()?.execute_mask(2, &mut ctx)?,
            Mask::from_iter([true, false])
        );
        Ok(())
    }
}
