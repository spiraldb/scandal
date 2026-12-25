use vortex_array::arrays::dict::{DictArrayExt, DictArraySlotsExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Dict, DictArray, ScalarFnArray, Struct};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::ArrayExprExt;
use vortex_functions::select::{FieldSelection, Select};

use crate::compile::program::DictProjectionNode;
use crate::compile::{DictPushdownCompiler, ScanProgram, apply_bound_rebound, rebind_bound_expr};
pub(crate) use crate::kernel::project::execute_projected_array;
use crate::morsel::Shared;
use crate::plan::{
    BoundFieldExt, ColumnSelection, Emit, Field, FieldOrdinal, Plan, ReadBuffers, RowSet,
};
use crate::scan::agg::AggregateBatch;
use crate::scan::planner::fields::FieldDemand;
use crate::scan::unnest::execute_unnest_on_decoded_batch;

use super::decode::{decode_plan_with_cols, rows_only};
use super::{
    ComputeSnapshot, DecodedOutput, MorselExecution, apply_residual_filters_to_decoded,
    peel_dict_plan,
};

impl ComputeSnapshot {
    /// Row identities are absolute, even for filtered or repeated parents.
    /// Check only emitted positions so the last representable row remains legal.
    pub(in crate::scan) fn row_indices(&self, start: u64, rows: &RowSet) -> VortexResult<ArrayRef> {
        let base = self
            .bindings
            .row_idx_offset
            .checked_add(start)
            .ok_or_else(|| vortex_err!("row index overflow"))?;
        Ok(rows.row_ids(base, Validity::NonNullable)?.into_array())
    }
}

fn decode_output_columns(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
    rows: &RowSet,
    columns: &ColumnSelection,
) -> VortexResult<ArrayRef> {
    // An aggregate owing only cardinality skips even struct validity.
    if columns.is_empty() && snapshot.bindings.program.is_scalar_aggregate() {
        return rows_only(rows);
    }
    let plan = &execution.morsel.plan;
    if !columns.is_empty()
        && (peel_dict_plan(plan).is_some() || matches!(plan.as_ref(), Plan::Leaf(_)))
        && let Some(cached) = execution.decode_cache.col_cache.get_or_materialize(
            snapshot
                .bindings
                .program
                .slot_for_field_ordinal(FieldOrdinal(0)),
            rows,
        )?
    {
        return Ok(cached);
    }
    decode_plan_with_cols(execution, snapshot, rows, buffers, columns, exec_ctx)
}

pub(super) enum AggregateInput {
    Empty,
    Rows(u64),
    Batch(AggregateBatch),
}

pub(super) fn decode_aggregate(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<AggregateInput> {
    let residual = snapshot.needs_residual_filter(execution);
    let program = &snapshot.bindings.program;
    let mut rows = execution.morsel.live_rows.clone();
    let inputs = execution.aggregate_inputs.take();
    if !residual && let Some(inputs) = inputs {
        let batches = inputs
            .projections
            .iter()
            .map(|projection| {
                decode_output_columns(
                    execution,
                    snapshot,
                    buffers,
                    exec_ctx,
                    &projection.rows,
                    &projection.columns,
                )
            })
            .collect::<VortexResult<Vec<_>>>()?;
        return Ok(AggregateInput::Batch(AggregateBatch::Projected {
            inputs,
            batches,
            row_count: rows.len(),
        }));
    }
    let count_only = inputs.is_none()
        && program.masks.output_cols.is_empty()
        && program.aggregates().iter().all(|r| r.is_row_count());
    if !residual && count_only {
        return Ok(AggregateInput::Rows(rows.len()));
    }
    let mut batch = if residual {
        let fallback;
        let columns = if let Some(inputs) = &inputs {
            &inputs.columns
        } else {
            fallback = FieldDemand::residual_columns(
                program,
                execution.morsel.plan.dtype(),
                snapshot.residuals(&execution.satisfaction_by_slot),
            );
            &fallback
        };
        decode_plan_with_cols(execution, snapshot, &rows, buffers, columns, exec_ctx)?
    } else {
        decode_output_columns(
            execution,
            snapshot,
            buffers,
            exec_ctx,
            &rows,
            &program.masks.output_cols,
        )?
    };
    if residual
        && !apply_residual_filters_to_decoded(execution, snapshot, &mut batch, &mut rows, exec_ctx)?
    {
        return Ok(AggregateInput::Empty);
    }
    if count_only {
        return Ok(AggregateInput::Rows(rows.len()));
    }
    let output = match inputs {
        None => AggregateBatch::Dense(batch),
        Some(mut inputs) => {
            // A residual filter executes over one shared batch. Its
            // survivors define the positions seen by every expression.
            for remaining in &mut inputs.remaining {
                *remaining = remaining.intersect(&rows);
            }
            inputs.projections[0].rows = rows.clone();
            AggregateBatch::Projected {
                inputs,
                batches: vec![batch],
                row_count: rows.len(),
            }
        }
    };
    Ok(AggregateInput::Batch(output))
}

pub(super) fn decode_morsel(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<DecodedOutput> {
    let residual = snapshot.needs_residual_filter(execution);
    let live_rows_orig = execution.morsel.live_rows.clone();

    let masks = &snapshot.bindings.program.masks;
    let mut decoded = if residual {
        let columns = FieldDemand::residual_columns(
            &snapshot.bindings.program,
            execution.morsel.plan.dtype(),
            snapshot.residuals(&execution.satisfaction_by_slot),
        );
        decode_plan_with_cols(
            execution,
            snapshot,
            &live_rows_orig,
            buffers,
            &columns,
            exec_ctx,
        )?
    } else {
        decode_output_columns(
            execution,
            snapshot,
            buffers,
            exec_ctx,
            &live_rows_orig,
            &masks.output_cols,
        )?
    };

    let mut live_rows = live_rows_orig;
    if residual
        && !apply_residual_filters_to_decoded(
            execution,
            snapshot,
            &mut decoded,
            &mut live_rows,
            exec_ctx,
        )?
    {
        return Ok(DecodedOutput::Empty);
    }

    match snapshot.bindings.program.emit() {
        Emit::Project(proj_expr) => {
            let compiled_dict = snapshot.bindings.program.dict_projection();
            let arr = if is_direct_projection(proj_expr, decoded.dtype()) {
                decoded
            } else if expr_contains_row_idx(proj_expr) {
                let row_ids_arr = snapshot
                    .row_indices(execution.morsel.physical_row_range().start, &live_rows)?;
                let rebound = rebind_bound_expr(proj_expr, decoded.dtype())?;
                let applied = match compiled_dict {
                    Some(plan_node) => eval_expr_with_compiled_dict_pushdown(
                        &rebound,
                        plan_node,
                        &decoded,
                        Some(&row_ids_arr),
                        snapshot,
                        exec_ctx,
                    )?,
                    None => eval_expr_with_dict_pushdown(
                        &rebound,
                        &decoded,
                        Some(&row_ids_arr),
                        snapshot,
                        exec_ctx,
                    )?,
                };
                execute_projected_array(applied, exec_ctx)?
            } else {
                let rebound = rebind_bound_expr(proj_expr, decoded.dtype())?;
                let applied = match compiled_dict {
                    Some(plan_node) => eval_expr_with_compiled_dict_pushdown(
                        &rebound, plan_node, &decoded, None, snapshot, exec_ctx,
                    )?,
                    None => {
                        eval_expr_with_dict_pushdown(&rebound, &decoded, None, snapshot, exec_ctx)?
                    }
                };
                execute_projected_array(applied, exec_ctx)?
            };
            snapshot.bindings.project_output(arr, execution)
        }
        Emit::Aggregate {
            keys,
            measures: aggs,
        } => {
            let partial = snapshot.eval_group_by_chunk(&decoded, keys, aggs, exec_ctx)?;
            if partial.is_empty() {
                Ok(DecodedOutput::Empty)
            } else {
                snapshot.bindings.project_output(partial, execution)
            }
        }
        Emit::Unnest(_) => execute_unnest_on_decoded_batch(
            decoded,
            &live_rows,
            execution.morsel.physical_row_range().start,
            snapshot,
            exec_ctx,
        )?
        .map_or(Ok(DecodedOutput::Empty), |arr| {
            snapshot.bindings.project_output(arr, execution)
        }),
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

pub(crate) fn expr_contains_row_idx(expr: &BoundExpression) -> bool {
    if expr
        .as_scalar()
        .is_some_and(|sf| sf.id().as_ref() == "vortex.row_idx")
    {
        return true;
    }
    expr.children().iter().any(expr_contains_row_idx)
}

pub(crate) fn apply_bound_with_row_idx(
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
        return Ok(ScalarFnArray::try_new(sf.clone(), children)?.into_array());
    }
    decoded.clone().apply_bound(expr)
}

fn try_resolve_dict_target(
    node: &BoundExpression,
    decoded: &ArrayRef,
) -> Option<(ArrayRef, BoundExpression)> {
    let (fp, leaf_expr) = DictPushdownCompiler::rewrite_single_field_path(node)?;
    let mut cur = decoded.clone();
    for (idx_in_path, part) in fp.parts().iter().enumerate() {
        if cur.is::<Dict>() {
            let rewrapped = DictPushdownCompiler::rewrap_intermediate(
                leaf_expr,
                &fp.parts()[idx_in_path..],
                cur.dtype(),
            )?;
            return Some((cur, rewrapped));
        }
        let Field::Name(fname) = part else {
            return None;
        };
        let st = cur.as_opt::<Struct>()?;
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
        && let Some(dict) = target_arr.as_opt::<Dict>()
        && ScanProgram::is_dict_pushable_col_expr(&col_expr, dict.codes().dtype().is_nullable())
    {
        return true;
    }
    node.children()
        .iter()
        .any(|c| subtree_has_dict_pushdown(c, decoded))
}

fn try_resolve_compiled_dict_target(
    plan_node: &DictProjectionNode,
    decoded: &ArrayRef,
) -> Option<(ArrayRef, BoundExpression)> {
    let target = plan_node.target.as_ref()?;
    let mut cur = decoded.clone();
    for (idx_in_path, part) in target.field_path.parts().iter().enumerate() {
        if let Some(dict) = cur.as_opt::<Dict>() {
            let rewrapped = target.rewrap_intermediate(idx_in_path, cur.dtype())?;
            if ScanProgram::is_dict_pushable_col_expr(
                &rewrapped,
                dict.codes().dtype().is_nullable(),
            ) {
                return Some((cur, rewrapped));
            }
            return None;
        }
        let Field::Name(fname) = part else {
            return None;
        };
        let st = cur.as_opt::<Struct>()?;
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
    let dict = cur.as_opt::<Dict>()?;
    if target.leaf_pushable(dict.codes().dtype().is_nullable()) {
        Some((cur, target.leaf_expr.clone()))
    } else {
        None
    }
}

fn wrap_dict_pushdown_values(
    node: &BoundExpression,
    dict: vortex_array::ArrayView<'_, Dict>,
    mut eval_values: ArrayRef,
    cast_values: impl FnOnce(ArrayRef, &DType, &mut ExecutionCtx) -> VortexResult<ArrayRef>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if node.dtype().is_nullable()
        && !eval_values.dtype().is_nullable()
        && !dict.codes().dtype().is_nullable()
    {
        let target = eval_values.dtype().as_nullable();
        eval_values = cast_values(eval_values, &target, exec_ctx)?;
    }
    let mut out_dict_arr = DictArray::try_new(dict.codes().clone(), eval_values)?;
    if dict.has_all_values_referenced() {
        // SAFETY: evaluating a per-entry scalar expression preserves 1-to-1 value indexing.
        out_dict_arr = unsafe { out_dict_arr.set_all_values_referenced(true) };
    }
    let mut out_dict = out_dict_arr.into_array();
    if out_dict.dtype() != node.dtype() && out_dict.dtype().eq_ignore_nullability(node.dtype()) {
        out_dict = out_dict.cast(node.dtype().clone())?;
    }
    Ok(out_dict)
}

/// Evaluates a single-column dict-pushable expression directly over `DictArray::values()`,
/// returning `Ok(Some(dict_out))` when pushdown applies and `Ok(None)` otherwise.
pub(crate) fn try_eval_dict_pushdown_canonical(
    batch: &ArrayRef,
    expr: &BoundExpression,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    if expr.is_root() || expr.pure_field_path().is_some() {
        return Ok(None);
    }
    let Some((target_arr, col_expr)) = try_resolve_dict_target(expr, batch) else {
        return Ok(None);
    };
    let Some(dict) = target_arr.as_opt::<Dict>() else {
        return Ok(None);
    };
    if !ScanProgram::is_dict_pushable_col_expr(&col_expr, dict.codes().dtype().is_nullable()) {
        return Ok(None);
    }
    // Unwrap `Shared` so negative-cost kernels (e.g. FSST `byte_length`) run directly on the
    // uncanonical source without triggering lazy canonicalization.
    let uncanonical_vals = Shared::unwrap_current(dict.values());
    let eval_values = apply_bound_rebound(uncanonical_vals, &col_expr)?
        .execute::<Canonical>(exec_ctx)?
        .into_array();
    let out = wrap_dict_pushdown_values(
        expr,
        dict,
        eval_values,
        |vals, target, ctx| {
            Ok(vals
                .cast(target.clone())?
                .execute::<Canonical>(ctx)?
                .into_array())
        },
        exec_ctx,
    )?;
    Ok(Some(out))
}

fn eval_dict_pushdown_leaf(
    node: &BoundExpression,
    dict: vortex_array::ArrayView<'_, Dict>,
    col_expr: &BoundExpression,
    snapshot: &ComputeSnapshot,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    // Unwrap `Shared` so negative-cost kernels (e.g. FSST `byte_length`) run directly on the
    // uncanonical source without triggering lazy canonicalization.
    let uncanonical_vals = Shared::unwrap_current(dict.values());
    let eval_values = snapshot.bindings.dictionaries.values.eval_or_insert_with(
        &uncanonical_vals,
        col_expr,
        |raw_vals| {
            let applied = apply_bound_rebound(raw_vals.clone(), col_expr)?;
            execute_projected_array(applied, exec_ctx)
        },
    )?;
    wrap_dict_pushdown_values(
        node,
        dict,
        eval_values,
        |vals, target, ctx| execute_projected_array(vals.cast(target.clone())?, ctx),
        exec_ctx,
    )
}

fn eval_expr_with_compiled_dict_pushdown(
    node: &BoundExpression,
    plan_node: &DictProjectionNode,
    decoded: &ArrayRef,
    row_ids: Option<&ArrayRef>,
    snapshot: &ComputeSnapshot,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if !plan_node.any_pushable_in_subtree {
        return match row_ids {
            Some(rids) => apply_bound_with_row_idx(node, decoded, rids),
            None => decoded.clone().apply_bound(node),
        };
    }

    if let Some((target_arr, col_expr)) = try_resolve_compiled_dict_target(plan_node, decoded)
        && let Some(dict) = target_arr.as_opt::<Dict>()
    {
        return eval_dict_pushdown_leaf(node, dict, &col_expr, snapshot, exec_ctx);
    }

    if let Some(rids) = row_ids
        && node
            .as_scalar()
            .is_some_and(|sf| sf.id().as_ref() == "vortex.row_idx")
    {
        return Ok(rids.clone());
    }

    if let Some(sf) = node.as_scalar()
        && node.children().len() == plan_node.children.len()
    {
        let mut children = Vec::with_capacity(node.children().len());
        for (child, child_plan) in node.children().iter().zip(plan_node.children.iter()) {
            children.push(eval_expr_with_compiled_dict_pushdown(
                child, child_plan, decoded, row_ids, snapshot, exec_ctx,
            )?);
        }
        return Ok(ScalarFnArray::try_new(sf.clone(), children)?.into_array());
    }

    match row_ids {
        Some(rids) => apply_bound_with_row_idx(node, decoded, rids),
        None => decoded.clone().apply_bound(node),
    }
}

pub(crate) fn eval_expr_with_dict_pushdown(
    node: &BoundExpression,
    decoded: &ArrayRef,
    row_ids: Option<&ArrayRef>,
    snapshot: &ComputeSnapshot,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let Some((target_arr, col_expr)) = try_resolve_dict_target(node, decoded)
        && let Some(dict) = target_arr.as_opt::<Dict>()
        && ScanProgram::is_dict_pushable_col_expr(&col_expr, dict.codes().dtype().is_nullable())
    {
        return eval_dict_pushdown_leaf(node, dict, &col_expr, snapshot, exec_ctx);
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
                child, decoded, row_ids, snapshot, exec_ctx,
            )?);
        }
        return Ok(ScalarFnArray::try_new(sf.clone(), children)?.into_array());
    }

    match row_ids {
        Some(rids) => apply_bound_with_row_idx(node, decoded, rids),
        None => decoded.clone().apply_bound(node),
    }
}
