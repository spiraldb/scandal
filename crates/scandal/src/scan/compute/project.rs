use std::sync::Arc;

use vortex_array::arrays::dict::{DictArrayExt, DictArraySlotsExt};
use vortex_array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex_array::arrays::list::{ListArrayExt, ListArraySlotsExt};
use vortex_array::arrays::listview::{ListViewArrayExt, ListViewArraySlotsExt};
use vortex_array::arrays::runend::{RunEndArrayExt, RunEndArraySlotsExt};
use vortex_array::arrays::scalar_fn::{AnyScalarFn, ScalarFnArrayExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    Dict, DictArray, FixedSizeList, FixedSizeListArray, List, ListArray, ListView, ListViewArray,
    PrimitiveArray, RunEnd, ScalarFn, ScalarFnArray, Struct, StructArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::expr::BoundExpression;
use vortex_array::matcher::Matcher;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::ArrayExprExt;
use vortex_expr::traversal::{NodeExt, Transformed};
use vortex_functions::list_transform::ListTransform;
use vortex_functions::select::{FieldSelection, Select};

use crate::compile::{Blueprint, DictPushdownCompiler, apply_bound_rebound, rebind_bound_expr};
use crate::plan::{ColMask, Emit, Field, FieldId, Plan, ReadBuffers, RowSet};
use crate::scan::agg::AggregateBatch;
use crate::scan::group_by::eval_group_by_chunk;
use crate::scan::unnest::execute_unnest_on_decoded_batch;

use super::decode::decode_plan_with_cols;
use super::{
    DecodedOutput, LeaseRuntime, LeaseState, apply_residual_filters_to_decoded, peel_dict_plan,
};

fn decode_aggregate_columns(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
    rows: &RowSet,
    columns: &ColMask,
) -> VortexResult<ArrayRef> {
    if columns.is_empty() {
        return Ok(StructArray::try_new(
            FieldNames::empty(),
            Vec::new(),
            usize::try_from(rows.len())?,
            Validity::NonNullable,
        )?
        .into_array());
    }
    let plan = Arc::clone(&state.lease.plan);
    if (peel_dict_plan(&plan).is_some() || matches!(plan.as_ref(), Plan::Leaf(_)))
        && let Some(cached) = state.selection.col_cache.get_or_materialize(
            runtime.bindings.blueprint.slot_for_field_id(FieldId(0)),
            rows,
        )?
    {
        return Ok(cached);
    }
    decode_plan_with_cols(state, runtime, &plan, rows, bufs, columns, exec_ctx)
}

pub(crate) fn execute_decode_lease(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<DecodedOutput> {
    let residual = runtime.needs_residual_filter(state);
    let plan = Arc::clone(&state.lease.plan);
    let live_rows_orig = state.lease.live_rows.clone();

    if runtime.bindings.blueprint.is_aggregate() {
        let bp = &runtime.bindings.blueprint;
        let position = state
            .lease
            .lease_evidence
            .position
            .at_row(state.lease.row_range().start);
        let mut rows = live_rows_orig;
        let inputs = state.aggregate_inputs.take();
        if !residual && let Some(inputs) = inputs {
            let batches = inputs
                .projections
                .iter()
                .map(|projection| {
                    decode_aggregate_columns(
                        state,
                        runtime,
                        bufs,
                        exec_ctx,
                        &projection.rows,
                        &projection.columns,
                    )
                })
                .collect::<VortexResult<Vec<_>>>()?;
            return Ok(DecodedOutput::AggregateBatch(
                AggregateBatch::Projected {
                    inputs,
                    batches,
                    row_count: rows.len(),
                },
                position,
            ));
        }
        let count_only = inputs.is_none()
            && bp.masks.agg_cols.is_empty()
            && bp.aggregates().iter().all(|r| r.is_row_count());
        if !residual && count_only {
            return Ok(DecodedOutput::AggregateRows(rows.len()));
        }
        let mut batch = if residual {
            decode_plan_with_cols(
                state,
                runtime,
                &plan,
                &rows,
                bufs,
                inputs
                    .as_ref()
                    .map_or(&bp.masks.total_cols, |inputs| &inputs.columns),
                exec_ctx,
            )?
        } else {
            decode_aggregate_columns(state, runtime, bufs, exec_ctx, &rows, &bp.masks.agg_cols)?
        };
        if residual
            && !apply_residual_filters_to_decoded(state, runtime, &mut batch, &mut rows, exec_ctx)?
        {
            return Ok(DecodedOutput::Empty);
        }
        if count_only {
            return Ok(DecodedOutput::AggregateRows(rows.len()));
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
        return Ok(DecodedOutput::AggregateBatch(output, position));
    }

    let slot0 = runtime.bindings.blueprint.slot_for_field_id(FieldId(0));
    let mut decoded = if !residual
        && runtime.bindings.blueprint.masks.project_cols.is_empty()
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
        && let Some(cached) = state
            .selection
            .col_cache
            .get_or_materialize(slot0, &live_rows_orig)?
    {
        cached
    } else if residual {
        let needed = runtime.bindings.blueprint.masks.total_cols.clone();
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
        let proj = runtime.bindings.blueprint.masks.project_cols.clone();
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
            exec_ctx,
        )?
    {
        return Ok(DecodedOutput::Empty);
    }

    match runtime.bindings.blueprint.emit().clone() {
        Emit::Project(proj_expr) => {
            let arr = if is_direct_projection(&proj_expr, decoded.dtype()) {
                decoded
            } else if expr_contains_row_idx(&proj_expr) {
                let base = runtime.row_idx_base(&state.lease);
                let mut row_ids = Vec::with_capacity(decoded.len());
                for run in live_rows.to_runs_vec() {
                    for r in run {
                        row_ids.push(base.saturating_add(r));
                    }
                }
                let row_ids_arr = PrimitiveArray::from_iter(row_ids).into_array();
                let rebound = rebind_bound_expr(&proj_expr, decoded.dtype())?;
                let applied = if runtime.bindings.blueprint.has_dict_projection_pushdown() {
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
            } else if runtime.bindings.blueprint.has_dict_projection_pushdown() {
                let rebound = rebind_bound_expr(&proj_expr, decoded.dtype())?;
                let applied =
                    eval_expr_with_dict_pushdown(&rebound, &decoded, None, runtime, exec_ctx)?;
                execute_projected_array(applied, exec_ctx)?
            } else {
                let applied = apply_bound_rebound(decoded, &proj_expr)?;
                execute_projected_array(applied, exec_ctx)?
            };
            if runtime.bindings.crosses_segment(&state.lease.row_range()) {
                return Ok(DecodedOutput::AcrossSegments(arr, Box::new(live_rows)));
            }
            Ok(DecodedOutput::Project(arr))
        }
        Emit::GroupBy { keys, aggs } => {
            let partial = eval_group_by_chunk(&decoded, &keys, &aggs, exec_ctx)?;
            if partial.is_empty() {
                Ok(DecodedOutput::Empty)
            } else {
                Ok(DecodedOutput::Project(partial))
            }
        }
        Emit::Unnest(_) => execute_unnest_on_decoded_batch(
            decoded,
            &live_rows,
            runtime.row_idx_base(&state.lease),
            runtime,
            exec_ctx,
        )
        .map(|arr| arr.map_or(DecodedOutput::Empty, DecodedOutput::Project)),
        Emit::Aggregate(_) => {
            vortex_bail!("Unexpected Emit::Aggregate in non-aggregate decode_lease")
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

pub(super) fn contains_scalar_fn(arr: &ArrayRef) -> bool {
    if arr.is::<AnyScalarFn>() {
        return true;
    }
    arr.children().iter().any(contains_scalar_fn)
}

struct NonScalarFn;

impl Matcher for NonScalarFn {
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

pub(crate) fn execute_projected_array(
    arr: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let arr = if arr.is::<AnyScalarFn>() {
        // When `ListTransform` wraps a child `ScalarFn` (e.g. `GetItem("lineitem_data", batch)`),
        // evaluate that child to a non-`ScalarFn` array first so `ListTransform::execute` sees
        // `ListArray` directly (`try_downcast::<List>()` == `Ok`) instead of falling back to
        // `execute::<ListViewArray>()`, and stop execution at `NonScalarFn` rather than `Columnar`
        // (`AnyCanonical`) so `ListArray` is not eagerly converted into `ListViewArray`.
        let stepped = if let Some(sf) = arr.as_opt::<ScalarFn>()
            && sf.scalar_fn().is::<ListTransform>()
            && sf.child_count() == 1
            && sf.child_at(0).is::<AnyScalarFn>()
        {
            let child0 = execute_projected_array(sf.child_at(0).clone(), ctx)?;
            let fn_ref = sf.scalar_fn().clone();
            Some(ScalarFnArray::try_new(fn_ref, vec![child0])?.into_array())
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
    if let Some(st) = arr.as_opt::<Struct>() {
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
    if let Some(dict) = arr.as_opt::<Dict>() {
        let codes = execute_projected_array(dict.codes().clone(), ctx)?;
        let values = execute_projected_array(dict.values().clone(), ctx)?;
        return Ok(DictArray::try_new(codes, values)?.into_array());
    }
    if let Some(re) = arr.as_opt::<RunEnd>() {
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
    if let Some(list) = arr.as_opt::<List>() {
        let elements = execute_projected_array(list.elements().clone(), ctx)?;
        let offsets = execute_projected_array(list.offsets().clone(), ctx)?;
        let validity = list.list_validity();
        if ArrayRef::ptr_eq(&offsets, list.offsets()) && elements.len() == list.elements().len() {
            // SAFETY: `offsets` and `validity` come from a valid `ListArray`, and `elements.len()`
            // is preserved by element-wise projection.
            return Ok(
                unsafe { ListArray::new_unchecked(elements, offsets, validity) }.into_array(),
            );
        }
        return Ok(ListArray::try_new(elements, offsets, validity, ctx)?.into_array());
    }
    if let Some(view) = arr.as_opt::<ListView>() {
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
    if let Some(fsl) = arr.as_opt::<FixedSizeList>() {
        let elements = execute_projected_array(fsl.elements().clone(), ctx)?;
        let list_size = fsl.list_size();
        let validity = fsl.fixed_size_list_validity();
        let len = arr.len();
        return Ok(FixedSizeListArray::try_new(elements, list_size, validity, len)?.into_array());
    }
    Ok(arr.execute::<Canonical>(ctx)?.into_array())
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
            let mut sub_expr = BoundExpression::new_root(cur.dtype().clone());
            for rem in &fp.parts()[idx_in_path..] {
                let Field::Name(fname) = rem else {
                    return None;
                };
                sub_expr =
                    BoundExpression::try_new(GetItem.bind(fname.clone()), [sub_expr]).ok()?;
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
        && Blueprint::is_dict_pushable_col_expr(&col_expr, dict.codes().dtype().is_nullable())
    {
        return true;
    }
    node.children()
        .iter()
        .any(|c| subtree_has_dict_pushdown(c, decoded))
}

pub(crate) fn eval_expr_with_dict_pushdown(
    node: &BoundExpression,
    decoded: &ArrayRef,
    row_ids: Option<&ArrayRef>,
    runtime: &LeaseRuntime,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let Some((target_arr, col_expr)) = try_resolve_dict_target(node, decoded)
        && let Some(dict) = target_arr.as_opt::<Dict>()
        && Blueprint::is_dict_pushable_col_expr(&col_expr, dict.codes().dtype().is_nullable())
    {
        let mut eval_values = runtime.bindings.dictionaries.values.eval_or_insert_with(
            dict.values(),
            &col_expr,
            |raw_vals| {
                let applied = apply_bound_rebound(raw_vals.clone(), &col_expr)?;
                execute_projected_array(applied, exec_ctx)
            },
        )?;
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
        return Ok(ScalarFnArray::try_new(sf.clone(), children)?.into_array());
    }

    match row_ids {
        Some(rids) => apply_bound_with_row_idx(node, decoded, rids),
        None => decoded.clone().apply_bound(node),
    }
}
