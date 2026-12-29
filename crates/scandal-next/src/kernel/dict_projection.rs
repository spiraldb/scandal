use vortex_array::arrays::dict::{DictArrayExt, DictArraySlotsExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Dict, DictArray, Struct};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use crate::compile::{DictPushdownCompiler, ScanProgram, apply_bound_rebound};
use crate::plan::{BoundFieldExt, Field};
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

    let uncanonical_vals = dict.values().clone();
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
