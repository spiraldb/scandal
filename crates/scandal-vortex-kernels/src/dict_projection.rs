use vortex_array::arrays::dict::{DictArrayExt, DictArraySlotsExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Dict, DictArray, Struct};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use crate::BoundFieldExt;
use crate::fields::{FieldMasks, apply_bound_rebound};
use vortex_array::dtype::Field;
use vortex_array::dtype::{FieldPath, PType};
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_expr::traversal::{NodeExt, Transformed, TraversalOrder, pre_order_visit_down};
use vortex_functions::byte_length::ByteLength;
use vortex_functions::is_negative_cost;
fn try_resolve_dict_target(
    node: &BoundExpression,
    decoded: &ArrayRef,
) -> Option<(ArrayRef, BoundExpression)> {
    let (fp, leaf_expr) = rewrite_single_field_path(node)?;
    let mut cur = decoded.clone();
    for (idx_in_path, part) in fp.parts().iter().enumerate() {
        if cur.is::<Dict>() {
            let rewrapped =
                rewrap_intermediate(leaf_expr, &fp.parts()[idx_in_path..], cur.dtype())?;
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
    if !is_dict_pushable_col_expr(&col_expr, dict.codes().dtype().is_nullable()) {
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

/// If `expr` references a single non-empty [`FieldPath`] prefix across all `Root` accesses
/// (either `$.f_1...f_k` on a `DType::Struct` root, or `$` directly as `FieldPath::root()` on
/// a single-column non-struct root), returns `(FieldPath, target_rooted_expr)` with every
/// occurrence of that `GetItem` chain replaced by `BoundExpression::new_root(target_dtype)`.
#[must_use]
fn rewrite_single_field_path(expr: &BoundExpression) -> Option<(FieldPath, BoundExpression)> {
    let root_dt = FieldMasks::find_root_in_expr(expr)?;
    match root_dt {
        DType::Struct(..) => {
            let mut chains: Vec<Vec<Field>> = Vec::new();
            if !collect_maximal_root_chains(expr, &mut chains) || chains.is_empty() {
                return None;
            }
            let first = &chains[0];
            let common_len = chains[1..].iter().fold(first.len(), |len, c| {
                first[..len]
                    .iter()
                    .zip(c.iter())
                    .take_while(|(a, b)| a == b)
                    .count()
            });
            if common_len == 0 {
                return None;
            }
            let target_parts = &first[..common_len];
            let rewritten = rewrite_prefix_to_root(expr, target_parts)?;
            let fp = FieldPath::from(target_parts.to_vec());
            Some((fp, rewritten))
        }
        _ => Some((FieldPath::root(), expr.clone())),
    }
}

/// Bind a leaf expression to the path below a dictionary-encoded struct.
fn rewrap_intermediate(
    leaf_expr: BoundExpression,
    remaining: &[Field],
    dict_dtype: &DType,
) -> Option<BoundExpression> {
    let mut sub_expr = BoundExpression::new_root(dict_dtype.clone());
    for rem in remaining {
        let Field::Name(fname) = rem else {
            return None;
        };
        sub_expr = BoundExpression::try_new(GetItem.bind(fname.clone()), [sub_expr]).ok()?;
    }
    leaf_expr
        .transform_down(|n| {
            if n.is_root() {
                // The inserted path has its own root.
                return Ok(Transformed {
                    order: TraversalOrder::Skip,
                    ..Transformed::yes(sub_expr.clone())
                });
            }
            Ok(Transformed::no(n))
        })
        .ok()
        .map(Transformed::into_inner)
}

fn collect_maximal_root_chains(node: &BoundExpression, out: &mut Vec<Vec<Field>>) -> bool {
    if let Some(path) = node.pure_field_path() {
        let chain = path.parts();
        if chain.is_empty() {
            return false;
        }
        out.push(chain.to_vec());
        return true;
    }
    node.children()
        .iter()
        .all(|c| collect_maximal_root_chains(c, out))
}

fn rewrite_prefix_to_root(
    expr: &BoundExpression,
    target_parts: &[Field],
) -> Option<BoundExpression> {
    expr.clone()
        .transform_down(|node| {
            if node
                .pure_field_path()
                .is_some_and(|p| p.parts() == target_parts)
            {
                return Ok(Transformed::yes(BoundExpression::new_root(
                    node.dtype().clone(),
                )));
            }
            Ok(Transformed::no(node))
        })
        .ok()
        .map(Transformed::into_inner)
}

/// Evaluating all entries must be infallible and strict when codes can be null.
#[must_use]
fn is_safe_dict_values_node(node: &BoundExpression, nullable_codes: bool) -> bool {
    let Some(scalar_fn) = node.as_scalar() else {
        return true;
    };
    let signature = scalar_fn.signature();
    if nullable_codes && !signature.is_strict() {
        return false;
    }
    if crate::expr::is_infallible_node(node) {
        return true;
    }
    if scalar_fn.is::<Cast>() && !node.children().is_empty() {
        let child = node.child(0);
        let from = child.dtype();
        let to = node.dtype();
        let null_safe = to.is_nullable() || !from.is_nullable();
        let byte_len_int64_safe = child.as_opt::<ByteLength>().is_some()
            && matches!(to, DType::Primitive(PType::I64 | PType::U64, _));
        return null_safe && byte_len_int64_safe;
    }
    false
}

/// Returns `true` when a single-column expression `col_expr` (where `root()` is the column)
/// contains at least one negative-cost scalar function (`byte_length`, `ext_storage`, nested
/// `get_item`), references `root()`, contains no `row_idx`, and every node in `col_expr`
/// passes [`is_safe_dict_values_node`].
#[must_use]
fn is_dict_pushable_col_expr(col_expr: &BoundExpression, nullable_codes: bool) -> bool {
    if col_expr.is_root() || col_expr.is::<Literal>() {
        return false;
    }
    let mut refs_root = false;
    let mut has_neg_cost = false;
    let mut all_safe = true;
    let _ = pre_order_visit_down(col_expr, |node: &BoundExpression| {
        if node.is_root() {
            refs_root = true;
            return Ok(TraversalOrder::Continue);
        }
        if let Some(sf) = node.as_scalar() {
            if sf.id().as_ref() == "vortex.row_idx" {
                all_safe = false;
                return Ok(TraversalOrder::Stop);
            }
            if !sf.is::<Literal>() && is_negative_cost(sf.id()) {
                has_neg_cost = true;
            }
        }
        if !is_safe_dict_values_node(node, nullable_codes) {
            all_safe = false;
            return Ok(TraversalOrder::Stop);
        }
        Ok(TraversalOrder::Continue)
    });
    refs_root && has_neg_cost && all_safe
}
