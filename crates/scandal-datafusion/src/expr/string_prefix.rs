//! Lossless string/binary cast unwrapping and `SUBSTRING(col, 1, k) = lit / IN (...)`
//! UTF-8 prefix matching for filter pushdown.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::functions::unicode::left::LeftFunc;
use datafusion::functions::unicode::substr::SubstrFunc;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CastExpr, Column as PhysicalColumn,
    InListExpr as PhysicalInListExpr, IsNotNullExpr, IsNullExpr, LikeExpr,
    Literal as PhysicalLiteral, TryCastExpr,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use scandal::plan::FieldOrdinal;
use scandal_vortex_kernels::expr::{Utf8PrefixIn, Utf8PrefixInOptions};
use vortex_array::dtype::DType;
use vortex_expr::ScalarFnExprExt;
use vortex_expr::{get_item, root};

use super::{
    PushedPredicate, TranslatedFilter, expr_any, extract_physical_lit, is_lossless_binary_cast,
    is_lossless_string_view_cast,
};

fn is_lossless_cast_pair(src: &DataType, dst: &DataType) -> bool {
    (is_lossless_string_view_cast(src) && is_lossless_string_view_cast(dst))
        || (is_lossless_binary_cast(src) && is_lossless_binary_cast(dst))
}

fn unwrap_lossless_cast_node(
    expr: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut cur = Arc::clone(expr);
    let mut changed = false;
    loop {
        let any = expr_any(&cur);
        let (inner, target_dt) = if let Some(c) = any.downcast_ref::<CastExpr>() {
            (c.expr(), c.cast_type())
        } else if let Some(c) = any.downcast_ref::<TryCastExpr>() {
            (c.expr(), c.cast_type())
        } else {
            break;
        };
        let Ok(src_dt) = inner.data_type(table_schema) else {
            break;
        };
        if !is_lossless_cast_pair(&src_dt, target_dt) {
            break;
        }
        cur = Arc::clone(inner);
        changed = true;
    }
    changed.then_some(cur)
}

fn coerce_string_or_binary_literal(sv: &ScalarValue, target: &DataType) -> Option<ScalarValue> {
    match (sv, target) {
        (
            ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v),
            DataType::Utf8,
        ) => Some(ScalarValue::Utf8(v.clone())),
        (
            ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v),
            DataType::LargeUtf8,
        ) => Some(ScalarValue::LargeUtf8(v.clone())),
        (
            ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v),
            DataType::Utf8View,
        ) => Some(ScalarValue::Utf8View(v.clone())),
        (
            ScalarValue::Binary(v) | ScalarValue::LargeBinary(v) | ScalarValue::BinaryView(v),
            DataType::Binary,
        ) => Some(ScalarValue::Binary(v.clone())),
        (
            ScalarValue::Binary(v) | ScalarValue::LargeBinary(v) | ScalarValue::BinaryView(v),
            DataType::LargeBinary,
        ) => Some(ScalarValue::LargeBinary(v.clone())),
        (
            ScalarValue::Binary(v) | ScalarValue::LargeBinary(v) | ScalarValue::BinaryView(v),
            DataType::BinaryView,
        ) => Some(ScalarValue::BinaryView(v.clone())),
        _ => None,
    }
}

/// Strips lossless `Utf8`/`LargeUtf8`/`Utf8View` and `Binary`/`LargeBinary`/`BinaryView`
/// `CastExpr` / `TryCastExpr` wrappers inside filter comparisons, `LIKE`, and `IS [NOT] NULL`
/// predicates, re-aligning sibling string/binary literals to the unwrapped column's Arrow type so
/// Vortex sees direct column references for zone pruning and Bloom probing.
pub(super) fn unwrap_lossless_string_binary_casts(
    expr: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
) -> Arc<dyn PhysicalExpr> {
    let Ok(transformed) = Arc::clone(expr).transform_up(|node| {
        let any = expr_any(&node);
        if let Some(bin) = any.downcast_ref::<PhysicalBinaryExpr>()
            && matches!(
                bin.op(),
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
            )
        {
            let ul = unwrap_lossless_cast_node(bin.left(), table_schema);
            let ur = unwrap_lossless_cast_node(bin.right(), table_schema);
            if ul.is_some() || ur.is_some() {
                let left = ul.unwrap_or_else(|| Arc::clone(bin.left()));
                let right = ur.unwrap_or_else(|| Arc::clone(bin.right()));
                if let (Ok(ldt), Ok(rdt)) =
                    (left.data_type(table_schema), right.data_type(table_schema))
                {
                    if ldt == rdt {
                        return Ok(Transformed::yes(Arc::new(PhysicalBinaryExpr::new(
                            left,
                            *bin.op(),
                            right,
                        ))));
                    }
                    if let Some(sv) = extract_physical_lit(&right)
                        && let Some(coerced) = coerce_string_or_binary_literal(sv, &ldt)
                    {
                        return Ok(Transformed::yes(Arc::new(PhysicalBinaryExpr::new(
                            left,
                            *bin.op(),
                            Arc::new(PhysicalLiteral::new(coerced)),
                        ))));
                    }
                    if let Some(sv) = extract_physical_lit(&left)
                        && let Some(coerced) = coerce_string_or_binary_literal(sv, &rdt)
                    {
                        return Ok(Transformed::yes(Arc::new(PhysicalBinaryExpr::new(
                            Arc::new(PhysicalLiteral::new(coerced)),
                            *bin.op(),
                            right,
                        ))));
                    }
                }
            }
        }
        if let Some(like) = any.downcast_ref::<LikeExpr>()
            && let Some(unwrapped) = unwrap_lossless_cast_node(like.expr(), table_schema)
            && let Ok(expr_dt) = unwrapped.data_type(table_schema)
            && let Some(sv) = extract_physical_lit(like.pattern())
            && let Some(coerced) = coerce_string_or_binary_literal(sv, &expr_dt)
        {
            return Ok(Transformed::yes(Arc::new(LikeExpr::new(
                like.negated(),
                like.case_insensitive(),
                unwrapped,
                Arc::new(PhysicalLiteral::new(coerced)),
            ))));
        }
        if let Some(is_null) = any.downcast_ref::<IsNullExpr>()
            && let Some(unwrapped) = unwrap_lossless_cast_node(is_null.arg(), table_schema)
        {
            return Ok(Transformed::yes(Arc::new(IsNullExpr::new(unwrapped))));
        }
        if let Some(is_not_null) = any.downcast_ref::<IsNotNullExpr>()
            && let Some(unwrapped) = unwrap_lossless_cast_node(is_not_null.arg(), table_schema)
        {
            return Ok(Transformed::yes(Arc::new(IsNotNullExpr::new(unwrapped))));
        }
        Ok(Transformed::no(node))
    }) else {
        return Arc::clone(expr);
    };
    transformed.data
}

fn extract_string_col<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    table_schema: &'a Schema,
) -> Option<(FieldOrdinal, &'a Field)> {
    let any = expr_any(expr);
    if let Some(col) = any.downcast_ref::<PhysicalColumn>() {
        let field = table_schema.fields().get(col.index())?;
        return is_lossless_string_view_cast(field.data_type())
            .then_some((FieldOrdinal(col.index()), field.as_ref()));
    }
    let (inner, target_dt) = if let Some(c) = any.downcast_ref::<CastExpr>() {
        (c.expr(), c.cast_type())
    } else {
        let c = any.downcast_ref::<TryCastExpr>()?;
        (c.expr(), c.cast_type())
    };
    is_lossless_string_view_cast(target_dt)
        .then(|| extract_string_col(inner, table_schema))
        .flatten()
}

fn extract_pos_int(expr: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    let sv = extract_physical_lit(expr)?;
    let n: i64 = match sv {
        ScalarValue::Int8(Some(v)) => i64::from(*v),
        ScalarValue::Int16(Some(v)) => i64::from(*v),
        ScalarValue::Int32(Some(v)) => i64::from(*v),
        ScalarValue::Int64(Some(v)) => *v,
        ScalarValue::UInt8(Some(v)) => i64::from(*v),
        ScalarValue::UInt16(Some(v)) => i64::from(*v),
        ScalarValue::UInt32(Some(v)) => i64::from(*v),
        ScalarValue::UInt64(Some(v)) => i64::try_from(*v).ok()?,
        _ => return None,
    };
    usize::try_from(n).ok().filter(|&v| v > 0)
}

fn extract_non_null_str(expr: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    match extract_physical_lit(expr)? {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// Extracts `(col, field, prefix_char_len)` from `substr(col, 1, k)`, `substring(col, 1, k)`,
/// or `left(col, k)`.
fn extract_substr_prefix_call<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    table_schema: &'a Schema,
) -> Option<(FieldOrdinal, &'a Field, usize)> {
    if let Some(func) = ScalarFunctionExpr::try_downcast_func::<LeftFunc>(expr.as_ref()) {
        let [arg_col, arg_len] = func.args() else {
            return None;
        };
        let prefix_len = extract_pos_int(arg_len)?;
        let (col_id, field) = extract_string_col(arg_col, table_schema)?;
        return Some((col_id, field, prefix_len));
    }
    let func = ScalarFunctionExpr::try_downcast_func::<SubstrFunc>(expr.as_ref())?;
    let [arg_col, arg_start, arg_len] = func.args() else {
        return None;
    };
    if extract_pos_int(arg_start)? != 1 {
        return None;
    }
    let prefix_len = extract_pos_int(arg_len)?;
    let (col_id, field) = extract_string_col(arg_col, table_schema)?;
    Some((col_id, field, prefix_len))
}

pub(super) fn try_translate_substr_prefix(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
) -> Option<TranslatedFilter> {
    let any = expr_any(remapped);
    let (col_id, field, prefix_len, needles): (FieldOrdinal, &Field, usize, Vec<&str>) =
        if let Some(bin) = any.downcast_ref::<PhysicalBinaryExpr>()
            && *bin.op() == Operator::Eq
        {
            if let (Some((col, f, k)), Some(s)) = (
                extract_substr_prefix_call(bin.left(), table_schema),
                extract_non_null_str(bin.right()),
            ) {
                (col, f, k, vec![s])
            } else if let (Some(s), Some((col, f, k))) = (
                extract_non_null_str(bin.left()),
                extract_substr_prefix_call(bin.right(), table_schema),
            ) {
                (col, f, k, vec![s])
            } else {
                return None;
            }
        } else if let Some(in_list) = any.downcast_ref::<PhysicalInListExpr>()
            && !in_list.negated()
            && !in_list.list().is_empty()
        {
            let (col, f, k) = extract_substr_prefix_call(in_list.expr(), table_schema)?;
            let mut strs = Vec::with_capacity(in_list.list().len());
            for item in in_list.list() {
                // Any null in the IN list requires SQL three-valued logic fallback.
                strs.push(extract_non_null_str(item)?);
            }
            (col, f, k, strs)
        } else {
            return None;
        };

    let col_dtype = table_dtype
        .as_struct_fields_opt()?
        .field_by_index(col_id.0)?;
    if !matches!(col_dtype, DType::Utf8(_)) {
        return None;
    }
    let mut prefixes = Vec::new();
    let mut exact = Vec::new();
    for needle in needles {
        match needle.chars().count().cmp(&prefix_len) {
            Ordering::Equal => prefixes.push(needle),
            Ordering::Less => exact.push(needle),
            Ordering::Greater => return None,
        }
    }
    let vx_expr = Utf8PrefixIn.new_expr(
        Utf8PrefixInOptions::new(prefix_len, &prefixes, &exact),
        [get_item(field.name().as_str(), root())],
    );
    let bound = vx_expr.bind(table_dtype).ok()?;
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return None;
    }
    Some(TranslatedFilter::Exact(PushedPredicate::new(vx_expr)))
}
