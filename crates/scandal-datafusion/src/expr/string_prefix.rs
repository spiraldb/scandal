//! Lossless string/binary cast unwrapping and `SUBSTRING(col, 1, k) = lit / IN (...)`
//! exact UTF-8 prefix range rewriting for filter pushdown.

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
use scandal_vortex_kernels::expr::{Utf8PrefixIn, Utf8PrefixInOptions, next_utf8_prefix};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex_expr::ScalarFnExprExt;
use vortex_expr::{Expression, and, compare_with_mode, get_item, lit, or_collect, root};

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

fn prefix_range_expr(
    col_expr: &Expression,
    lower: &str,
    upper: Option<&str>,
    col_nullability: vortex_array::dtype::Nullability,
) -> Expression {
    let mode = CompareMode::new(FloatOrder::ZerosEqual);
    let ge = compare_with_mode(
        CompareOperator::Gte,
        mode,
        col_expr.clone(),
        lit(Scalar::utf8(lower, col_nullability)),
    );
    match upper {
        Some(hi) => and(
            ge,
            compare_with_mode(
                CompareOperator::Lt,
                mode,
                col_expr.clone(),
                lit(Scalar::utf8(hi, col_nullability)),
            ),
        ),
        None => ge,
    }
}

/// Rewrites `SUBSTRING(col, 1, k) = lit` and `SUBSTRING(col, 1, k) IN (lit_1, ...)` into exact
/// UTF-8 lexicographical range predicates over `col` (`col >= p AND col < next_utf8_prefix(p)`),
/// enabling 0-I/O zone/row-group pruning and avoiding per-row substring allocations (TPC-H Q22).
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
    let col_null = col_dtype.nullability();
    let col_expr = get_item(field.name().as_str(), root());
    let mode = CompareMode::new(FloatOrder::ZerosEqual);

    // Partition needles into exact-length prefixes (range predicates) and shorter strings
    // (exact equality `col = lit`). Reject strings longer than `prefix_len` so SQL handles
    // them cleanly (rare edge case).
    let mut raw_prefixes: Vec<&str> = Vec::new();
    let mut ranges: Vec<(String, Option<String>)> = Vec::new();
    let mut exact_eqs: Vec<&str> = Vec::new();
    for s in needles {
        let char_len = s.chars().count();
        if char_len == prefix_len {
            raw_prefixes.push(s);
            ranges.push((s.to_owned(), next_utf8_prefix(s)));
        } else if char_len < prefix_len {
            exact_eqs.push(s);
        } else {
            return None;
        }
    }

    // Sort and coalesce adjacent/overlapping prefix ranges (e.g. '30', '31' -> ['30', '32')).
    ranges.sort_by(|a, b| a.0.cmp(&b.0));
    let mut merged: Vec<(String, Option<String>)> = Vec::with_capacity(ranges.len());
    for (lo, hi) in ranges {
        if let Some((_, prev_hi)) = merged.last_mut() {
            match prev_hi.as_deref() {
                None => continue, // previous range is already unbounded above
                Some(p_hi) if lo.as_str() <= p_hi => {
                    // Adjacent or overlapping: extend upper bound.
                    match hi {
                        None => *prev_hi = None,
                        Some(new_hi) if new_hi.as_str() > p_hi => *prev_hi = Some(new_hi),
                        Some(_) => {}
                    }
                    continue;
                }
                Some(_) => {}
            }
        }
        merged.push((lo, hi));
    }

    exact_eqs.sort_unstable();
    exact_eqs.dedup();
    raw_prefixes.sort_unstable();
    raw_prefixes.dedup();

    // For <= 2 disjoint ranges/equalities, keep exact UTF-8 range/equality disjuncts so both
    // zone pruning and compressed evaluation stay minimal. For >= 3 literals (e.g. TPC-H Q22's
    // 7 phone prefixes), emit a single-pass native `Utf8PrefixIn` kernel.
    let vx_expr = if merged.len() + exact_eqs.len() <= 2 {
        let mut disjuncts: Vec<Expression> = Vec::with_capacity(merged.len() + exact_eqs.len());
        for (lo, hi) in &merged {
            disjuncts.push(prefix_range_expr(&col_expr, lo, hi.as_deref(), col_null));
        }
        for s in &exact_eqs {
            disjuncts.push(compare_with_mode(
                CompareOperator::Eq,
                mode,
                col_expr.clone(),
                lit(Scalar::utf8(*s, col_null)),
            ));
        }
        or_collect(disjuncts)?
    } else {
        let opts = Utf8PrefixInOptions::new(prefix_len, &raw_prefixes, &exact_eqs);
        Utf8PrefixIn.new_expr(opts, [col_expr])
    };
    let bound = vx_expr.bind(table_dtype).ok()?;
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return None;
    }
    Some(TranslatedFilter::Exact(PushedPredicate::new(vx_expr)))
}
