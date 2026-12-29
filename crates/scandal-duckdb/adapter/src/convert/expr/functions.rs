// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use scandal_next::kernel::decimal;
use scandal_next::kernel::minute::{Minute, MinuteOp};
use vortex::dtype::DType;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_ensure_eq;
use vortex::expr::Expression;
use vortex::expr::ScalarFnExprExt;
use vortex::expr::byte_length;
use vortex::expr::cast;
use vortex::expr::get_item;
use vortex::expr::list_length;
use vortex::expr::lit;
use vortex::functions::like::Like;
use vortex::functions::like::LikeOptions;
use vortex::scalar::NumericOperator;
use vortex::scalar_fn::builtin::numeric::Numeric;

use crate::convert::dtype::FromLogicalType;
use crate::convert::table_filter::dynamic_filter_expr;
use crate::cpp::DUCKDB_TYPE;
use crate::cpp::DUCKDB_VX_EXPR_TYPE;
use crate::duckdb;
use crate::duckdb::BoundFunction;
use crate::duckdb::ExpressionClass;
use crate::duckdb::ExpressionClass::BoundBetween;
use crate::duckdb::ExpressionClass::BoundCast;
use crate::duckdb::ExpressionClass::BoundColumnRef;
use crate::duckdb::ExpressionClass::BoundComparison;
use crate::duckdb::ExpressionClass::BoundConjunction;
use crate::duckdb::ExpressionClass::BoundConstant;
use crate::duckdb::ExpressionClass::BoundRef;
use crate::duckdb::ExpressionRef;
use crate::duckdb::ExtractedValue;
use crate::projection::DuckdbField;

use super::ConvertCtx;
use super::spatial::try_from_spatial_function;
use super::try_from_expression_inner;

pub(super) fn from_bound_str(value: &ExpressionRef) -> Option<String> {
    let BoundConstant(constant) = value.as_class()? else {
        return None;
    };
    match constant.value.extract() {
        ExtractedValue::Varchar(string) => Some(string.as_str().to_owned()),
        _ => None,
    }
}

/// The constant pattern of a `contains`/`prefix`/`suffix` call over a string.
pub(super) fn string_matcher_pattern(children: &[&ExpressionRef]) -> Option<String> {
    match children {
        [value, pattern]
            if value.return_type().as_type_id() == DUCKDB_TYPE::DUCKDB_TYPE_VARCHAR =>
        {
            from_bound_str(pattern)
        }
        _ => None,
    }
}

/// Escape each of `chars` in `pattern` with `\`, the escape character of Vortex LIKE.
fn escape_like(pattern: &str, chars: &[char]) -> String {
    let mut escaped = String::with_capacity(pattern.len());
    for c in pattern.chars() {
        if chars.contains(&c) {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    escaped
}

/// Whether the expression's return type is a `LIST` or fixed-size `ARRAY`.
fn returns_a_list(expr: &ExpressionRef) -> bool {
    matches!(
        expr.return_type().as_type_id(),
        DUCKDB_TYPE::DUCKDB_TYPE_LIST | DUCKDB_TYPE::DUCKDB_TYPE_ARRAY
    )
}

/// Struct field table filters skip `can_push_expression`, so fail rather than drop them.
fn unsupported_struct_access(ctx: ConvertCtx<'_>, what: &str) -> VortexResult<Option<Expression>> {
    if matches!(ctx, ConvertCtx::Stored(_)) {
        vortex_bail!("{what} is not supported");
    }
    Ok(None)
}

/// Wrap `expr` in `list_length`. Since vortex `list_length` returns u64 but duckdb equivalents
/// return i64, we must cast as well.
fn build_list_length(expr: Expression) -> Expression {
    // A nullable root can make even a required list field null.
    cast(
        list_length(expr),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )
}

// Exclude string length and array_length(list, dimension).
fn list_length_input<'a>(func: &BoundFunction<'a>) -> Option<&'a ExpressionRef> {
    let mut children = func.children();
    let child = children.next()?;
    (children.next().is_none() && returns_a_list(child)).then_some(child)
}

// DuckDB can truncate a timestamp from nanoseconds to microseconds. Vortex requires an explicit
// rounding mode for that conversion, and this check has only the DuckDB types. DuckDB and Vortex
// also round casts from floats to integers differently.
// TODO(connor): Send extension literals from the DuckDB and DataFusion converters, and map
// truncating DuckDB casts to named functions, as the DataFusion converter does for timestamps
// (item RU3 of https://github.com/vortex-data/vortex/issues/11114).
pub(super) fn integer_cast(cast: &duckdb::BoundCast<'_>, target: &duckdb::LogicalTypeRef) -> bool {
    target.is_primitive_integer() && cast.child.return_type().is_primitive_integer()
}

/// Returns the Vortex [`NumericOperator`] when a DuckDB `+`/`-`/`*` call matches Vortex's
/// `Numeric` semantics.
///
/// Only infallible IEEE-754 floating-point operations (`FLOAT`/`DOUBLE`) are pushed:
/// - Integer `Numeric` uses checked arithmetic that errors on overflow, which breaks DuckDB
///   `OR` short-circuiting (`WHERE flag = 1 OR a + 10 > 0`) and `AND` guard filter ordering
///   (`WHERE a < 100 AND a + 10 > 0`) when rows hold `INT64_MAX`.
/// - `/` is omitted because DuckDB returns `NULL` on division by zero by default.
fn numeric_op_for_function(
    name: &str,
    children: &[&ExpressionRef],
    return_type: &duckdb::LogicalTypeRef,
) -> Option<NumericOperator> {
    let op = match name {
        "+" => NumericOperator::Add,
        "-" => NumericOperator::Sub,
        "*" => NumericOperator::Mul,
        _ => return None,
    };
    let [lhs, rhs] = children else {
        return None;
    };
    let lhs_ty = lhs.return_type().as_type_id();
    let rhs_ty = rhs.return_type().as_type_id();
    let ret_ty = return_type.as_type_id();
    if lhs_ty != rhs_ty || lhs_ty != ret_ty {
        return None;
    }
    matches!(
        lhs_ty,
        DUCKDB_TYPE::DUCKDB_TYPE_FLOAT | DUCKDB_TYPE::DUCKDB_TYPE_DOUBLE
    )
    .then_some(op)
}

#[expect(
    clippy::cognitive_complexity,
    reason = "Keep the fallbacks for the bound function dispatch together."
)]
pub(super) fn try_from_bound_function(
    func: &BoundFunction,
    return_type: &duckdb::LogicalTypeRef,
    ctx: ConvertCtx<'_>,
) -> VortexResult<Option<Expression>> {
    if let Some(child) = func.optional() {
        return try_from_expression_inner(child, ctx).or_else(|_| Ok(None));
    };
    if let Some(dynamic) = func.dynamic() {
        let children: Vec<_> = func.children().collect();
        vortex_ensure_eq!(children.len(), 1);
        let dtype = DType::from_logical_type(children[0].return_type(), Nullability::Nullable)?;
        let Some(child) = try_from_expression_inner(children[0], ctx)? else {
            return Ok(None);
        };
        return Ok(Some(dynamic_filter_expr(dynamic, dtype, child)?));
    }

    let expr = match func.scalar_function.name() {
        "strlen" => {
            let children: Vec<_> = func.children().collect();
            vortex_ensure_eq!(children.len(), 1);
            let Some(col) = try_from_expression_inner(children[0], ctx)? else {
                return Ok(None);
            };
            let col = byte_length(col);
            // byte_length returns u64, strlen expects i64.
            // At this point we don't know column's dtype so we ultimately
            // set it to be nullable.
            let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
            cast(col, dtype)
        }
        "struct_extract" => {
            let children: Vec<_> = func.children().collect();
            vortex_ensure_eq!(children.len(), 2);
            let Some(child) = try_from_expression_inner(children[0], ctx)? else {
                return Ok(None);
            };
            let Some(field) = from_bound_str(children[1]) else {
                return unsupported_struct_access(ctx, "struct_extract with a non-string key");
            };
            get_item(field, child)
        }
        "struct_extract_at" => return unsupported_struct_access(ctx, "struct_extract_at"),
        // Note: `ILIKE` (`~~*`/`!~~*`) is intentionally NOT pushed because DuckDB uses
        // `utf8proc_tolower`, whereas Vortex `Like` uses Unicode simple case folding on non-ASCII
        // batches (e.g. `'İstanbul' ILIKE 'istanbul'` drops rows; `'ſ' ILIKE 's'` adds rows).
        like @ ("~~" | "!~~") => {
            let children: Vec<_> = func.children().collect();
            vortex_ensure_eq!(children.len(), 2);
            let Some(pattern) = from_bound_str(children[1]) else {
                return Ok(None);
            };
            let Some(string) = try_from_expression_inner(children[0], ctx)? else {
                return Ok(None);
            };
            let opts = LikeOptions {
                negated: like == "!~~",
                case_insensitive: false,
            };
            Like.new_expr(opts, [string, lit(escape_like(&pattern, &['\\']))])
        }
        matchers @ ("contains" | "prefix" | "suffix") => {
            let children: Vec<_> = func.children().collect();
            let Some(pattern) = string_matcher_pattern(&children) else {
                return Ok(None);
            };
            let Some(value) = try_from_expression_inner(children[0], ctx)? else {
                return Ok(None);
            };
            let pattern = escape_like(&pattern, &['%', '_', '\\']);
            let pattern = match matchers {
                "contains" => format!("%{pattern}%"),
                "prefix" => format!("{pattern}%"),
                "suffix" => format!("%{pattern}"),
                _ => unreachable!(),
            };
            Like.new_expr(LikeOptions::default(), [value, lit(pattern)])
        }
        "array_length" | "len" | "length" => {
            let Some(child) = list_length_input(func) else {
                return Ok(None);
            };
            let Some(col) = try_from_expression_inner(child, ctx)? else {
                return Ok(None);
            };
            build_list_length(col)
        }
        name => {
            let children: Vec<_> = func.children().collect();
            if matches!(ctx, ConvertCtx::Measure(_)) {
                let minute = match (name, children.as_slice()) {
                    ("minute", [t]) => Some((MinuteOp::Extract, *t)),
                    ("date_trunc", [unit, t])
                        if from_bound_str(unit)
                            .is_some_and(|s| s.eq_ignore_ascii_case("minute")) =>
                    {
                        Some((MinuteOp::Truncate, *t))
                    }
                    _ => None,
                };
                if let Some((op, t)) = minute {
                    return Ok(
                        try_from_expression_inner(t, ctx)?.map(|arg| Minute.new_expr(op, [arg]))
                    );
                }
                // A measure sees only admitted rows. Checked arithmetic here
                // cannot bypass a WHERE guard as it could in a filter.
                if let [l, r] = children.as_slice()
                    && return_type.is_primitive_integer()
                    && [l, r]
                        .iter()
                        .all(|e| e.return_type().as_type_id() == return_type.as_type_id())
                    && let Some(op) = match name {
                        "+" => Some(NumericOperator::Add),
                        "-" => Some(NumericOperator::Sub),
                        "*" => Some(NumericOperator::Mul),
                        _ => None,
                    }
                {
                    let (Some(lhs), Some(rhs)) = (
                        try_from_expression_inner(l, ctx)?,
                        try_from_expression_inner(r, ctx)?,
                    ) else {
                        return Ok(None);
                    };
                    return Ok(Some(Numeric.new_expr(op, [lhs, rhs])));
                }
                if let [l, r] = children.as_slice()
                    && return_type.as_type_id() == DUCKDB_TYPE::DUCKDB_TYPE_DECIMAL
                {
                    let op = match name {
                        "+" => NumericOperator::Add,
                        "-" => NumericOperator::Sub,
                        "*" => NumericOperator::Mul,
                        _ => return Ok(None),
                    };
                    let decimal = |ty| DType::from_logical_type(ty, Nullability::Nullable);
                    let (DType::Decimal(a, _), DType::Decimal(b, _), DType::Decimal(out, _)) = (
                        decimal(l.return_type())?,
                        decimal(r.return_type())?,
                        decimal(return_type)?,
                    ) else {
                        return Ok(None);
                    };
                    let (Some(lhs), Some(rhs)) = (
                        try_from_expression_inner(l, ctx)?,
                        try_from_expression_inner(r, ctx)?,
                    ) else {
                        return Ok(None);
                    };
                    return Ok(decimal::arithmetic(op, a, b, out, [lhs, rhs]));
                }
            }
            if let Some(op) = numeric_op_for_function(name, &children, return_type) {
                let Some(lhs) = try_from_expression_inner(children[0], ctx)? else {
                    return Ok(None);
                };
                let Some(rhs) = try_from_expression_inner(children[1], ctx)? else {
                    return Ok(None);
                };
                return Ok(Some(Numeric.new_expr(op, [lhs, rhs])));
            }
            return try_from_spatial_function(name, func, ctx);
        }
    };

    Ok(Some(expr))
}

// Called before DuckDB turns a filter that pushdown_complex_filter declined into a
// table filter. Comparisons of a column or struct field with a constant are pushed
// without this check.
// Returning true removes the filter from DuckDB's plan, so try_from_table_filter
// must convert it.
pub fn can_push_expression(value: &ExpressionRef) -> bool {
    let Some(class) = value.as_class() else {
        return false;
    };
    match class {
        BoundColumnRef(_) => true,
        BoundConstant(_) => true,
        BoundCast(cast) => {
            !cast.can_throw
                && integer_cast(&cast, value.return_type())
                && can_push_expression(cast.child)
        }
        BoundRef => true,
        BoundComparison(comp) => can_push_expression(comp.left) && can_push_expression(comp.right),
        BoundBetween(between) => {
            can_push_expression(between.input)
                && can_push_expression(between.lower)
                && can_push_expression(between.upper)
        }
        BoundConjunction(conj) => conj.children().all(can_push_expression),
        ExpressionClass::BoundFunction(func) => {
            let children: Vec<_> = func.children().collect();
            let supported = match func.scalar_function.name() {
                // `~~*`/`!~~*` excluded: utf8proc_tolower vs Unicode simple case-folding mismatch.
                "~~" | "!~~" => children.len() == 2 && from_bound_str(children[1]).is_some(),
                "strlen" => true,
                "struct_extract" => children.len() == 2 && from_bound_str(children[1]).is_some(),
                "contains" | "prefix" | "suffix" => string_matcher_pattern(&children).is_some(),
                "array_length" | "len" | "length" => list_length_input(&func).is_some(),
                name => numeric_op_for_function(name, &children, value.return_type()).is_some(),
                // Spatial functions are absent on purpose: they push only via
                // `pushdown_complex_filter`, which has the scan's fields to verify the geometry
                // columns are native.
            };
            supported && children.into_iter().all(can_push_expression)
        }
        ExpressionClass::BoundOperator(op) => {
            if matches!(
                op.op,
                DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_IN
                    | DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_NOT_IN
            ) {
                let mut children = op.children();
                return children.next().is_some_and(can_push_expression)
                    && children.all(|child| matches!(child.as_class(), Some(BoundConstant(_))));
            }
            if !matches!(
                op.op,
                DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_OPERATOR_NOT
                    | DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_OPERATOR_IS_NULL
                    | DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_OPERATOR_IS_NOT_NULL
            ) {
                return false;
            }
            op.children().all(can_push_expression)
        }
        ExpressionClass::BoundAggregate(_) => false,
    }
}

pub fn try_from_projection_expression(
    value: &ExpressionRef,
    field: &DuckdbField,
) -> VortexResult<Option<Expression>> {
    let Some(class) = value.as_class() else {
        return Ok(None);
    };
    Ok(match class {
        ExpressionClass::BoundFunction(func) => {
            match func.scalar_function.name() {
                "strlen" => {
                    let col = byte_length(field.expression());
                    // byte_length returns u64, strlen expects i64
                    let dtype = DType::Primitive(PType::I64, field.dtype.nullability());
                    let col = cast(col, dtype);
                    Some(col)
                }
                "array_length" | "len" | "length" if list_length_input(&func).is_some() => {
                    Some(build_list_length(field.expression()))
                }
                _ => None,
            }
        }
        BoundCast(c) => {
            let target = value.return_type();
            if c.can_throw || !integer_cast(&c, target) {
                None
            } else {
                let dtype = DType::from_logical_type(target, field.dtype.nullability())?;
                Some(cast(field.expression(), dtype))
            }
        }
        _ => None,
    })
}
