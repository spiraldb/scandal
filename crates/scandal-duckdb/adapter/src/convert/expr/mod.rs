// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

mod aggregate;
mod spatial;

pub use self::aggregate::PushedAggregate;
pub use self::aggregate::try_from_projection_aggregate;

use self::spatial::try_from_spatial_function;

use tracing::debug;
use vortex::dtype::DType;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::error::VortexError;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_ensure_eq;
use vortex::expr::Expression;
use vortex::expr::ScalarFnExprExt;
use vortex::expr::and;
use vortex::expr::and_collect;
use vortex::expr::byte_length;
use vortex::expr::cast;
use vortex::expr::col;
use vortex::expr::get_item;
use vortex::expr::in_list_of_with_mode;
use vortex::expr::is_not_null;
use vortex::expr::is_null;
use vortex::expr::list_length;
use vortex::expr::lit;
use vortex::expr::not;
use vortex::expr::or;
use vortex::expr::or_collect;
use vortex::expr::root;
use vortex::functions::between::Between;
use vortex::functions::between::BetweenOptions;
use vortex::functions::between::StrictComparison;
use vortex::functions::like::Like;
use vortex::functions::like::LikeOptions;
use vortex::layout::layouts::row_idx::row_idx;
use vortex::scalar::NumericOperator;
use vortex::scalar::Scalar;
use vortex::scalar_fn::builtin::literal::Literal;
use vortex::scalar_fn::builtin::numeric::Numeric;
use vortex::scalar_fn::builtin::operators::CompareOperator;

use crate::convert::compare::between_with_mode;
use crate::convert::compare::compare;
use crate::convert::compare::compare_mode;
use crate::convert::dtype::FromLogicalType;
use crate::convert::table_filter::FilterConjuncts;
use crate::convert::table_filter::dynamic_filter_expr;
use crate::cpp::DUCKDB_TYPE;
use crate::cpp::DUCKDB_VX_EXPR_TYPE;
use crate::duckdb;
use crate::duckdb::BoundFunction;
use crate::duckdb::BoundOperator;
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

fn from_bound_str(value: &ExpressionRef) -> Option<String> {
    let BoundConstant(constant) = value.as_class()? else {
        return None;
    };
    match constant.value.extract() {
        ExtractedValue::Varchar(string) => Some(string.as_str().to_owned()),
        _ => None,
    }
}

/// The constant pattern of a `contains`/`prefix`/`suffix` call over a string.
fn string_matcher_pattern(children: &[&ExpressionRef]) -> Option<String> {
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
    if ctx.col_sub.is_some() {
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

/// Context threaded through expression conversion.
#[derive(Clone, Copy)]
struct ConvertCtx<'a> {
    /// Substituted for `BoundRef` references when converting scan-scoped table filters.
    col_sub: Option<&'a Expression>,
    /// Root scan dtype used to check whether a substituted `col_sub` matches a `BoundRef`'s
    /// DuckDB return type (e.g. after `compressed_materialization` pushes a narrowing cast).
    scope_dtype: Option<&'a DType>,
    /// The scan's fields, when known.
    fields: Option<&'a [DuckdbField]>,
    /// When true, substitute `field.projection_expr` for `BoundColumnRef` hits.
    use_projection_exprs: bool,
}

/// Returns the Vortex [`NumericOperator`] when a DuckDB `+`/`-`/`*` call matches Vortex's
/// `Numeric` semantics (same primitive operand and return types; `/` is omitted because DuckDB
/// returns `NULL` on division by zero by default).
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
    let supported = matches!(
        lhs_ty,
        DUCKDB_TYPE::DUCKDB_TYPE_TINYINT
            | DUCKDB_TYPE::DUCKDB_TYPE_SMALLINT
            | DUCKDB_TYPE::DUCKDB_TYPE_INTEGER
            | DUCKDB_TYPE::DUCKDB_TYPE_BIGINT
            | DUCKDB_TYPE::DUCKDB_TYPE_UTINYINT
            | DUCKDB_TYPE::DUCKDB_TYPE_USMALLINT
            | DUCKDB_TYPE::DUCKDB_TYPE_UINTEGER
            | DUCKDB_TYPE::DUCKDB_TYPE_UBIGINT
            | DUCKDB_TYPE::DUCKDB_TYPE_FLOAT
            | DUCKDB_TYPE::DUCKDB_TYPE_DOUBLE
    );
    supported.then_some(op)
}

fn try_from_bound_function(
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
        like @ ("~~" | "!~~" | "~~*" | "!~~*") => {
            let children: Vec<_> = func.children().collect();
            vortex_ensure_eq!(children.len(), 2);
            let Some(pattern) = from_bound_str(children[1]) else {
                return Ok(None);
            };
            let Some(string) = try_from_expression_inner(children[0], ctx)? else {
                return Ok(None);
            };
            let opts = LikeOptions {
                negated: matches!(like, "!~~" | "!~~*"),
                case_insensitive: matches!(like, "~~*" | "!~~*"),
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

pub fn try_from_bound_expression(
    value: &ExpressionRef,
    fields: &[DuckdbField],
) -> VortexResult<Option<Expression>> {
    try_from_expression_inner(
        value,
        ConvertCtx {
            col_sub: None,
            scope_dtype: None,
            fields: Some(fields),
            use_projection_exprs: false,
        },
    )
}

/// Converts a grouped aggregate key or measure expression, forwarding any
/// `projection_expr` previously pushed onto the referenced scan column.
pub fn try_from_grouped_expression(
    value: &ExpressionRef,
    fields: &[DuckdbField],
) -> VortexResult<Option<Expression>> {
    try_from_expression_inner(
        value,
        ConvertCtx {
            col_sub: None,
            scope_dtype: None,
            fields: Some(fields),
            use_projection_exprs: true,
        },
    )
}

pub(super) fn try_from_bound_expression_with_col_sub(
    value: &ExpressionRef,
    col_sub: &Expression,
    scope_dtype: &DType,
) -> VortexResult<Option<Expression>> {
    try_from_expression_inner(
        value,
        ConvertCtx {
            col_sub: Some(col_sub),
            scope_dtype: Some(scope_dtype),
            fields: None,
            use_projection_exprs: false,
        },
    )
}

impl FilterConjuncts {
    /// A complex pushdown may decline the whole expression. A table filter
    /// has already been delegated by DuckDB and must execute every required term.
    pub(crate) fn collect_bound_filter(
        &mut self,
        value: &ExpressionRef,
        col_sub: Option<&Expression>,
        scope_dtype: Option<&DType>,
        fields: Option<&[DuckdbField]>,
    ) -> VortexResult<bool> {
        if let Some(BoundConjunction(conj)) = value.as_class()
            && conj.op == DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_CONJUNCTION_AND
        {
            for child in conj.children() {
                if !self.collect_bound_filter(child, col_sub, scope_dtype, fields)? {
                    return Ok(false);
                }
            }
            return Ok(true);
        }
        let optional = matches!(value.as_class(), Some(ExpressionClass::BoundFunction(_)))
            && value.is_optional_filter();
        if optional
            && let Some(col) = col_sub
            && let Some(filter) = super::join_filter::bind(value, col)
        {
            self.push(filter, true);
            return Ok(true);
        }
        if let Some(expr) = try_from_expression_inner(
            value,
            ConvertCtx {
                col_sub,
                scope_dtype,
                fields,
                use_projection_exprs: false,
            },
        )? {
            self.push(expr, optional);
            return Ok(true);
        }
        if col_sub.is_none() {
            return Ok(false);
        }
        if !optional {
            vortex_bail!("cannot execute required DuckDB table filter {value}");
        }
        Ok(true)
    }
}

// Exclude string length and array_length(list, dimension).
fn list_length_input<'a>(func: &BoundFunction<'a>) -> Option<&'a ExpressionRef> {
    let mut children = func.children();
    let child = children.next()?;
    (children.next().is_none() && returns_a_list(child)).then_some(child)
}

/// Lower `IS NOT DISTINCT FROM`, which unlike `=` is never NULL.
///
/// The equality compares operands of `dtype` with the float semantics of DuckDB.
fn not_distinct_from(dtype: &DType, left: Expression, right: Expression) -> Expression {
    // TODO(ayush): use NULL-safe equality once `eq` has a mode for it.
    let both_null = and(is_null(left.clone()), is_null(right.clone()));
    let both_equal = and(
        and(is_not_null(left.clone()), is_not_null(right.clone())),
        compare(CompareOperator::Eq, dtype, left, right),
    );
    or(both_null, both_equal)
}

// DuckDB can truncate a timestamp from nanoseconds to microseconds. Vortex requires an explicit
// rounding mode for that conversion, and this check has only the DuckDB types. DuckDB and Vortex
// also round casts from floats to integers differently.
// TODO(connor): Send extension literals from the DuckDB and DataFusion converters, and map
// truncating DuckDB casts to named functions, as the DataFusion converter does for timestamps
// (item RU3 of https://github.com/vortex-data/vortex/issues/11114).
fn can_push_cast(cast: &duckdb::BoundCast<'_>, target: &duckdb::LogicalTypeRef) -> bool {
    !cast.is_try && target.is_primitive_integer() && cast.child.return_type().is_primitive_integer()
}

// Called before DuckDB turns a filter that pushdown_complex_filter declined into a
// table filter. Comparisons of a column or struct field with a constant are pushed
// without this check.
// As we support complex filter pushdown, Duckdb pushes expressions to Vortex.
// However, it doesn't know what type of expressions we can handle. Here we list
// all expressions that are guaranteed to be converted to Vortex expressions.
//
// Returning true removes the filter from DuckDB's plan, so try_from_table_filter
// must convert it.
//
// Example: we don't support substr() expression so we tell Duckdb we can't
// push it.
// Example: we support CAST but not TRY_CAST.
// Example: optional filters may fail to parse on our side (we return
// Ok(None)), so we don't allow pushing these.
pub fn can_push_expression(value: &ExpressionRef) -> bool {
    let Some(class) = value.as_class() else {
        return false;
    };
    match class {
        BoundColumnRef(_) => true,
        BoundConstant(_) => true,
        BoundCast(cast) => {
            can_push_cast(&cast, value.return_type()) && can_push_expression(cast.child)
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
                "~~" | "!~~" | "~~*" | "!~~*" => {
                    children.len() == 2 && from_bound_str(children[1]).is_some()
                }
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
                    let col = byte_length(get_item(field.name.as_str(), root()));
                    // byte_length returns u64, strlen expects i64
                    let dtype = DType::Primitive(PType::I64, field.dtype.nullability());
                    let col = cast(col, dtype);
                    Some(col)
                }
                "array_length" | "len" | "length" if list_length_input(&func).is_some() => {
                    Some(build_list_length(get_item(field.name.as_str(), root())))
                }
                _ => None,
            }
        }
        BoundCast(c) => {
            let target = value.return_type();
            if !can_push_cast(&c, target) {
                None
            } else {
                let dtype = DType::from_logical_type(target, field.dtype.nullability())?;
                let col = get_item(field.name.as_str(), root());
                Some(cast(col, dtype))
            }
        }
        _ => None,
    })
}

// If you want to add support for other expressions, also change
// can_push_expression
fn try_from_expression_inner(
    value: &ExpressionRef,
    ctx: ConvertCtx<'_>,
) -> VortexResult<Option<Expression>> {
    let Some(class) = value.as_class() else {
        debug!(
            class_id = ?value.as_class_id(),
            "unknown expression class id"
        );
        return Ok(None);
    };
    Ok(Some(match class {
        BoundRef => {
            let Some(col) = ctx.col_sub else {
                vortex_bail!("BoundRef requested but no column supplied");
            };
            if let Some(scope_dtype) = ctx.scope_dtype
                && let Ok(col_dtype) = col.return_dtype(scope_dtype)
                && let Ok(expected) =
                    DType::from_logical_type(value.return_type(), col_dtype.nullability())
                && !col_dtype.eq_ignore_nullability(&expected)
            {
                return Ok(Some(cast(col.clone(), expected)));
            }
            col.clone()
        }
        BoundColumnRef(col_ref) => {
            let name = col_ref.name.as_ref();
            if name == "file_row_number" {
                return Ok(Some(row_idx()));
            }

            // Duckdb generates some columns (e.g. hive partitions) after we
            // load file data, so filters on these columns can't be evaluated
            if let Some(fields) = ctx.fields {
                let Some(field) = fields.iter().find(|field| field.name == name) else {
                    return Ok(None);
                };
                if ctx.use_projection_exprs
                    && let Some(proj_expr) = &field.projection_expr
                {
                    return Ok(Some(proj_expr.clone()));
                }
            }
            col(name)
        }
        BoundConstant(const_) => lit(Scalar::try_from(const_.value)?),
        BoundComparison(comparison) => {
            let dtype = operand_dtype(comparison.left);

            let Some(left) = try_from_expression_inner(comparison.left, ctx)? else {
                return Ok(None);
            };
            let Some(right) = try_from_expression_inner(comparison.right, ctx)? else {
                return Ok(None);
            };

            match comparison.op {
                DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_NOT_DISTINCT_FROM => {
                    not_distinct_from(&dtype, left, right)
                }
                DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_DISTINCT_FROM => {
                    not(not_distinct_from(&dtype, left, right))
                }
                op => compare(CompareOperator::try_from(op)?, &dtype, left, right),
            }
        }
        BoundBetween(between) => return try_from_between(&between, ctx),
        ExpressionClass::BoundOperator(operator) => match operator.op {
            DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_OPERATOR_NOT
            | DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_OPERATOR_IS_NULL
            | DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_OPERATOR_IS_NOT_NULL => {
                let children: Vec<_> = operator.children().collect();
                vortex_ensure_eq!(children.len(), 1);
                let Some(child) = try_from_expression_inner(children[0], ctx)? else {
                    return Ok(None);
                };
                match operator.op {
                    DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_OPERATOR_NOT => not(child),
                    DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_OPERATOR_IS_NULL => is_null(child),
                    DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_OPERATOR_IS_NOT_NULL => {
                        is_not_null(child)
                    }
                    _ => unreachable!(),
                }
            }
            DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_IN => {
                return try_from_compare_in(operator, ctx, false);
            }
            DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_NOT_IN => {
                return try_from_compare_in(operator, ctx, true);
            }
            _ => {
                debug!(op=?operator.op, "cannot push down operator");
                return Ok(None);
            }
        },
        ExpressionClass::BoundFunction(func) => {
            return try_from_bound_function(&func, value.return_type(), ctx);
        }
        BoundCast(cast_inner) => {
            let target = value.return_type();
            if !can_push_cast(&cast_inner, target) {
                return Ok(None);
            }
            let Some(child) = try_from_expression_inner(cast_inner.child, ctx)? else {
                return Ok(None);
            };
            // We don't know the column's nullability here
            let dtype = DType::from_logical_type(target, Nullability::Nullable)?;
            cast(child, dtype)
        }
        BoundConjunction(conj) => {
            let Some(children) = conj
                .children()
                .map(|c| try_from_expression_inner(c, ctx))
                .collect::<VortexResult<Option<Vec<_>>>>()?
            else {
                return Ok(None);
            };
            match conj.op {
                DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_CONJUNCTION_AND => {
                    and_collect(children).vortex_expect("cannot be empty")
                }
                DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_CONJUNCTION_OR => {
                    or_collect(children).vortex_expect("cannot be empty")
                }
                _ => {
                    vortex_bail!("unexpected operator {:?} in bound conjunction", conj.op)
                }
            }
        }
        ExpressionClass::BoundAggregate(_) => return Ok(None),
    }))
}

/// Returns the dtype of a comparison operand, or [`DType::Null`] when it has no Vortex dtype. The
/// dtype only selects the float semantics of the comparison.
fn operand_dtype(operand: &ExpressionRef) -> DType {
    DType::from_logical_type(operand.return_type(), Nullability::Nullable).unwrap_or(DType::Null)
}

fn try_from_between(
    between: &duckdb::BoundBetween<'_>,
    ctx: ConvertCtx<'_>,
) -> VortexResult<Option<Expression>> {
    let Some(array) = try_from_expression_inner(between.input, ctx)? else {
        return Ok(None);
    };
    let Some(lower) = try_from_expression_inner(between.lower, ctx)? else {
        return Ok(None);
    };
    let Some(upper) = try_from_expression_inner(between.upper, ctx)? else {
        return Ok(None);
    };

    let dtype = operand_dtype(between.input);
    let mode = compare_mode(&dtype);
    if !mode.is_total_order() {
        return Ok(Some(between_with_mode(
            mode,
            array,
            lower,
            between.lower_inclusive,
            upper,
            between.upper_inclusive,
        )));
    }

    let strict = |inclusive: bool| {
        if inclusive {
            StrictComparison::NonStrict
        } else {
            StrictComparison::Strict
        }
    };

    Ok(Some(Between.new_expr(
        BetweenOptions {
            lower_strict: strict(between.lower_inclusive),
            upper_strict: strict(between.upper_inclusive),
        },
        [array, lower, upper],
    )))
}

fn try_from_compare_in(
    operator: BoundOperator,
    ctx: ConvertCtx<'_>,
    not_in: bool,
) -> VortexResult<Option<Expression>> {
    // First child is element, rest form the list.
    let children: Vec<_> = operator.children().collect();
    assert!(children.len() >= 2);
    let Some(element) = try_from_expression_inner(children[0], ctx)? else {
        return Ok(None);
    };

    let Some(list_elements) = children
        .iter()
        .skip(1)
        .map(|c| {
            let Some(value) = try_from_expression_inner(c, ctx)? else {
                return Ok(None);
            };
            Ok(value.as_opt::<Literal>().cloned())
        })
        .collect::<VortexResult<Option<Vec<_>>>>()?
    else {
        return Ok(None);
    };
    let element_dtype = list_elements[0].dtype().clone();
    let mode = compare_mode(&element_dtype);
    let expr = in_list_of_with_mode(element, element_dtype, list_elements, mode)?;
    Ok(Some(if not_in { not(expr) } else { expr }))
}

impl TryFrom<DUCKDB_VX_EXPR_TYPE> for CompareOperator {
    type Error = VortexError;

    fn try_from(value: DUCKDB_VX_EXPR_TYPE) -> VortexResult<Self> {
        Ok(match value {
            DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_INVALID => {
                vortex_bail!("invalid expression")
            }
            DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_EQUAL => CompareOperator::Eq,
            DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_NOTEQUAL => CompareOperator::NotEq,
            DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_LESSTHAN => CompareOperator::Lt,
            DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_GREATERTHAN => CompareOperator::Gt,
            DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_LESSTHANOREQUALTO => {
                CompareOperator::Lte
            }
            DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_GREATERTHANOREQUALTO => {
                CompareOperator::Gte
            }
            _ => vortex_bail!("cannot convert {:?}", value),
        })
    }
}
