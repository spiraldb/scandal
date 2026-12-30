// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

mod aggregate;
mod functions;
mod spatial;

pub use self::aggregate::PushedAggregate;
pub use self::aggregate::try_from_projection_aggregate;
pub use self::functions::can_push_expression;
pub use self::functions::try_from_projection_expression;

use self::functions::integer_cast;
use self::functions::try_from_bound_function;

use scandal::condition::membership::in_list_of;
use tracing::debug;
use vortex::dtype::DType;
use vortex::dtype::Nullability;
use vortex::error::VortexError;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_ensure_eq;
use vortex::expr::Expression;
use vortex::expr::ScalarFnExprExt;
use vortex::expr::and;
use vortex::expr::and_collect;
use vortex::expr::cast;
use vortex::expr::is_not_null;
use vortex::expr::is_null;
use vortex::expr::lit;
use vortex::expr::not;
use vortex::expr::or;
use vortex::expr::or_collect;
use vortex::functions::between::Between;
use vortex::functions::between::BetweenOptions;
use vortex::functions::between::StrictComparison;
use vortex::layout::layouts::row_idx::row_idx;
use vortex::scalar::Scalar;
use vortex::scalar_fn::builtin::literal::Literal;
use vortex::scalar_fn::builtin::operators::CompareOperator;

use crate::convert::compare::between_with_mode;
use crate::convert::compare::compare;
use crate::convert::compare::compare_mode;
use crate::convert::dtype::FromLogicalType;
use crate::convert::table_filter::FilterConjuncts;
use crate::cpp::DUCKDB_TYPE;
use crate::cpp::DUCKDB_VX_EXPR_TYPE;
use crate::duckdb;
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
use crate::projection::DuckdbField;

/// Table filters bind before projection pushdown. Residuals and measures
/// refer to the values produced by the scan.
#[derive(Clone, Copy)]
pub(crate) enum ConvertCtx<'a> {
    Stored(&'a Expression),
    References(&'a [Expression]),
    Output(&'a [DuckdbField]),
    Scan(&'a [DuckdbField]),
    Measure(&'a [DuckdbField], bool),
}

impl<'a> ConvertCtx<'a> {
    fn fields(self) -> Option<&'a [DuckdbField]> {
        match self {
            Self::Stored(_) | Self::References(_) => None,
            Self::Output(fields) | Self::Scan(fields) | Self::Measure(fields, _) => Some(fields),
        }
    }

    fn output(self, name: &str) -> Option<Expression> {
        match self.fields()?.iter().find(|field| field.name == name) {
            Some(field) => Some(field.expression()),
            None if name == "file_row_number" => Some(row_idx()),
            None => None,
        }
    }
}

pub fn try_from_bound_expression(
    value: &ExpressionRef,
    fields: &[DuckdbField],
) -> VortexResult<Option<Expression>> {
    try_from_expression_inner(value, ConvertCtx::Output(fields))
}

/// Converts a grouped aggregate key or measure expression, forwarding any
/// `projection_expr` previously pushed onto the referenced scan column.
pub fn try_from_grouped_expression(
    value: &ExpressionRef,
    fields: &[DuckdbField],
) -> VortexResult<Option<Expression>> {
    grouped(value, fields, false)
}

pub(crate) fn grouped(
    value: &ExpressionRef,
    fields: &[DuckdbField],
    scan: bool,
) -> VortexResult<Option<Expression>> {
    if let Some([condition, yes, no]) = value.single_case() {
        let (Some(test), Some(a), Some(b)) = (
            grouped(condition, fields, scan)?,
            grouped(yes, fields, scan)?,
            grouped(no, fields, scan)?,
        ) else {
            return Ok(None);
        };
        return Ok(Some(vortex::expr::case_when(test, a, b)));
    }
    try_from_expression_inner(value, ConvertCtx::Measure(fields, scan))
}

pub(super) fn try_from_bound_expression_with_col_sub(
    value: &ExpressionRef,
    col_sub: &Expression,
) -> VortexResult<Option<Expression>> {
    try_from_expression_inner(value, ConvertCtx::Stored(col_sub))
}

impl FilterConjuncts {
    /// A complex pushdown may decline the whole expression. A table filter
    /// has already been delegated by DuckDB and must execute every required term.
    pub(crate) fn collect_bound_filter(
        &mut self,
        value: &ExpressionRef,
        ctx: ConvertCtx<'_>,
    ) -> VortexResult<bool> {
        if let Some(BoundConjunction(conj)) = value.as_class()
            && conj.op == DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_CONJUNCTION_AND
        {
            for child in conj.children() {
                if !self.collect_bound_filter(child, ctx)? {
                    return Ok(false);
                }
            }
            return Ok(true);
        }
        let optional = matches!(value.as_class(), Some(ExpressionClass::BoundFunction(_)))
            && value.is_optional_filter();
        if optional
            && let ConvertCtx::Stored(col) = ctx
            && let Some(filter) = super::join_filter::bind(value, col)
        {
            self.push(filter, true);
            return Ok(true);
        }
        if let Some(expr) = try_from_expression_inner(value, ctx)? {
            self.push(expr, optional);
            return Ok(true);
        }
        if !matches!(ctx, ConvertCtx::Stored(_) | ConvertCtx::References(_)) {
            return Ok(false);
        }
        if !optional {
            vortex_bail!("cannot execute required DuckDB table filter {value}");
        }
        Ok(true)
    }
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

// If you want to add support for other expressions, also change
// can_push_expression
fn try_from_expression_inner(
    value: &ExpressionRef,
    ctx: ConvertCtx<'_>,
) -> VortexResult<Option<Expression>> {
    let native = translate(value, ctx);
    if let ConvertCtx::Scan(fields) | ConvertCtx::Measure(fields, true) = ctx
        && !matches!(native, Ok(Some(_)))
        && let Some(expr) = super::opaque::bind(value, fields, false)
    {
        return Ok(Some(expr));
    }
    native
}

pub(crate) fn scan_expression(
    value: &ExpressionRef,
    fields: &[DuckdbField],
) -> VortexResult<Option<Expression>> {
    let native = translate(value, ConvertCtx::Scan(fields));
    if matches!(native, Ok(Some(_))) {
        return native;
    }
    Ok(super::opaque::bind(value, fields, true))
}

fn translate(value: &ExpressionRef, ctx: ConvertCtx<'_>) -> VortexResult<Option<Expression>> {
    let Some(class) = value.as_class() else {
        debug!(
            class_id = ?value.as_class_id(),
            "unknown expression class id"
        );
        return Ok(None);
    };
    Ok(Some(match class {
        BoundRef => {
            match ctx {
                ConvertCtx::Stored(col) => col.clone(),
                ConvertCtx::References(columns) => {
                    // SAFETY: the expression class is BOUND_REF.
                    let index = unsafe { crate::cpp::duckdb_vx_ref_index(value.as_ptr()) };
                    return Ok(columns.get(usize::try_from(index)?).cloned());
                }
                _ => return Ok(None),
            }
        }
        BoundColumnRef(col_ref) => return Ok(ctx.output(col_ref.name.as_ref())),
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
            // Before constant folding DuckDB wraps string literals in
            // CAST(... AS VARCHAR), including the right side of comparisons.
            if target.as_type_id() == DUCKDB_TYPE::DUCKDB_TYPE_VARCHAR
                && let Some(value) = functions::from_bound_str(cast_inner.child)
            {
                return Ok(Some(lit(value)));
            }
            // Group keys and measures are computed only after the filters.
            // A checked cast there (including DuckDB's key compression)
            // cannot run ahead of a guard. Filters must be infallible.
            if (cast_inner.can_throw && !matches!(ctx, ConvertCtx::Measure(_, _)))
                || !integer_cast(&cast_inner, target)
            {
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
    let expr = in_list_of(element, element_dtype, list_elements, mode)?;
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
