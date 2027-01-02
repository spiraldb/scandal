//! DuckDB resolves list_sum and list_count to list_aggr. Preserve its
//! accumulator type, including the widening cast it inserts below SUM.
use super::ConvertCtx;
use super::functions::from_bound_str;
use crate::convert::dtype::FromLogicalType;
use crate::cpp::{self, DUCKDB_TYPE, DUCKDB_VX_EXPR_TYPE};
use crate::duckdb::{BoundFunction, ExpressionClass, ExpressionRef, LogicalTypeRef};
use scandal_vortex_kernels::list_reduce::{Element, ListReduce, Reduction};
use vortex::dtype::{DType, Nullability};
use vortex::expr::{Expression, ScalarFnExprExt};
use vortex::scalar::Scalar;

/// Precision 39 is a carrier for the unscaled signed accumulator. Reuse
/// that mapping when a saved projection is reconstructed.
pub(crate) fn wide_list_sum(expr: &Expression) -> bool {
    matches!(expr.as_opt::<ListReduce>(), Some(Reduction::WideSum(_)))
}

pub(super) fn reduction(
    func: &BoundFunction<'_>,
    output: &LogicalTypeRef,
    ctx: ConvertCtx<'_>,
) -> Option<Expression> {
    let mut children = func.children();
    let input = children.next()?;
    let name = from_bound_str(children.next()?)?;
    if children.next().is_some()
        || input.return_type().as_type_id() != DUCKDB_TYPE::DUCKDB_TYPE_LIST
    {
        return None;
    }
    let (list, op) = if name.eq_ignore_ascii_case("count")
        && output.as_type_id() == DUCKDB_TYPE::DUCKDB_TYPE_BIGINT
    {
        (input, Reduction::Count)
    } else if name.eq_ignore_ascii_case("sum")
        && output.as_type_id() == DUCKDB_TYPE::DUCKDB_TYPE_HUGEINT
    {
        let (list, element) = match input.as_class()? {
            ExpressionClass::BoundCast(cast)
                if input.return_type().list_child_type().as_type_id()
                    == DUCKDB_TYPE::DUCKDB_TYPE_HUGEINT =>
            {
                (cast.child, Element::Value)
            }
            ExpressionClass::BoundFunction(transform)
                if transform.scalar_function.name() == "list_transform" =>
            {
                let mut args = transform.children();
                let list = args.next()?;
                let body = args.next()?.unary_lambda()?;
                if args.next().is_some() {
                    return None;
                }
                (list, predicate(body)?)
            }
            _ => (input, Element::Value),
        };
        (list, Reduction::WideSum(element))
    } else {
        return None;
    };
    if list.return_type().as_type_id() != DUCKDB_TYPE::DUCKDB_TYPE_LIST
        || !list.return_type().list_child_type().is_primitive_integer()
    {
        return None;
    }
    let ExpressionClass::BoundColumnRef(col) = list.as_class()? else {
        return None;
    };
    Some(ListReduce.new_expr(op, [ctx.output(col.index)?]))
}

fn predicate(expr: &ExpressionRef) -> Option<Element> {
    let parameter = |e: &ExpressionRef| {
        matches!(e.as_class(), Some(ExpressionClass::BoundRef))
            // SAFETY: this is a bound reference in a one-argument lambda.
            && unsafe { cpp::duckdb_vx_ref_index(e.as_ptr()) } == 0
    };
    match expr.as_class()? {
        ExpressionClass::BoundOperator(op)
            if op.op == DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_OPERATOR_IS_NOT_NULL =>
        {
            parameter(op.children().next()?).then_some(Element::IsValid)
        }
        ExpressionClass::BoundComparison(c)
            if c.op == DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_EQUAL =>
        {
            let (arg, value) = if parameter(c.left) {
                (c.left, c.right)
            } else {
                (c.right, c.left)
            };
            if !parameter(arg) || !value.return_type().is_primitive_integer() {
                return None;
            }
            // DuckDB keeps the literal cast inside the lambda. Fold only
            // exact integer casts and leave overflow to its normal executor.
            let literal = match value.as_class()? {
                ExpressionClass::BoundCast(cast) => cast.child,
                _ => value,
            };
            let ExpressionClass::BoundConstant(c) = literal.as_class()? else {
                return None;
            };
            if !literal.return_type().is_primitive_integer() {
                return None;
            }
            let dtype =
                DType::from_logical_type(value.return_type(), Nullability::Nullable).ok()?;
            let scalar = Scalar::try_from(c.value).ok()?.cast(&dtype).ok()?;
            Element::equals(&scalar)
        }
        _ => None,
    }
}
