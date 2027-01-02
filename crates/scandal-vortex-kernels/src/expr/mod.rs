//! Expression safety and UTF-8 prefix comparisons.

mod contains_any;
#[cfg(feature = "arrow")]
mod rounded;
pub mod utf8_prefix_in;

pub use contains_any::prepare_contains_any;
#[cfg(feature = "arrow")]
pub use rounded::RoundedFloat;
pub use utf8_prefix_in::{Utf8PrefixIn, Utf8PrefixInOptions};

use vortex_array::dtype::DecimalDType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::cast::{Cast, cast_is_infallible_for_values};
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::{boolean::Boolean, operators::BooleanOperator};
use vortex_functions::dynamic::DynamicComparison;
use vortex_functions::dynamic_expression::DynamicExpression;
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};

/// Whether the native cast rounds this decimal only once. The stored integer
/// and the power of ten are then both exact, so every division or product by
/// that power gives the nearest `f64`.
pub fn rounds_once(decimal: DecimalDType) -> bool {
    u32::from(decimal.precision()) <= f64::DIGITS && decimal.scale().unsigned_abs() <= 22
}

#[inline]
pub fn is_infallible_node(node: &BoundExpression) -> bool {
    let Some(f) = node.as_scalar() else {
        return true;
    };
    if f.is::<Literal>() || f.signature().is_infallible() {
        return true;
    }
    f.is::<Cast>() && infallible_cast(node)
}

#[inline]
pub fn infallible_cast(node: &BoundExpression) -> bool {
    node.children().first().is_some_and(|child| {
        (node.dtype().is_nullable() || !child.dtype().is_nullable())
            && cast_is_infallible_for_values(child.dtype(), node.dtype())
    })
}

/// Hoisting an expression must not expose errors on previously guarded rows.
pub fn is_infallible_expr(expr: &BoundExpression) -> bool {
    is_infallible_node(expr) && expr.children().iter().all(is_infallible_expr)
}

pub fn may_fail(expr: &BoundExpression) -> bool {
    match expr.as_opt::<Boolean>() {
        Some(BooleanOperator::And | BooleanOperator::Or) => expr.children().iter().any(may_fail),
        _ if expr.is::<DynamicExpression>() => true,
        _ => !is_infallible_expr(expr),
    }
}

pub fn is_dynamic(expr: &BoundExpression) -> bool {
    expr.is::<DynamicComparison>()
        || expr.is::<DynamicExpression>()
        || matches!(expr.as_opt::<ListTransform>(), Some(ListTransformOptions::Bound(lambda)) if is_dynamic(lambda.body()))
        || expr.children().iter().any(is_dynamic)
}
