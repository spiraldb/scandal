//! Expression safety and UTF-8 prefix comparisons.

use vortex_functions::like::LikeOptions;

pub mod utf8_prefix_in;

pub use utf8_prefix_in::{Utf8PrefixIn, Utf8PrefixInOptions, next_utf8_prefix};

use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::cast::{Cast, cast_is_infallible_for_values};
use vortex_array::scalar_fn::builtin::literal::Literal;

pub(crate) fn is_infallible_node(node: &BoundExpression) -> bool {
    let Some(f) = node.as_scalar() else {
        return true;
    };
    if f.is::<Literal>() || f.signature().is_infallible() {
        return true;
    }
    f.is::<Cast>() && infallible_cast(node)
}

pub(crate) fn infallible_cast(node: &BoundExpression) -> bool {
    node.children().first().is_some_and(|child| {
        (node.dtype().is_nullable() || !child.dtype().is_nullable())
            && cast_is_infallible_for_values(child.dtype(), node.dtype())
    })
}

/// Hoisting an expression must not expose errors on previously guarded rows.
pub(crate) fn is_infallible_expr(expr: &BoundExpression) -> bool {
    is_infallible_node(expr) && expr.children().iter().all(is_infallible_expr)
}

/// A case-sensitive substring that can be searched verbatim in UTF-8 bytes.
pub fn like_substring(options: LikeOptions, pattern: &str) -> Option<&str> {
    if options.case_insensitive {
        return None;
    }
    pattern
        .strip_prefix('%')?
        .strip_suffix('%')
        .filter(|s| !s.is_empty() && !s.contains(['%', '_', '\\']))
}
