//! Minimal single-column predicate matcher for [`super::traits::LeafNode::eval_filter`].

use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::not::Not;
use vortex_array::scalar_fn::builtin::operators::{Compare, CompareOperator};
use vortex_array::scalar_fn::builtin::root::Root;
use vortex_functions::between::Between;
use vortex_functions::is_null::IsNull;

/// A simple single-column predicate extracted from a [`BoundExpression`].
#[derive(Debug, Clone)]
pub enum LeafFilterPredicate {
    /// `col <op> literal` (with `lit <op> col` normalized to `col <flipped_op> lit`).
    Compare {
        op: CompareOperator,
        literal: Scalar,
    },
    /// `col IS NULL`.
    IsNull,
    /// `col IS NOT NULL`.
    IsNotNull,
    /// `col BETWEEN low AND high` with explicit endpoint strictness.
    Between {
        low: Scalar,
        low_strict: bool,
        high: Scalar,
        high_strict: bool,
    },
}

fn is_single_column_target(expr: &BoundExpression) -> bool {
    if expr.is::<Root>() {
        return true;
    }
    if expr.is::<GetItem>() && expr.children().len() == 1 {
        return is_single_column_target(expr.child(0));
    }
    false
}

const fn flip_compare_operator(op: CompareOperator) -> CompareOperator {
    match op {
        CompareOperator::Eq => CompareOperator::Eq,
        CompareOperator::NotEq => CompareOperator::NotEq,
        CompareOperator::Gt => CompareOperator::Lt,
        CompareOperator::Gte => CompareOperator::Lte,
        CompareOperator::Lt => CompareOperator::Gt,
        CompareOperator::Lte => CompareOperator::Gte,
    }
}

/// Extracts a [`LeafFilterPredicate`] from a single-column [`BoundExpression`].
///
/// Returns `None` for any expression shape that is not a simple single-column
/// comparison, `IS NULL`, `IS NOT NULL`, or `BETWEEN`.
#[must_use]
pub fn match_leaf_filter_predicate(expr: &BoundExpression) -> Option<LeafFilterPredicate> {
    if expr.is::<IsNull>() && expr.children().len() == 1 && is_single_column_target(expr.child(0)) {
        return Some(LeafFilterPredicate::IsNull);
    }

    if expr.is::<Not>() && expr.children().len() == 1 {
        let inner = expr.child(0);
        if inner.is::<IsNull>()
            && inner.children().len() == 1
            && is_single_column_target(inner.child(0))
        {
            return Some(LeafFilterPredicate::IsNotNull);
        }
    }

    if let Some(opts) = expr.as_opt::<Compare>()
        && expr.children().len() == 2
    {
        let lhs = expr.child(0);
        let rhs = expr.child(1);
        if is_single_column_target(lhs)
            && let Some(lit) = rhs.as_opt::<Literal>()
        {
            return Some(LeafFilterPredicate::Compare {
                op: opts.operator,
                literal: lit.clone(),
            });
        }
        if is_single_column_target(rhs)
            && let Some(lit) = lhs.as_opt::<Literal>()
        {
            return Some(LeafFilterPredicate::Compare {
                op: flip_compare_operator(opts.operator),
                literal: lit.clone(),
            });
        }
    }

    if let Some(opts) = expr.as_opt::<Between>()
        && expr.children().len() == 3
        && is_single_column_target(expr.child(0))
        && let Some(low) = expr.child(1).as_opt::<Literal>()
        && let Some(high) = expr.child(2).as_opt::<Literal>()
    {
        return Some(LeafFilterPredicate::Between {
            low: low.clone(),
            low_strict: opts.lower_strict.is_strict(),
            high: high.clone(),
            high_strict: opts.upper_strict.is_strict(),
        });
    }

    None
}
