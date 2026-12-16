//! Pure predicate-matcher helper for [`crate::plan::LeafNode::eval_filter`].

use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::{Binary, CompareOperator, Operator};
use vortex_array::scalar_fn::builtin::root::Root;
use vortex_functions::between::{Between, StrictComparison};
use vortex_functions::is_null::IsNull;

/// A simple single-column predicate extracted from a [`BoundExpression`] for
/// [`crate::plan::LeafNode::eval_filter`].
#[derive(Debug, Clone)]
pub enum SimpleColumnPredicate {
    /// `col op lit` (with `lit op col` normalized by flipping `op`).
    Compare { op: CompareOperator, value: Scalar },
    /// `col BETWEEN lower AND upper` with configurable endpoint strictness.
    Between {
        lower: Scalar,
        upper: Scalar,
        lower_strict: StrictComparison,
        upper_strict: StrictComparison,
    },
    /// `col IS NULL`.
    IsNull,
    /// `col IS NOT NULL`.
    IsNotNull,
}

fn is_single_column_ref(expr: &BoundExpression) -> bool {
    if expr.is::<Root>() {
        return true;
    }
    if expr.is::<GetItem>() {
        return expr.children().first().is_some_and(|c| c.is::<Root>());
    }
    false
}

fn flip_compare_op(op: CompareOperator) -> CompareOperator {
    match op {
        CompareOperator::Eq => CompareOperator::Eq,
        CompareOperator::NotEq => CompareOperator::NotEq,
        CompareOperator::Gt => CompareOperator::Lt,
        CompareOperator::Gte => CompareOperator::Lte,
        CompareOperator::Lt => CompareOperator::Gt,
        CompareOperator::Lte => CompareOperator::Gte,
    }
}

impl SimpleColumnPredicate {
    /// Extracts a [`SimpleColumnPredicate`] from `expr`, returning `None` for any
    /// compound, multi-column, or unsupported expression.
    #[must_use]
    pub fn parse(expr: &BoundExpression) -> Option<Self> {
        if expr.is::<IsNull>() {
            let child = expr.children().first()?;
            return is_single_column_ref(child).then_some(Self::IsNull);
        }
        if expr.is::<IsNotNull>() {
            let child = expr.children().first()?;
            return is_single_column_ref(child).then_some(Self::IsNotNull);
        }
        if let Some(opts) = expr.as_opt::<Between>() {
            let [target, lower_expr, upper_expr] = expr.children().as_ref() else {
                return None;
            };
            if !is_single_column_ref(target) {
                return None;
            }
            let lower = lower_expr.as_opt::<Literal>()?.clone();
            let upper = upper_expr.as_opt::<Literal>()?.clone();
            return Some(Self::Between {
                lower,
                upper,
                lower_strict: opts.lower_strict,
                upper_strict: opts.upper_strict,
            });
        }
        if let Some(Operator::Binary(Binary::Compare(op))) = expr.as_opt::<Operator>() {
            let [lhs, rhs] = expr.children().as_ref() else {
                return None;
            };
            if is_single_column_ref(lhs)
                && let Some(lit) = rhs.as_opt::<Literal>()
            {
                return Some(Self::Compare {
                    op: *op,
                    value: lit.clone(),
                });
            }
            if is_single_column_ref(rhs)
                && let Some(lit) = lhs.as_opt::<Literal>()
            {
                return Some(Self::Compare {
                    op: flip_compare_op(*op),
                    value: lit.clone(),
                });
            }
        }
        None
    }
}
