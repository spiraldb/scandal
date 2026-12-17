//! Minimal single-column predicate matcher for [`super::traits::LeafNode::eval_filter`].

use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::not::Not;
use vortex_array::scalar_fn::builtin::operators::{CompareOperator, FloatOrder};
use vortex_functions::between::{Between, StrictComparison};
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
    if expr.is_root() {
        return true;
    }
    if expr.is::<GetItem>() && expr.children().len() == 1 {
        return expr.child(0).is_root();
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

    if expr.is::<IsNotNull>()
        && expr.children().len() == 1
        && is_single_column_target(expr.child(0))
    {
        return Some(LeafFilterPredicate::IsNotNull);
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
        if (lhs.dtype().is_float() || rhs.dtype().is_float())
            && opts.compare_mode().float_order() != FloatOrder::Ieee754
        {
            return None;
        }
        if is_single_column_target(lhs)
            && let Some(lit) = rhs.as_opt::<Literal>()
        {
            return Some(LeafFilterPredicate::Compare {
                op: opts.operator(),
                literal: lit.clone(),
            });
        }
        if is_single_column_target(rhs)
            && let Some(lit) = lhs.as_opt::<Literal>()
        {
            return Some(LeafFilterPredicate::Compare {
                op: flip_compare_operator(opts.operator()),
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
            low_strict: matches!(opts.lower_strict, StrictComparison::Strict),
            high: high.clone(),
            high_strict: matches!(opts.upper_strict, StrictComparison::Strict),
        });
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{and, between, col, get_item, gt, is_not_null, is_null, lit, lt, not, root};
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_error::VortexResult;

    fn test_struct_dtype() -> DType {
        DType::Struct(
            StructFields::new(
                FieldNames::from(["a", "b"]),
                vec![
                    DType::Primitive(PType::I32, Nullability::Nullable),
                    DType::Struct(
                        StructFields::new(
                            FieldNames::from(["c"]),
                            vec![DType::Primitive(PType::I32, Nullability::Nullable)],
                        ),
                        Nullability::NonNullable,
                    ),
                ],
            ),
            Nullability::NonNullable,
        )
    }

    #[test]
    fn matches_compare_and_flipped_compare() -> VortexResult<()> {
        let dt = test_struct_dtype();
        let e1 = gt(col("a"), lit(10i32)).bind(&dt)?;
        assert!(matches!(
            match_leaf_filter_predicate(&e1),
            Some(LeafFilterPredicate::Compare {
                op: CompareOperator::Gt,
                ..
            })
        ));

        let e2 = lt(lit(10i32), col("a")).bind(&dt)?;
        assert!(matches!(
            match_leaf_filter_predicate(&e2),
            Some(LeafFilterPredicate::Compare {
                op: CompareOperator::Gt,
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn matches_null_checks_and_between() -> VortexResult<()> {
        let dt = DType::Primitive(PType::I32, Nullability::Nullable);
        let e_null = is_null(root()).bind(&dt)?;
        assert!(matches!(
            match_leaf_filter_predicate(&e_null),
            Some(LeafFilterPredicate::IsNull)
        ));

        let e_not_null = is_not_null(root()).bind(&dt)?;
        assert!(matches!(
            match_leaf_filter_predicate(&e_not_null),
            Some(LeafFilterPredicate::IsNotNull)
        ));

        let e_not_is_null = not(is_null(root())).bind(&dt)?;
        assert!(matches!(
            match_leaf_filter_predicate(&e_not_is_null),
            Some(LeafFilterPredicate::IsNotNull)
        ));

        let e_between = between(
            root(),
            lit(1i32),
            lit(5i32),
            vortex_functions::between::BetweenOptions {
                lower_strict: StrictComparison::NonStrict,
                upper_strict: StrictComparison::Strict,
            },
        )
        .bind(&dt)?;
        assert!(matches!(
            match_leaf_filter_predicate(&e_between),
            Some(LeafFilterPredicate::Between {
                low_strict: false,
                high_strict: true,
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn rejects_nested_and_compound_expressions() -> VortexResult<()> {
        let dt = test_struct_dtype();
        let nested = gt(get_item("c", col("b")), lit(1i32)).bind(&dt)?;
        assert!(match_leaf_filter_predicate(&nested).is_none());

        let compound = and(gt(col("a"), lit(1i32)), lt(col("a"), lit(5i32))).bind(&dt)?;
        assert!(match_leaf_filter_predicate(&compound).is_none());
        Ok(())
    }
}
