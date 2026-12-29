use super::MembershipClause;
use crate::plan::{
    BoundExpression, Expression, FieldOrdinal, FloatOrder, ScalarCompareMode, ScalarFnExprExt, and,
    col, compare_with_mode, eq, get_item, gt, lit, or,
};
use std::sync::Arc;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_error::VortexResult;
use vortex_functions::list_contains::{InList, ListContains};

fn i64_type() -> DType {
    DType::Primitive(PType::I64, Nullability::Nullable)
}

fn table() -> DType {
    let inner = DType::Struct(
        StructFields::new(FieldNames::from(["c", "d"]), vec![i64_type(), i64_type()]),
        Nullability::NonNullable,
    );
    DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b", "f", "s"]),
            vec![
                i64_type(),
                i64_type(),
                DType::Primitive(PType::F64, Nullability::NonNullable),
                inner,
            ],
        ),
        Nullability::NonNullable,
    )
}

fn bind(expr: &Expression) -> VortexResult<BoundExpression> {
    expr.bind(&table())
}

fn i64_list(values: &[i64]) -> Scalar {
    Scalar::list(
        Arc::new(DType::Primitive(PType::I64, Nullability::NonNullable)),
        values.iter().map(|&v| Scalar::from(v)).collect(),
        Nullability::NonNullable,
    )
}

/// `(column, literals)` of every clause, literals rendered for comparison.
fn shape(expr: &Expression) -> VortexResult<Vec<(FieldOrdinal, Vec<String>)>> {
    Ok(MembershipClause::extract_all(&bind(expr)?)
        .into_iter()
        .map(|c| {
            (
                c.column,
                c.literals.iter().map(ToString::to_string).collect(),
            )
        })
        .collect())
}

fn lits(values: &[i64]) -> Vec<String> {
    values
        .iter()
        .map(|v| Scalar::from(*v).to_string())
        .collect()
}

#[test]
fn equality_on_either_side_names_the_column() -> VortexResult<()> {
    assert_eq!(
        shape(&eq(col("b"), lit(7_i64)))?,
        vec![(FieldOrdinal(1), lits(&[7]))]
    );
    assert_eq!(
        shape(&eq(lit(7_i64), col("b")))?,
        vec![(FieldOrdinal(1), lits(&[7]))]
    );
    Ok(())
}

#[test]
fn list_membership_in_both_spellings() -> VortexResult<()> {
    let mode = ScalarCompareMode::new(FloatOrder::Ieee754);
    let list = i64_list(&[1, 2, 3]);
    let contains = ListContains.new_expr(mode, [lit(list.clone()), col("a")]);
    let in_list = InList.new_expr(mode, [col("a"), lit(list)]);
    for expr in [contains, in_list] {
        assert_eq!(shape(&expr)?, vec![(FieldOrdinal(0), lits(&[1, 2, 3]))]);
    }
    Ok(())
}

#[test]
fn conjunction_yields_one_clause_per_membership_conjunct() -> VortexResult<()> {
    let expr = and(
        and(eq(col("a"), lit(1_i64)), gt(col("b"), lit(0_i64))),
        eq(col("b"), lit(5_i64)),
    );
    assert_eq!(
        shape(&expr)?,
        vec![(FieldOrdinal(0), lits(&[1])), (FieldOrdinal(1), lits(&[5]))]
    );
    Ok(())
}

#[test]
fn disjunction_on_one_column_merges_literals() -> VortexResult<()> {
    let expr = or(
        or(eq(col("a"), lit(1_i64)), eq(col("a"), lit(2_i64))),
        eq(lit(3_i64), col("a")),
    );
    assert_eq!(shape(&expr)?, vec![(FieldOrdinal(0), lits(&[1, 2, 3]))]);
    Ok(())
}

/// A clause must be implied by the predicate: any disjunct that is not membership on the same
/// column, with the same float semantics, makes the whole `OR` unusable.
#[test]
fn disjunctions_that_escape_one_column_yield_nothing() -> VortexResult<()> {
    let across_columns = or(eq(col("a"), lit(1_i64)), eq(col("b"), lit(2_i64)));
    let with_range = or(eq(col("a"), lit(1_i64)), gt(col("a"), lit(9_i64)));
    let mixed_float_order = or(
        compare_with_mode(
            CompareOperator::Eq,
            ScalarCompareMode::new(FloatOrder::Ieee754),
            col("f"),
            lit(0.0_f64),
        ),
        compare_with_mode(
            CompareOperator::Eq,
            ScalarCompareMode::new(FloatOrder::TotalOrder),
            col("f"),
            lit(1.0_f64),
        ),
    );
    for expr in [across_columns, with_range, mixed_float_order] {
        assert!(shape(&expr)?.is_empty(), "{expr}");
    }
    Ok(())
}

#[test]
fn nested_membership_requires_a_single_path() -> VortexResult<()> {
    let null = Scalar::null(i64_type());
    let nested = eq(get_item("c", col("s")), lit(1_i64));
    assert!(shape(&eq(col("a"), lit(null)))?.is_empty());
    assert_eq!(shape(&nested)?, vec![(FieldOrdinal(3), lits(&[1]))]);
    assert!(shape(&or(nested, eq(get_item("d", col("s")), lit(1_i64))))?.is_empty());
    Ok(())
}
