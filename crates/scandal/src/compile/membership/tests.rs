use std::sync::Arc;

use vortex_array::IntoArray;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_functions::list_contains::{InList, ListContains, PreparedSet};

use super::MembershipClause;
use crate::cache::{CanonicalFingerprint, PlanCacheIdentity};
use crate::compile::{DictPushdownEligibility, EvidenceEvaluator, ScanProgram};
use crate::io::ObjectIdentity;
use crate::plan::{
    BoundExpression, Expression, FieldOrdinal, FloatOrder, ScalarCompareMode, ScalarFnExprExt, and,
    col, compare_with_mode, eq, get_item, gt, lit, or,
};
use vortex_array::scalar_fn::builtin::operators::CompareOperator;

fn i64_type() -> DType {
    DType::Primitive(PType::I64, Nullability::Nullable)
}

fn table() -> DType {
    let inner = DType::Struct(
        StructFields::new(FieldNames::from(["c"]), vec![i64_type()]),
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
fn compiled_membership_shares_one_set_across_filter_roots() -> VortexResult<()> {
    let mode = ScalarCompareMode::new(FloatOrder::Ieee754);
    let hit = Scalar::primitive(7_i64, Nullability::Nullable);
    let list = Scalar::list(
        Arc::new(i64_type()),
        vec![hit.clone(), Scalar::null(i64_type()), hit.clone()],
        Nullability::NonNullable,
    );
    let input = PrimitiveArray::from_option_iter([Some(7_i64), Some(8), None]).into_array();
    let plan = PlanCacheIdentity::new("vortex", ObjectIdentity::immutable("keys", "v1"), 0..3);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    for (expr, list_idx, miss) in [
        (
            InList.new_expr(mode, [col("a"), lit(list.clone())]),
            1,
            None,
        ),
        (
            ListContains.new_expr(mode, [lit(list), col("a")]),
            0,
            Some(false),
        ),
    ] {
        let raw = bind(&expr)?;
        let fingerprint =
            CanonicalFingerprint::conjunct_key(&plan, &raw, &table()).expect("static list");
        let program = ScanProgram::project_all(&table(), Some(raw));
        let filter = &program.conjuncts[0];
        let (_, column) = filter.single_col_expr.as_ref().expect("column filter");
        let (_, path) = filter.single_path_expr.as_ref().expect("path filter");
        let set = filter.eval.child(list_idx).as_::<PreparedSet>();
        for rooted in [column, path] {
            let other = rooted.child(list_idx).as_::<PreparedSet>();
            assert!(std::ptr::eq(
                set.elements(&mut ctx)?,
                other.elements(&mut ctx)?
            ));
        }
        assert_eq!(
            filter.dict_pushdown,
            DictPushdownEligibility::Eligible(FieldOrdinal(0))
        );
        if filter.eval.is::<InList>() {
            assert_eq!(
                filter.eq_set.as_ref().expect("IN keys").values.as_slice(),
                std::slice::from_ref(&hit)
            );
        }
        assert_eq!(
            CanonicalFingerprint::conjunct_key(&plan, &filter.eval, &table()),
            Some(fingerprint)
        );

        // A null list element makes a SQL IN miss unknown. ListContains ignores it.
        let result = input
            .clone()
            .apply_bound(column)?
            .execute::<BoolArray>(&mut ctx)?;
        let valid = BoolArrayExt::validity(&result).execute_mask(result.len(), &mut ctx)?;
        let bits = result.to_bit_buffer();
        let actual = valid
            .iter()
            .zip(bits.iter())
            .map(|(ok, bit)| ok.then_some(bit));
        assert!(actual.eq([Some(true), miss, None]));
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
fn null_literals_and_nested_fields_yield_nothing() -> VortexResult<()> {
    let null = Scalar::null(i64_type());
    let nested = eq(get_item("c", col("s")), lit(1_i64));
    for expr in [eq(col("a"), lit(null)), nested] {
        assert!(shape(&expr)?.is_empty(), "{expr}");
    }
    Ok(())
}
