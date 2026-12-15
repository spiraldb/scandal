use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_expr::{and, col, eq, gt, gt_eq, lit, lt, or};
use vortex_functions::between::{BetweenOptions, StrictComparison};
use vortex_functions::expr::between;

use super::Cardinality::{Estimate, Exact};
use crate::plan::FieldId;

fn schema() -> DType {
    DType::Struct(
        StructFields::new(
            FieldNames::from(["x", "y"]),
            vec![DType::Primitive(PType::I64, Nullability::Nullable); 2],
        ),
        Nullability::NonNullable,
    )
}

#[test]
fn intersections_match_dense_rows_independent_of_predicate_grouping() {
    let schema = schema();
    for lo in -12_i64..=12 {
        for hi in -12_i64..=12 {
            let low = gt_eq(col("y"), lit(lo));
            let high = gt(lit(hi), col("y"));
            let together = and(high.clone(), low.clone());
            let expected = (-10..=10).filter(|&x| x >= lo && x < hi).count() as u64;
            let bounded = between(
                col("y"),
                lit(lo),
                lit(hi),
                BetweenOptions {
                    lower_strict: StrictComparison::NonStrict,
                    upper_strict: StrictComparison::Strict,
                },
            );
            for group in [
                &[bounded][..],
                &[together][..],
                &[low.clone(), high, low][..],
            ] {
                let mut calls = 0;
                let rows = Exact(21).filtered(&schema, group, |field| {
                    calls += 1;
                    assert_eq!(field, FieldId(1));
                    Some((-10, 10))
                });
                assert_eq!(calls, 1);
                assert_eq!(rows, Estimate(expected.max(1)));
            }
        }
    }
}

#[test]
fn repeated_and_correlated_filters_do_not_multiply_discounts() {
    let schema = schema();
    let x = eq(col("x"), lit(3_i64));
    let y = eq(lit(4_i64), col("y"));
    let either = or(x.clone(), y.clone());
    let filters = [x, y, either];
    assert_eq!(
        Exact(1000).filtered(&schema, &filters, |_| None),
        Estimate(200)
    );
    assert_eq!(
        Exact(1000).filtered(&schema, &filters, |f| {
            match f.0 {
                0 => Some((0, 99)),
                _ => Some((0, 9)),
            }
        }),
        Estimate(10)
    );
    assert_eq!(Exact(0).filtered(&schema, &filters, |_| None), Exact(0));
    assert_eq!(
        Exact(0)
            .extrapolate(2)
            .filtered(&schema, &filters, |_| None),
        Estimate(1)
    );
}

#[test]
fn strict_endpoints_and_wide_domains_never_wrap_or_prove_emptiness() {
    let schema = schema();
    let extremes = |_| Some((i64::MIN, i64::MAX));
    for (filter, n) in [
        (lt(col("y"), lit(i64::MIN)), 1),
        (gt(col("x"), lit(i64::MAX)), 1),
        (lt(col("x"), lit(0_i64)), 1_u64 << 63),
        (gt_eq(col("x"), lit(i64::MIN)), u64::MAX),
    ] {
        assert_eq!(
            Exact(u64::MAX).filtered(&schema, [&filter], extremes),
            Estimate(n)
        );
    }
    assert_eq!(Exact(u64::MAX).extrapolate(2), Estimate(u64::MAX));
}

#[test]
fn combined_counts_preserve_uncertainty_and_cannot_certify_deletes() {
    let exact = Exact(3).concat(Exact(7));
    assert_eq!(exact, Exact(10));
    assert!(!exact.may_have_deletes(crate::RowDomain::Exact(10)));
    assert!(exact.may_have_deletes(crate::RowDomain::Estimated(10)));
    assert!(exact.may_have_deletes(crate::RowDomain::Exact(11)));
    let mixed = Exact(3).concat(Estimate(7));
    assert_eq!(mixed, Estimate(10));
    assert!(mixed.may_have_deletes(crate::RowDomain::Exact(10)));
    assert_eq!(Exact(u64::MAX).concat(Exact(1)), Estimate(u64::MAX));
}
