use vortex_array::dtype::{DType, DecimalDType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_expr::{and, col, eq, gt, gt_eq, is_not_null, lit, lt, not, not_eq, or};
use vortex_functions::between::{BetweenOptions, StrictComparison};
use vortex_functions::expr::{between, is_null, not_like};
use vortex_temporal::datetime::{Date, TimeUnit, Timestamp, TimestampOptions};

use super::Cardinality::{Estimate, Exact};
use super::ColumnFacts;
use crate::plan::FieldOrdinal;

fn bounds(lo: i128, hi: i128) -> ColumnFacts {
    ColumnFacts {
        bounds: Some((lo, hi)),
        ..Default::default()
    }
}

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
                    assert_eq!(field, FieldOrdinal(1));
                    bounds(-10, 10)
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
        Exact(1000).filtered(&schema, &filters, |_| ColumnFacts::default()),
        Estimate(200)
    );
    assert_eq!(
        Exact(1000).filtered(&schema, &filters, |f| {
            match f.0 {
                0 => bounds(0, 99),
                _ => bounds(0, 9),
            }
        }),
        Estimate(10)
    );
    assert_eq!(
        Exact(0).filtered(&schema, &filters, |_| ColumnFacts::default()),
        Exact(0)
    );
    assert_eq!(
        Exact(0)
            .extrapolate(2)
            .filtered(&schema, &filters, |_| ColumnFacts::default()),
        Estimate(1)
    );
}

#[test]
fn strict_endpoints_and_wide_domains_never_wrap_or_prove_emptiness() {
    let schema = schema();
    let extremes = |_| bounds(i64::MIN.into(), i64::MAX.into());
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

#[test]
fn disjunction_and_negation_match_three_valued_dense_rows() {
    let dtype = schema();
    // Twenty-one distinct values plus four nulls. SQL NOT never selects null comparisons.
    let facts = ColumnFacts {
        nulls: Some(4),
        ..bounds(-10, 10)
    };
    for a in -12_i64..=12 {
        for b in -12_i64..=12 {
            let denied = or(lt(col("x"), lit(a)), gt(col("x"), lit(b)));
            let retained = and(not(denied.clone()), not_eq(col("x"), lit(3_i64)));
            let inside = (-10..=10).filter(|&i| i >= a && i <= b && i != 3).count() as u64;
            let outside = (-10..=10).filter(|&i| i < a || i > b).count() as u64;
            for (pred, count) in [
                (or(denied.clone(), denied), outside),
                (retained.clone(), inside),
                (or(is_null(col("x")), retained), inside + 4),
            ] {
                assert_eq!(
                    Exact(25).filtered(&dtype, [&pred], |_| facts),
                    Estimate(count.max(1))
                );
            }
        }
    }
}

fn one_field(dtype: DType) -> DType {
    DType::Struct(
        StructFields::new(FieldNames::from(["x"]), vec![dtype]),
        Nullability::NonNullable,
    )
}

#[test]
fn nulls_and_truth_are_independent_of_endpoints() {
    let nullable = one_field(DType::Utf8(Nullability::Nullable));
    let nn = is_not_null(col("x"));
    let excluded = not_like(col("x"), lit("%rare%"));
    for (nulls, expected) in [(0, 100), (20, 80), (100, 0)] {
        let facts = ColumnFacts {
            nulls: Some(nulls),
            ..Default::default()
        };
        for (expr, count) in [
            (nn.clone(), expected),
            (not(nn.clone()), nulls),
            (excluded.clone(), expected * 4 / 5),
            (or(nn.clone(), is_null(col("x"))), 100),
            (lit(true), 100),
            (not(lit(true)), 0),
        ] {
            assert_eq!(
                Exact(100).filtered(&nullable, [&expr], |_| facts),
                Estimate(count.max(1))
            );
        }
    }
    let required = one_field(DType::Utf8(Nullability::NonNullable));
    assert_eq!(
        Exact(100).filtered(&required, [&nn], |_| ColumnFacts::default()),
        Estimate(100)
    );
}

#[test]
fn typed_coordinates_and_wide_decimal_products() {
    let day = |d: i32| Scalar::extension::<Date>(TimeUnit::Days, Scalar::from(d));
    let date = one_field(day(0).dtype().clone());
    let pred = gt(lit(day(-5)), col("x"));
    assert_eq!(
        Exact(20).filtered(&date, [&pred], |_| bounds(-10, 9)),
        Estimate(5)
    );
    let ms = Scalar::extension::<Date>(TimeUnit::Milliseconds, Scalar::from(0_i64));
    assert_eq!(ColumnFacts::coordinate(day(0).dtype(), &ms), None);
    let decimal = |n: i128, scale| {
        Scalar::decimal(
            DecimalValue::I128(n),
            DecimalDType::new(38, scale),
            Nullability::NonNullable,
        )
    };
    let amount = one_field(decimal(0, 2).dtype().clone());
    let pred = lt(col("x"), lit(decimal(0, 2)));
    let width = 10_i128.pow(37);
    assert_eq!(
        Exact(u64::MAX).filtered(&amount, [&pred], |_| bounds(-width, width - 1)),
        Estimate(1_u64 << 63)
    );
    assert_eq!(
        ColumnFacts::coordinate(decimal(0, 2).dtype(), &decimal(1, 3)),
        None
    );
}

#[test]
fn nullable_disjunctions_cost_the_null_and_non_null_branches_once() {
    let dtype = one_field(DType::Utf8(Nullability::Nullable));
    let facts = ColumnFacts {
        nulls: Some(200),
        ..Default::default()
    };
    let excluded = not_like(col("x"), lit("%part%"));
    for (expr, n) in [
        (or(is_null(col("x")), excluded.clone()), 840),
        (and(is_null(col("x")), excluded), 1),
        (not(eq(col("x"), lit("part"))), 640),
    ] {
        assert_eq!(
            Exact(1000).filtered(&dtype, [&expr], |_| facts),
            Estimate(n)
        );
    }
    let no_bounds = ColumnFacts {
        nulls: Some(0),
        ..Default::default()
    };
    assert_eq!(
        Exact(1000).filtered(&schema(), [&not(eq(col("x"), lit(3_i64)))], |_| no_bounds),
        Estimate(800)
    );
    let full = or(gt_eq(col("x"), lit(0_i64)), is_not_null(col("x")));
    assert_eq!(
        Exact(1000).filtered(&schema(), [&full], |_| bounds(0, 99)),
        Estimate(1000)
    );
}

#[test]
fn disjoint_ranges_abandon_the_whole_set_at_the_planning_limit() {
    let expr = (0_i64..128)
        .map(|i| eq(col("x"), lit(2 * i)))
        .reduce(or)
        .expect("nonempty range");
    assert_eq!(
        Exact(1000).filtered(&schema(), [&expr], |_| bounds(0, 999)),
        Estimate(200)
    );
}

#[test]
fn disjoint_files_require_complete_coverage_for_each_fact() {
    let first = ColumnFacts {
        nulls: Some(0),
        bounds: Some((1, 10)),
        exact_extrema: true,
    };
    let other = ColumnFacts {
        nulls: Some(0),
        bounds: Some((11, 20)),
        exact_extrema: true,
    };
    assert_eq!(first.concat(other).non_null_extrema(), Some((1, 20)));
    let incomplete = first.concat(ColumnFacts {
        bounds: None,
        ..other
    });
    assert_eq!(incomplete.null_count(), Some(0));
    assert_eq!(incomplete.integer_bounds(), None);
    for partial in [
        ColumnFacts {
            nulls: None,
            ..other
        },
        ColumnFacts {
            exact_extrema: false,
            ..other
        },
    ] {
        let union = first.concat(partial);
        assert_eq!(union.integer_bounds(), Some((1, 20)));
        assert_eq!(union.non_null_extrema(), None);
    }
}

#[test]
fn timestamp_coordinates_require_matching_unit_and_timezone() {
    let us_naive =
        DType::Extension(Timestamp::new(TimeUnit::Microseconds, Nullability::Nullable).erased());
    let ms_naive =
        DType::Extension(Timestamp::new(TimeUnit::Milliseconds, Nullability::Nullable).erased());
    let us_utc = DType::Extension(
        Timestamp::new_with_tz(
            TimeUnit::Microseconds,
            Some("UTC".into()),
            Nullability::Nullable,
        )
        .erased(),
    );
    assert!(ColumnFacts::supports(&us_naive));
    assert!(ColumnFacts::supports(&ms_naive));
    assert!(ColumnFacts::supports(&us_utc));

    let v = Scalar::extension::<Timestamp>(
        TimestampOptions {
            unit: TimeUnit::Microseconds,
            tz: None,
        },
        Scalar::primitive(1_372_723_200_000_000_i64, Nullability::Nullable),
    );
    assert_eq!(
        ColumnFacts::coordinate(&us_naive, &v),
        Some(1_372_723_200_000_000_i128)
    );
    assert_eq!(ColumnFacts::coordinate(&ms_naive, &v), None);
    assert_eq!(ColumnFacts::coordinate(&us_utc, &v), None);
}

#[test]
fn join_domains_cover_dimension_keys_without_claiming_sparse_keys_are_unique() {
    let keys = [-3_i64, -2, -1, 0, 1, 2];
    for copies in 1..=3 {
        for nulls in 0..=3 {
            let mut domain = bounds(-3, 2);
            domain.nulls = Some(nulls);
            let rows = keys.len() as u64 * copies + nulls;
            assert_eq!(
                domain.estimated_integer_distinct(rows),
                Some(keys.len() as u64)
            );
            if copies == 1 {
                assert_eq!(domain.estimated_integer_distinct(rows - 1), None);
            }
        }
    }
    assert_eq!(
        bounds(i64::MIN.into(), i64::MAX.into()).estimated_integer_distinct(u64::MAX),
        None
    );
}

#[test]
fn filtered_dimension_cannot_offer_more_join_keys_than_rows() {
    let mut key = bounds(1, 900);
    key.nulls = Some(100);
    let output = Exact(1000).filtered(&schema(), &[eq(col("y"), lit(4i64))], |_| bounds(1, 10));
    assert_eq!(output, Estimate(100));
    assert_eq!(
        key.estimated_integer_distinct_after(1000, output),
        Some(100)
    );
    assert_eq!(
        bounds(1, 20).estimated_integer_distinct_after(1000, output),
        Some(20)
    );
    assert_eq!(key.estimated_integer_distinct_after(999, output), None);
}
