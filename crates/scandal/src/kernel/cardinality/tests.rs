use vortex_array::dtype::{DType, DecimalDType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_expr::{and, col, eq, gt, gt_eq, is_not_null, lit, lt, not, not_eq, or};
use vortex_functions::between::{BetweenOptions, StrictComparison};
use vortex_functions::expr::{between, in_list_of, is_null, not_like};
use vortex_temporal::datetime::{Date, TimeUnit, Timestamp, TimestampOptions};

use super::Cardinality::{Estimate, Exact};
use super::ColumnFacts;
use crate::condition::{InclusiveUpper, Zone};
use crate::plan::FieldOrdinal;

pub(super) fn bounds(lo: i128, hi: i128) -> ColumnFacts {
    let ty = DType::Primitive(PType::I64, Nullability::Nullable);
    ColumnFacts::from_zones(
        &ty,
        None,
        [Some((
            Scalar::from(i64::try_from(lo).unwrap()),
            Scalar::from(i64::try_from(hi).unwrap()),
        ))],
    )
}

pub(super) fn schema() -> DType {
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
                assert_eq!(rows, Estimate(expected));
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
fn strict_endpoints_and_wide_domains_never_wrap() {
    let schema = schema();
    let extremes = |_| bounds(i64::MIN.into(), i64::MAX.into());
    for (filter, n) in [
        (lt(col("y"), lit(i64::MIN)), 0),
        (gt(col("x"), lit(i64::MAX)), 0),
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
    let mixed = Exact(3).concat(Estimate(7));
    assert_eq!(mixed, Estimate(10));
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
                    Exact(25).filtered(&dtype, [&pred], |_| facts.clone()),
                    Estimate(count)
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
                Exact(100).filtered(&nullable, [&expr], |_| facts.clone()),
                Estimate(count)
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
        Exact(20).filtered(&date, [&pred], |_| ColumnFacts::from_zones(
            day(0).dtype(),
            None,
            [Some((day(-10), day(9)))]
        )),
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
        Exact(u64::MAX).filtered(&amount, [&pred], |_| ColumnFacts::from_zones(
            decimal(0, 2).dtype(),
            None,
            [Some((decimal(-width, 2), decimal(width - 1, 2)))]
        )),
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
        (and(is_null(col("x")), excluded), 0),
        (not(eq(col("x"), lit("part"))), 640),
    ] {
        assert_eq!(
            Exact(1000).filtered(&dtype, [&expr], |_| facts.clone()),
            Estimate(n)
        );
    }
    let no_bounds = ColumnFacts {
        nulls: Some(0),
        ..Default::default()
    };
    assert_eq!(
        Exact(1000).filtered(&schema(), [&not(eq(col("x"), lit(3_i64)))], |_| no_bounds
            .clone()),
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
        ..bounds(1, 10)
    };
    let other = ColumnFacts {
        nulls: Some(0),
        ..bounds(11, 20)
    };
    assert_eq!(
        first.clone().concat(other.clone()).integer_bounds(),
        Some((1, 20))
    );
    let incomplete = first.clone().concat(ColumnFacts {
        domain: Default::default(),
        ..other.clone()
    });
    assert_eq!(incomplete.null_count(), Some(0));
    assert_eq!(incomplete.integer_bounds(), None);
    let union = first.concat(ColumnFacts {
        nulls: None,
        ..other
    });
    assert_eq!(union.integer_bounds(), Some((1, 20)));
    assert_eq!(union.null_count(), None);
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
fn dense_domain_estimates_against_uniform_and_skewed_counts() {
    // Skew changes the frequency of a key, not the population of a dense
    // domain. The frequency estimate must never be advertised as exact.
    for skew in [false, true] {
        let values: Vec<_> = (0_i64..32)
            .flat_map(|k| std::iter::repeat_n(k, if skew && k == 0 { 33 } else { 1 }))
            .collect();
        let facts = bounds(0, 31);
        let rows = values.len() as u64;
        let distinct = values.chunk_by(|a, b| a == b).count() as u64;
        assert_eq!(facts.estimated_integer_distinct(rows), Some(distinct));
        let mut differs = false;
        for k in 0..32 {
            let actual = values.iter().filter(|&&v| v == k).count() as u64;
            let result =
                Exact(rows).filtered(&schema(), &[eq(col("x"), lit(k))], |_| facts.clone());
            assert_eq!(result, Estimate(rows / distinct));
            differs |= result.rows() != actual;
        }
        assert_eq!(differs, skew);
    }
}

#[test]
fn membership_intersects_the_other_constraints_once() -> vortex_error::VortexResult<()> {
    let keys = [-2_i64, 2, 2, 3, 5, 7, 11, 13, 17, 19, 23, 29];
    let member = in_list_of(
        col("x"),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        keys.into_iter().map(Scalar::from).collect(),
    )?;
    for limit in [0, 3, 10, 18000] {
        for invert in [false, true] {
            let predicate = if invert {
                not(member.clone())
            } else {
                member.clone()
            };
            let expected = (1..=18000)
                .filter(|i| *i <= limit && (keys.contains(i) != invert))
                .count() as u64;
            let actual = Exact(18000).filtered(
                &schema(),
                &[predicate, lt(col("x"), lit(limit + 1))],
                |_| bounds(1, 18000),
            );
            assert_eq!(actual, Estimate(expected));
        }
    }
    Ok(())
}

#[test]
fn constant_string_domain_excludes_nulls_even_in_a_disjunction() {
    let ty = DType::Utf8(Nullability::Nullable);
    let facts = ColumnFacts::from_zones(
        &ty,
        Some(2),
        [Some((Scalar::from("same"), Scalar::from("same")))],
    );
    let member = in_list_of(col("x"), ty.clone(), vec!["same".into()]).unwrap();
    let with_null = in_list_of(
        col("x"),
        ty.clone(),
        vec!["same".into(), Scalar::null(ty.clone())],
    )
    .unwrap();
    let inside = between(
        col("x"),
        lit("a"),
        lit("z"),
        BetweenOptions {
            lower_strict: StrictComparison::NonStrict,
            upper_strict: StrictComparison::NonStrict,
        },
    );
    let table = one_field(ty);
    let other = eq(col("x"), lit("other"));
    let same = eq(col("x"), lit("same"));
    for (expr, rows) in [
        (other.clone(), 0),
        (lt(col("x"), lit("same")), 0),
        (gt_eq(col("x"), lit("same")), 8),
        (or(other, same.clone()), 8),
        (or(is_null(col("x")), same), 10),
        (or(is_null(col("x")), member), 10),
        (or(is_null(col("x")), with_null), 10),
        (or(is_null(col("x")), inside), 10),
    ] {
        assert_eq!(
            Exact(10).filtered(&table, &[expr], |_| facts.clone()),
            Estimate(rows)
        );
    }
}

#[test]
fn disjoint_conjunctions_retain_the_limiting_field() {
    let arm = |x: i64| and(eq(col("x"), lit(x)), lt(col("y"), lit(7_i64)));
    let domain = |_: FieldOrdinal| bounds(0, 9);
    for b in [0_i64, 2, 4] {
        let pred = or(arm(0), or(arm(b), arm(4)));
        // Fully correlated x=y. Repeated arms must be counted only once.
        let count = (0..10).filter(|&x| [0, b, 4].contains(&x) && x < 7).count();
        assert_eq!(
            Exact(10).filtered(&schema(), &[pred], domain),
            Estimate(count as u64)
        );
    }
}

#[test]
fn hinted_dictionary_intersections_match_a_cartesian_product() -> vortex_error::VortexResult<()> {
    let ty = DType::Utf8(Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["x", "y"]), vec![ty.clone(), ty.clone()]),
        Nullability::NonNullable,
    );
    let left = ["a", "b", "c", "d"];
    let right = ["e", "f", "g"];
    let hint = |field: FieldOrdinal| {
        let (n, lo, hi) = if field.0 == 0 {
            (4, "a", "d")
        } else {
            (3, "e", "g")
        };
        ColumnFacts::zone(
            Zone {
                min: Some(lo.into()),
                upper: Some(InclusiveUpper(hi.into())),
                null_count: Some(0),
                estimated_distinct: Some(n),
                ..Zone::default()
            },
            12,
        )
    };
    for mask in 1..16 {
        let keys = left
            .into_iter()
            .enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0)
            .map(|(_, k)| k)
            .collect::<Vec<_>>();
        let predicate = in_list_of(
            col("x"),
            ty.clone(),
            keys.iter()
                .copied()
                .chain([keys[0], "outside"])
                .map(Scalar::from)
                .collect(),
        )?;
        let disjunction = keys
            .iter()
            .map(|&key| eq(col("x"), lit(key)))
            .reduce(or)
            .unwrap();
        let y = eq(col("y"), lit("e"));
        let expected = left
            .iter()
            .flat_map(|x| right.iter().map(move |y| (x, y)))
            .filter(|(x, y)| keys.contains(x) && **y == "e")
            .count() as u64;
        for x in [predicate, disjunction] {
            let scan = Exact(12).estimate(&dtype, [&x, &y, &y], hint);
            assert_eq!(scan.cardinality(), Estimate(expected));
            assert_eq!(
                scan.distinct(FieldOrdinal(0), &hint(FieldOrdinal(0)), None),
                Some(Estimate(expected))
            );
        }
    }
    let sparse = bounds(0, 99).sample(bounds(100, 199), 2);
    assert_eq!(
        Exact(10).filtered(&schema(), [&eq(col("x"), lit(2_i64))], |_| sparse.clone()),
        Estimate(2)
    );
    Ok(())
}

#[test]
fn joint_key_estimate_balances_independent_and_correlated_populations() {
    let x = eq(col("x"), lit(1_i64));
    let y = eq(col("y"), lit(1_i64));
    for n in [2_i64, 3, 4, 10] {
        let rows = n.pow(4);
        let count = |aligned: bool| {
            (0..rows)
                .filter(|&i| i % n == 1 && (if aligned { i } else { i / n }) % n == 1)
                .count() as u64
        };
        let facts = |_| bounds(0, i128::from(n - 1)).with_distinct(Some(n as u64));
        let input = Exact(rows as u64);
        let independent = count(false);
        let aligned = count(true);
        for filters in [[&x, &y, &x], [&y, &x, &y]] {
            let estimate = input.filtered(&schema(), filters, facts);
            // The row estimate rounds the geometric mean down.
            let product = independent * aligned;
            assert!(estimate.rows().pow(2) <= product);
            assert!(product < (estimate.rows() + 1).pow(2));
            assert_eq!(estimate.exact_rows(), None);
        }
    }
}
