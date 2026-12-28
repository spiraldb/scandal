//! What a scan promises of a test that can fail.
use super::scheduler::tests::{Ask, ints, table};
use super::*;
use crate::condition::{InclusiveUpper, Zone};
use crate::plan::{Cell, Plan};
use crate::scan::Wanted;
use scandal::plan::{AggRequest, Emit};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::sum::Sum};
use vortex_array::dtype::Nullability::NonNullable;
use vortex_array::scalar::NumericOperator;
use vortex_expr::{Expression, and, binary, col, gt, lit, lt, or, pack};
use vortex_functions::expr::case_when;

/// Fails where b is zero. Passes for 1 to 11.
fn ratio() -> Expression {
    gt(quotient(), lit(1i64))
}
fn quotient() -> Expression {
    binary(NumericOperator::Div, lit(12i64), col("b"))
}

/// An error counts for a row if all the tests written before it, the host's rows and the deletes kept the row, and
/// for no other. A later test may hide it only by running first, which it does when it is known to be the better buy.
#[test]
fn an_error_counts_only_for_rows_that_the_earlier_tests_kept() {
    for workers in [1, 3] {
        for (cut, n) in [
            (vec![6], 6),
            (vec![1, 2, 6], 2),
            (vec![4, 6], 4),
            (vec![3, 6], 3),
        ] {
            // The rows 1 and 4 fail.
            let plan = || {
                table(vec![
                    ints([0, 9, 2, 3, 9, 5], &[n, 6][(n == 6) as usize..], 0),
                    ints([3, 0, 1, 20, 0, 2], &cut, 100),
                ])
            };
            let run = |plan, filter, rows, wanted| {
                Ask {
                    workers,
                    plan,
                    filter: Some(filter),
                    rows,
                    wanted,
                    emit: None,
                }
                .positions()
            };
            let what = format!("{workers} {cut:?}");
            // An earlier test guards, also one that can fail itself.
            assert_eq!(
                run(
                    plan(),
                    and(lt(col("a"), lit(9i64)), ratio()),
                    None,
                    Wanted::All
                ),
                Ok(vec![0, 2, 5]),
                "{what}"
            );
            let small = lt(binary(NumericOperator::Add, col("a"), lit(1i64)), lit(9i64));
            assert_eq!(
                run(plan(), and(small, ratio()), None, Wanted::All),
                Ok(vec![0, 2, 5]),
                "{what}"
            );
            // So do the rows of the host, and deletes.
            let given = RowSet::from_ranges([0..1, 2..4, 5..6]);
            assert_eq!(
                run(plan(), ratio(), Some(given), Wanted::All),
                Ok(vec![0, 2, 5]),
                "{what}"
            );
            let gone = RowSet::from_ranges([1..2, 4..5]);
            let less = Arc::new(Plan::deleting(plan(), Cell::ready(gone)).unwrap());
            assert_eq!(
                run(less, ratio(), None, Wanted::All),
                Ok(vec![0, 2, 5]),
                "{what}"
            );
            // Within one test, OR and CASE choose what is looked at.
            let either = or(gt(col("a"), lit(8i64)), ratio());
            assert_eq!(
                run(plan(), either, None, Wanted::All),
                Ok(vec![0, 1, 2, 4, 5]),
                "{what}"
            );
            // Nothing else hides an error, nor does a test of the same price behind it.
            assert!(run(plan(), ratio(), None, Wanted::All).is_err(), "{what}");
            assert!(
                run(
                    plan(),
                    and(lt(col("a"), lit(100i64)), ratio()),
                    None,
                    Wanted::All
                )
                .is_err(),
                "{what}"
            );
            assert!(
                run(
                    plan(),
                    and(ratio(), lt(col("a"), lit(9i64))),
                    None,
                    Wanted::All
                )
                .is_err(),
                "{what}"
            );
            // Unless a limit is met before the row.
            assert_eq!(
                run(plan(), ratio(), None, Wanted::First(1)),
                Ok(vec![0]),
                "{what}"
            );
            assert!(
                run(plan(), ratio(), None, Wanted::First(2)).is_err(),
                "{what}"
            );
        }
    }
}

/// CASE guards an output and the input of an aggregate as well.
#[test]
fn a_branch_that_is_not_taken_cannot_fail_the_output() {
    {
        let safe = || case_when(gt(col("b"), lit(0i64)), quotient(), lit(0i64));
        let plan = table(vec![
            ints([0; 4], &[4], 0),
            ints([3, 0, 1, 0], &[3, 4], 100),
        ]);
        let ask = |emit: Emit| {
            Ask {
                workers: 1,
                plan: plan.clone(),
                filter: None,
                rows: None,
                wanted: Wanted::All,
                emit: Some(emit),
            }
            .output()
        };
        let emit = Emit::Project(
            pack([("x", safe())], NonNullable)
                .bind(plan.dtype())
                .unwrap(),
        );
        assert_eq!(
            ask(emit).unwrap(),
            [[Some(4)], [Some(0)], [Some(12)], [Some(0)]],
            ""
        );
        let sum = AggRequest::expr(
            safe().bind(plan.dtype()).unwrap(),
            Sum.bind(Default::default()),
        );
        assert_eq!(
            ask(Emit::scalar_aggregate(vec![sum.clone()])).unwrap(),
            [[Some(16)]],
            ""
        );
        assert!(
            ask(Emit::Project(
                pack([("x", quotient())], NonNullable)
                    .bind(plan.dtype())
                    .unwrap()
            ))
            .is_err(),
            ""
        );
    }
}

#[test]
fn topn_must_test_even_a_losing_file_for_errors() {
    let files = vec![
        table(vec![ints([1], &[1], 0), ints([1], &[1], 100)]),
        table(vec![ints([2], &[1], 200), ints([0], &[1], 300)]),
    ];
    let root = files[0].dtype().clone();
    let zones = [1i64, 2].map(|v| Zone {
        min: Some(v.into()),
        upper: Some(InclusiveUpper(v.into())),
        null_count: Some(0),
        ..Default::default()
    });
    let catalog = ZoneTable::from_zones(
        col("a").bind(&root).unwrap().dtype().clone(),
        vec![1, 2].into(),
        &zones,
        &mut vortex_array::ExecutionCtx::new(scandal::session::new_scan_session()),
    )
    .unwrap();
    let plan = Arc::new(Plan::concat(root.clone(), files).unwrap())
        .with_catalog(move |i| (i == 0).then(|| Cell::ready(catalog.clone())))
        .unwrap();
    let wanted = |limit| {
        Wanted::TopN(crate::scan::TopN {
            keys: vec![crate::scan::OrderKey {
                expr: col("a").bind(&root).unwrap(),
                descending: false,
                nulls_first: false,
            }],
            limit,
            offset: 0,
            complete: true,
            float_order: crate::plan::FloatOrder::TotalOrder,
        })
    };
    let ask = |limit| Ask {
        workers: 1,
        plan: plan.clone(),
        filter: Some(ratio()),
        rows: None,
        wanted: wanted(limit),
        emit: None,
    };
    assert!(ask(1).positions().is_err());
    assert_eq!(ask(0).positions(), Ok(vec![]));
}
