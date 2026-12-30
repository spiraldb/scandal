use super::*;
use rustc_hash::FxHashSet as HashSet;
use scandal::condition::InclusiveUpper;
use scandal::plan::{AggRequest, Emit, UnnestNullHandling, UnnestSpec};
use scandal::plan::{Span, Step};
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::fns::{
    count::Count, max::Max, min::Min, null_count::NullCount, sum::Sum,
};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts};
use vortex_array::arrays::ListArray;
use vortex_array::dtype::DecimalDType;
use vortex_array::scalar::DecimalValue;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_functions::expr::case_when;

fn data(offset: u64, base: i64) -> ColumnPlan {
    Plan::array(
        4,
        ints([0]).dtype().clone(),
        Span {
            object: 0,
            offset,
            len: 4096,
        },
        move |_| Ok(PrimitiveArray::from_iter(base..base + 4).into_array()),
    )
}

fn table(z: Zone) -> ZoneTable {
    ZoneTable::from_zones(
        ints([0]).dtype().clone(),
        vec![4].into(),
        &[z],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap()
}

fn claim(base: i64) -> Zone {
    Zone {
        min: Some(base.into()),
        upper: Some(InclusiveUpper((base + 3).into())),
        null_count: Some(0),
        ..Default::default()
    }
}

fn measures(p: &Plan) -> Emit {
    let opts = NumericalAggregateOpts::default();
    let mut requests = vec![AggRequest::row_count()];
    for f in [
        Count.bind(opts),
        NullCount.bind(EmptyOptions),
        Min.bind(opts),
        Max.bind(opts),
        Sum.bind(opts),
    ] {
        requests.push(AggRequest::top_field(p.dtype(), FieldOrdinal(0), f).unwrap());
    }
    Emit::scalar_aggregate(requests)
}

#[test]
fn buy_only_a_profitable_table_and_emit_exact_states() {
    for cost in [32, 65536] {
        let stats = table(Zone {
            min_exact: true,
            max_exact: true,
            sum: Some(10i64.into()),
            ..claim(1)
        });
        let cell = Cell::read(
            Span {
                object: 0,
                offset: 20_000,
                len: cost,
            },
            move |_| Ok(Step::Ready(stats.clone(), 0)),
        );
        let p = group(vec![Arc::new(
            data(0, 1).with_evidence(Evidence::zones(cell)),
        )]);
        let (rows, reads) = run_on(p.clone(), measures(&p), None, Wanted::All, NO_WAIT);
        // Even a small map risks a second trip for just 4 KiB of data.
        let (disk_rows, disk_reads) = run(p.clone(), measures(&p), None, Wanted::All);
        assert_eq!(disk_rows, rows);
        assert_eq!(disk_reads, [0]);
        assert_eq!(reads, if cost == 32 { vec![20_000] } else { vec![0] });
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][..3], [4u64.into(), 4u64.into(), 0u64.into()]);
        for (i, n) in [1, 4, 10].into_iter().enumerate() {
            assert_eq!(rows[0][i + 3].as_primitive().as_::<i64>(), Some(n));
        }
    }
}

#[test]
fn partial_filter_or_deletes_invalidate_whole_answers() {
    let a = Arc::new(
        data(0, 1).with_evidence(Evidence::zones(Cell::ready(table(Zone {
            min_exact: true,
            max_exact: true,
            ..claim(1)
        })))),
    );
    let p = group(vec![a.clone(), ints([1, 2, 3, 4])]);
    for deletes in [false, true] {
        let p = if deletes {
            Arc::new(Plan::deleting(p.clone(), Cell::ready(RowSet::from_range(2..4))).unwrap())
        } else {
            p.clone()
        };
        let (rows, reads) = run(
            p.clone(),
            measures(&p),
            (!deletes).then(|| lt("b", 3)),
            Wanted::All,
        );
        assert_eq!(reads, [0]);
        assert_eq!(rows[0][4].as_primitive().as_::<i64>(), Some(2));
        assert_eq!(rows[0][5].as_primitive().as_::<i64>(), Some(3));
    }
}

#[test]
fn scalar_measure_union_skips_payload_and_preserves_empty_state() {
    let a = data(0, 1).with_evidence(Evidence::zones(Cell::ready(table(claim(1)))));
    let p = group(vec![Arc::new(a), Arc::new(data(5000, 10))]);
    let count = |n| {
        AggRequest::expr(
            case_when(lt("a", n), lit(1i64), lit(None::<i64>))
                .bind(p.dtype())
                .unwrap(),
            Count.bind(Default::default()),
        )
    };
    for n in [0, 1] {
        let sum = AggRequest::expr(
            case_when(lt("a", n), col("b"), lit(None::<i64>))
                .bind(p.dtype())
                .unwrap(),
            scandal::plan::NullableSum.bind(Default::default()),
        );
        let emit = Emit::scalar_aggregate(vec![count(0), sum]);
        let (rows, reads) = run(p.clone(), emit, None, Wanted::All);
        assert!(reads.is_empty(), "{reads:?}");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], 0u64.into());
        assert!(rows[0][1].is_null());
    }
    let emit = Emit::scalar_aggregate(vec![count(5)]);
    let (rows, reads) = run(p.clone(), emit, None, Wanted::All);
    assert_eq!(rows, [vec![Scalar::from(4u64)]]);
    assert!(reads.is_empty());
}

#[test]
fn measure_conditions_follow_where_and_input_limits() {
    let p = group(vec![ints([0, 2, 3])]);
    let count = |test| {
        let arg = case_when(test, lit(1i64), lit(None::<i64>))
            .bind(p.dtype())
            .unwrap();
        Emit::scalar_aggregate(vec![AggRequest::expr(arg, Count.bind(Default::default()))])
    };
    let positive = gt(col("a"), lit(0i64));
    let ratio = binary(NumericOperator::Div, lit(6i64), col("a"));
    let emit = count(gt(ratio, lit(2i64)));
    let (rows, _) = run(p.clone(), emit, Some(positive.clone()), Wanted::All);
    assert_eq!(rows, [vec![Scalar::from(1u64)]]);
    let (rows, _) = run(p.clone(), count(positive), None, Wanted::First(1));
    assert_eq!(rows, [vec![Scalar::from(0u64)]]);
}

#[test]
fn measure_conditions_do_not_request_zone_tables() {
    let zones = Cell::read(
        Span {
            object: 0,
            offset: 20_000,
            len: 32,
        },
        |_| Ok(Step::Ready(table(claim(1)), 0)),
    );
    let a = data(0, 1).with_evidence(Evidence::zones(zones));
    // Dropping an unused sibling changes the root dtype of the reduced batch.
    let p = group(vec![
        Arc::new(a),
        Arc::new(data(5000, 10)),
        Arc::new(data(10_000, 20)),
    ]);
    let sum = |test, value| {
        AggRequest::expr(
            case_when(test, value, lit(0i64)).bind(p.dtype()).unwrap(),
            scandal::plan::NullableSum.bind(Default::default()),
        )
    };
    let emit = Emit::scalar_aggregate(vec![
        sum(lt("a", 0), col("a")),
        sum(lt("a", 0), col("b")),
        sum(lt("a", 5), lit(1i64)),
        AggRequest::row_count(),
    ]);
    let (rows, reads) = run(p, emit, None, Wanted::All);
    assert!(!reads.contains(&20_000));
    assert!(!reads.contains(&10_000));
    assert_eq!(
        rows[0]
            .iter()
            .map(|s| s.as_primitive().as_::<i64>())
            .collect::<Vec<_>>(),
        [Some(0), Some(0), Some(4), Some(4)]
    );
}

#[test]
fn each_measure_uses_only_its_unanswered_pages() {
    let pages = Arc::new(
        Plan::concat(
            ints([0]).dtype().clone(),
            vec![Arc::new(data(0, 1)), Arc::new(data(5000, 10))],
        )
        .unwrap()
        .with_evidence(Evidence::zones(Cell::ready(
            ZoneTable::from_zones(
                ints([0]).dtype().clone(),
                vec![4, 8].into(),
                &[
                    Zone {
                        min_exact: true,
                        ..claim(1)
                    },
                    claim(10),
                ],
                &mut ExecutionCtx::new(SESSION.clone()),
            )
            .unwrap(),
        ))),
    );
    for max in [false, true] {
        let p = group(vec![pages.clone()]);
        let f = if max {
            Max.bind(Default::default())
        } else {
            Min.bind(Default::default())
        };
        let (rows, mut reads) = run(
            p.clone(),
            Emit::scalar_aggregate(vec![AggRequest::expr(col("a").bind(p.dtype()).unwrap(), f)]),
            None,
            Wanted::All,
        );
        // Unanswered pages are now requested in one wave.
        reads.sort_unstable();
        assert_eq!(reads, if max { vec![0, 5000] } else { vec![] });
        let vals = rows.iter().filter_map(|r| r[0].as_primitive().as_::<i64>());
        assert_eq!(
            if max { vals.max() } else { vals.min() },
            Some(if max { 13 } else { 1 })
        );
    }
}

#[test]
fn a_row_extremum_can_rule_out_a_later_group() {
    for max in [false, true] {
        let base = if max { -10 } else { 10 };
        let a = group(vec![Arc::new(data(0, 1))]);
        let b = group(vec![Arc::new(
            data(5000, base).with_evidence(Evidence::zones(Cell::ready(table(claim(base))))),
        )]);
        let p = Arc::new(Plan::concat(a.dtype().clone(), vec![a, b]).unwrap());
        let f = if max {
            Max.bind(Default::default())
        } else {
            Min.bind(Default::default())
        };
        let req = AggRequest::top_field(p.dtype(), FieldOrdinal(0), f).unwrap();
        let (rows, reads) = run(p, Emit::scalar_aggregate(vec![req]), None, Wanted::All);
        assert_eq!(
            rows[0][0].as_primitive().as_::<i64>(),
            Some(if max { 4 } else { 1 })
        );
        assert_eq!(reads, [0]);
    }
}

#[test]
fn a_constant_key_and_an_exact_measure_make_one_group() {
    let a = data(0, 1).with_evidence(Evidence::zones(Cell::ready(table(Zone {
        min_exact: true,
        max_exact: true,
        ..claim(1)
    }))));
    let z = Zone {
        min: Some(7i64.into()),
        upper: Some(InclusiveUpper(7i64.into())),
        null_count: Some(0),
        ..Default::default()
    };
    let b = Plan::array(
        4,
        ints([0]).dtype().clone(),
        Span {
            object: 0,
            offset: 5000,
            len: 2000,
        },
        |_| Ok(PrimitiveArray::from_iter([7i64; 4]).into_array()),
    )
    .with_evidence(Evidence::zones(Cell::ready(table(z))));
    let p = group(vec![Arc::new(a), Arc::new(b)]);
    let req =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), Max.bind(Default::default())).unwrap();
    let emit = Emit::grouped_aggregate(
        vec![col("b").bind(p.dtype()).unwrap()],
        vec![req, AggRequest::row_count()],
    )
    .unwrap();
    let (rows, reads) = run(p, emit, None, Wanted::All);
    assert!(reads.is_empty());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_primitive().as_::<i64>(), Some(7));
    assert_eq!(rows[0][1].as_primitive().as_::<i64>(), Some(4));
    assert_eq!(rows[0][2], 4u64.into());
}

#[test]
fn distinct_needs_proof_that_every_entry_occurs() {
    for used in [1u64, 2] {
        let codes = Plan::array(
            4,
            ints([0]).dtype().clone(),
            Span {
                object: 0,
                offset: 0,
                len: 4096,
            },
            move |_| Ok(PrimitiveArray::from_iter((0..4).map(|i| i % used as i64)).into_array()),
        );
        let z = table(Zone {
            null_count: Some(0),
            distinct_count: Some(used),
            ..Default::default()
        });
        let d = ColumnPlan::dict(Arc::new(codes), ints([2, 6]))
            .unwrap()
            .with_evidence(Evidence::zones(Cell::ready(z)));
        let p = group(vec![Arc::new(d)]);
        let emit =
            Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()], vec![]).unwrap();
        let (rows, reads) = run(p, emit, None, Wanted::All);
        assert_eq!(reads.len(), usize::from(used == 1));
        let actual: HashSet<_> = rows
            .iter()
            .map(|r| r[0].as_primitive().as_::<i64>().unwrap())
            .collect();
        assert_eq!(actual.len() as u64, used);
        assert!(actual.contains(&2));
    }
}

#[test]
fn empty_scalar_still_emits_a_state() {
    let p = group(vec![ints([1, 2])]);
    let (rows, _) = run(
        p,
        Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        Some(lt("a", 0)),
        Wanted::All,
    );
    assert_eq!(rows, vec![vec![Scalar::from(0u64)]]);
}

#[test]
fn unnest_limits_elements_after_the_element_filter() {
    let lists = ListArray::try_new(
        PrimitiveArray::from_iter([-1i64, 2, 3, 4]).into_array(),
        PrimitiveArray::from_iter([0u32, 1, 4]).into_array(),
        Validity::NonNullable,
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap()
    .into_array();
    let p = group(vec![ColumnPlan::resident(lists)]);
    let path = vortex_array::dtype::FieldPath::from_name("a");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, UnnestNullHandling::Drop).unwrap();
    let emit = Emit::unnest(
        UnnestSpec::new(
            path,
            vortex_expr::pack([("x", col("a"))], Nullability::NonNullable)
                .bind(&row)
                .unwrap(),
        )
        .with_element_filter(
            gt(vortex_expr::root(), lit(0i64))
                .bind(ints([0]).dtype())
                .unwrap(),
        ),
    );
    let (rows, _) = run(p, emit, None, Wanted::First(1));
    assert_eq!(rows, vec![vec![Scalar::from(2i64)]]);
}

#[test]
fn whole_sum_survives_another_columns_shorter_zones() {
    let a = data(0, 1).with_evidence(Evidence::zones(Cell::ready(table(Zone {
        sum: Some(10i64.into()),
        ..claim(1)
    }))));
    let zones = ZoneTable::from_zones(
        ints([0]).dtype().clone(),
        vec![2, 4].into(),
        &[
            Zone {
                min_exact: true,
                min: Some(1i64.into()),
                ..Default::default()
            },
            Zone {
                min_exact: true,
                min: Some(3i64.into()),
                ..Default::default()
            },
        ],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let b = data(5000, 1).with_evidence(Evidence::zones(Cell::ready(zones)));
    let p = group(vec![Arc::new(a), Arc::new(b)]);
    let sum =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), Sum.bind(Default::default())).unwrap();
    let min =
        AggRequest::top_field(p.dtype(), FieldOrdinal(1), Min.bind(Default::default())).unwrap();
    let (rows, reads) = run(p, Emit::scalar_aggregate(vec![sum, min]), None, Wanted::All);
    assert_eq!(
        rows.iter()
            .filter_map(|r| r[0].as_primitive().as_::<i64>())
            .sum::<i64>(),
        10
    );
    assert_eq!(
        rows.iter()
            .filter_map(|r| r[1].as_primitive().as_::<i64>())
            .min(),
        Some(1)
    );
    assert!(reads.is_empty(), "{reads:?}");
}

#[test]
fn no_map_for_counts_already_proved_by_the_schema() {
    let cell = Cell::read(
        Span {
            object: 0,
            offset: 10000,
            len: 20,
        },
        move |_| Ok(Step::Ready(table(claim(1)), 0)),
    );
    let p = group(vec![Arc::new(
        data(0, 1).with_evidence(Evidence::zones(cell)),
    )]);
    let count =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), Count.bind(Default::default())).unwrap();
    let nulls =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), NullCount.bind(EmptyOptions)).unwrap();
    let (rows, reads) = run(
        p,
        Emit::scalar_aggregate(vec![count, nulls]),
        None,
        Wanted::All,
    );
    assert_eq!(rows, vec![vec![Scalar::from(4u64), Scalar::from(0u64)]]);
    assert!(reads.is_empty(), "{reads:?}");
}

#[test]
fn an_empty_scalar_over_multiple_groups_still_emits_zero() {
    let g = group(vec![ints([1, 2])]);
    let p = Arc::new(Plan::concat(g.dtype().clone(), vec![g.clone(), g]).unwrap());
    let (rows, _) = run(
        p,
        Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        Some(lt("a", 0)),
        Wanted::All,
    );
    assert_eq!(rows, vec![vec![Scalar::from(0u64)]]);
}

#[test]
fn a_computed_measure_does_not_open_an_already_settled_field() {
    let map = table(Zone {
        min_exact: true,
        max_exact: true,
        ..claim(1)
    });
    let a = ColumnPlan::unopened(
        4,
        ints([0]).dtype().clone(),
        Cell::read(
            Span {
                object: 0,
                offset: 0,
                len: 4096,
            },
            |_| Ok(Step::Ready(ints(1..5), 0)),
        ),
    )
    .with_evidence(Evidence::zones(Cell::ready(map)));
    let p = group(vec![Arc::new(a), ints(2..6)]);
    let x =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), Min.bind(Default::default())).unwrap();
    let y = AggRequest::expr(
        binary(NumericOperator::Add, col("b"), lit(1i64))
            .bind(p.dtype())
            .unwrap(),
        Max.bind(Default::default()),
    );
    let (rows, reads) = run(p, Emit::scalar_aggregate(vec![x, y]), None, Wanted::All);
    assert_eq!(rows[0][1].as_primitive().as_::<i64>(), Some(6));
    assert!(reads.is_empty(), "{reads:?}");
}

#[test]
fn checked_sum_needs_a_safe_prefix_and_float_sums_need_rows() {
    let z = Zone {
        min: Some(i64::MIN.into()),
        upper: Some(InclusiveUpper(i64::MAX.into())),
        ..Default::default()
    };
    let t = table(Zone {
        sum: Some(10i64.into()),
        ..z
    });
    let p = group(vec![Arc::new(
        data(0, 1).with_evidence(Evidence::zones(Cell::ready(t))),
    )]);
    let req =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), Sum.bind(Default::default())).unwrap();
    let (rows, reads) = run(p, Emit::scalar_aggregate(vec![req]), None, Wanted::All);
    assert_eq!(reads, [0]);
    assert_eq!(rows[0][0].as_primitive().as_::<i64>(), Some(10));
    let t = ZoneTable::from_zones(
        Scalar::from(1.0f64).dtype().clone(),
        vec![4].into(),
        &[Zone {
            sum: Some(10f64.into()),
            ..Default::default()
        }],
        &mut ExecutionCtx::new(SESSION.clone()),
    );
    assert!(t.is_err());
}

#[test]
fn decimal_sum_and_nullable_text_extrema_preserve_the_partial_types() {
    let dtype = DType::Decimal(DecimalDType::new(9, 2), Nullability::Nullable);
    let value = Scalar::decimal(
        DecimalValue::I128(123),
        DecimalDType::new(19, 2),
        Nullability::Nullable,
    );
    let dec = Zone {
        sum: Some(value.clone()),
        null_count: Some(1),
        ..Default::default()
    };
    let text = Zone {
        min_exact: true,
        null_count: Some(2),
        min: Some("ab".into()),
        ..Default::default()
    };
    let field = |dtype: DType, z: Zone| {
        let table = ZoneTable::from_zones(
            dtype.clone(),
            vec![4].into(),
            &[z],
            &mut ExecutionCtx::new(SESSION.clone()),
        )
        .unwrap();
        Arc::new(
            Plan::array(
                4,
                dtype,
                Span {
                    object: 0,
                    offset: 0,
                    len: 1024,
                },
                |_| panic!("unnecessary decode"),
            )
            .with_evidence(Evidence::zones(Cell::ready(table))),
        )
    };
    let p = group(vec![
        field(dtype, dec),
        field(DType::Utf8(Nullability::Nullable), text),
    ]);
    let sum =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), SumV2.bind(Default::default())).unwrap();
    let min =
        AggRequest::top_field(p.dtype(), FieldOrdinal(1), Min.bind(Default::default())).unwrap();
    let nulls =
        AggRequest::top_field(p.dtype(), FieldOrdinal(1), NullCount.bind(EmptyOptions)).unwrap();
    let (rows, reads) = run(
        p,
        Emit::scalar_aggregate(vec![sum.clone(), min, nulls]),
        None,
        Wanted::All,
    );
    assert!(reads.is_empty());
    let mut acc = sum.func().accumulator(&sum.input_dtype()).unwrap();
    acc.combine_partials(&rows[0][0]).unwrap();
    assert_eq!(acc.finish().unwrap(), value);
    assert_eq!(rows[0][1], Scalar::from("ab").into_nullable());
    assert_eq!(rows[0][2], Scalar::from(2u64));
}

#[test]
fn a_computed_argument_cannot_spend_on_an_unusable_map() {
    let map = Cell::read(
        Span {
            object: 0,
            offset: 10000,
            len: 32,
        },
        move |_| Ok(Step::Ready(table(claim(1)), 0)),
    );
    let p = group(vec![Arc::new(
        data(0, 1).with_evidence(Evidence::zones(map)),
    )]);
    let arg = binary(NumericOperator::Add, col("a"), lit(1i64))
        .bind(p.dtype())
        .unwrap();
    let (rows, reads) = run(
        p,
        Emit::scalar_aggregate(vec![AggRequest::expr(arg, Min.bind(Default::default()))]),
        None,
        Wanted::All,
    );
    assert_eq!(reads, [0]);
    assert_eq!(rows[0][0].as_primitive().as_::<i64>(), Some(2));
}

#[test]
fn counting_visible_rows_needs_no_decode_boundaries() {
    let p = group(vec![ints(0..100_000)]);
    let (rows, reads) = run(
        p,
        Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        None,
        Wanted::All,
    );
    assert_eq!(rows, vec![vec![100_000u64.into()]]);
    assert!(reads.is_empty());
}

#[test]
fn grouped_reduction_keeps_varying_zones_together() {
    let zones = ZoneTable::from_zones(
        ints([0]).dtype().clone(),
        vec![2, 4].into(),
        &[claim(1), claim(1)],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let key = Arc::new(
        Arc::try_unwrap(ints([1, 2, 1, 2]))
            .ok()
            .unwrap()
            .with_evidence(Evidence::zones(Cell::ready(zones))),
    );
    let p = group(vec![key, Arc::new(data(0, 1))]);
    let req =
        AggRequest::top_field(p.dtype(), FieldOrdinal(1), Sum.bind(Default::default())).unwrap();
    let emit = Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()], vec![req]).unwrap();
    let (rows, _) = run(p, emit, None, Wanted::All);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows.iter()
            .map(|r| r[1].as_primitive().as_::<i64>().unwrap())
            .sum::<i64>(),
        10
    );
}

#[test]
fn grouping_keeps_separate_dictionary_domains_for_the_code_kernel() {
    let block = |values| {
        let codes = ColumnPlan::resident(
            PrimitiveArray::from_iter((0..50000).map(|i| i % 2u32)).into_array(),
        );
        Arc::new(ColumnPlan::dict(codes, ints(values)).unwrap())
    };
    let key = Plan::concat(
        ints([1]).dtype().clone(),
        vec![block([2, 4]), block([4, 2])],
    )
    .unwrap();
    let p = group(vec![Arc::new(key), ints(std::iter::repeat_n(1, 100_000))]);
    let req =
        AggRequest::top_field(p.dtype(), FieldOrdinal(1), Sum.bind(Default::default())).unwrap();
    let emit = Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()], vec![req]).unwrap();
    let (rows, _) = run(p, emit, None, Wanted::All);
    assert_eq!(rows.len(), 4);
    assert!(
        rows.iter()
            .all(|r| r[1].as_primitive().as_::<i64>() == Some(25_000))
    );
}

#[test]
fn file_statistics_need_no_group_visits() {
    let dtype = group(vec![ints([1])]).dtype().clone();
    let t = ZoneTable::from_zones(
        ints([1]).dtype().clone(),
        [4, 8].into(),
        &[
            Zone {
                max_exact: true,
                ..claim(1)
            },
            Zone {
                max_exact: true,
                ..claim(5)
            },
        ],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let cell = Cell::ready(t);
    let p = Plan::groups(dtype, [4, 8].into(), |_, _, _| panic!("visited a group"))
        .unwrap()
        .with_evidence(Evidence::Zones(Arc::new(move |_| Some(cell.clone()))));
    let p = Arc::new(p);
    let max =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), Max.bind(Default::default())).unwrap();
    for requests in [
        vec![AggRequest::row_count()],
        vec![AggRequest::row_count(), max],
    ] {
        let (rows, reads) = run(
            p.clone(),
            Emit::scalar_aggregate(requests),
            None,
            Wanted::All,
        );
        assert!(reads.is_empty());
        assert_eq!(
            rows.iter()
                .map(|r| r[0].as_primitive().as_::<u64>().unwrap())
                .sum::<u64>(),
            8
        );
        if rows[0].len() == 2 {
            assert_eq!(
                rows.iter()
                    .filter_map(|r| r[1].as_primitive().as_::<i64>())
                    .max(),
                Some(8)
            );
        }
    }
}

#[test]
fn an_unpriced_second_wave_cannot_answer_a_measure() {
    let stats = table(Zone {
        max_exact: true,
        ..claim(1)
    });
    let map = Cell::read(None::<Span>, move |part| {
        Ok(match part {
            None => Step::More(Span {
                object: 0,
                offset: 8192,
                len: 65536,
            }),
            Some(_) => Step::Ready(stats.clone(), 0),
        })
    });
    let p = group(vec![Arc::new(
        data(0, 1).with_evidence(Evidence::zones(map)),
    )]);
    let max =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), Max.bind(Default::default())).unwrap();
    let (rows, reads) = run(p, Emit::scalar_aggregate(vec![max]), None, Wanted::All);
    assert_eq!(reads, [0]);
    assert_eq!(rows[0][0].as_primitive().as_::<i64>(), Some(4));
}

#[test]
fn schema_count_discards_its_argument_at_binding() {
    let dtype = group(vec![ints([1])]).dtype().clone();
    let p = Arc::new(
        Plan::group(
            400,
            dtype,
            Children::new(|_| panic!("count needs no field")),
        )
        .unwrap(),
    );
    let count =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), Count.bind(Default::default())).unwrap();
    let (rows, reads) = run(p, Emit::scalar_aggregate(vec![count]), None, Wanted::All);
    assert_eq!(rows, vec![vec![400u64.into()]]);
    assert!(reads.is_empty());
}

#[test]
fn grouped_measures_share_the_argument_that_the_others_contain() {
    let p = group(vec![ints([1, 2, 1]), ints([5, 6, 9])]);
    let next = binary(NumericOperator::Add, col("b"), lit(1i64));
    let long = binary(NumericOperator::Add, next.clone(), lit(10i64));
    let opts = NumericalAggregateOpts::default();
    for (args, [sum, max]) in [
        ([&long, &next, &next, &long], [11, 1]),
        ([&next, &long, &long, &next], [1, 11]),
    ] {
        let requests = args
            .iter()
            .zip([
                Sum.bind(opts),
                Count.bind(opts),
                Max.bind(opts),
                Sum.bind(opts),
            ])
            .map(|(e, f)| AggRequest::expr(e.bind(p.dtype()).unwrap(), f))
            .collect::<Vec<_>>();
        let key = col("a").bind(p.dtype()).unwrap();
        let emit = Emit::grouped_aggregate(vec![key], requests).unwrap();
        // The kernel may leave a key in several partial states.
        let (rows, _) = run(p.clone(), emit, None, Wanted::All);
        for (key, values) in [(1, vec![5i64, 9]), (2, vec![6])] {
            let int = |r: &Vec<Scalar>, i: usize| r[i].as_primitive().as_::<i64>().unwrap();
            let states = rows.iter().filter(|r| int(r, 0) == key).collect::<Vec<_>>();
            let total = values.iter().map(|v| v + sum).sum::<i64>();
            assert_eq!(states.iter().map(|r| int(r, 1)).sum::<i64>(), total);
            assert_eq!(
                states.iter().map(|r| int(r, 2)).sum::<i64>(),
                values.len() as i64
            );
            assert_eq!(
                states.iter().map(|r| int(r, 3)).max(),
                values.iter().map(|v| v + max).max()
            );
            assert_eq!(states.iter().map(|r| int(r, 4)).sum::<i64>(), total);
        }
    }
}

#[test]
fn a_failed_optional_map_falls_back_to_the_measure() {
    let map = Cell::read(
        Span {
            object: 0,
            offset: 20000,
            len: 32,
        },
        |_| Ok(Step::Ready(table(claim(1)), 0)),
    );
    let p = group(vec![Arc::new(
        data(0, 1).with_evidence(Evidence::zones(map)),
    )]);
    let query = Query {
        rows: None,
        filter: None,
        emit: measures(&p),
        ordered: true,
        wanted: Wanted::All,
    };
    let mut offsets = vec![];
    let output = image::scan(
        p,
        query,
        &SESSION,
        image::Setup {
            link: Some(NO_WAIT),
            sources: image::one(b"test"),
            ..Default::default()
        },
        |_, span| {
            offsets.push(span.start);
            if span.start == 20000 {
                return Err(vortex_error::vortex_err!("failed map"));
            }
            Ok(ByteBuffer::from(vec![0; 4096]))
        },
    )
    .unwrap();
    assert_eq!(offsets, [20000, 0]);
    assert_eq!(output.batches.len(), 1);
}

#[test]
fn row_count_over_recorded_deletes_reads_nothing_and_guards_edge_cases() {
    let bool_ty = DType::Bool(Nullability::NonNullable);
    let make_del_zone = |rows: u64, sum: Option<Scalar>, min: bool, max: bool| {
        let z = Zone {
            min: Some(min.into()),
            upper: Some(InclusiveUpper(max.into())),
            min_exact: true,
            max_exact: true,
            null_count: Some(0),
            sum,
            ..Default::default()
        };
        ZoneTable::from_zones(
            bool_ty.clone(),
            [rows].into(),
            &[z],
            &mut ExecutionCtx::new(SESSION.clone()),
        )
        .unwrap()
    };
    let flags_at = |offset: u64, rows: u64, set: RowSet| {
        ColumnPlan::flags(
            rows,
            Cell::read(
                Span {
                    object: 0,
                    offset,
                    len: 64,
                },
                move |_| Ok(Step::Ready(set.clone(), 0)),
            ),
        )
    };
    // Build a 4-row data group with required int `a` (1..5, exact zone) and nullable int `b` ([Some(10), None, Some(30), Some(40)]).
    let nullable_int = DType::Primitive(vortex_array::dtype::PType::I64, Nullability::Nullable);
    let make_base = || {
        let a = Arc::new(
            data(0, 1).with_evidence(Evidence::zones(Cell::ready(table(Zone {
                min_exact: true,
                max_exact: true,
                ..claim(1)
            })))),
        );
        let b = Arc::new(Plan::array(
            4,
            nullable_int.clone(),
            Span {
                object: 0,
                offset: 5000,
                len: 128,
            },
            |_| {
                Ok(
                    PrimitiveArray::from_option_iter([Some(10i64), None, Some(30), Some(40)])
                        .into_array(),
                )
            },
        ));
        group(vec![a, b])
    };

    // 1. Partial deletes with exact sum: COUNT(*) and COUNT(non_null_col) read zero bytes and match decoded scan.
    let partial_set = RowSet::from_indices(vec![0, 2]).unwrap();
    let partial_flags =
        Arc::new(
            flags_at(10_000, 4, partial_set.clone()).with_evidence(Evidence::zones(Cell::ready(
                make_del_zone(4, Some(2u64.into()), false, true),
            ))),
        );
    let p_partial = Arc::new(Plan::deletes(make_base(), partial_flags).unwrap());
    let count_non_null = AggRequest::top_field(
        p_partial.dtype(),
        FieldOrdinal(0),
        Count.bind(Default::default()),
    )
    .unwrap();
    let (rows, reads) = run(
        p_partial.clone(),
        Emit::scalar_aggregate(vec![AggRequest::row_count(), count_non_null]),
        None,
        Wanted::All,
    );
    assert!(reads.is_empty(), "expected 0 reads, got {reads:?}");
    assert_eq!(rows, vec![vec![2u64.into(), 2u64.into()]]);
    assert_eq!(p_partial.count(&SESSION).exact(), Some(2));
    let meta = Query {
        rows: None,
        filter: None,
        emit: Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        ordered: false,
        wanted: Wanted::All,
    }
    .metadata_partial(&p_partial, &mut ExecutionCtx::new(SESSION.clone()))
    .unwrap();
    assert_eq!(
        meta.execute::<StructArray>(&mut ExecutionCtx::new(SESSION.clone()))
            .unwrap()
            .unmasked_field(0)
            .execute_scalar(0, &mut ExecutionCtx::new(SESSION.clone()))
            .unwrap(),
        Scalar::from(2u64)
    );

    // 2. Stacked overlapping delete sources (same row 2 deleted in both): sum is NOT exact (2 + 2 != 3),
    // must read both delete sources and return 1 live row, never 0!
    let second_flags = Arc::new(
        flags_at(12_000, 4, RowSet::from_indices(vec![2, 3]).unwrap()).with_evidence(
            Evidence::zones(Cell::ready(make_del_zone(
                4,
                Some(2u64.into()),
                false,
                true,
            ))),
        ),
    );
    let p_two_deletes = Arc::new(Plan::deletes(p_partial.clone(), second_flags).unwrap());
    assert_eq!(p_two_deletes.count(&SESSION).exact(), None);
    let (rows, mut reads) = run(
        p_two_deletes,
        Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        None,
        Wanted::All,
    );
    reads.sort_unstable();
    assert_eq!(reads, vec![10_000, 12_000]);
    assert_eq!(
        rows.iter()
            .map(|r| r[0].as_primitive().as_::<u64>().unwrap())
            .sum::<u64>(),
        1
    );

    // 3. COUNT(nullable_col) must read deletes + nullable column (row 0 is deleted, row 1 is null -> 1 non-null live row: row 3).
    let count_nullable = AggRequest::top_field(
        p_partial.dtype(),
        FieldOrdinal(1),
        Count.bind(Default::default()),
    )
    .unwrap();
    let (rows, mut reads) = run(
        p_partial.clone(),
        Emit::scalar_aggregate(vec![count_nullable]),
        None,
        Wanted::All,
    );
    reads.sort_unstable();
    assert_eq!(reads, vec![5000, 10_000]);
    assert_eq!(
        rows.iter()
            .map(|r| r[0].as_primitive().as_::<u64>().unwrap())
            .sum::<u64>(),
        1
    );

    // 4. Filtered count (`a < 3`) reads data + deletes and returns surviving matching rows.
    let (rows, mut reads) = run(
        p_partial.clone(),
        Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        Some(lt("a", 3)),
        Wanted::All,
    );
    reads.sort_unstable();
    assert_eq!(reads, vec![0, 10_000]);
    assert_eq!(
        rows.iter()
            .map(|r| r[0].as_primitive().as_::<u64>().unwrap())
            .sum::<u64>(),
        1
    );

    // 5. LIMIT (`Wanted::First(1)`) must not take the whole-file metadata shortcut.
    let (rows, reads) = run(
        p_partial,
        Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        None,
        Wanted::First(1),
    );
    assert_eq!(reads, vec![10_000]);
    assert_eq!(rows, vec![vec![1u64.into()]]);

    // 6. Stretch only partly covered by a delete zone (zone covers 2 of 4 rows) falls back to reading deletes.
    let short_zone = ZoneTable::from_zones(
        bool_ty.clone(),
        [2].into(),
        &[Zone {
            min: Some(false.into()),
            upper: Some(InclusiveUpper(true.into())),
            min_exact: true,
            max_exact: true,
            null_count: Some(0),
            sum: Some(1u64.into()),
            ..Default::default()
        }],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let p_part_zone = Arc::new(
        Plan::deletes(
            make_base(),
            Arc::new(
                flags_at(10_000, 4, partial_set.clone())
                    .with_evidence(Evidence::zones(Cell::ready(short_zone))),
            ),
        )
        .unwrap(),
    );
    assert_eq!(p_part_zone.count(&SESSION).exact(), None);
    let (rows, reads) = run(
        p_part_zone,
        Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        None,
        Wanted::All,
    );
    assert_eq!(reads, vec![10_000]);
    assert_eq!(rows, vec![vec![2u64.into()]]);

    // 7. Invalid recorded sums (negative `-1` or larger than row count `5 > 4`) are ignored, never producing a wrong answer.
    for bad_sum in [Scalar::from(-1i64), Scalar::from(5u64)] {
        let bad_flags = Arc::new(flags_at(10_000, 4, partial_set.clone()).with_evidence(
            Evidence::zones(Cell::ready(make_del_zone(4, Some(bad_sum), false, true))),
        ));
        let p_bad = Arc::new(Plan::deletes(make_base(), bad_flags).unwrap());
        assert_eq!(p_bad.count(&SESSION).exact(), None);
        let (rows, reads) = run(
            p_bad,
            Emit::scalar_aggregate(vec![AggRequest::row_count()]),
            None,
            Wanted::All,
        );
        assert_eq!(reads, vec![10_000]);
        assert_eq!(rows, vec![vec![2u64.into()]]);
    }
}
