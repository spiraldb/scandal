//! A failed optional proof, a guarded expression, and a required error.
use super::*;
use scandal::plan::{AggRequest, IntegerSum, Span, Step, SumWidth, UnnestNullHandling, UnnestSpec};
use scandal::scan::LinkEstimate;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::{count::Count, max::Max};
use vortex_array::dtype::FieldPath;
use vortex_error::vortex_err;
use vortex_expr::{or, pack};
use vortex_functions::expr::case_when;
use vortex_scan::row_idx::row_idx;

#[test]
fn a_failed_optional_table_leaves_the_filter_to_the_rows() {
    let cell: Cell<ZoneTable> =
        Cell::read(Cell::ready(()), |_| Err(vortex_err!("optional failure")));
    let values = Arc::try_unwrap(ints(0..8)).ok().unwrap().with_zones(cell);
    let plan = group(vec![Arc::new(values)]);
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let (rows, reads) = run(plan, emit, Some(lt("a", 3)), Wanted::All);
    assert_eq!(
        rows,
        (0..3i64).map(|n| vec![Scalar::from(n)]).collect::<Vec<_>>()
    );
    assert!(reads.is_empty());
}

#[test]
fn only_unguarded_divisions_can_fail() {
    let plan = group(vec![ints([1, 0, 0]), ints([0, 3, 9])]);
    let ratio = binary(NumericOperator::Div, lit(12i64), col("b"));
    let test = gt(ratio, lit(1i64));
    let guard = gt(col("a"), lit(0i64));
    let scan = |filter: Expression| {
        let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
        let query = Query {
            rows: None,
            filter: Some(filter.bind(plan.dtype()).unwrap()),
            emit,
            ordered: true,
            wanted: Wanted::All,
        };
        image::scan(
            plan.clone(),
            query,
            &SESSION,
            Default::default(),
            |_, _| unreachable!(),
        )
    };
    let answer = scan(or(guard.clone(), test.clone())).unwrap();
    assert_eq!(
        RowSet::union_all(answer.batches.into_iter().map(|b| b.rows.into_parents())),
        RowSet::from_range(0..2)
    );
    let error = scan(or(test, guard))
        .err()
        .expect("division precedes the guard");
    assert!(error.to_string().to_lowercase().contains("zero"), "{error}");
}

/// Asking for the position beside it, or repeating the row, must not make a guarded division fail.
#[test]
fn a_guard_holds_with_row_positions_and_expansion() {
    let (a, b) = (ints([0, 3, 4, 0]), ints([12, 12, 12, 12]));
    let items = ints([1, 2, 3, 4]);
    let list = DType::List(Arc::new(items.dtype().clone()), Nullability::NonNullable);
    let schema = DType::struct_(
        [
            ("a", a.dtype().clone()),
            ("b", b.dtype().clone()),
            ("items", list.clone()),
        ],
        Nullability::NonNullable,
    );
    let items = ColumnPlan::list(list, ints([0, 1, 2, 3]), items, Some(ints([1, 1, 1, 1])));
    let children = Children::resident(vec![a, b, Arc::new(items.unwrap())]);
    let plan = Arc::new(Plan::group(4, schema, children).unwrap());
    let ratio = binary(NumericOperator::Div, col("b"), col("a"));
    let value = or(lt("a", 1), gt(ratio, lit(3i64)));
    let want = |position: bool| {
        let row = |(i, v): (usize, bool)| {
            let mut row = vec![Scalar::from(v)];
            row.extend(position.then(|| Scalar::from(i as u64)));
            row
        };
        [true, true, false, true]
            .into_iter()
            .enumerate()
            .map(row)
            .collect::<Vec<_>>()
    };
    let mut wrong = vec![];
    for (position, expand) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut fields = vec![("v", value.clone())];
        if position {
            fields.push(("i", row_idx()));
        }
        let fields = pack(fields, Nullability::NonNullable);
        let emit = if expand {
            let path = FieldPath::from_name("items");
            let row = UnnestSpec::virtual_row_dtype(plan.dtype(), &path, UnnestNullHandling::Drop)
                .unwrap();
            Emit::unnest(UnnestSpec::new(path, fields.bind(&row).unwrap()))
        } else {
            Emit::Project(fields.bind(plan.dtype()).unwrap())
        };
        let query = Query {
            rows: None,
            filter: None,
            emit,
            ordered: true,
            wanted: Wanted::All,
        };
        match image::scan(
            plan.clone(),
            query,
            &SESSION,
            Default::default(),
            |_, _| unreachable!(),
        ) {
            Ok(answer) => assert_eq!(rows_of(answer), want(position), "{position} {expand}"),
            Err(e) => wrong.push(format!("position {position}, expanded {expand}: {e}")),
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Grouping keys and measures keep their guards too.
#[test]
fn a_guard_holds_in_keys_and_measures() {
    let plan = group(vec![ints([0, 3, 4, 0]), ints([12, 12, 12, 12])]);
    let ratio = binary(NumericOperator::Div, col("b"), col("a"));
    let guarded = or(lt("a", 1), gt(ratio.clone(), lit(3i64)));
    let value = case_when(guarded.clone(), lit(1i64), lit(0i64));
    let bind = |e: &Expression| e.bind(plan.dtype()).unwrap();
    let count = |e: &Expression| AggRequest::expr(bind(e), Count.bind(Default::default()));
    let sum = |e: &Expression| AggRequest::expr(bind(e), IntegerSum.bind(SumWidth::Wrapping));
    let max = |e: &Expression| AggRequest::expr(bind(e), Max.bind(Default::default()));
    let grouped = |keys: &[&Expression], measures| {
        Emit::grouped_aggregate(keys.iter().map(|e| bind(e)).collect(), measures).unwrap()
    };
    let cases = [
        ("count", Emit::scalar_aggregate(vec![count(&guarded)])),
        ("sum", Emit::scalar_aggregate(vec![sum(&value)])),
        ("max", Emit::scalar_aggregate(vec![max(&value)])),
        ("key", grouped(&[&guarded], vec![AggRequest::row_count()])),
        ("case key", grouped(&[&value], vec![sum(&col("b"))])),
        ("two keys", grouped(&[&guarded, &col("b")], vec![])),
        ("grouped sum", grouped(&[&col("b")], vec![sum(&value)])),
        (
            "grouped count",
            grouped(&[&col("b")], vec![count(&guarded), max(&value)]),
        ),
    ];
    let mut wrong = vec![];
    for (name, emit) in cases {
        let query = Query {
            rows: None,
            filter: None,
            emit,
            ordered: false,
            wanted: Wanted::All,
        };
        if let Err(e) = image::scan(
            plan.clone(),
            query,
            &SESSION,
            Default::default(),
            |_, _| unreachable!(),
        ) {
            wrong.push(format!("{name}: {e}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn both_delete_wrappers_guard_the_test() {
    let plan = group(vec![ints([0, 1, 2, 0])]);
    let wrap = |child, rows| {
        Arc::new(Plan::deleting(child, Cell::ready(RowSet::from_range(rows))).unwrap())
    };
    let plan = wrap(wrap(plan, 0..1), 3..4);
    let ratio = binary(NumericOperator::Div, lit(12i64), col("a"));
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let (rows, _) = run(plan, emit, Some(gt(ratio, lit(1i64))), Wanted::All);
    assert_eq!(
        rows,
        vec![vec![Scalar::from(1i64)], vec![Scalar::from(2i64)]]
    );
}

/// A map on the second test rules out the first page of *both* columns.
/// The key is projected, so an early offer would spend its bytes even
/// if the map wins the race with the other filter.
#[test]
fn a_map_for_the_second_test_saves_both_inputs() {
    let dtype = ints([0]).dtype().clone();
    let mut file = vec![10u8, 0]; // minimum key in each page
    let mut column = |values: [u8; 8]| {
        let pages = values
            .as_chunks::<4>()
            .0
            .iter()
            .map(|values| {
                let span = Span {
                    object: 0,
                    offset: file.len() as u64,
                    len: 4,
                };
                file.extend_from_slice(values);
                Arc::new(Plan::array(4, dtype.clone(), span, |bytes| {
                    Ok(
                        PrimitiveArray::from_iter(bytes.iter().copied().map(i64::from))
                            .into_array(),
                    )
                }))
            })
            .collect();
        ColumnPlan::concat(dtype.clone(), pages).unwrap()
    };
    let a = column([1, 2, 3, 4, 5, 6, 7, 8]);
    let b = column([10, 11, 12, 13, 0, 1, 2, 3]);
    let map = Cell::read(
        Span {
            object: 0,
            offset: 0,
            len: 2,
        },
        move |bytes| {
            let zones: Vec<_> = bytes
                .iter()
                .map(|&n| Zone {
                    min: Some(i64::from(n).into()),
                    ..Default::default()
                })
                .collect();
            let table = ZoneTable::from_zones(
                dtype.clone(),
                [4, 8].into(),
                &zones,
                &mut ExecutionCtx::new(SESSION.clone()),
            )?;
            Ok(Step::Ready(table, 0))
        },
    );
    let plan = group(vec![Arc::new(a), Arc::new(b.with_zones(map))]);
    let query = Query {
        rows: None,
        ordered: false,
        filter: Some(lt("a", 8).bind(plan.dtype()).unwrap()),
        wanted: Wanted::Candidates(vec![
            Advice::new(lt("b", 2).bind(plan.dtype()).unwrap()).unwrap(),
        ]),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap(),
    };
    let setup = image::Setup {
        sources: image::one(b"pages"),
        // The map and the trip cost more than either page in
        // isolation, less than the two pages they can spare.
        link: Some(LinkEstimate {
            latency_ns: 3,
            bytes_per_s: 1_000_000_000,
        }),
        ..Default::default()
    };
    let answer = image::scan(plan, query, &SESSION, setup, |_, r| {
        Ok(ByteBuffer::copy_from(
            &file[r.start as usize..r.end as usize],
        ))
    })
    .unwrap();
    assert_eq!(
        answer
            .batches
            .iter()
            .flat_map(|b| b.positions())
            .collect::<Vec<_>>(),
        [4, 5]
    );
    assert_eq!(answer.bytes, 2 + 4 + 4);
}

// Four data pages followed by the minimum of the last three.
fn mapped_tail(base: u64) -> Arc<Plan> {
    let dtype = ints([0]).dtype().clone();
    let pages = [0, 4, 8, 12].map(|offset| {
        Arc::new(Plan::array(
            4,
            dtype.clone(),
            Span {
                object: 0,
                offset: base + offset,
                len: 4,
            },
            |bytes| {
                Ok(PrimitiveArray::from_iter(bytes.iter().copied().map(i64::from)).into_array())
            },
        ))
    });
    let map = Cell::read(
        Span {
            object: 0,
            offset: base + 16,
            len: 1,
        },
        move |bytes| {
            let zones = [
                Zone::default(),
                Zone {
                    min: Some(i64::from(bytes[0]).into()),
                    ..Default::default()
                },
            ];
            let table = ZoneTable::from_zones(
                dtype.clone(),
                [4, 16].into(),
                &zones,
                &mut ExecutionCtx::new(SESSION.clone()),
            )?;
            Ok(Step::Ready(table, 0))
        },
    );
    let column = ColumnPlan::concat(pages[0].dtype().clone(), pages.into()).unwrap();
    group(vec![Arc::new(column.with_zones(map))])
}

#[test]
fn the_first_page_survives_but_the_map_pays_for_the_next_file_too() {
    let first = mapped_tail(0);
    let plan = Arc::new(Plan::concat(first.dtype().clone(), vec![first, mapped_tail(17)]).unwrap());
    let query = Query {
        rows: None,
        ordered: true,
        filter: Some(lt("a", 4).bind(plan.dtype()).unwrap()),
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let setup = image::Setup {
        sources: image::one(b"files"),
        link: Some(LinkEstimate {
            latency_ns: 0,
            ..LinkEstimate::LOCAL_DISK
        }),
        ..Default::default()
    };
    let files: Vec<u8> = (0..16).chain([4]).cycle().take(34).collect();
    let answer = image::scan(plan, query, &SESSION, setup, |_, r| {
        Ok(ByteBuffer::copy_from(
            &files[r.start as usize..r.end as usize],
        ))
    })
    .unwrap();
    let rows = answer
        .batches
        .iter()
        .flat_map(|b| b.positions())
        .collect::<Vec<_>>();
    assert_eq!(rows, [0, 1, 2, 3, 16, 17, 18, 19]);
    assert_eq!(answer.bytes, 2 * (4 + 1));
}

/// The bound did not exist when the file was described. Its first
/// handoff makes the second page provably useless.
#[test]
fn a_late_bound_can_still_buy_the_map() {
    let dtype = ints([0]).dtype().clone();
    let bound = Arc::new(AtomicBool::new(false));
    let published = bound.clone();
    let expr = dynamic(
        CompareOperator::Lt,
        move || published.load(Relaxed).then(|| 4i64.into()),
        dtype.clone(),
        true,
        col("a"),
    );
    let plan = mapped_tail(0);
    let query = Query {
        rows: None,
        ordered: false,
        filter: None,
        wanted: Wanted::Candidates(vec![Advice::new(expr.bind(plan.dtype()).unwrap()).unwrap()]),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let mut publish = |_: &scandal::scan::Batch| bound.store(true, Relaxed);
    let setup = image::Setup {
        sources: image::one(b"pages"),
        link: Some(LinkEstimate {
            latency_ns: 0,
            ..LinkEstimate::LOCAL_DISK
        }),
        seen: Some(&mut publish),
        ..Default::default()
    };
    let file: Vec<u8> = (0..16).chain([4]).collect();
    let answer = image::scan(plan, query, &SESSION, setup, |_, r| {
        Ok(ByteBuffer::copy_from(
            &file[r.start as usize..r.end as usize],
        ))
    })
    .unwrap();
    assert!(answer.bytes <= 4 + 4 + 1, "read {} bytes", answer.bytes);
}

/// The single-column hint is cheaper to evaluate than the comparison.
/// Reading the projected key first would nevertheless waste the page.
#[test]
fn a_cold_key_waits_for_the_required_comparison() {
    let file = [0u8, 1, 2, 3, 4, 5, 6, 7, 1, 0, 2, 3];
    let columns = [0, 4, 8].map(|offset| {
        Arc::new(Plan::array(
            4,
            ints([0]).dtype().clone(),
            Span {
                object: 0,
                offset,
                len: 4,
            },
            |bytes| {
                Ok(PrimitiveArray::from_iter(bytes.iter().copied().map(i64::from)).into_array())
            },
        ))
    });
    let plan = group(columns.into());
    let query = Query {
        rows: None,
        ordered: false,
        filter: Some(gt(col("a"), col("b")).bind(plan.dtype()).unwrap()),
        wanted: Wanted::Candidates(vec![
            Advice::new(lt("c", 2).bind(plan.dtype()).unwrap()).unwrap(),
        ]),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(2).into()]).unwrap(),
    };
    let setup = image::Setup {
        sources: image::one(b"keys"),
        ..Default::default()
    };
    let answer = image::scan(plan, query, &SESSION, setup, |_, r| {
        Ok(ByteBuffer::copy_from(
            &file[r.start as usize..r.end as usize],
        ))
    })
    .unwrap();
    assert!(answer.batches.is_empty());
    assert_eq!(answer.bytes, 8);
}
