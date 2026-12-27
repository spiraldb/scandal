use super::*;
use crate::condition::ZONE_TRIALS;
use crate::plan::{Cell, Evidence};
use crate::scan::LinkEstimate;

#[test]
fn only_taken_reads_and_retained_values_cost_memory() {
    let scan = small(1024, 2, Arc::default(), &[4, 4, 4]);
    let mut worker = scan.worker();
    for files in [2, 1] {
        assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        assert_eq!(scan.drawn(), 0);
        let active = reads(&scan);
        assert_eq!(scan.drawn(), files);
        for read in active {
            read.complete(3, Ok(vec![0].into()));
        }
        assert_eq!(scan.drawn(), files);
        for _ in 0..files {
            assert!(matches!(advance(&mut worker), Ok(Progress::Output(_))));
        }
        assert_eq!(scan.drawn(), 0);
    }
    assert!(matches!(advance(&mut worker), Ok(Progress::Done)));
    assert!(scan.stats().peak_bytes > 4 * 8);
}

#[test]
fn grouped_takes_never_publish_an_empty_tail() {
    // Nine survivors shared eight ways. Rounding each take up to two
    // would exhaust the input before the last three takers arrived.
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(), vec![dtype]), NonNullable);
    let column = ColumnPlan::resident(PrimitiveArray::from_iter(0..17i64).into_array());
    let plan = Plan::group(17, root.clone(), Children::resident(vec![column])).unwrap();
    let key = vortex_expr::col("x").bind(&root).unwrap();
    let emit = Emit::grouped_aggregate(vec![key], vec![AggRequest::row_count()]).unwrap();
    let query = Query {
        rows: Some(RowSet::from_range(3..12)),
        filter: None,
        ordered: false,
        wanted: Wanted::All,
        emit,
    };
    let config = Config {
        workers: 8,
        memory: 1024,
        reads: 1,
        ..Config::new(scandal::session::new_scan_session())
    };
    let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
    let mut worker = scan.worker();
    let mut groups = 0;
    loop {
        match advance(&mut worker).unwrap() {
            Progress::Output(batch) => {
                assert!(!batch.array.is_empty());
                groups += batch.array.len();
            }
            Progress::Done => break,
            _ => panic!("resident keys stalled"),
        }
    }
    assert_eq!(groups, 9);
}

#[test]
fn correlated_filters_cannot_end_a_prefix_early() {
    // Both tests admit one row in ten. Their intersection can be either
    // of them, or empty until the last page.
    for common_from in [0, 9] {
        let ty = DType::Primitive(PType::I64, NonNullable);
        let root = DType::Struct(
            StructFields::new(["x", "y"].into(), vec![ty.clone(); 2]),
            NonNullable,
        );
        let field = |y| {
            let pages = (0..10)
                .map(|i| {
                    let shift = i64::from(y && i < common_from);
                    ColumnPlan::resident(
                        PrimitiveArray::from_iter((0..10i64).map(|j| (j + shift) % 10))
                            .into_array(),
                    )
                })
                .collect();
            Arc::new(ColumnPlan::concat(ty.clone(), pages).unwrap())
        };
        let plan = Plan::group(
            100,
            root.clone(),
            Children::resident(vec![field(false), field(true)]),
        )
        .unwrap();
        let test = |name| vortex_expr::lt(vortex_expr::col(name), vortex_expr::lit(1i64));
        let filter = vortex_expr::and(test("x"), test("y")).bind(&root).unwrap();
        let query = Query {
            rows: None,
            ordered: true,
            wanted: Wanted::First(1),
            filter: Some(filter),
            emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
        };
        let config = Config {
            workers: 8,
            memory: 4096,
            reads: 8,
            ..Config::new(scandal::session::new_scan_session())
        };
        let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
        let mut worker = scan.worker();
        let mut out = vec![];
        loop {
            match worker.step(|| 0).unwrap() {
                Progress::Continue => (),
                Progress::Output(batch) => out.extend(batch.positions()),
                Progress::Done => break,
                _ => panic!("resident prefix stalled"),
            }
        }
        assert_eq!(out, [common_from * 10]);
    }
}

#[test]
fn a_cold_test_leaves_even_adjacent_payload_unread() {
    for offset in [1, 2] {
        let dtype = DType::Primitive(PType::I64, NonNullable);
        let root = DType::Struct(
            StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
            NonNullable,
        );
        let x = Arc::new(ColumnPlan::array(
            4,
            dtype.clone(),
            Span {
                object: 0,
                offset: 0,
                len: 1,
            },
            |_| Ok(PrimitiveArray::from_iter(0..4i64).into_array()),
        ));
        let y = Arc::new(ColumnPlan::array(
            4,
            dtype,
            Span {
                object: 0,
                offset,
                len: 1,
            },
            |_| panic!("unused payload"),
        ));
        let plan = Plan::group(4, root.clone(), Children::resident(vec![x, y])).unwrap();
        let query = Query {
            rows: None,
            ordered: false,
            wanted: Wanted::All,
            filter: Some(
                vortex_expr::lt(vortex_expr::col("x"), vortex_expr::lit(0i64))
                    .bind(&root)
                    .unwrap(),
            ),
            emit: Path::project(&root, vec![FieldOrdinal(1).into()]).unwrap(),
        };
        let config = Config {
            workers: 1,
            objects: vec![Object {
                name: vec![1],
                revision: vec![],
            }],
            ..Config::new(scandal::session::new_scan_session())
        };
        let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        let read = scan.next_read(1).unwrap();
        assert_eq!((read.span().offset, read.span().len), (0, 1));
        read.complete(2, Ok(vec![0].into()));
        assert!(matches!(advance(&mut worker), Ok(Progress::Done)));
        assert_eq!(scan.stats().reads, 1);
    }
}

#[test]
fn a_dictionary_in_a_chunk_can_rule_out_its_codes() {
    let chunk = |base, entries: [i64; 2]| {
        let codes = Arc::new(ColumnPlan::array(
            4, DType::Primitive(PType::I64, NonNullable),
            Span { object: 0, offset: base, len: 1_000_000 },
            |_| Ok(PrimitiveArray::from_iter([0i64, 1, 0, 1]).into_array()),
        ));
        let values = ints(entries, &[2], base + 2_000_000);
        Arc::new(ColumnPlan::dict(codes, values).unwrap())
    };
    let pages = vec![chunk(0, [7, 8]), chunk(4_000_000, [9, 1])];
    let col = ColumnPlan::concat(pages[0].dtype().clone(), pages).unwrap();
    let ask = Ask {
        workers: 1,
        plan: table(vec![Arc::new(col)]),
        filter: Some(vortex_expr::lt(
            vortex_expr::col("a"),
            vortex_expr::lit(2i64),
        )),
        wanted: Wanted::All,
        rows: None,
        emit: None,
    };
    let (rows, reads) = ask.reads(None).unwrap();
    assert_eq!(rows, vec![vec![Some(1)]; 2]);
    assert_eq!(reads, [2_000_000, 4_000_000, 6_000_000]);
}

#[test]
fn a_dictionary_trial_does_not_split_a_read() {
    let chunk = |base| {
        let codes = ints([0, 1, 0, 1], &[4], base);
        let values = ints([9, 1], &[2], base + 1);
        Arc::new(ColumnPlan::dict(codes, values).unwrap())
    };
    let pages = vec![chunk(0), chunk(10)];
    let col = ColumnPlan::concat(pages[0].dtype().clone(), pages).unwrap();
    let ask = Ask {
        workers: 1,
        plan: table(vec![Arc::new(col)]),
        filter: Some(vortex_expr::lt(
            vortex_expr::col("a"),
            vortex_expr::lit(2i64),
        )),
        wanted: Wanted::All,
        rows: None,
        emit: None,
    };
    let (rows, reads) = ask.reads(None).unwrap();
    assert_eq!(rows, vec![vec![Some(1)]; 4]);
    assert_eq!(reads, [0, 10]);
}

/// All descriptions except the first have landed. There is only enough
/// room for three footers. Reordering must keep the root addresses.
#[test]
fn a_heap_walks_ready_files_only_when_their_zones_distinguish_them() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let session = scandal::session::new_scan_session();
    for separate in [None, Some(false), Some(true)] {
        let files = [30i64, 20, 10]
            .into_iter()
            .enumerate()
            .map(|(i, key)| {
                let span = move |offset| Span {
                    object: 0,
                    offset: offset + i as u64 * 10,
                    len: 1,
                };
                let high = if separate == Some(true) { key + 1 } else { 40 };
                let col = ColumnPlan::array(2, dtype.clone(), span(100), move |_| {
                    Ok(PrimitiveArray::from_iter([key, high]).into_array())
                });
                let mut group =
                    Plan::group(2, root.clone(), Children::resident(vec![Arc::new(col)])).unwrap();
                if separate.is_some() {
                    let zone = Zone {
                        min: Some(key.into()),
                        upper: Some(InclusiveUpper(high.into())),
                        ..Default::default()
                    };
                    let table = ZoneTable::from_zones(
                        dtype.clone(),
                        [2].into(),
                        &[zone],
                        &mut ExecutionCtx::new(session.clone()),
                    )
                    .unwrap();
                    group =
                        group.with_evidence(crate::plan::Evidence::Zones(Arc::new(move |_| {
                            Some(crate::plan::Cell::ready(table.clone()))
                        })));
                }
                let group = Arc::new(group);
                crate::plan::Cell::read(span(0), move |_| Ok(Step::Ready(group.clone(), 0)))
            })
            .collect();
        let plan = crate::plan::Directory::plan(root.clone(), files);
        let expr = dynamic(
            CompareOperator::Lte,
            || None,
            dtype.clone(),
            true,
            vortex_expr::col("x"),
        );
        let query = Query {
            rows: None,
            filter: None,
            ordered: false,
            wanted: Wanted::Candidates(vec![Advice::new(expr.bind(&root).unwrap()).unwrap()]),
            emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
        };
        let config = Config {
            workers: 4,
            reads: 4,
            memory: 3,
            top_k: Some(scan::TopK {
                field: FieldOrdinal(0),
                descending: false,
                fetch: 1,
            }),
            objects: vec![Object {
                name: vec![1],
                revision: vec![],
            }],
            ..Config::new(session.clone())
        };
        let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        let mut footers = reads(&scan);
        assert_eq!(footers.len(), 3);
        let first = footers.remove(0);
        for job in footers {
            job.complete(3, Ok(vec![0].into()))
        }
        assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        first.complete(3, Ok(vec![0].into()));
        let (mut visits, mut rows) = (vec![], vec![]);
        loop {
            match advance(&mut worker).unwrap() {
                Progress::Output(batch) => rows.extend(batch.positions()),
                Progress::Done => break,
                Progress::Idle => {
                    let job = scan.next_read(4).unwrap();
                    visits.push(job.span().offset);
                    job.complete(5, Ok(vec![0].into()));
                }
                _ => unreachable!(),
            }
        }
        assert_eq!(
            visits,
            if separate == Some(true) {
                [120, 110, 100]
            } else {
                [100, 110, 120]
            }
        );
        rows.sort_unstable();
        let stride = crate::plan::Directory::STRIDE;
        assert_eq!(rows, [0, 1, stride, stride + 1, 2 * stride, 2 * stride + 1]);
    }
}

/// Vortex nested seed 1480. The parent and child use one physical stream.
#[test]
fn a_child_dictionary_cannot_describe_its_parent() {
    let dict = ColumnPlan::dict(ints([0, 1], &[2], 0), ints([7, 8], &[2], 10)).unwrap();
    let dtype = DType::Struct(
        StructFields::new(["x"].into(), vec![dict.dtype().clone()]),
        NonNullable,
    );
    let parent =
        ColumnPlan::structure(2, dtype, Children::resident(vec![Arc::new(dict)]), None).unwrap();
    let a = vortex_expr::col("a");
    let child = vortex_expr::get_item("x", a.clone());
    let filter = vortex_expr::or(
        vortex_expr::is_not_null(a),
        vortex_expr::lt(child, vortex_expr::lit(0i64)),
    );
    let ask = Ask {
        workers: 1,
        plan: table(vec![Arc::new(parent)]),
        filter: Some(filter),
        wanted: Wanted::All,
        rows: None,
        emit: None,
    };
    assert_eq!(ask.positions().unwrap(), [0, 1]);
}

#[test]
fn a_group_can_only_recheck_advice_on_its_keys() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x", "y"].into(), vec![dtype.clone(), dtype]),
        NonNullable,
    );
    let columns = [[1, 2, 3], [3, 2, 1]]
        .map(|xs| ColumnPlan::resident(PrimitiveArray::from_iter(xs.map(i64::from)).into_array()));
    let plan = Plan::group(3, root.clone(), Children::resident(columns.to_vec())).unwrap();
    let key = vortex_expr::col("x").bind(&root).unwrap();
    let advice = ["x", "y"].map(|name| {
        let test = vortex_expr::lt(vortex_expr::col(name), vortex_expr::lit(3i64));
        Advice::new(test.bind(&root).unwrap()).unwrap()
    });
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::Candidates(advice.to_vec()),
        emit: Emit::grouped_aggregate(vec![key], vec![AggRequest::row_count()]).unwrap(),
    };
    let config = Config::new(scandal::session::new_scan_session());
    let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
    let mut worker = scan.worker();
    let mut groups = 0;
    loop {
        match advance(&mut worker).unwrap() {
            Progress::Output(batch) => groups += batch.array.len(),
            Progress::Done => break,
            _ => panic!("resident keys stalled"),
        }
    }
    assert_eq!(groups, 2);
}

#[test]
fn a_wide_test_page_can_feed_independent_output_pages() {
    let x = ints(0..32, &[32], 0);
    let y = ints(0..32, &[8, 16, 24, 32], 64);
    let plan = table(vec![x, y]);
    let filter = vortex_expr::gt(vortex_expr::col("a"), vortex_expr::lit(1i64));
    let query = Query {
        rows: None,
        ordered: false,
        wanted: Wanted::All,
        filter: Some(filter.bind(plan.dtype()).unwrap()),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap(),
    };
    let config = Config {
        workers: 4,
        objects: vec![Object {
            name: vec![1],
            revision: vec![],
        }],
        batch_rows: 8,
        ..Config::new(scandal::session::new_scan_session())
    };
    let scan = scan::Scan::open(plan, query, config).unwrap();
    let mut worker = scan.worker();
    let mut out = vec![];
    loop {
        match advance(&mut worker).unwrap() {
            Progress::Output(batch) => {
                let positions = batch.positions();
                assert_eq!(
                    positions.first().unwrap() / 8,
                    positions.last().unwrap() / 8
                );
                out.extend(positions);
            }
            Progress::Done => break,
            Progress::Idle => {
                let read = scan.next_read(1).unwrap();
                let len = read.span().len;
                read.complete(2, Ok(vec![0; len as usize].into()));
            }
            _ => panic!("projection stalled"),
        }
    }
    out.sort_unstable();
    assert_eq!(out, (2..32).collect::<Vec<_>>());
    assert_eq!(scan.stats().pages_decoded, 5);
}

#[test]
fn a_shared_proof_can_save_later_waves_without_serializing_the_first() {
    for factor in [1, 10, 100] {
        let ends: Vec<_> = (1..=12).collect();
        let column = Arc::try_unwrap(ints(0..12, &ends, 0)).ok().unwrap();
        let zones: Vec<_> = (0..12i64)
            .map(|v| Zone {
                min: Some(v.into()),
                upper: Some(InclusiveUpper(v.into())),
                ..Default::default()
            })
            .collect();
        let session = scandal::session::new_scan_session();
        let map = ZoneTable::from_zones(
            column.dtype().clone(),
            ends.into(),
            &zones,
            &mut ExecutionCtx::new(session.clone()),
        )
        .unwrap();
        let span = Span {
            object: 0,
            offset: 100,
            len: 1,
        };
        let cell = Cell::read(span, move |_| Ok(Step::Ready(map.clone(), 0)));
        // The footer is inconclusive. Arrival of the page map should
        // judge just that map, even with the first exact read in flight.
        let footer = ZoneTable::from_zones(
            column.dtype().clone(),
            [12].into(),
            &[Zone {
                min: Some(0i64.into()),
                upper: Some(InclusiveUpper(11i64.into())),
                ..Default::default()
            }],
            &mut ExecutionCtx::new(session.clone()),
        )
        .unwrap();
        let column = column
            .with_evidence(Evidence::zones(Cell::ready(footer)))
            .with_evidence(Evidence::zones(cell));
        let plan = table(vec![Arc::new(column)]);
        let query = Query {
            rows: None,
            filter: Some(
                vortex_expr::lt(vortex_expr::col("a"), vortex_expr::lit(1i64))
                    .bind(plan.dtype())
                    .unwrap(),
            ),
            ordered: false,
            wanted: Wanted::All,
            emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        };
        let config = Config {
            workers: 4,
            reads: 4,
            memory: 1 << 20,
            link: LinkEstimate {
                latency_ns: LinkEstimate::OBJECT_STORE.latency_ns * factor / 10,
                ..LinkEstimate::OBJECT_STORE
            },
            ..Config::new(session)
        };
        let scan = scan::Scan::open(plan, query, config).unwrap();
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        let first = reads(&scan);
        let mut offsets: Vec<_> = first.iter().map(|r| r.span().offset).collect();
        offsets.sort_unstable();
        assert_eq!(offsets, [0, 100]);
        let trials = ZONE_TRIALS.get();
        for read in first {
            read.complete(
                1 + LinkEstimate::OBJECT_STORE.latency_ns,
                Ok(vec![0].into()),
            );
        }
        let Progress::Output(batch) = advance(&mut worker).unwrap() else {
            panic!("the map and first page should suffice");
        };
        assert_eq!(batch.positions(), [0]);
        assert!(matches!(advance(&mut worker), Ok(Progress::Done)));
        assert_eq!(ZONE_TRIALS.get() - trials, 1);
    }
}

#[test]
fn measured_demand_can_cover_later_footers_with_one_worker() {
    let root = table(vec![ints([0], &[1], 100)]).dtype().clone();
    let files = (0..8).map(|i| {
        let group = table(vec![ints([i as i64], &[1], 1000 + i * 10)]);
        Cell::read(Span { object: 0, offset: i * 100, len: 10 },
            move |_| Ok(Step::Ready(group.clone(), 0)))
    }).collect();
    let plan = crate::plan::Directory::plan(root.clone(), files);
    let query = Query {
        rows: None, filter: None, ordered: false, wanted: Wanted::All,
        emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let scan = scan::Scan::open(Arc::new(plan), query, Config {
        workers: 1, reads: 8,
        link: LinkEstimate { latency_ns: 30_000_000, bytes_per_s: 1000 },
        ..Config::new(scandal::session::new_scan_session())
    }).unwrap();
    let mut worker = scan.worker();
    let clock = AtomicU64::new(1);
    let mut drain = || {
        loop {
            match worker.step(|| clock.fetch_add(1000, Relaxed)).unwrap() {
                Progress::Continue | Progress::Output(_) => (),
                Progress::Idle => break,
                Progress::Done => panic!("unfinished directory"),
            }
        }
        std::iter::from_fn(|| scan.next_read(clock.load(Relaxed))).collect::<Vec<_>>()
    };
    // The first footer gives both a wait and a CPU sample.
    let mut first = drain();
    assert_eq!(first.len(), 1);
    let read = first.pop().unwrap();
    assert_eq!(read.span().offset, 0);
    let now = clock.fetch_add(40_000_000, Relaxed) + 40_000_000;
    read.complete(now, Ok(vec![0; 10].into()));
    let mut next: Vec<_> = drain().iter().map(|read| read.span().offset).collect();
    next.sort_unstable();
    // 40 ms covers four transfers at 10 ms each, plus one turn
    // for the waiting worker. CPU alone would admit all eight.
    assert_eq!(next, [100, 200, 300, 400, 1000]);
}
