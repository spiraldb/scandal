use super::*;
use crate::condition::{BITMAP_EVALS, ZONE_TRIALS};
use crate::plan::{Cell, UnnestSpec};
use crate::scan::LinkEstimate;
use vortex_array::aggregate_fn::{NumericalAggregateOpts, fns::sum::Sum};
use vortex_array::arrays::{
    Dict, DictArray, ListView, ListViewArray, RunEnd, Struct, StructArray, VarBinArray, VarBinView,
    dict::DictArraySlotsExt, listview::ListViewArraySlotsExt, struct_::StructArrayExt,
};
use vortex_array::dtype::FieldPath;
use vortex_array::validity::Validity;
use vortex_expr::{Lambda, col, pack, var};
use vortex_functions::expr::list_transform;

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
        ..Config::new(crate::session::new_scan_session())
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
            ..Config::new(crate::session::new_scan_session())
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
            }]
            .into(),
            ..Config::new(crate::session::new_scan_session())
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
            4,
            DType::Primitive(PType::I64, NonNullable),
            Span {
                object: 0,
                offset: base,
                len: 1_000_000,
            },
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
    let session = crate::session::new_scan_session();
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
                    group = group
                        .with_field_zones(move |_| Some(crate::plan::Cell::ready(table.clone())));
                }
                let group = Arc::new(group);
                crate::plan::Cell::read(span(0), move |_| Ok(Step::Ready(group.clone(), 0)))
            })
            .collect();
        let plan = crate::plan::Directory::plan(root.clone(), files);
        let query = Query {
            rows: None,
            filter: None,
            ordered: false,
            wanted: top(&root, "x", false, 6),
            emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
        };
        let config = Config {
            workers: 4,
            reads: 4,
            memory: 3,
            objects: vec![Object {
                name: vec![1],
                revision: vec![],
            }]
            .into(),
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
    let config = Config::new(crate::session::new_scan_session());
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
    for (workers, strip, page, batch, live, ordered, wanted, lengths) in [
        (4, 32, 8, 8, 2..32, false, Wanted::All, vec![6, 8, 8, 8]),
        (8, 64, 8, usize::MAX, 0..64, false, Wanted::All, vec![64]),
        (4, 128, 8, 8, 0..32, false, Wanted::All, vec![8; 4]),
        (2, 128, 8, 8, 0..64, false, Wanted::All, vec![8; 8]),
        (1, 128, 8, 8, 0..64, true, Wanted::First(19), vec![8, 8, 3]),
        (128, 128, 1, 8, 0..9, false, Wanted::All, vec![8, 1]),
        (8, 16, 2, 8, 0..128, false, Wanted::All, vec![8; 16]),
        (8, 72, 9, 9, 0..72, false, Wanted::All, vec![9; 8]),
        (128, 128, 1, 8, 0..16384, false, Wanted::All, vec![8; 2048]),
    ] {
        let total = u64::max(live.end, strip);
        let col = |step, offset| {
            let ends = (step..=total).step_by(step as usize).collect::<Vec<_>>();
            ints(0..total as i64, &ends, offset)
        };
        let x = col(strip, 0);
        let y = col(page, 2 * total);
        let mut columns = vec![x, y];
        if strip < total {
            // The last, common payload page releases all stretches at once.
            columns.push(col(total, 4 * total));
        }
        if page == 9 {
            columns.push(ints(
                0..72,
                &[0, 8, 8, 16, 24, 32, 40, 48, 56, 64, 72],
                4 * total,
            ));
        }
        let fields = (1..columns.len()).map(|i| FieldOrdinal(i).into()).collect();
        let plan = table(columns);
        let filter = if live.start > 0 {
            vortex_expr::gt(
                vortex_expr::col("a"),
                vortex_expr::lit(live.start as i64 - 1),
            )
        } else {
            vortex_expr::lt(vortex_expr::col("a"), vortex_expr::lit(live.end as i64))
        };
        let query = Query {
            rows: None,
            ordered,
            wanted,
            filter: Some(filter.bind(plan.dtype()).unwrap()),
            emit: Path::project(plan.dtype(), fields).unwrap(),
        };
        let config = Config {
            workers,
            objects: vec![Object {
                name: vec![1],
                revision: vec![],
            }]
            .into(),
            batch_rows: batch,
            ..Config::new(crate::session::new_scan_session())
        };
        let scan = scan::Scan::open(plan, query, config).unwrap();
        let mut worker = scan.worker();
        let mut out = vec![];
        loop {
            match worker.step(|| 1).unwrap() {
                Progress::Continue => (),
                Progress::Output(batch) => out.push(batch.positions()),
                Progress::Done => break,
                Progress::Idle => {
                    let read = scan.next_read(1).unwrap();
                    let len = read.span().len;
                    read.complete(2, Ok(vec![0; len as usize].into()));
                }
            }
        }

        if !ordered {
            out.sort_unstable();
        }
        assert_eq!(out.iter().map(Vec::len).collect::<Vec<_>>(), lengths);
        assert_eq!(
            out.into_iter().flatten().collect::<Vec<_>>(),
            live.clone().take(lengths.iter().sum()).collect::<Vec<_>>()
        );
        if live.start > 0 {
            assert_eq!(scan.stats().pages_decoded, 5);
        }
        if page == batch as u64 {
            assert_eq!(scan.stats().column_work[0][5], 0);
        }
    }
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
        let session = crate::session::new_scan_session();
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
        let column = column.with_zones(Cell::ready(footer)).with_zones(cell);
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
fn projection_shares_encoded_values() {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let entries = PrimitiveArray::from_iter(0..256i64).into_array();
    let codes = PrimitiveArray::from_iter((0..4096u32).map(|i| i % 256)).into_array();
    let ends = PrimitiveArray::from_iter((1..=256u32).map(|i| i * 16)).into_array();
    let dtype = DType::Primitive(PType::F64, NonNullable);
    let cast = vortex_expr::cast(vortex_expr::col("a"), dtype.clone());
    let list = list_transform(
        vortex_expr::col("a"),
        Lambda::new(["x"], vortex_expr::cast(var("x"), dtype)).unwrap(),
    );
    let sizes = PrimitiveArray::from_iter([1u32; 4096]).into_array();
    for (array, expr) in [
        (
            DictArray::try_new(codes.clone(), entries.clone())
                .unwrap()
                .into_array(),
            cast.clone(),
        ),
        (
            RunEnd::try_new(ends, entries.clone(), &mut ctx)
                .unwrap()
                .into_array(),
            cast,
        ),
        (
            ListViewArray::try_new(entries, codes, sizes, Validity::NonNullable, &mut ctx)
                .unwrap()
                .into_array(),
            list,
        ),
    ] {
        let plan = table(vec![ColumnPlan::resident(array)]);
        let expr = vortex_expr::pack([("v", expr)], NonNullable);
        let query = Query {
            rows: None,
            ordered: false,
            filter: None,
            wanted: Wanted::All,
            emit: Emit::Project(expr.bind(plan.dtype()).unwrap()),
        };
        let config = Config {
            workers: 8,
            batch_rows: 512,
            ..Config::new(crate::session::new_scan_session())
        };
        let scan = scan::Scan::open(plan, query, config).unwrap();
        let mut worker = scan.worker();
        let mut values = vec![];
        while let Progress::Output(batch) = advance(&mut worker).unwrap() {
            let field = batch
                .array
                .as_opt::<Struct>()
                .unwrap()
                .unmasked_field(0)
                .clone();
            let child = field
                .as_opt::<ListView>()
                .map_or(field.clone(), |v| v.elements().clone());
            values.push(
                child
                    .as_opt::<Dict>()
                    .map_or(child.clone(), |d| d.values().clone()),
            );
        }
        assert_eq!(values.len(), 8);
        assert_eq!(values[0].len(), 256);
        assert!(values.iter().all(|v| ArrayRef::ptr_eq(v, &values[0])));
    }
}

#[test]
fn one_take_shares_prepared_string_views_across_vectors() {
    let strings = VarBinArray::from_strs(vec!["a", "b", "c", "d", "e"]).into_array();
    let plan = table(vec![ColumnPlan::resident(strings)]);
    let query = Query {
        rows: None,
        ordered: true,
        filter: None,
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        workers: 1,
        batch_rows: 2,
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(plan, query, config).unwrap();
    let mut worker = scan.worker();
    let mut fields = vec![];
    while let Progress::Output(batch) = advance(&mut worker).unwrap() {
        fields.push(
            batch
                .array
                .as_opt::<Struct>()
                .unwrap()
                .unmasked_field(0)
                .clone(),
        );
    }
    assert_eq!(
        fields.iter().map(|a| a.len()).collect::<Vec<_>>(),
        [2, 2, 1]
    );
    for pair in fields.windows(2) {
        let left = pair[0].as_opt::<VarBinView>().unwrap();
        let right = pair[1].as_opt::<VarBinView>().unwrap();
        assert_eq!(left.views().as_ptr_range().end, right.views().as_ptr());
    }
}

#[test]
fn measured_demand_can_cover_later_footers_with_one_worker() {
    let root = table(vec![ints([0], &[1], 100)]).dtype().clone();
    let files = (0..8)
        .map(|i| {
            let group = table(vec![ints([i as i64], &[1], 1000 + i * 10)]);
            Cell::read(
                Span {
                    object: 0,
                    offset: i * 100,
                    len: 10,
                },
                move |_| Ok(Step::Ready(group.clone(), 0)),
            )
        })
        .collect();
    let plan = crate::plan::Directory::plan(root.clone(), files);
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::All,
        emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let scan = scan::Scan::open(
        Arc::new(plan),
        query,
        Config {
            workers: 1,
            reads: 8,
            link: LinkEstimate {
                latency_ns: 30_000_000,
                bytes_per_s: 1000,
            },
            ..Config::new(crate::session::new_scan_session())
        },
    )
    .unwrap();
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

#[test]
fn parallel_projection_prices_repeated_domains_and_honors_host_limits() {
    for (batch_rows, domain) in [(65536, 65536), (40000, 65536), (65536, 2)] {
        let entries = VarBinArray::from_strs(vec!["an out of line string"; domain]).into_array();
        let codes =
            PrimitiveArray::from_iter((0..65536u32).map(|i| i % domain as u32)).into_array();
        let dict = DictArray::try_new(codes, entries).unwrap().into_array();
        let plan = table(vec![
            ColumnPlan::resident(PrimitiveArray::from_iter(0..65536i64).into_array()),
            ColumnPlan::resident(dict),
        ]);
        let query = Query {
            rows: None,
            ordered: false,
            filter: None,
            wanted: Wanted::All,
            emit: Path::project(
                plan.dtype(),
                vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
            )
            .unwrap(),
        };
        let config = Config {
            workers: 8,
            batch_rows,
            ..Config::new(crate::session::new_scan_session())
        };
        let scan = scan::Scan::open(plan, query, config).unwrap();
        let mut worker = scan.worker();
        let mut lengths = Vec::new();
        while let Progress::Output(batch) = advance(&mut worker).unwrap() {
            let fields = batch.array.as_::<Struct>();
            assert!(fields.unmasked_field(1).is::<Dict>());
            lengths.push(batch.array.len());
        }
        lengths.sort_unstable();
        assert_eq!(lengths.iter().sum::<usize>(), 65536);
        assert!(lengths.iter().all(|&n| n <= batch_rows));
        if domain == 2 {
            assert!(lengths.len() > 1);
        } else {
            assert_eq!(lengths.len(), 65536usize.div_ceil(batch_rows));
        }
    }
}

#[test]
fn a_dense_filter_shares_the_dictionary_across_output_batches() {
    let entries = PrimitiveArray::from_iter(0..256i64).into_array();
    let codes = PrimitiveArray::from_iter((0..4096u32).map(|i| i % 256)).into_array();
    let plan = table(vec![
        ColumnPlan::resident(PrimitiveArray::from_iter(0..4096i64).into_array()),
        ColumnPlan::resident(
            DictArray::try_new(codes, entries.clone())
                .unwrap()
                .into_array(),
        ),
    ]);
    let filter = vortex_expr::lt(vortex_expr::col("a"), vortex_expr::lit(4095i64));
    let query = Query {
        rows: None,
        ordered: true,
        filter: Some(filter.bind(plan.dtype()).unwrap()),
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap(),
    };
    let config = Config {
        batch_rows: 512,
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(plan, query, config).unwrap();
    let mut worker = scan.worker();
    let mut rows = 0;
    while let Progress::Output(batch) = advance(&mut worker).unwrap() {
        let fields = batch.array.as_opt::<Struct>().unwrap();
        let field = fields.unmasked_field(0);
        let dict = field.as_opt::<Dict>().unwrap();
        assert!(ArrayRef::ptr_eq(dict.values(), &entries));
        rows += field.len();
    }
    assert_eq!(rows, 4095);
}

#[test]
fn a_contiguous_projection_releases_unused_page_buffers() {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let entries = PrimitiveArray::from_iter(0..8192i64).into_array();
    let codes = PrimitiveArray::from_iter(0..8192u32).into_array();
    let sizes = PrimitiveArray::from_iter([1u32; 8192]).into_array();
    for array in [
        entries.clone(),
        VarBinArray::from_strs(vec!["an out of line string"; 8192]).into_array(),
        DictArray::try_new(codes.clone(), entries.clone())
            .unwrap()
            .into_array(),
        ListViewArray::try_new(entries, codes, sizes, Validity::NonNullable, &mut ctx)
            .unwrap()
            .into_array(),
    ] {
        let plan = table(vec![ColumnPlan::resident(array.clone())]);
        let query = Query {
            rows: Some(RowSet::from_range(4000..4002)),
            ordered: true,
            filter: None,
            wanted: Wanted::All,
            emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        };
        let scan =
            scan::Scan::open(plan, query, Config::new(crate::session::new_scan_session())).unwrap();
        let mut worker = scan.worker();
        let Progress::Output(batch) = advance(&mut worker).unwrap() else {
            panic!()
        };
        let field = batch
            .array
            .as_opt::<Struct>()
            .unwrap()
            .unmasked_field(0)
            .clone();
        assert_eq!(field.len(), 2);
        for i in 0..2 {
            assert_eq!(
                field.execute_scalar(i, &mut ctx).unwrap(),
                array.execute_scalar(4000 + i, &mut ctx).unwrap()
            );
        }
        for a in field.depth_first_traversal() {
            for b in a.buffers() {
                assert!(
                    b.backing_capacity() < 8192,
                    "{} held {}",
                    field.dtype(),
                    b.backing_capacity()
                );
            }
        }
    }
}

#[test]
fn fragmented_input_is_delivered_once_when_the_consumer_accepts_it() {
    let column = ColumnPlan::resident(PrimitiveArray::from_iter(0..4096i64).into_array());
    let plan = table(vec![column]);
    let sum = AggRequest::top_field(
        plan.dtype(),
        FieldOrdinal(0),
        Sum.bind(NumericalAggregateOpts::default()),
    )
    .unwrap();
    let project = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    for emit in [Emit::scalar_aggregate(vec![sum]), project] {
        let query = Query {
            rows: Some(RowSet::from_ranges((0..4096).step_by(2).map(|i| i..i + 1))),
            filter: None,
            ordered: false,
            wanted: Wanted::All,
            emit,
        };
        let scan = scan::Scan::open(
            plan.clone(),
            query,
            Config {
                workers: 8,
                ..Config::new(crate::session::new_scan_session())
            },
        )
        .unwrap();
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker).unwrap(), Progress::Output(_)));
        assert!(matches!(advance(&mut worker).unwrap(), Progress::Done));
    }
}

#[test]
fn only_projection_expands_runs_for_host_batches() {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let ends = PrimitiveArray::from_iter([2048u32, 4100]).into_array();
    let entries = PrimitiveArray::from_iter([1i64, 2]).into_array();
    let runs = RunEnd::try_new_offset_length(ends, entries, 3, 4096, &mut ctx)
        .unwrap()
        .into_array();
    for aggregate in [false, true] {
        PREPARED.set(0);
        let plan = table(vec![ColumnPlan::resident(runs.clone())]);
        let emit = if aggregate {
            let sum = AggRequest::top_field(
                plan.dtype(),
                FieldOrdinal(0),
                Sum.bind(NumericalAggregateOpts::default()),
            )
            .unwrap();
            Emit::scalar_aggregate(vec![sum])
        } else {
            let expr = vortex_expr::pack([("v", vortex_expr::col("a"))], NonNullable);
            Emit::Project(expr.bind(plan.dtype()).unwrap())
        };
        let query = Query {
            rows: None,
            ordered: true,
            filter: None,
            wanted: Wanted::All,
            emit,
        };
        let scan = scan::Scan::open(
            plan,
            query,
            Config {
                batch_rows: 512,
                ..Config::new(crate::session::new_scan_session())
            },
        )
        .unwrap();
        let mut worker = scan.worker();
        let mut batches = 0;
        let mut codes = vec![];
        while let Progress::Output(batch) = advance(&mut worker).unwrap() {
            batches += 1;
            if !aggregate {
                let field = batch.array.as_::<Struct>().unmasked_field(0).clone();
                let index = field.as_::<Dict>().codes().clone();
                codes.push(index.execute::<PrimitiveArray>(&mut ctx).unwrap());
            }
        }
        assert_eq!(batches, if aggregate { 1 } else { 8 });
        // Both endpoints cut through runs. The transition falls inside a
        // batch, and all batches share a single expansion.
        if !aggregate {
            let indices = codes
                .iter()
                .flat_map(|a| a.as_slice::<u64>().iter().copied());
            assert!(indices.eq((3..4099).map(|i| u64::from(i >= 2048))));
        }
        for pair in codes.windows(2) {
            assert_eq!(
                pair[0].as_slice::<u64>().as_ptr_range().end,
                pair[1].as_slice::<u64>().as_ptr(),
            );
        }
        assert_eq!(PREPARED.get(), usize::from(!aggregate));
    }
}

#[test]
fn a_transfer_limit_does_not_split_the_next_cpu_refill() {
    let plan = table(vec![ints(0..9, &(1..=9).collect::<Vec<_>>(), 0)]);
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let scan = scan::Scan::open(
        plan,
        query,
        Config {
            workers: 1,
            reads: 8,
            link: LinkEstimate {
                latency_ns: 3_000_000,
                bytes_per_s: 1000,
            },
            ..Config::new(crate::session::new_scan_session())
        },
    )
    .unwrap();
    let mut worker = scan.worker();
    let clock = AtomicU64::new(1);
    let mut pull = || loop {
        let progress = worker.step(|| clock.fetch_add(1000, Relaxed)).unwrap();
        if let Some(read) = scan.next_read(clock.load(Relaxed)) {
            break read;
        }
        assert!(matches!(progress, Progress::Continue | Progress::Output(_)));
    };
    let first = pull();
    assert_eq!(first.span().len, 1);
    first.complete(
        clock.fetch_add(4_000_000, Relaxed) + 4_000_000,
        Ok(vec![0].into()),
    );
    // A four-transfer wait does not mean four pages. All eight neighbours
    // fit one request and the worker can prepare them before that pull.
    assert_eq!(
        pull().span(),
        Span {
            object: 0,
            offset: 2,
            len: 15
        }
    );
}

#[test]
fn a_dense_dictionary_slice_sheds_the_read_without_expanding_the_strings() {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let codes = PrimitiveArray::from_iter([0u8, 1].into_iter().cycle().take(65536))
        .into_array()
        .slice(256..512)
        .unwrap();
    let entries = VarBinArray::from_strs(vec![
        "one long dictionary entry",
        "another long dictionary entry",
    ])
    .into_array();
    let dict = DictArray::try_new(codes, entries).unwrap().into_array();
    let batch = StructArray::try_new(["s"].into(), vec![dict.clone()], 256, Validity::NonNullable)
        .unwrap()
        .into_array();
    let batch = crate::decode::prepare::survivors(batch, &mut ctx).unwrap();
    let out = batch.as_opt::<Struct>().unwrap().unmasked_field(0).clone();
    assert!(out.is::<Dict>(), "{:?}", out.encoding_id());
    for i in 0..2 {
        assert_eq!(
            out.execute_scalar(i, &mut ctx).unwrap(),
            dict.execute_scalar(i, &mut ctx).unwrap()
        );
    }
    for part in out.depth_first_traversal() {
        assert!(
            part.buffers()
                .into_iter()
                .all(|b| b.backing_capacity() < 65536)
        );
    }
}

#[test]
fn a_cut_pays_for_dispatch_and_shares_the_read() {
    for (n, pages, advice, tick, spans) in [
        (4096, 1, true, 1, 8),
        // Splitting six equal stretches in two takes two waves on eight
        // workers. It costs six handoffs without shortening the last wave.
        (4096, 6, true, 1, 6),
        (4096, 1, false, 1, 8),
        (4096, 1, false, 10000, 1),
        (25, 1, false, 100, 1),
    ] {
        let ends = (1..=pages).map(|k| k * n).collect::<Vec<_>>();
        let n = (n * pages) as i64;
        let plan = table(vec![ints((0..n).map(|i| i % 2), &ends, 0)]);
        let test = vortex_expr::gt(vortex_expr::col("a"), vortex_expr::lit(0i64));
        let test = test.bind(plan.dtype()).unwrap();
        let (wanted, filter) = if advice {
            (Wanted::Candidates(vec![Advice::new(test).unwrap()]), None)
        } else {
            (Wanted::All, Some(test))
        };
        let query = Query {
            rows: None,
            ordered: false,
            wanted,
            filter,
            emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        };
        let session = crate::session::new_scan_session();
        let scan = Program::new(plan, query, session.clone())
            .unwrap()
            .drive(
                Config {
                    workers: 8,
                    ..Config::new(session)
                },
                false,
            )
            .unwrap();
        let mut worker = scan.driver().unwrap();
        let mut rows = vec![];
        let clock = AtomicU64::new(1);
        let mut reads = 0;
        loop {
            match scan
                .step(&mut worker, &|| clock.fetch_add(tick, Relaxed))
                .unwrap()
            {
                Progress::Continue => (),
                Progress::Output(batch) => rows.extend(batch.positions()),
                Progress::Done => break,
                Progress::Idle => {
                    let root = scan.root.load_full().unwrap();
                    let scheduler = root.as_ref().as_ref().unwrap();
                    if reads == 0 {
                        assert_eq!(scheduler.open_spans.load(Relaxed), spans);
                    }
                    let read = scan.next_read(clock.load(Relaxed), None).unwrap();
                    reads += 1;
                    let len = read.span().len;
                    read.land(
                        clock.fetch_add(tick, Relaxed),
                        Ok(vec![0; len as usize].into()),
                    );
                }
            }
        }
        rows.sort_unstable();
        assert!((1..=pages).contains(&reads));
        assert_eq!(rows, (1..n as u64).step_by(2).collect::<Vec<_>>());
    }
}

#[test]
fn eight_workers_can_drain_one_surviving_stretch() {
    for ordered in [false, true] {
        drain_survivors(ordered);
    }
}

fn drain_survivors(ordered: bool) {
    let n = 65536;
    let ends = (1..=8).map(|i| i * n).collect::<Vec<_>>();
    let plan = table(vec![ints(0..(8 * n) as i64, &ends, 0)]);
    let filter = vortex_expr::gt(vortex_expr::col("a"), vortex_expr::lit((7 * n - 1) as i64));
    let query = Query {
        rows: None,
        ordered,
        wanted: Wanted::All,
        filter: Some(filter.bind(plan.dtype()).unwrap()),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let scan = scan::Scan::open(
        plan,
        query,
        Config {
            workers: 8,
            ..Config::new(crate::session::new_scan_session())
        },
    )
    .unwrap();
    let mut workers = (0..8).map(|_| scan.worker()).collect::<Vec<_>>();
    let mut rows = vec![];
    let clock = AtomicU64::new(1);
    for worker in &mut workers {
        loop {
            match worker.step(|| clock.fetch_add(1, Relaxed)).unwrap() {
                Progress::Continue => (),
                Progress::Output(batch) => {
                    rows.extend(batch.positions());
                    break;
                }
                Progress::Idle => {
                    let read = scan.next_read(clock.load(Relaxed)).expect("pending page");
                    let len = read.span().len;
                    read.complete(
                        clock.fetch_add(1, Relaxed),
                        Ok(vec![0; len as usize].into()),
                    );
                }
                _ => panic!("no work for a worker"),
            }
        }
    }
    if !ordered {
        rows.sort_unstable();
    }
    assert_eq!(rows, (7 * n..8 * n).collect::<Vec<_>>());
}

#[test]
fn filter_and_projection_share_one_dictionary_across_code_pages() {
    for siblings in [false, true] {
        BITMAP_EVALS.set(0);
        let entries = ColumnPlan::resident(PrimitiveArray::from_iter(0..64i64).into_array());
        let pages = (0..4)
            .map(|_| {
                ColumnPlan::resident(
                    PrimitiveArray::from_iter((0..1024u32).map(|i| i % 64)).into_array(),
                )
            })
            .collect::<Vec<_>>();
        let column = if siblings {
            let parts = pages
                .into_iter()
                .map(|codes| Arc::new(ColumnPlan::dict(codes, entries.clone()).unwrap()))
                .collect::<Vec<_>>();
            // Sibling pages declare their common scope on the chunk.
            ColumnPlan::concat(parts[0].dtype().clone(), parts)
                .unwrap()
                .holding_column(&entries)
                .unwrap()
        } else {
            let codes = ColumnPlan::concat(pages[0].dtype().clone(), pages).unwrap();
            ColumnPlan::dict(Arc::new(codes), entries).unwrap()
        };
        let plan = table(vec![Arc::new(column)]);
        let value = vortex_expr::cast(
            vortex_expr::col("a"),
            DType::Primitive(PType::F64, NonNullable),
        );
        let query = Query {
            rows: None,
            ordered: true,
            filter: Some(
                vortex_expr::lt(vortex_expr::col("a"), vortex_expr::lit(60i64))
                    .bind(plan.dtype())
                    .unwrap(),
            ),
            wanted: Wanted::All,
            emit: Emit::Project(
                vortex_expr::pack([("v", value)], NonNullable)
                    .bind(plan.dtype())
                    .unwrap(),
            ),
        };
        let config = Config {
            batch_rows: 256,
            ..Config::new(crate::session::new_scan_session())
        };
        let scan = scan::Scan::open(plan, query, config).unwrap();
        let mut worker = scan.worker();
        let mut values = vec![];
        let mut rows = 0;
        while let Progress::Output(batch) = advance(&mut worker).unwrap() {
            let fields = batch.array.as_::<Struct>();
            let field = fields.unmasked_field(0);
            rows += field.len();
            values.push(field.as_::<Dict>().values().clone());
        }
        assert_eq!(rows, 3840);
        assert_eq!(BITMAP_EVALS.take(), 1, "siblings={siblings}");
        assert!(values.iter().all(|v| ArrayRef::ptr_eq(v, &values[0])));
        drop(values);
        assert_eq!(scan.drawn(), 0);
    }
}

#[test]
fn one_list_can_feed_every_worker_in_order() -> VortexResult<()> {
    let lists = ColumnPlan::list(
        DType::List(Arc::new(DType::from(PType::I64)), NonNullable),
        ColumnPlan::resident(PrimitiveArray::from_iter([0, 0, 4096]).into_array()),
        ColumnPlan::resident(PrimitiveArray::from_iter(0..4096i64).into_array()),
        None,
    )?;
    let plan = table(vec![Arc::new(lists)]);
    let path = FieldPath::from_name("a");
    let row = UnnestSpec::virtual_row_dtype(plan.dtype(), &path, Default::default())?;
    let spec = UnnestSpec::new(path, pack([("a", col("a"))], NonNullable).bind(&row)?);
    let plan = Arc::new(Plan::concat(
        plan.dtype().clone(),
        vec![plan.clone(), plan],
    )?);
    // The second list follows measured host returns. The cap alone would
    // leave one worker with all but the last element.
    for (tick, cap, wanted, batches, total) in [
        (1, 4095, Wanted::All, 8, 8192),
        (1, usize::MAX, Wanted::First(4095), 4, 4095),
        (10000, usize::MAX, Wanted::First(4095), 1, 4095),
        (10000, 1000, Wanted::First(4095), 5, 4095),
    ] {
        let query = Query {
            rows: None,
            filter: None,
            ordered: true,
            wanted,
            emit: Emit::unnest(spec.clone()),
        };
        let session = crate::session::new_scan_session();
        let config = Config {
            workers: 4,
            batch_rows: cap,
            ..Config::new(session.clone())
        };
        let scan = scan::Scan::open(plan.clone(), query, config)?;
        let mut workers = (0..4).map(|_| scan.worker()).collect::<Vec<_>>();
        let clock = AtomicU64::new(1);
        let mut ctx = ExecutionCtx::new(session);
        let mut out = Vec::new();
        let mut next = 0;
        loop {
            match workers[next % 4].step(|| clock.fetch_add(tick, Relaxed))? {
                Progress::Continue => (),
                Progress::Idle => panic!("resident list stalled"),
                Progress::Done => break,
                Progress::Output(batch) => {
                    assert_eq!(batch.sequence, next as u64);
                    assert!(batch.array.len() <= cap);
                    let parent = if out.len() < 4096 { 1 } else { 3 };
                    assert_eq!(batch.positions(), vec![parent; batch.array.len()]);
                    clock.fetch_add(batch.array.len() as u64, Relaxed);
                    let array = batch.array.execute::<StructArray>(&mut ctx)?;
                    let a = array
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    out.extend_from_slice(a.as_slice::<i64>());
                    next += 1;
                }
            }
        }
        assert_eq!(next, batches);
        assert_eq!(out, (0..4096).cycle().take(total).collect::<Vec<_>>());
    }
    Ok(())
}

#[test]
fn coalesced_dictionary_cutoff_skips_only_disjoint_code_pages() {
    for packed in [false, true] {
        let decoded = Arc::new(AtomicI64::new(0));
        let chunk = |base, entries: [i64; 3]| {
            let counter = decoded.clone();
            let codes = Arc::new(ColumnPlan::array(
                4,
                DType::Primitive(PType::I64, NonNullable),
                Span {
                    object: 0,
                    offset: base,
                    len: 1,
                },
                move |_| {
                    counter.fetch_add(1, Relaxed);
                    Ok(PrimitiveArray::from_iter([0i64, 1, 0, 1]).into_array())
                },
            ));
            let plan = Arc::new(ColumnPlan::dict(codes, ints(entries, &[3], base + 1)).unwrap());
            if packed {
                let directory = Cell::read(
                    Span {
                        object: 0,
                        offset: base,
                        len: 2,
                    },
                    move |_| Ok(Step::Ready(plan.clone(), 0)),
                );
                Arc::new(ColumnPlan::packed(
                    4,
                    DType::Primitive(PType::I64, NonNullable),
                    directory,
                ))
            } else {
                plan
            }
        };
        let pages = vec![chunk(0, [0, 9, 4]), chunk(10, [0, 1, 4])];
        let col_plan = ColumnPlan::concat(pages[0].dtype().clone(), pages).unwrap();
        let cutoff = dynamic(
            CompareOperator::Lte,
            || Some(1i64.into()),
            DType::Primitive(PType::I64, NonNullable),
            true,
            col("a"),
        );
        let ask = Ask {
            workers: 1,
            plan: table(vec![Arc::new(col_plan)]),
            filter: Some(vortex_expr::and(
                // The first conjunct and cutoff both admit zero. Only the
                // second conjunct proves a joint miss on the first page.
                vortex_expr::and(
                    vortex_expr::not_eq(col("a"), vortex_expr::lit(4i64)),
                    vortex_expr::gt(col("a"), vortex_expr::lit(0i64)),
                ),
                cutoff,
            )),
            wanted: Wanted::All,
            rows: None,
            emit: None,
        };
        let (rows, reads) = ask.reads(None).unwrap();
        assert_eq!(rows, vec![vec![Some(1)]; 2]);
        assert_eq!(reads, [0, 10]);
        assert_eq!(decoded.load(Relaxed), 1);
    }
}

#[test]
fn registered_code_histogram_reaches_grouped_and_scalar_counts() -> VortexResult<()> {
    thread_local! { static CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let pattern = [Some(2u32), None, Some(0), Some(2), Some(1), None, Some(3)];
    let rows = pattern.len() * 8192;
    let codes =
        PrimitiveArray::from_option_iter(pattern.into_iter().cycle().take(rows)).into_array();
    scandal_vortex_kernels::histogram::register_code_histogram(
        &session,
        codes.encoding_id(),
        |codes, counts, ctx| {
            CALLS.set(CALLS.get() + 1);
            for i in 0..codes.len() {
                let code = codes
                    .execute_scalar(i, ctx)?
                    .as_primitive()
                    .as_opt::<usize>()
                    .unwrap()
                    .unwrap_or(counts.len() - 1);
                counts[code] += 1;
            }
            Ok(true)
        },
    );
    let entries = PrimitiveArray::from_option_iter([Some(7i64), None, Some(7), Some(0), Some(9)])
        .into_array();
    let column = Arc::new(ColumnPlan::dict(
        ColumnPlan::resident(codes),
        ColumnPlan::resident(entries),
    )?);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![column.dtype().clone()]),
        NonNullable,
    );
    let plan = Plan::group(rows as u64, root.clone(), Children::resident(vec![column]))?;
    let plan = Arc::new(plan);
    for (test, expected) in [
        (None, [3, 3, 1]),
        (
            Some(vortex_expr::not_eq(col("x"), vortex_expr::lit(0i64))),
            [0, 3, 0],
        ),
        (Some(vortex_functions::expr::is_null(col("x"))), [3, 0, 0]),
        // Only an unused entry matches.
        (
            Some(vortex_expr::eq(col("x"), vortex_expr::lit(9i64))),
            [0, 0, 0],
        ),
    ] {
        let filter = test.map(|expr| expr.bind(&root)).transpose()?;
        // Explicit positions force ordinary row selection on the same codes.
        let all = Some(RowSet::from_range(0..rows as u64));
        let keys = vec![col("x").bind(&root)?];
        let grouped = Emit::grouped_aggregate(keys.clone(), vec![AggRequest::row_count()])?;
        let distinct = Emit::grouped_aggregate(keys, vec![])?;
        let count = Emit::scalar_aggregate(vec![AggRequest::row_count()]);
        for (emit, ordered, positions) in [
            (grouped.clone(), false, None),
            (grouped, false, all.clone()),
            (distinct.clone(), false, None),
            (distinct, false, all.clone()),
            (count.clone(), false, None),
            (count.clone(), true, None),
            (count, false, all),
        ] {
            let scalar = emit.is_scalar_aggregate();
            let key_only = emit.aggregates().is_empty();
            if scalar && filter.is_none() {
                continue;
            }
            let direct = positions.is_none();
            // Row six has key zero. A late map can reject that row for
            // every filter here, but must not split an already counted page.
            if direct && filter.is_some() {
                LATE_REJECT.set(Some(6..7));
            }
            CALLS.set(0);
            let query = Query {
                rows: positions,
                filter: filter.clone(),
                ordered,
                wanted: Wanted::All,
                emit,
            };
            let scan = scan::Scan::open(
                plan.clone(),
                query,
                Config {
                    workers: 8,
                    ..Config::new(session.clone())
                },
            )?;
            let mut worker = scan.worker();
            let mut batches = 0;
            let mut totals = [0u64; 3];
            loop {
                match advance(&mut worker)? {
                    Progress::Output(batch) => {
                        batches += 1;
                        let out = batch.array.execute::<StructArray>(&mut ctx)?;
                        let fields = out.iter_unmasked_fields().collect::<Vec<_>>();
                        assert_eq!(fields.len(), if scalar || key_only { 1 } else { 2 });
                        for i in 0..out.len() {
                            if scalar {
                                assert!(batch.rows.is_empty());
                                totals[0] += fields[0]
                                    .execute_scalar(i, &mut ctx)?
                                    .as_primitive()
                                    .as_opt::<u64>()
                                    .unwrap()
                                    .unwrap();
                                continue;
                            }
                            let key = fields[0]
                                .execute_scalar(i, &mut ctx)?
                                .as_primitive()
                                .as_opt::<i64>()
                                .unwrap();
                            let slot = match key {
                                None => 0,
                                Some(7) => 1,
                                Some(0) => 2,
                                _ => panic!("unexpected group {key:?}"),
                            };
                            if key_only {
                                // Duplicate entries and null codes can produce the
                                // same key. Merge partials as the consumer does.
                                totals[slot] = 1;
                                continue;
                            }
                            totals[slot] += fields[1]
                                .execute_scalar(i, &mut ctx)?
                                .as_primitive()
                                .as_opt::<u64>()
                                .unwrap()
                                .unwrap();
                        }
                    }
                    Progress::Done => break,
                    _ => panic!("resident scan stalled"),
                }
            }
            assert_eq!(LATE_REJECT.take(), None);
            if scalar {
                assert!(batches > 0);
                assert_eq!(totals[0], expected.iter().sum::<u64>() * 8192);
            } else if key_only {
                assert_eq!(totals, expected.map(|n| u64::from(n != 0)));
            } else {
                assert_eq!(totals, expected.map(|n| n * 8192));
            }
            assert_eq!(CALLS.get(), usize::from(direct));
            if direct {
                assert_eq!(batches, usize::from(scalar || expected != [0; 3]));
                assert_eq!(
                    scan.stats().values_tested,
                    if filter.is_some() { 6 } else { 0 }
                );
            }
        }
    }

    // Both files start unopened. Only the first refines to a dense plan.
    // The second file's only 13 is deleted, while its 11 must survive.
    let codes = PrimitiveArray::from_iter([0u32, 1, 1]).into_array();
    let entries = PrimitiveArray::from_option_iter([Some(13i64), Some(11)]).into_array();
    let column = Arc::new(ColumnPlan::dict(
        ColumnPlan::resident(codes),
        ColumnPlan::resident(entries),
    )?);
    let group = Plan::group(3, root.clone(), Children::resident(vec![column]))?;
    let flags = ColumnPlan::flags(3, Cell::ready(RowSet::from_range(0..1)));
    let deleted = Plan::deletes(Arc::new(group), Arc::new(flags))?;
    let listing = Arc::new(crate::plan::Directory::plan(
        root.clone(),
        vec![Cell::ready(plan), Cell::ready(Arc::new(deleted))],
    ));
    for fallback in [false, true] {
        CALLS.set(0);
        // Force ordinary reduction after the histogram settled the predicate.
        DROP_HISTOGRAM.set(fallback);
        let query = Query {
            rows: None,
            filter: Some(vortex_expr::not_eq(col("x"), vortex_expr::lit(0i64)).bind(&root)?),
            ordered: false,
            wanted: Wanted::All,
            emit: Emit::grouped_aggregate(vec![col("x").bind(&root)?], vec![])?,
        };
        let scan = scan::Scan::open(listing.clone(), query, Config::new(session.clone()))?;
        let mut worker = scan.worker();
        let mut keys = Vec::new();
        loop {
            match advance(&mut worker)? {
                Progress::Output(batch) => {
                    let out = batch.array.execute::<StructArray>(&mut ctx)?;
                    let key = out.unmasked_field(0);
                    for i in 0..out.len() {
                        keys.push(
                            key.execute_scalar(i, &mut ctx)?
                                .as_primitive()
                                .as_opt::<i64>()
                                .unwrap(),
                        );
                    }
                }
                Progress::Done => break,
                _ => panic!("resident listing stalled"),
            }
        }
        keys.sort_unstable();
        keys.dedup();
        assert_eq!(keys, [Some(7), Some(11)]);
        assert_eq!(CALLS.get(), 1);
        assert!(!DROP_HISTOGRAM.get());
    }
    Ok(())
}
