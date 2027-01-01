use super::*;
use crate::scan::{OrderKey, TopN};
use std::cmp::Ordering;
use vortex_array::arrays::VarBinViewArray;
use vortex_expr::col;

#[test]
fn winners_keep_boundary_ties_and_leave_offset_to_sort() {
    for workers in 1..=8 {
        for complete in [false, true] {
            let run = table(vec![ints([0, 2, 3], &[1, 3], 0), ints(0..3, &[3], 100)]);
            let dtype = run.dtype().clone();
            let sorted = Plan::concat(dtype.clone(), vec![run])
                .unwrap()
                .with_order(Order::Run(SortKey {
                    field: FieldOrdinal(0),
                    direction: SortDirection::Ascending,
                    nulls: None,
                    comparator: FloatOrder::TotalOrder,
                }));
            let other = table(vec![ints([2, 1, 2], &[2, 3], 200), ints(3..6, &[3], 300)]);
            let plan = Arc::new(Plan::concat(dtype, vec![Arc::new(sorted), other]).unwrap());
            let wanted = Wanted::TopN(TopN {
                keys: vec![OrderKey {
                    expr: col("a").bind(plan.dtype()).unwrap(),
                    descending: false,
                    nulls_first: true,
                }],
                limit: 2,
                offset: 1,
                complete,
                float_order: FloatOrder::TotalOrder,
            });
            let ask = Ask {
                workers,
                plan,
                wanted,
                rows: None,
                filter: None,
                emit: None,
            };
            let mut got = ask.output().unwrap();
            got.sort();
            assert_eq!(got.len(), if complete { 3 } else { 5 });
            assert_eq!(got[0], [Some(0)]);
            assert_eq!(got[1], [Some(1)]);
            assert!(got[2..].iter().all(|r| r == &[Some(2)]));
        }
    }
}

// The ordinary generator supplies the unfiltered columns, nested projection,
// deletes, file groups, address restriction and independent oracle.
#[test]
fn generated_topn() {
    let count = std::env::var("SCANDAL_CASE_COUNT").map_or(64, |s| s.parse().unwrap());
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    // Count only eligible cases, keeping worker assignment stable across shards.
    let first = std::env::var("SCANDAL_SEED").map_or(0usize, |s| s.parse().unwrap());
    let mut done = 0;
    // 2469 at one worker fills a tiny bank with early payload reads
    // before the next rank turn can run.
    for seed in std::iter::once(2469usize).chain((0..).filter(|i| *i != 2469)) {
        if done == first + count {
            break;
        }
        let mut state = seed as u64 + 1;
        let mut pick = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) % n
        };
        let mut case = case(seed, false, &mut pick);
        if !matches!(case.emit, Emit::Project(_)) || case.fails.is_some() {
            continue;
        }
        if done < first {
            done += 1;
            continue;
        }
        let desc = pick(2) == 0;
        let first = pick(2) == 0;
        let multi = pick(2) == 0;
        let complete = pick(2) == 0;
        let limit = [0, 1, 1 + pick(9), 1025, case.n][seed % 5];
        let offset = pick(5);
        let n = if limit == 0 {
            0
        } else {
            (limit + offset) as usize
        };
        let key = |name: &'static str, descending| OrderKey {
            expr: col(name).bind(case.plan.dtype()).unwrap(),
            descending,
            nulls_first: first,
        };
        let mut keys = vec![key("x", desc)];
        if multi {
            keys.push(key("y", !desc))
        }
        let query = Query {
            filter: Some(case.filter),
            rows: case.given,
            emit: case.emit,
            ordered: false,
            wanted: Wanted::TopN(TopN {
                keys,
                limit,
                offset,
                complete,
                float_order: FloatOrder::TotalOrder,
            }),
        };
        let workers = 1 + done % 8;
        let config = Config {
            workers,
            reads: 1 + pick(4) as usize,
            memory: 1024,
            batch_rows: 1 + pick(31) as usize,
            objects: (0..2)
                .map(|i| Object {
                    name: vec![i],
                    revision: vec![],
                })
                .collect(),
            ..Config::new(session.clone())
        };
        let scan = scan::Scan::open(case.plan, query, config).unwrap();
        let mut seats: Vec<_> = (0..workers).map(|_| scan.worker()).collect();
        let mut pending = vec![];
        let mut actual = vec![];
        for turn in 1.. {
            assert!(turn < 10000, "seed {seed}");
            let step = seats[pick(workers as u64) as usize].step(|| turn).unwrap();
            pending.extend(reads(&scan));
            let idle = matches!(step, Progress::Idle);
            match step {
                Progress::Done => break,
                Progress::Output(batch) => {
                    let rows = values(&batch.array, &mut ctx);
                    assert_eq!(rows.len(), batch.rows.len() as usize);
                    actual.extend(batch.positions().into_iter().zip(rows));
                }
                _ => {}
            }
            if idle || !pending.is_empty() && pick(2) == 0 {
                assert!(
                    !pending.is_empty(),
                    "idle at seed {seed}, workers {workers}, turn {turn}, {:?}",
                    scan.stats()
                );
                let read = pending.swap_remove(pick(pending.len() as u64) as usize);
                let len = read.span().len;
                read.complete(turn, Ok(vec![0; len as usize].into()));
            }
        }
        let rank = |row: &Vec<Option<i64>>| {
            (
                row[1].is_none() != first,
                row[1].map(|x| if desc { -x } else { x }),
                multi.then(|| {
                    if desc {
                        row[0].unwrap()
                    } else {
                        -row[0].unwrap()
                    }
                }),
            )
        };
        case.rows.sort_by_key(|(_, row)| rank(row));
        let mut take = n.min(case.rows.len());
        if !complete && take > 0 {
            while take < case.rows.len() && rank(&case.rows[take].1) == rank(&case.rows[take - 1].1)
            {
                take += 1;
            }
        }
        let mut got: Vec<_> = actual.iter().map(|(_, row)| rank(row)).collect();
        got.sort();
        let expected: Vec<_> = case.rows[..take].iter().map(|(_, row)| rank(row)).collect();
        assert_eq!(got, expected, "seed {seed}");
        actual.sort();
        assert!(actual.windows(2).all(|w| w[0].0 != w[1].0));
        assert!(
            actual.iter().all(|row| case.rows.contains(row)),
            "seed {seed}"
        );
        done += 1;
    }
}

#[test]
fn tuple_order_matches_host_sort_across_files() {
    let numbers = [
        None,
        Some(-0.),
        Some(0.),
        Some(-f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        Some(f64::NAN),
        Some(f64::from_bits(f64::NAN.to_bits() + 1)),
        Some(0.),
        Some(-1.),
        Some(1.),
        None,
    ];
    let strings = [
        Some("aa"),
        Some(""),
        Some("ab"),
        Some("a"),
        None,
        Some("ab\0"),
        Some("a long key past the inline prefix"),
        Some("α"),
    ];
    let text = |i: usize| strings[i / numbers.len()];
    let num = |i: usize| numbers[i % numbers.len()];
    let files: Vec<_> = strings
        .iter()
        .enumerate()
        .map(|(f, &s)| {
            let base = f * numbers.len();
            table(vec![
                ColumnPlan::resident(PrimitiveArray::from_option_iter(numbers).into_array()),
                ColumnPlan::resident(
                    VarBinViewArray::from_iter_nullable_str(std::iter::repeat_n(s, numbers.len()))
                        .into_array(),
                ),
                ints(
                    (base as i64)..(base + numbers.len()) as i64,
                    &[numbers.len() as u64],
                    f as u64 * 100,
                ),
            ])
        })
        .collect();
    let plan = Arc::new(Plan::concat(files[0].dtype().clone(), files).unwrap());
    for mode in [
        FloatOrder::TotalOrder,
        FloatOrder::Canonical,
        FloatOrder::ZerosEqual,
    ] {
        for (desc, first) in [(false, true), (true, false), (false, false), (true, true)] {
            let float = |x: f64, y: f64| {
                if mode == FloatOrder::Canonical && (x.is_nan() || y.is_nan()) {
                    x.is_nan().cmp(&y.is_nan())
                } else if mode != FloatOrder::TotalOrder && x == y {
                    Ordering::Equal
                } else {
                    x.total_cmp(&y)
                }
            };
            let cmp = |a: &usize, b: &usize| {
                let dir = |o: Ordering| if desc { o.reverse() } else { o };
                let null = |x: bool, y: bool| (x != first).cmp(&(y != first));
                null(num(*a).is_none(), num(*b).is_none())
                    .then_with(|| {
                        dir(float(
                            num(*a).unwrap_or_default(),
                            num(*b).unwrap_or_default(),
                        ))
                    })
                    .then_with(|| null(text(*b).is_none(), text(*a).is_none()))
                    .then_with(|| dir(text(*b).cmp(&text(*a))))
            };
            let mut oracle: Vec<_> = (0..numbers.len() * strings.len()).collect();
            oracle.sort_by(cmp);
            for limit in [1, 25, 50, 83] {
                let keys = [("a", desc, first), ("b", !desc, !first)].map(
                    |(name, descending, nulls_first)| OrderKey {
                        expr: col(name).bind(plan.dtype()).unwrap(),
                        descending,
                        nulls_first,
                    },
                );
                let wanted = Wanted::TopN(TopN {
                    keys: keys.into(),
                    limit,
                    offset: 0,
                    complete: false,
                    float_order: mode,
                });
                let emit = Path::project(plan.dtype(), vec![FieldOrdinal(2).into()]).unwrap();
                let ask = Ask {
                    workers: 1,
                    plan: plan.clone(),
                    wanted,
                    rows: None,
                    filter: None,
                    emit: Some(emit),
                };
                let mut actual: Vec<_> = ask
                    .positions()
                    .unwrap()
                    .into_iter()
                    .map(|i| i as usize)
                    .collect();
                let mut expected: Vec<_> = oracle
                    .iter()
                    .copied()
                    .filter(|i| !cmp(i, &oracle[limit as usize - 1]).is_gt())
                    .collect();
                actual.sort();
                expected.sort();
                assert_eq!(
                    actual, expected,
                    "{mode:?} desc={desc} first={first} limit={limit}"
                );
            }
        }
    }
}

// A catalog can place the winning file first. With one worker the
// published cutoff then rules out all other files before their data.
#[test]
fn catalog_order_and_pruning_use_the_seat_bound() {
    let groups: Vec<_> = (0..8)
        .map(|i| {
            table(vec![
                ColumnPlan::resident(PrimitiveArray::from_iter([7_i64]).into_array()),
                ints([7 - i], &[1], i as u64 * 100),
            ])
        })
        .collect();
    let dtype = groups[0].dtype().clone();
    let zones: Vec<_> = (0..8i64)
        .rev()
        .map(|x| Zone {
            min: Some(x.into()),
            upper: Some(InclusiveUpper(x.into())),
            null_count: Some(0),
            ..Default::default()
        })
        .collect();
    let catalog = ZoneTable::from_zones(
        DType::Primitive(PType::I64, NonNullable),
        (1..=8).collect(),
        &zones,
        &mut ExecutionCtx::new(crate::session::new_scan_session()),
    )
    .unwrap();
    let ties = ZoneTable::from_zones(
        DType::Primitive(PType::I64, NonNullable),
        (1..=8).collect(),
        &vec![zones[0].clone(); 8],
        &mut ExecutionCtx::new(crate::session::new_scan_session()),
    )
    .unwrap();
    let plan = Arc::new(Plan::concat(dtype.clone(), groups).unwrap())
        .with_catalog(move |i| {
            Some(Cell::ready(if i == 0 {
                ties.clone()
            } else {
                catalog.clone()
            }))
        })
        .unwrap();
    for grouped in [false, true] {
        let query = Query {
            rows: None,
            filter: None,
            ordered: false,
            wanted: Wanted::TopN(TopN {
                keys: ["a", "b"]
                    .map(|name| OrderKey {
                        expr: col(name).bind(&dtype).unwrap(),
                        descending: false,
                        nulls_first: false,
                    })
                    .into(),
                limit: 1,
                offset: 0,
                complete: true,
                float_order: FloatOrder::TotalOrder,
            }),
            emit: if grouped {
                Emit::grouped_aggregate(
                    ["b", "a"]
                        .map(|name| col(name).bind(&dtype).unwrap())
                        .into(),
                    vec![AggRequest::row_count()],
                )
                .unwrap()
            } else {
                Path::project(&dtype, vec![FieldOrdinal(0).into()]).unwrap()
            },
        };
        let scan = scan::Scan::open(
            plan.clone(),
            query,
            Config {
                workers: 1,
                reads: 1,
                objects: vec![Object {
                    name: vec![1],
                    revision: vec![],
                }]
                .into(),
                ..Config::new(crate::session::new_scan_session())
            },
        )
        .unwrap();
        let mut worker = scan.worker();
        let mut seen = vec![];
        let mut positions = vec![];
        let mut partials = vec![];
        for i in 0..1000 {
            match worker.step(|| i).unwrap() {
                Progress::Done => break,
                Progress::Output(b) if grouped => partials.extend(values(
                    &b.array,
                    &mut ExecutionCtx::new(crate::session::new_scan_session()),
                )),
                Progress::Output(b) => positions.extend(b.positions()),
                _ => {}
            }
            for read in reads(&scan) {
                seen.push(read.span().offset);
                let len = read.span().len;
                read.complete(i, Ok(vec![0; len as usize].into()));
            }
        }
        if grouped {
            assert_eq!(partials, [[Some(0), Some(7), Some(1)]]);
        } else {
            assert_eq!(positions, [7]);
        }
        assert_eq!(seen, [700]);
        assert_eq!(scan.stats().zones_top, 7);
    }
}

#[test]
fn one_scan_reuses_key_pages_and_only_requests_surviving_payload() {
    let plan = table(vec![
        ints([4, 3, 2, 1], &[1, 2, 3, 4], 0),
        ints([10, 20, 30, 40], &[1, 2, 3, 4], 100),
    ]);
    let emit = Path::project(
        plan.dtype(),
        vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
    )
    .unwrap();
    let wanted = Wanted::TopN(TopN {
        keys: vec![OrderKey {
            expr: col("a").bind(plan.dtype()).unwrap(),
            descending: false,
            nulls_first: true,
        }],
        limit: 1,
        offset: 0,
        complete: true,
        float_order: FloatOrder::TotalOrder,
    });
    let ask = Ask {
        workers: 1,
        plan,
        wanted,
        rows: None,
        filter: None,
        emit: Some(emit),
    };
    let (rows, reads) = ask.reads(None).unwrap();
    assert_eq!(rows, [vec![Some(1), Some(40)]]);
    assert_eq!(reads, [0, 2, 4, 6, 106]);
}

#[test]
fn concurrent_seats_merge_once_after_the_last_stretch() {
    let value = |i: i64| (i * 997) % 1024;
    let groups: Vec<_> = (0..32)
        .map(|i| {
            table(vec![ColumnPlan::resident(
                PrimitiveArray::from_iter((32 * i..32 * i + 32).map(value)).into_array(),
            )])
        })
        .collect();
    let dtype = groups[0].dtype().clone();
    let plan = Arc::new(Plan::concat(dtype.clone(), groups).unwrap());
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::TopN(TopN {
            keys: vec![OrderKey {
                expr: col("a").bind(&dtype).unwrap(),
                descending: false,
                nulls_first: false,
            }],
            limit: 10,
            offset: 0,
            complete: true,
            float_order: FloatOrder::TotalOrder,
        }),
        emit: Path::project(&dtype, vec![FieldOrdinal(0).into()]).unwrap(),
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
    let start = std::sync::Barrier::new(8);
    let mut positions = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    let mut worker = scan.worker();
                    let mut positions = vec![];
                    start.wait();
                    loop {
                        match worker.step(|| 0).unwrap() {
                            Progress::Done => return positions,
                            Progress::Output(batch) => positions.extend(batch.positions()),
                            Progress::Idle => std::thread::yield_now(),
                            _ => {}
                        }
                    }
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect::<Vec<_>>()
    });
    positions.sort_unstable();
    assert_eq!(
        positions,
        (0..1024)
            .filter(|&i| value(i as i64) < 10)
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_buffered_topn_does_not_reserve_the_shared_bank() {
    let identity = Box::new(0u8);
    let bank = scan::Memory::shared(std::ptr::from_ref(identity.as_ref()) as usize, 1);
    let open = || {
        let plan = table(vec![ints([3, 2, 1], &[3], 0), ints([5, 6, 7], &[3], 100)]);
        let query = Query {
            rows: None,
            filter: None,
            ordered: false,
            wanted: Wanted::TopN(TopN {
                keys: vec![OrderKey {
                    expr: col("a").bind(plan.dtype()).unwrap(),
                    descending: false,
                    nulls_first: false,
                }],
                limit: 1,
                offset: 0,
                complete: true,
                float_order: FloatOrder::TotalOrder,
            }),
            emit: Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap(),
        };
        scan::Scan::open(
            plan,
            query,
            Config {
                bank: Some(bank.clone()),
                workers: 1,
                reads: 1,
                objects: vec![Object {
                    name: vec![1],
                    revision: vec![],
                }]
                .into(),
                ..Config::new(crate::session::new_scan_session())
            },
        )
        .unwrap()
    };
    let produce = |scan: &scan::Scan| {
        let mut worker = scan.worker();
        for t in 0..100 {
            let step = worker.step(|| t).unwrap();
            for read in reads(scan) {
                let len = read.span().len;
                read.complete(t, Ok(vec![0; len as usize].into()));
            }
            if let Progress::Output(batch) = step {
                return (worker, batch);
            }
        }
        panic!("blocked on a paused peer");
    };
    let (a, b) = (open(), open());
    let first = produce(&a);
    let second = produce(&b);
    assert_eq!(first.1.positions(), [2]);
    assert_eq!(second.1.positions(), [2]);
}

#[test]
fn payload_bytes_follow_the_final_rows_even_on_improving_keys() {
    // One byte per page. Two key pages share a payload page. Hold the
    // last key in flight to give spare read capacity to the current best.
    for keys in [
        (0..32).collect::<Vec<i64>>(),
        (0..32).rev().collect(),
        (0..32).map(|i| (3 - i / 8) * 8 + i % 8).collect(),
    ] {
        let best = keys.iter().position(|&x| x == 0).unwrap() as u64;
        for late in [None, Some(62)] {
            let plan = table(vec![
                ints(keys.iter().copied(), &(1..=32).collect::<Vec<_>>(), 0),
                ints(0..32, &(2..=32).step_by(2).collect::<Vec<_>>(), 100),
            ]);
            let emit = Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap();
            let wanted = Wanted::TopN(TopN {
                keys: vec![OrderKey {
                    expr: col("a").bind(plan.dtype()).unwrap(),
                    descending: false,
                    nulls_first: false,
                }],
                limit: 1,
                offset: 0,
                complete: true,
                float_order: FloatOrder::TotalOrder,
            });
            let ask = Ask {
                workers: 2,
                plan,
                wanted,
                rows: None,
                filter: None,
                emit: Some(emit),
            };
            let (rows, reads) = ask.reads(late).unwrap();
            assert_eq!(rows, [vec![Some(best as i64)]]);
            assert_eq!(&reads[32..], &[100 + 4 * (best / 2)]);
        }
    }
}

#[test]
fn idle_link_overlaps_the_last_key_and_eviction_cancels_an_unpulled_page() {
    for pull in [false, true] {
        let plan = table(vec![
            ints([4, 3, 2, 1], &[1, 2, 3, 4], 0),
            ints(0..4, &[1, 2, 3, 4], 100),
        ]);
        let query = Query {
            rows: None,
            ordered: false,
            filter: None,
            wanted: top(plan.dtype(), "a", false, 1),
            emit: Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap(),
        };
        let scan = scan::Scan::open(
            plan,
            query,
            Config {
                workers: 2,
                reads: 2,
                objects: vec![Object {
                    name: vec![1],
                    revision: vec![],
                }]
                .into(),
                ..Config::new(crate::session::new_scan_session())
            },
        )
        .unwrap();
        let mut worker = scan.worker();
        let mut last = None;
        let mut overlap = false;
        let mut output = vec![];
        let mut payload = vec![];
        for _ in 0..1000 {
            match worker.step(|| 0).unwrap() {
                Progress::Idle => {
                    if let Some(job) = last.take() {
                        assert_eq!(scan.more_reads(), 1);
                        overlap = true;
                        if pull {
                            let read = scan.next_read(0).unwrap();
                            payload.push(read.span().offset);
                            read.complete(0, Ok(vec![0].into()));
                        }
                        scan::Read::complete(job, 0, Ok(vec![0].into()));
                        continue;
                    }
                }
                Progress::Output(batch) => output.extend(batch.positions()),
                Progress::Done => break,
                _ => {}
            }
            if overlap && !pull && scan.stats().needs_withdrawn == 0 {
                continue;
            }
            for read in reads(&scan) {
                match read.span().offset {
                    6 => {
                        last = Some(read);
                        continue;
                    }
                    p @ 100.. => payload.push(p),
                    _ => {}
                }
                read.complete(0, Ok(vec![0].into()));
            }
        }
        assert!(overlap);
        assert_eq!(output, [3]);
        assert_eq!(payload, if pull { vec![104, 106] } else { vec![106] });
    }
}

#[test]
fn a_leading_cut_can_leave_the_trailing_key_unread() {
    let ends = [1, 2, 3, 4, 5, 6];
    let plan = table(vec![
        ints([1, 2, 3, 4, 5, 1], &ends, 0),
        ints([8, 7, 6, 5, 4, 3], &ends, 100),
    ]);
    let wanted = || {
        Wanted::TopN(TopN {
            keys: ["a", "b"]
                .map(|name| OrderKey {
                    expr: col(name).bind(plan.dtype()).unwrap(),
                    descending: false,
                    nulls_first: false,
                })
                .into(),
            limit: 1,
            offset: 0,
            complete: true,
            float_order: FloatOrder::TotalOrder,
        })
    };
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap();
    // When transfer dominates, pay for a trailing key only on a tie.
    // When an extra trip costs more than the byte, take both together.
    for (link, trailing) in [
        (
            scan::LinkEstimate {
                latency_ns: 0,
                bytes_per_s: 1_000_000_000,
            },
            &[100, 110][..],
        ),
        (
            scan::LinkEstimate::LOCAL_DISK,
            &[100, 102, 104, 106, 108, 110][..],
        ),
    ] {
        let ask = Ask {
            workers: 1,
            plan: plan.clone(),
            wanted: wanted(),
            rows: None,
            filter: None,
            emit: Some(emit.clone()),
        };
        let (out, mut reads) = ask.run_on(None, link).unwrap();
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let rows: Vec<_> = out
            .iter()
            .flat_map(|b| values(&b.array, &mut ctx))
            .collect();
        assert_eq!(rows, [vec![Some(3)]]);
        reads.sort_unstable();
        assert_eq!(&reads[6..], trailing);
    }
}

#[test]
fn successful_key_reads_expand_the_window_before_any_output() {
    let plan = table(vec![ints(0..32, &(1..=32).collect::<Vec<_>>(), 0)]);
    let query = Query {
        rows: None,
        ordered: false,
        filter: None,
        wanted: top(plan.dtype(), "a", false, 32),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let scan = scan::Scan::open(
        plan,
        query,
        Config {
            workers: 1,
            reads: 32,
            link: scan::LinkEstimate::OBJECT_STORE,
            objects: vec![Object {
                name: vec![1],
                revision: vec![],
            }]
            .into(),
            ..Config::new(crate::session::new_scan_session())
        },
    )
    .unwrap();
    let mut worker = scan.worker();
    let now = std::cell::Cell::new(0);
    let mut peak = 0;
    let mut n = 0;
    loop {
        match worker
            .step(|| {
                now.set(now.get() + 1);
                now.get()
            })
            .unwrap()
        {
            Progress::Idle => {
                let wave: Vec<_> = std::iter::from_fn(|| scan.next_read(now.get())).collect();
                assert!(!wave.is_empty());
                // One-byte pages at stride two may arrive in one joined read.
                peak = peak.max(
                    wave.iter()
                        .map(|job| job.span().len.div_ceil(2))
                        .sum::<u32>(),
                );
                now.set(now.get() + 30_000_000);
                for job in wave {
                    let len = job.span().len;
                    job.complete(now.get(), Ok(vec![0; len as usize].into()));
                }
            }
            Progress::Output(batch) => n += batch.rows.len(),
            Progress::Done => break,
            _ => {}
        }
    }
    assert_eq!(n, 32);
    assert!(peak > 2, "one head plus its initial bet, peak {peak}");
}

#[test]
fn the_full_bound_is_only_evaluated_by_ranking() {
    let ends = (1..=32).collect::<Vec<_>>();
    let plan = table(vec![ints([1; 32], &ends, 0), ints(0..32, &ends, 100)]);
    let wanted = Wanted::TopN(TopN {
        keys: ["a", "b"]
            .map(|name| OrderKey {
                expr: col(name).bind(plan.dtype()).unwrap(),
                descending: false,
                nulls_first: false,
            })
            .into(),
        limit: 1,
        offset: 0,
        complete: true,
        float_order: FloatOrder::TotalOrder,
    });
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap();
    FULL.set(0);
    let out = Ask {
        workers: 1,
        plan,
        wanted,
        rows: None,
        filter: None,
        emit: Some(emit),
    }
    .output()
    .unwrap();
    assert_eq!(out, [vec![Some(0)]]);
    assert_eq!(FULL.get(), 0);
}

#[test]
fn dense_winners_release_the_discarded_suffix() {
    let plan = table(vec![
        ints(0..8192, &[8192], 0),
        ints(0..8192, &[8192], 20000),
    ]);
    let wanted = top(plan.dtype(), "a", false, 5000);
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap();
    let batches = Ask {
        workers: 1,
        plan,
        wanted,
        rows: None,
        filter: None,
        emit: Some(emit),
    }
    .batches()
    .unwrap();
    assert_eq!(batches.iter().map(|b| b.rows.len()).sum::<u64>(), 5000);
    for batch in batches {
        for node in batch.array.depth_first_traversal() {
            for buffer in node.buffers() {
                assert!(
                    buffer.backing_capacity() < 8192 * 8,
                    "held {}",
                    buffer.backing_capacity()
                );
            }
        }
    }
}

#[test]
fn a_ranked_file_rejected_by_its_filter_never_opens_the_payload_layout() {
    let source = table(vec![ints([1, 2], &[2], 0), ints([3, 4], &[2], 100)]);
    let dtype = source.dtype().clone();
    let fields = Children::new(move |i| {
        assert_eq!(i, 0, "no row qualifies to use b");
        source.field(i)
    });
    let plan = Arc::new(Plan::group(2, dtype, fields).unwrap());
    let ask = Ask {
        workers: 2,
        wanted: top(plan.dtype(), "a", false, 1),
        emit: Some(Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap()),
        filter: Some(vortex_expr::lt(col("a"), vortex_expr::lit(0i64))),
        rows: None,
        plan,
    };
    let (rows, reads) = ask.reads(None).unwrap();
    assert!(rows.is_empty());
    assert_eq!(reads, [0]);
}

#[test]
fn only_winning_groups_describe_lazy_payload() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let root = table(vec![ints([1], &[1], 0), ints([2], &[1], 100)]);
    let plan = Plan::groups(
        root.dtype().clone(),
        [2, 4].into(),
        move |g, rows, schema| {
            let counter = counter.clone();
            let fields = Children::new(move |field| {
                if field == 0 {
                    Ok(ints(
                        [4, 3].map(|x| x - 2 * g as i64),
                        &[1, 2],
                        4 * g as u64,
                    ))
                } else {
                    counter.fetch_add(1, Relaxed);
                    Ok(ints([10, 20], &[1, 2], 100 + 4 * g as u64))
                }
            });
            Plan::group(rows, schema, fields)
        },
    )
    .unwrap();
    let ask = Ask {
        workers: 1,
        wanted: top(plan.dtype(), "a", false, 1),
        emit: Some(Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap()),
        plan: Arc::new(plan),
        filter: None,
        rows: None,
    };
    let (rows, reads) = ask.reads(None).unwrap();
    assert_eq!(rows, [vec![Some(20)]]);
    assert_eq!(calls.load(Relaxed), 1);
    assert_eq!(reads, [0, 2, 4, 6, 106]);
}

#[test]
fn grouped_cutoff_does_not_publish_empty_morsels() {
    // Split one decided selection across workers. Once the first morsel
    // establishes a bound, later takes can lose every group at reduction.
    let plan = table(vec![ColumnPlan::resident(
        PrimitiveArray::from_iter(0..17i64).into_array(),
    )]);
    let key = col("a").bind(plan.dtype()).unwrap();
    for descending in [false, true] {
        let batches = Ask {
            workers: 8,
            plan: plan.clone(),
            rows: Some(RowSet::from_range(3..12)),
            filter: None,
            wanted: Wanted::TopN(TopN {
                keys: vec![OrderKey {
                    expr: key.clone(),
                    descending,
                    nulls_first: false,
                }],
                limit: 1,
                offset: 0,
                complete: true,
                float_order: FloatOrder::TotalOrder,
            }),
            emit: Some(
                Emit::grouped_aggregate(vec![key.clone()], vec![AggRequest::row_count()]).unwrap(),
            ),
        }
        .batches()
        .unwrap();
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let winner = if descending { 11 } else { 3 };
        let mut count = 0;
        for batch in batches {
            assert!(!batch.array.is_empty());
            for row in values(&batch.array, &mut ctx) {
                if row[0] == Some(winner) {
                    count += row[1].unwrap();
                }
            }
        }
        assert_eq!(count, 1);
    }
}

#[test]
fn grouped_prefix_counts_distinct_survivors_and_keeps_late_ties() {
    for workers in [1, 4] {
        let files = (0..96)
            .map(|i| {
                let a = match i {
                    0 => -1,
                    1..=5 => 0,
                    6 | 94 | 95 => 1,
                    _ => i,
                };
                table(vec![
                    ColumnPlan::resident(PrimitiveArray::from_iter([a; 3]).into_array()),
                    ints([i % 2; 3], &[3], i as u64 * 16),
                ])
            })
            .collect::<Vec<_>>();
        let plan = Arc::new(Plan::concat(files[0].dtype().clone(), files).unwrap());
        let a = col("a").bind(plan.dtype()).unwrap();
        let b = col("b").bind(plan.dtype()).unwrap();
        let ask = Ask {
            workers,
            plan,
            rows: None,
            filter: Some(vortex_expr::gt(col("a"), vortex_expr::lit(-1i64))),
            emit: Some(
                Emit::grouped_aggregate(vec![a.clone(), b], vec![AggRequest::row_count()]).unwrap(),
            ),
            wanted: Wanted::TopN(TopN {
                keys: vec![OrderKey {
                    expr: a,
                    descending: false,
                    nulls_first: false,
                }],
                float_order: FloatOrder::TotalOrder,
                limit: 1,
                offset: 1,
                complete: false,
            }),
        };
        let (rows, reads) = ask.reads(None).unwrap();
        let mut counts = [[0; 2]; 2];
        for row in rows {
            let a = row[0].unwrap() as usize;
            if a < 2 {
                counts[a][row[1].unwrap() as usize] += row[2].unwrap();
            }
        }
        assert_eq!(counts, [[6, 9], [6, 3]]);
        assert!(reads.len() < 95, "{reads:?}");
    }
}

#[test]
fn grouped_mixed_order_matches_final_merge_with_nulls() {
    let files = (0..32)
        .map(|i| {
            let a = (i % 3 != 0).then_some(i % 3);
            let b = (i % 4 != 0).then_some(i % 4);
            table(
                [a, b]
                    .map(|x: Option<i64>| {
                        ColumnPlan::resident(PrimitiveArray::from_option_iter([x; 2]).into_array())
                    })
                    .to_vec(),
            )
        })
        .collect::<Vec<_>>();
    let plan = Arc::new(Plan::concat(files[0].dtype().clone(), files).unwrap());
    for first in [true, false] {
        let key = |name, descending, nulls_first| OrderKey {
            expr: col(name).bind(plan.dtype()).unwrap(),
            descending,
            nulls_first,
        };
        let keys = vec![key("b", true, first), key("a", false, !first)];
        let run = |wanted| {
            let rows = Ask {
                workers: 2,
                plan: plan.clone(),
                rows: None,
                filter: None,
                wanted,
                emit: Some(
                    Emit::grouped_aggregate(
                        vec![keys[1].expr.clone(), keys[0].expr.clone()],
                        vec![AggRequest::row_count()],
                    )
                    .unwrap(),
                ),
            }
            .output()
            .unwrap();
            let mut merged = std::collections::BTreeMap::new();
            for row in rows {
                let rank = (
                    (row[1].is_some() == first, std::cmp::Reverse(row[1])),
                    (row[0].is_some() != first, row[0]),
                );
                *merged.entry(rank).or_insert(0) += row[2].unwrap();
            }
            merged.into_iter().skip(2).take(4).collect::<Vec<_>>()
        };
        let actual = run(Wanted::TopN(TopN {
            keys: keys.clone(),
            float_order: FloatOrder::Canonical,
            limit: 4,
            offset: 2,
            complete: true,
        }));
        assert_eq!(actual, run(Wanted::All));
    }
}

#[test]
fn nested_resident_bounds_rank_reads_and_keep_cross_file_ties() {
    let keys = [9i64, 2, 1, 2];
    let mut files = vec![];
    for (file, pair) in keys.as_chunks::<2>().0.iter().enumerate() {
        let groups: Vec<_> = pair
            .iter()
            .enumerate()
            .map(|(i, &key)| table(vec![ints([key], &[1], (file * 2 + i) as u64 * 100)]))
            .collect();
        let zones: Vec<_> = pair
            .iter()
            .map(|&key| Zone {
                min: Some(key.into()),
                upper: Some(InclusiveUpper(key.into())),
                null_count: Some(0),
                ..Default::default()
            })
            .collect();
        let bounds = ZoneTable::from_zones(
            DType::Primitive(PType::I64, NonNullable),
            [1, 2].into(),
            &zones,
            &mut ExecutionCtx::new(crate::session::new_scan_session()),
        )
        .unwrap();
        let cell = Cell::derived([std::sync::OnceLock::new()].into(), 0, move || {
            Ok(bounds.clone())
        });
        let file = Plan::concat(groups[0].dtype().clone(), groups).unwrap();
        files.push(
            Arc::new(file)
                .with_catalog(move |_| Some(cell.clone()))
                .unwrap(),
        );
    }
    // Only the two files have zones. The root knows their row ranges.
    let dtype = files[0].dtype().clone();
    let plan = Arc::new(Plan::concat(dtype.clone(), files).unwrap());
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::TopN(TopN {
            keys: vec![OrderKey {
                expr: col("a").bind(&dtype).unwrap(),
                descending: false,
                nulls_first: false,
            }],
            limit: 2,
            offset: 0,
            complete: false,
            float_order: FloatOrder::TotalOrder,
        }),
        emit: Path::project(&dtype, vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let scan = scan::Scan::open(
        plan,
        query,
        Config {
            workers: 1,
            reads: 1,
            objects: vec![Object {
                name: vec![1],
                revision: vec![],
            }]
            .into(),
            ..Config::new(crate::session::new_scan_session())
        },
    )
    .unwrap();
    let mut worker = scan.worker();
    let mut seen = vec![];
    let mut positions = vec![];
    for i in 0..1000 {
        match worker.step(|| i).unwrap() {
            Progress::Done => break,
            Progress::Output(batch) => positions.extend(batch.positions()),
            _ => {}
        }
        for read in reads(&scan) {
            seen.push(read.span().offset);
            let len = read.span().len;
            read.complete(i, Ok(vec![0; len as usize].into()));
        }
    }
    assert_eq!(seen.first(), Some(&200));
    positions.sort_unstable();
    let mut sorted = keys;
    sorted.sort_unstable();
    let expected: Vec<_> = (0..keys.len())
        .filter(|&i| keys[i] <= sorted[1])
        .map(|i| i as u64)
        .collect();
    assert_eq!(positions, expected);
}
