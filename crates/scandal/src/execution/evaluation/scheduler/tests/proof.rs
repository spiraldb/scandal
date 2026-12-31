use super::*;
use crate::plan::Cell;
use crate::scan::LinkEstimate;
use vortex_array::scalar::Scalar;
use vortex_functions::expr::in_list;

fn zoned(
    column: ColumnPlan,
    offset: u64,
    len: u32,
    values: impl Iterator<Item = i64>,
) -> Arc<ColumnPlan> {
    let zones: Vec<_> = values
        .map(|v| Zone {
            min: Some(v.into()),
            upper: Some(InclusiveUpper(v.into())),
            ..Default::default()
        })
        .collect();
    let map = ZoneTable::from_zones(
        column.dtype().clone(),
        (1..=column.rows()).collect::<Vec<_>>().into(),
        &zones,
        &mut ExecutionCtx::new(crate::session::new_scan_session()),
    )
    .unwrap();
    let cell = Cell::read(
        Span {
            object: 0,
            offset,
            len,
        },
        move |_| Ok(Step::Ready(map.clone(), 0)),
    );
    Arc::new(column.with_zones(cell))
}

fn pages(base: u64) -> Arc<ColumnPlan> {
    let col = Arc::try_unwrap(ints(0..12, &(1..=12).collect::<Vec<_>>(), base))
        .ok()
        .unwrap();
    zoned(col, base + 100, 1, 0..12)
}

fn small_keys() -> vortex_expr::Expression {
    vortex_expr::lt(vortex_expr::col("a"), vortex_expr::lit(1i64))
}

fn remote(plan: Arc<Plan>, filter: vortex_expr::Expression, slots: usize) -> scan::Scan {
    remote_with_workers(plan, filter, slots, slots)
}

fn remote_with_workers(
    plan: Arc<Plan>,
    filter: vortex_expr::Expression,
    slots: usize,
    workers: usize,
) -> scan::Scan {
    let query = Query {
        rows: None,
        filter: Some(filter.bind(plan.dtype()).unwrap()),
        ordered: false,
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        workers,
        reads: slots,
        memory: 1 << 30,
        link: LinkEstimate::OBJECT_STORE,
        ..Config::new(crate::session::new_scan_session())
    };
    scan::Scan::open(plan, query, config).unwrap()
}

fn first_wave(scan: scan::Scan) -> Vec<u64> {
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    reads(&scan).iter().map(|r| r.span().offset).collect()
}

#[test]
fn one_worker_can_overlap_a_proof_and_a_page() {
    let scan = remote_with_workers(table(vec![pages(0)]), small_keys(), 2, 1);
    let first = first_wave(scan);
    assert_eq!(first, [100, 0]);
}

#[test]
fn last_slot_goes_to_the_proof_before_a_speculative_page() {
    let f0 = table(vec![ints([0], &[1], 0)]);
    let f1 = table(vec![pages(10)]);
    let plan = Arc::new(Plan::concat(f0.dtype().clone(), vec![f0, f1]).unwrap());
    assert_eq!(first_wave(remote(plan, small_keys(), 2)), [0, 110]);
}

#[test]
fn another_file_learns_from_the_single_cold_probe() {
    let f0 = table(vec![pages(0)]);
    let f1 = table(vec![pages(1000)]);
    let plan = Arc::new(Plan::concat(f0.dtype().clone(), vec![f0, f1]).unwrap());
    let scan = remote(plan, small_keys(), 4);
    let mut worker = scan.worker();
    let mut offsets = vec![];
    let mut out = vec![];
    let mut now = 1;
    loop {
        match advance(&mut worker).unwrap() {
            Progress::Output(b) => out.extend(b.positions()),
            Progress::Done => break,
            Progress::Idle => {
                let batch = reads(&scan);
                if offsets.is_empty() {
                    assert!(batch.iter().all(|r| r.span().offset != 1100));
                }
                assert!(!batch.is_empty());
                for r in batch {
                    offsets.extend(r.span().offset..r.span().offset + u64::from(r.span().len));
                    now += LinkEstimate::OBJECT_STORE.latency_ns;
                    let len = r.span().len as usize;
                    r.complete(now, Ok(vec![0; len].into()));
                }
            }
            _ => unreachable!(),
        }
    }
    out.sort_unstable();
    offsets.sort_unstable();
    assert_eq!(out, [0, 12]);
    // With the first probe in flight the second file begins exact
    // work. Once the probe hits its remaining pages can use a map.
    assert!(offsets.starts_with(&[0, 100, 1000]));
    assert_eq!(offsets.last(), Some(&1100));
}

#[test]
fn price_the_map_before_assuming_a_ride_for_shared_entries() {
    let dtype = DType::Primitive(PType::U32, NonNullable);
    let parts = (0..12u32)
        .map(|i| {
            Arc::new(ColumnPlan::array(
                1,
                dtype.clone(),
                Span {
                    object: 0,
                    offset: u64::from(i) * 10,
                    len: 1,
                },
                move |_| Ok(PrimitiveArray::from_iter([i]).into_array()),
            ))
        })
        .collect();
    let codes = Arc::new(ColumnPlan::concat(dtype, parts).unwrap());
    let values = Arc::new(ColumnPlan::array(
        12,
        DType::Primitive(PType::I64, NonNullable),
        Span {
            object: 0,
            offset: 1000,
            len: 100_000,
        },
        |_| Ok(PrimitiveArray::from_iter(0..12i64).into_array()),
    ));
    // The map can spare both entries and codes. The entries alone
    // can still leave a second wait. A seat for codes is not promised.
    for (bytes, winner) in [
        (500, Some(500_000)),
        (100_500, Some(1000)),
        (u32::MAX, None),
    ] {
        let dict = ColumnPlan::dict(codes.clone(), values.clone()).unwrap();
        let plan = table(vec![zoned(dict, 500_000, bytes, 0..12)]);
        let first = first_wave(remote(plan, small_keys(), 16));
        assert!(first.contains(&0) && first.contains(&1000), "{first:?}");
        if let Some(winner) = winner {
            // Another strip can request a map while entries are on the way.
            assert_eq!(first[0], winner, "{first:?}");
        } else {
            assert!(!first.contains(&500_000), "{first:?}");
        }
    }
}

#[test]
fn saving_a_large_read_beats_a_higher_ratio_on_a_tiny_read() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let parts = (0..12u64)
        .map(|i| {
            Arc::new(ColumnPlan::array(
                1,
                dtype.clone(),
                Span {
                    object: 0,
                    offset: 1_000_000 + i * 50_000_000,
                    len: 40_000_000,
                },
                |_| panic!("map rules out this page"),
            ))
        })
        .collect();
    let b = ColumnPlan::concat(dtype, parts).unwrap();
    let plan = table(vec![pages(0), zoned(b, 200, 1, (0..12).map(|_| 100))]);
    let filter = vortex_expr::and(
        small_keys(),
        vortex_expr::lt(vortex_expr::col("b"), vortex_expr::lit(1i64)),
    );
    // The larger saving goes first. Both small inputs can now ride
    // that flight, but no 40 MB page can.
    assert_eq!(first_wave(remote(plan, filter, 4)), [200, 0, 100]);
}

#[test]
fn a_descending_visit_can_save_the_physically_earlier_pages() {
    let ends: Vec<_> = (1..=12).collect();
    let keys = Arc::try_unwrap(ints(0..12, &ends, 200)).ok().unwrap();
    let session = crate::session::new_scan_session();
    let zones: Vec<_> = (0..12i64)
        .map(|v| Zone {
            min: Some(v.into()),
            upper: Some(InclusiveUpper(v.into())),
            ..Default::default()
        })
        .collect();
    let map = ZoneTable::from_zones(
        keys.dtype().clone(),
        ends.into(),
        &zones,
        &mut ExecutionCtx::new(session.clone()),
    )
    .unwrap();
    let keys = keys.with_zones(Cell::ready(map));
    let plan = table(vec![pages(0), Arc::new(keys)]);
    let query = Query {
        rows: None,
        filter: Some(small_keys().bind(plan.dtype()).unwrap()),
        ordered: false,
        wanted: top(plan.dtype(), "b", true, 1),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap(),
    };
    let config = Config {
        workers: 4,
        reads: 4,
        link: LinkEstimate::OBJECT_STORE,
        ..Config::new(session)
    };
    let first = first_wave(scan::Scan::open(plan, query, config).unwrap());
    assert!(first.contains(&22) && first.contains(&100), "{first:?}");
}

#[test]
fn a_required_map_includes_its_adjacent_speculative_prefix() {
    let col = Arc::try_unwrap(ints(0..12, &(1..=12).collect::<Vec<_>>(), 0))
        .ok()
        .unwrap();
    let scan = remote(table(vec![zoned(col, 1, 1, 0..12)]), small_keys(), 2);
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    let wave = reads(&scan);
    assert_eq!(wave.len(), 1);
    assert_eq!(
        wave[0].span(),
        Span {
            object: 0,
            offset: 0,
            len: 2
        }
    );
}

#[test]
fn a_thousand_keys_charge_the_next_map_for_judging() {
    let session = crate::session::new_scan_session();
    let plan = table(vec![pages(0)]);
    let keys = Scalar::list(
        Arc::new(DType::Primitive(PType::I64, NonNullable)),
        (1000..2000i64).map(Scalar::from).collect(),
        NonNullable,
    );
    let filter = in_list(vortex_expr::col("a"), vortex_expr::lit(keys));
    let query = Query {
        rows: None,
        ordered: false,
        wanted: Wanted::All,
        filter: Some(filter.bind(plan.dtype()).unwrap()),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let scan = Program::new(plan, query, session.clone())
        .unwrap()
        .drive(
            Config {
                link: LinkEstimate::OBJECT_STORE,
                workers: 2,
                reads: 2,
                ..Config::new(session)
            },
            false,
        )
        .unwrap();
    let clock = AtomicU64::new(1);
    let now = || clock.fetch_add(50_000, Relaxed);
    let mut worker = scan.driver().unwrap();
    while !matches!(scan.step(&mut worker, &now).unwrap(), Progress::Idle) {}
    let root = scan.root.load_full().unwrap();
    let d = root.as_ref().as_ref().unwrap();
    let held = d.active[0].load_full().unwrap();
    let mut outstanding = d.io.outstanding();
    assert_eq!(outstanding, 2);
    while let Some(read) = scan.next_read(now(), None) {
        assert_eq!(
            d.io.outstanding(),
            outstanding,
            "pulling does not drain the link"
        );
        read.land(now(), Ok(vec![0].into()));
        outstanding -= 1;
        assert_eq!(d.io.outstanding(), outstanding);
    }
    loop {
        match scan.step(&mut worker, &now).unwrap() {
            Progress::Continue => (),
            Progress::Done => break,
            _ => panic!("the map excludes every row"),
        }
    }
    assert!(held.released_map_inputs());
    assert!(
        d.program
            .rates
            .iter()
            .any(|(key, s)| matches!(key, ProofRate(_)) && s.get(0).recipe() >= 50_000.)
    );
}

// The host will check a again. Its page is needed either way. Only
// rejecting a whole stretch avoids fetching the much larger b.
fn advisory_scan(change: u64) -> (u64, u64) {
    let session = crate::session::new_scan_session();
    let ends = (1..=256).collect::<Vec<_>>();
    let a = ints((0..256).map(|i| i64::from(i >= change)), &ends, 0);
    let dtype = a.dtype().clone();
    let pages = (1..=256)
        .map(|i| {
            Arc::new(ColumnPlan::array(
                1,
                dtype.clone(),
                Span {
                    object: 0,
                    offset: i * 16384,
                    len: 8192,
                },
                |_| Ok(PrimitiveArray::from_iter([0i64]).into_array()),
            ))
        })
        .collect();
    let plan = table(vec![a, Arc::new(ColumnPlan::concat(dtype, pages).unwrap())]);
    let advice = Advice::new(small_keys().bind(plan.dtype()).unwrap()).unwrap();
    let query = Query {
        rows: None,
        ordered: false,
        wanted: Wanted::Candidates(vec![advice]),
        filter: None,
        emit: Path::project(
            plan.dtype(),
            vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
        )
        .unwrap(),
    };
    let scan = Program::new(plan, query, session.clone())
        .unwrap()
        .drive(
            Config {
                link: LinkEstimate {
                    latency_ns: 0,
                    bytes_per_s: 1_000_000_000,
                },
                workers: 1,
                reads: 1,
                ..Config::new(session)
            },
            false,
        )
        .unwrap();
    let clock = AtomicU64::new(1);
    let now = || clock.fetch_add(1, Relaxed);
    let mut worker = scan.driver().unwrap();
    let mut output = vec![];
    let mut book = None;
    loop {
        match scan.step(&mut worker, &now).unwrap() {
            Progress::Idle => {
                let root = scan.root.load_full().unwrap();
                book.get_or_insert(root);
                let read = scan.next_read(now(), None).expect("missing payload");
                let n = read.span().len;
                clock.fetch_add(u64::from(n), Relaxed);
                read.land(now(), Ok(vec![0; n as usize].into()));
            }
            Progress::Output(batch) => output.extend(batch.positions()),
            Progress::Done => break,
            _ => {}
        }
    }
    output.sort_unstable();
    assert!(output.starts_with(&(0..change).collect::<Vec<_>>()));
    let root = book.unwrap();
    let rate =
        root.as_ref().as_ref().unwrap().program.rates[&Work(Goal::Test(ConditionId(0)))].get(0);
    assert_eq!(rate.opportunities, 256);
    (rate.trials, output.len() as u64)
}

#[test]
fn a_useless_test_only_spends_probe_credit() {
    let (trials, rows) = advisory_scan(256);
    assert_eq!(rows, 256);
    // After k misses the next trial needs at least (k+1)^2 - 1 skips.
    assert!((2..=9).contains(&trials), "{trials}");
}

#[test]
fn a_probe_discovers_a_change_halfway_through_the_file() {
    let (trials, rows) = advisory_scan(128);
    assert!(rows < 224 && trials > 32, "{trials} trials, {rows} rows");
}

#[test]
fn only_sustained_host_work_pays_for_a_partial_cut() {
    // All pages survive and are projected. A long pause after the
    // first output alone should not keep buying the test.
    let handed = |gap: Option<u64>| {
        let ends = (1..=128).map(|i| i * 16).collect::<Vec<_>>();
        let a = ints((0..2048).map(|i| i64::from(i % 16 == 15)), &ends, 0);
        let plan = table(vec![a]);
        let query = Query {
            rows: None,
            ordered: false,
            wanted: Wanted::Candidates(vec![
                Advice::new(small_keys().bind(plan.dtype()).unwrap()).unwrap(),
            ]),
            filter: None,
            emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        };
        let scan = scan::Scan::open(
            plan,
            query,
            Config {
                workers: 1,
                reads: 1,
                ..Config::new(crate::session::new_scan_session())
            },
        )
        .unwrap();
        let mut worker = scan.worker();
        let clock = AtomicU64::new(1);
        let now = || clock.fetch_add(1, Relaxed);
        let mut rows = 0;
        loop {
            match worker.step(now).unwrap() {
                Progress::Idle => {
                    let r = scan.next_read(now()).unwrap();
                    let n = r.span().len;
                    r.complete(now(), Ok(vec![0; n as usize].into()));
                }
                Progress::Output(batch) => {
                    worker.handoff(gap.map(|_| now()));
                    clock.fetch_add(
                        if rows == 0 {
                            1_000_000
                        } else {
                            gap.unwrap_or_default()
                        },
                        Relaxed,
                    );
                    rows += batch.rows.len();
                }
                Progress::Done => return rows,
                _ => {}
            }
        }
    };
    assert_eq!(handed(None), 128 * 15);
    assert_eq!(handed(Some(1000)), 128 * 15);
    assert!(handed(Some(0)) > 128 * 15);
}

#[test]
fn a_passive_map_retires_when_the_first_test_rejects() {
    // If a survives, b's map can save its whole page. Even a miss
    // adds only a byte to the first flight, not a second round trip.
    let a = ints([2], &[1], 0);
    let b = ColumnPlan::array(
        1,
        DType::Primitive(PType::I64, NonNullable),
        Span {
            object: 0,
            offset: 1_000,
            len: 500_000,
        },
        |_| panic!("the map excludes b"),
    );
    let plan = table(vec![a, zoned(b, 100, 1, [2].into_iter())]);
    let filter = vortex_expr::and(
        small_keys(),
        vortex_expr::lt(vortex_expr::col("b"), vortex_expr::lit(1i64)),
    );
    let query = Query {
        rows: None,
        ordered: false,
        wanted: Wanted::All,
        filter: Some(filter.bind(plan.dtype()).unwrap()),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let session = crate::session::new_scan_session();
    let config = Config {
        reads: 2,
        workers: 2,
        link: LinkEstimate::OBJECT_STORE,
        ..Config::new(session.clone())
    };
    let scan = Program::new(plan, query, session)
        .unwrap()
        .drive(config, false)
        .unwrap();
    let mut worker = scan.driver().unwrap();
    while !matches!(scan.step(&mut worker, &|| 1).unwrap(), Progress::Idle) {}
    let root = scan.root.load_full().unwrap();
    let d = root.as_ref().as_ref().unwrap();
    let file = d.active[0].load_full().unwrap();
    let mut wave = [
        scan.next_read(2, None).unwrap(),
        scan.next_read(2, None).unwrap(),
    ];
    wave.sort_by_key(|read| read.span().offset);
    let [test, map] = wave;
    assert_eq!((test.span().offset, map.span().offset), (0, 100));
    assert!(!map.waiting(|w| w.waiting().is_some()));
    map.land(3, Ok(vec![0].into()));
    assert!(!file.released_map_inputs());
    test.land(4, Ok(vec![0].into()));
    while matches!(scan.step(&mut worker, &|| 5).unwrap(), Progress::Continue) {}
    assert!(file.released_map_inputs());
}

#[test]
fn a_second_page_must_earn_its_bytes_from_the_shared_wait() {
    let a = ints([0], &[1], 0);
    let b = ColumnPlan::array(
        1,
        DType::Primitive(PType::I64, NonNullable),
        Span {
            object: 0,
            offset: 1_000,
            len: 500_000,
        },
        |_| unreachable!(),
    );
    let plan = table(vec![a, Arc::new(b)]);
    let filter = vortex_expr::and(
        small_keys(),
        vortex_expr::lt(vortex_expr::col("b"), vortex_expr::lit(1i64)),
    );
    let ask = |link| {
        let query = Query {
            rows: None,
            filter: Some(filter.clone().bind(plan.dtype()).unwrap()),
            ordered: false,
            wanted: Wanted::All,
            emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        };
        first_wave(
            scan::Scan::open(
                plan.clone(),
                query,
                Config {
                    workers: 1,
                    reads: 2,
                    link,
                    ..Config::new(crate::session::new_scan_session())
                },
            )
            .unwrap(),
        )
    };
    assert_eq!(ask(LinkEstimate::LOCAL_DISK), [0]);
    assert_eq!(ask(LinkEstimate::OBJECT_STORE), [0, 1_000]);
}

#[test]
fn surviving_tests_read_their_neighbours_together() {
    let ends = (1..=12).collect::<Vec<_>>();
    let plan = table(vec![ints(0..12, &ends, 0), ints(0..12, &ends, 1)]);
    let filter = vortex_expr::lt(vortex_expr::col("b"), vortex_expr::lit(12i64));
    let scan = remote_with_workers(plan, filter, 12, 1);
    let mut worker = scan.worker();
    let mut joined = 0;
    let mut rows = 0;
    loop {
        match advance(&mut worker).unwrap() {
            Progress::Output(batch) => rows += batch.positions().len(),
            Progress::Done => break,
            Progress::Idle => {
                let wave = reads(&scan);
                assert!(!wave.is_empty());
                for read in wave {
                    let n = read.span().len as usize;
                    joined += usize::from(n > 1);
                    read.complete(LinkEstimate::OBJECT_STORE.latency_ns, Ok(vec![0; n].into()));
                }
            }
            _ => unreachable!(),
        }
    }
    assert_eq!(rows, 12);
    assert!(joined > 0);
}

#[test]
fn resident_file_rejection_needs_no_column_layout() {
    let schema = table(vec![ints([10], &[1], 0)]).dtype().clone();
    let zone = Zone {
        min: Some(10i64.into()),
        upper: Some(InclusiveUpper(12i64.into())),
        ..Default::default()
    };
    let zones = ZoneTable::from_zones(
        DType::Primitive(PType::I64, NonNullable),
        [3].into(),
        &[zone],
        &mut ExecutionCtx::new(crate::session::new_scan_session()),
    )
    .unwrap();
    let file = Plan::group(
        3,
        schema.clone(),
        Children::new(|_| panic!("excluded file")),
    )
    .unwrap()
    .with_field_zones(move |_| Some(Cell::ready(zones.clone())));
    let other = table(vec![ints([0], &[1], 55)]);
    let plan = Plan::concat(schema, vec![Arc::new(file), other]).unwrap();
    assert_eq!(first_wave(remote(Arc::new(plan), small_keys(), 2)), [55]);
}

fn after_footer(plan: Arc<Plan>, filter: vortex_expr::Expression, slots: usize) -> u64 {
    let footer = Span {
        object: 0,
        offset: 1_000_000_000,
        len: 1,
    };
    let file = Plan::unopened(
        plan.rows(),
        plan.dtype().clone(),
        Cell::read(footer, move |_| Ok(Step::Ready(plan.clone(), 0))),
    );
    let scan = remote_with_workers(Arc::new(file), filter, slots, 1);
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    let read = scan.next_read(1).unwrap();
    assert_eq!(read.span().offset, footer.offset);
    read.complete(LinkEstimate::OBJECT_STORE.latency_ns, Ok(vec![0].into()));
    let now = AtomicU64::new(LinkEstimate::OBJECT_STORE.latency_ns);
    while matches!(
        worker.step(|| now.fetch_add(1, Relaxed)).unwrap(),
        Progress::Continue
    ) {}
    scan.stats().queued_bytes as u64
}

#[test]
fn a_footer_can_reveal_demand_before_any_filter_finishes() {
    let plan = table(vec![ints(0..8, &(1..=8).collect::<Vec<_>>(), 0)]);
    // Count one-byte pages before the host can join adjacent inputs.
    assert_eq!(after_footer(plan, small_keys(), 4), 4);
}

#[test]
fn cold_companions_in_one_refill_share_one_wait() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let pages = (1..=12)
        .map(|i| {
            Arc::new(ColumnPlan::array(
                1,
                dtype.clone(),
                Span {
                    object: 0,
                    offset: i * 10_000_000,
                    len: 6_000_000,
                },
                |_| unreachable!(),
            ))
        })
        .collect();
    let plan = table(vec![
        ints(1..=12, &(1..=12).collect::<Vec<_>>(), 0),
        Arc::new(ColumnPlan::concat(dtype, pages).unwrap()),
    ]);
    let filter = vortex_expr::and(
        small_keys(),
        vortex_expr::lt(vortex_expr::col("b"), vortex_expr::lit(1i64)),
    );
    let queued = after_footer(plan, filter, usize::MAX);
    assert!(
        queued > 12 && queued <= 12 + LinkEstimate::OBJECT_STORE.round_trip_bytes(),
        "{queued}"
    );
}

#[test]
fn one_worker_can_fill_the_first_trip_from_independent_files() {
    first_trip(8, false, false);
    first_trip(16, true, false);
    first_trip(16, true, true);
}

fn first_trip(bytes: u64, payload: bool, advice: bool) {
    let files: Vec<_> = (0..8)
        .map(|i| {
            table(vec![
                ints([0], &[1], i * 100),
                ints([1], &[1], i * 100 + 10),
            ])
        })
        .collect();
    let plan = Arc::new(Plan::concat(files[0].dtype().clone(), files).unwrap());
    let query = Query {
        rows: None,
        filter: Some(small_keys().bind(plan.dtype()).unwrap()),
        ordered: false,
        // A test left out of the chosen order must not reserve its
        // projected column or discount its chance of being needed.
        wanted: if advice {
            let hint = vortex_expr::lt(vortex_expr::col("b"), vortex_expr::lit(2i64));
            Wanted::Candidates(vec![Advice::new(hint.bind(plan.dtype()).unwrap()).unwrap()])
        } else {
            Wanted::All
        },
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap(),
    };
    let config = Config {
        workers: 1,
        reads: 16,
        link: LinkEstimate {
            latency_ns: 1_000_000,
            bytes_per_s: bytes * 1000,
        },
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(plan, query, config).unwrap();
    let mut worker = scan.worker();
    let mut pending = vec![];
    loop {
        let step = worker.step(|| 1).unwrap();
        pending.extend(std::iter::from_fn(|| scan.next_read(1)));
        if matches!(step, Progress::Idle) {
            break;
        }
        assert!(matches!(step, Progress::Continue));
    }
    let offsets: Vec<_> = pending.iter().map(|read| read.span().offset).collect();
    for i in 0..8 {
        assert!(offsets.contains(&(i * 100)));
    }
    assert_eq!(offsets.contains(&710), payload);
}

#[test]
fn cold_independent_filters_share_an_exposed_trip() {
    let plan = table(vec![
        ints(0..4, &[4], 0),
        ints(0..4, &[4], 100),
        ints(0..4, &[4], 200),
    ]);
    let lt = |name| vortex_expr::lt(vortex_expr::col(name), vortex_expr::lit(3i64));
    let mut wave = first_wave(remote(plan, vortex_expr::and(lt("b"), lt("c")), 3));
    wave.sort_unstable();
    assert_eq!(wave, [100, 200]);
}

#[test]
fn two_predicates_on_one_page_leave_a_seat_for_another_column() {
    let plan = table(vec![
        ints(0..4, &[4], 0),
        ints(0..4, &[4], 100),
        ints(0..4, &[4], 200),
    ]);
    let repeated = vortex_expr::and(
        vortex_expr::lt(vortex_expr::col("b"), vortex_expr::lit(3i64)),
        vortex_expr::lt(vortex_expr::col("b"), vortex_expr::col("a")),
    );
    let other = vortex_expr::lt(vortex_expr::col("c"), vortex_expr::lit(3i64));
    let mut wave = first_wave(remote(plan, vortex_expr::and(repeated, other), 3));
    wave.sort_unstable();
    assert_eq!(wave, [0, 100, 200]);
}

#[test]
fn pulling_does_not_multiply_the_first_trip() {
    let files: Vec<_> = (0..100)
        .map(|i| table(vec![ints([0], &[1], i * 100)]))
        .collect();
    let plan = Plan::concat(files[0].dtype().clone(), files).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        workers: 1,
        reads: usize::MAX,
        link: LinkEstimate {
            latency_ns: 1_000_000,
            bytes_per_s: 8000,
        },
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
    let mut worker = scan.worker();
    let mut pending = vec![];
    loop {
        let step = worker.step(|| 1).unwrap();
        pending.extend(reads(&scan));
        if matches!(step, Progress::Idle) {
            break;
        }
    }
    assert_eq!(pending.len(), 8);
}
#[test]
fn one_hit_in_a_thousand_wide_files() {
    let names = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"];
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let schema = DType::Struct(
        StructFields::new(names.into(), vec![dtype.clone(); 11]),
        NonNullable,
    );
    let files = (0..1000)
        .map(|i| {
            let columns = (0..11)
                .map(|j| {
                    Arc::new(ColumnPlan::array(
                        1,
                        dtype.clone(),
                        Span {
                            object: 0,
                            offset: (i * 11 + j) * 10_000_000,
                            len: if j == 0 { 1000 } else { 1_000_000 },
                        },
                        move |_| Ok(PrimitiveArray::from_iter([i as i64]).into_array()),
                    ))
                })
                .collect();
            Arc::new(Plan::group(1, schema.clone(), Children::resident(columns)).unwrap())
        })
        .collect();
    let query = Query {
        rows: None,
        filter: Some(small_keys().bind(&schema).unwrap()),
        ordered: false,
        wanted: Wanted::All,
        emit: Path::project(&schema, (1..11).map(|j| FieldOrdinal(j).into()).collect()).unwrap(),
    };
    let config = Config {
        workers: 8,
        reads: usize::MAX,
        link: LinkEstimate::OBJECT_STORE,
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(
        Arc::new(Plan::concat(schema, files).unwrap()),
        query,
        config,
    )
    .unwrap();
    let mut worker = scan.worker();
    let (mut bytes, mut rows, mut now) = (0u64, 0, 1);
    let mut pending = vec![];
    loop {
        let step = worker.step(|| now).unwrap();
        pending.extend(std::iter::from_fn(|| scan.next_read(now)));
        match step {
            Progress::Continue => (),
            Progress::Output(batch) => rows += batch.positions().len(),
            Progress::Done => break,
            Progress::Idle => {
                assert!(!pending.is_empty());
                now += 30_000_000;
                for r in pending.drain(..) {
                    let n = r.span().len as usize;
                    bytes += n as u64;
                    now += n as u64;
                    r.complete(now, Ok(vec![0; n].into()));
                }
            }
        }
    }
    assert_eq!(rows, 1);
    eprintln!("wide lookup {bytes} bytes");
    assert!(bytes <= 11_000_000 + LinkEstimate::OBJECT_STORE.round_trip_bytes());
}

#[test]
fn optional_summaries_spend_only_on_remaining_work_and_recover() {
    for bytes in [1, 1_000_000] {
        let session = crate::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let ty = DType::Primitive(PType::I64, NonNullable);
        let decodes = Arc::new(AtomicUsize::new(0));
        let mut files = vec![];
        for file in 0u64..64 {
            let span = |offset: u64, len| Span {
                object: 0,
                offset: file * 4_000_000 + offset,
                len,
            };
            let count = decodes.clone();
            let data = Plan::array(3, ty.clone(), span(0, bytes), move |_| {
                count.fetch_add(1, Relaxed);
                Ok(PrimitiveArray::from_iter([2_i64; 3]).into_array())
            });
            let zone = if file < 16 {
                Zone::default()
            } else {
                Zone::from_constant(&2_i64.into(), 3)
            };
            let map = ZoneTable::from_zones(ty.clone(), [3].into(), &[zone], &mut ctx).unwrap();
            let cell = Cell::read(vec![span(2_000_000, 16)], move |parts| {
                if parts.len() == 1 {
                    return Ok(Step::More(vec![Span {
                        object: 0,
                        offset: file * 4_000_000 + 3_000_000,
                        len: 17,
                    }]));
                }
                Ok(Step::Ready(map.clone(), 0))
            });
            files.push(table(vec![Arc::new(data.with_zones(cell))]));
        }
        let root = files[0].dtype().clone();
        let request =
            AggRequest::top_field(&root, FieldOrdinal(0), IntegerSum.bind(SumWidth::Wide)).unwrap();
        let query = Query {
            rows: None,
            filter: None,
            ordered: false,
            wanted: Wanted::All,
            emit: Emit::scalar_aggregate(vec![request]),
        };
        let plan = Plan::concat(root, files).unwrap();
        let config = Config {
            reads: 1,
            ..Config::new(session)
        };
        let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
        let mut worker = scan.worker();
        let (mut trips, mut probes, mut skipped, mut total) = (0, 0, 0, 0);
        loop {
            match worker.step(|| 0).unwrap() {
                Progress::Continue => (),
                Progress::Idle => {
                    let read = scan.next_read(0).unwrap();
                    let span = read.span();
                    trips += 1;
                    if span.len == 16 {
                        if span.offset / 4_000_000 < 16 {
                            probes += 1
                        } else {
                            skipped += 1
                        }
                    }
                    read.complete(0, Ok(vec![0; span.len as usize].into()));
                }
                Progress::Output(batch) => {
                    let state =
                        crate::execution::evaluation::tests::partial(&batch.array, 0, &mut ctx)
                            .unwrap();
                    total += IntegerSum::wide_value(&state).unwrap().unwrap();
                }
                Progress::Done => break,
            }
        }
        let exact = decodes.load(Relaxed);
        eprintln!(
            "{bytes} bytes: {trips} trips, {probes} misses, {skipped} hits, {exact} evaluations"
        );
        assert_eq!(total, 64 * 6);
        assert_eq!(trips, 64 + 2 * probes + skipped);
        assert_eq!(exact + skipped, 64);
        if bytes == 1 {
            assert_eq!((probes, skipped), (0, 0));
        } else {
            assert!((1..16).contains(&probes) && skipped > 0);
        }
    }
}

#[test]
fn a_cut_returns_the_map_reservation() {
    let plan = table(vec![pages(0)]);
    let query = Query {
        filter: Some(small_keys().bind(plan.dtype()).unwrap()),
        rows: None,
        ordered: false,
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let session = crate::session::new_scan_session();
    let scan = Program::new(plan, query, session.clone())
        .unwrap()
        .drive(
            Config {
                reads: 2,
                link: LinkEstimate::OBJECT_STORE,
                ..Config::new(session)
            },
            false,
        )
        .unwrap();
    let mut worker = scan.driver().unwrap();
    while !matches!(scan.step(&mut worker, &|| 0).unwrap(), Progress::Idle) {}
    let root = scan.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    let buyers = || {
        d.program
            .rates
            .values()
            .map(|l| {
                l.get(d.program.query.conditions.get(ConditionId(0)).generation())
                    .buyers
            })
            .sum::<u64>()
    };
    assert_eq!(buyers(), 1);
    d.cut(0, &mut vec![]);
    assert_eq!(buyers(), 0);
}

#[test]
fn review_dear_proof_waits_for_the_cheap_head() {
    let b = ColumnPlan::array(
        1,
        DType::Primitive(PType::I64, NonNullable),
        Span {
            object: 0,
            offset: 100_000_000,
            len: 200_000_000,
        },
        |_| unreachable!(),
    );
    let plan = table(vec![
        ints([0], &[1], 0),
        zoned(b, 1_000_000, 60_000_000, 0..1),
    ]);
    let filter = vortex_expr::and(
        small_keys(),
        vortex_expr::lt(vortex_expr::col("b"), vortex_expr::lit(1i64)),
    );
    assert_eq!(first_wave(remote(plan, filter, 1)), [0]);
}

#[test]
fn rejected_catalog_groups_need_no_worker_turns() {
    let visit = |n: u64, key: i64| {
        let dtype = DType::Primitive(PType::I64, NonNullable);
        let root = DType::Struct(
            StructFields::new(["a"].into(), vec![dtype.clone()]),
            NonNullable,
        );
        let ends: Arc<[u64]> = (1..=n).collect();
        let zones: Vec<_> = (0..n as i64)
            .map(|i| Zone {
                min: Some(i.into()),
                upper: Some(InclusiveUpper(i.into())),
                ..Default::default()
            })
            .collect();
        let table = ZoneTable::from_zones(
            dtype,
            ends.clone(),
            &zones,
            &mut ExecutionCtx::new(crate::session::new_scan_session()),
        )
        .unwrap();
        let plan = Plan::groups(root, ends, move |g, rows, schema| {
            assert_eq!(g as i64, key);
            Plan::group(rows, schema, Children::resident(vec![ints([key], &[1], 1)]))
        })
        .unwrap()
        .with_field_zones(move |_| Some(Cell::ready(table.clone())));
        let filter = vortex_expr::eq(vortex_expr::col("a"), vortex_expr::lit(key));
        let scan = remote(Arc::new(plan), filter, 1);
        let mut worker = scan.worker();
        let mut positions = vec![];
        let mut turns = 0;
        loop {
            match worker.step(|| 0).unwrap() {
                Progress::Continue => turns += 1,
                Progress::Idle => {
                    let job = scan.next_read(0).unwrap();
                    let len = job.span().len as usize;
                    job.complete(0, Ok(vec![0; len].into()));
                }
                Progress::Output(batch) => positions.extend(batch.positions()),
                Progress::Done => break,
            }
        }
        (turns, positions)
    };
    let (turns, _) = visit(2, 0);
    assert_eq!(visit(64, 41), (turns, vec![41]));
    assert_eq!(visit(64, 64), visit(2, 2));
}

#[test]
fn zones_outside_the_buyers_rows_reach_sibling_conditions() -> VortexResult<()> {
    let plan = table(vec![ints([2, 4], &[2], 1)]);
    let hint = dynamic(
        CompareOperator::Gt,
        || Some(3_i64.into()),
        DType::Primitive(PType::I64, NonNullable),
        true,
        vortex_expr::col("a"),
    );
    let query = Query {
        filter: Some(
            vortex_expr::lt(vortex_expr::col("a"), vortex_expr::lit(5_i64)).bind(plan.dtype())?,
        ),
        rows: None,
        ordered: false,
        wanted: Wanted::Candidates(vec![Advice::new(hint.bind(plan.dtype())?)?]),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
    };
    let program = Program::new(plan, query, crate::session::new_scan_session())?;
    let mut tables = plan::Tables::default();
    let zones = Arc::new(ZoneTable::from_zones(
        DType::Primitive(PType::I64, NonNullable),
        [1, 2].into(),
        &[2_i64, 4].map(|v| Zone::from_constant(&v.into(), 1)),
        &mut program.ctx.clone(),
    )?);
    tables
        .bounds
        .push((0..2, vec![(0, zones, Kind::TreeZones)]));
    let proof = program.judge(&mut tables)?;
    assert_eq!(proof[1].0.reject.len(), 1);
    Ok(())
}

#[test]
fn a_joint_proof_is_independent_of_map_arrival_order() -> VortexResult<()> {
    let plan = table(vec![ints([2, 4], &[2], 1), ints([2, 4], &[2], 2)]);
    let test = |name| vortex_expr::eq(vortex_expr::col(name), vortex_expr::lit(4_i64));
    let query = Query {
        filter: Some(vortex_expr::or(test("a"), test("b")).bind(plan.dtype())?),
        rows: None,
        ordered: false,
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
    };
    let program = Program::new(plan, query, crate::session::new_scan_session())?;
    let zones = Arc::new(ZoneTable::from_zones(
        DType::Primitive(PType::I64, NonNullable),
        [1, 2].into(),
        &[2_i64, 4].map(|v| Zone::from_constant(&v.into(), 1)),
        &mut program.ctx.clone(),
    )?);
    for [first, second] in [[0, 1], [1, 0]] {
        let mut tables = plan::Tables::default();
        let map = |col| (0..2, vec![(col, zones.clone(), Kind::TreeZones)]);
        tables.bounds.push(map(first));
        assert!(program.judge(&mut tables)?[0].0.reject.is_empty());
        tables.bounds.push(map(second));
        let proof = program.judge(&mut tables)?;
        assert_eq!(proof[0].0.reject, RowSet::from_range(0..1));
        assert_eq!(proof[0].0.accept, RowSet::from_range(1..2));
    }
    Ok(())
}

#[test]
fn maps_retire_by_range() -> VortexResult<()> {
    let root = table(vec![ints([0], &[1], 0)]).dtype().clone();
    let n = 32;
    let ends = (1..=n).map(|x| 2 * x).collect();
    let plan = Plan::groups(root.clone(), ends, move |g, rows, schema| {
        let base = g as u64 * 100;
        let column = Arc::try_unwrap(ints([0, 1], &[2], base)).ok().unwrap();
        let column = zoned(column, base + 50, 1, [0, 1].into_iter());
        Plan::group(rows, schema, Children::resident(vec![column]))
    })?;
    let scan = Ask {
        workers: 1,
        plan: Arc::new(Plan::unopened(n * 2, root, Cell::ready(Arc::new(plan)))),
        filter: Some(small_keys()),
        rows: None,
        wanted: Wanted::All,
        emit: None,
    };
    let before = MAP_VISITS.get();
    assert_eq!(scan.positions().unwrap().len(), n as usize);
    let visits = MAP_VISITS.get() - before;
    assert!(visits > 0 && visits < 8 * n as usize, "{visits} map visits");
    Ok(())
}

#[test]
fn only_the_catalog_rejection_survives_retirement_and_tightening() -> VortexResult<()> {
    let (program, bound) = moving_bound(table(vec![ints([4, 2], &[2], 1)]), 4)?;
    let mut tables = plan::Tables::default();
    let ty = DType::Primitive(PType::I64, NonNullable);
    // A catalog zone starts before this file. Once it retires, only the verdict remains.
    let zones = Arc::new(ZoneTable::from_zones(
        ty,
        [2, 3].into(),
        &[
            Zone::from_constant(&4_i64.into(), 2),
            Zone::from_constant(&2_i64.into(), 1),
        ],
        &mut program.ctx.clone(),
    )?);
    tables
        .bounds
        .push_at((0..2, vec![(0, zones, Kind::TreeZones)]), 1);
    let first = program.judge(&mut tables)?;
    assert_eq!(first[0].0.accept, RowSet::from_range(1..2));
    tables.bounds.retire(&(0..2), None);
    bound.store(3, Relaxed);
    let proof = program.judge(&mut tables)?;
    assert_eq!(proof[0].0.reject, RowSet::from_range(0..1));
    assert!(proof[0].0.accept.is_empty());
    Ok(())
}

#[test]
fn cut_suffix_releases_unused_map_inputs() -> VortexResult<()> {
    let root = table(vec![ints([0], &[1], 0)]).dtype().clone();
    let plan = Plan::groups(root.clone(), [2, 4, 6, 8].into(), move |g, rows, schema| {
        let base = g as u64 * 100;
        let column = Arc::try_unwrap(ints([0, 1], &[2], base)).ok().unwrap();
        let column = zoned(column, base + 50, 1, [0, 1].into_iter());
        Plan::group(rows, schema, Children::resident(vec![column]))
    })?;
    let plan = Arc::new(Plan::unopened(8, root.clone(), Cell::ready(Arc::new(plan))));
    let query = Query {
        filter: Some(small_keys().bind(&root)?),
        rows: None,
        ordered: true,
        wanted: Wanted::First(1),
        emit: Path::project(&root, vec![FieldOrdinal(0).into()])?,
    };
    let session = crate::session::new_scan_session();
    let config = Config {
        workers: 1,
        reads: 1,
        ..Config::new(session.clone())
    };
    let scan = Program::new(plan, query, session)?.drive(config, true)?;
    let mut driver = scan.driver().unwrap();
    while !matches!(scan.step(&mut driver, &|| 0)?, Progress::Idle) {}
    let root = scan.root.load_full().unwrap();
    let file = root.as_ref().as_ref().unwrap().active[0]
        .load_full()
        .unwrap();
    assert!(!file.released_map_inputs());
    loop {
        match scan.step(&mut driver, &|| 0)? {
            Progress::Continue => (),
            Progress::Idle => {
                let read = scan.next_read(0, None).unwrap();
                let len = read.span().len as usize;
                read.land(0, Ok(vec![0; len].into()));
            }
            Progress::Output(batch) => {
                assert_eq!(batch.positions(), [0]);
                break;
            }
            Progress::Done => panic!("missing first row"),
        }
    }
    assert!(file.released_map_inputs());
    Ok(())
}

#[test]
fn a_pruned_file_before_limit_does_not_fetch_the_suffix() -> VortexResult<()> {
    let files = [2_i64, 0, 1]
        .into_iter()
        .enumerate()
        .map(|(i, v)| table(vec![ints([v], &[1], i as u64 * 4096)]))
        .collect::<Vec<_>>();
    let root = files[0].dtype().clone();
    let zones = ZoneTable::from_zones(
        DType::Primitive(PType::I64, NonNullable),
        [1, 2, 3].into(),
        &[
            Zone::from_constant(&2_i64.into(), 1),
            Zone::default(),
            Zone::default(),
        ],
        &mut ExecutionCtx::new(crate::session::new_scan_session()),
    )?;
    let plan = Arc::new(
        Plan::concat(root.clone(), files)?
            .with_field_zones(move |_| Some(Cell::ready(zones.clone()))),
    );
    let query = Query {
        filter: Some(small_keys().bind(&root)?),
        rows: None,
        ordered: true,
        wanted: Wanted::First(1),
        emit: Path::project(&root, vec![FieldOrdinal(0).into()])?,
    };
    let scan = scan::Scan::open(
        plan,
        query,
        Config {
            workers: 1,
            reads: 1,
            ..Config::new(crate::session::new_scan_session())
        },
    )?;
    let mut worker = scan.worker();
    let mut offsets = vec![];
    let mut positions = vec![];
    loop {
        match advance(&mut worker)? {
            Progress::Idle => {
                let read = scan.next_read(0).unwrap();
                offsets.push(read.span().offset);
                read.complete(0, Ok(vec![0].into()));
            }
            Progress::Output(batch) => positions.extend(batch.positions()),
            Progress::Done => break,
            _ => unreachable!(),
        }
    }
    assert_eq!(positions, [1]);
    assert_eq!(offsets, [4096]);
    Ok(())
}
