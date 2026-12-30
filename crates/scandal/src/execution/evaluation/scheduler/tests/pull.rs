//! A host asks for each read when it can start one.
use super::*;
use crate::condition::join::JoinFilter;
use std::collections::BTreeSet;

/// One row a page, `pages` of them in each file, two bytes apart in one object.
fn paged(files: u64, pages: u64, wanted: Wanted, config: Config) -> scan::Scan {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let files = (0..files)
        .map(|f| {
            let column = (0..pages)
                .map(|p| {
                    Arc::new(Plan::array(
                        1,
                        dtype.clone(),
                        Span {
                            object: 0,
                            offset: f * 1_000_000 + p * step(pages),
                            len: 1,
                        },
                        move |_| {
                            Ok(PrimitiveArray::from_iter([(f * pages + p) as i64]).into_array())
                        },
                    ))
                })
                .collect();
            Arc::new(
                Plan::group(
                    pages,
                    root.clone(),
                    Children::resident(vec![Arc::new(
                        ColumnPlan::concat(dtype.clone(), column).unwrap(),
                    )]),
                )
                .unwrap(),
            )
        })
        .collect();
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted,
        emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        objects: vec![Object {
            name: vec![1],
            revision: vec![],
        }]
        .into(),
        ..config
    };
    scan::Scan::open(
        Arc::new(Plan::concat(root.clone(), files).unwrap()),
        query,
        config,
    )
    .unwrap()
}
/// Pages of a file with more than two are too far from each other to share a read.
fn step(pages: u64) -> u64 {
    if pages > 2 { 10_000 } else { 1 }
}

fn config() -> Config {
    Config {
        memory: 1 << 20,
        reads: 8,
        workers: 4,
        ..Config::new(crate::session::new_scan_session())
    }
}

fn bytes(read: &scan::Read) -> ByteBuffer {
    vec![0; read.span().len as usize].into()
}

/// Reads whatever is asked for to the end.
fn finish(scan: &scan::Scan, worker: &mut scan::Worker) -> VortexResult<Vec<u64>> {
    let mut rows = vec![];
    for _ in 0..10_000 {
        match worker.step(|| 9)? {
            Progress::Output(batch) => rows.extend(batch.positions()),
            Progress::Done => {
                rows.sort_unstable();
                return Ok(rows);
            }
            Progress::Continue => (),
            _ => {
                for read in reads(scan) {
                    let b = bytes(&read);
                    read.complete(9, Ok(b))
                }
            }
        }
    }
    panic!("stalled")
}

#[test]
fn wants_that_come_in_pieces_before_the_host_asks_are_one_read() {
    let scan = paged(1, 2, Wanted::All, config());
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    // Two pages asked for one after the other. Neither had been joined or counted as a read.
    assert_eq!((scan.stats().reads, scan.more_reads() > 0), (0, true));
    let read = scan.next_read(1).unwrap();
    assert_eq!((read.span().offset, read.span().len), (0, 2));
    assert!(scan.next_read(1).is_none());
    read.complete(2, Ok(vec![0, 0].into()));
    assert_eq!(finish(&scan, &mut worker).unwrap(), [0, 1]);
    assert_eq!(scan.stats().reads, 1);
}

#[test]
fn what_is_cancelled_before_the_host_asks_is_never_read() {
    // By the host.
    let scan = paged(1, 2, Wanted::All, config());
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    assert!(scan.more_reads() > 0);
    scan.cancel(vortex_err!("enough"));
    assert_eq!(
        (scan.more_reads(), scan.next_read(1).is_none(), scan.drawn()),
        (0, true, 0)
    );
    // By a limit that the first file meets while the second is wanted.
    let scan = paged(
        3,
        2,
        Wanted::First(2),
        Config {
            workers: 4,
            reads: 1,
            ..config()
        },
    );
    let mut worker = scan.worker();
    assert_eq!(finish(&scan, &mut worker).unwrap().len(), 2);
    assert_eq!((scan.stats().reads, scan.next_read(1).is_none()), (1, true));
}

#[test]
fn a_dropped_read_can_be_read_again_and_holds_no_memory() {
    let scan = paged(2, 2, Wanted::All, config());
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    let held = scan.drawn();
    assert_eq!(held, 0);
    for _ in 0..100 {
        let spans: Vec<_> = reads(&scan).iter().map(scan::Read::span).collect();
        assert_eq!(
            spans.iter().map(|s| (s.offset, s.len)).collect::<Vec<_>>(),
            [(0, 2), (1_000_000, 2)]
        );
        assert_eq!(scan.drawn(), held);
    }
    assert_eq!(finish(&scan, &mut worker).unwrap(), [0, 1, 2, 3]);
    assert_eq!(scan.drawn(), 0);
}

#[test]
fn a_read_that_ends_after_the_scan_is_harmless() {
    for drop_it in [false, true] {
        let scan = paged(1, 2, Wanted::All, config());
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        let read = scan.next_read(1).unwrap();
        scan.cancel(vortex_err!("enough"));
        if drop_it {
            drop(read)
        } else {
            read.complete(2, Ok(vec![0, 0].into()))
        }
        assert!(scan.next_read(3).is_none());
        assert!(matches!(advance(&mut worker),Err(e) if e.to_string().contains("enough")));
    }
}

#[test]
fn a_host_that_was_told_none_hears_of_the_next_want() {
    let heard = Arc::new(AtomicUsize::new(0));
    let bell = heard.clone();
    let scan = paged(
        1,
        2,
        Wanted::All,
        Config {
            reader: Arc::new(move || {
                bell.fetch_add(1, Relaxed);
            }),
            ..config()
        },
    );
    let mut worker = scan.worker();
    assert!(scan.next_read(0).is_none());
    assert_eq!(heard.load(Relaxed), 0);
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    assert_eq!(heard.load(Relaxed), 1);
    // Told of none again while its only read is out, and that read comes back unread.
    let read = scan.next_read(1).unwrap();
    assert!(scan.next_read(1).is_none());
    drop(read);
    assert_eq!(heard.load(Relaxed), 2);
    assert_eq!(finish(&scan, &mut worker).unwrap(), [0, 1]);
}

/// A host that keeps as many askers as the scan says, up to its own limit.
#[test]
fn the_reads_under_way_follow_the_count_up_and_down() {
    for limit in [1, 3, 8] {
        let rises = Arc::new(AtomicUsize::new(0));
        let bell = rises.clone();
        let scan = paged(
            4,
            64,
            Wanted::All,
            Config {
                reads: limit,
                workers: limit,
                reader: Arc::new(move || {
                    bell.fetch_add(1, Relaxed);
                }),
                ..config()
            },
        );
        let mut worker = scan.worker();
        let (mut under_way, mut seen, mut rows) = (vec![], BTreeSet::new(), 0);
        for turn in 1..100_000 {
            let more = scan.more_reads();
            assert!(
                under_way.len() + more <= limit,
                "{} and {more} more of {limit}",
                under_way.len()
            );
            for _ in 0..more {
                under_way.extend(scan.next_read(turn))
            }
            assert!(under_way.len() <= limit);
            seen.insert(under_way.len());
            let before = rises.load(Relaxed);
            let idle = match worker.step(|| turn).unwrap() {
                Progress::Output(batch) => {
                    rows += batch.rows.len();
                    false
                }
                Progress::Done => break,
                progress => matches!(progress, Progress::Idle),
            };
            if idle {
                if rises.load(Relaxed) == before {
                    assert!(!under_way.is_empty(), "nobody was told")
                }
                if !under_way.is_empty() {
                    let read = under_way.swap_remove(turn as usize % under_way.len());
                    let b = bytes(&read);
                    read.complete(turn + 1, Ok(b))
                }
            }
            assert!(turn < 99_999);
        }
        assert_eq!((rows, under_way.len(), scan.more_reads()), (256, 0, 0));
        assert_eq!(
            (*seen.first().unwrap(), *seen.last().unwrap()),
            (0, limit),
            "{seen:?}"
        );
    }
}

/// Askers and workers on their own threads. Each asker leaves when it is told there is none, and
/// only the scan's call brings another.
#[test]
fn askers_that_leave_are_called_back() {
    for seed in 0..200 {
        let (send, calls) = std::sync::mpsc::channel();
        let scan = paged(
            8,
            8,
            Wanted::All,
            Config {
                reads: 1 + seed % 4,
                workers: 3,
                reader: Arc::new(move || {
                    let _ = send.send(());
                }),
                ..config()
            },
        );
        let rows = AtomicUsize::new(0);
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                let mut worker = scan.worker();
                let (rows, done) = (&rows, &done);
                scope.spawn(move || {
                    loop {
                        match worker.step(|| 1).unwrap() {
                            Progress::Output(batch) => {
                                rows.fetch_add(batch.rows.len() as usize, Relaxed);
                            }
                            Progress::Done => {
                                done.store(true, Release);
                                break;
                            }
                            _ => std::thread::yield_now(),
                        }
                    }
                });
            }
            while !done.load(Acquire) {
                if calls
                    .recv_timeout(std::time::Duration::from_millis(20))
                    .is_err()
                {
                    continue;
                }
                for _ in 0..scan.more_reads() {
                    let scan = &scan;
                    scope.spawn(move || {
                        while let Some(read) = scan.next_read(1) {
                            let b = bytes(&read);
                            if b.len() % 3 == seed % 3 {
                                std::thread::yield_now()
                            }
                            read.complete(2, Ok(b))
                        }
                    });
                }
            }
        });
        assert_eq!(rows.load(Relaxed), 64);
    }
}

#[test]
fn interior_empty_chunk_is_neither_a_user_nor_an_arrival() {
    let plan = table(vec![ints(0..4, &[4], 0), ints(0..4, &[2, 2, 4], 100)]);
    let emit = Path::project(
        plan.dtype(),
        vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
    )
    .unwrap();
    let scan = scan::Scan::open(
        plan,
        Query {
            emit,
            rows: None,
            filter: None,
            ordered: true,
            wanted: Wanted::All,
        },
        Config { ..config() },
    )
    .unwrap();
    assert_eq!(finish(&scan, &mut scan.worker()).unwrap(), [0, 1, 2, 3]);
}

#[test]
fn rank_releases_unpulled_and_in_flight_wants_in_the_same_file() {
    for pull in [0, 1, 2, 3] {
        let plan = table(vec![ints(0..8, &[4, 8], 0)]);
        let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
        let filter = Some(
            vortex_expr::gt(vortex_expr::col("a"), vortex_expr::lit(-1i64))
                .bind(plan.dtype())
                .unwrap(),
        );
        let scan = scan::Scan::open(
            plan,
            Query {
                emit,
                rows: None,
                filter,
                ordered: true,
                wanted: Wanted::First(3),
            },
            Config { ..config() },
        )
        .unwrap();
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        let head = scan.next_read(1).unwrap();
        assert_eq!(head.span().offset, 0);
        let tail = (pull != 0).then(|| scan.next_read(1).unwrap());
        head.complete(2, Ok(vec![0].into()));
        let Progress::Output(batch) = advance(&mut worker).unwrap() else {
            panic!("missing prefix")
        };
        assert_eq!(batch.positions(), [0, 1, 2]);
        assert!(scan.next_read(3).is_none());
        if pull == 1 {
            tail.unwrap()
                .complete(4, Err(vortex_err!("unwanted suffix")))
        } else if pull == 2 {
            drop(tail);
            assert!(scan.next_read(4).is_none())
        } else {
            assert!(matches!(advance(&mut worker), Ok(Progress::Done)));
            drop(tail);
        }
        assert!(matches!(advance(&mut worker), Ok(Progress::Done)));
    }
}

#[test]
fn returning_a_parked_seat_passes_on_even_a_consumed_ring() {
    for early in [false, true] {
        let rings = Arc::new(AtomicUsize::new(0));
        let seen = rings.clone();
        let scan = paged(
            1,
            1,
            Wanted::All,
            Config {
                workers: 2,
                ring: Some(Arc::new(move |i| {
                    seen.fetch_or(1 << i, Relaxed);
                })),
                ..config()
            },
        );
        let mut a = scan.worker();
        let mut b = scan.worker();
        assert!(matches!(advance(&mut a), Ok(Progress::Idle)));
        let read = scan.next_read(1).unwrap();
        assert!(matches!(advance(&mut b), Ok(Progress::Idle)));
        rings.store(0, Relaxed);
        if early {
            read.complete(2, Ok(vec![0].into()));
            drop(a)
        } else {
            drop(a);
            read.complete(2, Ok(vec![0].into()))
        }
        assert_ne!(rings.load(Relaxed) & (1 << b.seat().unwrap()), 0);
        assert_eq!(finish(&scan, &mut b).unwrap(), [0]);
    }
}

#[test]
fn adjacent_spans_of_one_revision_join_across_local_ordinals() {
    let key = Object {
        name: b"same".to_vec(),
        revision: b"v2".to_vec(),
    };
    let plan = Arc::try_unwrap(table(vec![Arc::new(ColumnPlan::array(
        1,
        DType::from(PType::I64),
        (
            Span {
                object: 7,
                offset: 0,
                len: 1,
            },
            Span {
                object: 9,
                offset: 1,
                len: 1,
            },
        ),
        |(a, b)| Ok(PrimitiveArray::from_iter([i64::from(a[0]) + i64::from(b[0])]).into_array()),
    ))]))
    .ok()
    .unwrap()
    .with_objects([(7, key.clone()), (9, key.clone())])
    .unwrap();
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let scan = scan::Scan::open(
        Arc::new(plan),
        Query {
            emit,
            rows: None,
            filter: None,
            ordered: true,
            wanted: Wanted::All,
        },
        Config { ..config() },
    )
    .unwrap();
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    let read = scan.next_read(1).unwrap();
    assert_eq!(read.object(), Some(&key));
    assert_eq!(read.span().len, 2);
    read.complete(2, Ok(vec![1, 2].into()));
    assert_eq!(finish(&scan, &mut worker).unwrap(), [0]);
}

#[test]
fn staggering_projection_pages_does_not_make_every_neighbour_urgent() {
    for first in [1, 2] {
        let ty = DType::Primitive(PType::I64, NonNullable);
        let pair = DType::Struct(
            StructFields::new(["a", "b"].into(), vec![ty.clone(); 2]),
            NonNullable,
        );
        let col = |base: u64, first: u64| {
            let mut at = 0;
            let mut pages = vec![];
            while at < 64 {
                let len = if at == 0 { first } else { 2.min(64 - at) };
                let span = Span {
                    object: 0,
                    offset: base + at,
                    len: len as u32,
                };
                pages.push(Arc::new(ColumnPlan::array(
                    len,
                    ty.clone(),
                    span,
                    move |_| Ok(PrimitiveArray::from_iter(0..len as i64).into_array()),
                )));
                at += len;
            }
            Arc::new(ColumnPlan::concat(ty.clone(), pages).unwrap())
        };
        let plan = Arc::new(
            Plan::group(
                64,
                pair.clone(),
                Children::resident(vec![col(0, 2), col(64, first)]),
            )
            .unwrap(),
        );
        let config = Config {
            memory: 1,
            workers: 128,
            reads: 128,
            ..config()
        };
        let q = Query {
            rows: None,
            ordered: true,
            wanted: Wanted::All,
            filter: None,
            emit: Path::project(&pair, vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()])
                .unwrap(),
        };
        let scan = scan::Scan::open(plan, q, config).unwrap();
        let mut w = scan.worker();
        for _ in 0..500 {
            if matches!(w.step(|| 0).unwrap(), Progress::Idle) {
                break;
            }
        }
        let pulls = reads(&scan);
        let spans: Vec<_> = pulls
            .iter()
            .map(|p| (p.span().offset, p.span().len))
            .collect();
        assert_eq!(
            spans,
            if first == 1 {
                vec![(0, 2), (64, 1), (65, 2)]
            } else {
                vec![(0, 2), (64, 2)]
            }
        );
        drop(pulls);
        assert_eq!(scan.drawn(), 0);
        assert_eq!(finish(&scan, &mut w).unwrap(), (0..64).collect::<Vec<_>>());
    }
}

fn direct_plan() -> Arc<Plan> {
    let col = ColumnPlan::array(
        8,
        DType::from(PType::U8),
        Span {
            object: 0,
            offset: 0,
            len: 8,
        },
        |b| {
            Ok(
                PrimitiveArray::new(b.clone(), vortex_array::validity::Validity::NonNullable)
                    .into_array(),
            )
        },
    );
    table(vec![Arc::new(col)])
}

fn direct(bank: &Arc<Memory>, bell: Arc<AtomicUsize>) -> scan::Scan {
    let plan = direct_plan();
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    scan::Scan::open(
        plan,
        Query {
            emit,
            rows: None,
            filter: None,
            ordered: true,
            wanted: Wanted::All,
        },
        Config {
            bank: Some(bank.clone()),
            reader: Arc::new(move || {
                bell.fetch_add(1, Relaxed);
            }),
            ..config()
        },
    )
    .unwrap()
}

#[test]
fn each_scan_can_fund_its_head() {
    for limit in [1, 8] {
        let bank = Memory::new(limit);
        let first = direct(&bank, Arc::default());
        let bell = Arc::new(AtomicUsize::new(0));
        let second = direct(&bank, bell.clone());
        let (mut w, mut v) = (first.worker(), second.worker());
        assert!(matches!(advance(&mut w), Ok(Progress::Idle)));
        assert!(matches!(advance(&mut v), Ok(Progress::Idle)));
        assert_eq!(bank.drawn(), 0);
        let a = first.next_read(1).unwrap();
        assert_eq!(bank.drawn(), 8);
        assert_eq!(bank.debt(), 8 - limit);
        assert_eq!(first.stats().debt_bytes, 8 - limit);
        let b = second.next_read(1).unwrap();
        assert_eq!(bank.debt(), 16 - limit);
        drop((a, b));
        let read = second.next_read(2).unwrap();
        read.complete(3, Ok(vec![0; 8].into()));
        let out = advance(&mut v).unwrap();
        assert!(matches!(out, Progress::Output(_)));
        assert_eq!(bank.drawn(), 8);
        assert!(matches!(advance(&mut v), Ok(Progress::Done)));
        assert_eq!(bank.drawn(), 8);
        assert_eq!(bank.peak(), 16);
        drop(out);
        assert_eq!(bank.drawn(), 0);
        assert_eq!(finish(&first, &mut w).unwrap(), (0..8).collect::<Vec<_>>());
    }
}

#[test]
fn a_join_pays_for_its_gap_or_leaves_the_neighbour_wanted() {
    // For positions, two pending bytes need another two for decoding.
    // Sharing the spare over the two needs leaves one byte each at six.
    for (limit, positions, joined) in [
        (1, false, false),
        (2, false, false),
        (3, false, true),
        (5, true, false),
        (6, true, true),
    ] {
        let col = ColumnPlan::array(
            1,
            DType::from(PType::I64),
            (
                Span {
                    object: 0,
                    offset: 0,
                    len: 1,
                },
                Span {
                    object: 0,
                    offset: 2,
                    len: 1,
                },
            ),
            |(a, b)| {
                Ok(PrimitiveArray::from_iter([i64::from(a[0]) + i64::from(b[0])]).into_array())
            },
        );
        let plan = table(vec![Arc::new(col)]);
        let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
        let footer = Span {
            object: 0,
            offset: 100,
            len: 1,
        };
        let plan = crate::plan::Directory::plan(
            plan.dtype().clone(),
            vec![crate::plan::Cell::read(footer, move |_| {
                Ok(Step::Ready(plan.clone(), 0))
            })],
        );
        let scan = scan::Scan::open(
            Arc::new(plan),
            Query {
                emit,
                rows: positions.then(|| RowSet::from_range(0..1)),
                filter: None,
                ordered: true,
                wanted: Wanted::All,
            },
            Config {
                memory: limit,
                reads: if positions { usize::MAX } else { 8 },
                ..config()
            },
        )
        .unwrap();
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        scan.next_read(1).unwrap().complete(2, Ok(vec![0].into()));
        let tick = AtomicU64::new(2);
        while matches!(
            worker.step(|| tick.fetch_add(10, Relaxed)).unwrap(),
            Progress::Continue
        ) {}
        let active = reads(&scan);
        assert_eq!(active.len(), if joined { 1 } else { 2 });
        assert_eq!(scan.drawn(), if joined { 3 } else { 2 });
        for r in active {
            let b = bytes(&r);
            r.complete(4, Ok(b));
        }
        assert_eq!(scan.drawn(), if joined { 3 } else { 2 });
        assert_eq!(finish(&scan, &mut worker).unwrap(), [0]);
        assert_eq!(scan.drawn(), 0);
    }
}

#[test]
fn the_queue_keeps_a_sliced_allocation_until_the_last_handoff() {
    let bank = Memory::new(1);
    let capacity = Arc::new(AtomicUsize::new(0));
    let measured = capacity.clone();
    let field = ColumnPlan::array(
        4,
        DType::from(PType::U8),
        Span {
            object: 0,
            offset: 0,
            len: 1,
        },
        move |_| {
            let backing = ByteBuffer::copy_from(vec![0; 4096]);
            measured.store(backing.backing_capacity(), Relaxed);
            Ok(PrimitiveArray::new(
                backing.slice(1..5),
                vortex_array::validity::Validity::NonNullable,
            )
            .into_array())
        },
    );
    let plan = table(vec![Arc::new(field)]);
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let scan = scan::Scan::open(
        plan,
        Query {
            emit,
            rows: None,
            filter: None,
            ordered: true,
            wanted: Wanted::All,
        },
        Config {
            batch_rows: 1,
            bank: Some(bank.clone()),
            ..config()
        },
    )
    .unwrap();
    let mut w = scan.worker();
    assert!(matches!(advance(&mut w), Ok(Progress::Idle)));
    scan.next_read(0).unwrap().complete(1, Ok(vec![0].into()));
    let mut out = vec![];
    for i in 0..4 {
        let Progress::Output(batch) = advance(&mut w).unwrap() else {
            panic!("missing output")
        };
        out.push(batch);
        let retained = capacity.load(Relaxed);
        assert!(retained >= 4096);
        assert_eq!(bank.drawn(), if i < 3 { retained } else { 0 });
    }
    assert!(matches!(advance(&mut w), Ok(Progress::Done)));
}

#[test]
fn an_unavailable_handle_leaves_the_read_unissued() {
    let scan = paged(1, 1, Wanted::All, config());
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    assert!(scan.pull(0, Some(1)).is_none());
    assert_eq!(scan.stats().reads, 0);
    assert!(scan.more_reads() > 0);
    scan.pull(1, Some(0))
        .unwrap()
        .complete(2, Ok(vec![0].into()));
    assert_eq!(finish(&scan, &mut worker).unwrap(), [0]);
    assert_eq!(scan.stats().bytes_read, 1);
}

#[test]
fn a_taken_read_moves_bytes_from_queue_to_flight() {
    let scan = paged(1, 1, Wanted::All, config());
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    assert_eq!(scan.stats().queued_bytes, 1);
    let read = scan.next_read(1).unwrap();
    let s = scan.stats();
    assert_eq!((s.queued_bytes, s.bytes_in_flight, s.reads), (0, 1, 1));
    drop(read);
    assert_eq!(scan.stats().queued_bytes, 1);
    assert_eq!(finish(&scan, &mut worker).unwrap(), [0]);
    let s = scan.stats();
    assert_eq!((s.bytes_in_flight, s.reads, s.bytes_read), (0, 2, 2));
    assert!(s.link_bytes_per_s > 0);
}

#[test]
fn an_unopened_file_constructs_only_the_dense_prefix() {
    let root = table(vec![ints([1], &[1], 0)]).dtype().clone();
    let groups = Plan::groups(root.clone(), [2, 4].into(), |i, rows, schema| {
        assert_eq!(i, 0, "unneeded group");
        Plan::group(
            rows,
            schema,
            Children::resident(vec![ints([1, 2], &[2], 0)]),
        )
    })
    .unwrap();
    let file = Plan::unopened(4, root, crate::plan::Cell::ready(Arc::new(groups)));
    let ask = Ask {
        workers: 1,
        plan: Arc::new(file),
        filter: None,
        wanted: Wanted::First(1),
        rows: None,
        emit: None,
    };
    assert_eq!(ask.positions().unwrap(), [0]);
}

#[test]
fn a_continuation_cannot_require_its_own_cell() {
    let root = table(vec![ints([1], &[1], 0)]).dtype().clone();
    let owner = Arc::new(OnceLock::<crate::plan::Cell<Arc<Plan>>>::new());
    let weak = Arc::downgrade(&owner);
    let cell = crate::plan::Cell::read(None::<crate::plan::Cell<Arc<Plan>>>, move |_| {
        Ok(Step::More(weak.upgrade().unwrap().get().unwrap().clone()))
    });
    owner.set(cell.clone()).ok().unwrap();
    let ask = Ask {
        workers: 1,
        plan: Arc::new(Plan::unopened(1, root, cell)),
        filter: None,
        wanted: Wanted::All,
        rows: None,
        emit: None,
    };
    assert!(ask.positions().unwrap_err().contains("cyclic"));
}

#[test]
fn sparse_test_values_shrink_while_payload_waits() {
    let plan = table(vec![ints(0..1024, &[1024], 0), ints(0..1024, &[1024], 500)]);
    let query = Query {
        rows: None,
        filter: Some(
            vortex_expr::lt(vortex_expr::col("a"), vortex_expr::lit(2i64))
                .bind(plan.dtype())
                .unwrap(),
        ),
        wanted: Wanted::All,
        ordered: true,
        emit: Path::project(
            plan.dtype(),
            vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
        )
        .unwrap(),
    };
    let scan = scan::Scan::open(
        plan,
        query,
        Config {
            objects: vec![Object {
                name: vec![1],
                revision: vec![],
            }]
            .into(),
            ..config()
        },
    )
    .unwrap();
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    let test = scan.next_read(0).unwrap();
    assert_eq!(test.span().offset, 0);
    test.complete(1, Ok(vec![0].into()));
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    assert!(scan.drawn() < 1024 * 8, "kept the dense test page");
    assert_eq!(finish(&scan, &mut worker).unwrap(), [0, 1]);
}

#[test]
fn a_panicking_clock_ends_the_scan() {
    let scan = paged(1, 2, Wanted::All, config());
    let mut worker = scan.worker();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        worker.step(|| panic!("clock"))
    }));
    assert!(panic.is_err());
    assert!(worker.step(|| 1).is_err());
    assert!(scan.next_read(2).is_none());
}

#[test]
fn filtered_records_skip_a_suffix_without_an_extra_trip() {
    let ty = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["p", "v"].into(), vec![ty.clone(); 2]),
        NonNullable,
    );
    let p = ColumnPlan::resident(PrimitiveArray::from_iter(0..32i64).into_array());
    let whole = ColumnPlan::array(
        32,
        ty.clone(),
        Span {
            object: 0,
            offset: 0,
            len: 256,
        },
        |_| Ok(PrimitiveArray::from_iter(0..32i64).into_array()),
    );
    let fine = crate::plan::Cell::read(crate::plan::Cell::ready(()), move |_| {
        let pages = (0..32)
            .map(|i| {
                Arc::new(ColumnPlan::array(
                    1,
                    ty.clone(),
                    Span {
                        object: 0,
                        offset: i * 8,
                        len: 8,
                    },
                    move |_| Ok(PrimitiveArray::from_iter([i as i64]).into_array()),
                ))
            })
            .collect();
        Ok(Step::Ready(
            Arc::new(ColumnPlan::concat(ty.clone(), pages)?),
            0,
        ))
    });
    let group = Plan::group(
        32,
        root.clone(),
        Children::resident(vec![p, Arc::new(whole.with_refine(fine).unwrap())]),
    )
    .unwrap();
    let q = Query {
        rows: None,
        ordered: true,
        wanted: Wanted::All,
        filter: Some(
            vortex_expr::lt(vortex_expr::col("p"), vortex_expr::lit(16i64))
                .bind(&root)
                .unwrap(),
        ),
        emit: Path::project(&root, vec![FieldOrdinal(1).into()]).unwrap(),
    };
    let scan = scan::Scan::open(Arc::new(group), q, config()).unwrap();
    let mut worker = scan.worker();
    let mut spans = vec![];
    let mut rows = vec![];
    for _ in 0..100 {
        match worker.step(|| 0).unwrap() {
            Progress::Output(b) => rows.extend(b.positions()),
            Progress::Done => break,
            _ => {}
        }
        while let Some(r) = scan.next_read(0) {
            spans.push(r.span().len);
            let b = bytes(&r);
            r.complete(1, Ok(b));
        }
    }
    assert_eq!(rows, (0..16).collect::<Vec<_>>());
    // One contiguous run either way. The suffix adds bytes but saves no call.
    assert_eq!(spans, [128]);
}

#[test]
fn an_underestimated_page_waits_for_its_turn_to_borrow() {
    let bank = Memory::new(16);
    let file = |offset| {
        table(vec![Arc::new(ColumnPlan::array(
            4,
            DType::from(PType::U8),
            Span {
                object: 0,
                offset,
                len: 1,
            },
            |_| {
                let backing = ByteBuffer::copy_from(vec![0; 4096]);
                Ok(PrimitiveArray::new(
                    backing.slice(1..5),
                    vortex_array::validity::Validity::NonNullable,
                )
                .into_array())
            },
        ))])
    };
    let first = file(0);
    let emit = Path::project(first.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let plan = Plan::concat(first.dtype().clone(), vec![first, file(100)]).unwrap();
    let scan = scan::Scan::open(
        Arc::new(plan),
        Query {
            emit,
            rows: None,
            filter: None,
            ordered: true,
            wanted: Wanted::All,
        },
        Config {
            bank: Some(bank.clone()),
            workers: 2,
            reads: 2,
            ..config()
        },
    )
    .unwrap();
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    let mut active = reads(&scan);
    active.sort_by_key(|r| r.span().offset);
    assert_eq!(active.len(), 2);
    active.pop().unwrap().complete(2, Ok(vec![0].into()));
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    assert_eq!(bank.debt(), 0);
    assert!(bank.peak() <= 16);
    active.pop().unwrap().complete(3, Ok(vec![0].into()));
    for start in [0, 4] {
        let Progress::Output(batch) = advance(&mut worker).unwrap() else {
            panic!("missing output")
        };
        assert_eq!(batch.start, start);
    }
    assert!(matches!(advance(&mut worker), Ok(Progress::Done)));
    assert_eq!(scan.stats().reads, 2);
    assert_eq!(bank.drawn(), 0);
}

#[test]
fn grouped_pieces_publish_despite_an_outstanding_loan() {
    let bank = Memory::new(8);
    let plan = direct_plan();
    let key = vortex_expr::col("a").bind(plan.dtype()).unwrap();
    let emit = Emit::grouped_aggregate(vec![key], vec![AggRequest::row_count()]).unwrap();
    let scan = scan::Scan::open(
        plan,
        Query {
            emit,
            rows: None,
            filter: None,
            ordered: false,
            wanted: Wanted::All,
        },
        Config {
            bank: Some(bank.clone()),
            ..config()
        },
    )
    .unwrap();
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    let read = scan.next_read(1).unwrap();
    let other = direct(&bank, Arc::default());
    assert!(matches!(advance(&mut other.worker()), Ok(Progress::Idle)));
    let loan = other.next_read(2).unwrap();
    read.complete(3, Ok((0..8u8).collect::<Vec<_>>().into()));
    let mut groups = 0;
    loop {
        match advance(&mut worker).unwrap() {
            Progress::Output(batch) => groups += batch.array.len(),
            Progress::Done => break,
            _ => panic!("lost a parked piece"),
        }
    }
    assert_eq!(groups, 8);
    drop(loan);
    assert_eq!(scan.stats().reads, 1);
    assert_eq!(bank.drawn(), 0);
}

#[test]
fn an_extra_worker_can_claim_a_returned_seat_before_stepping() {
    let scan = paged(
        1,
        1,
        Wanted::All,
        Config {
            workers: 1,
            ..config()
        },
    );
    let holder = scan.worker();
    let mut late = scan.worker();
    assert!(late.seat().is_err());
    drop(holder);
    assert_eq!(late.seat().unwrap(), 0);
    assert_eq!(finish(&scan, &mut late).unwrap(), [0]);
}

#[test]
fn a_live_trailer_slice_lends_a_bridged_payload_until_its_last_owner_drops() {
    for keep in [false, true] {
        let byte = |offset| Span {
            object: 0,
            offset,
            len: 1,
        };
        let col = ColumnPlan::array(1, DType::from(PType::I64), byte(1), move |b| {
            assert_eq!(b[0], if keep { 42 } else { 0 });
            Ok(PrimitiveArray::from_iter([i64::from(b[0])]).into_array())
        });
        let plan = table(vec![Arc::new(col)]);
        let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
        let held = Arc::new(parking_lot::Mutex::new(None));
        let slice = held.clone();
        let root = crate::plan::Directory::plan(
            plan.dtype().clone(),
            vec![Cell::read((byte(0), byte(2)), move |(a, _)| {
                if keep {
                    *slice.lock() = Some(a.clone());
                }
                Ok(Step::Ready(plan.clone(), 0))
            })],
        );
        let bank = Memory::new(1 << 20);
        let scan = scan::Scan::open(
            Arc::new(root),
            Query {
                emit,
                rows: Some(RowSet::from_range(0..1)),
                filter: None,
                ordered: true,
                wanted: Wanted::All,
            },
            Config {
                bank: Some(bank.clone()),
                ..config()
            },
        )
        .unwrap();
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        let read = scan.next_read(0).unwrap();
        assert_eq!(read.span().len, 3);
        read.complete(0, Ok(vec![1, 42, 3].into()));
        assert_eq!(finish(&scan, &mut worker).unwrap(), [0]);
        assert_eq!(scan.stats().reads, if keep { 1 } else { 2 });
        assert_eq!(bank.drawn(), if keep { 3 } else { 0 });
        held.lock().take();
        assert_eq!(bank.drawn(), 0);
    }
}

/// Consume the original exposure and park the only other worker. The
/// producer can leave immediately after the transition under test.
fn parked_gate<R>(change: impl FnOnce(&Arc<Scheduler>) -> R) {
    let group = direct_plan();
    let plan = Arc::new(Plan::concat(group.dtype().clone(), vec![group.clone(); 3]).unwrap());
    let query = Query {
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        rows: None,
        filter: None,
        ordered: true,
        wanted: Wanted::All,
    };
    let rings = Arc::new(AtomicUsize::new(0));
    let seen = rings.clone();
    let cfg = Config {
        workers: 2,
        reads: 1,
        ring: Some(Arc::new(move |i| {
            seen.fetch_or(1 << i, Relaxed);
        })),
        ..config()
    };
    let state = Program::new(plan, query, cfg.session.clone())
        .unwrap()
        .drive(cfg, true)
        .unwrap();
    let root = state.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    let mut a = state.driver().unwrap();
    let mut b = state.driver().unwrap();
    assert!(matches!(
        a.worker.run_io(|op, _, _, _, after| {
            d.front.push((1, None, after.delay(op.clone(), 0)));
            Ok(())
        },),
        Poll::Ready(Ok(true))
    ));
    d.history.lock().insert(0, Arc::default());
    d.width.store(1, Release);
    assert!(matches!(state.step(&mut b, &|| 0).unwrap(), Progress::Idle));
    rings.store(0, Relaxed);
    let _keep_alive = change(d);
    assert_ne!(rings.load(Relaxed) & (1 << b.seat()), 0);
    assert!(d.schedule(true, None));
}

#[test]
fn admission_hears_a_refund_even_after_another_request_clears_blocked() {
    for refused in [false, true] {
        parked_gate(|d| {
            d.width.store(2, Release);
            let bank = &d.io.memory;
            let credit = bank.take(bank.capacity(), false, &d.io.wake).unwrap();
            if refused {
                d.io.blocked.store(true, Release);
                bank.take(1, false, &d.io.wake).err().unwrap().park();
                d.subscribe(vec![]);
            } else {
                assert!(!d.schedule(true, None));
            }
            drop(credit);
        });
    }
}

#[test]
fn a_pull_without_a_flight_reopens_the_frontier() {
    for blocked in [false, true] {
        parked_gate(|d| {
            let slot = Arc::new(Slot::new(0..1));
            let addr = scope::Address {
                span: Span {
                    object: 0,
                    offset: 0,
                    len: 2,
                },
                source: scope::Source::Number(0),
                shared: false,
            };
            d.subscribe(vec![(addr, slot.clone())]);
            let credit =
                d.io.memory
                    .take(d.io.memory.capacity() - 1, false, &d.io.wake)
                    .unwrap();
            d.history.lock().get(&0).unwrap().set((2, 0)).unwrap();
            assert!(!d.schedule(true, None));
            // The consumer can also leave after the seat has parked.
            let _live = blocked.then_some(slot);
            assert!(d.next_read(0, None).is_none());
            assert_eq!(d.io.blocked.load(Acquire), blocked);
            credit
        });
    }
}

#[test]
fn promoting_the_next_dependency_wakes_a_parked_seat() {
    parked_gate(|d| {
        d.history.lock().get(&0).unwrap().set((2, 0)).unwrap();
        d.promoted();
    });
}

#[test]
fn advancing_to_the_next_file_releases_a_description() {
    parked_gate(|d| {
        let (_, _, gate) = d.front.pop().unwrap();
        d.front.push((16, Some(2), gate));
        d.width.store(usize::MAX, Release);
        assert!(!d.schedule(true, None));
        d.advance(1, &|_, _, _, _| unreachable!());
    });
}

#[test]
fn a_cpu_handoff_rechecks_non_head_retirement_and_withdrawal() {
    for withdraw in [false, true] {
        parked_gate(|d| {
            d.width.store(2, Release);
            if withdraw {
                let slot = Arc::new(Slot::new(0..1));
                let addr = scope::Address {
                    span: Span {
                        object: 0,
                        offset: 0,
                        len: 1,
                    },
                    source: scope::Source::Number(0),
                    shared: false,
                };
                d.subscribe(vec![(addr, slot.clone())]);
                assert!(!d.schedule(true, None));
                d.cut(8, &mut vec![]);
                assert_eq!(d.io.count.load(Acquire), 0);
            } else {
                d.history.lock().insert(1, Arc::default());
                assert!(!d.schedule(true, None));
                d.retired(1);
            }
            d.settled();
        });
    }
}

#[test]
fn adjacent_inputs_only_split_for_exposed_transfer() {
    for (rate, reads) in [(250_000_000, 2), (1_000_000_000, 1)] {
        let mut cfg = config();
        cfg.link.latency_ns = 1;
        cfg.link.bytes_per_s = rate;
        let scan = paged(1, 2, Wanted::All, cfg);
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        let first = scan.next_read(1).unwrap();
        let data = bytes(&first);
        first.complete(2, Ok(data));
        assert_eq!(finish(&scan, &mut worker).unwrap(), [0, 1]);
        assert_eq!(scan.stats().reads, reads, "rate {rate}");
    }
}

#[test]
fn concurrent_parts_keep_their_handles_and_inherit_host_pins() -> VortexResult<()> {
    let live = Object {
        name: b"live".to_vec(),
        revision: vec![],
    };
    let pin = Object {
        name: b"pinned".to_vec(),
        revision: vec![1],
    };
    let part = || -> VortexResult<_> {
        let column = |object| {
            let span = Span {
                object,
                offset: 0,
                len: 1,
            };
            let cell = Cell::read(span, |b| Ok(Step::Ready(i64::from(b[0]), 8)))
                .keyed_range::<()>(span, 0);
            let col = ColumnPlan::array(1, DType::from(PType::I64), cell.clone(), |n| {
                Ok(PrimitiveArray::from_iter([*n]).into_array())
            });
            (Arc::new(col), cell)
        };
        let (a, first) = column(0);
        let (b, second) = column(1);
        let group = Arc::into_inner(table(vec![a, b])).unwrap();
        Ok(Arc::new(
            group
                .holding(&first)
                .holding(&second)
                .with_objects([(0, live.clone())])?,
        ))
    };
    let parts = vec![part()?, part()?];
    let dtype = parts[0].dtype().clone();
    let query = Query {
        emit: Path::project(&dtype, vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()])?,
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::All,
    };
    let pins = Arc::from([OnceLock::new(), OnceLock::from(Arc::new(pin.clone()))]);
    let mut config = config();
    config.objects = scan::Sources::Pinned(pins);
    let mut ctx = ExecutionCtx::new(config.session.clone());
    let scan = scan::Scan::open(Arc::new(Plan::concat(dtype, parts)?), query, config)?;
    let mut worker = scan.worker();
    let mut output = vec![];
    let mut n = 0;
    loop {
        match advance(&mut worker)? {
            Progress::Done => break,
            Progress::Output(b) => output.extend(values(&b.array, &mut ctx)),
            Progress::Idle => {
                for read in reads(&scan) {
                    let byte = if read.object() == Some(&pin) {
                        42
                    } else {
                        assert_eq!(read.object(), Some(&live));
                        n += 1;
                        n
                    };
                    read.complete(1, Ok(vec![byte].into()));
                }
            }
            Progress::Continue => unreachable!(),
        }
    }
    output.sort();
    assert_eq!(output, [vec![Some(1), Some(42)], vec![Some(2), Some(42)]]);
    Ok(())
}

#[test]
fn unpublished_advice_leaves_projection_reads_together() -> VortexResult<()> {
    let plan = table(vec![ints(0..4, &[4], 0), ints(4..8, &[4], 1)]);
    let filter = JoinFilter::default();
    let advice = filter.advice("a", plan.dtype())?;
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::Candidates(vec![advice]),
        emit: Path::project(
            plan.dtype(),
            vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
        )?,
    };
    let scan = scan::Scan::open(plan, query, config())?;
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker)?, Progress::Idle));
    let read = scan.next_read(1).unwrap();
    assert_eq!((read.span().offset, read.span().len), (0, 2));
    let mut keys = filter.build(2, 1024);
    keys.extend([0i64, 1].into_iter());
    keys.finish();
    let data = bytes(&read);
    read.complete(2, Ok(data));
    assert_eq!(finish(&scan, &mut worker)?, [0, 1]);
    assert_eq!(scan.stats().reads, 1);
    Ok(())
}

#[test]
fn a_key_with_a_resident_layout_can_still_need_a_read() -> VortexResult<()> {
    let key = ints(0..4, &[4], 0);
    let packed = ColumnPlan::packed(4, key.dtype().clone(), Cell::ready(key));
    let plan = table(vec![Arc::new(packed), ints(4..8, &[4], 10)]);
    let filter = JoinFilter::default();
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::Candidates(vec![filter.advice("a", plan.dtype())?]),
        emit: Path::project(
            plan.dtype(),
            vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
        )?,
    };
    let scan = scan::Scan::open(plan, query, config())?;
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker)?, Progress::Idle));
    let wave = reads(&scan);
    assert_eq!(wave.len(), 2);
    for read in wave {
        let data = bytes(&read);
        read.complete(2, Ok(data));
    }
    assert_eq!(finish(&scan, &mut worker)?, [0, 1, 2, 3]);
    Ok(())
}

#[test]
fn one_stretch_can_supply_the_first_batch_to_every_worker() -> VortexResult<()> {
    let plan = table(vec![ints(0..16, &[4, 8, 12, 16], 0)]);
    let filter = JoinFilter::default();
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::Candidates(vec![filter.advice("a", plan.dtype())?]),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
    };
    let cfg = Config {
        workers: 2,
        batch_rows: 2,
        ..config()
    };
    let scan = scan::Scan::open(plan, query, cfg)?;
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker)?, Progress::Idle));
    let first = scan.next_read(1).unwrap();
    assert_eq!((first.span().offset, first.span().len), (0, 1));
    assert!(scan.next_read(1).is_none());
    let data = bytes(&first);
    first.complete(2, Ok(data));
    // No advice arrives. Settling the projection opens the next flight.
    let mut rows = vec![];
    while let Progress::Output(batch) = advance(&mut worker)? {
        rows.extend(batch.positions());
    }
    let next = reads(&scan);
    assert!(
        next.iter()
            .any(|r| r.span().offset + u64::from(r.span().len) > 16)
    );
    for read in next {
        let data = bytes(&read);
        read.complete(3, Ok(data));
    }
    rows.extend(finish(&scan, &mut worker)?);
    rows.sort_unstable();
    assert_eq!(rows, (0..16).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn published_advice_keeps_workers_busy_even_without_output() -> VortexResult<()> {
    let ends: Vec<_> = (1..=16).map(|i| i * 1000).collect();
    let plan = table(vec![
        ints((0..1000).cycle().take(16000), &ends, 0),
        ints(0..16000, &ends, 10_000_000),
    ]);
    for (reject, ordered) in [(true, false), (false, false), (false, true)] {
        let filter = JoinFilter::default();
        let mut keys = filter.build(1000, 65536);
        // The exact test leaves one row per strip, which the join rejects.
        // In the other scan the join alone accepts every row.
        let (column, exact) = if reject {
            keys.extend([999_999i64].into_iter());
            let eq = vortex_expr::eq(vortex_expr::col("a"), vortex_expr::lit(0i64));
            ("b", Some(eq.bind(plan.dtype())?))
        } else {
            keys.extend(0..1000i64);
            ("a", None)
        };
        keys.finish();
        let query = Query {
            rows: None,
            filter: exact,
            ordered,
            wanted: Wanted::Candidates(vec![filter.advice(column, plan.dtype())?]),
            emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
        };
        let cfg = Config {
            batch_rows: 64,
            ..config()
        };
        let workers = cfg.workers;
        let scan = scan::Scan::open(plan.clone(), query, cfg)?;
        let mut worker = scan.worker();
        let mut waves = vec![];
        let mut rows = vec![];
        loop {
            match advance(&mut worker)? {
                Progress::Idle => {
                    let wave = reads(&scan);
                    assert!(!wave.is_empty());
                    waves.push(wave.len());
                    for read in wave {
                        let data = bytes(&read);
                        read.complete(2, Ok(data));
                    }
                }
                Progress::Output(batch) => rows.extend(batch.positions()),
                Progress::Done => break,
                Progress::Continue => unreachable!(),
            }
        }
        assert!(waves[0] >= workers, "{waves:?}");
        assert!(waves[1..].iter().any(|&n| n >= workers), "{waves:?}");
        rows.sort_unstable();
        let count = if reject { 0 } else { plan.rows() };
        assert_eq!(rows, (0..count).collect::<Vec<_>>());
    }
    Ok(())
}

#[test]
fn an_available_key_can_spare_the_payload() -> VortexResult<()> {
    let resident = || ColumnPlan::resident(PrimitiveArray::from_iter(0..4i64).into_array());
    let key = Arc::try_unwrap(ints([2; 4], &[4], 0)).ok().unwrap();
    let zones = ZoneTable::from_zones(
        key.dtype().clone(),
        [4].into(),
        &[Zone::from_constant(&2i64.into(), 4)],
        &mut ExecutionCtx::new(crate::session::new_scan_session()),
    )?;
    let proven = Arc::new(key.with_evidence(Evidence::zones(Cell::ready(zones))));
    // Publish after the exact test has decoded its input. The key
    // either shares that input or is known from a constant zone.
    for (key, input) in [(resident(), "a"), (proven, "c")] {
        let plan = table(vec![key, ints(0..4, &[4], 100), resident()]);
        let filter = JoinFilter::default();
        let exact = vortex_expr::gt_eq(vortex_expr::col(input), vortex_expr::lit(0i64));
        let query = Query {
            rows: None,
            filter: Some(exact.bind(plan.dtype())?),
            ordered: false,
            wanted: Wanted::Candidates(vec![filter.advice("a", plan.dtype())?]),
            emit: Path::project(
                plan.dtype(),
                vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
            )?,
        };
        let scan = scan::Scan::open(plan, query, config())?;
        let mut worker = scan.worker();
        while scan.stats().pages_decoded == 0 {
            assert!(matches!(worker.step(|| 1)?, Progress::Continue));
        }
        filter.build(4, 1024).finish();
        assert!(matches!(advance(&mut worker)?, Progress::Done));
        assert_eq!(scan.stats().late_rejections, 4);
        assert!(reads(&scan).is_empty());
    }
    Ok(())
}

#[test]
fn an_ordered_aggregate_has_no_independent_projection_batches() -> VortexResult<()> {
    let plan = table(vec![ints(0..16, &[4, 8, 12, 16], 0)]);
    let filter = JoinFilter::default();
    let key = vortex_expr::col("a").bind(plan.dtype())?;
    let query = Query {
        rows: None,
        filter: None,
        ordered: true,
        wanted: Wanted::Candidates(vec![filter.advice("a", plan.dtype())?]),
        emit: Emit::grouped_aggregate(vec![key], vec![AggRequest::row_count()])?,
    };
    let cfg = Config {
        workers: 2,
        batch_rows: 2,
        ..config()
    };
    let scan = scan::Scan::open(plan, query, cfg)?;
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker)?, Progress::Idle));
    assert!(reads(&scan).len() >= 2);
    Ok(())
}
