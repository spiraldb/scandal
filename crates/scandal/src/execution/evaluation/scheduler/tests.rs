use super::*;
use crate::condition::{Advice, InclusiveUpper, Zone};
use crate::execution::Object;
use crate::execution::evaluation::tests::{case, values};
use crate::fields::Path;
use crate::plan::{AggRequest, Emit, FieldOrdinal, SumWidth};
use crate::plan::{Cell, Children, FloatOrder, Order, SortDirection, SortKey, Step};
use crate::plan::{Count, Directory, IntegerSum};
use crate::scan::{self, Wanted};
use crate::tests::work::ZONES;
use std::sync::atomic::AtomicI64;
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_functions::expr::dynamic;
thread_local!(pub(super) static DROP_HISTOGRAM: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });
thread_local!(pub(super) static LATE_REJECT: std::cell::Cell<Option<Range<u64>>> = const { std::cell::Cell::new(None) });
thread_local!(pub(super) static MAP_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });
thread_local!(pub(super) static PREPARED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });
thread_local!(pub(super) static FULL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });
mod advice;
mod having;
mod index;
mod parking;
mod proof;
mod pull;
mod topn;

fn top(root: &DType, name: &'static str, descending: bool, limit: u64) -> Wanted {
    Wanted::TopN(scan::TopN {
        keys: vec![scan::OrderKey {
            expr: vortex_expr::col(name).bind(root).unwrap(),
            descending,
            nulls_first: false,
        }],
        float_order: FloatOrder::TotalOrder,
        limit,
        offset: 0,
        complete: true,
    })
}

use vortex_array::{
    IntoArray,
    arrays::PrimitiveArray,
    dtype::{DType, Nullability::NonNullable, PType, StructFields},
};

#[test]
fn one_poller_sleeps_for_joined_read_and_shares_its_failure() {
    for fault in ["", "file unavailable", "bad payload"] {
        let dtype = DType::Primitive(PType::I64, NonNullable);
        let root = DType::Struct(
            StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
            NonNullable,
        );
        let fields = (0..2)
            .map(|i| {
                Arc::new(Plan::array(
                    4,
                    dtype.clone(),
                    Span {
                        object: 0,
                        offset: i,
                        len: 1,
                    },
                    move |_| {
                        if fault == "bad payload" {
                            return Err(vortex_err!("bad payload"));
                        }
                        Ok(PrimitiveArray::from_iter(0..4i64).into_array())
                    },
                ))
            })
            .collect();
        let plan = Arc::new(Plan::group(4, root.clone(), Children::resident(fields)).unwrap());
        let query = Query {
            rows: None,
            filter: None,
            ordered: false,
            wanted: Wanted::All,
            emit: Path::project(&root, vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()])
                .unwrap(),
        };
        let bells = Arc::new(AtomicUsize::new(0));
        let ring = bells.clone();
        let config = Config {
            memory: 1024,
            reads: 8,
            workers: 128,
            objects: vec![Object {
                name: vec![1],
                revision: vec![0],
            }]
            .into(),
            notify: Arc::new(move || {
                ring.fetch_add(1, Relaxed);
            }),
            ..Config::new(crate::session::new_scan_session())
        };
        let scan = scan::Scan::open(plan, query, config).unwrap();
        let mut worker = scan.worker();
        let mut step = || loop {
            match worker.step(|| 0) {
                Ok(Progress::Continue) => (),
                other => return other,
            }
        };
        assert!(matches!(step(), Ok(Progress::Idle)));
        let mut reads = reads(&scan);
        assert_eq!(reads.len(), 1);
        let read = reads.pop().unwrap();
        assert_eq!((read.span().offset, read.span().len), (0, 2));
        let before = bells.load(Relaxed);
        let result = if fault == "file unavailable" {
            Err(vortex_err!("file unavailable"))
        } else {
            Ok(vec![0, 1].into())
        };
        read.complete(2, result);
        assert!(bells.load(Relaxed) > before);
        if fault.is_empty() {
            let mut rows = vec![];
            loop {
                match step().unwrap() {
                    Progress::Output(b) => rows.extend(b.positions()),
                    Progress::Done => break,
                    _ => panic!("joined read already landed"),
                }
            }
            rows.sort_unstable();
            assert_eq!(rows, [0, 1, 2, 3]);
        } else {
            assert!(matches!(step(),Err(e) if e.to_string().contains(fault)));
            scan.cancel(vortex_err!("host abandoning after first failure"));
            assert!(matches!(scan.worker().step(||0),Err(e) if e.to_string().contains(fault)));
        }
    }
}

#[test]
fn reverse_landings_cannot_reorder_unequal_pages() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
        NonNullable,
    );
    let field = |ends: [u64; 3], base: u64| {
        let mut start = 0;
        let pages = ends
            .into_iter()
            .map(|end| {
                let begin = std::mem::replace(&mut start, end);
                Arc::new(Plan::array(
                    end - begin,
                    dtype.clone(),
                    Span {
                        object: 0,
                        offset: base + begin * 1000,
                        len: 1,
                    },
                    move |_| Ok(PrimitiveArray::from_iter(begin as i64..end as i64).into_array()),
                ))
            })
            .collect();
        Arc::new(ColumnPlan::concat(dtype.clone(), pages).unwrap())
    };
    let fields = vec![field([3, 7, 12], 0), field([5, 9, 12], 100000)];
    let plan = Arc::new(Plan::group(12, root.clone(), Children::resident(fields)).unwrap());
    let query = Query {
        rows: None,
        filter: None,
        ordered: true,
        wanted: Wanted::All,
        emit: Path::project(&root, vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()]).unwrap(),
    };
    let config = Config {
        memory: 1024,
        reads: 8,
        workers: 8,
        objects: vec![Object {
            name: vec![1],
            revision: vec![0],
        }]
        .into(),
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(plan, query, config).unwrap();
    let mut worker = scan.worker();
    let mut ranges = vec![];
    let mut pending = vec![];
    loop {
        match worker.step(|| 0).unwrap() {
            Progress::Continue => (),
            Progress::Idle => {
                pending.extend(reads(&scan));
                pending.sort_by_key(|r| r.span().offset);
                pending.pop().unwrap().complete(2, Ok(vec![0].into()));
            }
            Progress::Output(batch) => {
                assert_eq!(batch.sequence, ranges.len() as u64);
                ranges.push(batch.rows.bounds().unwrap());
            }
            Progress::Done => break,
        }
    }
    // Both columns cross the five-row planning grid.
    assert_eq!(ranges, [0..3, 3..7, 7..12]);
}

#[test]
fn limit_closes_crossing_pages_without_visiting_the_suffix() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
        NonNullable,
    );
    let field = |end| {
        Arc::new(
            ColumnPlan::lazy(dtype.clone(), [end, 12].into(), move |i| {
                assert_eq!(i, 0, "opened a page beyond the prefix");
                Ok(ColumnPlan::resident(
                    PrimitiveArray::from_iter(0..end as i64).into_array(),
                ))
            })
            .unwrap(),
        )
    };
    let fields = vec![field(4), field(9)];
    let first = Arc::new(Plan::group(12, root.clone(), Children::resident(fields)).unwrap());
    let plan = Arc::new(
        Plan::lazy(root.clone(), [12, 24].into(), move |i| {
            assert_eq!(i, 0, "planned the second file");
            Ok(first.clone())
        })
        .unwrap(),
    );
    let query = Query {
        rows: None,
        filter: Some(
            vortex_expr::lt(vortex_expr::col("x"), vortex_expr::lit(4i64))
                .bind(&root)
                .unwrap(),
        ),
        ordered: false,
        wanted: Wanted::First(2),
        emit: Path::project(&root, vec![FieldOrdinal(1).into(), FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        memory: 1024,
        reads: 8,
        workers: 32,
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(plan, query, config).unwrap();
    let mut worker = scan.worker();
    let mut out = vec![];
    loop {
        match worker.step(|| 0).unwrap() {
            Progress::Continue => (),
            Progress::Output(batch) => out.extend(batch.positions()),
            Progress::Done => break,
            _ => panic!("stalled"),
        }
    }
    assert_eq!(out, [0, 1]);
    assert_eq!(scan.stats().max_pages_per_column, 1);
}

#[test]
fn bound_between_decodes_tightens_settled_rows() {
    check_late_bounds(&[0]);
}

#[test]
fn either_bound_on_the_same_column_can_be_tighter() {
    check_late_bounds(&[5, 0]);
    check_late_bounds(&[0, 5]);
}

fn check_late_bounds(offsets: &[i64]) {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
        NonNullable,
    );
    let bound = Arc::new(AtomicI64::new(-1));
    let hints = offsets
        .iter()
        .map(|&offset| {
            let read = bound.clone();
            let expr = dynamic(
                CompareOperator::Lt,
                move || {
                    let value = read.load(Relaxed);
                    (value >= 0).then(|| (value + offset).into())
                },
                dtype.clone(),
                true,
                vortex_expr::col("x"),
            );
            Advice::new(expr.bind(&root).unwrap()).unwrap()
        })
        .collect();
    let field = ColumnPlan::resident(PrimitiveArray::from_iter(0..12i64).into_array());
    let plan = Arc::new(
        Plan::group(
            12,
            root.clone(),
            Children::resident(vec![field.clone(), field]),
        )
        .unwrap(),
    );
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::Candidates(hints),
        emit: Path::project(&root, vec![FieldOrdinal(1).into(), FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        workers: 1,
        memory: 1024,
        reads: 1,
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(plan, query, config).unwrap();
    let mut worker = scan.worker();
    let mut out = vec![];
    loop {
        match worker.step(|| 0).unwrap() {
            Progress::Continue => {
                // Both projected columns are eligible only after settlement.
                if scan.stats().pages_decoded == 1 {
                    bound.store(3, Relaxed)
                }
            }
            Progress::Output(batch) => out.extend(batch.positions()),
            Progress::Done => break,
            _ => panic!("stalled"),
        }
    }
    assert_eq!(out, [0, 1, 2]);
    assert_eq!(scan.stats().late_rejections, 9);
    if offsets.len() == 1 {
        assert_eq!(scan.stats().late_tests, [12, 0]);
    }
    assert_eq!(scan.stats().rows_decoded, [12, 3]);
}

#[test]
fn generated_cases_on_workers() {
    check_cases(false)
}

#[test]
fn generated_unnest() {
    check_cases(true)
}

fn check_cases(expand: bool) {
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(64, |s| s.parse().unwrap());
    let session = crate::session::new_scan_session();
    let first = std::env::var("SCANDAL_SEED").map_or(0usize, |s| s.parse().unwrap());
    'seeds: for seed in first..first + cases {
        let mut state = seed as u64 + 1;
        let mut pick = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) % n
        };
        let slots = 1 + pick(4) as usize;
        let workers = [1, 2, 8, 128][seed % 4];
        let ordered = seed % 3 != 0;
        if !expand && seed % 5 == 0 {
            check_crossing(2 + seed as u64 % 4, workers, slots).unwrap();
        }
        let case = case(seed, expand, &mut pick);
        // Cut inside a passing list, exactly before a possible failure, or after it.
        let limit = if expand {
            let n = case.rows.len() as u64;
            [pick(n + 1), n, n + 1, u64::MAX][pick(4) as usize]
        } else if seed % 5 < 3 {
            pick(case.n + 1)
        } else {
            u64::MAX
        };
        let wanted = if limit == u64::MAX {
            Wanted::All
        } else {
            Wanted::First(limit)
        };
        let query = Query {
            rows: case.given,
            filter: Some(case.filter),
            ordered,
            wanted,
            emit: case.emit,
        };
        let config = Config {
            memory: 1024,
            reads: slots,
            workers,
            objects: (0..2)
                .map(|i| Object {
                    name: vec![i],
                    revision: vec![],
                })
                .collect(),
            ..Config::new(session.clone())
        };
        let scan = scan::Scan::open(case.plan, query, config).unwrap();
        let mut pollers: Vec<_> = (0..workers).map(|_| scan.worker()).collect();
        let mut pending = vec![];
        let mut out = vec![];
        let mut ctx = ExecutionCtx::new(session.clone());
        for turn in 1..10000 {
            let seat = if seed % 2 == 0 {
                0
            } else {
                pick(workers as u64) as usize
            };
            let step = pollers[seat].step(|| turn);
            // The failure counts unless the rows before it are all that is wanted.
            let step = match step {
                Err(_) if case.fails.is_some() && (case.rows.len() as u64) < limit => {
                    continue 'seeds;
                }
                step => step.unwrap(),
            };
            pending.extend(reads(&scan).into_iter().map(|r| (r.speculative(), r)));
            assert!(pending.len() <= slots);
            let idle = matches!(step, Progress::Idle);
            match step {
                Progress::Idle | Progress::Continue => (),
                Progress::Output(batch) => {
                    let positions = batch.positions();
                    assert_eq!(positions.len(), batch.array.len());
                    out.extend(positions.into_iter().zip(values(&batch.array, &mut ctx)));
                }
                Progress::Done => break,
            }
            if idle || (!pending.is_empty() && pick(2) == 0) {
                assert!(!pending.is_empty(), "no work at seed {seed}");
                let (_, read) = pending.swap_remove(pick(pending.len() as u64) as usize);
                let len = read.span().len as usize;
                read.complete(turn, Ok(vec![0; len].into()));
            }
            assert!(turn < 9999, "seed {seed}");
        }
        // Only speculative reads can outlive the last decision (seed 13).
        for (speculative, read) in pending {
            assert!(speculative, "required read left at seed {seed}");
            let len = read.span().len as usize;
            read.complete(10000, Ok(vec![0; len].into()));
            assert!(matches!(pollers[0].step(|| 10001), Ok(Progress::Done)));
        }
        assert!(
            case.fails.is_none() || case.rows.len() as u64 >= limit,
            "no failure at seed {seed}"
        );
        let mut expected: Vec<_> = case.rows.into_iter().take(limit as usize).collect();
        if !ordered {
            out.sort_unstable();
            expected.sort_unstable()
        }
        assert_eq!(out, expected, "seed {seed}");
    }
}

#[test]
fn one_worker_reads_no_future_file_ends_and_folds_all_files() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let request =
        AggRequest::top_field(&root, FieldOrdinal(0), IntegerSum.bind(SumWidth::Wide)).unwrap();
    let next = Arc::new(AtomicUsize::new(0));
    let planned = next.clone();
    let schema = root.clone();
    let ends = (1..=100).map(|i| i * 3).collect();
    let plan = Plan::lazy(root, ends, move |file| {
        assert_eq!(
            planned.load(Relaxed),
            file,
            "planned ahead of a full scheduler"
        );
        let start = file as i64 * 3;
        let column = Plan::array(
            3,
            dtype.clone(),
            Span {
                object: 0,
                offset: file as u64,
                len: 1,
            },
            move |_| Ok(PrimitiveArray::from_iter(start..start + 3).into_array()),
        );
        Ok(Arc::new(Plan::group(
            3,
            schema.clone(),
            Children::resident(vec![Arc::new(column)]),
        )?))
    })
    .unwrap();
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::All,
        emit: Emit::scalar_aggregate(vec![request]),
    };
    let config = Config {
        workers: 1,
        memory: 1024,
        reads: 1,
        objects: vec![Object {
            name: vec![0],
            revision: vec![],
        }]
        .into(),
        ..Config::new(crate::session::new_scan_session())
    };
    let mut ctx = ExecutionCtx::new(config.session.clone());
    let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
    assert_eq!(scan.stats().files_visited, 0);
    let mut worker = scan.worker();
    let mut partials = vec![];
    loop {
        match worker.step(|| 0).unwrap() {
            Progress::Continue => (),
            Progress::Idle => {
                let mut jobs = reads(&scan);
                let job = jobs.pop().unwrap();
                let file = next.fetch_add(1, Relaxed) as u64;
                assert_eq!((job.span().offset, job.span().len), (file, 1));
                assert_eq!(scan.stats().files_visited, file + 1);
                job.complete(2, Ok(vec![0].into()));
            }
            Progress::Output(batch) => {
                let state = crate::execution::evaluation::tests::partial(&batch.array, 0, &mut ctx)
                    .unwrap();
                partials.push(IntegerSum::wide_value(&state).unwrap().unwrap());
            }
            Progress::Done => break,
        }
    }
    assert_eq!(next.load(Relaxed), 100);
    assert_eq!(partials, [44850]);
}

/// The same physical ends and the same limit. Only the first test page
/// can tell whether the second is required. The output covers both.
#[test]
fn one_hit_short_on_a_crossing_page() {
    for first in [2, 1] {
        let dtype = DType::Primitive(PType::I64, NonNullable);
        let root = DType::Struct(
            StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
            NonNullable,
        );
        let x = ColumnPlan::lazy(dtype, [4, 8].into(), move |i| {
            assert!(i == 0 || first == 1, "opened an unnecessary test page");
            let values = if i == 0 {
                [0i64, 2 - first, 1, 1]
            } else {
                [0, 1, 1, 1]
            };
            Ok(ColumnPlan::resident(
                PrimitiveArray::from_iter(values).into_array(),
            ))
        })
        .unwrap();
        let y = ColumnPlan::resident(PrimitiveArray::from_iter(0..8i64).into_array());
        let plan = Plan::group(8, root.clone(), Children::resident(vec![Arc::new(x), y])).unwrap();
        let query = Query {
            rows: None,
            ordered: true,
            wanted: Wanted::First(2),
            filter: Some(
                vortex_expr::lt(vortex_expr::col("x"), vortex_expr::lit(1i64))
                    .bind(&root)
                    .unwrap(),
            ),
            emit: Path::project(&root, vec![FieldOrdinal(1).into()]).unwrap(),
        };
        let config = Config {
            workers: 1,
            memory: 1024,
            reads: 1,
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
                _ => panic!("no landing can enable the next stretch"),
            }
        }
        assert_eq!(out, [0, if first == 2 { 1 } else { 4 }]);
    }
}

/// All that the scan hands out now.
fn reads(scan: &scan::Scan) -> Vec<scan::Read> {
    std::iter::from_fn(|| scan.next_read(1)).collect()
}

fn small(memory: usize, reads: usize, bells: Arc<AtomicUsize>, sizes: &[u64]) -> scan::Scan {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let files = sizes
        .iter()
        .enumerate()
        .map(|(i, &n)| {
            let field = Plan::array(
                n,
                dtype.clone(),
                Span {
                    object: 0,
                    offset: i as u64 * 100,
                    len: 1,
                },
                move |_| Ok(PrimitiveArray::from_iter(0..n as i64).into_array()),
            );
            Arc::new(
                Plan::group(n, root.clone(), Children::resident(vec![Arc::new(field)])).unwrap(),
            )
        })
        .collect();
    let plan = Plan::concat(root.clone(), files).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        ordered: true,
        wanted: Wanted::All,
        emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        workers: 2,
        memory,
        reads,
        objects: vec![Object {
            name: vec![1],
            revision: vec![],
        }]
        .into(),
        notify: Arc::new(move || {
            bells.fetch_add(1, Relaxed);
        }),
        ..Config::new(crate::session::new_scan_session())
    };
    scan::Scan::open(Arc::new(plan), query, config).unwrap()
}

fn advance(worker: &mut scan::Worker) -> VortexResult<Progress> {
    for turn in 1..100 {
        match worker.step(|| turn)? {
            Progress::Continue => (),
            other => return Ok(other),
        }
    }
    panic!("refused work spun")
}

#[test]
fn metadata_counts_consider_only_live_rows_in_directory_slots() {
    for second in [Count::new(3), Count::unknown(Directory::STRIDE)] {
        let dtype = DType::Struct(StructFields::empty(), NonNullable);
        let file = Arc::new(Plan::group(3, dtype.clone(), Children::resident(vec![])).unwrap());
        let plan = Directory::lazy(dtype, 2, move |i| {
            assert_eq!(second.exact(), None, "opened a counted directory");
            if i == 0 {
                return Cell::read(Vec::<Span>::new(), |_| panic!("read a counted footer"));
            }
            Cell::ready(file.clone())
        })
        .with_counts(vec![Count::new(3).deleting(1, 1), second])
        .unwrap();
        let query = Query {
            rows: None,
            filter: None,
            ordered: false,
            wanted: Wanted::All,
            emit: Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        };
        let config = Config::new(crate::session::new_scan_session());
        let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
        let mut worker = scan.worker();
        loop {
            match advance(&mut worker).unwrap() {
                Progress::Output(_) => {}
                Progress::Done => break,
                _ => panic!("count needed a read"),
            }
        }
        assert_eq!(scan.stats().rows_considered, 5);
    }
}

#[test]
fn empty_files_before_between_and_after() {
    for sizes in [&[0, 4, 0, 3, 0][..], &[0], &[]] {
        let scan = small(1024, 2, Arc::default(), sizes);
        let mut worker = scan.worker();
        let mut rows = vec![];
        loop {
            match advance(&mut worker).unwrap() {
                Progress::Output(b) => rows.extend(b.positions()),
                Progress::Done => break,
                _ => {
                    for read in reads(&scan) {
                        read.complete(3, Ok(vec![0].into()))
                    }
                }
            }
        }
        assert_eq!(rows, (0..sizes.iter().sum()).collect::<Vec<u64>>());
    }
}

#[test]
fn ordered_assembly_does_not_wait_for_the_first_read() {
    let scan = small(1 << 20, 2, Arc::default(), &[4, 7]);
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    let mut pending = reads(&scan);
    pending.sort_by_key(|r| r.span().offset);
    assert_eq!(pending.len(), 2);
    pending.pop().unwrap().complete(3, Ok(vec![0].into()));

    // The second file can finish assembly but its output still owns the bytes.
    let time = std::cell::Cell::new(4);
    let now = || time.replace(time.get() + 1);
    loop {
        match worker.step(now).unwrap() {
            Progress::Continue => (),
            Progress::Idle => break,
            _ => panic!("passed the missing prefix"),
        }
    }
    assert!(scan.stats().aggregate_work[3] > 0);
    assert!(scan.drawn() >= 7 * size_of::<i64>());

    pending.pop().unwrap().complete(now(), Ok(vec![0].into()));
    let mut rows = vec![];
    let mut sequence = 0;
    loop {
        match worker.step(now).unwrap() {
            Progress::Continue => (),
            Progress::Output(batch) => {
                assert_eq!(batch.sequence, sequence);
                sequence += 1;
                rows.extend(batch.positions());
            }
            Progress::Done => break,
            Progress::Idle => panic!("both reads landed"),
        }
    }
    assert_eq!(rows, (0..11).collect::<Vec<_>>());
    assert_eq!(scan.drawn(), 0);
}

#[test]
fn retained_after_landing_and_oversized_handoff_runs_alone() {
    let bells = Arc::new(AtomicUsize::new(0));
    let scan = small(16, 2, bells.clone(), &[4, 4, 4]);
    let mut a = scan.worker();
    assert!(matches!(advance(&mut a), Ok(Progress::Idle)));
    for read in reads(&scan) {
        read.complete(3, Ok(vec![0].into()));
    }
    assert_eq!(scan.drawn(), 2);
    assert!(reads(&scan).is_empty());
    assert!(matches!(advance(&mut a), Ok(Progress::Output(_))));
    assert!(matches!(advance(&mut a), Ok(Progress::Output(_))));
    assert!(scan.stats().peak_bytes >= 32);
    assert!(matches!(advance(&mut a), Ok(Progress::Idle)));
    reads(&scan).pop().unwrap().complete(5, Ok(vec![0].into()));
    assert!(matches!(advance(&mut a), Ok(Progress::Output(_))));
    assert_eq!(scan.drawn(), 0);
}

#[test]
fn restart_after_pending() {
    let scan = small(1024, 1, Arc::default(), &[4]);
    assert!(matches!(advance(&mut scan.worker()), Ok(Progress::Idle)));
    let mut replacement = scan.worker();
    reads(&scan).pop().unwrap().complete(3, Ok(vec![0].into()));
    assert!(
        matches!(advance(&mut replacement),Ok(Progress::Output(b)) if b.positions()==[0,1,2,3])
    );
    assert!(matches!(advance(&mut replacement), Ok(Progress::Done)));
}

#[test]
fn a_resident_key_can_suppress_the_payload_read_before_settlement() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
        NonNullable,
    );
    let bound = Arc::new(AtomicI64::new(-1));
    let read = bound.clone();
    let expr = dynamic(
        CompareOperator::Lt,
        move || {
            let value = read.load(Relaxed);
            (value >= 0).then(|| value.into())
        },
        dtype.clone(),
        true,
        vortex_expr::col("x"),
    );
    let advice = Advice::new(expr.bind(&root).unwrap()).unwrap();
    let x = ColumnPlan::resident(PrimitiveArray::from_iter(0..4i64).into_array());
    let y = Arc::new(Plan::array(
        4,
        dtype,
        Span {
            object: 0,
            offset: 0,
            len: 1,
        },
        |_| panic!("payload"),
    ));
    let plan = Plan::group(4, root.clone(), Children::resident(vec![x, y])).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::Candidates(vec![advice]),
        emit: Path::project(&root, vec![FieldOrdinal(1).into(), FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        workers: 1,
        objects: vec![Object {
            name: vec![1],
            revision: vec![],
        }]
        .into(),
        memory: 1024,
        reads: 1,
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
    let mut worker = scan.worker();
    while matches!(worker.step(|| 0).unwrap(), Progress::Continue) {
        if scan.stats().pages_decoded == 1 {
            bound.store(0, Relaxed)
        }
    }
    assert_eq!(scan.stats().late_rejections, 4);
    assert_eq!(scan.stats().reads, 0);
}

#[test]
fn crossing_projections_progress_without_credit_or_advice() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
        NonNullable,
    );
    let expr = dynamic(
        CompareOperator::Lt,
        || None,
        dtype.clone(),
        true,
        vortex_expr::col("x"),
    );
    let advice = Advice::new(expr.bind(&root).unwrap()).unwrap();
    let pieces = |base: u64, ends: &[i64]| {
        let mut start = 0;
        let chunks = ends
            .iter()
            .map(|&end| {
                let from = std::mem::replace(&mut start, end);
                let span = Span {
                    object: 0,
                    offset: base + from as u64,
                    len: (end - from) as u32,
                };
                Arc::new(ColumnPlan::array(
                    (end - from) as u64,
                    dtype.clone(),
                    span,
                    move |_| Ok(PrimitiveArray::from_iter(from..end).into_array()),
                ))
            })
            .collect();
        Arc::new(ColumnPlan::concat(dtype.clone(), chunks).unwrap())
    };
    // The payload at 0..5 spans two decisions. Its second user shares
    // the key at 4..9 with a third. The head can proceed without that key.
    let fields = Children::resident(vec![pieces(0, &[4, 9, 12]), pieces(12, &[5, 12])]);
    let plan = Plan::group(12, root.clone(), fields).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        ordered: true,
        wanted: Wanted::Candidates(vec![advice]),
        emit: Path::project(&root, vec![FieldOrdinal(1).into(), FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        workers: 1,
        memory: 1,
        reads: 1,
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
    let mut worker = scan.worker();
    let mut positions = vec![];
    loop {
        match advance(&mut worker).unwrap() {
            Progress::Output(batch) => positions.extend(batch.positions()),
            Progress::Done => break,
            Progress::Idle => {
                let read = scan.next_read(2).expect("head held back");
                let n = read.span().len;
                assert!(n <= 7);
                read.complete(3, Ok(vec![0; n as usize].into()));
            }
            _ => unreachable!(),
        }
    }
    assert_eq!(positions, (0..12).collect::<Vec<_>>());
}

#[test]
fn reversed_footer_waves_cross_empty_slots_and_finish_a_prefix() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let step = crate::plan::Directory::STRIDE;
    for (limit, selection, test) in [
        (None, None, false),
        (Some(3), None, false),
        (None, Some(3 * step + 1), false),
        (None, None, true),
    ] {
        let files = [0, 2, 0, 2, 0]
            .into_iter()
            .enumerate()
            .map(|(i, n)| {
                let span = move |part| Span {
                    object: 0,
                    offset: 100 * i as u64 + part,
                    len: 1,
                };
                let field = Plan::array(n, dtype.clone(), span(0), move |_| {
                    Ok(PrimitiveArray::from_iter(0..n as i64).into_array())
                });
                let child = Arc::new(
                    Plan::group(n, root.clone(), Children::resident(vec![Arc::new(field)]))
                        .unwrap(),
                );
                crate::plan::Cell::read((span(2), None::<Span>), move |(_, more)| {
                    if more.is_none() {
                        return Ok(Step::More(span(1)));
                    }
                    Ok(Step::Ready(child.clone(), 0))
                })
            })
            .collect();
        let plan = crate::plan::Directory::plan(root.clone(), files);
        let filter = test.then(|| {
            vortex_expr::lt(vortex_expr::col("x"), vortex_expr::lit(2i64))
                .bind(&root)
                .unwrap()
        });
        let query = Query {
            rows: selection.map(|x| RowSet::from_range(x..x + 1)),
            filter,
            ordered: true,
            wanted: limit.map_or(Wanted::All, Wanted::First),
            emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
        };
        let config = Config {
            workers: 2,
            memory: 1024,
            reads: 4,
            objects: vec![Object {
                name: vec![1],
                revision: vec![],
            }]
            .into(),
            ..Config::new(crate::session::new_scan_session())
        };
        let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
        let mut worker = scan.worker();
        let mut rows = vec![];
        let mut peak = 0;
        loop {
            match advance(&mut worker).unwrap() {
                Progress::Output(b) => rows.extend(b.positions()),
                Progress::Done => break,
                Progress::Idle => {
                    let wave = reads(&scan);
                    assert!(!wave.is_empty());
                    peak = peak.max(wave.len());
                    for job in wave.into_iter().rev() {
                        let len = job.span().len;
                        job.complete(3, Ok(vec![0; len as usize].into()));
                    }
                }
                _ => unreachable!(),
            }
        }
        if let Some(pos) = selection {
            assert_eq!(rows, [pos]);
            assert_eq!(scan.stats().reads, 3);
            continue;
        }
        if limit.is_none() {
            assert!(peak > 1)
        }
        assert_eq!(
            rows,
            [step, step + 1, 3 * step, 3 * step + 1][..limit.unwrap_or(4) as usize]
        );
    }
}

#[test]
fn a_moving_bound_only_shrinks_the_window_when_it_wastes_a_bet() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let bound = Arc::new(AtomicI64::new(-1));
    let read = bound.clone();
    let expr = dynamic(
        CompareOperator::Lt,
        move || {
            let value = read.load(Relaxed);
            (value >= 0).then(|| value.into())
        },
        dtype.clone(),
        true,
        vortex_expr::col("x"),
    );
    let advice = Advice::new(expr.bind(&root).unwrap()).unwrap();
    // Separate bets by more than the bank can bridge.
    const STRIDE: u64 = 4097;
    let pages = (0..8)
        .map(|i| {
            Arc::new(Plan::array(
                1,
                dtype.clone(),
                Span {
                    object: 0,
                    offset: STRIDE * i,
                    len: 1,
                },
                move |_| Ok(PrimitiveArray::from_iter([i as i64]).into_array()),
            ))
        })
        .collect();
    let field = Arc::new(ColumnPlan::concat(dtype, pages).unwrap());
    let plan = Plan::group(8, root.clone(), Children::resident(vec![field])).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::Candidates(vec![advice]),
        emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        workers: 1,
        objects: vec![Object {
            name: vec![1],
            revision: vec![],
        }]
        .into(),
        memory: 4096,
        reads: 2,
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
    let mut worker = scan.worker();
    let clock = AtomicU64::new(1);
    let mut pending = vec![];
    let mut rows = vec![];
    for (turn, limit, expected) in [
        (None, -1, vec![0]),
        // The first useful turn doubles the window. Tightening the
        // bound wastes the second bet. Do not refill its slot.
        (Some(0), 8, vec![1, 2]),
        (Some(2), 2, vec![1]),
    ] {
        bound.store(limit, Relaxed);
        if let Some(page) = turn {
            let i = pending
                .iter()
                .position(|r: &scan::Read| r.span().offset == STRIDE * page)
                .unwrap();
            pending.remove(i).complete(
                clock.fetch_add(1_000_000, Relaxed) + 1_000_000,
                Ok(vec![0].into()),
            );
        }
        loop {
            match worker.step(|| clock.fetch_add(1, Relaxed)).unwrap() {
                Progress::Continue => (),
                Progress::Output(batch) => rows.extend(batch.positions()),
                Progress::Idle => break,
                _ => panic!("unfinished reads"),
            }
        }
        pending.extend(reads(&scan));
        let mut actual = pending
            .iter()
            .map(|r| r.span().offset / STRIDE)
            .collect::<Vec<_>>();
        actual.sort_unstable();
        assert_eq!(actual, expected);
    }
    assert_eq!(rows, [0]);
}

#[test]
fn shared_page_input_is_read_and_funded_once() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
        NonNullable,
    );
    let shared = Span {
        object: 0,
        offset: 3,
        len: 101,
    };
    let columns = (0..2)
        .map(|i| {
            Arc::new(Plan::array(4, dtype.clone(), shared, move |_| {
                Ok(PrimitiveArray::from_iter(i..i + 4i64).into_array())
            }))
        })
        .collect();
    let plan = Plan::group(4, root.clone(), Children::resident(columns)).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        ordered: false,
        wanted: Wanted::All,
        emit: Path::project(&root, vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()]).unwrap(),
    };
    let config = Config {
        workers: 1,
        memory: 1024,
        reads: 2,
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
    let mut jobs = reads(&scan);
    assert_eq!(jobs.len(), 1);
    assert_eq!(scan.drawn(), 101);
    jobs.pop().unwrap().complete(3, Ok(vec![0; 101].into()));
    assert!(matches!(advance(&mut worker),Ok(Progress::Output(b)) if b.positions()==[0,1,2,3]));
    assert!(matches!(advance(&mut worker), Ok(Progress::Done)));
    assert_eq!(scan.drawn(), 0);
}

#[test]
fn shared_irregular_page_ends_need_no_reassembly() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
        NonNullable,
    );
    let fields = (0..2)
        .map(|_| {
            let pages = [0..2, 2..9, 9..12].map(|rows| {
                ColumnPlan::resident(PrimitiveArray::from_iter(rows.map(i64::from)).into_array())
            });
            Arc::new(ColumnPlan::concat(dtype.clone(), pages.into()).unwrap())
        })
        .collect();
    let plan = Plan::group(12, root.clone(), Children::resident(fields)).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        ordered: true,
        wanted: Wanted::All,
        emit: Path::project(&root, vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()]).unwrap(),
    };
    let config = Config {
        memory: 1024,
        reads: 1,
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(Arc::new(plan), query, config).unwrap();
    let mut worker = scan.worker();
    let mut rows = vec![];
    while let Progress::Output(batch) = advance(&mut worker).unwrap() {
        rows.extend(batch.positions());
    }
    assert_eq!(rows, (0..12).collect::<Vec<_>>());
    for counts in scan.stats().column_work {
        assert_eq!((counts[0], counts[3], counts[5]), (3, 0, 0));
    }
}

/// The host keeps the least or greatest y and tells the scan its bound after each batch. A catalog
/// knows the zones of y, whose ends are not those of the groups.
#[test]
fn generated_heaps() {
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(64, |s| s.parse().unwrap());
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let first = std::env::var("SCANDAL_SEED").map_or(0usize, |s| s.parse().unwrap());
    for seed in first..first + cases {
        let mut state = seed as u64 + 1;
        let mut pick = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) % n
        };
        let case = case(seed, false, &mut pick);
        // A bound may hide the failure or not.
        if case.fails.is_some() {
            continue;
        }
        let (k, descending) = (1 + pick(9), pick(2) == 0);
        let (mut ends, mut zones) = (vec![], vec![]);
        while ends.last() != Some(&case.n) {
            let start = ends.last().copied().unwrap_or(0);
            ends.push(start + 1 + pick(case.n - start));
            let part = &case.y[start as usize..*ends.last().unwrap() as usize];
            zones.push(Zone {
                min: part.iter().min().map(|&v| v.into()),
                upper: part.iter().max().map(|&v| InclusiveUpper(v.into())),
                ..Default::default()
            });
        }
        let table = crate::plan::Cell::ready(
            ZoneTable::from_zones(dtype.clone(), ends.into(), &zones, &mut ctx).unwrap(),
        );
        let plan = case
            .plan
            .with_catalog(move |i| (i == 1).then(|| table.clone()))
            .unwrap();
        let order = |v: &i64| if descending { -v } else { *v };
        let mut expected: Vec<_> = case.rows.iter().map(|(_, row)| row[0].unwrap()).collect();
        expected.sort_by_key(order);
        expected.truncate(k as usize);
        // Include ordered delivery with deletes. A peer can tighten a usable
        // bound after the catalog proof but before the first group opens.
        let early = seed % 4 == 1;
        let initial = early.then(|| *case.y.iter().max_by_key(|v| order(v)).unwrap());
        let bound = Arc::new(Mutex::new(initial));
        let read = bound.clone();
        let op = if descending {
            CompareOperator::Gte
        } else {
            CompareOperator::Lte
        };
        let expr = dynamic(
            op,
            move || read.lock().map(|v| v.into()),
            dtype.clone(),
            true,
            vortex_expr::col("y"),
        );
        let advice = Advice::new(expr.bind(plan.dtype()).unwrap()).unwrap();
        let query = Query {
            rows: case.given,
            filter: Some(case.filter),
            ordered: early,
            wanted: Wanted::Candidates(vec![advice]),
            emit: case.emit,
        };
        let config = Config {
            workers: [1, 3, 8][seed % 3],
            memory: 1024,
            reads: 4,
            objects: vec![Object {
                name: vec![0],
                revision: vec![],
            }]
            .into(),
            ..Config::new(session.clone())
        };
        let workers = config.workers as u64;
        let scan = scan::Scan::open(plan, query, config).unwrap();
        let mut pollers: Vec<_> = (0..workers).map(|_| scan.worker()).collect();
        if early {
            *bound.lock() = expected.last().copied().or(initial);
        }
        let mut heap = vec![];
        for turn in 0..20000 {
            match pollers[pick(workers) as usize].step(|| 0).unwrap() {
                Progress::Output(batch) => {
                    heap.extend(
                        values(&batch.array, &mut ctx)
                            .into_iter()
                            .map(|row| row[0].unwrap()),
                    );
                    heap.sort_by_key(order);
                    heap.truncate(k as usize);
                    if !early && heap.len() == k as usize {
                        *bound.lock() = heap.last().copied()
                    }
                }
                Progress::Done => break,
                Progress::Idle | Progress::Continue => (),
            }
            for read in reads(&scan) {
                let len = read.span().len as usize;
                read.complete(1, Ok(vec![0; len].into()))
            }
            assert!(turn < 19999, "seed {seed}");
        }
        assert_eq!(heap, expected, "seed {seed}");
    }
}

/// The first or last group fills the heap, depending on which end the host wants.
#[test]
fn a_heap_starts_where_the_catalog_or_group_zones_put_the_best_keys() {
    for (catalog, descending) in [(true, false), (true, true), (false, false), (false, true)] {
        let dtype = DType::Primitive(PType::I64, NonNullable);
        let root = DType::Struct(
            StructFields::new(["x"].into(), vec![dtype.clone()]),
            NonNullable,
        );
        let zones: Vec<_> = (0..8i64)
            .map(|g| Zone {
                min: Some((70 - g * 10).into()),
                upper: Some(InclusiveUpper((79 - g * 10).into())),
                ..Default::default()
            })
            .collect();
        let ends: Vec<u64> = (1..=8).map(|g| g * 10).collect();
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let table =
            ZoneTable::from_zones(dtype.clone(), ends.clone().into(), &zones, &mut ctx).unwrap();
        let parts = table.clone();
        let schema = root.clone();
        let plan = Plan::groups(root.clone(), ends.into(), move |g, rows, schema| {
            let column = ColumnPlan::array(
                10,
                dtype.clone(),
                Span {
                    object: 0,
                    offset: g as u64,
                    len: 1,
                },
                move |_| {
                    Ok(
                        PrimitiveArray::from_iter((0..10i64).map(|i| 79 - g as i64 * 10 - i))
                            .into_array(),
                    )
                },
            );
            let zone = ZoneTable::from_zones(
                dtype.clone(),
                [10].into(),
                &zones[g..g + 1],
                &mut ExecutionCtx::new(crate::session::new_scan_session()),
            )?;
            let fields = Children::resident(vec![Arc::new(column)]);
            Ok(Plan::group(rows, schema, fields)?
                .with_field_zones(move |_| Some(Cell::ready(zone.clone()))))
        })
        .unwrap();
        let plan = if catalog {
            Arc::new(plan)
                .with_catalog(move |_| Some(crate::plan::Cell::ready(parts.clone())))
                .unwrap()
        } else {
            // A single file whose footer states the zones of its groups.
            Arc::new(Plan::concat(root.clone(), vec![Arc::new(plan)]).unwrap())
        };
        let query = Query {
            rows: None,
            filter: None,
            ordered: false,
            wanted: top(&schema, "x", descending, 3),
            emit: Path::project(&schema, vec![FieldOrdinal(0).into()]).unwrap(),
        };
        let mut issued = vec![];
        let config = Config {
            workers: 1,
            memory: 4096,
            reads: 1,
            objects: vec![Object {
                name: vec![0],
                revision: vec![],
            }]
            .into(),
            ..Config::new(crate::session::new_scan_session())
        };
        let scan = scan::Scan::open(plan, query, config).unwrap();
        let mut worker = scan.worker();
        let mut out = vec![];
        loop {
            while let Some(job) = scan.next_read(0) {
                let span = job.span();
                issued.push(span.offset..span.offset + u64::from(span.len));
                job.complete(0, Ok(vec![0; span.len as usize].into()));
            }
            match worker.step(|| 0).unwrap() {
                Progress::Output(batch) => {
                    out.extend(batch.positions());
                }
                Progress::Done => break,
                _ => (),
            }
        }
        assert_eq!(out, if descending { [0, 1, 2] } else { [77, 78, 79] });
        // One idle seat may already have asked for the runner-up. Once the
        // heap publishes its bound every remaining group is excluded.
        let ranked = if descending {
            [0..1, 1..2]
        } else {
            [7..8, 6..7]
        };
        assert!(
            !issued.is_empty() && ranked.starts_with(&issued),
            "{issued:?}"
        );
        assert_eq!(scan.stats().reads, issued.len() as u64);
    }
}

/// Pages of a column that end where given, each with a read of its own.
pub(in super::super) fn ints(
    values: impl IntoIterator<Item = i64>,
    ends: &[u64],
    offset: u64,
) -> Arc<ColumnPlan> {
    let values: Vec<_> = values.into_iter().collect();
    let mut start = 0;
    let pages = ends
        .iter()
        .map(|&end| {
            let from = std::mem::replace(&mut start, end);
            let page = values[from as usize..end as usize].to_vec();
            Arc::new(ColumnPlan::array(
                end - from,
                DType::Primitive(PType::I64, NonNullable),
                Span {
                    object: 0,
                    offset: offset + 2 * from,
                    len: 1,
                },
                move |_| Ok(PrimitiveArray::from_iter(page.clone()).into_array()),
            ))
        })
        .collect();
    Arc::new(ColumnPlan::concat(DType::Primitive(PType::I64, NonNullable), pages).unwrap())
}

/// One group of the columns a, b and c.
pub(in super::super) fn table(columns: Vec<Arc<ColumnPlan>>) -> Arc<Plan> {
    let names = ["a", "b", "c"].into_iter().take(columns.len()).collect();
    let root = DType::Struct(
        StructFields::new(names, columns.iter().map(|c| c.dtype().clone()).collect()),
        NonNullable,
    );
    Arc::new(Plan::group(columns[0].rows(), root, Children::resident(columns)).unwrap())
}

/// The first worker of several gets the turns that the others leave.
pub(in super::super) struct Ask {
    pub workers: usize,
    pub plan: Arc<Plan>,
    pub filter: Option<vortex_expr::Expression>,
    pub rows: Option<RowSet>,
    pub wanted: Wanted,
    pub emit: Option<Emit>,
}
impl Ask {
    pub fn batches(self) -> Result<Vec<Batch>, String> {
        Ok(self.run(None)?.0)
    }
    /// A late read arrives when nothing else is left to do.
    fn run(self, late: Option<u64>) -> Result<(Vec<Batch>, Vec<u64>), String> {
        self.run_on(late, scan::LinkEstimate::LOCAL_DISK)
    }
    fn run_on(
        self,
        late: Option<u64>,
        link: scan::LinkEstimate,
    ) -> Result<(Vec<Batch>, Vec<u64>), String> {
        let Self {
            workers,
            plan,
            filter,
            rows,
            wanted,
            emit,
        } = self;
        let emit = emit
            .unwrap_or_else(|| Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap());
        let query = Query {
            rows,
            filter: filter.map(|f| f.bind(plan.dtype()).unwrap()),
            ordered: true,
            wanted,
            emit,
        };
        let mut read = vec![];
        let mut held = vec![];
        let config = Config {
            link,
            workers,
            memory: 1 << 20,
            reads: 4,
            objects: vec![Object {
                name: vec![1],
                revision: vec![],
            }]
            .into(),
            ..Config::new(crate::session::new_scan_session())
        };
        let scan = scan::Scan::open(plan, query, config).map_err(|e| e.to_string())?;
        let mut seats: Vec<_> = (0..workers).map(|_| scan.worker()).collect();
        let mut out = vec![];
        for turn in 0..10_000 {
            while let Some(job) = scan.next_read(0) {
                let span = job.span();
                read.push(span.offset);
                if Some(span.offset) == late {
                    held.push(job);
                    continue;
                }
                job.complete(0, Ok(vec![0; span.len as usize].into()));
            }
            match seats[turn % workers]
                .step(|| 0)
                .map_err(|e| e.to_string())?
            {
                Progress::Output(batch) => out.push(batch),
                Progress::Done => return Ok((out, read)),
                Progress::Idle => {
                    for job in held.drain(..) {
                        let n = job.span().len;
                        job.complete(0, Ok(vec![0; n as usize].into()))
                    }
                }
                _ => (),
            }
        }
        panic!("no end")
    }
    pub fn positions(self) -> Result<Vec<u64>, String> {
        Ok(self.batches()?.iter().flat_map(|b| b.positions()).collect())
    }
    /// Every value as a number, lists flat.
    pub fn output(self) -> Result<Vec<Vec<Option<i64>>>, String> {
        Ok(self.reads(None)?.0)
    }
    /// And where each read starts, sorted.
    #[expect(
        clippy::type_complexity,
        reason = "Keep the fixture and its expected values together."
    )]
    pub fn reads(self, late: Option<u64>) -> Result<(Vec<Vec<Option<i64>>>, Vec<u64>), String> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let (out, mut reads) = self.run(late)?;
        reads.sort_unstable();
        Ok((
            out.iter()
                .flat_map(|b| values(&b.array, &mut ctx))
                .collect(),
            reads,
        ))
    }
}

mod feed;

#[test]
fn delayed_delivery_only_exempts_its_page_dependencies() {
    let mut path: super::Path = (0..10_000).map(|i| (i, Arc::default())).collect();
    assert_eq!(Scheduler::exposure(&path, 10_000), (false, 10_000, 0));
    // The second projection cannot extend the first delivery's path.
    path[&0].set((2, 1)).unwrap();
    path[&1].set((3, 2)).unwrap();
    path.remove(&2);
    assert_eq!(Scheduler::exposure(&path, 1), (true, 9997, 1));
    assert_eq!(Scheduler::exposure(&path, 2), (false, 9997, 1));
    path.remove(&0);
    assert_eq!(Scheduler::exposure(&path, 2), (true, 9997, 2));
}

#[test]
fn sorted_catalog_skips_unopened_groups() {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["a", "b"].into(), vec![dtype.clone(); 2]),
        NonNullable,
    );
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let ends: Arc<[u64]> = (1..=1024).collect();
    let zones: Vec<_> = (0..1024_i64)
        .map(|i| Zone {
            min: Some((i * 2).into()),
            upper: Some(InclusiveUpper((i * 2).into())),
            ..Default::default()
        })
        .collect();
    let bounds =
        Cell::ready(ZoneTable::from_zones(dtype.clone(), ends.clone(), &zones, &mut ctx).unwrap());
    let plan = Plan::groups(root, ends, |g, rows, schema| {
        assert_eq!(g, 256);
        let fields = Children::resident(vec![ints([512], &[1], 1), ints([1], &[1], 3)]);
        Plan::group(rows, schema, fields)
    })
    .unwrap()
    .with_order(Order::Run(SortKey {
        field: FieldOrdinal(0),
        direction: SortDirection::Ascending,
        nulls: None,
        comparator: FloatOrder::TotalOrder,
    }))
    .with_field_zones(move |path| (path == [FieldOrdinal(0)]).then(|| bounds.clone()));
    let keys = Scalar::list(
        Arc::new(dtype),
        [511_i64, 512, 515].map(Scalar::from).to_vec(),
        NonNullable,
    );
    let filter = vortex_expr::and(
        vortex_functions::expr::in_list(vortex_expr::col("a"), vortex_expr::lit(keys)),
        vortex_expr::eq(vortex_expr::col("b"), vortex_expr::lit(1_i64)),
    );
    let before = ZONES.get();
    let output = Ask {
        workers: 1,
        plan: Arc::new(plan),
        filter: Some(filter),
        rows: None,
        wanted: Wanted::All,
        emit: None,
    }
    .output()
    .unwrap();
    assert_eq!(output, vec![vec![Some(512)]]);
    assert!(ZONES.get() - before < 100);
}

#[test]
fn a_moving_bound_does_not_repeat_the_set_proof() -> VortexResult<()> {
    let plan = table(vec![ints([2, 4], &[2], 1), ints([2, 4], &[2], 3)]);
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let keys = Scalar::list(
        Arc::new(dtype.clone()),
        [2_i64, 6].map(Scalar::from).to_vec(),
        NonNullable,
    );
    let bound = Arc::new(AtomicI64::new(10));
    let read = bound.clone();
    let hint = dynamic(
        CompareOperator::Lt,
        move || Some(read.load(Relaxed).into()),
        dtype.clone(),
        true,
        vortex_expr::col("b"),
    );
    let query = Query {
        filter: Some(
            vortex_functions::expr::in_list(vortex_expr::col("a"), vortex_expr::lit(keys))
                .bind(plan.dtype())?,
        ),
        rows: None,
        ordered: false,
        wanted: Wanted::Candidates(vec![Advice::new(hint.bind(plan.dtype())?)?]),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
    };
    let program = Program::new(plan, query, crate::session::new_scan_session())?;
    let mut tables = plan::Tables::default();
    program.judge(&mut tables)?;
    let column = |i| {
        program
            .query
            .columns
            .iter()
            .position(|f| *f.path == [FieldOrdinal(i)])
            .unwrap()
    };
    let zone = Zone {
        min: Some(2_i64.into()),
        upper: Some(InclusiveUpper(4_i64.into())),
        ..Default::default()
    };
    let coarse = Arc::new(ZoneTable::from_zones(
        dtype,
        [2].into(),
        &[zone],
        &mut program.ctx.clone(),
    )?);
    tables
        .bounds
        .push((0..2, vec![(column(0), coarse.clone(), Kind::TreeZones)]));
    let before = ZONES.get();
    let first = program.judge(&mut tables)?;
    assert_eq!(ZONES.get() - before, 1);
    tables
        .bounds
        .push((0..2, vec![(column(1), coarse, Kind::TreeZones)]));
    program.judge(&mut tables)?;
    assert_eq!(ZONES.get() - before, 2);
    bound.store(2, Relaxed);
    let last = program.judge(&mut tables)?;
    assert_eq!(ZONES.get() - before, 3);
    assert!(first[1].0.reject.is_empty());
    assert_eq!(last[1].0.reject.len(), 2);
    Ok(())
}

#[test]
fn tightening_replaces_the_old_selectivity() -> VortexResult<()> {
    let (mut program, bound) = moving_bound(table(vec![ints(0..100, &[100], 0)]), 102)?;
    program.prepare_rates();
    let test = program.query.conditions.get(ConditionId(0));
    let before = test.generation();
    let goal = Goal::Test(test.id());
    program.publish_samples(&mut vec![((goal, before), 100, 0, 100, 100, 1)]);
    bound.store(1, Relaxed);
    assert!(test.generation() > before);
    program.publish_samples(&mut vec![((goal, test.generation()), 100, 99, 100, 100, 1)]);
    // A previous worker can finish after the new generation.
    program.publish_samples(&mut vec![((goal, before), 100, 0, 100, 100, 1)]);
    assert!(
        program.rates[&Work(goal)]
            .get(test.generation())
            .rejection()
            .0
            > 0.95
    );
    Ok(())
}

fn moving_bound(plan: Arc<Plan>, limit: i64) -> VortexResult<(Program, Arc<AtomicI64>)> {
    let bound = Arc::new(AtomicI64::new(limit));
    let read = bound.clone();
    let hint = dynamic(
        CompareOperator::Lt,
        move || Some(read.load(Relaxed).into()),
        DType::Primitive(PType::I64, NonNullable),
        true,
        vortex_expr::col("a"),
    );
    let query = Query {
        rows: None,
        ordered: false,
        filter: None,
        wanted: Wanted::Candidates(vec![Advice::new(hint.bind(plan.dtype())?)?]),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
    };
    Ok((
        Program::new(plan, query, crate::session::new_scan_session())?,
        bound,
    ))
}

#[test]
fn a_deferred_skip_observes_the_generation_it_priced() -> VortexResult<()> {
    let (program, bound) = moving_bound(table(vec![ints(0..100, &[100], 0)]), 102)?;
    let scan = program.drive(Config::new(crate::session::new_scan_session()), false)?;
    let mut driver = scan.driver().unwrap();
    while !matches!(scan.step(&mut driver, &|| 1)?, Progress::Idle) {}
    let root = scan.root.load_full().unwrap();
    let d = root.as_ref().as_ref().unwrap();
    let file = d.active[0].load_full().unwrap();
    let id = ConditionId(0);
    let c = d.program.query.conditions.get(id);
    let mut state = (
        RowSet::from_range(0..100),
        vec![id],
        vec![Seen {
            generation: c.generation(),
            ..Default::default()
        }],
        None,
        Default::default(),
    );
    bound.store(101, Relaxed);
    let version = c.generation();
    assert_ne!(version, state.2[0].generation);
    let goal = Goal::Test(id);
    d.program
        .publish_samples(&mut vec![((goal, version), 100, 0, 100, 100, 100)]);
    file.pick(d, 0, &mut state, None);
    assert!(state.1.is_empty());
    assert_eq!(d.program.rates[&Work(goal)].get(version).opportunities, 2);
    assert_ne!(state.2[0].generation, version, "pricing is not a verdict");
    Ok(())
}

// A zone settles the first stretch without a test. The second still
// needs a page that crosses the boundary. Only the projection has advice.
fn crossing(mid: u64, bound: Arc<AtomicI64>) -> VortexResult<(Arc<Plan>, Query)> {
    let b = Arc::try_unwrap(ints(0..8, &[1, 7, 8], 100000))
        .ok()
        .unwrap();
    let zones = [mid, 8].map(|end| Zone {
        upper: Some(InclusiveUpper(((end - 1) as i64).into())),
        ..Default::default()
    });
    let map = ZoneTable::from_zones(
        b.dtype().clone(),
        vec![mid, 8].into(),
        &zones,
        &mut ExecutionCtx::new(crate::session::new_scan_session()),
    )?;
    let plan = table(vec![
        ints(0..8, &[mid, 8], 0),
        Arc::new(b.with_zones(Cell::ready(map))),
    ]);
    let hint = dynamic(
        CompareOperator::Lt,
        move || {
            let n = bound.load(Relaxed);
            (n < 6).then(|| (n + 1).into())
        },
        DType::Primitive(PType::I64, NonNullable),
        true,
        vortex_expr::col("a"),
    );
    let query = Query {
        rows: None,
        filter: Some(
            vortex_expr::lt(vortex_expr::col("b"), vortex_expr::lit(6i64)).bind(plan.dtype())?,
        ),
        ordered: true,
        wanted: Wanted::Candidates(vec![Advice::new(hint.bind(plan.dtype())?)?]),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
    };
    Ok((plan, query))
}

fn check_crossing(mid: u64, workers: usize, slots: usize) -> VortexResult<()> {
    let mark = Arc::new(AtomicI64::new(6));
    let (plan, query) = crossing(mid, mark.clone())?;
    let scan = scan::Scan::open(
        plan,
        query,
        Config {
            workers,
            reads: slots,
            ..Config::new(crate::session::new_scan_session())
        },
    )?;
    let mut pollers = (0..workers).map(|_| scan.worker()).collect::<Vec<_>>();
    let mut rows = vec![];
    for turn in 0..1000 {
        match pollers[turn % workers].step(|| 0)? {
            Progress::Continue => (),
            Progress::Output(batch) => {
                rows.extend(batch.positions());
                mark.store(5, Relaxed);
            }
            Progress::Done => {
                assert_eq!(rows, (0..6).collect::<Vec<_>>());
                return Ok(());
            }
            Progress::Idle => {
                let read = scan.next_read(0).unwrap();
                let len = read.span().len;
                read.complete(0, Ok(vec![0; len as usize].into()));
            }
        }
    }
    panic!("no progress")
}

#[test]
fn late_advice_on_a_shared_test_page() -> VortexResult<()> {
    check_crossing(4, 1, 1)
}

#[test]
fn each_unary_test_runs_once_per_shared_page() -> VortexResult<()> {
    // Four stretches cross the first page of a. All three tests pass everywhere.
    let plan = table(vec![
        ints(0..68, &[64, 65, 66, 67, 68], 0),
        ints(0..68, &[16, 32, 48, 68], 100000),
    ]);
    let filter = vortex_expr::and(
        vortex_expr::gt(vortex_expr::col("a"), vortex_expr::lit(-1i64)),
        vortex_expr::not_eq(vortex_expr::col("a"), vortex_expr::lit(69i64)),
    );
    let filter = vortex_expr::and(
        filter,
        vortex_expr::gt(vortex_expr::col("b"), vortex_expr::lit(-1i64)),
    );
    let query = Query {
        rows: None,
        filter: Some(filter.bind(plan.dtype())?),
        ordered: true,
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
    };
    let scan = scan::Scan::open(
        plan,
        query,
        Config {
            workers: 1,
            ..Config::new(crate::session::new_scan_session())
        },
    )?;
    let mut worker = scan.worker();
    let mut rows = vec![];
    loop {
        match worker.step(|| 0)? {
            Progress::Continue => (),
            Progress::Output(batch) => rows.extend(batch.positions()),
            Progress::Done => break,
            Progress::Idle => {
                let read = scan.next_read(0).unwrap();
                let len = read.span().len;
                read.complete(0, Ok(vec![0; len as usize].into()));
            }
        }
    }
    assert_eq!(rows, (0..68).collect::<Vec<_>>());
    assert_eq!(scan.stats().values_tested, 3 * 68);
    Ok(())
}

#[test]
fn aggregate_lanes_share_one_reading_per_strip() -> VortexResult<()> {
    let n = 65536;
    let ends = (1..=8).map(|i| i * n).collect::<Vec<_>>();
    let filter = vortex_expr::gt(vortex_expr::col("a"), vortex_expr::lit((7 * n - 1) as i64));
    let plan = table(vec![ints(0..(8 * n) as i64, &ends, 0)]);
    let reads = Arc::new(AtomicI64::new(0));
    let source = reads.clone();
    let expr = dynamic(
        CompareOperator::Lt,
        move || Some(source.fetch_add(1, Relaxed).into()),
        DType::Primitive(PType::I64, NonNullable),
        false,
        vortex_expr::col("a"),
    )
    .bind(plan.dtype())?;
    let query = Query {
        rows: None,
        filter: Some(filter.bind(plan.dtype())?),
        ordered: false,
        wanted: Wanted::All,
        emit: Emit::grouped_aggregate(vec![expr], vec![AggRequest::row_count()])?,
    };
    let config = Config {
        workers: 8,
        batch_rows: 512,
        ..Config::new(crate::session::new_scan_session())
    };
    let scan = scan::Scan::open(plan, query, config)?;
    let mut worker = scan.worker();
    let mut batches = 0;
    let clock = AtomicU64::new(1);
    loop {
        match worker.step(|| clock.fetch_add(1, Relaxed))? {
            Progress::Done => break,
            Progress::Output(_) => batches += 1,
            Progress::Continue => (),
            Progress::Idle => {
                let read = scan.next_read(clock.load(Relaxed)).expect("pending page");
                let len = read.span().len;
                read.complete(
                    clock.fetch_add(1, Relaxed),
                    Ok(vec![0; len as usize].into()),
                );
            }
        }
    }
    assert!(batches > 1, "{batches}");
    assert_eq!(reads.load(Relaxed), 1);
    Ok(())
}
