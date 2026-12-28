use super::*;
use crate::plan::{Candidates, Index};
use crate::scan::LinkEstimate;
use vortex_functions::expr::in_list_of;

fn run_case(mut seed: u64, stale: bool, cost: u64) -> VortexResult<(Vec<u64>, Vec<u32>)> {
    let mut flip = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        seed >> 63 != 0
    };
    let n = 64;
    let exact = flip();
    let mut set = || RowSet::from_indices((0..n).filter(|_| flip()).collect()).unwrap();
    let hits = set();
    let deleted = set();
    let coverage = set();
    let candidates = if exact {
        hits.clone()
    } else {
        hits.union(&set())
    };
    let rows = coverage.intersect(&candidates);
    let expected: Vec<_> = (0..n)
        .filter(|&r| hits.contains(r) && !deleted.contains(r))
        .collect();
    let key = ColumnPlan::array(
        n,
        DType::Primitive(PType::I64, NonNullable),
        Span {
            object: 0,
            offset: 0,
            len: 65536,
        },
        move |_| {
            let values = (0..n).map(|r| i64::from(hits.contains(r)));
            Ok(PrimitiveArray::from_iter(values).into_array())
        },
    );
    let plan = table(vec![Arc::new(key), ints(0..64, &[64], 90000)]);
    let filter =
        vortex_expr::eq(vortex_expr::col("a"), vortex_expr::lit(1i64)).bind(plan.dtype())?;
    let object = Object {
        name: vec![0],
        revision: vec![1],
    };
    let answer = Cell::read(
        Span {
            object: 1,
            offset: 0,
            len: 1,
        },
        move |_| {
            Ok(Step::Ready(
                Candidates {
                    coverage: coverage.clone(),
                    rows: rows.clone(),
                    exact,
                },
                0,
            ))
        },
    );
    let index = Index::new(0, object.clone(), filter.clone(), cost, answer);
    let dtype = plan.dtype().clone();
    let mut plan = Plan::deleting(plan, Cell::ready(deleted))?;
    let nested = flip();
    if nested {
        plan = Plan::concat(dtype.clone(), vec![Arc::new(plan)])?;
    }
    plan = plan.with_evidence(Evidence::Index(Arc::new(index)));
    if nested {
        plan = Plan::concat(dtype, vec![Arc::new(plan)])?;
    }
    let query = Query {
        rows: None,
        filter: Some(filter),
        ordered: true,
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(1).into()])?,
    };
    let config = Config {
        reads: 1,
        objects: vec![
            Object {
                revision: vec![if stale { 2 } else { 1 }],
                ..object
            },
            Object {
                name: vec![1],
                revision: vec![1],
            },
        ]
        .into(),
        link: LinkEstimate {
            latency_ns: 1,
            bytes_per_s: 1_000_000,
        },
        ..Config::new(scandal::session::new_scan_session())
    };
    let scan = scan::Scan::open(Arc::new(plan), query, config)?;
    let mut worker = scan.worker();
    let mut out = vec![];
    let mut requests = vec![];
    loop {
        match advance(&mut worker)? {
            Progress::Output(batch) => out.extend(batch.positions()),
            Progress::Idle => {
                let read = scan.next_read(1).expect("stalled index");
                let span = read.span();
                requests.push(span.object);
                read.complete(2, Ok(vec![0; span.len as usize].into()));
            }
            Progress::Done => break,
            _ => unreachable!(),
        }
    }
    assert_eq!(out, expected);
    Ok((out, requests))
}

#[test]
fn index_binding_and_price() {
    assert!(
        run_case(1, true, 0)
            .unwrap_err()
            .to_string()
            .contains("snapshot")
    );
    assert!(!run_case(1, false, u64::MAX).unwrap().1.contains(&1));
    assert!(run_case(1, false, 1).unwrap().1.contains(&1));
}

#[test]
fn generated_index() {
    let first = std::env::var("SCANDAL_SEED").map_or(0, |s| s.parse().unwrap());
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(64, |s| s.parse().unwrap());
    for seed in first..first + cases {
        assert!(
            run_case(seed, false, 1).unwrap().1.contains(&1),
            "seed {seed}"
        );
    }
}

#[test]
fn exact_sidecars_save_the_test_and_uninformative_ones_lose_the_bid() {
    for exact in [false, true] {
        let mut files = vec![];
        for file in 0..32u32 {
            let key = ColumnPlan::array(
                2,
                DType::Primitive(PType::I64, NonNullable),
                Span {
                    object: file,
                    offset: 0,
                    len: 16384,
                },
                |_| Ok(PrimitiveArray::from_iter([0i64, 1]).into_array()),
            );
            let group = table(vec![
                Arc::new(key),
                ints([2, 3], &[2], 99999 + u64::from(file)),
            ]);
            let plan = Plan::concat(group.dtype().clone(), vec![group]).unwrap();
            let filter = vortex_expr::eq(vortex_expr::col("a"), vortex_expr::lit(1i64))
                .bind(plan.dtype())
                .unwrap();
            let cell = Cell::read(
                Span {
                    object: file + 32,
                    offset: 0,
                    len: 1,
                },
                move |b| {
                    Ok(Step::Ready(
                        Candidates {
                            coverage: RowSet::from_range(0..2),
                            rows: RowSet::from_range(u64::from(b[0])..2),
                            exact,
                        },
                        0,
                    ))
                },
            );
            let index = Index::new(file, pin(file), filter, 1, cell);
            files.push(Arc::new(
                plan.with_evidence(Evidence::Index(Arc::new(index))),
            ));
        }
        let root = Plan::concat(files[0].dtype().clone(), files).unwrap();
        let query = Query {
            rows: None,
            filter: Some(
                vortex_expr::eq(vortex_expr::col("a"), vortex_expr::lit(1i64))
                    .bind(root.dtype())
                    .unwrap(),
            ),
            ordered: true,
            wanted: Wanted::All,
            emit: Path::project(root.dtype(), vec![FieldOrdinal(1).into()]).unwrap(),
        };
        let config = Config {
            reads: 1,
            objects: (0..64).map(pin).collect(),
            link: LinkEstimate {
                latency_ns: 1,
                bytes_per_s: 1_000_000,
            },
            ..Config::new(scandal::session::new_scan_session())
        };
        let scan = scan::Scan::open(Arc::new(root), query, config).unwrap();
        let mut worker = scan.worker();
        let (mut asked, mut tested) = (0, 0);
        let mut out = vec![];
        loop {
            match advance(&mut worker).unwrap() {
                Progress::Output(b) => out.extend(b.positions()),
                Progress::Done => break,
                Progress::Idle => {
                    let r = scan.next_read(1).unwrap();
                    let span = r.span();
                    asked += usize::from(span.object >= 32);
                    tested += usize::from(span.len == 16384);
                    r.complete(2, Ok(vec![u8::from(exact); span.len as usize].into()));
                }
                _ => unreachable!(),
            }
        }
        assert_eq!(out, (1..64).step_by(2).collect::<Vec<_>>());
        assert!(asked > 0);
        if exact {
            assert_eq!(tested + asked, 32);
        } else {
            assert_eq!(tested, 32);
            assert!(asked < 32, "an index miss must change the next decision");
        }
    }
}

fn pin(id: u32) -> Object {
    Object {
        name: id.to_le_bytes().to_vec(),
        revision: vec![1],
    }
}

#[test]
fn only_the_matching_conjunct_can_use_the_file_bitmap() {
    let group = table(vec![ints([1, 2], &[2], 0), ints([3, 4], &[2], 100)]);
    let dtype = group.dtype().clone();
    let file = Plan::concat(dtype.clone(), vec![group]).unwrap();
    let membership = |v: i64| {
        let keys = vec![Scalar::from(v), Scalar::from(7i64)];
        in_list_of(vortex_expr::col("a"), keys[0].dtype().clone(), keys)
            .unwrap()
            .bind(&dtype)
            .unwrap()
    };
    let cell = Cell::ready(Candidates {
        coverage: RowSet::from_range(0..2),
        rows: RowSet::from_range(0..1),
        exact: true,
    });
    let index = Index::new(0, pin(0), membership(1i64), 0, cell);
    let file = Arc::new(file.with_evidence(Evidence::Index(Arc::new(index))));
    for v in [1i64, 2] {
        let query = Query {
            rows: None,
            filter: Some(membership(v)),
            ordered: true,
            wanted: Wanted::All,
            emit: Path::project(&dtype, vec![FieldOrdinal(1).into()]).unwrap(),
        };
        let config = Config {
            objects: vec![pin(0)].into(),
            ..Config::new(scandal::session::new_scan_session())
        };
        let scan = scan::Scan::open(file.clone(), query, config).unwrap();
        let mut worker = scan.worker();
        let mut out = vec![];
        let mut tested = false;
        loop {
            match advance(&mut worker).unwrap() {
                Progress::Output(b) => out.extend(b.positions()),
                Progress::Done => break,
                Progress::Idle => {
                    let r = scan.next_read(1).unwrap();
                    tested |= r.span().offset == 0;
                    r.complete(2, Ok(vec![0].into()));
                }
                _ => unreachable!(),
            }
        }
        assert_eq!(out, [v as u64 - 1]);
        assert_eq!(tested, v == 2);
    }
}
