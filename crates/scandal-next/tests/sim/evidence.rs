//! An adversarial transport for the oracle. Give each source its own object so that
//! coalescing cannot hide a duplicate request. Never settle an irrelevant read.
use std::collections::BTreeSet;
use std::sync::Arc;

use scandal::FieldOrdinal;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::plan::*;
use scandal_next::scan::{Config, LinkEstimate, Progress, Query, Scan, Wanted};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_expr::{and, col, compare_with_mode, lit};
use vortex_session::VortexSession;

use crate::table::{A, Rng, V, array, field_dtype};

const COUNTS: u32 = 0;
const BOUNDS: u32 = 1;
const DICT: u32 = 2;
const EXTRA: u32 = 3;
const REFINE_A: u32 = 4;
const INDEX: u32 = 5;
const REFINE_B: u32 = 6;

fn bytes(object: u32) -> Span {
    Span {
        object,
        offset: 0,
        len: 8,
    }
}

fn zones(object: u32, stats: Vec<Zone>, session: &VortexSession) -> Cell<ZoneTable> {
    let session = session.clone();
    Cell::read(bytes(object), move |_| {
        let ends = (1..=stats.len() as u64).collect::<Vec<_>>().into();
        Ok(Step::Ready(
            ZoneTable::from_zones(
                field_dtype(A),
                ends,
                &stats,
                &mut ExecutionCtx::new(session.clone()),
            )?,
            8,
        ))
    })
}

fn exact(value: i64) -> Zone {
    Zone {
        min: Some(value.into()),
        upper: Some(InclusiveUpper(value.into())),
        null_count: Some(0),
        ..Default::default()
    }
}

pub fn check(seed: u64, session: &VortexSession) {
    let mut rng = Rng::new(seed ^ 0xe71);
    let rows = 2 + rng.below(30);
    let project = rng.one_in(2);
    let below = rng.one_in(2);
    let needs_values = rng.one_in(2);
    let survives: Vec<_> = (0..rows).map(|_| rng.one_in(2)).collect();
    // B excludes every possible null of A. A's own table either proves the
    // comparison outright, or gives only null counts on a superset of survivors.
    let present: Vec<_> = survives
        .iter()
        .map(|&keep| keep || !needs_values || rng.one_in(2))
        .collect();
    let a = zones(
        COUNTS,
        present
            .iter()
            .map(|&known| {
                if needs_values {
                    Zone {
                        null_count: known.then_some(0),
                        ..Default::default()
                    }
                } else {
                    exact(7)
                }
            })
            .collect(),
        session,
    );
    let b = zones(
        BOUNDS,
        survives
            .iter()
            .map(|&keep| exact(if keep { 1 } else { -1 }))
            .collect(),
        session,
    );
    let dictionary = Cell::read(bytes(DICT), |_| {
        Ok(Step::Ready(array(A, std::iter::once(Some(V::I(7)))), 8))
    });
    let index = Cell::read(bytes(INDEX), |_| Ok(Step::Ready((), 8)));
    let redundant: Cell<ZoneTable> = Cell::read((bytes(EXTRA), index), |_| unreachable!());
    let rows = rows as u64;
    let unopened = |object| {
        Plan::unopened(
            rows,
            field_dtype(A),
            Cell::read(bytes(object), |_| unreachable!()),
        )
    };
    let keys = ColumnPlan::resident(ConstantArray::new(0u8, rows as usize).into_array());
    let codes = if project {
        keys
    } else {
        Arc::new(Plan::unopened(
            rows,
            keys.dtype().clone(),
            Cell::read(bytes(REFINE_A), |_| unreachable!()),
        ))
    };
    let a_plan = ColumnPlan::dict(
        codes,
        ColumnPlan::deferred_array(field_dtype(A), dictionary),
    )
    .unwrap()
    .with_evidence(Evidence::zones(a));
    let a_plan = if rng.one_in(2) {
        a_plan
    } else {
        a_plan.with_evidence(Evidence::zones(redundant))
    };
    let b_plan = unopened(REFINE_B).with_evidence(Evidence::zones(b));
    let wrap = |plan| {
        let plan = Arc::new(plan);
        if !below {
            return plan;
        }
        Arc::new(Plan::concat(field_dtype(A), vec![plan]).unwrap())
    };
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["a", "b"]), vec![field_dtype(A); 2]),
        Nullability::NonNullable,
    );
    let passes = |field| {
        compare_with_mode(
            CompareOperator::Gte,
            CompareMode::TOTAL_ORDER,
            col(field),
            lit(0_i64),
        )
    };
    let filter = and(passes("a"), passes("b")).bind(&dtype).unwrap();
    let plan = Plan::structure(
        rows,
        dtype,
        Children::resident(vec![wrap(a_plan), wrap(b_plan)]),
        None,
    )
    .unwrap();
    let projection = project
        .then(|| FieldOrdinal(0).into())
        .into_iter()
        .collect();
    let query = Query {
        rows: None,
        filter: Some(filter),
        emit: scandal_next::fields::Path::project(plan.dtype(), projection).unwrap(),
        ordered: true,
        wanted: Wanted::All,
    };
    // The transport completes eight-byte cells at timestamp zero. Pricing
    // each as an exposed disk trip would select the deliberately stalled fallback.
    let link = LinkEstimate {
        latency_ns: 0,
        bytes_per_s: 100_000_000_000,
    };
    let config = Config {
        link,
        ..Config::new(session.clone())
    };
    let scan = Scan::open(Arc::new(plan), query, config).unwrap();

    let mut worker = scan.worker();
    let mut delivered = BTreeSet::new();
    let mut outstanding = vec![];
    let mut count = 0;
    for _ in 0..100 {
        let progress = worker.step(|| 0, 1 + rng.below(8)).unwrap();
        match progress {
            Progress::Continue => continue,
            Progress::Output(batch) => count += batch.array.len(),
            Progress::Done => {
                assert_eq!(count, survives.iter().filter(|&&keep| keep).count());
                return;
            }
            Progress::Idle | Progress::Reads(_) => {
                // Judge the request against the rows left by the answers so far.
                let b_known = delivered.contains(&BOUNDS);
                let remaining = (0..rows as usize).filter(|&i| !b_known || survives[i]);
                assert!(
                    remaining.clone().next().is_some(),
                    "waiting with no surviving rows"
                );
                let a_known = delivered.contains(&COUNTS)
                    && (!needs_values
                        || delivered.contains(&DICT) && remaining.clone().all(|i| present[i]));
                let issued = match progress {
                    Progress::Reads(reads) => reads,
                    _ => vec![],
                };
                for read in issued {
                    let object = read.span().object;
                    assert!(
                        !delivered.contains(&object),
                        "declared cell fetched again: {:?}",
                        read.span()
                    );
                    match object {
                        REFINE_B => assert!(!b_known, "refining a proven column"),
                        EXTRA | INDEX | REFINE_A => {
                            assert!(!a_known, "issued a superseded input: {:?}", read.span())
                        }
                        DICT => assert!(project || !a_known, "issued superseded evidence"),
                        _ => {}
                    }
                    outstanding.push(read);
                }
                let needed = |object| match object {
                    COUNTS | BOUNDS => true,
                    DICT => project || needs_values,
                    _ => false,
                };
                let choices: Vec<_> = outstanding
                    .iter()
                    .enumerate()
                    .filter(|(_, r)| needed(r.span().object))
                    .map(|(i, _)| i)
                    .collect();
                if choices.is_empty() {
                    assert!(
                        scan.stats().queued_bytes > 0,
                        "waiting only on reads no surviving row needs"
                    );
                    continue;
                }
                let read = outstanding.swap_remove(rng.pick(&choices));
                assert!(delivered.insert(read.span().object), "duplicate flight");
                read.complete(0, Ok(ByteBuffer::zeroed(8)));
            }
        }
    }
    panic!("walk did not finish")
}
