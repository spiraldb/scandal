use std::cell::RefCell;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{and, col, compare_with_mode, get_item, lit};
use vortex_functions::expr::is_null;

use super::rows::TOUCHES;
use super::{Region, Rows};
use crate::condition::Runs;
use crate::condition::{
    ConditionId, Conditions, Dictionary, InclusiveUpper, NULL_TRIALS, TRIALS, ZONE_TRIALS, Zone,
    ZoneTable,
};
use crate::plan::{Cell, Children, ColumnPlan, Evidence, Plan, Span, Step};
use crate::scan::{Config, Progress, Query, Scan, Wanted};

const ORDERS: [[u32; 3]; 6] = [
    [1, 2, 3],
    [1, 3, 2],
    [2, 1, 3],
    [2, 3, 1],
    [3, 1, 2],
    [3, 2, 1],
];

// Codes 0 and 1 mean 7 and -5. The remaining codes are a null
// leaf, a null struct, and a null outer struct, respectively.
#[test]
fn implication_model() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let n = Nullability::Nullable;
    let int = DType::Primitive(PType::I32, n);
    let wrap = |name: &'static str, child, nulls| {
        DType::Struct(
            StructFields::new([name].into_iter().collect(), vec![child]),
            nulls,
        )
    };
    let dtype = wrap(
        "s",
        wrap("t", wrap("x", int.clone(), n), n),
        Nullability::NonNullable,
    );
    let x = get_item("x", get_item("t", col("s")));
    let positive = compare_with_mode(
        CompareOperator::Gt,
        CompareMode::TOTAL_ORDER,
        x.clone(),
        lit(0),
    );
    for (expr, pass) in [
        (positive, [true, false, false, false, false]),
        (is_null(x), [false, false, true, true, true]),
    ] {
        let filter = expr.bind(&dtype)?;
        let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session)?;
        let condition = conditions.get(ConditionId(0));
        let path = condition.fields().next().unwrap();
        for a in 0..5 {
            for b in 0..5 {
                for extra in 0..8 {
                    let present = |i| a == i || b == i || extra & (1 << i) != 0;
                    let entries = [Some(7_i32), Some(-5), None];
                    let values = PrimitiveArray::from_option_iter(
                        (0..3).filter(|&i| present(i)).map(|i| entries[i]),
                    )
                    .into_array();
                    let dict = Runs::values(path.clone(), 9, Dictionary::from_array(&values));
                    for counts in 0..5 {
                        // Unknown, either zero, both zeros, or one count across both rows.
                        let valid = |i: usize| [a, b][i] < 2 && counts & (1 << i) != 0;
                        let (ends, zones) = if counts == 4 {
                            let total = [a, b].into_iter().filter(|&code| code == 2).count();
                            (
                                vec![2],
                                vec![Zone {
                                    null_count: Some(total as u64),
                                    ..Default::default()
                                }],
                            )
                        } else {
                            (
                                vec![1, 2],
                                (0..2)
                                    .map(|i| Zone {
                                        null_count: valid(i).then_some(0),
                                        ..Default::default()
                                    })
                                    .collect(),
                            )
                        };
                        let table =
                            ZoneTable::from_zones(int.clone(), ends.into(), &zones, &mut ctx)?;
                        let counts_proof = Runs::zones(path.clone(), 7, &table, &mut ctx)?;
                        for order in ORDERS {
                            let mut region = Region::new(6..10);
                            let mut got = [false; 4];
                            // Each prefix also models the other sources withheld forever.
                            for event in order {
                                got[event as usize] = true;
                                let arrival = match event {
                                    1 => Some(&dict),
                                    2 => {
                                        for depth in [1, 2] {
                                            let dtype = if depth == 1 {
                                                dtype.as_struct_fields().field_by_index(0).unwrap()
                                            } else {
                                                wrap("x", int.clone(), n)
                                            };
                                            let counts = [a, b].map(|code| Zone {
                                                null_count: Some(u64::from(code >= 5 - depth)),
                                                ..Default::default()
                                            });
                                            let parent = ZoneTable::from_zones(
                                                dtype,
                                                [1, 2].into(),
                                                &counts,
                                                &mut ctx,
                                            )?;
                                            let runs = Runs::zones(
                                                path[..depth].into(),
                                                7,
                                                &parent,
                                                &mut ctx,
                                            )?;
                                            region.rows.learn(
                                                7..9,
                                                &runs,
                                                None,
                                                &conditions,
                                                &mut ctx,
                                            );
                                        }
                                        Some(&counts_proof)
                                    }
                                    _ => {
                                        region.rows.change(8..9, |s| {
                                            s.known.exclude(&RowSet::from_range(8..9))
                                        });
                                        None
                                    }
                                };
                                if let Some(runs) = arrival {
                                    region.rows.learn(7..9, runs, None, &conditions, &mut ctx);
                                }
                                let known = &region.rows;
                                let open = known.selected(Some(condition.id()));
                                assert!(open.contains(6) && open.contains(9), "escaped coverage");
                                for (i, code) in [a, b].into_iter().enumerate() {
                                    let row = 7 + i as u64;
                                    let live = known.selected(None).contains(row);
                                    if got[3] && i == 1 {
                                        assert!(!live);
                                        continue;
                                    }
                                    assert!(
                                        live || !pass[code],
                                        "excluded a match, {expr} {a} {b} {order:?}"
                                    );
                                    assert!(
                                        !live || open.contains(row) || pass[code],
                                        "proved a miss, {expr} {a} {b} {order:?}"
                                    );
                                    if got[1] && got[2] && valid(i) {
                                        let uniform = (0..2)
                                            .filter(|&j| present(j))
                                            .all(|j| pass[j] == pass[code]);
                                        assert!(
                                            !uniform || !open.contains(row),
                                            "missed a covered proof"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn implication_rejects_missing_cases() {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(["a"].into_iter().collect(), vec![int.clone()]),
        Nullability::NonNullable,
    );
    // The type alone rules out a null, so ask what only the entries can answer.
    let expr = compare_with_mode(
        CompareOperator::Gt,
        CompareMode::TOTAL_ORDER,
        col("a"),
        lit(0_i64),
    )
    .bind(&dtype)
    .unwrap();
    let conditions = Conditions::compile(&dtype, Some(&expr), &[], &session).unwrap();
    let empty = PrimitiveArray::from_iter(Vec::<i64>::new()).into_array();
    let proof = conditions
        .get(ConditionId(0))
        .prove_values(10..11, &empty, &mut ctx)
        .unwrap();
    assert!(proof.permits(10, true) && proof.permits(10, false));
}

#[test]
fn implication_rejects_impossible_counts() {
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
    let int = DType::Primitive(PType::I64, Nullability::Nullable);
    let zone = Zone {
        null_count: Some(2),
        ..Default::default()
    };
    assert!(ZoneTable::from_zones(int, [1].into(), &[zone], &mut ctx).is_err());
}

#[test]
fn implication_152_withdraws_the_other_table() {
    stalled(true, [1, 2, 3], true, false)
}

#[test]
fn implication_153_survives_the_refinement_wait() {
    stalled(false, [1, 2, 3], true, false)
}

#[test]
fn implication_all_orders() {
    for order in ORDERS {
        for extra in [false, true] {
            if order != [1, 2, 3] {
                stalled(extra, order, true, false)
            }
            stalled(extra, order, false, false);
            stalled(extra, order, true, true);
        }
    }
}

// A = [7, NULL], B = [1, -1]. No refinement or redundant table ever arrives.
fn stalled(extra: bool, order: [u32; 3], dictionary: bool, direct: bool) {
    let session = scandal::session::new_scan_session();
    let int = DType::Primitive(PType::I64, Nullability::Nullable);
    let dtype = DType::Struct(
        StructFields::new(["a", "b"].into_iter().collect(), vec![int.clone(); 2]),
        Nullability::NonNullable,
    );
    let bytes = |object| Span {
        object,
        offset: 0,
        len: 8,
    };
    let column = |id| Plan::unopened(2, int.clone(), Cell::read(bytes(id), |_| unreachable!()));
    let table = |object, zones: [Zone; 2]| {
        let table = ZoneTable::from_zones(
            int.clone(),
            vec![1, 2].into(),
            &zones,
            &mut ExecutionCtx::new(session.clone()),
        )
        .unwrap();
        Evidence::zones(Cell::read(bytes(object), move |_| {
            Ok(Step::Ready(table.clone(), 8))
        }))
    };
    // The unused 8 makes the dictionary larger than the surviving set
    // when B arrives first.
    let dict = Cell::read(bytes(1), move |_| {
        let values = if direct { vec![7_i64, 8] } else { vec![7] };
        Ok(Step::Ready(
            PrimitiveArray::from_iter(values).into_array(),
            8,
        ))
    });
    let bounds = Zone {
        min: Some(7_i64.into()),
        ..Default::default()
    };
    let mut a = if dictionary {
        let codes = Plan::unopened(
            2,
            DType::Primitive(PType::U8, Nullability::Nullable),
            Cell::read(bytes(4), |_| unreachable!()),
        );
        let values = ColumnPlan::deferred_array(int.as_nonnullable(), dict);
        ColumnPlan::dict(Arc::new(codes), values).unwrap()
    } else {
        column(4).with_evidence(table(1, [bounds, Zone::default()]))
    }
    .with_evidence(table(
        2,
        [
            Zone {
                null_count: Some(0),
                ..Default::default()
            },
            Zone::default(),
        ],
    ));
    if extra {
        a = a.with_evidence(Evidence::zones(Cell::read(bytes(6), |_| unreachable!())));
    }
    let exact = |v: i64| Zone {
        min: Some(v.into()),
        upper: Some(InclusiveUpper(v.into())),
        null_count: Some(0),
        ..Default::default()
    };
    let b = column(5).with_evidence(table(3, [exact(1), exact(-1)]));
    let wrap = |p| {
        if direct {
            Arc::new(p)
        } else {
            Arc::new(Plan::concat(int.clone(), vec![Arc::new(p)]).unwrap())
        }
    };
    let passes = |name| {
        compare_with_mode(
            CompareOperator::Gte,
            CompareMode::TOTAL_ORDER,
            col(name),
            lit(0_i64),
        )
    };
    let filter = Some(and(passes("a"), passes("b")).bind(&dtype).unwrap());
    let plan = Plan::structure(2, dtype, Children::resident(vec![wrap(a), wrap(b)]), None).unwrap();
    let query = Query {
        rows: None,
        filter,
        emit: crate::fields::Path::project(plan.dtype(), vec![]).unwrap(),
        ordered: true,
        wanted: Wanted::All,
    };
    let scan = Scan::open(
        Arc::new(plan),
        query,
        Config {
            link: crate::tests::MEMORY_LINK,
            ..Config::new(session)
        },
    )
    .unwrap();
    let mut worker = scan.worker();
    let mut pending = vec![];
    let mut next = order.into_iter();
    let mut output = vec![];
    crate::condition::TRIALS.set(0);
    for _ in 0..100 {
        match worker.step(|| 0, 10).unwrap() {
            Progress::Continue => {}
            Progress::Reads(reads) => pending.extend(reads),
            Progress::Idle => {
                let object = next
                    .next()
                    .expect("waiting for irrelevant evidence or refinement");
                let i = pending
                    .iter()
                    .position(|r| r.span().object == object)
                    .unwrap();
                pending
                    .swap_remove(i)
                    .complete(0, Ok(ByteBuffer::zeroed(8)));
            }
            Progress::Output(batch) => output.push((batch.start, batch.array.len())),
            Progress::Done => {
                assert_eq!(output, [(0, 1)]);
                assert_eq!(
                    crate::condition::TRIALS.get(),
                    usize::from(dictionary),
                    "evaluated the same dictionary twice"
                );
                return;
            }
        }
    }
    panic!("no progress");
}

thread_local! {
    static VISITS: RefCell<Option<Vec<(u64, usize)>>> = const { RefCell::new(None) };
}

pub(super) fn observe(rows: &Rows) {
    VISITS.with_borrow_mut(|visits| {
        if let Some(visits) = visits {
            let kept = rows.parts.iter().map(|s| s.known.proven.len()).sum();
            visits.push((TOUCHES.replace(0), kept));
        }
    });
}

/// With two columns, A is [7, 7] or [7, NULL]. Only its first count
/// is known. With either width the last column is [-1, -1] or [-1, NULL].
/// Its dictionary rejects both rows. No payload should ever arrive.
#[test]
fn rejected_stretches_drop_every_rule() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    for columns in [1, 2] {
        for nullable in [false, true] {
            let int = DType::Primitive(PType::I64, nullable.into());
            let names = ["a", "b"].into_iter().take(columns).collect();
            let dtype = DType::Struct(
                StructFields::new(names, vec![int.clone(); columns]),
                Nullability::NonNullable,
            );
            let positive = |field| {
                compare_with_mode(
                    CompareOperator::Gte,
                    CompareMode::TOTAL_ORDER,
                    col(field),
                    lit(0_i64),
                )
            };
            let filter = if columns == 1 {
                positive("a")
            } else {
                and(positive("a"), positive("b"))
            }
            .bind(&dtype)?;
            let zone = Zone {
                min: Some(7_i64.into()),
                null_count: Some(0),
                ..Default::default()
            };
            let unknown = Zone {
                min: Some(7_i64.into()),
                ..Default::default()
            };
            let bounds =
                ZoneTable::from_zones(int.clone(), [1, 2].into(), &[zone, unknown], &mut ctx)?;
            for pages in [1, 100, 10_000] {
                let ends: Arc<[u64]> = (1..=pages).map(|i| 2 * i).collect();
                let fields = (0..columns)
                    .map(|field| {
                        let ty = int.clone();
                        let bounds = bounds.clone();
                        let children = move |i| {
                            let span = Span {
                                object: field as u32,
                                offset: i as u64 * 16,
                                len: 16,
                            };
                            let leaf = if field + 1 == columns {
                                let codes = Plan::unopened(
                                    2,
                                    DType::Primitive(PType::U8, nullable.into()),
                                    Cell::read(span, |_| unreachable!()),
                                );
                                let values = ColumnPlan::resident(
                                    PrimitiveArray::from_iter([-1_i64]).into_array(),
                                );
                                ColumnPlan::dict(Arc::new(codes), values)?
                            } else {
                                Plan::unopened(2, ty.clone(), Cell::read(span, |_| unreachable!()))
                                    .with_evidence(Evidence::zones(Cell::ready(bounds.clone())))
                            };
                            Ok(Arc::new(leaf))
                        };
                        Arc::new(Plan::lazy(int.clone(), Arc::clone(&ends), children).unwrap())
                    })
                    .collect();
                let plan =
                    Plan::structure(2 * pages, dtype.clone(), Children::resident(fields), None)
                        .unwrap();
                let query = Query {
                    rows: None,
                    filter: Some(filter.clone()),
                    emit: crate::fields::Path::project(plan.dtype(), vec![]).unwrap(),
                    ordered: true,
                    wanted: Wanted::All,
                };
                let scan = Scan::open(Arc::new(plan), query, Config::new(session.clone()))?;
                let mut worker = scan.worker();
                TRIALS.set(0);
                ZONE_TRIALS.set(0);
                NULL_TRIALS.set(0);
                TOUCHES.set(0);
                VISITS.replace(Some(vec![]));
                loop {
                    match worker.step(|| 0, 1)? {
                        Progress::Continue => {}
                        Progress::Done => break,
                        _ => panic!("rejected page requested a payload or returned rows"),
                    }
                }
                let visits = VISITS.take().unwrap();
                let work = (TRIALS.get(), ZONE_TRIALS.get(), NULL_TRIALS.get());
                println!(
                    "columns={columns} nullable={nullable} pages={pages} dict/zone/null={work:?} visits={} first={:?}",
                    visits.len(),
                    &visits[..columns.min(visits.len())]
                );
                assert_eq!(visits.len(), columns * pages as usize);
                for page in visits.chunks_exact(columns) {
                    if columns == 2 {
                        assert_eq!(page[0], (1, 1))
                    }
                    assert_eq!(page[columns - 1], (1, 0));
                }
                assert_eq!(
                    work,
                    (
                        pages as usize,
                        columns * pages as usize,
                        usize::from(nullable)
                    )
                );
            }
        }
    }
    Ok(())
}

#[test]
fn last_open_row_leaves_its_sibling_without_a_rule() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let a = DType::Primitive(PType::I64, Nullability::Nullable);
    let b = DType::Primitive(PType::I64, Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(["a", "b"].into_iter().collect(), vec![a.clone(), b.clone()]),
        Nullability::NonNullable,
    );
    let gt = |field| {
        compare_with_mode(
            CompareOperator::Gt,
            CompareMode::TOTAL_ORDER,
            col(field),
            lit(0_i64),
        )
    };
    let filter = and(gt("a"), gt("b")).bind(&dtype)?;
    let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session)?;
    let mut region = Region::new(0..2);

    let positive = Zone {
        min: Some(7_i64.into()),
        ..Default::default()
    };
    let first = Zone {
        null_count: Some(0),
        ..positive.clone()
    };
    let last = Zone {
        upper: Some(InclusiveUpper((-1_i64).into())),
        ..Default::default()
    };
    for (i, (ty, zones)) in [(a, [first, positive]), (b, [Zone::default(), last])]
        .into_iter()
        .enumerate()
    {
        let table = ZoneTable::from_zones(ty, [1, 2].into(), &zones, &mut ctx)?;
        let condition = conditions.get(ConditionId(i as u32));
        let runs = Runs::zones(
            condition.fields().next().unwrap().clone(),
            0,
            &table,
            &mut ctx,
        )?;
        region.rows.learn(0..2, &runs, None, &conditions, &mut ctx);
        assert_eq!(
            region.rows.selected(Some(ConditionId(0))).len(),
            1 - i as u64
        );
        if i == 0 {
            // A cut must preserve the undecided sibling and its bounds.
            let mut right = region.child(0..2);
            let left = right.split(1, std::iter::empty());
            let kept = |r: &Region<_>| r.rows.selected(Some(ConditionId(0))).len();
            assert_eq!([kept(&left), kept(&right)], [0, 1]);
            assert_eq!(kept(&region.child(0..1)), 0);
            let mut skipped = region.child(0..2);
            skipped.skip_to(1);
            assert_eq!(kept(&skipped), 1);
        }
    }
    assert_eq!(region.rows.selected(None), RowSet::from_range(0..1));
    Ok(())
}

#[test]
fn review_one_trial_one_observation() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(["a"].into_iter().collect(), vec![int]),
        Nullability::NonNullable,
    );
    let filter = compare_with_mode(
        CompareOperator::Gt,
        CompareMode::TOTAL_ORDER,
        col("a"),
        lit(0_i64),
    )
    .bind(&dtype)?;
    let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session)?;
    let condition = conditions.get(ConditionId(0));
    let dict = PrimitiveArray::from_iter([-1_i64, 7]).into_array();
    let mut ctx = ExecutionCtx::new(session);
    for width in [14, 1] {
        let mut rows = Rows::new(0..14);
        for i in (0..14).step_by(width) {
            rows.change(i..i + width as u64, |_| {});
        }
        let runs = Runs::values(
            condition.decided_by().unwrap().clone(),
            14,
            Dictionary::from_array(&dict),
        );
        TRIALS.set(0);
        assert_eq!(
            rows.learn(0..14, &runs, None, &conditions, &mut ctx)
                .as_slice(),
            &[(ConditionId(0), 14, 0)]
        );
        assert_eq!(TRIALS.get(), 1);
    }
    Ok(())
}
