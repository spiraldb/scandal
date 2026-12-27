//! Broken plans and codecs end a scan with an error. They do not hang it.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::AtomicBool;

use super::*;

#[test]
fn a_field_of_another_length_than_its_struct_is_an_error() {
    for rows in [60, 140] {
        let codec = plain();
        let plan = structure(vec![leaf(&codec, 0, 0, 100), leaf(&codec, 1, 0, rows)]);
        let error = drain(
            &open(
                plan,
                Setup {
                    projection: vec![0, 1],
                    ..Default::default()
                },
            ),
            |_| false,
        )
        .unwrap_err();
        assert!(error.to_string().contains("100"), "{error}");
    }
}

fn caught<T>(run: impl FnOnce() -> T) -> bool {
    catch_unwind(AssertUnwindSafe(run)).is_err()
}

/// The panic unwinds one worker. Another that waits for the same leaf is notified and gets an error.
#[test]
fn a_panicking_codec_ends_the_scan() {
    let codec: Arc<dyn ErasedCodec> = Arc::new(Plain {
        panic_at: Some(10),
        ..Default::default()
    });
    let heard = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&heard);
    let notify = Arc::new(move || {
        count.fetch_add(1, SeqCst);
    });
    let scan = open(
        structure(vec![leaf(&codec, 0, 0, 100)]),
        Setup {
            projection: vec![0],
            workers: 2,
            notify,
            ..Default::default()
        },
    );
    scan.until_idle();
    assert!(matches!(scan.step_as(1), Ok(Progress::Idle)));
    scan.reads(8).into_iter().for_each(|read| scan.serve(read));
    let before = heard.load(SeqCst);
    assert!(caught(|| scan.step()));
    assert_eq!(heard.load(SeqCst), before + 1);
    (0..4).for_each(|i| assert!(scan.step_as(i % 2).is_err()));
}

/// An I/O thread may be a detached task that nobody watches, so the workers must hear of it.
#[test]
fn a_panic_on_an_io_thread_ends_the_scan() {
    let armed = Arc::new(AtomicBool::new(false));
    let ring = Arc::clone(&armed);
    let heard = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&heard);
    let notify = Arc::new(move || {
        count.fetch_add(1, SeqCst);
        assert!(!ring.load(SeqCst), "notify");
    });
    let scan = open(
        structure(vec![leaf(&plain(), 0, 0, 100)]),
        Setup {
            projection: vec![0],
            workers: 3,
            notify,
            ..Default::default()
        },
    );
    scan.until_idle();
    let reads = scan.reads(8);
    armed.store(true, SeqCst);
    heard.store(0, SeqCst);
    let panic = catch_unwind(AssertUnwindSafe(|| {
        reads.into_iter().for_each(|read| scan.serve(read))
    }))
    .unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"notify"));
    assert_eq!(
        heard.load(SeqCst),
        2,
        "once for the read and once for the panic"
    );
    (0..3).for_each(|worker| assert!(scan.step_as(worker).is_err()));
}

/// The bound is looked at before a read is handed out.
#[test]
fn a_panicking_bound_ends_the_scan() {
    let armed = Arc::new(AtomicBool::new(false));
    let value = Arc::clone(&armed);
    let bound = dynamic(
        CompareOperator::Lt,
        move || {
            assert!(!value.swap(false, SeqCst), "bound");
            Some(1000_i64.into())
        },
        int(),
        true,
        col("a"),
    );
    let scan = open(
        structure(vec![leaf(&plain(), 0, 0, 100)]),
        Setup {
            advice: vec![bound],
            projection: vec![0],
            workers: 2,
            ..Default::default()
        },
    );
    scan.until_idle();
    armed.store(true, SeqCst);
    assert!(caught(|| scan.reads(8)));
    (0..4).for_each(|i| assert!(scan.step_as(i % 2).is_err()));
}

/// The statistics need their own bytes and a value that nothing else needs. Without them that value is
/// not read any more, and the scan does without both.
#[test]
fn a_failure_wakes_whoever_waits_for_the_rest_too() {
    for workers in [1, 2] {
        let far = |offset| {
            Need::Bytes(Span {
                object: METADATA,
                offset,
                len: 100,
            })
        };
        let ends = Cell::new(vec![far(1 << 30)], |_| Ok(Step::Ready((), 8)));
        let table = Cell::new(vec![far(0), Need::Value(ends.erase())], |_| {
            Ok(Step::Ready(zones(0, 0, 1000, 100), 8))
        });
        let mut plan = flat(0, 1000, [100; 3], false);
        plan = plan.with_evidence(evidence(vec![(0, table)]));
        let scan = open(
            plan,
            Setup {
                link: MEMORY_LINK,
                filter: Some(gte(col("a"), 990)),
                workers,
                ..Default::default()
            },
        );
        let (mut out, mut offsets) = (vec![], vec![]);
        loop {
            let progress = scan.step().unwrap();
            // One at a time, so the other is still queued when the first fails.
            let reads = if matches!(progress, Progress::Idle) {
                scan.reads(1)
            } else {
                vec![]
            };
            assert!(
                !matches!(progress, Progress::Idle) || !reads.is_empty(),
                "stalled after {offsets:?}"
            );
            for read in reads {
                if read.span().object != METADATA {
                    scan.serve(read);
                    continue;
                }
                offsets.push(read.span().offset);
                read.complete(scan.now(), Err(vortex_err!("bad disk")));
            }
            match progress {
                Progress::Output(batch) => out.extend(values(&batch)),
                Progress::Done => break,
                _ => {}
            }
        }
        same(out, expect(1000, &[0, 1, 2], |row| row >= 990));
        assert_eq!(offsets, [0]);
    }
}

#[test]
fn a_child_cannot_reorder_fields_after_binding() {
    let dtype = DType::Struct(
        StructFields::new(["b", "a"].into_iter().collect(), vec![int(), int()]),
        Nullability::NonNullable,
    );
    let fields = vec![
        Arc::new(leaf(&plain(), 0, 9, 1)),
        Arc::new(leaf(&plain(), 0, 1, 1)),
    ];
    let child = Plan::structure(1, dtype, Children::resident(fields), None).unwrap();
    let child = Arc::new(child);
    assert!(Plan::<true>::concat(root(2), vec![child.clone()]).is_err());
    let plan = Plan::lazy(root(2), [1].into(), move |_| Ok(child.clone())).unwrap();
    let filter = Some(compare(CompareOperator::Eq, col("a"), lit(9_i64)));
    let scan = open(
        plan,
        Setup {
            filter,
            projection: vec![0],
            ..Default::default()
        },
    );
    drain(&scan, |_| false).unwrap_err();
}

#[test]
fn a_field_must_have_its_declared_type() {
    let child = Plan::leaf(
        1,
        Arc::new(Plain {
            null_zero: true,
            ..Default::default()
        })
        .leaf(0, span(0, 0, 1)),
    );
    let parent =
        Plan::structure(1, root(1), Children::resident(vec![Arc::new(child)]), None).unwrap();
    let scan = open(
        parent,
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    drain(&scan, |_| false).unwrap_err();
}

#[test]
fn a_lazy_concat_cannot_return_an_ancestor() {
    let visits = Arc::new(AtomicUsize::new(0));
    let cycle = Arc::new_cyclic(|ancestor: &std::sync::Weak<Plan>| {
        let (ancestor, visits) = (ancestor.clone(), visits.clone());
        Plan::lazy(root(1), [1].into(), move |_| {
            // Bound a broken traversal without depending on a timeout.
            if visits.fetch_add(1, Relaxed) > 8 {
                return Err(vortex_err!("test guard"));
            }
            Ok(Arc::new(
                Plan::concat(root(1), vec![ancestor.upgrade().unwrap()]).unwrap(),
            ))
        })
        .unwrap()
    });
    let plan = Plan::concat(root(1), vec![cycle]).unwrap();
    let scan = open(
        plan,
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    let error = drain(&scan, |_| false).unwrap_err();
    assert!(error.to_string().contains("cycle"), "{error}");
}

#[test]
fn edge_missing_resident_field() {
    let plan = Plan::structure(1, root(1), Children::resident(vec![]), None).unwrap();
    let scan = open(
        plan,
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    let error = drain(&scan, |_| false).unwrap_err();
    assert!(error.to_string().contains("field a"), "{error}");
}

#[test]
fn edge_empty_struct_still_has_rows() {
    let empty = Plan::structure(1, root(0), Children::resident(vec![]), None).unwrap();
    let ty = DType::Struct(
        StructFields::new(["s"].into_iter().collect(), vec![root(0)]),
        Nullability::NonNullable,
    );
    let plan = Plan::structure(2, ty, Children::resident(vec![Arc::new(empty)]), None).unwrap();
    let scan = open(
        plan,
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    loop {
        match scan.step() {
            Ok(Progress::Continue) => {}
            Err(error) => {
                assert!(error.to_string().contains("field s"), "{error}");
                break;
            }
            _ => panic!("accepted a short empty struct"),
        }
    }
}

#[test]
fn edge_descending_ends() {
    let error = Plan::<true>::lazy(root(1), [2, 1].into(), |_| unreachable!()).unwrap_err();
    assert!(error.to_string().contains("concat"), "{error}");
}

#[test]
fn edge_wrong_zone_extent() {
    // This table is for a different row range. Its first zone must not prune this leaf.
    let column =
        leaf(&plain(), 0, 0, 2).with_evidence(Evidence::zones(Cell::ready(zones(0, 100, 3, 1))));
    let scan = open(
        structure(vec![column]),
        Setup {
            projection: vec![0],
            filter: Some(lt(col("a"), 2)),
            ..Default::default()
        },
    );
    same(run(&scan), expect(2, &[0], |_| true));
}

#[test]
fn edge_struct_in_place_of_an_integer() {
    assert!(ColumnPlan::structure(1, int(), Children::resident(vec![]), None).is_err());
}

#[test]
fn resident_concat_checks_empty_schemas_and_overflow() {
    let group = |rows, fields| {
        Arc::new(Plan::group(rows, root(fields), Children::resident(vec![])).unwrap())
    };
    assert!(Plan::concat(root(0), vec![group(1, 0), group(0, 1)]).is_err());
    assert!(Plan::concat(root(0), vec![group(u64::MAX, 0), group(1, 0)]).is_err());
}
