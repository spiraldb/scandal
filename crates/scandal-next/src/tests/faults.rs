//! Broken plans and codecs end a scan with an error. They do not hang it.

use std::sync::atomic::AtomicBool;
use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;

#[test]
fn a_field_of_another_length_than_its_struct_is_an_error() {
    for rows in [60, 140] {
        let codec = plain();
        let mut plan = structure(vec![leaf(&codec, 0, 0, 100), leaf(&codec, 1, 0, rows)]);
        plan.rows = 100;
        let error = drain(&open(plan, Setup { projection: vec![0, 1], ..Default::default() }), |_| false).unwrap_err();
        assert!(error.to_string().contains("100"), "{error}");
    }
}

fn caught<T>(run: impl FnOnce() -> T) -> bool { catch_unwind(AssertUnwindSafe(run)).is_err() }

/// The panic unwinds one worker. Another that waits for the same leaf is notified and gets an error.
#[test]
fn a_panicking_codec_ends_the_scan() {
    let codec: Arc<dyn ErasedCodec> = Arc::new(Plain { panic_at: Some(10), ..Default::default() });
    let heard = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&heard);
    let notify = Arc::new(move || { count.fetch_add(1, SeqCst); });
    let scan = open(structure(vec![leaf(&codec, 0, 0, 100)]), Setup { projection: vec![0], workers: 2, notify, ..Default::default() });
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
    let scan = open(structure(vec![leaf(&plain(), 0, 0, 100)]), Setup { projection: vec![0], workers: 3, notify, ..Default::default() });
    scan.until_idle();
    let reads = scan.reads(8);
    armed.store(true, SeqCst);
    heard.store(0, SeqCst);
    let panic = catch_unwind(AssertUnwindSafe(|| reads.into_iter().for_each(|read| scan.serve(read)))).unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"notify"));
    assert_eq!(heard.load(SeqCst), 2, "once for the read and once for the panic");
    (0..3).for_each(|worker| assert!(scan.step_as(worker).is_err()));
}

/// The bound is looked at before a read is handed out.
#[test]
fn a_panicking_bound_ends_the_scan() {
    let armed = Arc::new(AtomicBool::new(false));
    let value = Arc::clone(&armed);
    let bound = dynamic(CompareOperator::Lt, move || { assert!(!value.swap(false, SeqCst), "bound"); Some(1000_i64.into()) }, int(), true, col("a"));
    let scan = open(structure(vec![leaf(&plain(), 0, 0, 100)]), Setup { advice: vec![bound], projection: vec![0], workers: 2, ..Default::default() });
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
        let far = |offset| Need::Bytes(Span { object: METADATA, offset, len: 100 });
        let ends = Cell::new(vec![far(1 << 30)], |_| Ok(Step::Ready((), 8)));
        let table = Cell::new(vec![far(0), Need::Value(ends.erase())], |_| Ok(Step::Ready(zones(0, 0, 1000, 100), 8)));
        let mut plan = flat(0, 1000, [100; 3], false);
        plan.evidence = evidence(vec![(0, table)]);
        let scan = open(plan, Setup { filter: Some(gte(col("a"), 990)), workers, ..Default::default() });
        let (mut out, mut offsets) = (vec![], vec![]);
        loop {
            let progress = scan.step().unwrap();
            // One at a time, so the other is still queued when the first fails.
            let reads = if matches!(progress, Progress::Idle) { scan.reads(1) } else { vec![] };
            assert!(!matches!(progress, Progress::Idle) || !reads.is_empty(), "stalled after {offsets:?}");
            for read in reads {
                // Dropped, which fails it as well.
                if read.span().object == METADATA { offsets.push(read.span().offset) } else { scan.serve(read) }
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
    let mut child = structure(vec![leaf(&plain(), 0, 9, 1), leaf(&plain(), 0, 1, 1)]);
    child.dtype = DType::Struct(StructFields::new(["b", "a"].into_iter().collect(), vec![int(), int()]), Nullability::NonNullable);
    let plan = Plan::concat(root(2), [1].into(), Children::resident(vec![Arc::new(child)]));
    let filter = Some(compare(CompareOperator::Eq, col("a"), lit(9_i64)));
    let scan = open(plan, Setup { filter, projection: vec![0], ..Default::default() });
    drain(&scan, |_| false).unwrap_err();
}

#[test]
fn a_field_must_have_its_declared_type() {
    let mut child = leaf(&plain(), 0, 0, 1);
    child.dtype = int().as_nullable();
    let scan = open(structure(vec![child]), Setup { projection: vec![0], ..Default::default() });
    drain(&scan, |_| false).unwrap_err();
}

#[test]
fn a_lazy_concat_cannot_return_an_ancestor() {
    let visits = Arc::new(AtomicUsize::new(0));
    let cycle = Arc::new_cyclic(|ancestor: &std::sync::Weak<Plan>| {
        let (ancestor, visits) = (ancestor.clone(), visits.clone());
        Plan::concat(root(1), [1].into(), Children::new(move |_| {
            // Bound a broken traversal without depending on a timeout.
            if visits.fetch_add(1, Relaxed) > 8 { return Err(vortex_err!("test guard")); }
            Ok(Arc::new(Plan::concat(root(1), [1].into(), Children::resident(vec![ancestor.upgrade().unwrap()]))))
        }))
    });
    let plan = Plan::concat(root(1), [1].into(), Children::resident(vec![cycle]));
    let scan = open(plan, Setup { projection: vec![0], ..Default::default() });
    let error = drain(&scan, |_| false).unwrap_err();
    assert!(error.to_string().contains("cycle"), "{error}");
}
