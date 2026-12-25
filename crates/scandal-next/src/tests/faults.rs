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

/// The panic unwinds one worker. Another that waits for the same leaf is woken and gets an error.
#[test]
fn a_panicking_codec_ends_the_scan() {
    let codec: Arc<dyn Codec> = Arc::new(Plain { panic_at: Some(10), ..Default::default() });
    let scan = open(structure(vec![leaf(&codec, 0, 0, 100)]), Setup { projection: vec![0], workers: 2, ..Default::default() });
    let wakes = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&wakes);
    scan.set_wake(Arc::new(move |wake| { count.fetch_add(usize::from(wake == Wake::Step), SeqCst); }));
    let mut ctx = ExecutionCtx::new(session());
    while !matches!(scan.step(&mut ctx).unwrap(), Progress::Idle) {}
    // The second worker. A read wakes one of them, and the panic must wake the other.
    assert!(matches!(scan.step(&mut ctx), Ok(Progress::Idle)));
    for read in scan.take_reads(8) {
        scan.complete(read.id, Ok(answer(read)));
    }
    let woken = wakes.load(SeqCst);
    assert_eq!(woken, 1);
    assert!(catch_unwind(AssertUnwindSafe(|| scan.step(&mut ctx))).is_err());
    assert_eq!(wakes.load(SeqCst), 2);
    assert!(scan.step(&mut ctx).is_err());
    assert!(matches!(scan.step(&mut ctx), Ok(Progress::Done)));
}

/// An I/O thread may be a detached task that nobody watches, so the workers must hear of it.
#[test]
fn a_panic_on_an_io_thread_ends_the_scan() {
    for in_wake in [false, true] {
        let armed = Arc::new(AtomicBool::new(false));
        let (value, ring) = (Arc::clone(&armed), Arc::clone(&armed));
        let bound = dynamic(CompareOperator::Lt, move || { assert!(in_wake || !value.swap(false, SeqCst), "bound"); Some(1000_i64.into()) }, int(), true, col("a"));
        let scan = open(structure(vec![leaf(&plain(), 0, 0, 100)]), Setup { filter: Some(bound), projection: vec![0], workers: 3, ..Default::default() });
        let wakes = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&wakes);
        scan.set_wake(Arc::new(move |wake| if wake == Wake::Step {
            let n = count.fetch_add(1, SeqCst);
            assert!(!in_wake || !ring.load(SeqCst), "wake {n}");
        }));
        let mut ctx = ExecutionCtx::new(session());
        while !matches!(scan.step(&mut ctx).unwrap(), Progress::Idle) {}
        // Two more workers.
        (0..2).for_each(|_| assert!(matches!(scan.step(&mut ctx), Ok(Progress::Idle))));
        let reads = if in_wake { scan.take_reads(8) } else { vec![] };
        armed.store(true, SeqCst);
        let io = || if in_wake { reads.into_iter().for_each(|read| scan.complete(read.id, Ok(answer(read)))) } else { drop(scan.take_reads(8)) };
        let panic = catch_unwind(AssertUnwindSafe(io)).unwrap_err();
        if in_wake { assert_eq!(panic.downcast_ref::<String>().unwrap(), "wake 0") }
        assert_eq!(wakes.load(SeqCst), 3, "everyone who was idle");
        assert!(scan.step(&mut ctx).is_err());
        assert!(matches!(scan.step(&mut ctx), Ok(Progress::Done)));
    }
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
        let (mut ctx, mut out, mut offsets) = (ExecutionCtx::new(session()), vec![], vec![]);
        loop {
            let progress = scan.step(&mut ctx).unwrap();
            // One at a time, so the other is still queued when the first fails.
            let reads = if matches!(progress, Progress::Idle) { scan.take_reads(1) } else { vec![] };
            assert!(!matches!(progress, Progress::Idle) || !reads.is_empty(), "stalled after {offsets:?}");
            for read in reads {
                let bytes = if read.span.object == METADATA { offsets.push(read.span.offset); Err(vortex_err!("injected")) } else { Ok(answer(read)) };
                scan.complete(read.id, bytes);
            }
            match progress {
                Progress::Batch(batch) => out.extend(values(&batch)),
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
