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
