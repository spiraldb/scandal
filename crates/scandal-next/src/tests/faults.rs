//! Broken plans and codecs end a scan with an error. They do not hang it.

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
