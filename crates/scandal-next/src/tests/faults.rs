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
    let codec: Arc<dyn Codec> = Arc::new(Plain { panic_at: Some(10), ..Default::default() });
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
