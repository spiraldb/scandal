//! When a scan ends, and what may still happen to those who hold a part of it.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::process::Command;
use std::sync::atomic::AtomicBool;
use std::sync::{OnceLock, Weak, mpsc};
use std::time::Duration;

use super::*;

/// Until the scan fails. None if the worker has nothing more to do before that.
fn error(scan: &Rig) -> Option<String> {
    loop {
        match scan.step() {
            Err(error) => return Some(error.to_string()),
            Ok(Progress::Idle | Progress::Done) => return None,
            Ok(_) => {}
        }
    }
}

/// Every other read is still on its way.
fn fail_one(scan: &Rig, pick: impl Fn(&Read) -> bool) -> Vec<Read> {
    scan.until_idle();
    let (picked, others): (Vec<_>, Vec<_>) = scan.reads(8).into_iter().partition(pick);
    let [picked] = <[Read; 1]>::try_from(picked).unwrap_or_else(|_| panic!("one read"));
    picked.complete(scan.now(), Err(vortex_err!("bad disk")));
    assert!(!others.is_empty());
    others
}

/// Order cannot make a failure irrelevant, and a limit can.
#[test]
fn a_failure_behind_the_first_batch_is_told_at_once() {
    for limit in [None, Some(150)] {
        let plan = concat(
            [0, 1 << 20]
                .map(|start| structure(vec![leaf(&plain(), 0, start, 100)]))
                .into(),
        );
        let scan = open(
            plan,
            Setup {
                projection: vec![0],
                limit,
                ..Default::default()
            },
        );
        let others = fail_one(&scan, |read| read.span().offset > 0);
        let told = error(&scan);
        assert_eq!(told.is_some(), limit.is_none(), "{told:?}");
        others.into_iter().for_each(|read| scan.serve(read));
        assert!(error(&scan).unwrap().contains("bad disk"));
    }
}

/// What it waits for besides may never come.
#[test]
fn a_task_does_not_wait_for_the_rest_when_one_read_has_failed() {
    let far = |offset| {
        Need::Bytes(Span {
            object: METADATA,
            offset,
            len: 100,
        })
    };
    let of = |inputs| {
        structure(vec![Plan::leaf(
            100,
            Leaf {
                layout: 0,
                part: 0,
                inputs,
                likely: smallvec![],
                codec: plain(),
            },
        )])
    };
    let value = |inputs| Need::Value(Cell::new(inputs, |_| Ok(Step::Ready((), 8))).erase());
    let data = || Need::Bytes(span(0, 0, 100));
    let nested = value(vec![value(vec![far(0)]), far(1 << 30)]);
    let two = structure(vec![
        leaf(&plain(), 0, 0, 100),
        Plan::leaf(
            100,
            Leaf {
                layout: 0,
                part: 0,
                inputs: smallvec![far(0)],
                likely: smallvec![],
                codec: plain(),
            },
        ),
    ]);
    for (name, plan, columns) in [
        ("two inputs", of(smallvec![data(), far(0)]), 1),
        ("a value", of(smallvec![data(), value(vec![far(0)])]), 1),
        ("a value of a value", of(smallvec![data(), nested]), 1),
        ("two columns", two, 2),
    ] {
        let scan = open(
            plan,
            Setup {
                projection: (0..columns).collect(),
                ..Default::default()
            },
        );
        let _others = fail_one(&scan, |read| {
            read.span().object == METADATA && read.span().offset == 0
        });
        assert!(
            error(&scan).is_some_and(|error| error.contains("bad disk")),
            "{name}"
        );
    }
}

/// No read is left to give out, and no host code is asked about those that were queued.
#[test]
fn nothing_is_queued_after_the_end() {
    let broken = Arc::new(AtomicBool::new(false));
    let is_broken = Arc::clone(&broken);
    let bound = dynamic(
        CompareOperator::Lt,
        move || {
            assert!(!is_broken.load(SeqCst), "bound");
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
            ..Default::default()
        },
    );
    scan.until_idle();
    assert_eq!(scan.stats().queued_bytes, 800);
    broken.store(true, SeqCst);
    assert!(catch_unwind(AssertUnwindSafe(|| scan.reads(8))).is_err());
    assert_eq!(scan.stats().queued_bytes, 0);
    for _ in 0..2 {
        assert!(scan.workers.borrow_mut()[0].step(now, 8).is_err());
    }
}

/// The host may hold a lock that its notification takes.
#[test]
fn reads_that_are_dropped_after_the_end_notify_nobody() {
    let heard = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&heard);
    let scan = open(
        flat(0, 1000, [100; 3], false),
        Setup {
            notify: Arc::new(move || {
                count.fetch_add(1, SeqCst);
            }),
            ..Default::default()
        },
    );
    scan.until_idle();
    let mut reads = scan.reads(8);
    heard.store(0, SeqCst);
    scan.cancel(vortex_err!("enough"));
    assert_eq!(heard.load(SeqCst), 1);
    scan.serve(reads.pop().unwrap());
    drop(reads);
    scan.cancel(vortex_err!("really"));
    assert_eq!(heard.load(SeqCst), 1);
}

/// The destructor of a value may wait for a thread that uses the scan.
#[test]
fn values_are_destroyed_outside_the_scan_lock() {
    struct Dictionary(Arc<(OnceLock<Weak<Scan>>, AtomicUsize, AtomicUsize)>);
    impl Drop for Dictionary {
        fn drop(&mut self) {
            let (scan, dropped, blocked) = &*self.0;
            let Some(scan) = scan.get().and_then(Weak::upgrade) else {
                return;
            };
            let (send, heard) = mpsc::channel();
            std::thread::spawn(move || {
                scan.stats();
                let _ = send.send(());
            });
            dropped.fetch_add(1, SeqCst);
            blocked.fetch_add(
                usize::from(heard.recv_timeout(Duration::from_secs(2)).is_err()),
                SeqCst,
            );
        }
    }
    let seen = Arc::new((OnceLock::new(), AtomicUsize::new(0), AtomicUsize::new(0)));
    let weight = 1 << 20;
    let groups: Vec<_> = (0..20)
        .map(|g| {
            let seen = Arc::clone(&seen);
            let dictionary = Cell::new(
                vec![Need::Bytes(Span {
                    object: METADATA,
                    offset: g << 18,
                    len: 1 << 18,
                })],
                move |_| Ok(Step::Ready(Dictionary(Arc::clone(&seen)), weight)),
            );
            let inputs = smallvec![
                Need::Bytes(span(0, g * 100, 100)),
                Need::Value(dictionary.erase())
            ];
            structure(vec![Plan::leaf(
                100,
                Leaf {
                    layout: 0,
                    part: 0,
                    inputs,
                    likely: smallvec![],
                    codec: plain(),
                },
            )])
        })
        .collect();
    let Rig { scan, workers, .. } = open(
        concat(groups),
        Setup {
            projection: vec![0],
            memory: 4 * weight,
            ..Default::default()
        },
    );
    let scan = Arc::new(scan);
    seen.0.set(Arc::downgrade(&scan)).unwrap();
    let mut rows = 0;
    loop {
        match workers.borrow_mut()[0].step(now, 8).unwrap() {
            Progress::Output(batch) => rows += batch.array.len(),
            Progress::Reads(reads) => reads.into_iter().for_each(|read| serve(read, now())),
            Progress::Done => break,
            _ => {}
        }
    }
    let (dropped, blocked) = (seen.1.load(SeqCst), seen.2.load(SeqCst));
    assert!(
        rows == 2000 && dropped > 0 && blocked == 0,
        "{blocked} of {dropped} blocked, {rows} rows"
    );
}

/// Vortex can panic wherever an error is made. The setting is read once, so this runs in a process of its own.
#[test]
fn reading_makes_no_errors() {
    const NAME: &str = "VORTEX_PANIC_ON_ERR";
    if std::env::var_os(NAME).is_some() {
        same(
            run(&open(flat(0, 1000, [100; 3], false), Setup::default())),
            expect(1000, &[0, 1, 2], |_| true),
        );
        return;
    }
    let test = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "tests::ending::reading_makes_no_errors"])
        .env(NAME, "1")
        .output()
        .unwrap();
    assert!(
        test.status.success(),
        "{}",
        String::from_utf8_lossy(&test.stdout)
    );
}

/// An I/O thread that panics drops its read, and a host that fails then too must not abort the process.
#[test]
fn a_read_may_be_dropped_by_a_panic() {
    let armed = Arc::new(AtomicBool::new(false));
    let is_armed = Arc::clone(&armed);
    let scan = open(
        structure(vec![leaf(&plain(), 0, 0, 100)]),
        Setup {
            projection: vec![0],
            notify: Arc::new(move || assert!(!is_armed.load(SeqCst), "notify")),
            ..Default::default()
        },
    );
    scan.until_idle();
    let reads = scan.reads(1);
    armed.store(true, SeqCst);
    let panic = catch_unwind(AssertUnwindSafe(|| {
        let _reads = reads;
        panic!("the device")
    }))
    .unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"the device"));
    armed.store(false, SeqCst);
    // It is wanted again.
    assert_eq!(scan.reads(1).len(), 1);
}
