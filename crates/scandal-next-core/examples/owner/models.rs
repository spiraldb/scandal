//! Run the actual gate transitions with a Loom lock, a host return and an
//! independently cancelling worker. No reimplementation of the scheduler.
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::task::Poll;

use loom::thread;
use scandal_next_core::seam::Failure;

use super::{Case, Config, Bank, Scan, Disk, drive};

#[test]
fn loom_settle_against_cancel() {
    let count = Arc::new(AtomicUsize::new(0));
    let runs = count.clone();
    loom::model(move || {
        runs.fetch_add(1, Relaxed);
        let b = Arc::new(Mutex::new(Bank::new(1, 1)));
        let s = Arc::new(Scan::open(Case::Siblings, b.clone(), Config { workers: 2, ..Config::default() }));
        let mut d = Disk::default();
        drive(&s, &mut d);
        let read = d.0.pop().unwrap();
        let worker = s.clone();
        let ret = thread::spawn(move || {
            read.complete(Ok(Arc::from([7])), 1);
            drive(&worker, &mut d);
            assert!(d.0.is_empty());
        });
        s.cancel(Failure::Format("stop".into()));
        ret.join().unwrap();
        assert!(matches!(s.next(), Poll::Ready(Some(Err(Failure::Format(_))))));
        let bank = b.lock().unwrap();
        assert_eq!((bank.drawn(), bank.taken()), (0,0));
        assert!(s.recipes() <= 1);
    });
    eprintln!("{} schedules", count.load(Relaxed));
    assert!(count.load(Relaxed) > 1);
}
