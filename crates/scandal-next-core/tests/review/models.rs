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

#[test]
fn loom_cancel_at_issue_commit() {
    loom::model(|| {
        let (s,b,_) = super::setup(Case::Panic,1);
        let mut worker = super::Worker::new(0);
        assert!(matches!(s.turn(&mut worker,&||0),super::Turned::Did));
        let s = Arc::new(s);
        let other = s.clone();
        let bank = b.clone();
        let cancel = thread::spawn(move || {
            other.cancel(Failure::Format("stop".into()));
            let taken = bank.lock().unwrap().taken();
            taken
        });
        let result = s.turn(&mut worker,&||1);
        let owned = match &result { super::Turned::Reads(v) => v.len(), _ => 0 };
        assert_eq!(cancel.join().unwrap(),owned);
        drop(result);
        assert_eq!(b.lock().unwrap().drawn(),0);
    });
}

#[test]
fn loom_landing_races_registration() {
    loom::model(|| {
        let (s,_,mut d) = super::setup(Case::Failed,1);
        drive(&s,&mut d);
        let read = d.0.pop().unwrap();
        let ret = thread::spawn(move || drop(read));
        let turn = s.turn(&mut super::Worker::new(0),&||0);
        ret.join().unwrap();
        if let super::Turned::Idle(key) = turn {
            assert!(!key.waiting());
            assert_eq!(s.events().take_wakes(),1);
        }
    });
}
