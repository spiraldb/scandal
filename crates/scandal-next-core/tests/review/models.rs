//! Run the actual gate transitions with a Loom lock, a host return and an
//! independently cancelling worker. No reimplementation of the scheduler.
use std::sync::Arc;
use loom::sync::Mutex;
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
        let (s,_,_) = super::setup(Case::Failed,1);
        let mut worker = super::Worker::new(0);
        assert!(matches!(s.turn(&mut worker,&||0),super::Turned::Did));
        let super::Turned::Reads(mut reads) = s.turn(&mut worker,&||0) else { panic!() };
        let read = reads.pop().unwrap();
        let ret = thread::spawn(move || drop(read));
        let turn = s.turn(&mut super::Worker::new(0),&||0);
        ret.join().unwrap();
        if let super::Turned::Idle = turn {
            assert_eq!(s.take_wakes(),1);
        }
    });
}

#[test]
fn loom_ask_next_scan_while_front_ends() {
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    loom::model(move || {
        count.fetch_add(1,Relaxed);
        let bank = Arc::new(Mutex::new(Bank::new(1,1)));
        let scans: Vec<_> = (0..3).map(|_| Arc::new(Scan::open(Case::Siblings,
            bank.clone(),Config::default()))).collect();
        let mut d = Disk::default();
        for s in &scans { drive(s,&mut d); }
        assert_eq!(d.0.len(),1);
        let first = d.0.pop().unwrap();
        let front = scans[1].clone();
        let cancel = thread::spawn(move || front.cancel(Failure::Format("stop".into())));
        let mut next = first.complete(Ok(Arc::from([1])),1);
        cancel.join().unwrap();
        // The middle scan either already committed or the device skipped it.
        while let Some(r) = next.pop() {
            assert_eq!(bank.lock().unwrap().taken(),1);
            next.extend(r.complete(Ok(Arc::from([1])),2));
        }
        assert_eq!(bank.lock().unwrap().taken(),0);
        assert_eq!(scans[2].take_wakes(),1);
        drive(&scans[2],&mut d);
        assert!(matches!(scans[2].next(),Poll::Ready(Some(Ok(_)))));
    });
    eprintln!("{} ask schedules",runs.load(Relaxed));
    assert!(runs.load(Relaxed)>1);
}
