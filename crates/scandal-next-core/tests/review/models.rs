//! Run the actual gate transitions with a Loom lock, a host return and an
//! independently cancelling worker. No reimplementation of the scheduler.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::task::Poll;

use loom::sync::Mutex;
use loom::thread;
use std::ops::Range;
use scandal_next_core::seam::{Ask, Failure, Frontier, Made, Node, Region, Selection, Span, Standings, Step, Value, Work};
use super::toy::{Build,FILE,Rows,Toy};

use super::{Bank, Case, Config, Turned, Scan, Disk, Worker, drive};

#[test]
fn loom_settle_against_cancel() {
    let count = Arc::new(AtomicUsize::new(0));
    let runs = count.clone();
    loom::model(move || {
        runs.fetch_add(1, Relaxed);
        let (b,device) = super::device::bank(1, 1);
        let s = Arc::new(Scan::open(Case::Siblings, b.clone(), Config { workers: 2, ..Config::default() }));
        let mut d = Disk(vec![],device);
        drive(&s, &mut d);
        let read = d.0.pop().unwrap();
        let worker = s.clone();
        let ret = thread::spawn(move || {
            read.take(0).complete(Ok(Arc::from([7])), 1);
            drive(&worker, &mut d);
            assert!(d.0.is_empty());
        });
        s.cancel(Failure::Format("stop".into()));
        ret.join().unwrap();
        assert!(matches!(s.next(1), Poll::Ready(Some(Err(Failure::Format(_))))));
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
        let (s,b,d) = super::setup(Case::Panic,1);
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
        s.turn(&mut worker,&||1);
        let owned = d.1.take();
        assert_eq!(cancel.join().unwrap(),owned.len());
        drop(owned);
        assert_eq!(b.lock().unwrap().drawn(),0);
    });
}

#[test]
fn loom_landing_races_registration() {
    loom::model(|| {
        let (s,_,d) = super::setup(Case::Failed,1);
        let mut worker = super::Worker::new(0);
        assert!(matches!(s.turn(&mut worker,&||0),super::Turned::Did));
        assert!(matches!(s.turn(&mut worker,&||0),Turned::Did));
        let mut reads = d.1.take();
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
        let (bank,device) = super::device::bank(1,1);
        let scans: Vec<_> = (0..3).map(|_| Arc::new(Scan::open(Case::Siblings,
            bank.clone(),Config::default()))).collect();
        let mut d = Disk(vec![],device);
        for s in &scans { drive(s,&mut d); }
        assert_eq!(d.0.len(),1);
        let first = d.0.pop().unwrap();
        let front = scans[1].clone();
        let cancel = thread::spawn(move || front.cancel(Failure::Format("stop".into())));
        first.take(0).complete(Ok(Arc::from([1])),1);
        cancel.join().unwrap();
        // The middle scan either already committed or the device skipped it.
        while let Some(r) = d.1.take().pop() {
            assert_eq!(bank.lock().unwrap().taken(),1);
            r.take(0).complete(Ok(Arc::from([1])),2);
        }
        assert_eq!(bank.lock().unwrap().taken(),0);
        assert_eq!(scans[2].take_wakes(),1);
        drive(&scans[2],&mut d);
        assert!(matches!(scans[2].next(1),Poll::Ready(Some(Ok(_)))));
    });
    eprintln!("{} ask schedules",runs.load(Relaxed));
    assert!(runs.load(Relaxed)>1);
}

#[test]
fn loom_two_issuers_share_the_device() {
    let count = Arc::new(AtomicUsize::new(0));
    let runs = count.clone();
    loom::model(move || {
        runs.fetch_add(1,Relaxed);
        let queue = Arc::new(Mutex::new(Vec::new()));
        let device = queue.clone();
        let bank = Arc::new(Mutex::new(Bank::new(2,2,move |wave| {
            let mut queue = device.try_lock().expect("overlapping device callbacks");
            thread::yield_now();
            queue.extend(wave);
        })));
        let prepare = || {
            let scan = Scan::open(Case::Siblings,bank.clone(),Config::default());
            let mut worker = Worker::new(0);
            assert!(matches!(scan.turn(&mut worker,&||0),Turned::Did));
            move || {
                assert!(matches!(scan.turn(&mut worker,&||0),Turned::Did));
                scan
            }
        };
        let (a,b) = (prepare(),prepare());
        let peer = thread::spawn(a);
        let right = b();
        let left = peer.join().unwrap();
        let reads = std::mem::take(&mut *queue.lock().unwrap());
        assert_eq!(reads.len(),2);
        drop((left,right,reads));
        let bank = bank.lock().unwrap();
        assert_eq!((bank.taken(),bank.drawn()),(0,0));
    });
    assert!(count.load(Relaxed)>1);
}

// The first local request is already flying. Start landing it while
// another lease is preparing the interior span outside the gate. Its
// pin will either split a flight or split a settled backing.
struct Interior;

impl Frontier<Toy> for Interior {
    type Facts = u8;
    fn open(&self) -> (Range<u64>,u8) { (0..2,0) }
    fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { (0,0) }
    fn next(&self,r:&Region,phase:&mut u8,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        if r.rows == (0..2) { return Ask::Cut(1); }
        *phase += 1;
        match *phase {
            1 => {
                let bytes = if r.rows.start == 0 { 0..3 } else { 1..2 };
                let node = Node::root(b"interior").child(r.rows.start as u32);
                Build::new(0,node.id(),r.rows.clone())
                    .slot(Work::Emit,r.rows.clone(),&[],&[Span::new(FILE.source(),bytes)],|args|
                        Ok(Step::Ready(Value::new(args.bytes[0][0]),1))).enter()
            }
            2 => Ask::Slots(vec![(0,0,Rows::all(r.rows.clone()))]),
            _ => Ask::Close(Rows::all(r.rows.clone()),Some((0,0))),
        }
    }
}

#[test]
fn loom_local_pin_against_landing() {
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    loom::model(move || {
        count.fetch_add(1,Relaxed);
        let (bank,device) = super::device::bank(64,1);
        let (tx,rx) = loom::sync::mpsc::channel();
        let scan = Scan::open(Interior,bank.clone(),Config::default())
            .with_resident(move |span| {
                if span.bytes.start == 1 { tx.send(()).unwrap(); }
                None
            });
        let mut worker = Worker::new(0);
        for _ in 0..2 { assert!(matches!(scan.turn(&mut worker,&||0),Turned::Did)); }
        let mut disk = Disk(device.take(),device);
        let read = disk.0.pop().unwrap();
        let landing = thread::spawn(move || {
            rx.recv().unwrap();
            read.take(0).complete(Ok(Arc::from([7,8,9])),1);
        });
        assert!(matches!(scan.turn(&mut worker,&||0),Turned::Did));
        landing.join().unwrap();
        for expected in [7u8,8] {
            drive(&scan,&mut disk);
            assert!(disk.0.is_empty());
            let Poll::Ready(Some(Ok(batch))) = scan.next(2) else { panic!("lost landing") };
            assert_eq!(batch.value.downcast_ref::<u8>(),Some(&expected));
        }
        assert!(scan.ended());
        let bank = bank.lock().unwrap();
        assert_eq!((bank.drawn(),bank.taken()),(0,0));
    });
    assert!(runs.load(Relaxed)>1);
}
