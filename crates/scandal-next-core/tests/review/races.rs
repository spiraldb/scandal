//! Interleavings that do not need permission to reach into a queue.
use std::ops::Range;
use std::sync::{Arc, Barrier, Mutex};
use std::task::Poll;
use std::thread;

use scandal_next_core::seam::{Ask, Failure, Frontier, Made, Node, Region, Selection, Step, Value, Work};
use super::toy::{Build, Rows, Toy};
use super::{Case, Disk, Scan, Config, Bank, Read, Worker, Turned, setup, span, drive};

struct Paused {
    entered: Arc<Barrier>,
    resume: Arc<Barrier>,
    rows: u64,
}

impl Frontier<Toy> for Paused {
    type Facts = usize;
    fn open(&self) -> (Range<u64>, usize) { (0..self.rows, 0) }
    fn split(&self, _: &Region, state: usize, _: u64) -> (usize, usize) { (state, state) }
    fn next(&self, r: &Region, state: &mut usize, _: &[Made<'_,Toy>], _: &dyn scandal_next_core::seam::Standings) -> Ask<Toy> {
        if r.rows == (0..2) {
            self.entered.wait();
            self.resume.wait();
        }
        if r.rows.end - r.rows.start > 1 { return Ask::Cut((r.rows.start+r.rows.end)/2); }
        let rows = Rows::all(r.rows.clone());
        let at = *state;
        *state += 1;
        match at {
            0 => {
                let b = Build::new(0, Node::root(b"test").id(), r.rows.clone());
                let (a, b2) = (self.entered.clone(), self.resume.clone());
                let pause = self.rows == 1;
                b.slot(Work::Emit, r.rows.clone(), &[], &[], move |_| {
                    if pause { a.wait(); b2.wait(); }
                    Ok(Step::Ready(Value::new(1), 17))
                }).enter()
            }
            1 => Ask::Slots(vec![(0, 0, rows)]),
            _ => Ask::Close(rows, Some((0, 0))),
        }
    }
}

fn paused(n: u64, act: impl FnOnce(&Scan<Toy, Paused>)) {
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let f = Paused { entered: entered.clone(), resume: resume.clone(), rows: n };
    let bank = Arc::new(Mutex::new(Bank::new(64, 1)));
    let s = Scan::open(f, bank.clone(), Config { workers: 2, move_ns: 1, ..Config::default() });
    thread::scope(|scope| {
        scope.spawn(|| { s.turn(&mut Worker::new(0), &||0); });
        entered.wait();
        act(&s);
        resume.wait();
    });
    if n > 1 {
        assert!(matches!(s.next(), Poll::Ready(Some(Ok(_)))));
        drive(&s, &mut Disk::default());
        for _ in 1..n { assert!(matches!(s.next(), Poll::Ready(Some(Ok(_))))); }
    } else {
        assert!(matches!(s.next(), Poll::Ready(Some(Err(Failure::Format(_))))));
    }
    assert!(s.ended());
    assert!(matches!(s.next(), Poll::Ready(None)));
    assert_eq!(bank.lock().unwrap().drawn(), 0);
}

#[test]
fn cancel_inside_weighted_recipe_cannot_post() {
    paused(1, |s| s.cancel(Failure::Format("stop".into())));
}

#[test]
fn earlier_split_reveals_head_after_tail_fills_window() {
    paused(4, |s| {
        let mut worker = Worker::new(1);
        // Permit a second claim below the high mark, just as a real
        // worker with a nonzero move price would.
        while matches!(s.turn(&mut worker, &||0), Turned::Did) {}
        assert_eq!(s.recipes(), 2);
    });
}

#[test]
fn settlement_routes_even_a_mixed_packet_after_scan_drop() {
    let (s, a, mut x) = setup(Case::Panic, 1);
    let (t, b, mut y) = setup(Case::Failed, 1);
    drive(&s, &mut x);
    drive(&t, &mut y);
    drop(s);
    assert_eq!(a.lock().unwrap().taken(), 1);
    Read::complete_all([(x.0.pop().unwrap(), Ok(Arc::from([1]))),
                        (y.0.pop().unwrap(), Err("bad".into()))], 2);
    drive(&t, &mut y);
    assert!(matches!(t.next(), Poll::Ready(Some(Err(Failure::Format(_))))));
    for bank in [a,b] {
        let b = bank.lock().unwrap();
        assert_eq!((b.drawn(), b.taken()), (0,0));
    }
}

#[test]
fn dropped_read_fails_joiner_and_refunds_once() {
    let (s, b, mut d) = setup(Case::Siblings, 1);
    drive(&s, &mut d);
    assert_eq!(d.0.len(), 1);
    d.0.clear();
    drive(&s, &mut d);
    assert!(matches!(s.next(), Poll::Ready(Some(Err(Failure::Dropped(r)))) if r == span(0)));
    assert!(d.0.is_empty());
    let bank = b.lock().unwrap();
    assert_eq!((bank.drawn(), bank.taken()), (0,0));
}

#[test]
fn late_crossing_page_survives_until_unentered_sibling_closes() {
    let bank = Arc::new(Mutex::new(Bank::new(16, 1)));
    let s = Scan::open(Case::Siblings, bank.clone(), Config::default());
    let mut d = Disk::default();
    drive(&s, &mut d);
    d.0.pop().unwrap().complete(Ok(Arc::from([1])), 1);
    drive(&s, &mut d);
    assert!(matches!(s.next(), Poll::Ready(Some(Ok(_)))));
    drive(&s, &mut d);
    assert!(matches!(s.next(), Poll::Ready(Some(Ok(_)))));
    assert_eq!(s.recipes(), 1);
    assert!(d.0.is_empty());
    assert_eq!(bank.lock().unwrap().drawn(), 0);
}

struct Partial;

impl Frontier<Toy> for Partial {
    type Facts = usize;
    fn open(&self) -> (Range<u64>, usize) { (0..1, 0) }
    fn split(&self, _: &Region, _: usize, _: u64) -> (usize, usize) { unreachable!() }
    fn next(&self, _: &Region, state: &mut usize, _: &[Made<'_,Toy>], _: &dyn scandal_next_core::seam::Standings) -> Ask<Toy> {
        let at = *state;
        *state += 1;
        match at {
            0 => Build::new(0, Node::root(b"partial").id(), 0..1)
                .slot(Work::Emit, 0..1, &[], &[extent(0..4), extent(2..6)], |args| {
                    assert_eq!(&*args.bytes[0], &[0,1,2,3]);
                    assert_eq!(&*args.bytes[1], &[2,3,4,5]);
                    if args.bytes.len() == 2 { return Ok(Step::More(vec![extent(1..5)])); }
                    assert_eq!(&*args.bytes[2], &[1,2,3,4]);
                    Ok(Step::Ready(Value::new(1), 0))
                }).enter(),
            1 => Ask::Slots(vec![(0, 0, Rows::all(0..1))]),
            _ => Ask::Close(Rows::all(0..1), Some((0, 0))),
        }
    }
}

fn extent(rows: Range<u64>) -> scandal_next_core::seam::Span {
    scandal_next_core::seam::Span::new(span(0).source, rows)
}

#[test]
fn overlapping_holes_in_reverse_order_then_more_from_both() {
    let b = Arc::new(Mutex::new(Bank::new(0, 2)));
    let s = Scan::open(Partial, b.clone(), Config::default());
    let mut d = Disk::default();
    drive(&s, &mut d);
    let reads = d.0.iter().map(|r| r.span().len()).sum::<u64>();
    assert_eq!(reads, 6);
    while let Some(r) = d.0.pop() {
        let bytes: Vec<_> = r.span().bytes.clone().map(|i| i as u8).collect();
        r.complete(Ok(bytes.into()), 2);
    }
    drive(&s, &mut d);
    assert!(d.0.is_empty());
    assert_eq!(s.recipes(), 2);
    assert!(matches!(s.next(), Poll::Ready(Some(Ok(_)))));
    assert_eq!(b.lock().unwrap().drawn(), 0);
}

#[test]
fn tail_cannot_borrow_a_second_slot_on_the_parent() {
    let b = Arc::new(Mutex::new(Bank::new(0, 2)));
    let s = Scan::open(super::Split, b.clone(), Config { workers: 2, ..Config::default() });
    let mut d = Disk::default();
    drive(&s, &mut d);
    assert_eq!(d.0.len(), 1);
    assert_eq!(d.0[0].span(), &span(2));
    d.0.pop().unwrap().complete(Ok(Arc::from([1])), 1);
    drive(&s, &mut d);
    assert_eq!(d.0.len(), 1);
    assert_eq!(d.0[0].span(), &span(0));
    d.0.pop().unwrap().complete(Ok(Arc::from([2])), 2);
    drive(&s, &mut d);
    assert!(matches!(s.next(), Poll::Ready(Some(Ok(_)))));
    assert!(matches!(s.next(), Poll::Ready(Some(Ok(_)))));
    assert_eq!(b.lock().unwrap().drawn(), 0);
}

#[test]
fn peer_receives_its_grant_when_a_different_scan_returns_a_slot() {
    let bank = Arc::new(Mutex::new(Bank::new(1,1)));
    let a = Scan::open(Case::Failed,bank.clone(),Config::default());
    let b = Scan::open(Case::Failed,bank.clone(),Config::default());
    let (tx,rx) = std::sync::mpsc::channel();
    let check = bank.clone();
    b.on_grant(move || {
        assert!(check.try_lock().is_ok());
        tx.send(()).unwrap();
    });
    let mut d = Disk::default();
    drive(&a,&mut d);
    let mut worker = Worker::new(0);
    let sleep = loop {
        match b.turn(&mut worker,&||0) {
            Turned::Did => continue,
            Turned::Idle(key) => break key,
            _ => panic!(),
        }
    };
    a.cancel(Failure::Format("stop".into()));
    assert!(rx.try_recv().is_err());
    drop(d);
    rx.try_recv().unwrap();
    assert!(!sleep.waiting());
    assert_eq!(b.events().take_wakes(),1);
}

struct ConcurrentMore;
impl Frontier<Toy> for ConcurrentMore {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..2,0) }
    fn split(&self,_:&Region,_:usize,_:u64) -> (usize,usize) { (0,0) }
    fn next(&self,r:&Region,f:&mut usize,_:&[Made<Toy>],_:&dyn scandal_next_core::seam::Standings) -> Ask<Toy> {
        if r.rows == (0..2) { return Ask::Cut(1); }
        let head = r.rows.start == 0;
        *f += 1;
        match *f {
            1 => Build::new(0,Node::root(b"page").id(),r.rows.clone())
                .slot(Work::Emit,r.rows.clone(),&[],head.then(||span(0)).as_slice(), |args| {
                    if args.bytes.is_empty() { return Ok(Step::More(vec![span(0)])); }
                    Ok(Step::Ready(Value::new(args.bytes[0][0]),0))
                }).enter(),
            2 => Ask::Slots(vec![(0,0,Rows::all(r.rows.clone()))]),
            _ => Ask::Close(Rows::all(r.rows.clone()),Some((0,0))),
        }
    }
}

// Seed 1211. A sibling returns More while the original pin is still live.
// Pause its host lookup until after the original region closes.
#[test]
fn more_overlaps_last_pin_retirement() {
    let barrier = Arc::new(Barrier::new(2));
    let b = barrier.clone();
    let first = std::sync::atomic::AtomicBool::new(true);
    let bank = Arc::new(Mutex::new(Bank::new(1,1)));
    let s = Scan::open(ConcurrentMore,bank.clone(),Config { workers: 2,..Default::default() })
        .with_resident(move |_| {
            if !first.swap(false,std::sync::atomic::Ordering::Relaxed) { b.wait(); b.wait(); }
            None
        });
    let mut w = Worker::new(0);
    assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
    let Turned::Reads(mut reads) = s.turn(&mut w,&||0) else { panic!() };
    thread::scope(|scope| {
        scope.spawn(|| { s.turn(&mut Worker::new(1),&||0); });
        barrier.wait();
        reads.pop().unwrap().complete(Ok(Arc::from([7])),1);
        s.turn(&mut w,&||2);
        barrier.wait();
    });
    let mut d = Disk::default();
    drive(&s,&mut d);
    assert!(d.0.is_empty(),"duplicate read");
    for _ in 0..2 { assert!(matches!(s.next(),Poll::Ready(Some(Ok(_))))); }
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

// Repeated placements can both find a resident slice before interning
// the same key. Refunding the redundant slice must not call a host under
// the issuing gate. The peer is already waiting for memory.
#[test]
fn peer_grant_can_reenter_the_scan_that_retired_a_resident_alias() {
    let bank = Arc::new(Mutex::new(Bank::new(1,4)));
    let peer = Scan::open(super::Split,bank.clone(),Config { workers: 2,..Config::default() });
    let s = Scan::open(Case::Siblings,bank,Config { workers: 2,..Config::default() })
        .with_resident(|_| Some(Arc::from([1])));
    let mut w = Worker::new(0);
    s.turn(&mut w,&||0);
    let (tx,rx) = std::sync::mpsc::channel();
    let (ack,done) = std::sync::mpsc::channel();
    let done = Mutex::new(done);
    let outside = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = outside.clone();
    peer.on_grant(move || {
        tx.send(()).unwrap();
        observed.store(done.lock().unwrap().recv_timeout(std::time::Duration::from_secs(2)).is_ok(),
            std::sync::atomic::Ordering::Release);
    });
    let mut d = Disk::default();
    drive(&peer,&mut d);
    assert_eq!(d.0.len(),1);
    thread::scope(|scope| {
        let scan = &s;
        scope.spawn(move || {
            rx.recv_timeout(std::time::Duration::from_secs(3)).unwrap();
            scan.ended();
            let _ = ack.send(());
        });
        s.turn(&mut w,&||1);
    });
    assert!(outside.load(std::sync::atomic::Ordering::Acquire));
}
