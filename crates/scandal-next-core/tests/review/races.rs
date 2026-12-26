//! Interleavings that do not need permission to reach into a queue.
use std::ops::Range;
use std::sync::{Arc, Barrier};
use std::task::Poll;
use std::thread;

use scandal_next_core::seam::{Ask, Failure, Frontier, Input, Made, Node, Region, Selection, Standings, Step, Taken, Value, Work};
use super::toy::{Build, Rows, Toy};
use super::{Case, Disk, Scan, Config, Worker, Turned, setup, span, drive};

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
    let (bank,device) = super::device::bank(64, 1);
    let s = Scan::open(f, bank.clone(), Config { workers: 2, move_ns: 1, ..Config::default() });
    thread::scope(|scope| {
        scope.spawn(|| { s.turn(&mut Worker::new(0), &||0); });
        entered.wait();
        act(&s);
        resume.wait();
    });
    if n > 1 {
        assert_eq!(s.recipes(),3,"the owner must keep and finish the ordered prefix");
        assert!(matches!(s.next(1), Poll::Ready(Some(Ok(_)))));
        drive(&s, &mut Disk(vec![],device));
        for _ in 1..n { assert!(matches!(s.next(1), Poll::Ready(Some(Ok(_))))); }
    } else {
        assert!(matches!(s.next(1), Poll::Ready(Some(Err(Failure::Format(_))))));
    }
    assert!(s.ended());
    assert!(matches!(s.next(1), Poll::Ready(None)));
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
    Taken::complete_all([(x.0.pop().unwrap().take(0), Ok(Arc::from([1]))),
                        (y.0.pop().unwrap().take(0), Err("bad".into()))], 2);
    drive(&t, &mut y);
    assert_eq!(y.0.len(),1);
    y.0.pop().unwrap().take(0).complete(Err("retry".into()),3);
    drive(&t,&mut y);
    assert!(matches!(t.next(3), Poll::Ready(Some(Err(Failure::Format(e)))) if e == "retry"));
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
    assert!(matches!(s.next(1), Poll::Ready(Some(Err(Failure::Dropped(r)))) if r == span(0)));
    assert!(d.0.is_empty());
    let bank = b.lock().unwrap();
    assert_eq!((bank.drawn(), bank.taken()), (0,0));
}

#[test]
fn late_crossing_page_survives_until_unentered_sibling_closes() {
    let (bank,device) = super::device::bank(16, 1);
    let s = Scan::open(Case::Siblings, bank.clone(), Config::default());
    let mut d = Disk(vec![],device);
    drive(&s, &mut d);
    d.0.pop().unwrap().take(0).complete(Ok(Arc::from([1])), 1);
    drive(&s, &mut d);
    assert!(matches!(s.next(1), Poll::Ready(Some(Ok(_)))));
    drive(&s, &mut d);
    assert!(matches!(s.next(1), Poll::Ready(Some(Ok(_)))));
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
    let (b,device) = super::device::bank(0, 2);
    let s = Scan::open(Partial, b.clone(), Config::default());
    let mut d = Disk(vec![],device);
    drive(&s, &mut d);
    let reads = d.0.iter().map(|r| r.span().len()).sum::<u64>();
    assert_eq!(reads, 6);
    while let Some(r) = d.0.pop() {
        let bytes: Vec<_> = r.span().bytes.clone().map(|i| i as u8).collect();
        r.take(0).complete(Ok(bytes.into()), 2);
    }
    drive(&s, &mut d);
    assert!(d.0.is_empty());
    assert_eq!(s.recipes(), 2);
    assert!(matches!(s.next(1), Poll::Ready(Some(Ok(_)))));
    assert_eq!(b.lock().unwrap().drawn(), 0);
}

#[test]
fn tail_cannot_borrow_a_second_slot_on_the_parent() {
    let (b,device) = super::device::bank(0, 2);
    let s = Scan::open(super::Split, b.clone(), Config { workers: 2, ..Config::default() });
    let mut d = Disk(vec![],device);
    drive(&s, &mut d);
    assert_eq!(d.0.len(), 1);
    assert_eq!(d.0[0].span(), &span(2));
    d.0.pop().unwrap().take(0).complete(Ok(Arc::from([1])), 1);
    drive(&s, &mut d);
    assert_eq!(d.0.len(), 1);
    assert_eq!(d.0[0].span(), &span(0));
    d.0.pop().unwrap().take(0).complete(Ok(Arc::from([2])), 2);
    drive(&s, &mut d);
    assert!(matches!(s.next(1), Poll::Ready(Some(Ok(_)))));
    assert!(matches!(s.next(1), Poll::Ready(Some(Ok(_)))));
    assert_eq!(b.lock().unwrap().drawn(), 0);
}

#[test]
fn peer_receives_its_grant_when_a_different_scan_returns_a_slot() {
    let (bank,device) = super::device::bank(1,1);
    let a = Scan::open(Case::Failed,bank.clone(),Config::default());
    let b = Scan::open(Case::Failed,bank.clone(),Config::default());
    let mut d = Disk(vec![],device);
    drive(&a,&mut d);
    let mut worker = Worker::new(0);
    loop {
        match b.turn(&mut worker,&||0) {
            Turned::Did => continue,
            Turned::Idle => break,
            _ => panic!(),
        }
    };
    a.cancel(Failure::Format("stop".into()));
    assert_eq!(b.take_wakes(),0);
    d.0.clear();
    let mut refill = d.1.take();
    assert_eq!(refill.len(),1);
    assert_eq!(b.take_wakes(),0);
    refill.pop().unwrap().take(0).complete(Ok(Arc::from([1])),2);
    assert_eq!(bank.lock().unwrap().taken(),0);
    assert_eq!(b.take_wakes(),1);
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
    let (bank,device) = super::device::bank(1,1);
    let s = Scan::open(ConcurrentMore,bank.clone(),Config { workers: 2,..Default::default() })
        .with_resident(move |_| {
            if !first.swap(false,std::sync::atomic::Ordering::Relaxed) { b.wait(); b.wait(); }
            None
        });
    let mut w = Worker::new(0);
    assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
    assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
    let mut reads = device.take();
    thread::scope(|scope| {
        scope.spawn(|| { s.turn(&mut Worker::new(1),&||0); });
        barrier.wait();
        reads.pop().unwrap().take(0).complete(Ok(Arc::from([7])),1);
        s.turn(&mut w,&||2);
        barrier.wait();
    });
    let mut d = Disk(vec![],device);
    drive(&s,&mut d);
    assert!(d.0.is_empty(),"duplicate read");
    for _ in 0..2 { assert!(matches!(s.next(1),Poll::Ready(Some(Ok(_))))); }
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

// A redundant immutable hit is refunded outside the gate. The bank
// retains no owning reference to either scan.
#[test]
fn retiring_a_resident_alias_releases_the_bank() {
    let (bank,device) = super::device::bank(1,4);
    let scan = Scan::open(Case::Siblings,bank.clone(),Config { workers: 2,..Config::default() })
        .with_resident(|_| Some(Arc::from([1])));
    drive(&scan,&mut Disk(vec![],device));
    assert_eq!(bank.try_lock().unwrap().drawn(),0);
    drop(scan);
    assert_eq!(Arc::strong_count(&bank),1);
}

// The host can wait on one flight indefinitely. Once the other has
// failed, no bytes on that flight can change the answer for this slot.
struct BrokenPage(bool);

impl Frontier<Toy> for BrokenPage {
    type Facts = u8;

    fn open(&self) -> (Range<u64>, u8) { (0..1, 0) }
    fn split(&self, _: &Region, _: u8, _: u64) -> (u8,u8) { unreachable!() }

    fn next(&self, _: &Region, phase: &mut u8, made: &[Made<Toy>], _: &dyn Standings) -> Ask<Toy> {
        let rows = Rows::all(0..1);
        *phase += 1;
        match *phase {
            1 => {
                let node = Node::root(b"broken");
                let mut page = Build::new(0,node.id(),0..1)
                    .slot(Work::Cell(node.declare()),0..1,&[],&[span(0),span(3)],|_| unreachable!())
                    .slot(Work::Emit,0..1,&[Input { scope:0, slot:0, required:!self.0 }],&[],|args| {
                        assert!(args.values[0].is_none());
                        Ok(Step::Ready(Value::new(42),1))
                    });
                page.0.seal();
                if self.0 { page.0.evidence(0); }
                page.enter()
            }
            2 => Ask::Slots(vec![(0,0,rows.clone()),(0,1,rows)]),
            _ => {
                assert_eq!(made.len(),2);
                Ask::Close(rows,Some((0,1)))
            }
        }
    }
}

#[test]
fn failed_piece_wakes_a_sealed_page_before_the_other_flight() {
    let mut wakes = vec![];
    for optional in [false,true] {
        let (bank,device) = super::device::bank(2,2);
        let scan = Scan::open(BrokenPage(optional),bank.clone(),Config::default());
        let mut disk = Disk(vec![],device);
        drive(&scan,&mut disk);
        assert_eq!(disk.0.len(),2);
        assert_eq!(scan.take_wakes(),0);
        disk.0.pop().unwrap().take(0).complete(Err("bad".into()),1);
        let wake = scan.take_wakes();
        wakes.push(wake);
        if wake == 0 {
            // Finish both variants so we can distinguish a late wake
            // from a lost result or a leak of the remaining credit.
            disk.0.pop().unwrap().take(0).complete(Ok(Arc::from([7])),2);
            assert_eq!(scan.take_wakes(),1);
        }
        drive(&scan,&mut disk);
        match scan.next(2) {
            Poll::Ready(Some(Ok(b))) if optional => assert_eq!(b.value.downcast_ref::<i32>(),Some(&42)),
            Poll::Ready(Some(Err(Failure::Format(e)))) if !optional => assert_eq!(e,"bad"),
            _ => panic!("failed page still waiting"),
        }
        assert!(scan.ended());
        assert_eq!(bank.lock().unwrap().drawn(),disk.0.len());
        drop(disk);
        let b = bank.lock().unwrap();
        assert_eq!((b.drawn(),b.taken()),(0,0));
    }
    assert_eq!(wakes,[1,1],"required and optional wakes after the failure alone");
}
