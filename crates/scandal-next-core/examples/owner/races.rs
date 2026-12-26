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
    fn next(&self, r: &Region, state: &mut usize, _: &[Made<'_,Toy>]) -> Ask<Toy> {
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
    fn next(&self, _: &Region, state: &mut usize, _: &[Made<'_,Toy>]) -> Ask<Toy> {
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
    let s = Scan::open(Partial, b.clone(), Config::default()).with_grain(1);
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
