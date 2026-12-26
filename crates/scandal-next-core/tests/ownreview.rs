//! Public API counterexamples, each judged in reports/owner-review.md. Run with cargo +ohm test -p scandal-next-core --test ownreview.
#![cfg(not(all(loom, feature = "loom")))]
mod toy;

use std::cell::{Cell, RefCell};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use scandal_next_core::{Bank, Budget, Config, Scan, Turned, Worker};
use scandal_next_core::seam::{Ask, Frontier, Made, Node, Read, Region, Selection, Span, Standings, Step, Value, Work};
use toy::{Build, FILE, Rows, Toy};

type Table = Scan<Toy, Walk>;
fn bank(bytes: usize, slots: usize) -> Budget { Arc::new(Mutex::new(Bank::new(bytes, slots))) }
fn span(i: u64) -> Span { Span::new(FILE.source(), i..i+1) }
fn turn(s: &Table, id: usize) -> Turned<'_, Toy> { s.turn(&mut Worker::new(id), &|| 0) }
fn start(s: &Table) -> Read<Toy> {
    assert!(matches!(turn(s, 0), Turned::Did));
    let Turned::Reads(mut reads) = turn(s, 0) else { panic!("no first read") };
    assert_eq!(reads.len(), 1);
    reads.pop().unwrap()
}

enum Walk { One, Prune, ChangeHead, Alias, Fan(usize), Fail, Tiny }

impl Frontier<Toy> for Walk {
    type Facts = usize;
    fn open(&self) -> (Range<u64>, usize) {
        let n = match self {
            Walk::ChangeHead => 3, Walk::Fail => 2, Walk::Tiny => 128, _ => 1,
        };
        (0..n, 0)
    }
    fn split(&self, _: &Region, _: usize, _: u64) -> (usize, usize) { (0, 0) }
    fn next(&self, r: &Region, phase: &mut usize, _: &[Made<Toy>], _: &dyn Standings) -> Ask<Toy> {
        let i = r.rows.start;
        if r.rows.end > i+1 { return Ask::Cut(i+1); }
        let rows = Rows::all(r.rows.clone());
        *phase += 1;
        let prune = matches!(self, Walk::Prune);
        match *phase {
            1 => {
                let node = Node::root(b"group").child(i as u32);
                let mut b = Build::new(0, node.id(), r.rows.clone());
                b.0.seal();
                let spans = match self {
                    Walk::Fan(n) => (0..*n as u64).map(|k| span(2*k)).collect(),
                    Walk::Fail => vec![],
                    _ => vec![span(i)],
                };
                let fail = matches!(self, Walk::Fail) && i == 0;
                let alias = matches!(self, Walk::Alias);
                b = b.slot(Work::Emit, r.rows.clone(), &[], &spans, move |x| {
                    if fail { return Err("bad input".into()); }
                    if alias { return Ok(Step::Ready(Value::new(x.bytes[0].clone()), x.bytes[0].len())); }
                    Ok(Step::Ready(Value::new(i), 0))
                });
                if matches!(self, Walk::ChangeHead) && i == 1 { b.0.evidence(0); }
                if prune {
                    b = b.slot(Work::Cell(node.declare()), r.rows.clone(), &[], &[span(2)],
                        |_| Ok(Step::Ready(Value::new(()), 0)));
                    b.0.evidence(1);
                }
                b.enter()
            }
            2 if prune => Ask::Slots(vec![(0, 0, rows.clone()), (0, 1, rows)]),
            2 => Ask::Slots(vec![(0, 0, rows)]),
            _ if matches!(self, Walk::ChangeHead) && i == 0 => Ask::Close(rows, None),
            _ => Ask::Close(rows, Some((0, 0))),
        }
    }
}

// The first result makes A's evidence redundant. Even after every worker
// retries, B cannot fly until A's unrelated output is consumed or cancelled.
#[test]
fn withdrawn_evidence_must_pass_the_slot_to_the_peer() {
    let budget = bank(8, 1);
    let a = Scan::open(Walk::Prune, budget.clone(), Config::default());
    let b = Scan::open(Walk::One, budget.clone(), Config::default());
    let read = start(&a);
    assert!(matches!(turn(&b, 0), Turned::Did));
    assert!(matches!(turn(&b, 0), Turned::Idle(_)));
    read.complete(Ok(Arc::from([1])), 1);
    assert!(matches!(turn(&a, 0), Turned::Did));
    assert!(matches!(turn(&a, 0), Turned::Idle(_)));
    assert_eq!(budget.lock().unwrap().taken(), 0);
    let granted = matches!(turn(&b, 0), Turned::Reads(_));
    if !granted {
        drop(a);
        assert!(matches!(turn(&b, 0), Turned::Reads(_)));
    }
    assert!(granted, "a closed region still reserves the only free slot");
}

// The issue snapshot sees a running or ready head, then a direct tail and
// evidence. Retire the head before validation. The evidence now owns debt.
// No flight, output or remaining permit can enable a retry by either worker.
#[test]
fn head_changes_between_sort_and_commit() {
    let budget = bank(0, 2);
    let s = Scan::open(Walk::ChangeHead, budget.clone(), Config { workers: 3, ..Config::default() });
    let read = start(&s);
    assert!(matches!(turn(&s, 0), Turned::Did));
    assert!(matches!(turn(&s, 0), Turned::Did));
    read.complete(Ok(Arc::from([1])), 1);
    let peers = RefCell::new(vec![]);
    let ticks = Cell::new(0);
    let result = s.turn(&mut Worker::new(0), &|| {
        ticks.set(ticks.get()+1);
        if ticks.get() == 2 {
            assert!(matches!(turn(&s, 1), Turned::Did));
            for id in [1, 2] {
                let Turned::Idle(key) = turn(&s, id) else { panic!("expected idle peer") };
                peers.borrow_mut().push(key);
            }
        }
        2
    });
    assert!(!s.ended());
    assert_eq!(peers.borrow().len(), 2);
    assert!(peers.borrow().iter().all(|k| k.waiting()));
    if let Turned::Idle(key) = result {
        assert!(key.waiting());
        assert_eq!(s.events().take_wakes(), 0);
        assert!(s.next().is_pending());
        assert_eq!(budget.lock().unwrap().taken(), 0);
        panic!("all active workers asleep, no flight, no output, no wake");
    }
}

// Judged a wrong expectation as first written: the recipe declared no weight
// for a value that holds one byte. With the weight Step::Ready asks for, the
// queued output stays charged after its backing is refunded.
#[test]
fn queued_zero_copy_emit_keeps_its_declared_charge() {
    let budget = bank(1, 1);
    let s = Scan::open(Walk::Alias, budget.clone(), Config::default());
    let bytes: Arc<[u8]> = Arc::from([1]);
    let weak = Arc::downgrade(&bytes);
    start(&s).complete(Ok(bytes), 1);
    assert!(matches!(turn(&s, 0), Turned::Did));
    assert_eq!(weak.strong_count(), 1);
    let drawn = budget.lock().unwrap().drawn();
    assert!(matches!(s.next(), Poll::Ready(Some(Ok(_)))));
    assert_eq!(weak.strong_count(), 0);
    assert_eq!(drawn, 1);
}

// All 32 workers park on a single remaining read. Returning the first
// slot grants the issuer and independently signals the very same hole.
#[test]
fn one_issuable_region_needs_only_one_wake() {
    let s = Scan::open(Walk::Fan(2), bank(8, 1), Config { workers: 32, ..Config::default() });
    let first = start(&s);
    let keys: Vec<_> = (0..32).map(|id| {
        let Turned::Idle(k) = turn(&s, id) else { panic!() };
        k
    }).collect();
    first.complete(Ok(Arc::from([0])), 1);
    let wakes = s.events().take_wakes();
    assert_eq!(keys.iter().filter(|k| !k.waiting()).count(), wakes.count_ones() as usize);
    assert_eq!(wakes.count_ones(), 1, "one remaining read, no runnable CPU job");
}

// Judged a wrong expectation as first written: its clock stood still. A lease
// is bounded by a millisecond on the clock, whatever the host said of grain.
#[test]
fn a_wrong_grain_is_bounded_by_the_clock() {
    let s = Scan::open(Walk::Tiny, bank(0, 1), Config { batch_ns: 500_000, ..Config::default() })
        .with_grain(64).with_resident(|_| Some(Arc::from([0])));
    let now = Cell::new(0);
    let clock = || { now.set(now.get()+125_000); now.get() };
    assert!(matches!(s.turn(&mut Worker::new(0), &clock), Turned::Did));
    assert!(s.recipes() <= 4, "{} recipes before the first take", s.recipes());
}

// Judged a wrong expectation as first written, one read at a time. The head
// can run only with all four, so one round trip must carry all four. Marks
// count regions to feed, not reads.
#[test]
fn the_head_gets_all_it_needs_in_one_round_trip() {
    let budget = bank(0, 4);
    let a = Scan::open(Walk::Fan(4), budget.clone(), Config::default());
    let b = Scan::open(Walk::One, budget.clone(), Config::default());
    assert!(matches!(turn(&a, 0), Turned::Did));
    assert!(matches!(turn(&b, 0), Turned::Did));
    let Turned::Reads(reads) = turn(&a, 0) else { panic!() };
    assert_eq!(reads.len(), 4);
}

// No host decision is possible between items of a drain. A failed emit
// and Ask::Fail are documented to fail at the same boundary (seam/mod.rs).
#[test]
fn one_drain_must_not_cross_a_failed_emit() {
    let s = Scan::open(Walk::Fail, bank(0, 1), Config { workers: 2, ..Config::default() });
    for _ in 0..2 { assert!(matches!(turn(&s, 0), Turned::Did)); }
    let Poll::Ready(items) = s.drain(1) else { panic!() };
    assert!(items[0].is_err());
    assert_eq!(items.len(), 1, "delivered a success past a required error");
}

// A grant listener may own a peer scan. Releasing its final reference
// under the bank would reenter the same lock. Probe with try_lock instead.
#[test]
fn listener_destructor_can_take_the_bank() {
    struct Listener(Budget, std::sync::mpsc::Sender<bool>);
    impl Drop for Listener {
        fn drop(&mut self) { self.1.send(self.0.try_lock().is_ok()).unwrap(); }
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let budget = bank(1, 1);
    let s = Scan::open(Walk::One, budget.clone(), Config::default());
    let listener = Listener(budget, tx);
    s.on_grant(move || { std::hint::black_box(&listener); });
    drop(s);
    assert!(rx.try_recv().unwrap(), "host destructor under bank lock");
}

// Regions of one row, each one read at 2*row. Rank orders an unordered scan.
struct Tiles { rows: u64, rank: fn(u64) -> u64, none: Option<u64>, evidence: bool, order: Arc<Mutex<Vec<u64>>> }
impl Tiles {
    fn new(rows: u64) -> Self { Self { rows, rank: |i| i, none: None, evidence: false, order: Arc::default() } }
}
impl Frontier<Toy> for Tiles {
    type Facts = usize;
    fn open(&self) -> (Range<u64>, usize) { (0..self.rows, 0) }
    fn split(&self, _: &Region, _: usize, _: u64) -> (usize, usize) { (0, 0) }
    fn rank(&self, r: &Region, _: &usize) -> u64 { r.rows.clone().map(self.rank).min().unwrap() }
    fn next(&self, r: &Region, phase: &mut usize, _: &[Made<Toy>], _: &dyn Standings) -> Ask<Toy> {
        let (i, n) = (r.rows.start, r.rows.end-r.rows.start);
        let rows = Rows::all(r.rows.clone());
        *phase += 1;
        // One shared scope of the whole table, of which each region may buy the evidence.
        if self.evidence && n == self.rows && *phase == 1 {
            let node = Node::root(b"zones");
            let mut b = Build::new(0, node.id(), r.rows.clone())
                .slot(Work::Cell(node.declare()), r.rows.clone(), &[], &[span(99)], |_| Ok(Step::Ready(Value::new(()), 0)));
            b.0.evidence(0);
            return b.enter();
        }
        if n > 1 { return Ask::Cut((r.rows.start+r.rows.end)/2); }
        match *phase {
            1 => {
                let mut b = Build::new(1, Node::root(b"tile").child(i as u32).id(), r.rows.clone());
                b.0.seal();
                let order = self.order.clone();
                b.slot(Work::Emit, r.rows.clone(), &[], &[span(2*i)], move |_| {
                    order.lock().unwrap().push(i);
                    Ok(Step::Ready(Value::new(i), 0))
                }).enter()
            }
            2 if self.evidence => Ask::Slots(vec![(1, 0, rows), (0, 0, Rows::all(0..self.rows))]),
            2 => Ask::Slots(vec![(1, 0, rows)]),
            _ if self.none == Some(i) => Ask::Close(rows, None),
            _ => Ask::Close(rows, Some((1, 0))),
        }
    }
}

fn settle(s: &Scan<Toy, Tiles>, w: &mut Worker, reads: &mut Vec<Read<Toy>>) {
    for _ in 0..200 {
        match s.turn(w, &|| 0) {
            Turned::Did => {}
            Turned::Reads(r) => reads.extend(r),
            _ => return,
        }
    }
    panic!("busy");
}

// No evidence this time: an order by rank. The best region is in flight at
// the snapshot, lands, is ruled out and leaves. The next best sorts by row
// behind a region that may not borrow, and that refusal ends the batch.
#[test]
fn ranked_head_changes_between_sort_and_commit() {
    let budget = bank(0, 1);
    let f = Tiles { rank: |i| [0, 2, 1][i as usize], none: Some(0), ..Tiles::new(3) };
    let s = Scan::open(f, budget.clone(), Config { workers: 3, ordered: false, ..Config::default() });
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&s, &mut w, &mut reads);
    assert_eq!(reads.len(), 1);
    let read = Cell::new(reads.pop());
    let ticks = Cell::new(0);
    let peers = RefCell::new(vec![]);
    let result = s.turn(&mut w, &|| {
        ticks.set(ticks.get()+1);
        if ticks.get() == 2 {
            read.take().unwrap().complete(Ok(Arc::from([1])), 1);
            assert!(matches!(s.turn(&mut Worker::new(1), &|| 0), Turned::Did));
            for id in [1, 2] {
                let Turned::Idle(key) = s.turn(&mut Worker::new(id), &|| 0) else { panic!("expected idle peer") };
                peers.borrow_mut().push(key);
            }
        }
        2
    });
    assert_eq!(peers.borrow().len(), 2);
    let asleep = matches!(result, Turned::Idle(_)) && s.events().take_wakes() == 0;
    assert!(!asleep || s.ended() || budget.lock().unwrap().taken() != 0, "all asleep, two regions want reads and may borrow");
}

// The bytes of a shared slot stay pinned while a region that has not even
// started could ask for it. Nobody waits for them, so no turn issues or
// withdraws, and withdrawing when nothing is missing cannot help.
#[test]
fn a_shared_hole_nobody_waits_for_must_pass_the_slot_to_the_peer() {
    let budget = bank(8, 1);
    let a = Scan::open(Tiles { evidence: true, ..Tiles::new(4) }, budget.clone(), Config::default());
    let b = Scan::open(Walk::Fan(2), budget.clone(), Config::default());
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&a, &mut w, &mut reads);
    assert!(matches!(turn(&b, 0), Turned::Did));
    assert!(matches!(turn(&b, 0), Turned::Idle(_)));
    // Both regions of A's window close without the evidence. The host takes neither.
    let mut peer = None;
    while let Some(read) = reads.pop() {
        read.complete(Ok(Arc::from([1])), 1);
        settle(&a, &mut w, &mut reads);
        if let Turned::Reads(mut r) = turn(&b, 0) { peer = r.pop(); }
    }
    peer.unwrap().complete(Ok(Arc::from([1])), 1);
    settle(&a, &mut w, &mut reads);
    assert!(reads.is_empty());
    assert_eq!(budget.lock().unwrap().taken(), 0);
    assert!(matches!(turn(&b, 0), Turned::Reads(_)), "no region of the peer waits, yet it holds the slot");
}

// A host stops driving a scan that still wants a read: nobody polls that
// input now. A free slot may not wait for it.
#[test]
fn a_host_that_stops_asking_does_not_hold_the_slot() {
    let budget = bank(8, 1);
    let a = Scan::open(Walk::Fan(2), budget.clone(), Config::default());
    let b = Scan::open(Walk::One, budget.clone(), Config::default());
    let read = start(&a);
    assert!(matches!(turn(&b, 0), Turned::Did));
    assert!(matches!(turn(&b, 0), Turned::Idle(_)));
    read.complete(Ok(Arc::from([1])), 1);
    let flies = matches!(turn(&b, 0), Turned::Reads(_)) || budget.lock().unwrap().taken() == 1;
    assert!(flies, "a free slot waits for a scan that is not driven");
}

// Too few: the host takes a full window. Several regions can start and all
// workers sleep, but only one is told.
#[test]
fn a_drained_window_wakes_workers_for_the_room_it_makes() {
    let s = Scan::open(Tiles::new(256), bank(8, 1), Config { workers: 8, ..Config::default() })
        .with_resident(|_| Some(Arc::from([1])));
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&s, &mut w, &mut reads);
    let _keys: Vec<_> = (0..8).map(|id| {
        let Turned::Idle(k) = s.turn(&mut Worker::new(id), &|| 0) else { panic!() };
        k
    }).collect();
    s.events().take_wakes();
    let Poll::Ready(items) = s.drain(1) else { panic!() };
    assert!(items.len() >= 8);
    assert!(s.events().take_wakes().count_ones() > 1, "{} batches taken, one worker told", items.len());
}

// Too many: one landing makes one worker's grant ready.
#[test]
fn a_landing_wakes_one_worker_for_each_grant() {
    let s = Scan::open(Tiles::new(8), bank(8, 8), Config { workers: 8, batch_ns: 125_000, ..Config::default() });
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&s, &mut w, &mut reads);
    assert_eq!(reads.len(), 8);
    let _keys: Vec<_> = (1..8).map(|id| {
        let Turned::Idle(k) = s.turn(&mut Worker::new(id), &|| 0) else { panic!() };
        k
    }).collect();
    s.events().take_wakes();
    Read::complete_all(reads.into_iter().map(|r| (r, Ok(Arc::from([1])))), 1);
    let told = s.events().take_wakes().count_ones();
    assert!(matches!(s.turn(&mut w, &|| 0), Turned::Did));
    let Poll::Ready(items) = s.drain(1) else { panic!() };
    assert_eq!((items.len(), told), (8, 1), "one turn did it all, the others were told for nothing");
}

// Everything has landed. The head is what the host waits for, and in a scan
// by rank the best region is what tightens the bound.
#[test]
fn ready_regions_run_in_the_order_they_are_wanted() {
    for ordered in [true, false] {
        let f = Tiles { rank: |i| 7-i, ..Tiles::new(4) };
        let order = f.order.clone();
        let s = Scan::open(f, bank(8, 8), Config { workers: 4, ordered, ..Config::default() });
        let (mut w, mut reads) = (Worker::new(0), vec![]);
        settle(&s, &mut w, &mut reads);
        assert_eq!(reads.len(), 4);
        Read::complete_all(reads.into_iter().map(|r| (r, Ok(Arc::from([1])))), 1);
        settle(&s, &mut w, &mut vec![]);
        let want = if ordered { [0, 1, 2, 3] } else { [3, 2, 1, 0] };
        assert_eq!(*order.lock().unwrap(), want, "ordered: {ordered}");
    }
}

// With slots for some of the reads, the best regions get them.
#[test]
fn reads_follow_rank() {
    let s = Scan::open(Tiles { rank: |i| 7-i, ..Tiles::new(4) }, bank(8, 2), Config { workers: 4, ordered: false, ..Config::default() });
    let (mut w, mut starts) = (Worker::new(0), vec![]);
    let mut reads = vec![];
    settle(&s, &mut w, &mut reads);
    while !reads.is_empty() {
        starts.extend(reads.iter().map(|r| r.span().bytes.start/2));
        reads.remove(0).complete(Ok(Arc::from([1])), 1);
        starts.truncate(starts.len()-reads.len());
        settle(&s, &mut w, &mut reads);
        while s.next().is_ready() && !s.ended() {}
    }
    assert_eq!(starts, [3, 2, 1, 0]);
}

// A worker takes a packet by an estimate. While its first region decodes the
// others are ready, a peer is idle and nothing moves them.
#[test]
fn a_long_region_does_not_hold_the_ready_ones_behind_it() {
    let s = Scan::open(Tiles::new(8), bank(8, 8), Config { workers: 2, batch_ns: 125_000, ..Config::default() });
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&s, &mut w, &mut reads);
    assert_eq!(reads.len(), 8);
    Read::complete_all(reads.into_iter().map(|r| (r, Ok(Arc::from([1])))), 1);
    let ticks = Cell::new(0);
    let idle = Cell::new(false);
    s.turn(&mut w, &|| {
        ticks.set(ticks.get()+1);
        // The first recipe has begun.
        if ticks.get() == 2 { idle.set(matches!(s.turn(&mut Worker::new(1), &|| 0), Turned::Idle(_))); }
        0
    });
    assert!(!idle.get(), "seven ready regions and an idle worker");
}
