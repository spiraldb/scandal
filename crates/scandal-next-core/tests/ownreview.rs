//! Public API counterexamples, each judged in reports/owner-review.md. Run with cargo +ohm test -p scandal-next-core --test ownreview.
#![cfg(not(all(loom, feature = "loom")))]
mod device;
mod toy;

use std::cell::Cell;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use scandal_next_core::{Bank, Config, Scan, Turned, Worker};
use scandal_next_core::seam::{Ask, Frontier, Made, Node, Read, Region, Taken, Selection, Span, Standings, Step, Value, Work};
use device::{bank,Device};
use toy::{Build, FILE, Rows, Toy};

type Table = Scan<Toy, Walk>;
fn span(i: u64) -> Span { Span::new(FILE.source(), i..i+1) }
fn turn(s: &Table, id: usize) -> Turned { s.turn(&mut Worker::new(id), &|| 0) }
fn start(s: &Table, device: &Device<Toy>) -> Read<Toy> {
    assert!(matches!(turn(s, 0), Turned::Did));
    assert!(matches!(turn(s, 0),Turned::Did));
    let mut reads = device.take();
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
    let (budget,device) = bank(8, 1);
    let a = Scan::open(Walk::Prune, budget.clone(), Config::default());
    let b = Scan::open(Walk::One, budget.clone(), Config::default());
    let read = start(&a,&device);
    assert!(matches!(turn(&b, 0), Turned::Did));
    assert!(matches!(turn(&b, 0), Turned::Idle));
    read.take(0).complete(Ok(Arc::from([1])), 1);
    let mut next = device.take();
    assert!(matches!(turn(&a, 0), Turned::Did));
    assert!(matches!(turn(&a, 0), Turned::Idle));
    assert_eq!(next.len(),1);
    assert_eq!(next[0].span(), &span(0));
    next.pop().unwrap().take(0).complete(Ok(Arc::from([1])),2);
    assert!(device.take().is_empty());
    assert!(matches!(turn(&b,0),Turned::Did));
    assert_eq!(budget.lock().unwrap().taken(),0);
}

// Move the head at the last host call before entering the gate. There
// is no longer a clock call between listing the holes and committing.
#[test]
fn head_changes_between_sort_and_commit() {
    let (budget,device) = bank(0, 2);
    let s = Scan::open(Walk::ChangeHead, budget.clone(), Config { workers: 3, ..Config::default() });
    let read = start(&s,&device);
    assert!(matches!(turn(&s, 0), Turned::Did));
    assert!(matches!(turn(&s, 0), Turned::Did));
    read.take(0).complete(Ok(Arc::from([1])), 1);
    let result = s.turn(&mut Worker::new(0), &|| {
        assert!(matches!(turn(&s, 1), Turned::Did));
        2
    });
    assert!(matches!(result,Turned::Did));
    let reads = device.take();
    assert_eq!(reads[0].span(), &span(1));
    assert_eq!(budget.lock().unwrap().taken(),1);
}

// Judged a wrong expectation as first written: the recipe declared no weight
// for a value that holds one byte. With the weight Step::Ready asks for, the
// queued output stays charged after its backing is refunded.
#[test]
fn queued_zero_copy_emit_keeps_its_declared_charge() {
    let (budget,device) = bank(1, 1);
    let s = Scan::open(Walk::Alias, budget.clone(), Config::default());
    let bytes: Arc<[u8]> = Arc::from([1]);
    let weak = Arc::downgrade(&bytes);
    start(&s,&device).take(0).complete(Ok(bytes), 1);
    assert!(matches!(turn(&s, 0), Turned::Did));
    assert_eq!(weak.strong_count(), 1);
    let drawn = budget.lock().unwrap().drawn();
    assert!(matches!(s.next(1), Poll::Ready(Some(Ok(_)))));
    assert_eq!(weak.strong_count(), 0);
    assert_eq!(drawn, 1);
}

// A dropped read decides the page. Only the peer can use the returned slot.
#[test]
fn dropped_flight_withdraws_the_rest_and_refills_for_a_peer() {
    let (budget,device) = bank(8, 1);
    let s = Scan::open(Walk::Fan(2), budget.clone(), Config { workers: 32, ..Config::default() });
    let first = start(&s,&device);
    for id in 0..32 { assert!(matches!(turn(&s,id),Turned::Idle)); }
    let peer = Scan::open(Walk::One, budget.clone(), Config::default());
    assert!(matches!(turn(&peer,0),Turned::Did));
    assert!(matches!(turn(&peer,0),Turned::Idle));
    drop(first);
    assert_eq!(s.take_wakes().count_ones(),1);
    let mut rest = device.take();
    assert_eq!(rest.len(),1);
    assert_eq!(rest[0].span(), &span(0));
    rest.pop().unwrap().take(0).complete(Ok(Arc::from([1])),2);
    assert!(device.take().is_empty());
    assert_eq!(budget.lock().unwrap().taken(),0);
}

// Judged a wrong expectation as first written: its clock stood still. A lease
// is bounded by a millisecond on the clock, whatever the host said of grain.
#[test]
fn a_wrong_grain_is_bounded_by_the_clock() {
    let (budget,_device) = bank(0, 1);
    let s = Scan::open(Walk::Tiny, budget, Config { batch_ns: 500_000, ..Config::default() })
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
    let (budget,device) = bank(0, 4);
    let a = Scan::open(Walk::Fan(4), budget.clone(), Config::default());
    let b = Scan::open(Walk::One, budget.clone(), Config::default());
    assert!(matches!(turn(&a, 0), Turned::Did));
    assert!(matches!(turn(&b, 0), Turned::Did));
    assert!(matches!(turn(&a, 0),Turned::Did));
    let reads = device.take();
    assert_eq!(reads.len(), 4);
    // One device served both scans. Each counts what it issued itself.
    assert_eq!((a.issued(),b.issued()),((4,4),(0,0)));
}

// No host decision is possible between items of a drain. A failed emit
// and Ask::Fail are documented to fail at the same boundary (seam/mod.rs).
#[test]
fn one_drain_must_not_cross_a_failed_emit() {
    let (budget,_device) = bank(0, 1);
    let s = Scan::open(Walk::Fail, budget, Config { workers: 2, ..Config::default() });
    for _ in 0..2 { assert!(matches!(turn(&s, 0), Turned::Did)); }
    let Poll::Ready(items) = s.drain(1) else { panic!() };
    assert!(items[0].is_err());
    assert_eq!(items.len(), 1, "delivered a success past a required error");
}

// The only route retained under the bank lock is weak.
#[test]
fn listener_destructor_can_take_the_bank() {
    let (budget,device) = bank(1,1);
    let s = Scan::open(Walk::Fan(2),budget.clone(),Config::default());
    let read = start(&s,&device);
    assert!(matches!(turn(&s,0),Turned::Idle));
    drop(s);
    drop(read);
    assert_eq!(Arc::strong_count(&budget),1);
    assert_eq!(budget.try_lock().unwrap().taken(),0);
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

fn settle(device: &Device<Toy>, s: &Scan<Toy, Tiles>, w: &mut Worker<Vec<u8>>, reads: &mut Vec<Read<Toy>>) {
    for _ in 0..200 {
        match s.turn(w, &|| 0) {
            Turned::Did => {},
            _ => { reads.extend(device.take()); return; }
        }
    }
    panic!("busy");
}

// No evidence this time: an order by rank. The best region is in flight at
// the snapshot, lands, is ruled out and leaves. The next best sorts by row
// behind a region that may not borrow, and that refusal ends the batch.
#[test]
fn ranked_head_changes_between_sort_and_commit() {
    let (budget,device) = bank(0, 1);
    let f = Tiles { rank: |i| [0, 2, 1][i as usize], none: Some(0), ..Tiles::new(3) };
    let s = Scan::open(f, budget.clone(), Config { workers: 3, ordered: false, ..Config::default() });
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&device,&s, &mut w, &mut reads);
    assert_eq!(reads.len(), 1);
    let read = Cell::new(reads.pop());
    let result = s.turn(&mut w, &|| {
        let Some(r) = read.take() else { return 2 };
        r.take(0).complete(Ok(Arc::from([1])), 1);
        let next = device.take();
        assert!(next.is_empty());
        assert!(matches!(s.turn(&mut Worker::new(1), &|| 0), Turned::Did));
        2
    });
    assert!(matches!(result,Turned::Did));
    let next = device.take();
    assert_eq!(next[0].span(),&span(4));
}

// The bytes of a shared slot stay pinned while a region that has not even
// started could ask for it. Nobody waits for them, so no turn issues or
// withdraws, and withdrawing when nothing is missing cannot help.
#[test]
fn a_shared_hole_nobody_waits_for_must_pass_the_slot_to_the_peer() {
    let (budget,device) = bank(8, 1);
    let a = Scan::open(Tiles { evidence: true, ..Tiles::new(4) }, budget.clone(), Config::default());
    let b = Scan::open(Walk::Fan(2), budget.clone(), Config::default());
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&device,&a, &mut w, &mut reads);
    assert!(matches!(turn(&b, 0), Turned::Did));
    assert!(matches!(turn(&b, 0), Turned::Idle));
    let mut peer_reads = 0;
    while let Some(read) = reads.pop() {
        if read.span().bytes.start == 99 { panic!("unwanted evidence"); }
        read.take(0).complete(Ok(Arc::from([1])), 1);
        settle(&device,&a, &mut w, &mut reads);
        turn(&b,0);
        reads.extend(device.take());
        peer_reads += 1;
    }
    assert!(peer_reads >= 3);
    assert_eq!(budget.lock().unwrap().taken(), 0);
    assert!(matches!(b.next(1),Poll::Ready(Some(Ok(_)))));
}

// A host stops driving a scan that still wants a read: nobody polls that
// input now. A free slot may not wait for it.
#[test]
fn a_host_that_stops_asking_does_not_hold_the_slot() {
    let (budget,device) = bank(8, 1);
    let a = Scan::open(Walk::Fan(2), budget.clone(), Config::default());
    let b = Scan::open(Walk::One, budget.clone(), Config::default());
    let read = start(&a,&device);
    assert!(matches!(turn(&b, 0), Turned::Did));
    assert!(matches!(turn(&b, 0), Turned::Idle));
    read.take(0).complete(Ok(Arc::from([1])),1);
    let mut next = device.take();
    if next[0].span() == &span(2) {
        next.pop().unwrap().take(0).complete(Ok(Arc::from([1])),2);
        next = device.take();
    }
    assert_eq!(next[0].span(),&span(0));
    next.pop().unwrap().take(0).complete(Ok(Arc::from([1])),3);
    assert!(matches!(turn(&b,0),Turned::Did));
    assert!(matches!(b.next(1),Poll::Ready(Some(Ok(_)))));
}

// Too few: the host takes a full window. Several regions can start and all
// workers sleep, but only one is told.
#[test]
fn a_drained_window_wakes_workers_for_the_room_it_makes() {
    let (budget,device) = bank(8, 1);
    let s = Scan::open(Tiles::new(256), budget, Config { workers: 8, ..Config::default() })
        .with_resident(|_| Some(Arc::from([1])));
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&device,&s, &mut w, &mut reads);
    for id in 0..8 {
        assert!(matches!(s.turn(&mut Worker::new(id),&||0),Turned::Idle));
    }
    s.take_wakes();
    let Poll::Ready(items) = s.drain(1) else { panic!() };
    assert!(items.len() >= 8);
    assert!(s.take_wakes().count_ones() > 1, "{} batches taken, one worker told", items.len());
}

// One landing makes one worker's packet ready.
#[test]
fn a_landing_wakes_one_worker_for_each_grant() {
    let (budget,device) = bank(8, 8);
    let s = Scan::open(Tiles::new(8), budget, Config { workers: 8, batch_ns: 125_000, ..Config::default() });
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&device,&s, &mut w, &mut reads);
    assert_eq!(reads.len(), 8);
    for id in 1..8 {
        assert!(matches!(s.turn(&mut Worker::new(id),&||0),Turned::Idle));
    }
    s.take_wakes();
    Taken::complete_all(reads.into_iter().map(|r| (r.take(0), Ok(Arc::from([1])))), 1);
    let wakes = s.take_wakes();
    let told = wakes.count_ones();
    assert_eq!(told,1);
    let mut selected = Worker::new(wakes.trailing_zeros() as usize);
    assert!(matches!(s.turn(&mut selected, &|| 0), Turned::Did));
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
        let (budget,device) = bank(8, 8);
        let s = Scan::open(f, budget, Config { workers: 4, ordered, ..Config::default() });
        let (mut w, mut reads) = (Worker::new(0), vec![]);
        settle(&device,&s, &mut w, &mut reads);
        assert_eq!(reads.len(), 4);
        Taken::complete_all(reads.into_iter().map(|r| (r.take(0), Ok(Arc::from([1])))), 1);
        settle(&device,&s, &mut w, &mut vec![]);
        let want = if ordered { [0, 1, 2, 3] } else { [3, 2, 1, 0] };
        assert_eq!(*order.lock().unwrap(), want, "ordered: {ordered}");
    }
}

// With slots for some of the reads, the best regions get them.
#[test]
fn reads_follow_rank() {
    let (budget,device) = bank(8, 2);
    let s = Scan::open(Tiles { rank: |i| 7-i, ..Tiles::new(4) }, budget, Config { workers: 4, ordered: false, ..Config::default() });
    let (mut w, mut starts) = (Worker::new(0), vec![]);
    let mut reads = vec![];
    settle(&device,&s, &mut w, &mut reads);
    while !reads.is_empty() {
        starts.extend(reads.iter().map(|r| r.span().bytes.start/2));
        reads.remove(0).take(0).complete(Ok(Arc::from([1])), 1);
        let next = device.take();
        starts.truncate(starts.len()-reads.len());
        reads.extend(next);
        settle(&device,&s, &mut w, &mut reads);
        while s.next(1).is_ready() && !s.ended() {}
    }
    assert_eq!(starts, [3, 2, 1, 0]);
}

// A worker takes a packet by an estimate. While its first region decodes the
// others are ready, a peer is idle and nothing moves them.
#[test]
fn a_long_region_does_not_hold_the_ready_ones_behind_it() {
    let (budget,device) = bank(8, 8);
    let s = Scan::open(Tiles::new(8), budget, Config { workers: 2, batch_ns: 125_000, ..Config::default() });
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&device,&s, &mut w, &mut reads);
    assert_eq!(reads.len(), 8);
    Taken::complete_all(reads.into_iter().map(|r| (r.take(0), Ok(Arc::from([1])))), 1);
    let ticks = Cell::new(0);
    let idle = Cell::new(false);
    s.turn(&mut w, &|| {
        ticks.set(ticks.get()+1);
        // The first recipe has begun.
        if ticks.get() == 2 { idle.set(matches!(s.turn(&mut Worker::new(1), &|| 0), Turned::Idle)); }
        0
    });
    assert!(!idle.get(), "seven ready regions and an idle worker");
}

// Keep a productive explorer when the previous wave drains. An idle issuer
// can pull the whole new wave, including the region the explorer just parked.
#[test]
fn a_dry_link_does_not_steal_the_explorer_from_an_idle_issuer() {
    let (budget,device) = bank(16, 16);
    let s = Scan::open(Tiles::new(12), budget, Config { workers: 4, ..Config::default() });
    let (mut explorer, mut io) = (Worker::new(0), Worker::new(1));
    let run = |w: &mut Worker<Vec<u8>>| s.turn(w,&|| 10);
    assert!(matches!(run(&mut explorer), Turned::Did));
    assert!(matches!(run(&mut io),Turned::Did));
    let first = device.take();
    assert!(matches!(run(&mut explorer), Turned::Did));
    first.into_iter().next().unwrap().take(0).complete(Ok(Arc::from([1])),20);
    assert!(matches!(run(&mut explorer), Turned::Did));
    assert!(matches!(run(&mut io),Turned::Did));
    let batch = device.take();
    assert_eq!(batch.len(),2);
}

#[test]
fn role_changes_learn_dispatch_cost_from_the_supplied_clock() {
    let (budget,device) = bank(8,1);
    let s = Scan::open(Walk::One, budget, Config::default());
    let mut w = Worker::new(0);
    let mut reads = vec![];
    let tick = Cell::new(0);
    let now = || { tick.set(tick.get()+250); tick.get() };
    assert!(matches!(s.turn(&mut w,&now), Turned::Did));
    s.turn(&mut w,&now);
    reads.extend(device.take());
    reads.pop().unwrap().take(0).complete(Ok(Arc::from([1])),now());
    assert!(matches!(s.turn(&mut w,&now),Turned::Did));
    assert_eq!(s.move_ns(),250);
}

#[test]
fn ending_a_scan_does_not_give_its_flight_to_a_peer() {
    let (budget,device) = bank(8,1);
    let a = Scan::open(Walk::One,budget.clone(),Config::default());
    let b = Scan::open(Walk::One,budget.clone(),Config::default());
    let read = start(&a,&device);
    assert!(matches!(turn(&b,0),Turned::Did));
    drop(a);
    assert!(matches!(turn(&b,0),Turned::Idle));
    assert_eq!(budget.lock().unwrap().taken(),1);
    read.take(0).complete(Ok(Arc::from([1])),1);
    let next = device.take();
    assert_eq!(next.len(),1);
    assert_eq!(budget.lock().unwrap().drawn(),1);
    drop(next);
    assert_eq!(budget.lock().unwrap().taken(),0);
}

#[test]
fn returned_slots_ask_live_scans_in_refusal_order() {
    let (budget,device) = bank(8,1);
    let scans: Vec<_> = (0..4).map(|_| Scan::open(Walk::One,budget.clone(),Config::default())).collect();
    let mut read = start(&scans[0],&device);
    for s in &scans[1..] {
        assert!(matches!(turn(s,0),Turned::Did));
        assert!(matches!(turn(s,0),Turned::Idle));
    }
    scans[1].cancel(scandal_next_core::seam::Failure::Lost(0..1));
    for i in [0,2] {
        read.take(0).complete(Ok(Arc::from([1])),1);
        let mut next = device.take();
        assert!(matches!(turn(&scans[i],0),Turned::Did));
        assert_eq!(next.len(),1);
        read = next.pop().unwrap();
    }
    read.take(0).complete(Ok(Arc::from([1])),1);
    assert!(device.take().is_empty());
    assert!(matches!(turn(&scans[3],0),Turned::Did));
}

#[test]
fn direct_refill_needs_no_issuer_wake() {
    let (budget,device) = bank(8,1);
    let s = Scan::open(Walk::Fan(2),budget,Config::default());
    let first = start(&s,&device);
    assert!(matches!(turn(&s,0),Turned::Idle));
    first.take(0).complete(Ok(Arc::from([1])),1);
    let next = device.take();
    assert_eq!(next.len(),1);
    assert_eq!(s.take_wakes(),0);
}

// The first read returns during device handoff. There
// is already a decoder on the way. Let it work and keep the issuer for
// the next wave instead of trading roles on each device callback.
#[test]
fn an_issuer_does_not_take_a_notified_decoders_only_turn() {
    let (budget,device) = bank(8,2);
    let s = Scan::open(Tiles::new(2),budget,Config { workers: 2,..Config::default() });
    let (mut io,mut cpu) = (Worker::new(0),Worker::new(1));
    let run = |w: &mut Worker<Vec<u8>>| s.turn(w,&||0);
    assert!(matches!(run(&mut cpu),Turned::Did));
    assert!(matches!(run(&mut io),Turned::Did));
    let first = device.take();
    assert!(matches!(run(&mut cpu),Turned::Did));
    assert!(matches!(run(&mut io),Turned::Did));
    let _second = device.take();
    assert!(matches!(run(&mut cpu),Turned::Idle));
    first.into_iter().next().unwrap().take(0).complete(Ok(Arc::from([1])),1);
    assert_eq!(s.take_wakes(),2);
    assert!(matches!(run(&mut io),Turned::Idle));
    assert!(matches!(run(&mut cpu),Turned::Did));
    assert!(matches!(s.next(1),Poll::Ready(Some(Ok(_)))));
}

#[test]
fn a_ranked_head_keeps_its_place_while_leased() {
    let f = Tiles { rank: |i| 1-i, ..Tiles::new(2) };
    let (budget,device) = bank(0,2);
    let s = Scan::open(f,budget,Config { workers: 2,ordered: false,..Config::default() });
    let (mut w,mut reads) = (Worker::new(0),vec![]);
    settle(&device,&s,&mut w,&mut reads);
    assert_eq!(reads.len(),1);
    assert_eq!(reads[0].span(),&span(2));
    reads.pop().unwrap().take(0).complete(Ok(Arc::from([1])),1);
    let tick = Cell::new(0);
    let borrowed = Cell::new(false);
    let turn = s.turn(&mut Worker::new(1), &|| {
        tick.set(tick.get()+1);
        if tick.get() == 2 { s.turn(&mut Worker::new(0),&||1); borrowed.set(!device.take().is_empty()); }
        1
    });
    assert!(matches!(turn,Turned::Did));
    assert!(!borrowed.get(),"tail borrowed while the head was decoding");
    assert!(matches!(s.turn(&mut w,&||1),Turned::Did));
    assert_eq!(device.take().len(),1);
}

#[test]
fn an_expensive_issuer_takes_unclaimed_decode_work() {
    for n in [2,8] {
        let (budget,device) = bank(8,8);
        let s = Scan::open(Tiles::new(n),budget,Config {
            workers: 2, move_ns: 100_000, ..Config::default()
        });
        let (mut explorer,mut io) = (Worker::new(0),Worker::new(1));
        assert!(matches!(s.turn(&mut explorer,&||0),Turned::Did));
        assert!(matches!(s.turn(&mut io,&||0),Turned::Did));
        let first = device.take();
        first.into_iter().next().unwrap().take(0).complete(Ok(Arc::from([1])),1);
        // Explorer has claimed a lease and can replenish the issue queue.
        let ticks = Cell::new(0);
        let held = Cell::new(false);
        let io = std::cell::RefCell::new(io);
        s.turn(&mut explorer,&|| {
            ticks.set(ticks.get()+1);
            if ticks.get() == 2 {
                held.set(matches!(s.turn(&mut io.borrow_mut(),&||2),Turned::Idle));
            }
            2
        });
        assert!(!held.get());
        assert_eq!(io.borrow().role(),Some(scandal_next_core::stage::Role::Cpu));
    }
}

#[test]
fn a_slot_returns_directly_to_the_device_even_on_drop() {
    for abandon in [false,true] {
        let (budget,device) = bank(1,1);
        let a = Scan::open(Walk::One,budget.clone(),Config::default());
        let b = Scan::open(Walk::One,budget.clone(),Config::default());
        let read = start(&a,&device);
        assert!(matches!(turn(&b,0),Turned::Did));
        assert!(matches!(turn(&b,0),Turned::Idle));
        drop(a);
        if abandon { drop(read); } else { read.take(0).complete(Ok(Arc::from([1])),1); }
        assert_eq!(budget.lock().unwrap().taken(),1,"peer has no flight");
        assert_eq!(b.take_wakes(),0);
    }
}

#[test]
fn a_device_rejecting_a_wave_does_not_reenter_itself() {
    let busy = Arc::new(Mutex::new(()));
    let bank = Arc::new(Mutex::new(Bank::new(16,1,move |reads| {
        let _guard = busy.try_lock().expect("recursive submission");
        drop(reads);
    })));
    let s = Scan::open(Walk::Fan(16),bank.clone(),Config::default());
    assert!(matches!(turn(&s,0),Turned::Did));
    assert!(matches!(turn(&s,0),Turned::Did));
    assert_eq!(bank.lock().unwrap().taken(),0);
    assert!(matches!(turn(&s,0),Turned::Did));
    assert!(matches!(s.next(0),Poll::Ready(Some(Err(scandal_next_core::seam::Failure::Dropped(_))))));
}
