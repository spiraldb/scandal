mod toy;

#[cfg(feature="counts")]
use std::{sync::Barrier, thread};
use std::sync::{Arc,Mutex};
use std::ops::Range;
use std::task::Poll;
use scandal_next_core::{Scan,Worker,Bank,Config,Turned};
use scandal_next_core::seam::{Ask,Frontier,Region,Made,Standings,Work,Span,Value,Node,Selection,Step};
use toy::{Build,Toy,Rows,FILE};

struct Tiles;
impl Frontier<Toy> for Tiles {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..8,0) }
    fn split(&self,_:&Region,_:usize,_:u64) -> (usize,usize) { (0,0) }
    fn next(&self,r:&Region,phase:&mut usize,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let rows = r.rows.clone();
        if rows.end > rows.start+1 { return Ask::Cut(rows.start+1); }
        *phase += 1;
        match *phase {
            1 => {
                let mut b = Build::new(0,Node::root(b"table").id(),rows.clone());
                b.0.seal();
                b.slot(Work::Emit,rows.clone(),&[],&[Span::new(FILE.source(),rows)],|x| {
                    assert_eq!(x.bytes[0][0],x.rows.start as u8);
                    Ok(Step::Ready(Value::new(()),0))
                }).enter()
            }
            2 => Ask::Slots(vec![(0,0,Rows::all(rows))]),
            _ => Ask::Close(Rows::all(rows),Some((0,0))),
        }
    }
}

#[test]
fn a_packet_joins_across_regions() {
    let bank = Arc::new(Mutex::new(Bank::new(8,8)));
    let scan = Scan::open(Tiles,bank.clone(),Config { workers: 8, batch_ns: 125_000, ..Config::default() }).with_grain(1);
    let mut w = Worker::new(0);
    assert!(matches!(scan.turn(&mut w,&||0),Turned::Did));
    let Turned::Reads(reads) = scan.turn(&mut w,&||0) else { panic!() };
    assert_eq!(reads.len(),1);
    let read = reads.into_iter().next().unwrap();
    assert_eq!(read.span().bytes,0..8);
    read.complete(Ok(Arc::from_iter(0..8)),1);
    assert!(matches!(scan.turn(&mut Worker::new(1),&||1),Turned::Did));
    assert_eq!(scan.migrations(),8);
    let Poll::Ready(out) = scan.drain(2) else { panic!() };
    assert_eq!(out.len(),8);
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

#[cfg(feature="counts")]
#[test]
fn a_grant_returns_disjoint_backings_together() {
    let bank = Arc::new(Mutex::new(Bank::new(8,8)));
    let link = Arc::new(scandal_next_core::Link::new(scandal_next_core::Estimate {
        latency_ns: 8, bytes_per_s: 1_000_000_000,
    }));
    let scan = Scan::open(Tiles,bank.clone(),Config { workers: 8, link, batch_ns: 125_000, ..Config::default() });
    let mut w = Worker::new(0);
    let mut all = vec![];
    while all.len() < 8 {
        match scan.turn(&mut w,&||0) {
            Turned::Reads(reads) => all.extend(reads),
            Turned::Did => {}
            _ => panic!(),
        }
    }
    assert_eq!(bank.lock().unwrap().drawn(),8);
    scandal_next_core::seam::Read::complete_all(all.into_iter().map(|r| {
        let byte = r.span().bytes.start as u8;
        (r,Ok(Arc::from([byte])))
    }),1);
    let before = scandal_next_core::lock_count();
    assert!(matches!(scan.turn(&mut w,&||1),Turned::Did));
    let locks = scandal_next_core::lock_count()-before;
    assert_eq!(bank.lock().unwrap().drawn(),0);
    assert!(locks <= 10,"{locks} acquisitions for eight independent claims, one commit and one refund");
}

struct Evidence;
impl Frontier<Toy> for Evidence {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..1,0) }
    fn split(&self,_:&Region,_:usize,_:u64) -> (usize,usize) { unreachable!() }
    fn next(&self,r:&Region,phase:&mut usize,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let node = Node::root(b"prices");
        *phase += 1;
        match *phase {
            1 => {
                let mut b = Build::new(0,node.id(),r.rows.clone());
                for i in [0,5] {
                    b = b.slot(Work::Cell(node.declare()),0..1,&[],&[Span::new(FILE.source(),i..i+1)],
                        |_| Ok(Step::Ready(Value::new(()),0)));
                }
                b.0.evidence(0);
                b.enter()
            }
            2 => Ask::Slots(vec![(0,0,Rows::all(0..1)),(0,1,Rows::all(0..1))]),
            3 => Ask::Wait,
            _ => Ask::Close(Rows::all(0..1),Some((0,1))),
        }
    }
}

#[test]
fn direct_need_gets_the_last_slot_before_admitted_evidence() {
    let bank = Arc::new(Mutex::new(Bank::new(2,1)));
    let scan = Scan::open(Evidence,bank,Config::default());
    let mut worker = Worker::new(0);
    let mut starts = vec![];
    for _ in 0..12 {
        if let Turned::Reads(reads) = scan.turn(&mut worker,&||0) {
            for r in reads {
                starts.push(r.span().bytes.start);
                r.complete(Ok(Arc::from([1])),1);
            }
        }
        if let Poll::Ready(Some(item)) = scan.next() { item.unwrap(); break; }
    }
    assert_eq!(starts,[5,0]);
    assert!(scan.ended());
}

// Two workers need two batches of work, even if the second one takes
// several independent reads. A device slot is still one physical read.
struct Fanout;

impl Frontier<Toy> for Fanout {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..3,0) }
    fn split(&self,_:&Region,_:usize,_:u64) -> (usize,usize) { (0,0) }
    fn next(&self,r:&Region,phase:&mut usize,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let rows = r.rows.clone();
        if rows.end > rows.start+1 { return Ask::Cut(rows.start+1); }
        *phase += 1;
        match *phase {
            1 => {
                let mut b = Build::new(0,Node::root(b"fanout").id(),rows.clone());
                b.0.seal();
                let count = if rows.start == 1 { 3 } else { 1 };
                let spans: Vec<_> = (0..count).map(|i| {
                    let at = 10*rows.start+2*i;
                    Span::new(FILE.source(),at..at+1)
                }).collect();
                b.slot(Work::Emit,rows,&[],&spans,|_| Ok(Step::Ready(Value::new(()),0))).enter()
            }
            2 => Ask::Slots(vec![(0,0,Rows::all(rows))]),
            _ => Ask::Close(Rows::all(rows),Some((0,0))),
        }
    }
}

#[test]
fn a_flight_wave_counts_grants_until_their_last_read() {
    let bank = Arc::new(Mutex::new(Bank::new(10,5)));
    let scan = Scan::open(Fanout,bank.clone(),Config { workers: 2,..Config::default() });
    let mut w = Worker::new(0);
    let mut flights = vec![];
    for _ in 0..2 {
        assert!(matches!(scan.turn(&mut w,&||0),Turned::Did));
        let Turned::Reads(reads) = scan.turn(&mut w,&||0) else { panic!() };
        flights.extend(reads);
    }
    assert_eq!(flights.len(),4);
    for _ in 0..2 {
        flights.pop().unwrap().complete(Ok(Arc::from([1])),0);
        assert!(matches!(scan.turn(&mut w,&||0),Turned::Idle));
    }
    flights.pop().unwrap().complete(Ok(Arc::from([1])),0);
    assert!(matches!(scan.turn(&mut w,&||0),Turned::Did));
    flights.pop().unwrap().complete(Ok(Arc::from([1])),0);
    assert!(matches!(scan.turn(&mut w,&||0),Turned::Did));
    assert_eq!(scan.drain(2).map(|v| v.len()),Poll::Ready(2));
    assert!(matches!(scan.turn(&mut w,&||0),Turned::Did));
    let Turned::Reads(third) = scan.turn(&mut w,&||0) else { panic!() };
    assert_eq!(third[0].span().bytes,20..21);
    drop((scan,flights,third));
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

#[cfg(feature="counts")]
struct Binding(Arc<Barrier>);

#[cfg(feature="counts")]
impl Frontier<Toy> for Binding {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..2,0) }
    fn split(&self,_:&Region,_:usize,_:u64) -> (usize,usize) { (0,0) }
    fn next(&self,r:&Region,phase:&mut usize,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let rows = r.rows.clone();
        if rows == (0..2) { return Ask::Cut(1); }
        *phase += 1;
        match *phase {
            1 => {
                let node = Node::root(b"binding");
                let mut b = Build::new(0,node.id(),rows.clone());
                b.0.seal();
                let gate = self.0.clone();
                b.slot(Work::Cell(node.declare()),rows.clone(),&[],&[Span::new(FILE.source(),rows.clone())],
                    |_| Ok(Step::Ready(Value::new(()),0)))
                    .slot(Work::Emit,rows,&[],&[],move |_| {
                        gate.wait();
                        gate.wait();
                        Ok(Step::Ready(Value::new(()),0))
                    }).enter()
            }
            2 => Ask::Slots((0..=rows.start as u32).map(|i| (0,i,Rows::all(rows.clone()))).collect()),
            _ => Ask::Wait,
        }
    }
}

#[cfg(feature="counts")]
#[test]
fn an_attaching_lease_cannot_reissue_a_drained_grant() {
    let pause = Arc::new(Barrier::new(2));
    let bank = Arc::new(Mutex::new(Bank::new(4,4)));
    let scan = Scan::open(Binding(pause.clone()),bank,Config { workers: 2,..Config::default() });
    let mut w = Worker::new(0);
    assert!(matches!(scan.turn(&mut w,&||0),Turned::Did));
    let Turned::Reads(first) = scan.turn(&mut w,&||0) else { panic!() };
    thread::scope(|scope| {
        scope.spawn(|| { scan.turn(&mut Worker::new(1),&||0); });
        pause.wait();
        let before = scandal_next_core::lock_count();
        let turn = scan.turn(&mut w,&||0);
        let locks = scandal_next_core::lock_count()-before;
        pause.wait();
        assert!(matches!(turn,Turned::Idle));
        assert_eq!(locks,1,"nothing queued, register without an issue transaction");
    });
    let Turned::Reads(second) = scan.turn(&mut w,&||0) else { panic!() };
    assert_eq!(second[0].span().bytes,1..2);
    drop((scan,first,second));
}
