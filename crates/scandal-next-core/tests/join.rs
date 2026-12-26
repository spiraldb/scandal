//! A packet has one physical order, independent of its regions' row order.
#![cfg(not(all(loom, feature = "loom")))]
mod device;
mod toy;

use std::ops::Range;
use std::sync::Arc;
use std::task::Poll;
use scandal_next_core::{Config,Estimate,Link,Scan,Turned,Worker};
use scandal_next_core::seam::{Ask,Frontier,Made,Node,Read,Region,Taken,Selection,Span,Standings,Step,Value,Work};
use toy::{Build,FILE,Rows,Toy};

struct Pieces(Vec<(Range<u64>,bool)>);

impl Frontier<Toy> for Pieces {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..self.0.len() as u64,0) }
    fn split(&self,_: &Region,_: usize,_: u64) -> (usize,usize) { (0,0) }
    fn next(&self,r: &Region,phase: &mut usize,made: &[Made<Toy>],_: &dyn Standings) -> Ask<Toy> {
        let i = r.rows.start;
        if r.rows.end > i+1 { return Ask::Cut(i+1); }
        let (bytes,evidence) = self.0[i as usize].clone();
        let rows = Rows::all(r.rows.clone());
        *phase += 1;
        match *phase {
            1 => {
                let node = Node::root(b"piece").child(i as u32);
                let span = Span::new(FILE.source(),bytes.clone());
                let mut b = Build::new(0,node.id(),r.rows.clone())
                    .slot(Work::Emit,r.rows.clone(),&[],&[span],move |inputs| {
                        let want: Vec<_> = bytes.clone().map(|x| x as u8).collect();
                        assert_eq!(&*inputs.bytes[0],want);
                        Ok(Step::Ready(Value::new(i),0))
                    });
                b.0.seal();
                if evidence { b.0.evidence(0); }
                b.enter()
            }
            2 => Ask::Slots(vec![(0,0,rows)]),
            _ if evidence => { assert!(made[0].value.is_err()); Ask::Close(rows,None) }
            _ => Ask::Close(rows,Some((0,0))),
        }
    }
}

fn issue(pieces: Pieces, slots: usize, memory: usize, bdp: u64) -> (Scan<Toy,Pieces>,Vec<Read<Toy>>) {
    let link = Arc::new(Link::new(Estimate { latency_ns: bdp, bytes_per_s: 1_000_000_000 }));
    let cfg = Config { link, batch_ns: 100_000, ..Config::default() };
    let (bank,device) = device::bank(memory,slots);
    let s = Scan::open(pieces,bank,cfg).with_grain(1);
    let mut w = Worker::new(0);
    assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
    assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
    let reads = device.take();
    (s,reads)
}

fn spans(reads: &[Read<Toy>]) -> Vec<Range<u64>> {
    reads.iter().map(|r| r.span().bytes.clone()).collect()
}

#[test]
fn adjacent_regions_share_one_request() {
    let pieces = Pieces((0..8).rev().map(|i| (i..i+1,false)).collect());
    let (_s,reads) = issue(pieces,8,8,0);
    assert_eq!(spans(&reads),[0..8]);
}

#[test]
fn padding_is_priced_and_never_decoded() {
    // The gap must fit each neighbour, even when the slot is scarce.
    let (_,wide) = issue(Pieces(vec![(8..10,false),(2..4,false)]),1,10,12);
    assert_eq!(spans(&wide),[8..10]);
    let pieces = || Pieces(vec![(6..8,false),(2..4,false)]);
    let (_s,slow) = issue(pieces(),1,10,4);
    assert_eq!(spans(&slow),[6..8]);
    let (s,fast) = issue(pieces(),1,10,12);
    assert_eq!(spans(&fast),[2..8]);
    assert_eq!(fast[0].wanted_bytes(),4);
    assert_eq!(s.issued(),(1,6));
    fast.into_iter().next().unwrap().take(0).complete(Ok(Arc::from_iter(2..8)),1);
    assert!(matches!(s.turn(&mut Worker::new(0),&||0),Turned::Did));
    let Poll::Ready(items) = s.drain(2) else { panic!() };
    assert_eq!(items.into_iter().map(|item| *item.unwrap().value.downcast_ref::<u64>().unwrap()).collect::<Vec<_>>(),[0,1]);
}

#[test]
fn slot_share_limits_joins_and_the_head_goes_first() {
    let pieces = || Pieces(vec![(7..8,false),(0..2,false),(2..4,false),(4..7,false)]);
    let (_s,reads) = issue(pieces(),2,8,8);
    assert_eq!(spans(&reads),[4..8,0..4]);
    let (_s,reads) = issue(pieces(),2,0,16);
    assert_eq!(spans(&reads),[7..8]);
}

#[test]
fn failed_evidence_join_cannot_poison_the_neighbour() {
    for start in [2,3] {
        let end = start+1;
        let (s,mut reads) = issue(Pieces(vec![(0..1,false),(1..2,true),(start..end,true)]),2,end as usize,16);
        assert_eq!(spans(&reads),[0..1,1..end]);
        assert_eq!(s.issued(),(2,end));
        let evidence = reads.pop().unwrap();
        assert_eq!(evidence.wanted_bytes(),2);
        evidence.take(0).complete(Err("index".into()),1);
        assert_eq!(s.landing_wakes(),2);
        reads.pop().unwrap().take(0).complete(Ok(Arc::from([0])),1);
        assert_eq!(s.landing_wakes(),3);
        assert!(matches!(s.turn(&mut Worker::new(0),&||0),Turned::Did));
        assert!(matches!(s.next(1),Poll::Ready(Some(Ok(_)))));
        while !s.ended() { assert!(matches!(s.turn(&mut Worker::new(0),&||0),Turned::Did)); }
        assert!(matches!(s.next(1),Poll::Ready(None)));
    }
}

#[test]
fn a_pin_can_span_several_complete_replies() {
    let (s,reads) = issue(Pieces(vec![(0..2,false),(1..3,false)]),3,3,3);
    assert_eq!(spans(&reads),[0..1,1..2,2..3]);
    Taken::complete_all(reads.into_iter().rev().map(|r| {
        let bytes = Arc::from_iter(r.span().bytes.clone().map(|x| x as u8));
        (r.take(0),Ok(bytes))
    }),1);
    assert!(matches!(s.turn(&mut Worker::new(0),&||0),Turned::Did));
    let Poll::Ready(items) = s.drain(2) else { panic!() };
    assert_eq!(items.len(),2);
    assert!(items.iter().all(Result::is_ok));
}

#[test]
fn a_refused_tail_does_not_prevent_an_affordable_join() {
    let (_s,reads) = issue(Pieces(vec![(0..1,false),(1..2,false),(2..5,false)]),2,2,16);
    assert_eq!(spans(&reads),[0..2]);
}

#[test]
fn a_lower_tail_cannot_split_the_heads_first_read() {
    // The second user cuts the head's extent at 4. A tail at a
    // smaller address must not consume part of its one-slot allowance.
    let (_s,reads) = issue(Pieces(vec![(2..6,false),(0..4,false)]),1,6,4);
    assert_eq!(spans(&reads),[2..6]);
}

#[test]
fn tail_padding_cannot_spend_the_heads_gap_credit() {
    struct Pair;
    impl Frontier<Toy> for Pair {
        type Facts = usize;
        fn open(&self) -> (Range<u64>,usize) { (0..2,0) }
        fn split(&self,_: &Region,_: usize,_: u64) -> (usize,usize) { (0,0) }
        fn next(&self,r: &Region,phase: &mut usize,_: &[Made<Toy>],_: &dyn Standings) -> Ask<Toy> {
            if r.rows.end-r.rows.start > 1 { return Ask::Cut(1); }
            if *phase != 0 { return Ask::Slots(vec![(0,0,Rows::all(r.rows.clone()))]); }
            *phase = 1;
            let node = Node::root(b"pair").child(r.rows.start as u32);
            let byte = |i| Span::new(FILE.source(),i..i+1);
            let spans = if r.rows.start == 0 { vec![byte(2),byte(4)] } else { vec![byte(0)] };
            let mut b = Build::new(0,node.id(),r.rows.clone());
            b.0.seal();
            b.slot(Work::Emit,r.rows.clone(),&[],&spans,|_| unreachable!()).enter()
        }
    }
    let link = Arc::new(Link::new(Estimate { latency_ns: 6, bytes_per_s: 1_000_000_000 }));
    let cfg = Config { link,batch_ns: 100_000,..Config::default() };
    let (bank,device) = device::bank(4,1);
    let s = Scan::open(Pair,bank,cfg).with_grain(1);
    let mut w = Worker::new(0);
    assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
    assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
    let reads = device.take();
    assert_eq!(spans(&reads),[2..5]);
}

#[test]
fn same_region_adjoining_inputs_do_not_pay_a_slot_share() {
    struct Pair;
    impl Frontier<Toy> for Pair {
        type Facts = usize;
        fn open(&self) -> (Range<u64>,usize) { (0..1,0) }
        fn split(&self,_:&Region,_:usize,_:u64) -> (usize,usize) { unreachable!() }
        fn next(&self,_:&Region,phase:&mut usize,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
            *phase += 1;
            let node = Node::root(b"adjacent");
            match *phase {
                1 => {
                    let mut b = Build::new(0,node.id(),0..1);
                    for span in [32..4128,0..32] {
                        b = b.slot(Work::Cell(node.declare()),0..1,&[],&[Span::new(FILE.source(),span)],
                            |_| Ok(Step::Ready(Value::new(()),0)));
                    }
                    b.enter()
                }
                2 => Ask::Slots(vec![(0,0,Rows::all(0..1)),(0,1,Rows::all(0..1))]),
                _ => Ask::Close(Rows::all(0..1),None),
            }
        }
    }
    let (bank,device) = device::bank(4128,128);
    let link = Arc::new(Link::new(Estimate {latency_ns:4096,bytes_per_s:1_000_000_000}));
    let scan = Scan::open(Pair,bank,Config {link,..Config::default()});
    let mut worker = Worker::new(0);
    for _ in 0..2 { scan.turn(&mut worker,&||0); }
    assert_eq!(spans(&device.take()),[0..4128]);
}

#[test]
fn a_full_queue_is_not_a_slow_link() {
    // One slot and eight pieces a megabyte apart. Each read waits 10 ms behind the reads of
    // another scan before a reader takes it, and is then 250 us on a link of 50 us and 1 GB/s.
    let pieces = Pieces((0..8).map(|i| (i*1_000_000..i*1_000_000+200_000,false)).collect());
    let link = Arc::new(Link::new(Estimate { latency_ns: 1_000, bytes_per_s: 1_000_000_000 }));
    let cfg = Config { link: link.clone(),batch_ns: 100_000,..Config::default() };
    let (bank,device) = device::bank(1 << 30,1);
    let s = Scan::open(pieces,bank,cfg).with_grain(1);
    let mut w = Worker::new(0);
    let (mut now,mut count) = (0,0);
    for _ in 0..1000 {
        if s.ended() { break; }
        s.turn(&mut w,&||now);
        for read in device.take() {
            assert_eq!(read.span().len(),200_000);
            now += 10_000_000;
            let read = read.take(now);
            now += 250_000;
            let bytes = Arc::from_iter(read.span().bytes.clone().map(|x| x as u8));
            read.complete(Ok(bytes),now);
            count += 1;
        }
        while let Poll::Ready(Some(item)) = s.next(1) { item.unwrap(); }
    }
    assert_eq!(count,8);
    let (begun,each) = link.price().unwrap();
    assert_eq!((begun+each*200_000.).round(),250_000.);
    // A region still waits for the queue and the link together.
    assert_eq!(link.mean_ns(),10_250_000);
}

struct Offer { tail:bool }

impl Frontier<Toy> for Offer {
    type Facts = u8;
    fn open(&self) -> (Range<u64>,u8) { (0..1,0) }
    fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { unreachable!() }
    fn next(&self,_:&Region,phase:&mut u8,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        *phase += 1;
        let rows = Rows::all(0..1);
        match *phase {
            1 => {
                let mut inputs = vec![Span::new(FILE.source(),1..2)];
                if self.tail { inputs.push(Span::new(FILE.source(),16..17)); }
                let count = inputs.len();
                let mut scope = Build::new(0,Node::root(b"offer").id(),0..1)
                    .slot(Work::Emit,0..1,&[],&inputs,move |args| {
                        assert_eq!(args.bytes.len(),count);
                        assert_eq!(&*args.bytes[0],&[9]);
                        Ok(Step::Ready(Value::new(()),0))
                    });
                scope.0.ahead.push((Span::new(FILE.source(),0..1),1.0));
                scope.enter()
            }
            2 => Ask::Slots(vec![(0,0,rows)]),
            _ => Ask::Close(rows,Some((0,0))),
        }
    }
}

#[test]
fn a_local_page_can_offer_its_neighbour_without_decoding_it() {
    let (bank,device) = device::bank(32,1);
    let link = Arc::new(Link::new(Estimate { latency_ns:32,bytes_per_s:1_000_000_000 }));
    let s = Scan::open(Offer { tail:false },bank.clone(),Config { link,..Config::default() });
    let mut w = Worker::new(0);
    for _ in 0..2 { s.turn(&mut w,&||0); }
    let mut reads = device.take();
    assert_eq!(spans(&reads),[0..2]);
    reads.pop().unwrap().take(0).complete(Ok(Arc::from([8,9])),1);
    s.turn(&mut w,&||1);
    assert!(matches!(s.next(2),Poll::Ready(Some(Ok(_)))));
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

#[test]
fn the_last_slot_can_carry_a_neighbour_but_must_refill_with_the_tail() {
    let (bank,device) = device::bank(32,1);
    let link = Arc::new(Link::new(Estimate { latency_ns:32,bytes_per_s:1_000_000_000 }));
    let s = Scan::open(Offer { tail:true },bank.clone(),Config { link,..Config::default() });
    let mut w = Worker::new(0);
    for _ in 0..2 { s.turn(&mut w,&||0); }
    let mut reads = device.take();
    assert_eq!(spans(&reads),[0..2]);
    reads.pop().unwrap().take(0).complete(Ok(Arc::from([8,9])),1);
    let mut reads = device.take();
    assert_eq!(spans(&reads),[16..17]);
    reads.pop().unwrap().take(1).complete(Ok(Arc::from([7])),2);
    s.turn(&mut w,&||2);
    assert!(matches!(s.next(3),Poll::Ready(Some(Ok(_)))));
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

struct OverlappingOffer;

impl Frontier<Toy> for OverlappingOffer {
    type Facts = u8;
    fn open(&self) -> (Range<u64>,u8) { (0..2,0) }
    fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { (0,0) }
    fn next(&self,r:&Region,phase:&mut u8,made:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        if r.rows == (0..2) { return Ask::Cut(1) }
        let first = r.rows.start == 0;
        let rows = Rows::all(r.rows.clone());
        *phase += 1;
        match *phase {
            1 => {
                let span = Span::new(FILE.source(),if first { 0..1 } else { 8..9 });
                let mut scope = Build::new(0,Node::root(b"overlap").id(),r.rows.clone())
                    .slot(Work::Emit,r.rows.clone(),&[],&[span],|_| Ok(Step::Ready(Value::new(()),0)));
                scope.0.seal();
                if !first { scope.0.ahead.push((Span::new(FILE.source(),0..1),1.0)); }
                scope.enter()
            }
            2 => Ask::Slots(vec![(0,0,rows)]),
            _ => {
                assert_eq!(made[0].value.is_err(),first);
                Ask::Close(rows,None)
            }
        }
    }
}

#[test]
fn a_queued_offer_can_overlap_a_failed_flight() {
    let (bank,device) = device::bank(32,1);
    let link = Arc::new(Link::new(Estimate { latency_ns:2,bytes_per_s:1_000_000_000 }));
    let s = Scan::open(OverlappingOffer,bank.clone(),Config { link,batch_ns:100_000,..Config::default() }).with_grain(1);
    let mut w = Worker::new(0);
    for _ in 0..4 { s.turn(&mut w,&||0); }
    let mut reads = device.take();
    assert_eq!(spans(&reads),[0..1]);
    reads.pop().unwrap().take(0).complete(Err("lost".into()),1);
    let mut reads = device.take();
    assert_eq!(spans(&reads),[8..9]);
    reads.pop().unwrap().take(0).complete(Ok(Arc::from([9])),2);
    for _ in 0..4 { s.turn(&mut w,&||2); }
    assert!(s.ended());
    assert_eq!(bank.lock().unwrap().drawn(),0);
}
