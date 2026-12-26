mod device;
mod toy;
use std::sync::atomic::{AtomicUsize,Ordering::Relaxed};
use std::ops::Range;
use std::sync::Arc;
use std::task::Poll;
use scandal_next_core::{Config, Scan, Worker, Turned};
use scandal_next_core::seam::{Ask, Failure, Frontier, Made, Node, Read, Region, Selection, Span, Standing, Standings, Step, Value, Work};
use toy::{Build, FILE, Rows, Toy};

struct Disk(Vec<Read<Toy>>,device::Device<Toy>);
impl Disk {
    fn step<F:Frontier<Toy>>(&mut self,scan: &Scan<Toy,F>,worker: &mut Worker<Vec<u8>>) -> bool {
        let turn = scan.turn(worker,&||0);
        for read in self.1.take() {
            assert_eq!(read.name(),FILE);
            self.0.push(read);
        }
        matches!(turn,Turned::Did)
    }
}

struct Gate(bool);
impl Frontier<Toy> for Gate {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..2,0) }
    fn split(&self,_:&Region,n:usize,_:u64) -> (usize,usize) { (n,n) }
    fn next(&self,r:&Region,n:&mut usize,m:&[Made<'_,Toy>], view: &dyn Standings) -> Ask<Toy> {
        assert_eq!(view.standing(0,2), None);
        assert_eq!(view.standing(1,0), None);
        if *n == 1 { assert_eq!(view.standing(0,0), Some(Standing::Unasked)); }
        for done in m { assert_eq!(view.standing(done.scope,done.slot), Some(Standing::Made)); }
        let node = Node::root(b"gate");
        let wait = |i| Ask::Slots(vec![(0,i,Rows::all(0..2))]);
        let rows = Rows::all(r.rows.clone());
        *n += 1;
        match *n {
            1 => Build::new(0,node.id(),0..2)
                .slot(Work::Open(node.declare()),0..2,&[],&[Span::new(FILE.source(),2..10)],|_| Ok(Step::Ready(Value::new(2),17)))
                .slot(Work::Cell(node.declare()),0..2,&[],&[Span::new(FILE.source(),0..1)],|_| Ok(Step::Ready(Value::new(1),0))).enter(),
            2 => Ask::Cut(1),
            3 if r.rows.start==0 => wait(1),
            3 => wait(0),
            4 if r.rows.start==0 && self.0 => wait(0),
            _ if m.is_empty() => Ask::Wait,
            _ if m[0].slot==0 => Ask::Close(rows,Some((0,0))),
            _ => Ask::Close(rows,None),
        }
    }
}

#[test]
fn retry_when_head_moves_or_subscribes_and_charge_shared_emit_once() {
    for joins in [false,true] {
        let (bank,device) = device::bank(1,3);
        let scan = Scan::open(Gate(joins),bank.clone(),Config::default());
        let mut disk = Disk(vec![],device);
        let mut w = Worker::new(0);
        let drive = |w:&mut Worker<Vec<u8>>, d:&mut Disk| {
            for _ in 0..64 {
                if !d.step(&scan,w) { return; }
            }
            panic!("busy retry")
        };
        for span in [0..1,2..10] {
            drive(&mut w,&mut disk);
            assert_eq!(disk.0.len(),1);
            let read = disk.0.pop().unwrap();
            assert_eq!(read.span().bytes,span);
            let bytes = vec![0;read.span().len() as usize];
            read.take(0).complete(Ok(bytes.into()),2);
        }
        drive(&mut w,&mut disk);
        assert_eq!(bank.lock().unwrap().drawn(),17);
        for _ in 0..if joins { 2 } else { 1 } {
            assert_eq!(bank.lock().unwrap().drawn(),17);
            assert!(matches!(scan.next(1),Poll::Ready(Some(Ok(_)))));
            drive(&mut w,&mut disk);
        }
        assert_eq!(bank.lock().unwrap().drawn(),0);
        assert!(matches!(scan.next(1),Poll::Ready(None)));
    }
}

struct Change;
impl Frontier<Toy> for Change {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..2,0) }
    fn split(&self,_:&Region,n:usize,_:u64) -> (usize,usize) { (n,n) }
    fn next(&self,_:&Region,n:&mut usize,_:&[Made<'_,Toy>], _: &dyn Standings) -> Ask<Toy> {
        *n += 1;
        match *n {
            1 => Build::new(0,Node::root(b"test").id(),0..2)
                .slot(Work::Emit,0..2,&[],&[],|_| Ok(Step::Ready(Value::new(0),7))).enter(),
            2 => Ask::Slots(vec![(0,0,Rows::all(0..2))]),
            3 => Ask::Cut(1),
            _ => Ask::Slots(vec![(0,0,Rows::all(0..1))]),
        }
    }
}

#[test]
fn made_under_a_different_selection_after_cut_is_stuck() {
    let (bank,device) = device::bank(1,1);
    let scan = Scan::open(Change,bank,Config::default());
    let mut w = Worker::new(0);
    while matches!(scan.turn(&mut w,&||0),Turned::Did) {}
    assert!(device.take().is_empty());
    assert!(matches!(scan.next(1),Poll::Ready(Some(Err(Failure::Stuck(_,"two selections"))))));
}

struct Slow;
impl Frontier<Toy> for Slow {
    type Facts = u8;
    fn open(&self) -> (Range<u64>,u8) { (0..128,0) }
    fn split(&self,_:&Region,f:u8,_:u64) -> (u8,u8) { (f,f) }
    fn next(&self,r:&Region,f:&mut u8,m:&[Made<'_,Toy>], _: &dyn Standings) -> Ask<Toy> {
        let at = r.rows.start;
        if r.rows.end-at>1 { return Ask::Cut(at+1); }
        let node = Node::root(b"slow");
        let rows = Rows::all(r.rows.clone());
        *f += 1;
        match *f {
            1 => Build::new(0,node.id(),r.rows.clone()).slot(Work::Cell(node.declare()),r.rows.clone(),
                &[],&[Span::new(FILE.source(),2*at..2*at+1)],|_| Ok(Step::Ready(Value::new(()),0))).enter(),
            2 => Ask::Slots(vec![(0,0,rows)]),
            _ if m.is_empty() => Ask::Wait,
            _ => Ask::Close(rows,Some((0,0))),
        }
    }
}

#[test]
fn stopped_device_limits_exploration_by_byte_credit() {
    let (bank,device) = device::bank(2,1024);
    let scan = Scan::open(Slow,bank,Config { workers: 2,..Default::default() });
    let mut disk = Disk(vec![],device);
    let mut w = Worker::new(0);
    while disk.step(&scan,&mut w) {}
    assert_eq!(disk.0.len(),2);
    disk.0.remove(0).take(0).complete(Ok(Arc::from([0])),0);
    while disk.step(&scan,&mut w) {}
    assert_eq!(disk.0.len(),2);
}

#[test]
fn cancellation_releases_queued_landings_but_keeps_the_device_charged() {
    for (memory,in_flight) in [(2,1),(4,2)] {
        let (bank,device) = device::bank(memory,2);
        let scan = Scan::open(Slow,bank.clone(),Config { workers: 2,..Default::default() });
        let mut disk = Disk(vec![],device);
        let mut w = Worker::new(0);
        while disk.step(&scan,&mut w) {}
        disk.0.remove(0).take(0).complete(Ok(Arc::from([0])),1);
        // Spare credit lets the device refill the slot before cancellation.
        disk.0.extend(disk.1.take());
        scan.cancel(Failure::Format("stop".to_owned()));
        let taken = bank.lock().unwrap().taken();
        assert_eq!(taken,in_flight);
        assert_eq!(disk.0.len(),in_flight);
        drop(disk);
        assert_eq!(bank.lock().unwrap().drawn(),0);
        assert!(matches!(scan.next(1),Poll::Ready(Some(Err(Failure::Format(_))))));
    }
}

struct Alias;
impl Frontier<Toy> for Alias {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..1,0) }
    fn split(&self,_:&Region,_:usize,_:u64) -> (usize,usize) { unreachable!() }
    fn next(&self,_:&Region,n:&mut usize,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let node = Node::root(b"input");
        *n += 1;
        match *n {
            1 => Build::new(0,node.id(),0..1)
                .slot(Work::Cell(node.declare()),0..1,&[],&[],|_| Ok(Step::Ready(Value::new(1),73)))
                .slot(Work::Emit,0..1,&[scandal_next_core::seam::Input { scope:0,slot:0,required:true }],
                    &[],|i| Ok(Step::Ready(i.values[0].unwrap().clone(),0))).enter(),
            2 => Ask::Slots(vec![(0,0,Rows::all(0..1)),(0,1,Rows::all(0..1))]),
            _ => Ask::Close(Rows::all(0..1),Some((0,1))),
        }
    }
}

#[test]
fn a_zero_weight_alias_keeps_its_input_charge_until_handover() {
    let (bank,_device) = device::bank(80,1);
    let scan = Scan::open(Alias,bank.clone(),Config::default());
    scan.turn(&mut Worker::new(0),&||0);
    assert_eq!(bank.lock().unwrap().drawn(),73);
    assert!(matches!(scan.next(1),Poll::Ready(Some(Ok(_)))));
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

struct BlockedHead(Arc<AtomicUsize>);

impl Frontier<Toy> for BlockedHead {
    type Facts = u8;
    fn open(&self) -> (Range<u64>,u8) { (0..5,0) }
    fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { (0,0) }
    fn next(&self,r:&Region,n:&mut u8,m:&[Made<'_,Toy>],view:&dyn Standings) -> Ask<Toy> {
        if r.rows.end-r.rows.start > 1 {
            if r.rows.start == 1 {
                assert_eq!(view.pressure(),1,"the first region is waiting on a read");
                assert!(view.division_cost().is_some(),"a parked read cannot occupy the other CPU");
            }
            return Ask::Cut(r.rows.start+1)
        }
        let rows = Rows::all(r.rows.clone());
        if r.rows.start != 0 {
            self.0.fetch_add(1,Relaxed);
            return Ask::Close(rows,None)
        }
        *n += 1;
        match *n {
            1 => Build::new(0,Node::root(b"head").id(),0..1)
                .slot(Work::Emit,0..1,&[],&[Span::new(FILE.source(),0..1)],|_| Ok(Step::Ready(Value::new(0),0))).enter(),
            2 => Ask::Slots(vec![(0,0,rows)]),
            _ if m.is_empty() => Ask::Wait,
            _ => Ask::Close(rows,Some((0,0))),
        }
    }
}

#[test]
fn completed_suffixes_do_not_feed_the_decode_queue() {
    let (bank,_device) = device::bank(1024,4);
    let done = Arc::new(AtomicUsize::new(0));
    let scan = Scan::open(BlockedHead(done.clone()),bank,Config { workers:2,move_ns:2000,..Default::default() });
    let mut disk = Disk(vec![],_device);
    let mut w = Worker::new(0);
    while disk.step(&scan,&mut w) {}
    assert_eq!(disk.0.len(),1);
    assert_eq!(done.load(Relaxed),4,"closing a suffix cannot block the next one");
}

#[test]
fn pricing_a_division_does_not_publish_an_ordinary_cut() {
    let (bank,_device) = device::bank(1024,4);
    let scan = Scan::open(BlockedHead(Arc::default()),bank,Config { workers:2,..Default::default() });
    let mut w = Worker::new(0);
    assert!(matches!(scan.turn(&mut w,&||0),Turned::Did));
    assert!(matches!(scan.turn(&mut w,&||0),Turned::Did));
    assert_eq!(_device.take().len(),1);
}

#[test]
fn pressure_counts_only_workers_without_a_turn() {
    struct Turns;
    impl Frontier<Toy> for Turns {
        type Facts = ();
        fn open(&self) -> (Range<u64>,()) { (0..4,()) }
        fn split(&self,_:&Region,_:(),_:u64) -> ((),()) { ((),()) }
        fn next(&self,r:&Region,_:&mut (),_:&[Made<'_,Toy>],view:&dyn Standings) -> Ask<Toy> {
            if r.rows.end > 1 {
                assert_eq!(view.pressure(),r.rows.end.saturating_sub(2) as usize);
                Ask::Cut(r.rows.end-1)
            } else {
                Ask::Close(Rows::all(r.rows.clone()),None)
            }
        }
    }
    let (bank,_device) = device::bank(1024,4);
    let s = Scan::open(Turns,bank,Config { workers:3,..Default::default() });
    assert!(matches!(s.turn(&mut Worker::new(0),&||0),Turned::Did));
}

#[test]
fn a_recipe_is_priced_on_the_supplied_cpu_clock() {
    struct Cpu;
    impl Frontier<Toy> for Cpu {
        type Facts = u8;
        fn open(&self) -> (Range<u64>,u8) { (0..1,0) }
        fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { unreachable!() }
        fn next(&self,_:&Region,n:&mut u8,m:&[Made<'_,Toy>],_:&dyn Standings) -> Ask<Toy> {
            *n += 1;
            match *n {
                1 => Build::new(0,Node::root(b"cpu").id(),0..1)
                    .slot(Work::Emit,0..1,&[],&[],|_| Ok(Step::Ready(Value::new(0),0))).enter(),
                2 => Ask::Slots(vec![(0,0,Rows::all(0..1))]),
                _ => {
                    assert_eq!(m[0].ns,7);
                    Ask::Close(Rows::all(0..1),None)
                }
            }
        }
    }
    let (bank,_device) = device::bank(1024,4);
    let s = Scan::open(Cpu,bank,Config::default());
    let ticks = AtomicUsize::new(0);
    assert!(matches!(s.turn_with_cpu(&mut Worker::new(0),&||0,&||ticks.fetch_add(7,Relaxed) as u64),Turned::Did));
}
