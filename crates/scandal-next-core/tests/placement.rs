mod device;
mod toy;
use std::ops::Range;
use std::sync::Arc;
use scandal_next_core::seam::{Ask, Frontier, Made, Node, Region, Span, Standings, Step, Value, Work, serial::Stepped};
use toy::{Build, FILE, Rows, Toy};

struct Walk(bool);
impl Frontier<Toy> for Walk {
    type Facts = usize;
    fn open(&self) -> (Range<u64>, usize) { (10..12, 0) }
    fn split(&self, _: &Region, _:usize, _:u64) -> (usize, usize) { unreachable!() }
    fn next(&self, r: &Region, n: &mut usize, made: &[Made<Toy>], s: &dyn Standings) -> Ask<Toy> {
        *n += 1;
        let span = |range| Span::new(FILE.source(), range);
        match *n {
            1 => {
                let mut b = Build::new(0, Node::root(b"d").id(), r.rows.clone())
                    .slot(Work::Emit, 0..1, &[], &[span(1..4)], |i| {
                        assert_eq!(&*i.bytes[0], &[1,2,3]);
                        Ok(Step::Ready(Value::new(()), 1))
                    });
                b.0.seal();
                b.0.reach(0, 10..12);
                b.enter()
            }
            2 if self.0 => Ask::Cut(11),
            2 => {
                assert_eq!(s.cost(&[span(2..4),span(3..6)]),4);
                assert!(s.link().bytes_per_s > 0);
                Ask::Slots(vec![(0,0,Rows(vec![0..1]))])
            }
            _ => {
                assert!(made[0].value.is_ok());
                assert_eq!(s.cost(&[span(1..5)]),1);
                Ask::Close(Rows(vec![]), Some((0,0)))
            }
        }
    }
}

#[test]
fn sealed_region_refuses_cut_before_splitting_facts() {
    assert_eq!(Stepped::start(Walk(true), ||0).turn(&mut vec![]).unwrap_err().rule,"cut after seal");
}

#[test]
fn consuming_completion_routes_to_issuer_and_prices_only_holes() {
    let mut a = Stepped::start(Walk(false), ||0);
    let mut b = Stepped::start(Walk(false), ||0);
    let mut reads = vec![];
    a.turn(&mut reads).unwrap();
    b.turn(&mut reads).unwrap();
    let read = reads.pop().unwrap();
    assert_eq!(read.name(), FILE);
    read.take(0).complete(Ok(Arc::from([1,2,3])),1);
    assert!(!a.turn(&mut reads).unwrap());
    assert!(b.turn(&mut reads).unwrap());
    assert!(b.next().unwrap().is_ok());
}

#[test]
fn host_hits_and_device_misses_agree() {
    for cached in [true,false] {
        let (bank,device) = device::bank(8,1);
        let scan = scandal_next_core::Scan::open(Walk(false),bank.clone(),Default::default())
            .with_resident(move |s| (cached && s.bytes == (1..4)).then(|| Arc::from([1,2,3])));
        let mut worker = scandal_next_core::Worker::new(0);
        let mut count = 0;
        for _ in 0..10 {
            scan.turn(&mut worker,&||0);
            for read in device.take() {
                count += 1;
                read.take(0).complete(Ok(Arc::from([1,2,3])),1);
            }
            if let std::task::Poll::Ready(Some(v)) = scan.next(1) { assert!(v.is_ok()); break; }
        }
        assert!(scan.ended());
        assert_eq!(count,usize::from(!cached));
        assert_eq!(bank.lock().unwrap().drawn(),0);
    }
}

#[test]
fn immutable_image_is_charged_once_until_handover() {
    let (bank,_device) = device::bank(12,1);
    let scan = scandal_next_core::Scan::open(Walk(false),bank.clone(),Default::default())
        .with_image(10,|s| (s.bytes == (1..4)).then(|| Arc::from([1,2,3])));
    assert_eq!(bank.lock().unwrap().drawn(),10);
    scan.turn(&mut scandal_next_core::Worker::new(0),&||0);
    assert_eq!(bank.lock().unwrap().drawn(),11);
    assert!(matches!(scan.next(1),std::task::Poll::Ready(Some(Ok(_)))));
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

#[test]
fn no_division_inside_a_sealed_layout_or_on_a_busy_worker() {
    for workers in [1,2] {
        let (bank,_device) = device::bank(8,1);
        let scan = scandal_next_core::Scan::open(Walk(false),bank,scandal_next_core::Config {
            workers, ..Default::default()
        }).with_resident(|s| (s.bytes == (1..4)).then(|| Arc::from([1,2,3])))
          .with_division(|_,_,phase| (*phase == 1).then_some((11,10_000_000)));
        scan.turn(&mut scandal_next_core::Worker::new(0),&||0);
        assert!(matches!(scan.next(1),std::task::Poll::Ready(Some(Ok(_)))));
    }
}

#[cfg(feature="counts")]
#[test]
fn sealed_pieces_do_not_publish_through_the_shared_open() {
    let bank = Arc::new(std::sync::Mutex::new(scandal_next_core::Bank::new(64,1,|_| unreachable!())));
    let scan = scandal_next_core::Scan::open(Mixed,bank,Default::default());
    let mut worker = scandal_next_core::Worker::new(0);
    scan.turn(&mut worker,&|| 0);
    assert!(matches!(scan.next(1),std::task::Poll::Ready(Some(Ok(_)))));
}

#[cfg(feature="counts")]
struct Mixed;

#[cfg(feature="counts")]
impl Frontier<Toy> for Mixed {
    type Facts = usize;
    fn open(&self) -> (Range<u64>, usize) { (0..2,0) }
    fn split(&self,_:&Region,_:usize,_:u64) -> (usize,usize) { unreachable!() }
    fn next(&self, _: &Region, n:&mut usize, _: &[Made<Toy>], _: &dyn Standings) -> Ask<Toy> {
        *n += 1;
        match *n {
            1 => {
                let node = Node::root(b"mixed");
                let mut b = Build::new(0,node.id(),0..2)
                    .slot(Work::Open(node.declare()),0..2,&[],&[],|_| Ok(Step::Ready(Value::new(()),0)))
                    .slot(Work::Decode(node.declare()),0..1,&[],&[],|_| {
                        Ok(Step::Ready(Value::new(scandal_next_core::lock_count()),0))
                    })
                    .slot(Work::Emit,0..1,&[scandal_next_core::seam::Input { scope:0,slot:1,required:true }],&[],|i| {
                        let locks = i.values[0].unwrap().downcast_ref::<u64>().unwrap();
                        // The one bound input takes its mutex. Neither the
                        // private publication nor an empty input list takes a lock.
                        assert_eq!(*locks+1,scandal_next_core::lock_count(),"expected one input lock");
                        Ok(Step::Ready(Value::new(()),0))
                    });
                b.0.reach(0,0..2);
                b.0.seal();
                b.enter()
            }
            2 => Ask::Slots(vec![(0,0,Rows(vec![0..2])),(0,1,Rows(vec![0..1])),(0,2,Rows(vec![0..1]))]),
            _ => Ask::Close(Rows(vec![0..1]),Some((0,2))),
        }
    }
}

#[cfg(feature="counts")]
#[test]
fn preparing_alternatives_keeps_one_generation_without_reentering_the_gate() {
    struct Compare(scandal_next_core::Budget<Toy>, Arc<scandal_next_core::Link>);
    impl Frontier<Toy> for Compare {
        type Facts = ();
        fn open(&self) -> (Range<u64>,()) { (0..1,()) }
        fn split(&self,_:&Region,_:(),_:u64) -> ((),()) { unreachable!() }
        fn next(&self,_:&Region,_:&mut (),_:&[Made<Toy>],s:&dyn Standings) -> Ask<Toy> {
            let before = scandal_next_core::lock_count();
            let span = Span::new(FILE.source(),1..8);
            s.prepare(std::slice::from_ref(&span));
            let link = s.link();
            assert_eq!(s.worker_bytes(),16);
            self.0.lock().unwrap().set_memory(8);
            self.1.land(1000,0,0,10_000_000);
            s.prepare(std::slice::from_ref(&span));
            assert_eq!(s.cost(&[span]),7);
            assert_eq!(scandal_next_core::lock_count(),before);
            assert_eq!(s.worker_bytes(),16);
            assert_eq!(s.link(),link);
            Ask::Close(Rows(vec![]),None)
        }
    }
    let (bank,_) = device::bank(32,1);
    let link = Arc::new(scandal_next_core::Link::default());
    let scan = scandal_next_core::Scan::open(Compare(bank.clone(),link.clone()),bank,
        scandal_next_core::Config { workers:2,link,..Default::default() });
    scan.turn(&mut scandal_next_core::Worker::new(0),&||0);
    assert!(matches!(scan.next(0),std::task::Poll::Ready(None)));
}

struct LateAlias(bool);

impl Frontier<Toy> for LateAlias {
    type Facts = u8;
    fn open(&self) -> (Range<u64>,u8) { (0..1,0) }
    fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { unreachable!() }
    fn next(&self,_:&Region,phase:&mut u8,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let rows = Rows(vec![0..1]);
        *phase += 1;
        match *phase {
            1 | 3 => {
                let at = u16::from(*phase == 3);
                let root = Node::root(b"alias");
                let mut scope = Build::new(at,root.child(at.into()).id(),0..1)
                    .slot(Work::Cell(root.declare()),0..1,&[],&[],|_| Ok(Step::Ready(Value::new(7),1)));
                if self.0 || at == 1 { scope.0.reach(0,0..1); }
                scope.enter()
            }
            2 => Ask::Slots(vec![(0,0,rows)]),
            4 => Ask::Slots(vec![(1,0,rows)]),
            _ => Ask::Close(rows,Some((1,0))),
        }
    }
}

#[test]
fn a_late_alias_requires_a_declaration_on_the_original_slot() {
    for both in [true,false] {
        let mut serial = Stepped::start(LateAlias(both),||0);
        assert_eq!(serial.turn(&mut vec![]).is_ok(),both);
        let (bank,_) = device::bank(8,1);
        let scan = scandal_next_core::Scan::open(LateAlias(both),bank.clone(),Default::default());
        scan.turn(&mut scandal_next_core::Worker::new(0),&||0);
        let result = scan.next(1);
        if both {
            assert!(matches!(result,std::task::Poll::Ready(Some(Ok(_)))));
        } else {
            assert!(matches!(result,std::task::Poll::Ready(Some(Err(scandal_next_core::seam::Failure::Stuck(_,"duplicate key"))))),
                "undeclared key accepted");
        }
        assert_eq!(scan.recipes(),1);
        assert_eq!(bank.lock().unwrap().drawn(),0);
    }
}
