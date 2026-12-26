mod device; mod toy;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use scandal_next_core::seam::step::Stepped;
use std::{ops::Range,sync::{Arc,Mutex},task::Poll};
use scandal_next_core::{Config,Scan,Turned,Worker,seam::*};
use toy::{Build,FILE,Rows,Toy};
struct Case(bool,Arc<Mutex<device::Device<Toy>>>);            // true: finding 1, false: finding 2
fn val(v:u8) -> Result<Step,String> { Ok(Step::Ready(Value::new(v),0)) }
fn num(v:&Value) -> u8 { *v.downcast_ref().unwrap() }
fn all(r:Range<u64>) -> Rows { Rows::all(r) }
impl Frontier<Toy> for Case {
    type Facts = u8;
    fn open(&self) -> (Range<u64>,u8) { (0..2+u64::from(self.0),0) }
    fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { if self.0 { (0,0) } else { (10,20) } }
    fn next(&self,r:&Region,f:&mut u8,m:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let (row,n,mine) = (r.rows.start,Node::root(b"w"),all(r.rows.clone()));
        let (cell,input) = (|i| Work::Cell(n.child(i).declare()),[Input { scope:0,slot:0,required:true }]);
        let x = |rows:Range<u64>| Build::new(0,n.child(50+row as u32).id(),rows.clone()).slot(cell(1),rows,&[],&[Span::new(FILE.source(),0..1)],|i| val(i.bytes[0][0]));
        if self.0 && r.rows.end > row+1 { return Ask::Cut(row+1) }
        let phase = *f; *f += 1;
        match (self.0,phase) {
            (true,0) => {
                let mut b = x(mine.0[0].clone()).slot(cell(2),0..3,&input,&[],|i| val(num(i.values[0].unwrap()))).slot(Work::Emit,r.rows.clone(),&[],&[],|_| val(0));
                b.0.reach(0,0..3); b.0.reach(1,0..3); b.enter()
            }
            (true,1) => {                                     // row 2: B's read fails before C binds
                if row == 2 { self.1.lock().unwrap().take().pop().unwrap().take(0).complete(Err("one".into()),1) }
                Ask::Slots([(0,0,all(0..1)),(0,1,all(0..1)),(0,2,mine)].into_iter().take(if row == 0 { 3 } else { 2 }).collect())
            }
            (true,_) if row == 0 || m.iter().any(|m| m.slot == 1) => Ask::Close(mine,(row == 2).then_some((0,1))),
            (false,0) => x(0..1).slot(cell(2),0..1,&[],&[],|_| val(0)).enter(),
            (false,1) => Build::new(1,n.id(),0..2).slot(cell(3),0..2,&input,&[],|i| val(num(i.values[0].unwrap()))).enter(),
            (false,2) => Ask::Cut(1),
            (false,10) => Ask::Slots(vec![(0,0,all(0..1)),(0,1,all(0..1))]),
            (false,11) => { let mut b = Build::new(2,n.child(9).id(),0..1).slot(Work::Emit,0..1,&[],&[],|_| val(0)); b.0.seal(); b.enter() }
            (false,12 | 20) => Ask::Slots(vec![(1,0,all(0..2))]),
            (false,_) if m.iter().any(|m| m.scope == 1) => Ask::Close(mine,Some((1,0))),
            _ => Ask::Wait,
        }
    }
}
fn run(case:bool,batches:usize) {
    let (bank,d) = device::bank(1024,4); let d = Arc::new(Mutex::new(d));
    let (s,mut w) = (Scan::open(Case(case,d.clone()),bank,Config { workers:2,..Config::default() }),Worker::new(0));
    for _ in 0..4 {
        while matches!(s.turn(&mut w,&||0),Turned::Did) {}
        for r in d.lock().unwrap().take() { r.take(0).complete(Ok(Arc::from([7])),1); }
    }
    for _ in 0..batches { let Poll::Ready(Some(b)) = s.next(2) else { panic!("nothing") }; assert_eq!(num(&b.unwrap().value),7); }
}
#[test] fn retry_is_not_joined_to_a_failed_chain() { run(true,1) }
#[test] fn sealed_asker_exports_its_inputs() { run(false,2) }

// The last owner of the short scope is the pending input of the long one.
struct OnDrop(mpsc::Sender<mpsc::Sender<()>>);
impl Drop for OnDrop {
    fn drop(&mut self) {
        let (tx,rx) = mpsc::channel();
        self.0.send(tx).unwrap();
        rx.recv_timeout(Duration::from_secs(2)).expect("ended blocked by landing");
    }
}

struct Short(mpsc::Sender<mpsc::Sender<()>>);
impl Frontier<Toy> for Short {
    type Facts = u8;
    fn open(&self) -> (Range<u64>,u8) { (0..2,0) }
    fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { (4,5) }
    fn next(&self,r:&Region,f:&mut u8,m:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let node = Node::root(b"short");
        let phase = *f;
        *f += 1;
        match phase {
            0 => {
                let probe = OnDrop(self.0.clone());
                Build::new(0,node.id(),0..1)
                    .slot(Work::Cell(node.declare()),0..1,&[],&[Span::new(FILE.source(),0..1)],
                        move |_| { let _ = &probe; val(1) }).enter()
            }
            1 => Build::new(1,node.child(1).id(),0..2)
                .slot(Work::Emit,0..2,&[Input { scope:0,slot:0,required:true }],&[],|_| val(2))
                .slot(Work::Cell(node.child(2).declare()),0..2,&[],&[],|_| val(3)).enter(),
            2 => Ask::Slots(vec![(0,0,all(0..1)),(1,0,all(0..2)),(1,1,all(0..2))]),
            3 => Ask::Cut(1),
            4 => Ask::Close(all(r.rows.clone()),None),
            _ if m.iter().any(|v| v.scope == 1) => Ask::Close(all(r.rows.clone()),Some((1,0))),
            _ => Ask::Wait,
        }
    }
}

#[test]
fn landing_releases_recipes_outside_the_gate() {
    let (tx,rx) = mpsc::channel();
    let (bank,d) = device::bank(1024,1);
    let s = Scan::open(Short(tx),bank,Config::default());
    let mut w = Worker::new(0);
    while matches!(s.turn(&mut w,&||0),Turned::Did) {}
    thread::scope(|scope| {
        let scan = &s;
        scope.spawn(move || {
            let ack = rx.recv_timeout(Duration::from_secs(2)).expect("scope still held");
            assert!(!scan.ended());
            let _ = ack.send(());
        });
        d.take().pop().unwrap().take(0).complete(Err("one".into()),1);
    });
}

struct Retry;
impl Frontier<Toy> for Retry {
    type Facts = u16;
    fn open(&self) -> (Range<u64>,u16) { (0..1,0) }
    fn split(&self,_:&Region,_:u16,_:u64) -> (u16,u16) { unreachable!() }
    fn next(&self,_:&Region,f:&mut u16,m:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let node = Node::root(b"retry");
        let phase = *f;
        *f += 1;
        match phase {
            0 | 2 => {
                if phase == 2 { assert!(matches!(m[0].value,Err(Failure::Format(e)) if e == "one")); }
                Build::new(phase,node.child(phase.into()).id(),0..1)
                    .slot(Work::Cell(node.declare()),0..1,&[],&[Span::new(FILE.source(),0..1)],
                        |i| val(i.bytes[0][0])).enter()
            }
            1 | 3 => Ask::Slots(vec![(phase-1,0,all(0..1))]),
            _ => Ask::Close(all(0..1),Some((2,0))),
        }
    }
}

#[test]
fn a_new_scope_retries_the_failed_local_key() {
    let mut reference = Stepped::start(Retry,||0);
    let (bank,d) = device::bank(1024,1);
    let s = Scan::open(Retry,bank,Config::default());
    let mut w = Worker::new(0);
    let mut reads = vec![];
    for reply in [Err("one".into()),Ok(Arc::<[u8]>::from([7]))] {
        reference.turn(&mut reads).unwrap();
        reads.pop().unwrap().take(0).complete(reply.clone(),1);
        while matches!(s.turn(&mut w,&||0),Turned::Did) {}
        let Some(read) = d.take().pop() else {
            if let Poll::Ready(Some(Err(e))) = s.next(1) { panic!("{e:?}") }
            panic!("missing read");
        };
        read.take(0).complete(reply,1);
    }
    reference.turn(&mut reads).unwrap();
    while matches!(s.turn(&mut w,&||0),Turned::Did) {}
    assert_eq!(num(&reference.next().unwrap().unwrap().value),7);
    let Poll::Ready(Some(Ok(b))) = s.next(1) else { panic!("missing retry") };
    assert_eq!(num(&b.value),7);
    assert!(reads.is_empty() && d.take().is_empty());
}
