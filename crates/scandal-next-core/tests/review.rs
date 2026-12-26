#![cfg_attr(all(loom, feature = "loom"), allow(dead_code, unused_imports))]
// Port of /mnt/nvme/sn/bench/core4/core4_review.rs to consuming reads.
mod device;
mod toy;
#[cfg(not(all(loom, feature = "loom")))]
#[path="review/races.rs"] mod races;
#[cfg(all(loom, feature = "loom"))]
#[path="review/models.rs"] mod models;
use toy::{Build,Toy,Rows,FILE};
use scandal_next_core::{Bank,Scan,Turned,Worker};
use scandal_next_core::seam::Read;
use scandal_next_core::Config;
use scandal_next_core::seam::{Ask,Frontier,Input,Made,Node,Region,Selection,Span,Step,Value,Work,serial::Serial};
use std::ops::Range;
use std::sync::Arc;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::Mutex;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::Mutex;
use std::task::Poll;


struct Disk(Vec<Read<Toy>>,device::Device<Toy>);
fn span(i:u64)->Span { Span::new(FILE.source(),i..i+1) }
fn ask(i:u32)->Ask<Toy> { Ask::Slots(vec![(0,i,Rows::all(0..2))]) }
fn drive<F:Frontier<Toy>>(s:&Scan<Toy,F>,d:&mut Disk) {
    let mut w=Worker::new(0);
    for _ in 0..4096 {
        match s.turn(&mut w,&||0) {
            Turned::Did => (),
            _ => { d.0.extend(d.1.take()); return; }
        }
    }
    panic!("no quiescence");
}
static EXPLORED:std::sync::atomic::AtomicUsize=std::sync::atomic::AtomicUsize::new(0);
enum Case { Overlap, Tail, Inherited, Siblings, Panic, Late, Blocked, Failed }
impl Frontier<Toy> for Case {
    type Facts=usize;
    fn open(&self)->(Range<u64>,usize) { (0..if matches!(self,Case::Blocked){128}else{2},0) }
    fn split(&self,_:&Region,f:usize,_:u64)->(usize,usize) { (f,f) }
    fn next(&self,r:&Region,f:&mut usize,m:&[Made<'_,Toy>], _: &dyn scandal_next_core::seam::Standings)->Ask<Toy> {
        let n=Node::root(b"a");
        let range=r.rows.clone();
        let start=range.start;
        let rows=Rows::all(range.clone());
        let close=|i| Ask::Close(rows.clone(),Some((0,i)));
        let build=|| Build::new(0,n.id(),range.clone());
        let phase=*f;
        *f+=1;
        match self {
            Self::Overlap=>match phase {
                0=>Ask::Cut(1),
                1 if start==0=>build().slot(Work::Emit,0..1,&[],&[span(0)],|_|Ok(Step::Ready(Value::new(4),0))).enter(),
                1=>build().slot(Work::Cell(n.declare()),1..2,&[],&[span(3)],|_|Ok(Step::Ready(Value::new(3),0)))
                   .slot(Work::Emit,1..2,&[],&[span(0)],|_|Ok(Step::Ready(Value::new(4),0))).enter(),
                2=>ask(0), 3 if start==1=>ask(1), _=>close(start as u32)
            },
            Self::Tail=>match phase {
                0=>Ask::Cut(1),
                1 if start==0=>build().slot(Work::Emit,0..1,&[],&[span(1),span(3)],|_|Ok(Step::Ready(Value::new(4),0))).enter(),
                1=>build().slot(Work::Emit,1..2,&[],&[],|_|panic!("tail")).enter(),
                2=>ask(0), _=>close(0)
            },
            Self::Inherited=>match phase {
                0=>build().slot(Work::Cell(n.declare()),0..2,&[],&[],|_|Ok(Step::Ready(Value::new(4),0)))
                    .slot(Work::Open(n.declare()),0..2,&[Input{scope:0,slot:0,required:true}],&[],|_|Ok(Step::Ready(Value::new(5),0))).enter(),
                1=>ask(0), 2=>Ask::Cut(1), 3=>ask(1), _=>close(1)
            },
            Self::Siblings=>match phase {
                0=>Ask::Cut(1),
                1=>{
                    let mut page=build().slot(Work::Open(n.declare()),0..1,&[],&[span(0)],|_|Ok(Step::Ready(Value::new(4),0)));
                    page.0.reach(0,0..2);
                    page.enter()
                },
                2=>ask(0), _=>close(0)
            },
            Self::Panic=>match phase {
                0=>build().slot(Work::Emit,0..2,&[],&[span(1)],|_|panic!("parser")).enter(),
                1=>ask(0), _=>close(0)
            },
            Self::Late=>match phase {
                0=>Ask::Cut(1),
                1 if start==0=>build().slot(Work::Emit,0..1,&[],&[span(0)],|_|Ok(Step::Ready(Value::new(4),0)))
                    .slot(Work::Cell(n.declare()),0..1,&[],&[span(2)],|_|panic!("retired")).enter(),
                1=>build().slot(Work::Emit,1..2,&[],&[span(3)],|_|Ok(Step::Ready(Value::new(4),0))).enter(),
                2 if start==0=>Ask::Slots(vec![(0,0,rows.clone()),(0,1,rows.clone())]),
                2=>ask(0), _=>close(0)
            },
            Self::Blocked=>match phase {
                _ if range.end-start>1=>{*f=0;Ask::Cut(start+1)},
                0=>{EXPLORED.fetch_add(1,std::sync::atomic::Ordering::Relaxed);build().slot(Work::Emit,range,&[],&[span(2*start)],|_|Ok(Step::Ready(Value::new(4),0))).enter()},
                1=>Ask::Slots(vec![(0,0,rows.clone())]), _=>close(0)
            },
            Self::Failed=>match phase {
                0=>build().slot(Work::Cell(n.declare()),0..2,&[],&[span(0)],|_|Ok(Step::Ready(Value::new(1),0)))
                    .slot(Work::Open(n.declare()),0..2,&[],&[span(0)],|_|Ok(Step::Ready(Value::new(2),0))).enter(),
                1=>ask(0), 2=>{assert!(m[0].value.is_err());ask(1)}, _=>close(1)
            }
        }
    }
}
fn setup(case:Case,slots:usize)->(Scan<Toy,Case>,Arc<Mutex<Bank<Toy>>>,Disk) {
    let (bank,device) = device::bank(1024,slots);
    let s=Scan::open(case,bank.clone(),Config{workers:2,..Config::default()});
    (s,bank,Disk(vec![],device))
}
#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn inherited() {
    let serial=Serial::<Toy>{clock:&||0,pick:None,fetch:&mut|_,_|unreachable!()}.run(&Case::Inherited).unwrap();
    assert_eq!(serial.batches.len(),2);
    let (s,_,mut d)=setup(Case::Inherited,2);
    drive(&s,&mut d);
    match s.next(1) { Poll::Ready(Some(Err(e)))=>panic!("{e:?}"),Poll::Ready(Some(Ok(_)))=>(),_=>panic!() }
}
#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn siblings() {
    let serial=Serial::<Toy>{clock:&||0,pick:None,fetch:&mut|_,_|Ok(Arc::from([1]))}.run(&Case::Siblings);
    let serial = serial.unwrap();
    assert_eq!((serial.counts.recipes,serial.counts.reads,serial.batches.len()),(1,1,2));
    let (s,_,mut d)=setup(Case::Siblings,2);
    drive(&s,&mut d);
    assert_eq!(d.0.len(),1);
    d.0.pop().unwrap().take(0).complete(Ok(Arc::from([1])),1);
    drive(&s,&mut d);
    assert_eq!(s.recipes(),1);
}
#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn unwind() {
    let (s,b,mut d)=setup(Case::Panic,2);
    drive(&s,&mut d);
    d.0.pop().unwrap().take(0).complete(Ok(Arc::from([1])),1);
    drive(&s,&mut d);
    assert!(s.ended());
    assert!(matches!(s.next(1),Poll::Ready(Some(Err(_)))));
    drive(&s,&mut d);
    let remaining=b.lock().unwrap().drawn();
    drop(s);
    assert_eq!(b.lock().unwrap().drawn(),0);
    assert_eq!(remaining,0);
}
#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn late() {
    let (s,b,mut d)=setup(Case::Late,2);
    drive(&s,&mut d);
    // Force a real outstanding read at retirement, even with a
    // worker that drains resident results before issuing.
    assert_eq!(d.0.len(),2);
    let first = d.0.remove(0);
    first.take(0).complete(Ok(Arc::from([1])),1);
    drive(&s,&mut d);
    assert!(matches!(s.next(1),Poll::Ready(Some(Ok(_)))));
    drive(&s,&mut d);
    assert_eq!(d.0.len(),2);
    let r=d.0.remove(0);
    assert_eq!(*r.span(),span(2));
    r.take(0).complete(Ok(Arc::from([1])),1);
    drive(&s,&mut d);
    assert_eq!(s.recipes(),1);
    let remaining=b.lock().unwrap().drawn();
    assert_eq!(remaining,1);
}
#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn blocked() {
    let (s,_,mut d)=setup(Case::Blocked,1);
    drive(&s,&mut d);
    assert_eq!(d.0.len(),1);
    let seen=EXPLORED.load(std::sync::atomic::Ordering::Relaxed);
    assert!(seen<128,"explored {seen}");
}
#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn a_second_ask_retries_the_failed_range() {
    let (s,_,mut d)=setup(Case::Failed,2);
    drive(&s,&mut d);
    d.0.pop().unwrap().take(0).complete(Err("fail".into()),1);
    drive(&s,&mut d);
    assert_eq!(d.0.len(),1);
    let retry = d.0.pop().unwrap();
    assert_eq!(retry.span(),&span(0));
    retry.take(0).complete(Ok(Arc::from([3])),2);
    drive(&s,&mut d);
    assert!(matches!(s.next(2),Poll::Ready(Some(Ok(_)))));
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn stalled_head() {
    let (s,b,mut d)=setup(Case::Tail,1);
    drive(&s,&mut d);
    drive(&s,&mut d);
    assert_eq!(d.0.len(),1);
    d.0.pop().unwrap().take(0).complete(Ok(Arc::from([1])),1);
    drive(&s,&mut d);
    assert_eq!(b.lock().unwrap().taken(),0);
    // The original witness asserts Pending, then accepts ended() or a
    // retry. A lease failure now reports the lost tail synchronously.
    assert!(s.ended() || d.0.len()==1, "head stalled despite free slot");
    assert!(s.ended());
    assert_eq!(b.lock().unwrap().drawn(), 0);
    assert!(matches!(s.next(1), Poll::Ready(Some(Err(
        scandal_next_core::seam::Failure::Lost(r)))) if r == (1..2)));
    assert!(matches!(s.next(1), Poll::Ready(None)));
}

#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn overlap() {
    let (s,_,mut d)=setup(Case::Overlap,2);
    drive(&s,&mut d);
    assert_eq!(d.0.len(),2);
    d.0.sort_by_key(|r|r.span().bytes.start);
    // Force overlap while the first user still owns the byte. When
    // both land together the earlier region now closes first.
    let second = d.0.pop().unwrap();
    second.take(0).complete(Ok(Arc::from([1])),1);
    drive(&s,&mut d);
    assert_eq!(d.0.len(),1);
    d.0.pop().unwrap().take(0).complete(Ok(Arc::from([1])),1);
    drive(&s,&mut d);
    assert!(d.0.is_empty(),"reread");
}

struct Split;
impl Frontier<Toy> for Split {
    type Facts=usize;
    fn open(&self)->(Range<u64>,usize) { (0..2,0) }
    fn split(&self,_:&Region,f:usize,_:u64)->(usize,usize) { (f,f) }
    fn next(&self,r:&Region,f:&mut usize,m:&[Made<'_,Toy>], _: &dyn scandal_next_core::seam::Standings)->Ask<Toy> {
        let n=Node::root(b"split");
        let phase=*f;
        *f+=1;
        match phase {
            0=>Build::new(0,n.id(),0..1)
                .slot(Work::Emit,0..1,&[],&[span(2)],|_|Ok(Step::Ready(Value::new(1),0)))
                .slot(Work::Cell(n.declare()),0..1,&[],&[],|_|Ok(Step::Ready(Value::new(0),0))).enter(),
            1=>Build::new(1,n.child(1).id(),1..2)
                .slot(Work::Emit,1..2,&[],&[span(0)],|_|Ok(Step::Ready(Value::new(2),0))).enter(),
            2=>Ask::Slots(vec![(0,0,Rows::all(0..1)),(0,1,Rows::all(0..1)),(1,0,Rows::all(1..2))]),
            3=>{assert_eq!(m[0].slot,1);Ask::Cut(1)},
            _ if m.is_empty()=>Ask::Wait,
            _=>Ask::Close(Rows::all(r.rows.clone()),Some((r.rows.start as u16,0)))
        }
    }
}
#[cfg(not(all(loom, feature = "loom")))]
#[test]
fn split_debt() {
    let (b,device) = device::bank(0,1);
    let s=Scan::open(Split,b,Config{workers:2,..Config::default()});
    let mut d=Disk(vec![],device);
    drive(&s,&mut d);
    assert_eq!(d.0.len(),1);
    assert_eq!(*d.0[0].span(),span(2),"only head may borrow");
}

