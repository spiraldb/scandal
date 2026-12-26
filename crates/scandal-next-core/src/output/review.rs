use super::*;
use crate::{event::EventCount,lock_count};
use crate::seam::{Ask,Frontier,Made,Node,Region,Layout,Recipes,Inputs,Step,Work,serial::Serial};

struct Count(Mask);

impl Recipes<Test> for Count {
    fn run(&self, _: u32, i: Inputs<'_,Test>) -> Result<Step,u8> {
        Ok(Step::Ready(Value::new(i.under.count()),0))
    }
}

impl Frontier<Test> for Count {
    type Facts = bool;
    fn open(&self) -> (Range<u64>,bool) { (0..4,false) }
    fn split(&self, _: &Region, _: bool, _: u64) -> (bool,bool) { unreachable!() }
    fn next(&self, r: &Region, entered: &mut bool, made: &[Made<'_,Test>], _: &dyn crate::seam::Standings) -> Ask<Test> {
        if !std::mem::replace(entered,true) {
            let mut layout = Layout::new(0,Node::root(b"count").id(),r.rows.clone());
            layout.slot(Work::Emit,r.rows.clone(),&[],&[]);
            Ask::Enter(layout.with(Box::new(Count(self.0))))
        } else if made.is_empty() {
            Ask::Slots(vec![(0,0,self.0)])
        } else { Ask::Close(self.0,Some((0,0))) }
    }
}

#[test]
fn explicit_emit_matches_serial_even_for_zero() {
    for rows in [Mask(0),Mask(0b1101)] {
        let serial = Serial { fetch: &mut |_,_| unreachable!(), pick: None, clock: &|| 0 };
        let mut reference = serial.run(&Count(rows)).unwrap().batches;
        let b = reference.pop().unwrap().unwrap();
        let (o,r) = open(0..4,true,None);
        r.unwrap().finish(Ok(Some(Batch { rows, value: Value::new(rows.count()) })),&mut o.packet());
        assert_eq!(take(&o),(*b.value.downcast_ref().unwrap(),b.rows.0));
        assert!(matches!(o.next(),Ready(None)) && reference.is_empty());
    }
}

#[test]
fn made_count() {
    let (o,[a,b,c]) = parts(true,None);
    b.finish(Ok(Some(Batch { rows: Mask(240), value: Value::new(4u64) })),&mut o.packet());
    o.tighten(Mask(0x10));
    assert_eq!(take(&o),(4,240));
    drop((a,c));
}

#[test]
fn limited_count() {
    let limit = Limit { rows: 1 };
    let (o,r) = Out::open(0..4,true,Some(limit),4,Arc::default());
    r.unwrap().finish(Ok(Some(Batch { rows: Mask(15), value: Value::new(4u64) })),&mut o.packet());
    assert_eq!(take(&o),(4,15));
}

#[test]
fn token_moves_intact() {
    let (o,r) = open(0..4,true,None);
    let row = r.unwrap();
    let owner = row.owner.clone();
    let mut p = o.packet();
    p.offer(Job(row,5));
    assert!(p.exchange(vec![],1));
    let Job(r,_) = p.pop().unwrap();
    assert!(owner.ptr_eq(&r.owner));
}

#[test]
fn drop_signals() {
    let events = Arc::new(EventCount::default());
    let (o,r) = Out::open(0..4,true,None,4,events.clone());
    let _w = events.register(3);
    let _host = events.register_host();
    drop(r);
    assert!(o.ended());
    assert_eq!(events.take_wakes(),8);
    assert!(!_host.waiting() && events.take_host_wake());
}

#[test]
fn head_before_next_recipe() {
    let (o,[a,b,c]) = parts(true,None);
    let mut p = o.packet();
    p.offer(Job(b,4));
    assert!(p.exchange(vec![],1));
    emit(a,&mut p);
    assert_eq!(o.ready(),1);
    p.exchange(vec![],1);
    let _next = p.pop().unwrap();
    assert_eq!(o.ready(),1);
    drop(c);
}

#[test]
fn window_at_admission() {
    let (o,r) = Out::open(0..12,true,None,2,Arc::default());
    let mut p = o.packet();
    p.offer(Job(r.unwrap(),0));
    p.exchange(vec![],12);
    let Job(mut r,_) = p.pop().unwrap();
    for i in 1..12 {
        match r.split(i,&mut p) {
            Ok((a,b)) => { p.offer(Job(a,i-1)); r=b; }
            Err(rest) => { r=rest; break; }
        }
    }
    p.offer(Job(r,11));
    p.flush();
    assert_eq!((o.open_regions(),o.waiting()),(2,2));
    for i in 0..3 {
        assert!(p.exchange(vec![],1));
        let Job(r,_) = p.pop().unwrap();
        assert_eq!(r.range().start,i);
        emit(r,&mut p);
    }
    assert!(o.ended());
}

#[test]
fn return_surplus() {
    let (o,[a,b,c]) = parts(true,None);
    let mut p = o.packet();
    for r in [a,b,c] { p.offer(Job(r,1)); }
    p.exchange(vec![],3);
    let _first = p.pop().unwrap();
    let mut q = o.packet();
    q.exchange(vec![],1);
    assert!(q.pop().is_some());
}

#[test]
fn host_one_section() {
    let (o,rs) = parts(true,None);
    for r in rs { emit(r,&mut o.packet()); }
    let before = lock_count();
    let Ready(run) = o.drain() else { panic!() };
    assert_eq!(run.count(),3);
    assert!(lock_count()-before <= 1);
}

#[test]
fn separate_ready() {
    let (o,_) = open(0..4,true,None);
    let view = &o.shared.view;
    assert_ne!(&view.head as *const _ as usize/64,&o.shared.ready.0 as *const _ as usize/64);
}

#[test]
fn shared_debt() {
    let (o,[a,b,c]) = parts(true,None);
    let first = c.range().start;
    let subscribers = [c,b];
    let events = &o.shared.events;
    let _debt = events.register(2);
    emit(a,&mut o.packet());
    let head = o.head().unwrap();
    assert_eq!(events.take_wakes(),4);
    assert_ne!(first,head);
    assert!(subscribers.iter().any(|r| r.range().contains(&head)));
}

#[test]
fn end_vs_next() {
    let (o,r) = open(0..4,true,None);
    let first = o.next();
    emit(r.unwrap(),&mut o.packet());
    assert!(matches!(first,Pending));
    assert_eq!(take(&o),(0,15));
    assert!(matches!(o.next(),Ready(None)));
}

#[test]
fn only_open_changed() {
    let (o,[_a,b,_c]) = parts(true,None);
    super::super::state::WRITES.set(0);
    emit(b,&mut o.packet());
    assert_eq!(super::super::state::WRITES.get(),1);
}

#[test]
fn release_excess_when_frontier_runs_dry() {
    let (o,r) = open(0..6,true,None);
    let mut p = o.packet();
    let mut r = r.unwrap();
    for i in 1..6 {
        let (a,b) = r.split(i,&mut p).unwrap();
        p.offer(Job(a,i));
        r=b;
    }
    p.offer(Job(r,6));
    p.exchange(vec![],6);
    let mut q = o.packet();
    let mut started = vec![];
    while o.waiting() > 0 {
        q.exchange(vec![],1);
        started.push(q.pop().unwrap());
    }
    started.push(p.pop().unwrap());
    assert_eq!(o.waiting(),2);
}

#[test]
fn prefix_skips_the_interiors() {
    let (o,[a,b,c]) = parts(true,None);
    o.packet().exchange(vec![made(b),made(c)],0);
    fn drops<P>(positions: &std::collections::VecDeque<P>) -> usize {
        usize::from(std::mem::needs_drop::<P>()) * positions.len()
    }
    assert_eq!(o.shared.inspect(|l| drops(l.positions())),0);
    emit(a,&mut o.packet());
    assert_eq!(o.ready(),3);
}

#[test]
fn only_the_interested_sleepers_are_selected() {
    let (o,[a,b,c]) = parts(false,None);
    let events = &o.shared.events;
    let mut p = o.packet();
    let _one = events.register(1);
    let _two = events.register(2);
    let host = events.register_host();
    emit(c,&mut p);
    assert!(events.take_host_wake() && !host.waiting());
    assert_eq!(events.take_wakes(),0);
    assert_eq!(take(&o),(8,0xf00));
    drop(host);
    let _again = events.register_host();
    p.offer(Job(b,4));
    p.flush();
    assert_eq!(events.take_wakes(),2);
    assert!(!events.take_host_wake());
    p.exchange(vec![],1);
    assert_eq!(events.take_wakes(),0);
    drop(a);
    assert!(events.take_host_wake());
    assert_eq!(events.take_wakes(),4);
}

#[test]
fn queued_owners_cannot_keep_a_scan_alive() {
    let (o,r) = open(0..4,true,None);
    let owner = Arc::downgrade(&o.shared);
    o.packet().offer(Job(r.unwrap(),3));
    drop(o);
    assert!(owner.upgrade().is_none());
}

#[test]
fn host_gets_whole_last_value() {
    let limit = Limit { rows: 3 };
    let (o,r) = Out::open(0..8,true,Some(limit),8,Arc::default());
    let mut p = o.packet();
    let (a,b) = r.unwrap().split(4,&mut p).unwrap();
    p.exchange(vec![
        (a,Ok(Some(Batch { rows: Mask(5), value: Value::new(vec![0u64,2]) }))),
        (b,Ok(Some(Batch { rows: Mask(0xa0), value: Value::new(vec![5u64,7]) }))),
    ],0);
    let Ready(items) = o.drain() else { panic!() };
    let got: Vec<_> = items.map(|i| {
        let b = i.unwrap();
        (b.rows.0,b.value.downcast_ref::<Vec<u64>>().unwrap().clone())
    }).collect();
    assert_eq!(got,[(5,vec![0,2]),(0xa0,vec![5,7])]);
    assert!(matches!(o.next(),Ready(None)));
}

#[test]
fn a_host_take_publishes_through_the_same_section() {
    let (o,[a,_b,_c]) = parts(true,None);
    emit(a,&mut o.packet());
    super::super::state::WRITES.set(0);
    assert_eq!(take(&o),(0,15));
    assert_eq!(super::super::state::WRITES.get(),1);
}

#[cfg(feature="counts")]
#[test]
fn advice_does_not_add_a_lock_per_claimed_token() {
    let (o,[a,b,c]) = parts(true,None);
    let mut p = o.packet();
    for r in [a,b,c] { p.offer(Job(r,1)); }
    p.flush();
    o.tighten(Mask(0x555));
    let before = lock_count();
    let mut jobs = std::collections::VecDeque::new();
    p.exchange(vec![],3);
    p.start(&mut jobs);
    assert_eq!(jobs.len(),2);
    assert_eq!(lock_count()-before,1);
}

#[test]
fn advice_between_claim_and_start_withdraws_local_jobs() {
    let (o,rs) = parts(true,None);
    let mut p = o.packet();
    for r in rs { p.offer(Job(r,0)); }
    p.exchange(vec![],3);
    o.tighten(Mask(0x1f0));
    let mut jobs = std::collections::VecDeque::new();
    p.start(&mut jobs);
    assert_eq!(jobs.len(),1);
    assert_eq!(jobs[0].0.range(),4..8);
    assert_eq!(o.head(),Some(4));
    assert_eq!(o.waiting(),1);
}

#[test]
fn claiming_one_of_two_regions_passes_a_wake_to_another_worker() {
    let (o,[a,b,_c]) = parts(true,None);
    let e = &o.shared.events;
    let (_x,_y) = (e.register(0),e.register(1));
    let mut p = o.packet();
    p.offer(Job(a,0));
    p.offer(Job(b,1));
    p.flush();
    assert_eq!(e.take_wakes().count_ones(),1);
    assert!(p.exchange(vec![],1));
    assert_eq!(o.waiting(),1);
    assert_eq!(e.take_wakes().count_ones(),1);
}
