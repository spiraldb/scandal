use std::cell::Cell;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use super::*;
use crate::seam::{Ask, Input, Made, Node, Layout, Name, Recipes, Selection, Source, Step, Value, Work};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct K;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Rows(Range<u64>);

impl Selection for Rows {
    fn all(r: Range<u64>) -> Self { Self(r) }
    fn count(&self) -> u64 { self.0.end - self.0.start }
    fn first(&self, n: u64) -> Self { Self(self.0.start..self.0.end.min(self.0.start+n)) }
    fn clip(&self, r: &Range<u64>) -> Self {
        let a = self.0.start.max(r.start);
        Self(a..self.0.end.min(r.end).max(a))
    }
    fn meets(&self, r: &Range<u64>) -> bool { !self.clip(r).0.is_empty() }
    fn and(&self, other: &Self) -> Self { self.clip(&other.0) }
}

impl Kinds for K {
    type Bytes = Arc<[u8]>;
    type Error = u8;
    type Selection = Rows;
}

type Ticket = Token<K,usize,Range<u64>>;
type Reply = Result<Option<Batch<K>>, Failure<K>>;

#[derive(Default)]
struct Host {
    reads: Vec<(Span,u64,Waiter<K,usize,Range<u64>>)>,
    work: VecDeque<Ticket>,
    out: Vec<(Range<u64>,Reply)>,
    wakes: usize,
    clock: Cell<u64>,
}

impl Sink<K,usize,Range<u64>> for Host {
    fn request(&mut self, span: Span, first: u64, waiter: Waiter<K,usize,Range<u64>>) {
        self.reads.push((span, first, waiter));
    }
    fn wake(&mut self, token: Ticket) { self.wakes += 1; self.work.push_back(token); }
    fn cut(&mut self, r: Range<u64>, at: u64) -> (Range<u64>,Range<u64>) {
        (r.start..at,at..r.end)
    }
    fn explore(&mut self, token: Ticket) { self.work.push_back(token); }
    fn finish(&mut self, rows: Range<u64>, batch: Reply) { self.out.push((rows,batch)); }
    fn now(&self) -> u64 { self.clock.set(self.clock.get()+1); self.clock.get() }
}

struct Script<T>(T);
impl<T: Fn(&Region,usize,&[Made<'_,K>]) -> Ask<K> + Send + Sync> Frontier<K> for Script<T> {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (10..50,0) }
    fn split(&self, _: &Region, n: usize, _: u64) -> (usize,usize) { (n,n) }
    fn next(&self, r: &Region, n: &mut usize, made: &[Made<'_,K>], _: &dyn Standings) -> Ask<K> {
        *n += 1;
        (self.0)(r,*n-1,made)
    }
}

impl Host {
    fn start(f: &impl Frontier<K,Facts=usize>) -> Self {
        let (rows,facts) = f.open();
        let mut h = Self::default();
        h.explore(Token::new(Region { rows: rows.clone() },facts,rows));
        h.run(f);
        h
    }

    fn run(&mut self, f: &impl Frontier<K,Facts=usize>) {
        while let Some(t) = self.work.pop_front() { t.drive(f,self); }
    }

    fn land(&mut self, i: usize, b: u8) {
        let (span,first,w) = self.reads.remove(i);
        assert_eq!((span.bytes.start,first),(u64::from(b),10));
        w.land(Ok(Arc::from([b])),self);
    }
}

type Recipe = Arc<dyn Fn(Inputs<'_,K>) -> Result<Step,u8> + Send + Sync>;
struct Spec {
    work: Work, rows: Range<u64>, inputs: Vec<Input>, spans: Vec<Span>, recipe: Recipe,
}
struct Runs(Vec<Recipe>);
impl Recipes<K> for Runs {
    fn run(&self, slot: u32, inputs: Inputs<'_,K>) -> Result<Step,u8> {
        self.0[slot as usize](inputs)
    }
}

#[test]
fn unnamed_source_even_when_unused() {
    let mut l = Layout::new(1,Node::root(b"test").id(),10..50);
    l.slot(Work::Emit,10..50,&[],&[span(1)]);
    stuck(vec![Ask::Enter(l.with(Box::new(Runs(vec![]))))]);
}

fn spec(i: u32) -> Spec {
    let node = Node::root(b"test").child(i);
    Spec { work: Work::Cell(node.declare()), rows: 1..3, inputs: vec![], spans: vec![],
        recipe: Arc::new(move |_| Ok(Step::Ready(Value::new(i),0))) }
}

fn layout(at: u16, rows: Range<u64>, slots: Vec<Spec>) -> Ask<K> {
    let mut layout = Layout::new(at,Node::root(b"test").child(at.into()).id(),rows);
    layout.source(Name { object: b"x", revision: b"v" });
    let mut runs = vec![];
    for s in slots {
        layout.slot(s.work,s.rows,&s.inputs,&s.spans);
        runs.push(s.recipe);
    }
    Ask::Enter(layout.with(Box::new(Runs(runs))))
}

fn edge(scope: u16, slot: u32, required: bool) -> Input { Input { scope,slot,required } }
fn span(n: u64) -> Span { Span::new(Source::new(b"x",b"v"),n..n+1) }
fn slots(ids: &[u32]) -> Ask<K> { Ask::Slots(ids.iter().map(|&i| (0,i,Rows(1..3))).collect()) }
fn close(i: u32) -> Ask<K> { Ask::Close(Rows(10..50),Some((0,i))) }

fn stuck(steps: Vec<Ask<K>>) {
    let steps = std::sync::Mutex::new(VecDeque::from(steps));
    let h = Host::start(&Script(|_: &Region,_,_: &[Made<'_,K>]| steps.lock().unwrap().pop_front().unwrap()));
    assert!(matches!(&h.out[..], [(r, Err(Failure::Stuck(s,_)))] if *r == (10..50) && s == r));
}

macro_rules! broken {
    ($($name:ident => [$($step:expr),*]),* $(,)?) => {$(
        #[test]
        fn $name() { stuck(vec![$($step),*]); }
    )*};
}

fn base() -> Ask<K> {
    let mut b = spec(1);
    b.inputs.push(edge(0,0,true));
    layout(0,10..50,vec![spec(0),b])
}

fn bad_edge(s: u16,i: u32) -> Ask<K> {
    let mut a = spec(2);
    a.inputs.push(edge(s,i,false));
    layout(1,10..50,vec![a,spec(3)])
}

broken! {
    outside_left => [layout(0,9..20,vec![])],
    outside_right => [layout(0,10..51,vec![])],
    live_number => [base(),layout(0,10..12,vec![])],
    own_input => [bad_edge(1,0)],
    forward => [bad_edge(1,1)],
    missing_scope_input => [bad_edge(2,0)],
    missing_slot_input => [base(),bad_edge(0,2)],
    missing_scope => [slots(&[0])],
    missing_slot => [base(),slots(&[2])],
    implicit_input => [base(),slots(&[1])],
    reversed => [base(),slots(&[1,0])],
    unequal => [base(),slots(&[0]),Ask::Slots(vec![(0,0,Rows(1..2))])],
    left_cut => [Ask::Cut(10)],
    right_cut => [Ask::Cut(50)],
    outside_close => [Ask::Close(Rows(9..11),None)],
    unmade_close => [base(),close(0)],
    unknown_close => [close(0)],
    idle => [Ask::Wait],
    idle_after_made => [base(),slots(&[0]),Ask::Wait],
    empty => [Ask::Slots(vec![])],
    wait_after_repeat => [base(),slots(&[0]),slots(&[0]),Ask::Wait],
    duplicate_key => [layout(0,10..50,vec![spec(0),spec(0)]),slots(&[0,1])],
}

#[test]
fn rounds_count_inputs_once_and_keep_made_order() {
    let h = Host::start(&Script(|_: &Region,n,m: &[Made<'_,K>]| match n {
        0 => {
            let mut b = spec(1);
            b.inputs = vec![edge(0,0,true),edge(0,2,true),edge(0,0,true)];
            b.recipe = Arc::new(|x| {
                assert_eq!(x.rows,1..3);
                assert_eq!(x.under,&Rows(1..3));
                assert_eq!(x.values.iter().map(|v| *v.unwrap().downcast_ref::<u32>().unwrap()).collect::<Vec<_>>(),[0,2,0]);
                Ok(Step::Ready(Value::new(7u32),0))
            });
            let mut unused = spec(9);
            unused.spans.push(span(9));
            unused.recipe = Arc::new(|_| panic!());
            layout(0,10..50,vec![spec(0),unused,spec(2),b,spec(4)])
        }
        1 => slots(&[2,0,0,3]),
        2 => {
            assert_eq!(m.iter().map(|v| (v.slot,v.ns)).collect::<Vec<_>>(),[(2,1),(0,1),(3,1)]);
            slots(&[3,4])
        }
        3 => { assert_eq!(m.iter().map(|x| x.slot).collect::<Vec<_>>(),[3,4]); close(3) }
        _ => panic!()
    }));
    assert!(h.reads.is_empty());
    assert_eq!(h.wakes,2);
    assert_eq!(h.out[0].1.as_ref().unwrap().as_ref().unwrap().value.downcast_ref::<u32>(),Some(&7));
}

#[test]
fn reverse_arrivals_more_and_wait() {
    let f = Script(|_: &Region,n,m: &[Made<'_,K>]| match n {
        0 => {
            let mut a = spec(0);
            a.spans = vec![span(1),span(2)];
            a.recipe = Arc::new(|x| {
                let seen: Vec<_> = x.bytes.iter().map(|b| b[0]).collect();
                match seen.as_slice() {
                    [1,2] => Ok(Step::More(vec![span(3)])),
                    [1,2,3] => Ok(Step::More(vec![span(4),span(5)])),
                    [1,2,3,4,5] => Ok(Step::Ready(Value::new(()),0)),
                    _ => panic!("{seen:?}")
                }
            });
            layout(0,10..50,vec![a,spec(1)])
        }
        1 => slots(&[0,1]),
        2 => { assert_eq!(m[0].slot,1); Ask::Wait }
        3 => { assert_eq!((m[0].slot,m[0].ns),(0,3)); close(0) }
        _ => panic!()
    });
    let mut h = Host::start(&f);
    for (i,b) in [(1,2),(0,1),(0,3),(1,5),(0,4)] {
        h.land(i,b);
        h.run(&f);
    }
    assert!(matches!(h.out[0].1,Ok(Some(_))));
}

#[test]
fn required_fails_without_last_read_optional_absorbs_failure() {
    let f = Script(|_: &Region,n,m: &[Made<'_,K>]| match n {
        0 => {
            let mut a = spec(0);
            a.spans.push(span(1));
            let mut b = spec(1);
            b.inputs.push(edge(0,0,true));
            b.spans.push(span(2));
            b.recipe = Arc::new(|_| panic!());
            let mut c = spec(2);
            c.inputs.push(edge(0,1,false));
            c.recipe = Arc::new(|x| { assert!(x.values[0].is_none()); Ok(Step::Ready(Value::new(()),0)) });
            layout(0,10..50,vec![a,b,c])
        }
        1 => slots(&[0,1,2]),
        2 => { assert_eq!(m.len(),3); assert!(m[2].value.is_ok()); close(1) }
        _ => panic!()
    });
    let mut h = Host::start(&f);
    h.reads.remove(0).2.land(Err(Failure::Format(42)),&mut h);
    h.run(&f);
    assert!(matches!(h.out[0].1,Err(Failure::Format(42))));
    h.land(0,2);
    assert!(h.work.is_empty());
}

#[test]
fn recipe_failures() {
    for empty in [true,false] {
        let h = Host::start(&Script(|_: &Region,n,_: &[Made<'_,K>]| match n {
            0 => {
                let mut a = spec(0);
                a.recipe = Arc::new(move |_| if empty { Ok(Step::More(vec![])) } else { Err(7) });
                layout(0,10..50,vec![a])
            }
            1 => slots(&[0]),
            _ => close(0),
        }));
        assert!(matches!((&h.out[0].1,empty),(Err(Failure::Format(7)),false)|(Err(Failure::EmptyMore(_)),true)));
    }
}

mod sharing;

#[cfg(all(loom, feature = "loom"))]
#[path = "models.rs"]
mod models;

#[test]
fn release_landed_bytes_when_recipe_finishes() {
    let data: Arc<[u8]> = Arc::from([1]);
    let f = Script(|_: &Region,n,_: &[Made<'_,K>]| match n {
        0 => {
            let mut a = spec(0);
            a.spans.push(span(1));
            layout(0,10..50,vec![a])
        }
        1 => slots(&[0]),
        _ => {
            assert_eq!(Arc::strong_count(&data),1);
            close(0)
        }
    });
    let mut h = Host::start(&f);
    h.reads.remove(0).2.land(Ok(data.clone()),&mut h);
    h.run(&f);
    assert_eq!(h.out.len(),1);
}

#[test]
fn close_does_not_retain_late_bytes_until_other_landings() {
    let f = Script(|_: &Region,n,_: &[Made<'_,K>]| match n {
        0 => {
            let mut a = spec(0);
            a.spans = vec![span(1),span(2)];
            layout(0,10..50,vec![a,spec(1)])
        }
        1 => slots(&[0,1]),
        _ => close(1),
    });
    let mut h = Host::start(&f);
    let data: Arc<[u8]> = Arc::from([1]);
    h.reads.remove(0).2.land(Ok(data.clone()),&mut h);
    assert_eq!(Arc::strong_count(&data),1);
    assert!(h.work.is_empty());
}

mod differential;

#[test]
fn asking_a_made_slot_again_replays_one_result_without_rerunning_it() {
    let h = Host::start(&Script(|_: &Region,n,m: &[Made<'_,K>]| match n {
        0 => {
            let mut once = spec(0);
            let ran = std::sync::OnceLock::new();
            once.recipe = Arc::new(move |_| {
                ran.set(()).unwrap();
                Ok(Step::Ready(Value::new(0),0))
            });
            layout(0,10..50,vec![once])
        }
        1 => slots(&[0]),
        2 => { assert_eq!(m[0].ns,1); slots(&[0,0]) }
        3 => { assert_eq!(m.len(),1); assert_eq!((m[0].slot,m[0].ns),(0,1)); close(0) }
        _ => panic!()
    }));
    assert!(matches!(&h.out[..],[(_,Ok(Some(_)))]));
}
