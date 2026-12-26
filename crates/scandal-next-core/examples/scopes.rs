//! With --features counts, count only. Without it, run only under quiet.sh.
//! Default: prebuilt region arguments. `wide`: resident 318-slot regions.
//! `layout`: build from a common description. Output is summed thread CPU
//! in ns per region. No read, device or scheduler.
#[path = "scopes/layout.rs"]
mod layout;

use std::alloc::{GlobalAlloc, Layout as AllocLayout, System};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::ops::Range;
use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::thread;
use scandal_next_core::lock_count;
use scandal_next_core::scope::{Sink,Token,Waiter};
use scandal_next_core::seam::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct K;
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Rows(Range<u64>);

impl Selection for Rows {
    fn all(r: Range<u64>) -> Self { Self(r) }
    fn count(&self) -> u64 { self.0.end-self.0.start }
    fn first(&self,n: u64) -> Self { Self(self.0.start..self.0.end.min(self.0.start+n)) }
    fn clip(&self,r: &Range<u64>) -> Self {
        let start = self.0.start.max(r.start);
        Self(start..self.0.end.min(r.end).max(start))
    }
    fn meets(&self,r: &Range<u64>) -> bool { !self.clip(r).0.is_empty() }
    fn and(&self,other: &Self) -> Self { self.clip(&other.0) }
}

impl Kinds for K {
    type Selection = Rows;
    type Error = ();
    type Bytes = Arc<[u8]>;
}

struct Facts {
    dict: Option<Box<Ask<K>>>,
    pages: VecDeque<std::vec::IntoIter<Ask<K>>>,
}

thread_local! {
    static LOCAL: RefCell<VecDeque<std::vec::IntoIter<Ask<K>>>> = const { RefCell::new(VecDeque::new()) };
}

// Fixed dependent integer work. Time the same loop alone as a calibration.
fn work(row: u64, steps: usize) {
    let mut x = black_box(row + 1);
    for _ in 0..steps {
        x = (x ^ (x >> 31)).wrapping_mul(0x9e3779b97f4a7c15);
    }
    black_box(x);
}

struct Table;
type Task = Token<K,Facts,u64>;

impl Frontier<K> for Table {
    type Facts = Facts;
    fn open(&self) -> (Range<u64>,Facts) { unreachable!() }
    fn split(&self,_: &Region,mut f: Facts,_: u64) -> (Facts,Facts) {
        let mut pages = VecDeque::with_capacity(1);
        pages.extend(f.pages.pop_front());
        f.pages.reserve(1);
        (Facts { dict: None,pages },f)
    }
    fn next(&self,r: &Region,f: &mut Facts,m: &[Made<'_,K>],_: &dyn Standings) -> Ask<K> {
        if let Some(a) = f.dict.take() { return *a; }
        if r.rows.end-r.rows.start > 1 { return Ask::Cut(r.rows.start+1); }
        if f.pages.is_empty() {
            LOCAL.with_borrow_mut(|q| f.pages.push_back(q.pop_front().unwrap()));
        }
        if !m.is_empty() && m.iter().all(|x| x.scope == 0) { return Ask::Wait; }
        f.pages[0].next().unwrap()
    }
}

struct Page(Value);
impl Recipes<K> for Page {
    fn run(&self, _: u32, x: Inputs<'_,K>) -> Result<Step,()> {
        if cfg!(feature="counts") {
            RECIPES.set(RECIPES.get()+1);
            INPUTS.set(INPUTS.get()+u64::from(!x.values.is_empty()));
        }
        Ok(Step::Ready(x.values.first().map_or(&self.0,|v| v.unwrap()).clone(),0))
    }
}
struct Dict(Arc<AtomicUsize>);
impl Recipes<K> for Dict {
    fn run(&self, _: u32, _: Inputs<'_,K>) -> Result<Step,()> {
        self.0.fetch_add(1,Relaxed);
        Ok(Step::Ready(Value::new(1u64),0))
    }
}

fn page(row: u64,n: u32, dictionary: bool) -> std::vec::IntoIter<Ask<K>> {
    let rows = row..row+1;
    let node = Node::root(b"page").child(row as u32);
    let mut layout = Layout::new(1,node.id(),rows.clone());
    let edge = |slot| Input { scope: 1,slot,required: true };
    for i in 0..n {
        let inputs = if i == 0 && dictionary {
            vec![Input { scope: 0,slot: 0,required: true }]
        } else if i == n-1 {
            (2..n-1).step_by(3).map(edge).chain([edge(n-2)]).collect()
        } else if i%3 == 0 { vec![] } else { vec![edge(i-1)] };
        let work = if i == n-1 { Work::Emit } else { Work::Cell(node.declare()) };
        layout.slot(work,rows.clone(),&inputs,&[]);
    }
    let mut asks = vec![Ask::Enter(layout.with(Box::new(Page(Value::new(1u64)))))];
    let mut first = 0;
    for end in [3,n-3,n] {
        let mut list = vec![];
        if dictionary && first == 0 { list.push((0,0,Rows(0..40))); }
        list.extend((first..end).map(|i| (1,i,Rows(rows.clone()))));
        asks.push(Ask::Slots(list));
        first = end;
    }
    asks.push(Ask::Close(Rows(rows),Some((1,n-1))));
    asks.into_iter()
}

fn group(local: bool,calls: &Arc<AtomicUsize>) -> Task {
    let node = Node::root(b"dict");
    let mut layout = Layout::new(0,node.id(),0..40);
    layout.slot(Work::Cell(node.declare()),0..40,&[],&[]);
    let dict = Ask::Enter(layout.with(Box::new(Dict(calls.clone()))));
    let pages = if local { VecDeque::new() } else { (0..40).map(|i| page(i,9,true)).collect() };
    Token::new(Region { rows: 0..40 },Facts { dict: Some(Box::new(dict)),pages },0)
}

#[derive(Default)]
struct Host {
    next: VecDeque<Task>,
    out: usize,
    wakes: usize,
    steps: usize,
}

impl Host {
    fn run(&mut self) {
        while let Some(t) = self.next.pop_front() { t.drive(&Table,self); }
    }
}

impl Standings for Host {
    fn cost(&self, spans: &[Span]) -> i128 { spans.iter().map(|s| i128::from(s.len())).sum() }
    fn standing(&self, _: u16, _: u32) -> Option<Standing> { None }
    fn link(&self) -> scandal_next_core::Estimate { scandal_next_core::Estimate { latency_ns: 0, bytes_per_s: 1_000_000_000 } }
}

impl Sink<K,Facts,u64> for Host {
    fn request(&mut self,_: Span,_: u64,_: Waiter<K,Facts,u64>) { unreachable!() }
    fn cut(&mut self,x: u64,y: u64) -> (u64,u64) { (x,y) }
    fn explore(&mut self,t: Task) { self.next.push_back(t); }
    fn wake(&mut self,t: Task) { self.wakes += 1; self.next.push_front(t); }
    fn finish(&mut self,row: u64,b: Result<Option<Batch<K>>,Failure<K>>) {
        let b = b.unwrap().unwrap();
        assert_eq!(b.rows,Rows(row..row+1));
        assert_eq!(b.value.downcast_ref::<u64>(),Some(&1));
        work(row,self.steps);
        self.out += 1;
    }
    fn now(&self) -> u64 { 0 }
}

thread_local! {
    static RECIPES: Cell<u64> = const { Cell::new(0) };
    static INPUTS: Cell<u64> = const { Cell::new(0) };
}

// A lower bound for this fixture. Invoke the same recipes and dispose of
// the same owned arguments in declaration order. No validation or tokens.
fn direct(mut facts: Facts, dictionary: Option<&Value>) {
    let mut asks = facts.pages.pop_front().unwrap();
    let Some(Ask::Enter(scope)) = asks.next() else { unreachable!() };
    let mut results = Vec::<Value>::with_capacity(scope.layout().len());
    for a in asks {
        match a {
            Ask::Slots(slots) => {
                for (at,i,under) in slots {
                    if at == 0 { continue; }
                    let s = scope.layout().get(i).unwrap();
                    let values: Vec<_> = s.inputs.iter().map(|e| match e.scope {
                        0 => dictionary,
                        _ => Some(&results[e.slot as usize]),
                    }).collect();
                    let args = Inputs { rows: s.rows.clone(),under: &under,values: &values,bytes: &[] };
                    let Step::Ready(value,_) = scope.run(i,args).unwrap() else { unreachable!() };
                    results.push(value);
                }
            }
            Ask::Close(_,Some((_,i))) => assert_eq!(results[i as usize].downcast_ref::<u64>(),Some(&1)),
            _ => unreachable!(),
        }
    }
}

fn resident(n: u32, repeats: usize, control: bool) -> u64 {
    let mut h = Host::default();
    h.next.reserve(2);
    let mut cpu = 0;
    for _ in 0..repeats {
        let facts = (0..64).map(|row| Facts {
            dict: None,pages: VecDeque::from([page(row,n,false)])
        }).collect::<Vec<_>>();
        let (a,l,now) = (allocations(),lock_count(),clock());
        for (row,f) in (0..).zip(facts) {
            if control {
                direct(f,None);
                continue;
            }
            let t = Task::new(Region { rows: row..row+1 },f,row);
            t.drive(&Table,&mut h);
            h.run();
        }
        cpu += clock()-now;
        if cfg!(feature="counts") {
            assert_eq!((allocations()-a)%64,0);
            let total = (allocations()-a)/64;
            let inputs = INPUTS.replace(0)/64;
            let recipes = RECIPES.replace(0)/64;
            let locks = (lock_count()-l)/64;
            println!("control {control} slots {n} recipes {recipes} wakes {} locks {locks} allocs {total} inputs {inputs} rest {}",h.wakes/64,total-inputs);
            assert_eq!(recipes,u64::from(n));
            if control { continue; }
            assert_eq!(h.wakes,3*64);
            assert!(locks <= 21 || n > 9);
            assert!(total-inputs <= if n == 9 { 2 } else { 4 });
        }
    }
    if !control { assert_eq!(h.out,repeats*64); }
    cpu/(repeats as u64*64)
}

// Distribute siblings of every dictionary across workers. Each worker
// drains the tokens it wakes, including those of other workers.
fn parallel(workers: usize, groups: usize, local: bool, steps: usize) -> u64 {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut hosts: Vec<_> = (0..workers).map(|_| Host::default()).collect();
    for g in 0..groups {
        let mut h = Host::default();
        h.next.push_back(group(local,&calls));
        for _ in 1..40 { h.next.pop_back().unwrap().drive(&Table,&mut h); }
        assert_eq!(h.next.len(),40);
        for (i,t) in h.next.into_iter().enumerate() { hosts[(g+i)%workers].explore(t); }
    }
    let barrier = &Barrier::new(workers);
    let (cpu,rows,allocated,locks,wakes) = thread::scope(|s| {
        let threads = hosts.into_iter().enumerate().map(|(id,mut h)| s.spawn(move || {
            h.steps = steps;
            if local {
                LOCAL.with_borrow_mut(|q| {
                    for g in 0..groups {
                        for i in 0..40 {
                            if (g+i)%workers == id { q.push_back(page(i as u64,9,true)); }
                        }
                    }
                    assert_eq!(q.len(),h.next.len());
                });
            }
            barrier.wait();
            let (a,l,start) = (allocations(),lock_count(),clock());
            h.run();
            (clock()-start,h.out,allocations()-a,lock_count()-l,h.wakes)
        })).collect::<Vec<_>>();
        threads.into_iter().map(|t| t.join().unwrap()).fold((0,0,0,0,0),
            |(c,n,a,l,w),(d,m,b,k,v)| (c+d,n+m,a+b,l+k,w+v))
    });
    assert_eq!(rows,groups*40);
    assert_eq!(calls.load(Relaxed),groups);
    if cfg!(feature="counts") {
        println!("workers {workers} local {local} steps {steps} rows {rows} calls {groups} locks {locks} allocs {allocated} wakes {wakes}");
    }
    cpu/rows as u64
}

// Two declarations in different scopes force partitioning at the cut.
// Adding fields must not allocate scratch vectors for individual slots.
fn cut_allocations(n: u32) -> u64 {
    struct Split;
    impl Frontier<K> for Split {
        type Facts = Facts;
        fn open(&self) -> (Range<u64>,Facts) { unreachable!() }
        fn split(&self,_: &Region,f: Facts,_: u64) -> (Facts,Facts) {
            (f,Facts { dict: None,pages: VecDeque::new() })
        }
        fn next(&self,_: &Region,f: &mut Facts,_: &[Made<'_,K>],_: &dyn Standings) -> Ask<K> {
            f.pages[0].next().unwrap()
        }
    }
    let node = Node::root(b"extra");
    let mut first = Layout::new(7,node.id(),0..2);
    first.slot(Work::Cell(node.declare()),0..2,&[],&[]);
    let first = first.with(Box::new(Page(Value::new(0))));
    let second = page(0,n,false).next().unwrap();
    let steps = vec![Ask::Enter(first),second,Ask::Cut(1)].into_iter();
    let f = Facts { dict: None,pages: VecDeque::from([steps]) };
    let mut h = Host::default();
    h.next.reserve(2);
    let start = allocations();
    Task::new(Region { rows: 0..2 },f,0).drive(&Split,&mut h);
    assert_eq!(h.next.len(),2);
    allocations()-start
}

// Same dictionary value and recipe arguments on the same worker assignment.
// Bypass the core and dispatch the declarations directly in topological order.
fn private(workers: usize, groups: usize, steps: usize) -> u64 {
    let dictionaries = &(0..groups).map(|_| Value::new(1u64)).collect::<Vec<_>>();
    let barrier = &Barrier::new(workers);
    let cpu = thread::scope(|s| {
        let joins = (0..workers).map(|id| s.spawn(move || {
            let mut pages = vec![];
            for (g,dict) in dictionaries.iter().enumerate() {
                for i in 0..40 {
                    if (g+i)%workers == id {
                        pages.push((Facts { dict: None,pages: VecDeque::from([page(i as u64,9,true)]) },dict));
                    }
                }
            }
            barrier.wait();
            let start = clock();
            for (i,(facts,dict)) in pages.into_iter().enumerate() { direct(facts,Some(dict)); work(i as u64,steps); }
            clock()-start
        })).collect::<Vec<_>>();
        joins.into_iter().map(|j| j.join().unwrap()).sum::<u64>()
    });
    cpu/(groups*40) as u64
}

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("layout") => return layout::compare(),
        Some("wide") if !cfg!(feature="counts") => {
            for round in 0..3 {
                for control in [round%2 == 0, round%2 != 0] {
                    let ns = resident(318,32,control);
                    println!("control {control} wide {ns} ns/region {:.1} ns/slot",ns as f64/318.);
                }
            }
            return;
        }
        Some("wide") | None => {}
        _ => panic!("expected layout, wide or no argument"),
    }
    let count = cfg!(feature="counts");
    if count {
        let (a,b) = (cut_allocations(159),cut_allocations(318));
        println!("two scopes including cut, 159/318 slots {a}/{b} allocations, token {} bytes",size_of::<Task>());
        assert_eq!(a,b);
        for n in [9,318] { resident(n,1,false); resident(n,1,true); }
    }
    // 4,000 and 94,000 iterations approximate 6 and 140 µs on node 1.
    // Keep the work fixed across workers, and report its standalone cost.
    let cases = [("local",0),("direct",0),("central",0),("local",4000),("direct",4000),("work",4000),
                 ("local",94000),("work",94000)];
    for r in 0..if count { 1 } else { 3 } {
        for i in 0..3 {
            let w = [1,16,32][(i+r)%3];
            for j in 0..cases.len() {
                let (v,steps) = cases[(j+3*r)%cases.len()];
                let g = if count { 40 } else if steps>10000 { 64 } else { 320 };
                let cpu = match v {
                    "direct" => private(w,g,steps),
                    "work" => calibration(w,g*40,steps),
                    _ => parallel(w,g,v=="local",steps),
                };
                if !count { println!("{v}-{steps} {w} {cpu}"); }
            }
        }
    }
}

fn calibration(workers: usize, n: usize, steps: usize) -> u64 {
    let barrier = &Barrier::new(workers);
    thread::scope(|scope| {
        let threads = (0..workers).map(|id| scope.spawn(move || {
            barrier.wait();
            let start = clock();
            for i in (id..n).step_by(workers) { work(i as u64,steps); }
            clock()-start
        })).collect::<Vec<_>>();
        threads.into_iter().map(|t| t.join().unwrap()).sum::<u64>() / n as u64
    })
}

fn clock() -> u64 {
    if cfg!(feature="counts") { 0 } else { on_core() }
}
thread_local! {
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

/// Counts the allocations of each thread.
struct Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: AllocLayout) -> *mut u8 {
        #[cfg(feature="counts")]
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: AllocLayout) {
        unsafe { System.dealloc(at, layout) }
    }

    unsafe fn realloc(&self, at: *mut u8, layout: AllocLayout, size: usize) -> *mut u8 {
        #[cfg(feature="counts")]
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        unsafe { System.realloc(at, layout, size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn allocations() -> u64 {
    ALLOCATIONS.with(Cell::get)
}

// Linux CLOCK_THREAD_CPUTIME_ID includes the last partial scheduler tick.
fn on_core() -> u64 {
    unsafe extern "C" { fn clock_gettime(clock: i32, time: *mut [i64;2]) -> i32; }
    let mut t = [0;2];
    // SAFETY: on Linux x86_64 timespec is two consecutive i64 fields.
    assert_eq!(unsafe { clock_gettime(3, &mut t) }, 0);
    (t[0]*1_000_000_000+t[1]) as u64
}
