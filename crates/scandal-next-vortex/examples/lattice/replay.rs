//! Record once outside the timed interval. Replay the same calls, including
//! More, with no frontier decisions or payload work. Check all counters.
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use scandal_next::lattice::Facts;
use scandal_next::seam::core::{Ask, Inputs, Layout, Made, Recipes, Region, Scope, Standings, Step, Value};

use super::{Engine, File, Frontier, Lattice, Name, Serial, Span, Bytes, VortexResult, cpu};

#[derive(Default,Clone)]
struct Empty(Arc<Mutex<VecDeque<(u32,usize,Vec<Span>)>>>);

impl Recipes<Engine> for Empty {
    fn run(&self, slot: u32, input: Inputs<'_,Engine>) -> VortexResult<Step> {
        let mut more = self.0.lock().unwrap();
        if let Some(i) = more.iter().position(|(s,n,_)| *s == slot && *n == input.bytes.len()) {
            return Ok(Step::More(more.remove(i).unwrap().2))
        }
        Ok(Step::Ready(Value::new(()),0))
    }
}

struct Record(Scope<Engine>, Empty);

impl Recipes<Engine> for Record {
    fn run(&self, slot: u32, input: Inputs<'_,Engine>) -> VortexResult<Step> {
        let n = input.bytes.len();
        let result = self.0.run(slot,input)?;
        if let Step::More(spans) = &result {
            self.1.0.lock().unwrap().push_back((slot,n,spans.clone()));
        }
        Ok(result)
    }
}

fn copy(layout: &Layout) -> Layout {
    let mut out = Layout::new(layout.at(),layout.node(),layout.rows().clone());
    for (_,name) in layout.sources() { out.source(name); }
    for i in 0..layout.len() {
        let s = layout.get(i as u32).unwrap();
        out.slot(s.work,s.rows.clone(),s.inputs,s.spans);
    }
    out
}

struct Script {
    rows: Range<u64>,
    asks: Mutex<VecDeque<Ask<Engine>>>,
}

impl Frontier<Engine> for Script {
    type Facts = ();
    fn open(&self) -> (Range<u64>,()) { (self.rows.clone(),()) }
    fn split(&self, _: &Region, _: (), _:u64) -> ((),()) { ((),()) }
    fn next(&self, _: &Region, _: &mut (), _: &[Made<'_,Engine>], _: &dyn Standings) -> Ask<Engine> {
        self.asks.lock().unwrap().pop_front().unwrap()
    }
}

struct Capture(Lattice, Script, AtomicU64);

impl Capture {
    fn timed<T>(&self, run: impl FnOnce() -> T) -> T {
        let start = cpu();
        let ret = run();
        self.2.fetch_add(cpu()-start,Relaxed);
        ret
    }
}

impl Frontier<Engine> for Capture {
    type Facts = Facts;
    fn open(&self) -> (Range<u64>,Facts) { self.timed(|| self.0.open()) }
    fn split(&self,r:&Region,f:Facts,at:u64) -> (Facts,Facts) { self.timed(|| self.0.split(r,f,at)) }
    fn closed(&self,f:&mut Facts) { self.0.closed(f) }
    fn next(&self,r:&Region,f:&mut Facts,m:&[Made<'_,Engine>],v:&dyn Standings) -> Ask<Engine> {
        let ask = self.timed(|| self.0.next(r,f,m,v));
        let mut log = self.1.asks.lock().unwrap();
        let saved = match &ask {
            Ask::Enter(s) => {
                let empty = Empty::default();
                let layout = copy(s.layout());
                log.push_back(Ask::Enter(copy(&layout).with(Box::new(empty.clone()))));
                let Ask::Enter(scope) = ask else { unreachable!() };
                return Ask::Enter(layout.with(Box::new(Record(scope,empty))))
            }
            Ask::Slots(a) => Ask::Slots(a.clone()),
            Ask::Cut(at) => Ask::Cut(*at),
            Ask::Divide(at) => Ask::Divide(*at),
            Ask::Close(rows,id) => Ask::Close(rows.clone(),*id),
            Ask::Wait => Ask::Wait,
            Ask::Fail(e) => panic!("{e}"),
        };
        log.push_back(saved);
        ask
    }
}

pub(super) fn profile(file: &File,case: &str) -> VortexResult<()> {
    let script = Script { rows: 0..file.plan.rows(), asks: Mutex::default() };
    let start = cpu();
    let frontier = file.frontier(case)?;
    let capture = Capture(frontier,script,AtomicU64::new(cpu()-start));
    let (_,counts) = file.run(&capture)?;
    let mut fetch = |_: Name<'_>, s: &Span| Ok(Bytes(file.bytes.slice_unaligned(s.bytes.start as usize..s.bytes.end as usize)));
    let start = cpu();
    let result = Serial { fetch: &mut fetch, pick: None, clock: &|| 0 }.run(&capture.1).unwrap();
    let elapsed = cpu()-start;
    assert_eq!(counts,result.counts);
    assert!(capture.1.asks.lock().unwrap().is_empty());
    println!("{case} frontier {} empty {elapsed}",capture.2.load(Relaxed));
    Ok(())
}
