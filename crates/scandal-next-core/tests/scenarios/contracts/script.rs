//! A script is a sequence of frontier answers, with a continuation for each half of a cut.
use super::*;

use scandal_next_core::seam::{Standings, Input, Inputs, Layout, Name, Node, Recipes, Span, Step, Value, Work};
use std::collections::VecDeque;

pub(super) type Id = (u16, u32);
type Recipe = Box<dyn Fn(Inputs<'_, Test>) -> Result<Step, u32> + Send + Sync>;
pub(super) struct Slot {
    work: Work, rows: Range<u64>, inputs: Vec<Input>, pub(super) spans: Vec<Extent>, recipe: Recipe,
}
struct Book(Vec<Recipe>);
impl Recipes<Test> for Book {
    fn run(&self, i: u32, args: Inputs<'_, Test>) -> Result<Step, u32> { self.0[i as usize](args) }
}
#[derive(Default)]
pub(super) struct Facts(VecDeque<Action>);
enum Action { Say(Ask<Test>), Await(Id), Fork(u64, Facts, Facts) }

pub(super) struct Script { pub trial: Trial, pub seed: u64, pub trace: Trace }

impl Frontier<Test> for Script {
    type Facts = Facts;

    fn open(&self) -> (Range<u64>, Facts) {
        let mut facts = Facts::new();
        let n = self.plan(&mut facts);
        (0..n, facts)
    }

    fn split(&self, _: &Region, mut facts: Facts, _: u64) -> (Facts, Facts) {
        let Some(Action::Fork(_, left, right)) = facts.0.pop_front() else { unreachable!() };
        (left, right)
    }

    fn next(&self, _: &Region, facts: &mut Facts, made: &[Made<'_, Test>], _: &dyn Standings) -> Ask<Test> {
        facts.0.retain(|a| !matches!(a, Action::Await(id) if made.iter().any(|m| *id == (m.scope, m.slot))));
        match facts.0.front().unwrap() {
            Action::Await(_) => Ask::Wait,
            Action::Fork(at, ..) => Ask::Cut(*at),
            Action::Say(_) => {
                let Some(Action::Say(ask)) = facts.0.pop_front() else { unreachable!() };
                ask
            }
        }
    }
}

pub(super) fn root() -> Node { Node::root(b"table/1") }
pub(super) type Extent = (u32, Range<u64>);
pub(super) fn ready(n: u64) -> Result<Step, u32> { Ok(Step::Ready(Value::new(n), 0)) }

pub(super) fn slot(work: Work, rows: Range<u64>, inputs: &[Id], spans: Vec<Extent>,
    recipe: impl Fn(Inputs<'_, Test>) -> Result<Step, u32> + Send + Sync + 'static) -> Slot {
    Slot { work, rows, inputs: inputs.iter().map(|&(scope, slot)| Input { scope, slot, required: true }).collect(),
        spans, recipe: Box::new(recipe) }
}

impl Facts {
    pub fn new() -> Self { Self::default() }
    pub fn append(&mut self, mut other: Self) { self.0.append(&mut other.0); }
    pub fn say(&mut self, ask: Ask<Test>) {
        if let Ask::Slots(mut slots) = ask {
            if let Some(Action::Say(Ask::Slots(last))) = self.0.back_mut() { last.append(&mut slots); }
            else { self.0.push_back(Action::Say(Ask::Slots(slots))); }
        } else { self.0.push_back(Action::Say(ask)); }
    }
    pub fn enter(&mut self, at: u16, node: &Node, rows: Range<u64>, slots: Vec<Slot>) {
        let mut layout = Layout::new(at, node.id(), rows);
        let mut book = Book(vec![]);
        for s in slots {
            let spans: Vec<_> = s.spans.into_iter().map(|(v, bytes)| {
                let source = layout.source(Name { object: b"file", revision: &v.to_le_bytes() });
                Span::new(source, bytes)
            }).collect();
            layout.slot(s.work, s.rows, &s.inputs, &spans);
            book.0.push(s.recipe);
        }
        self.say(Ask::Enter(layout.with(Box::new(book))));
    }
    pub fn ask(&mut self, scope: u16, slots: Range<u32>) {
        self.say(Ask::Slots(slots.map(|i| (scope, i, Rows::all(0..1))).collect()));
    }
    // The last slot consumes the others. Ask the whole wave, then close with its result.
    pub fn batch(&mut self, at: u16, node: &Node, rows: Range<u64>, slots: Vec<Slot>) {
        let n = slots.len() as u32;
        self.enter(at, node, rows.clone(), slots);
        self.ask(at, 0..n);
        self.finish((at, n-1), rows);
    }
    pub fn gate(&mut self, at: u16, slot: u32) { self.ask(at, slot..slot+1); self.wait((at, slot)); }
    pub fn wait(&mut self, id: Id) { self.0.push_back(Action::Await(id)); }
    pub fn finish(&mut self, id: Id, rows: Range<u64>) {
        self.wait(id);
        self.say(Ask::Close(Rows::all(rows.clone()), (!rows.is_empty()).then_some(id)));
    }
    pub fn fork(at: u64, a: Facts, b: Facts) -> Self { Self([Action::Fork(at, a, b)].into()) }
    pub fn cut(&mut self, at: u64, a: Facts, b: Facts) { self.0.push_back(Action::Fork(at, a, b)); }
}

impl Script {
    pub(super) fn collect(&self, rows: Range<u64>, ids: &[Id]) -> Slot {
        let trace = self.trace.clone();
        slot(Work::Emit, rows, ids, vec![], move |args| {
            trace.lock().unwrap().given.extend(args.values.iter().flatten().map(|v| *v.downcast_ref::<u64>().unwrap()));
            ready(0)
        })
    }

    fn plan(&self, f: &mut Facts) -> u64 {
        let node = root();
        match self.trial {
            Projection | Positions => self.selection(f),
            Expression(_) | Remake(_) => self.values(f),
            Wide(dict) => {
                let mut spans: Vec<_> = (0..105).map(|v| (v,0..8)).collect();
                let mut slots = vec![];
                let trace = self.trace.clone();
                let first = if dict { vec![spans.remove(0)] } else { std::mem::take(&mut spans) };
                slots.push(slot(Work::Open(node.declare()),0..1,&[],first,move |_| {
                    let mut l = trace.lock().unwrap();
                    l.made_at = Some(l.landed);
                    ready(1)
                }));
                if dict { slots.push(slot(Work::Emit,0..1,&[(0,0)],spans,|_| ready(1))); }
                f.batch(0,&node,0..1,slots);
                1
            }
            Shorter(leaves) => {
                let piece = |key: u32,value: u64,weight| slot(Work::Cell(node.child(key).declare()),0..1,&[],vec![(key,0..1)],
                    move |_| Ok(Step::Ready(Value::new(value),weight)));
                f.enter(1,&node.child(0),0..1,vec![piece(if self.seed == 0 { 1 } else { 3 },7,8)]);
                f.enter(2,&node.child(1),0..3,vec![self.collect(0..2,&[(1,0)]),piece(0,1,0)]);
                f.ask(1,0..1);
                f.ask(2,0..2);
                // The first read to land brings the cut.
                f.wait((2,1));
                let (mut left,mut right) = (Facts::new(),Facts::new());
                if leaves {
                    left.say(Ask::Close(Rows::all(0..0),None));
                    right.finish((2,0),2..3);
                } else {
                    left.finish((2,0),0..2);
                    right.enter(1,&node.child(2),2..3,vec![piece(2,9,0)]);
                    right.ask(1,0..1);
                    right.finish((1,0),2..3);
                }
                f.cut(2,left,right);
                3
            }
            Unasked(bound) => {
                let piece = slot(Work::Cell(node.child(0).declare()),0..1,&[],vec![(1,0..1)],|_| ready(7));
                f.enter(1,&node,0..2,vec![piece,self.collect(0..2,&[(1,0)])]);
                let (mut left,mut right) = (Facts::new(),Facts::new());
                left.ask(1,0..if bound { 2 } else { 1 });
                left.say(Ask::Close(Rows::all(0..0),None));
                right.ask(1,1..2);
                right.finish((1,1),1..2);
                f.cut(1,left,right);
                2
            }
            Rate(b) => {
                let slots = samples(b).into_iter().enumerate().map(|(i,(size,_))|
                    slot(Work::Cell(node.declare()),0..1,&[],vec![(i as u32,0..size)],|_| ready(1))
                ).collect();
                f.enter(0,&node,0..1,slots);
                for i in 0..3 { f.gate(0,i); }
                f.say(Ask::Close(Rows::all(0..0),None));
                1
            }
        }
    }
}
