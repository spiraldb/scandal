//! A scope owns a positional DAG. Only demanded slots have a wait count.

use crate::Counted;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};

use crate::Span;
use crate::reads::Bytes;
use crate::region::{Cell, Error, Input, Region, Selection, Value};
use crate::scan::Packet;
use crate::token::{Token, Turn};

pub(crate) struct Block {
    pub rows: Range<u64>,
    pub slots: Vec<Slot>,
    pub wait: Mutex<Wait>,
}

pub(crate) struct Slot {
    cell: Cell,
    pub selection: Selection,
    source: Source,
    pub made: OnceLock<Result<Value, Error>>,
}

enum Source {
    Local(Vec<(usize, bool)>),
    Inherited(Handle),
}

#[derive(Clone)]
pub(crate) struct Handle(pub Arc<Block>, pub usize);

pub(crate) struct Wait {
    pub seat: Option<Turn>,
    pub ready: Vec<usize>,
    states: Vec<Option<State>>,
    waiters: Vec<(usize, Weak<Block>, usize)>,
}

pub(crate) struct State {
    pub lacks: usize,
    pub bytes: Vec<Bytes>,
    users: Vec<(usize, bool)>,
}

pub(crate) struct Layout<'a> {
    slots: Vec<Slot>,
    region: &'a Region,
    positions: HashMap<(usize, Option<usize>), usize>,
    all: Selection,
}

impl<'a> Layout<'a> {
    pub fn new(region: &'a Region) -> Self {
        Self { slots: vec![], region, positions: HashMap::new(), all: Selection::new([region.rows.clone()]) }
    }

    pub fn add(&mut self, cell: &Cell) -> usize {
        let key = cell.key();
        if let Some(at) = self.positions.get(&key) { return *at; }
        let source = match self.region.above.iter().find(|h| h.0.slots[h.1].cell.key() == key) {
            Some(h) => Source::Inherited(h.clone()),
            None => Source::Local(cell.decl.inputs.iter().filter_map(|input| match input {
                Input::Required(dep) => Some((self.add(dep), true)),
                Input::Optional(dep) => Some((self.add(dep), false)),
                Input::Bytes(_) => None,
            }).collect()),
        };
        let at = self.slots.len();
        self.positions.insert(key, at);
        let selection = cell.selection.as_ref().map_or_else(|| self.all.clone(), |s| s.clip(&self.region.rows));
        self.slots.push(Slot { cell: cell.clone(), selection, source, made: OnceLock::new() });
        at
    }

    pub fn build(self) -> Arc<Block> {
        let states = (0..self.slots.len()).map(|_| None).collect();
        Arc::new(Block { rows: self.region.rows.clone(), slots: self.slots, wait: Mutex::new(Wait {
            ready: vec![], states, seat: None, waiters: vec![],
        }) })
    }
}

#[derive(Clone)]
pub(crate) struct Request {
    pub block: Weak<Block>,
    pub at: usize,
    pub row: u64,
    pub span: Span,
}

impl Block {
    pub fn bind(self: &Arc<Self>, roots: impl IntoIterator<Item = usize>, scan: &mut Packet<'_>) {
        let mut wait = self.wait.lock().counted().unwrap();
        let mut fresh = vec![];
        for i in roots { wait.ask(self, i, &mut fresh); }
        self.release(wait, scan);
        let mut requests = vec![];
        for at in fresh {
            let slot = &self.slots[at];
            if slot.made.get().is_some() { continue; }
            match &slot.source {
                Source::Inherited(Handle(parent, i)) => {
                    let mut wait = parent.wait.lock().counted().unwrap();
                    if let Some(value) = parent.slots[*i].made.get() {
                        drop(wait);
                        self.inherit(at, value.clone(), scan);
                    } else {
                        wait.waiters.push((*i, Arc::downgrade(self), at));
                        drop(wait);
                        parent.bind([*i], scan);
                    }
                }
                Source::Local(_) => {
                    for input in &slot.cell.decl.inputs {
                        if let Input::Bytes(span) = input {
                            requests.push(Request { block: Arc::downgrade(self), at, row: self.rows.start, span: *span });
                        }
                    }
                }
            }
        }
        scan.request(requests);
    }

    fn inherit(self: &Arc<Self>, at: usize, result: Result<Value, Error>, scan: &mut Packet<'_>) {
        let mut wait = self.wait.lock().counted().unwrap();
        wait.publish(self, at, result);
        self.release(wait, scan);
    }

    pub fn receive(self: &Arc<Self>, at: usize, error: Option<Error>, scan: &mut Packet<'_>) {
        let mut wait = self.wait.lock().counted().unwrap();
        wait.absorb(self, at, error);
        self.release(wait, scan);
    }

    pub fn release(self: &Arc<Self>, mut wait: MutexGuard<'_, Wait>, scan: &mut Packet<'_>) {
        let finished = wait.seat.as_ref().and_then(|turn| turn.root)
            .is_some_and(|at| self.slots[at].made.get().is_some());
        let wake = if finished || !wait.ready.is_empty() { wait.seat.take() } else { None };
        let wakes: Vec<_> = wait.waiters.extract_if(.., |(i, ..)| {
            self.slots[*i].made.get().is_some()
        }).collect();
        drop(wait);
        for (i, weak, at) in wakes {
            if let Some(child) = weak.upgrade() {
                child.inherit(at, self.slots[i].made.get().unwrap().clone(), scan);
            }
        }
        if let Some(turn) = wake { Token::resume(self.clone(), turn).queue(scan); }
    }

    pub fn run(&self, at: usize, bytes: &[Bytes]) -> Result<crate::Step, Error> {
        let slot = &self.slots[at];
        let Source::Local(inputs) = &slot.source else { unreachable!() };
        let values = inputs.iter().map(|&(i, _)| self.slots[i].made.get().unwrap().as_ref().ok()).collect();
        let views: Vec<_> = bytes.iter().map(Bytes::slice).collect();
        let inputs = crate::Inputs {
            rows: self.rows.clone(), selection: &slot.selection, values,
            bytes: views.iter().map(AsRef::as_ref).collect(),
        };
        match (slot.cell.decl.recipe)(inputs) {
            Ok(crate::Step::More(spans)) if spans.is_empty() => Err(u32::MAX),
            result => result,
        }
    }
}

impl Wait {
    pub fn state(&mut self, i: usize) -> &mut State { self.states[i].as_mut().unwrap() }

    fn ask(&mut self, block: &Block, at: usize, fresh: &mut Vec<usize>) {
        if self.states[at].is_some() { return; }
        let slot = &block.slots[at];
        let state = State { lacks: slot.cell.decl.inputs.len(), bytes: vec![], users: vec![] };
        self.states[at] = Some(state);
        if let Source::Local(inputs) = &slot.source {
            if self.state(at).lacks == 0 { self.ready.push(at); }
            for &(i, required) in inputs {
                self.ask(block, i, fresh);
                if let Some(value) = block.slots[i].made.get() {
                    self.absorb(block, at, value.as_ref().err().copied().filter(|_| required));
                } else {
                    self.state(i).users.push((at, required));
                }
            }
        }
        fresh.push(at);
    }

    fn absorb(&mut self, block: &Block, at: usize, error: Option<Error>) {
        if block.slots[at].made.get().is_some() { return; }
        if let Some(error) = error {
            self.publish(block, at, Err(error));
        } else {
            let state = self.state(at);
            state.lacks -= 1;
            if state.lacks == 0 { self.ready.push(at); }
        }
    }

    pub fn publish(&mut self, block: &Block, at: usize, result: Result<Value, Error>) {
        let error = result.as_ref().err().copied();
        let _ = block.slots[at].made.set(result);
        for (user, required) in std::mem::take(&mut self.state(at).users) {
            self.absorb(block, user, error.filter(|_| required));
        }
    }
}
