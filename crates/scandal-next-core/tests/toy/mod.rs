//! The kinds and the scope builder of the tests of the seam.
#![allow(dead_code)]

use std::ops::Range;
use std::sync::Arc;

use scandal_next_core::seam::{Ask, Input, Inputs, Kinds, Layout, Name, NodeId, Recipes, Selection, Span, Step, Work};

pub const FILE: Name<'static> = Name { object: b"file", revision: b"v1" };

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Toy;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Rows(pub Vec<Range<u64>>);

impl Selection for Rows {
    fn all(rows: Range<u64>) -> Self { Self(if rows.is_empty() { vec![] } else { vec![rows] }) }
    fn count(&self) -> u64 { self.0.iter().map(|r| r.end - r.start).sum() }
    fn first(&self, n: u64) -> Self { self.clip(&(0..self.0.first().map_or(0, |r| r.start) + n)) } // one run is enough here
    fn clip(&self, rows: &Range<u64>) -> Self {
        Self(self.0.iter().map(|r| r.start.max(rows.start)..r.end.min(rows.end)).filter(|r| !r.is_empty()).collect())
    }
    fn meets(&self, rows: &Range<u64>) -> bool { !self.clip(rows).0.is_empty() }
    fn and(&self, other: &Self) -> Self { Self(other.0.iter().flat_map(|r| self.clip(r).0).collect()) }
}

impl Kinds for Toy {
    type Scratch = Vec<u8>;
    type Selection = Rows;
    type Error = String;
    type Bytes = Arc<[u8]>;
}

pub type Run = Box<dyn Fn(Inputs<'_, Toy>) -> Result<Step, String> + Send + Sync>;

/// A scope being laid out, and the recipes of its slots.
pub struct Build(pub Layout, pub Vec<Run>);

pub struct Runs(pub Vec<Run>);

impl Recipes<Toy> for Runs {
    fn run(&self, slot: u32, inputs: Inputs<'_, Toy>) -> Result<Step, String> { (self.0[slot as usize])(inputs) }
}

impl Build {
    /// A scope that brings the file.
    pub fn new(at: u16, node: NodeId, rows: Range<u64>) -> Self {
        let mut layout = Layout::new(at, node, rows);
        layout.source(FILE);
        Self(layout, vec![])
    }
    pub fn slot(mut self, work: Work, rows: Range<u64>, inputs: &[Input], spans: &[Span], run: impl Fn(Inputs<'_, Toy>) -> Result<Step, String> + Send + Sync + 'static) -> Self {
        self.0.slot(work, rows, inputs, spans);
        self.1.push(Box::new(run));
        self
    }
    pub fn enter(self) -> Ask<Toy> { Ask::Enter(self.0.with(Box::new(Runs(self.1)))) }
}
