//! Declarations, selections and the physical row cuts of a scan.

use std::ops::Range;
use std::sync::Arc;

use crate::block::Handle;
use crate::Span;
use crate::reads::Charge;
use std::any::Any;

/// Aliases, including values returned to a host, keep the original charge.
#[derive(Clone)]
pub struct Value {
    pub(crate) data: Arc<dyn Any + Send + Sync>,
    pub(crate) _charge: Option<Arc<Charge>>,
}

impl Value {
    pub fn downcast_ref<T: Any>(&self) -> Option<&T> { self.data.downcast_ref() }
}

pub type Error = u32;
pub enum Step {
    Ready(Arc<dyn Any + Send + Sync>, usize),
    More(Vec<Span>),
}
pub struct Inputs<'a> {
    pub rows: Range<u64>,
    pub selection: &'a Selection,
    pub values: Vec<Option<&'a Value>>,
    pub bytes: Vec<&'a [u8]>,
}
type Recipe = dyn Fn(Inputs<'_>) -> Result<Step, Error> + Send + Sync;

#[derive(Clone)]
pub struct Selection(pub(crate) Arc<[Range<u64>]>);

impl Selection {
    pub fn new(runs: impl IntoIterator<Item = Range<u64>>) -> Self {
        let mut end = 0;
        Self(runs.into_iter().map(|run| {
            assert!(end <= run.start && !run.is_empty());
            end = run.end;
            run
        }).collect())
    }

    pub fn runs(&self) -> &[Range<u64>] { &self.0 }

    pub fn count(&self) -> u64 {
        self.0.iter().map(|r| r.end - r.start).sum()
    }

    pub fn intersect(&self, other: &Self) -> Self {
        let mut rhs = other.runs().iter().peekable();
        let mut result = vec![];
        for a in self.runs() {
            while let Some(b) = rhs.peek() {
                if b.start >= a.end { break; }
                let overlap = a.start.max(b.start)..a.end.min(b.end);
                if !overlap.is_empty() { result.push(overlap); }
                if b.end > a.end { break; }
                rhs.next();
            }
        }
        Self::new(result)
    }

    pub(crate) fn first(&self, mut n: u64) -> Self {
        Self::new(self.0.iter().map_while(|r| {
            if n == 0 { return None; }
            let take = n.min(r.end - r.start);
            n -= take;
            Some(r.start..r.start + take)
        }))
    }

    pub(crate) fn intersects(&self, rows: &Range<u64>) -> bool {
        self.0.iter().any(|r| r.start < rows.end && r.end > rows.start)
    }

    pub(crate) fn clip(&self, rows: &Range<u64>) -> Self {
        if self.runs().first().is_none_or(|r| r.start >= rows.start)
            && self.runs().last().is_none_or(|r| r.end <= rows.end) {
            return self.clone();
        }
        Self::new(self.0.iter().map(|r| r.start.max(rows.start)..r.end.min(rows.end))
            .filter(|r| !r.is_empty()))
    }
}

pub enum Input {
    Required(Cell),
    Optional(Cell),
    Bytes(Span),
}
pub(crate) struct Decl {
    pub inputs: Vec<Input>,
    pub recipe: Box<Recipe>,
}

#[derive(Clone)]
pub struct Cell {
    pub(crate) decl: Arc<Decl>,
    pub(crate) selection: Option<Selection>,
}

impl Cell {
    pub fn new(inputs: impl IntoIterator<Item = Input>, recipe: impl Fn(Inputs<'_>) -> Result<Step, Error> + Send + Sync + 'static) -> Self {
        Self { decl: Arc::new(Decl { inputs: inputs.into_iter().collect(), recipe: Box::new(recipe) }), selection: None }
    }

    pub fn under(&self, selection: Selection) -> Self {
        Self { decl: self.decl.clone(), selection: Some(selection) }
    }

    pub(crate) fn key(&self) -> (usize, Option<usize>) {
        (Arc::as_ptr(&self.decl) as usize, self.selection.as_ref().map(|s| s.0.as_ptr() as usize))
    }
}

pub struct Plan {
    pub(crate) end: u64,
    pub(crate) held: Vec<Cell>,
    pub(crate) offers: Vec<Cell>,
    pub(crate) kind: Kind,
}
pub(crate) enum Kind {
    Batch(Cell),
    Cut(Box<Plan>, Box<Plan>),
    After(Cell, Box<Plan>),
}

impl Plan {
    pub fn batch(end: u64, cell: Cell) -> Self {
        Self { end, held: vec![], offers: vec![], kind: Kind::Batch(cell) }
    }

    pub fn pair(left: Self, right: Self) -> Self {
        assert!(left.end < right.first_end());
        Self { end: right.end, held: vec![], offers: vec![], kind: Kind::Cut(Box::new(left), Box::new(right)) }
    }

    fn first_end(&self) -> u64 {
        match &self.kind {
            Kind::Batch(_) => self.end,
            Kind::Cut(p, _) | Kind::After(_, p) => p.first_end(),
        }
    }

    pub fn after(self, prerequisite: Cell) -> Self {
        Self { end: self.end, held: vec![], offers: vec![], kind: Kind::After(prerequisite, Box::new(self)) }
    }

    pub fn offering(mut self, cell: Cell) -> Self {
        self.offers.push(cell);
        self
    }

    pub fn holding(mut self, cell: Cell) -> Self {
        self.held.push(cell);
        self
    }
}

pub(crate) struct Region {
    pub rows: Range<u64>,
    pub above: Vec<Handle>,
}

impl Region {
    pub fn split(self, at: u64) -> (Self, Self) {
        (Self { rows: self.rows.start..at, above: self.above.clone() },
         Self { rows: at..self.rows.end, above: self.above })
    }
}
