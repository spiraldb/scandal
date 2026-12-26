//! A region owns its layout and all private results. On a cut it can
//! share a declaration, but it cannot convert a private one into shared.
#[path="drive.rs"] mod drive;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock};
use std::sync::atomic::{AtomicBool, Ordering::Acquire};

use scandal_next_core::seam::{Failure, Frontier, Inputs, Key, Kinds,
    Region, Scope, Source, Step, Value};
use smallvec::SmallVec;

use super::{Scan, lock};
use super::io::{Edge, File, Pins};

type Id = (u16, u32);
type Answer<K> = Result<Value, Failure<K>>;
type Edges<K> = SmallVec<[Edge<K>; 1]>;

pub(super) struct Entry<K: Kinds> {
    pub cover: Range<u64>,
    pub cell: Arc<Shared<K>>,
    pub weight: usize,
    pub pins: Pins,
}

pub(super) struct Shared<K: Kinds> {
    pub key: Key<K>,
    slot: Slot<K>,
    busy: AtomicBool,
}

struct Slot<K: Kinds> {
    under: K::Selection,
    result: OnceLock<Answer<K>>,
    bytes: Edges<K>,
    more: OnceLock<Mutex<Vec<Edge<K>>>>,
}

impl<K: Kinds> Slot<K> {
    fn new(under: K::Selection, bytes: Edges<K>) -> Self {
        Self { under, bytes, result: OnceLock::new(), more: OnceLock::new() }
    }

    fn ready(&self) -> bool {
        self.bytes.iter().all(Edge::ready) &&
            self.more.get().is_none_or(|m| lock(m).iter().all(Edge::ready))
    }
}

struct Block<K: Kinds, S> {
    scope: Scope<K>,
    slots: Vec<S>,
}

enum Binding<K: Kinds> {
    Private(Block<K, Option<Slot<K>>>),
    Public(Arc<Block<K, OnceLock<Arc<Shared<K>>>>>),
}

impl<K: Kinds> Binding<K> {
    fn scope(&self) -> &Scope<K> {
        match self { Self::Private(b) => &b.scope, Self::Public(b) => &b.scope }
    }

    fn get(&self, i: u32) -> Option<(&Slot<K>, Option<&Shared<K>>)> {
        match self {
            Self::Private(b) => Some((b.slots.get(i as usize)?.as_ref()?, None)),
            Self::Public(b) => {
                let cell = b.slots.get(i as usize)?.get()?;
                Some((&cell.slot, Some(cell)))
            }
        }
    }
}

pub(super) struct Job<K: Kinds, T> {
    pub region: Region,
    pub facts: T,
    scopes: Vec<Binding<K>>,
    files: OnceLock<HashMap<Source, File>>,
    waiting: Vec<Id>,
    pub weight: usize,
    pub pins: Pins,
    pub rank: u64,
    pub last: Option<usize>,
    fresh: bool,
}

impl<K: Kinds, T> Job<K, T> {
    pub fn new(rows: Range<u64>, facts: T) -> Self {
        Self { rank: rows.start, last: None, region: Region { rows }, facts, scopes: vec![], files: OnceLock::new(), waiting: vec![],
               weight: 0, pins: Pins::default(), fresh: true }
    }

    fn binding(&self, at: u16) -> &Binding<K> {
        self.scopes.iter().find(|b| b.scope().layout().at() == at).expect("missing scope")
    }

    fn slot(&self, id: Id) -> &Slot<K> { self.binding(id.0).get(id.1).expect("unasked slot").0 }

    fn runnable(&self, id: Id) -> bool {
        let binding = self.binding(id.0);
        let (slot, shared) = binding.get(id.1).unwrap();
        if slot.result.get().is_some() { return true; }
        if shared.is_some_and(|s| s.busy.load(Acquire)) { return false; }
        let spec = binding.scope().layout().get(id.1).unwrap();
        let mut ready = true;
        for input in spec.inputs {
            match self.slot((input.scope, input.slot)).result.get() {
                None => ready = false,
                Some(Err(_)) if input.required => return true,
                _ => {}
            }
        }
        ready && slot.ready()
    }

    pub fn enabled(&self) -> bool {
        self.waiting.iter().any(|&id| self.runnable(id))
    }

    fn enter(&mut self, scope: Scope<K>, sealed: bool) -> bool {
        self.files.take();
        let layout = scope.layout();
        assert!(!self.scopes.iter().any(|b| b.scope().layout().at() == layout.at()));
        let rows = &self.region.rows;
        // This adapter supports one row domain. A crossing declaration in
        // a child still refers to the original physical page.
        let private = sealed && (0..layout.len() as u32).all(|i| {
            let span = layout.get(i).unwrap().rows;
            rows.start <= span.start && span.end <= rows.end
        });
        let len = layout.len();
        self.scopes.push(if private {
            Binding::Private(Block { scope, slots: (0..len).map(|_| None).collect() })
        } else {
            Binding::Public(Arc::new(Block { scope, slots: (0..len).map(|_| OnceLock::new()).collect() }))
        });
        private
    }

    fn children(self, at: u64, f: &impl Frontier<K, Facts=T>) -> [Self; 2] {
        let rows = &self.region.rows;
        assert!(rows.start < at && at < rows.end);
        let (l, r) = f.split(&self.region, self.facts, at);
        let child = |rows: Range<u64>, facts| {
            let mut job = Self::new(rows, facts);
            for b in &self.scopes {
                let Binding::Public(block) = b else { panic!("cut after seal") };
                let reach = block.scope.layout().rows();
                if reach.start < job.region.rows.end && job.region.rows.start < reach.end {
                    job.scopes.push(Binding::Public(block.clone()));
                }
            }
            job.waiting.extend(self.waiting.iter().copied().filter(|id|
                job.scopes.iter().any(|b| b.scope().layout().at() == id.0)));
            job
        };
        [child(rows.start..at, l), child(at..rows.end, r)]
    }

    fn names(scopes: &[Binding<K>]) -> HashMap<Source, File> {
        scopes.iter().flat_map(|b| b.scope().layout().sources()).map(|(s, n)| (s, n.into())).collect()
    }

    fn make(&self, id: Id, now: &dyn Fn() -> u64) -> (Result<Step, Failure<K>>, u64) {
        let binding = self.binding(id.0);
        let slot = self.slot(id);
        let spec = binding.scope().layout().get(id.1).unwrap();
        let start = now();
        let result = (|| {
            let mut values = SmallVec::<[_; 8]>::new();
            for input in spec.inputs {
                let result = self.slot((input.scope, input.slot)).result.get();
                if let Some(Err(e)) = result && input.required { return Err(e.clone()); }
                // A still absent input is legal only on the short-circuit
                // path to a later required error. No recipe then runs.
                values.push(result.and_then(|r| r.as_ref().ok()));
            }
            let mut bytes = SmallVec::<[_; 2]>::new();
            for edge in &slot.bytes { bytes.push(edge.bytes()?); }
            if let Some(more) = slot.more.get() {
                for edge in lock(more).iter() { bytes.push(edge.bytes()?); }
            }
            let args = Inputs { rows: spec.rows.clone(), under: &slot.under, values: &values, bytes: &bytes };
            binding.scope().run(id.1, args).map_err(Failure::Format)
        })();
        (result, now().saturating_sub(start))
    }
}

impl<K: Kinds, F: Frontier<K>> Scan<K, F> {
    pub(super) fn rank(&self, job: &mut Job<K, F::Facts>) {
        if !self.gate.config.ordered { job.rank = self.frontier.rank(&job.region, &job.facts); }
    }
}
