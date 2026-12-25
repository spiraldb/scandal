//! Cells and leaves on their way to a value. A slot is resolved once however many tasks need it.

use std::any::Any;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::*};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use smallvec::SmallVec;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::plan::{AnyCell, Input, Inputs, Leaf, Need, Step};
use crate::policy::CELL_BYTES;
use crate::reads::{Bytes, Class, Held, Inner, Reads, Urgency, Waiter, Waiters};
use crate::scan::Shared;

type Value = Arc<dyn Any + Send + Sync>;

pub enum Source { Cell(Arc<dyn AnyCell>), Leaf(Leaf) }

pub struct Slot {
    pub source: Source,
    reads: Arc<Reads>,
    outcome: OnceLock<VortexResult<Value>>,
    /// Locked only while the registry is locked.
    state: Mutex<State>,
    /// Bytes of a leaf's inputs, and then of its opened value. Counted once a batch wants it.
    weight: AtomicUsize,
    reserved: AtomicBool,
    touched: AtomicBool,
}

#[derive(Default)]
struct State { started: bool, running: bool, inputs: Vec<Dep>, likely: Vec<Dep>, waiters: Waiters }

enum Dep { Bytes(Held), Slot(Arc<Slot>) }

/// A slot whose inputs are all here, claimed by the caller.
struct Run { slot: Arc<Slot>, inputs: VortexResult<Vec<Input>> }

pub enum Drive { Ready, Wait(Arc<Waiter>) }

impl Slot {
    fn new(reads: &Arc<Reads>, source: Source, weight: usize) -> Arc<Self> {
        Arc::new(Self {
            source,
            reads: Arc::clone(reads),
            outcome: OnceLock::new(),
            state: Mutex::default(),
            weight: AtomicUsize::new(weight),
            reserved: AtomicBool::new(false),
            touched: AtomicBool::new(false),
        })
    }

    pub fn leaf(reads: &Arc<Reads>, leaf: &Leaf) -> Arc<Self> {
        let bytes = leaf.inputs.iter().map(|need| match need { Need::Bytes(span) => span.len as usize, Need::Value(_) => 0 }).sum();
        Self::new(reads, Source::Leaf(leaf.clone()), bytes)
    }

    pub fn is_done(&self) -> bool { self.outcome.get().is_some() }

    pub fn value(&self) -> VortexResult<&Value> {
        match self.outcome.get() {
            Some(Ok(value)) => Ok(value),
            Some(Err(error)) => Err(error.clone()),
            None => vortex_bail!("internal: value used before it was resolved"),
        }
    }

    pub fn typed<T: Send + Sync + 'static>(&self) -> VortexResult<Arc<T>> {
        Arc::clone(self.value()?).downcast().map_err(|_| vortex_err!("a cell holds another type than its handle"))
    }

    pub fn weight(&self) -> usize { self.weight.load(Relaxed) }
    pub fn is_reserved(&self) -> bool { self.reserved.load(Relaxed) }

    pub fn reserve(&self) {
        if !self.reserved.swap(true, Relaxed) {
            self.reads.reserved.fetch_add(self.weight(), Relaxed);
        }
    }

    fn opened(&self, weight: usize) {
        self.reserve();
        self.reads.reserved.fetch_add(weight, Relaxed);
        self.reads.reserved.fetch_sub(self.weight.swap(weight, Relaxed), Relaxed);
        self.reads.opened.fetch_add(weight, Relaxed);
        self.reads.note_peak();
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        match &self.source {
            Source::Cell(cell) => {
                let mut inner = self.reads.lock();
                // Another slot may have taken over the address.
                if inner.cells.get(&cell.id()).is_some_and(|slot| slot.strong_count() == 0) {
                    inner.cells.remove(&cell.id());
                }
            }
            Source::Leaf(_) => {
                if self.is_reserved() {
                    self.reads.reserved.fetch_sub(self.weight(), Relaxed);
                }
                if let Some(Ok(_)) = self.outcome.get() {
                    self.reads.opened.fetch_sub(self.weight(), Relaxed);
                }
            }
        }
    }
}

/// Bytes still to be read for a cell, as far as its declared inputs tell.
pub fn cell_bytes(cell: &dyn AnyCell) -> usize {
    if cell.resident().is_some() {
        return 0;
    }
    cell.inputs().iter().map(|need| match need {
        Need::Bytes(span) => span.len as usize,
        Need::Value(cell) => cell_bytes(&**cell),
    }).sum()
}

impl Reads {
    pub fn cell(self: &Arc<Self>, cell: Arc<dyn AnyCell>) -> Arc<Slot> {
        self.cell_in(&mut self.lock(), cell)
    }

    fn cell_in(self: &Arc<Self>, inner: &mut Inner, cell: Arc<dyn AnyCell>) -> Arc<Slot> {
        let id = cell.id();
        if let Some(slot) = inner.cells.get(&id).and_then(|slot| slot.upgrade()) {
            slot.touched.store(true, Relaxed);
            return slot;
        }
        let resident = cell.resident();
        let slot = Slot::new(self, Source::Cell(cell), 0);
        if let Some(value) = resident {
            let _ = slot.outcome.set(Ok(value));
        }
        inner.cells.insert(id, Arc::downgrade(&slot));
        slot
    }

    fn dep(self: &Arc<Self>, inner: &mut Inner, need: &Need, urgency: Urgency) -> Dep {
        match need {
            Need::Bytes(span) => Dep::Bytes(self.hold(inner, *span, urgency)),
            Need::Value(cell) => Dep::Slot(self.cell_in(inner, Arc::clone(cell))),
        }
    }

    /// Registers what the slot still needs. Subscribes `waiter` to it, or collects what can run.
    fn visit(
        self: &Arc<Self>,
        inner: &mut Inner,
        slot: &Arc<Slot>,
        urgency: Urgency,
        waiter: Option<&Arc<Waiter>>,
        run: &mut Option<Vec<Run>>,
    ) -> bool {
        if slot.is_done() {
            return true;
        }
        // Nobody else locks it, so failure means that the slot depends on itself.
        let Some(mut state) = slot.state.try_lock() else { return false };
        let state = &mut *state;
        if !state.started {
            state.started = true;
            let (inputs, likely) = match &slot.source {
                Source::Cell(cell) => (cell.inputs(), cell.likely()),
                Source::Leaf(leaf) => (&leaf.inputs[..], &leaf.likely[..]),
            };
            state.inputs = inputs.iter().map(|need| self.dep(inner, need, urgency)).collect();
            let urgency = Urgency { class: Class::Speculative, ..urgency };
            state.likely = likely.iter().map(|need| self.dep(inner, need, urgency)).collect();
            for dep in &state.likely {
                if let Dep::Slot(slot) = dep {
                    self.visit(inner, slot, urgency, None, &mut None);
                }
            }
        }
        if state.running {
            state.waiters.extend(waiter.map(Waiter::subscribe));
            return false;
        }
        let mut ready = true;
        for dep in &state.inputs {
            match dep {
                Dep::Slot(slot) => ready &= self.visit(inner, slot, urgency, waiter, run),
                Dep::Bytes(held) => {
                    self.raise(inner, held.id, urgency);
                    let entry = inner.entries.get_mut(&held.id).unwrap();
                    if matches!(entry.bytes, Bytes::Queued | Bytes::Flying) {
                        ready = false;
                        entry.waiters.extend(waiter.map(Waiter::subscribe));
                    }
                }
            }
        }
        if ready && let Some(run) = run {
            state.running = true;
            let input = |dep: &Dep| match dep {
                Dep::Slot(slot) => slot.value().cloned().map(Input::Value),
                Dep::Bytes(held) => match &inner.entries[&held.id].bytes {
                    Bytes::Here(bytes) => Ok(Input::Bytes(bytes.clone())),
                    Bytes::Failed(error) => Err(error.clone()),
                    _ => unreachable!("checked above"),
                },
            };
            run.push(Run { slot: Arc::clone(slot), inputs: state.inputs.iter().map(input).collect() });
        }
        false
    }

    /// Registers the needs of `slots`. With a waiter, subscribes it to the reads they wait for.
    pub fn register(self: &Arc<Self>, slots: &[Arc<Slot>], urgency: Urgency, waiter: Option<&Arc<Waiter>>) {
        if slots.iter().all(|slot| slot.is_done()) {
            return;
        }
        let mut inner = self.lock();
        for slot in slots {
            self.visit(&mut inner, slot, urgency, waiter, &mut None);
        }
    }
}

impl Shared {
    /// Resolves the slots as far as possible without waiting. `Ready` slots may have failed.
    pub fn drive(&self, slots: &[(Arc<Slot>, Class)], at: u64) -> VortexResult<Drive> {
        loop {
            if slots.iter().all(|(slot, _)| slot.is_done()) {
                return Ok(Drive::Ready);
            }
            let mut run = Some(vec![]);
            {
                let mut inner = self.reads.lock();
                let mut ready = true;
                for (slot, class) in slots {
                    ready &= self.reads.visit(&mut inner, slot, Urgency { class: *class, at }, None, &mut run);
                }
                if ready {
                    return Ok(Drive::Ready);
                }
                if run.as_ref().is_some_and(Vec::is_empty) {
                    let waiter = Waiter::new(at);
                    for (slot, class) in slots {
                        self.reads.visit(&mut inner, slot, Urgency { class: *class, at }, Some(&waiter), &mut None);
                    }
                    if !waiter.subscribed() {
                        vortex_bail!("a cell needs its own value");
                    }
                    return Ok(Drive::Wait(waiter));
                }
            }
            for run in run.into_iter().flatten() {
                self.run(run);
            }
        }
    }

    fn run(&self, Run { slot, inputs }: Run) {
        let step = inputs.and_then(|inputs| match &slot.source {
            Source::Cell(cell) => cell.parse(&Inputs(&inputs)),
            Source::Leaf(leaf) => leaf.codec.open(leaf.part, &Inputs(&inputs)),
        });
        let step = match step {
            Ok(Step::More(needs)) if needs.is_empty() => Err(vortex_err!("a parser asked for more and named nothing")),
            step => step,
        };
        let mut dropped: SmallVec<[_; 2]> = SmallVec::new();
        let mut opened = 0;
        let waiters = match step {
            Ok(Step::More(needs)) => {
                let mut inner = self.reads.lock();
                // The next visit raises these to the urgency of whoever is waiting.
                let urgency = Urgency { class: Class::Speculative, at: u64::MAX };
                let more: Vec<_> = needs.iter().map(|need| self.reads.dep(&mut inner, need, urgency)).collect();
                let mut state = slot.state.lock();
                state.inputs.extend(more);
                state.running = false;
                std::mem::take(&mut state.waiters)
            }
            step => {
                let mut weight = 0;
                let outcome = step.map(|step| match step {
                    Step::Ready(value, bytes) => { weight = bytes; value }
                    Step::More(_) => unreachable!("handled above"),
                });
                match (&slot.source, &outcome) {
                    (Source::Cell(cell), Ok(value)) => if let Some(retainer) = &self.retainer {
                        retainer.retain(cell.id(), Arc::clone(value), weight);
                    },
                    _ => {}
                }
                let ok = outcome.is_ok();
                opened = weight;
                let _ = slot.outcome.set(outcome);
                let mut inner = self.reads.lock();
                let mut state = slot.state.lock();
                state.running = false;
                let mut bytes = 0;
                for dep in &state.inputs {
                    if let Dep::Bytes(held) = dep && ok {
                        let entry = inner.entries.get_mut(&held.id).unwrap();
                        bytes += if entry.used { 0 } else { entry.len() };
                        entry.used = true;
                    }
                }
                self.consumed.fetch_add(bytes as u64, Relaxed);
                dropped.extend([std::mem::take(&mut state.inputs), std::mem::take(&mut state.likely)]);
                let waiters = std::mem::take(&mut state.waiters);
                drop(state);
                let mut evicted = vec![];
                if ok && matches!(slot.source, Source::Cell(_)) {
                    inner.kept_bytes += weight;
                    inner.kept.push_back((Arc::clone(&slot), weight));
                    let mut chances = inner.kept.len();
                    while inner.kept_bytes > CELL_BYTES && let Some((cell, weight)) = inner.kept.pop_front() {
                        if chances > 0 && cell.touched.swap(false, Relaxed) {
                            chances -= 1;
                            inner.kept.push_back((cell, weight));
                        } else {
                            inner.kept_bytes -= weight;
                            evicted.push(cell);
                        }
                    }
                }
                drop(inner);
                drop(evicted);
                waiters
            }
        };
        // Inputs go first, so that the peak does not count a leaf twice.
        drop(dropped);
        if let (Source::Leaf(leaf), Some(Ok(_))) = (&slot.source, slot.outcome.get()) {
            slot.opened(opened);
            self.leaf_opened(leaf);
        }
        self.fire(waiters);
    }
}
