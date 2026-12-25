//! Cells and leaves on their way to a value. A slot is resolved once however many tasks need it.

use std::any::Any;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::*};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::plan::{AnyCell, Input, Inputs, Leaf, Need, Step};
use crate::policy::{EVICT_LOOKS, LIKELY, SETTLE_BYTES, speculate};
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
    /// Bytes of a leaf's inputs, and then of the value. Counted against the memory limit once
    /// `reserved`: a leaf from when a batch wants it, and a cell from when it has a value.
    weight: AtomicUsize,
    reserved: AtomicBool,
    touched: AtomicBool,
}

#[derive(Default)]
struct State { started: bool, running: bool, inputs: Vec<Dep>, likely: Vec<Dep>, waiters: Waiters }

enum Dep { Bytes(Held), Slot(Arc<Slot>) }

/// A slot whose inputs are all here, claimed by the caller.
struct Run { slot: Arc<Slot>, inputs: VortexResult<Vec<Input>> }

/// What to register for several batches, by the slot's use.
#[derive(Default)]
pub struct Wave(Vec<(Arc<Slot>, Urgency, Option<Arc<Waiter>>)>);

impl Wave {
    pub fn push(&mut self, slots: Vec<Arc<Slot>>, urgency: Urgency, waiter: Option<&Arc<Waiter>>) {
        self.0.extend(slots.into_iter().map(|slot| (slot, urgency, waiter.cloned())));
    }
    /// Bytes that are not here yet, those of the values that leaves take included.
    pub fn bytes(&self) -> usize {
        let mut counted = vec![];
        self.0.iter().filter(|(slot, ..)| !slot.is_done()).map(|(slot, ..)| slot.weight() + slot.value_bytes(&mut counted)).sum()
    }
}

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

/// How many bytes there are or are on the way, if nothing else is missing.
fn issued(inner: &Inner, inputs: &[Dep]) -> Option<usize> {
    let bytes = inputs.iter().map(|dep| match dep {
        Dep::Slot(slot) => slot.is_done().then_some(0),
        Dep::Bytes(held) => inner.entries.get(&held.id).filter(|entry| matches!(entry.bytes, Bytes::Here(_) | Bytes::Flying)).map(|entry| entry.len()),
    }).sum::<Option<usize>>()?;
    (bytes > 0 && !inner.closed).then_some(bytes)
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Source::Cell(cell) = &self.source {
            let mut inner = self.reads.lock();
            // Another slot may have taken over the address.
            if inner.cells.get(&cell.id()).is_some_and(|slot| slot.strong_count() == 0) {
                inner.cells.remove(&cell.id());
                // Whoever asks next should not have to read again what was read for a value
                // that nobody got to parse. The weight tells that it was kept once already.
                let state = self.state.get_mut();
                if self.outcome.get().is_none() && self.weight.load(Relaxed) == 0 && let Some(bytes) = issued(&inner, &state.inputs) {
                    let slot = Self::new(&self.reads, Source::Cell(Arc::clone(cell)), bytes);
                    *slot.state.lock() = State { started: true, inputs: std::mem::take(&mut state.inputs), ..State::default() };
                    for dep in &slot.state.lock().inputs {
                        if let Dep::Bytes(held) = dep {
                            self.reads.demote(&mut inner, held.id);
                        }
                    }
                    inner.cells.insert(cell.id(), Arc::downgrade(&slot));
                    slot.reserve();
                    inner.kept.push_back(slot);
                }
            }
        }
        if self.is_reserved() {
            self.reads.reserved.fetch_sub(self.weight(), Relaxed);
            if let Some(Ok(_)) = self.outcome.get() {
                self.reads.opened.fetch_sub(self.weight(), Relaxed);
            }
        }
    }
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

    /// Registers what the slot still needs, and what it will probably need next if that is worth
    /// `round_trip` bytes. Subscribes `waiter` to it, or collects what can run.
    fn visit(
        self: &Arc<Self>,
        inner: &mut Inner,
        slot: &Arc<Slot>,
        urgency: Urgency,
        round_trip: usize,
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
            let worth = |need: &&Need| speculate(LIKELY, round_trip, need.bytes(&[]));
            state.likely = likely.iter().filter(worth).map(|need| self.dep(inner, need, urgency)).collect();
            for dep in &state.likely {
                if let Dep::Slot(slot) = dep {
                    self.visit(inner, slot, urgency, round_trip, None, &mut None);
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
                Dep::Slot(slot) => ready &= self.visit(inner, slot, urgency, round_trip, waiter, run),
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

    /// Registers needs, all at once so that neighbours are issued together. Waiters are subscribed to
    /// the reads that their slots wait for.
    pub fn register(self: &Arc<Self>, wave: &Wave, round_trip: usize) {
        let away = || wave.0.iter().filter(|(slot, ..)| !slot.is_done());
        if away().next().is_some() {
            let mut inner = self.lock();
            away().for_each(|(slot, urgency, waiter)| { self.visit(&mut inner, slot, *urgency, round_trip, waiter.as_ref(), &mut None); });
        }
    }

    /// Lets go of the cells that have been out of use the longest, until what is reserved fits.
    pub fn trim(&self, limit: usize) {
        if self.reserved.load(Relaxed) <= limit {
            return;
        }
        // Outlives the lock.
        let mut gone = vec![];
        let mut inner = self.lock();
        let mut excess = self.reserved.load(Relaxed).saturating_sub(limit);
        for _ in 0..inner.kept.len().min(EVICT_LOOKS) {
            if excess == 0 {
                break;
            }
            let Some(slot) = inner.kept.pop_front() else { break };
            // What somebody else holds would stay in memory.
            let held = Arc::strong_count(&slot) > 1 || matches!(slot.outcome.get(), Some(Ok(value)) if Arc::strong_count(value) > 1);
            if held || slot.touched.swap(false, Relaxed) {
                inner.kept.push_back(slot);
            } else {
                excess = excess.saturating_sub(slot.weight());
                gone.push(slot);
            }
        }
        drop(inner);
    }
}

impl Shared {
    /// Resolves the slots as far as possible without waiting. `Ready` slots may have failed.
    pub fn drive(&self, slots: &[(Arc<Slot>, Class)], at: u64) -> VortexResult<Drive> {
        let round_trip = self.round_trip_bytes();
        loop {
            if slots.iter().all(|(slot, _)| slot.is_done()) {
                return Ok(Drive::Ready);
            }
            let mut run = Some(vec![]);
            {
                let mut inner = self.reads.lock();
                let mut ready = true;
                for (slot, class) in slots {
                    ready &= self.reads.visit(&mut inner, slot, Urgency { class: *class, at }, round_trip, None, &mut run);
                }
                if ready {
                    return Ok(Drive::Ready);
                }
                if run.as_ref().is_some_and(Vec::is_empty) {
                    let waiter = Waiter::new(at);
                    for (slot, class) in slots {
                        self.reads.visit(&mut inner, slot, Urgency { class: *class, at }, round_trip, Some(&waiter), &mut None);
                    }
                    if !waiter.subscribed() {
                        vortex_bail!("a cell needs its own value");
                    }
                    drop(inner);
                    self.announce();
                    return Ok(Drive::Wait(waiter));
                }
            }
            self.announce();
            // Whoever waits for a shared value gets it at once. Leaves are settled together,
            // because there may be many small ones.
            let mut opened: Vec<(Arc<Slot>, VortexResult<Step<Value>>)> = vec![];
            let mut bytes = 0;
            for Run { slot, inputs } in run.into_iter().flatten() {
                let step = inputs.and_then(|inputs| match &slot.source {
                    Source::Cell(cell) => cell.parse(&Inputs(&inputs)),
                    Source::Leaf(leaf) => leaf.codec.open(leaf.part, &Inputs(&inputs)),
                });
                bytes += slot.weight();
                let shared = matches!(slot.source, Source::Cell(_));
                opened.push((slot, step));
                if shared || bytes >= SETTLE_BYTES {
                    self.settle(std::mem::take(&mut opened));
                    bytes = 0;
                }
            }
            self.settle(opened);
        }
    }

    /// Publishes the values, lets go of their inputs and wakes who waits for them.
    fn settle(&self, steps: Vec<(Arc<Slot>, VortexResult<Step<Value>>)>) {
        if steps.is_empty() {
            return;
        }
        let mut waiters = Waiters::new();
        // Outlive the lock.
        let (mut entries, mut deps, mut done) = (vec![], vec![], vec![]);
        let mut guard = self.reads.lock();
        let inner = &mut *guard;
        for (slot, step) in steps {
            let mut state = slot.state.lock();
            state.running = false;
            waiters.append(&mut state.waiters);
            let outcome = match step {
                Ok(Step::More(needs)) if needs.is_empty() => Err(vortex_err!("a parser asked for more and named nothing")),
                Ok(Step::More(needs)) => {
                    // The next visit raises these to the urgency of whoever is waiting.
                    let urgency = Urgency { class: Class::Speculative, at: u64::MAX };
                    state.inputs.extend(needs.iter().map(|need| self.reads.dep(inner, need, urgency)));
                    continue;
                }
                Ok(Step::Ready(value, weight)) => Ok((value, weight)),
                Err(error) => Err(error),
            };
            let weight = outcome.as_ref().ok().map(|(_, weight)| *weight);
            let _ = slot.outcome.set(outcome.map(|(value, _)| value));
            for dep in &mut state.inputs {
                if let Dep::Bytes(held) = dep && weight.is_some() {
                    let entry = inner.entries.get_mut(&held.id).unwrap();
                    self.consumed.fetch_add(if entry.used { 0 } else { entry.len() as u64 }, Relaxed);
                    entry.used = true;
                }
            }
            let State { inputs, likely, .. } = std::mem::take(&mut *state);
            drop(state);
            for mut dep in inputs.into_iter().chain(likely) {
                match &mut dep {
                    Dep::Bytes(held) => entries.push(held.release(inner)),
                    Dep::Slot(_) => deps.push(dep),
                }
            }
            if let Some(weight) = weight {
                if matches!(slot.source, Source::Cell(_)) {
                    inner.kept.push_back(Arc::clone(&slot));
                }
                done.push((slot, weight));
            }
        }
        drop(guard);
        // Inputs go first, so that the peak does not count a leaf twice.
        drop((entries, deps));
        for (slot, weight) in done {
            slot.opened(weight);
            if let Source::Leaf(leaf) = &slot.source {
                self.leaf_opened(leaf);
            }
        }
        self.reads.trim(self.memory);
        self.fire(waiters);
    }
}
