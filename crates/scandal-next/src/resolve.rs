//! Cells and leaves on their way to a value. A slot is resolved once however many tasks need it. It
//! is its own monitor: one lock section either claims it or subscribes to it, and the lock that
//! publishes what happened also wakes the waiters. Bytes are handed to it when they arrive.
//!
//! No other lock is taken while a slot is locked, except those of the cells and of who is woken.

use std::ops::Deref;
use std::sync::atomic::Ordering::*;
use std::sync::{Arc, Weak};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use crate::condition::Dictionary;
use crate::plan::{AnyCell, Input, Inputs, Leaf, Need, Plan, Retained, Shape, Span, Step, Value};
use crate::policy::{EVICT_LOOKS, LIKELY};
use crate::reads::{Class, Event, Member, Reads, Tally, Urgency, Waiter};
use crate::scan::Shared;
use crate::sync::{AtomicBool, AtomicUsize, Mutex, OnceLock};

/// A leaf is held by its node, so that the codec's reference count is left alone, and holds what the
/// nodes above declare.
pub enum Source {
    Cell(Arc<dyn AnyCell>),
    Leaf {
        node: Arc<Plan<false>>,
        _holds: Option<Arc<Holds>>,
    },
}

pub struct Slot {
    pub source: Source,
    pub reads: Arc<Reads>,
    outcome: OnceLock<VortexResult<Value>>,
    state: Mutex<State>,
    /// Bytes of a leaf's inputs, and then of the value. Counted against the memory limit once
    /// `reserved`, from when it is asked for.
    weight: AtomicUsize,
    reserved: AtomicBool,
    /// Some batch will need it if its rows survive.
    claimed: AtomicBool,
    /// Of cells: used since the last look, and among those kept without one.
    touched: AtomicBool,
    held: AtomicBool,
    listed: AtomicBool,
    users: AtomicUsize,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Idle,
    Wanted,
    Running,
    Done,
}

#[derive(Default)]
struct State {
    phase: Phase,
    urgency: Option<Urgency>,
    /// The inputs were asked for by somebody who cannot do without them, who is told if one fails.
    insisted: bool,
    inputs: Deps,
    likely: Deps,
    /// What the slot adds to the sums of the registry.
    pending: usize,
    required: usize,
    /// They wait for all bytes to be here if it is wanted, and for whoever runs it if it is running.
    waiters: SmallVec<[Event; 2]>,
    /// Required consumers still waiting on other inputs must hear about a later parser failure.
    failures: Vec<Weak<Waiter>>,
    /// The part of the current charge that must survive clearing the inputs.
    flying: usize,
}

type Deps = SmallVec<[Dep; 1]>;

enum Dep {
    // Only the missing prefix is registered, raised and counted as I/O.
    Bytes {
        span: Span,
        suffix: Option<Box<ByteBuffer>>,
        here: Option<VortexResult<ByteBuffer>>,
    },
    /// Lent buffers consume memory but no link runway.
    Lent(ByteBuffer),
    Slot(Request),
    /// A withdrawn input. Preserve its position for a later user, including after More.
    Deferred(Need),
}

/// Only consumers request a slot. A flight or cache entry pins the slot without
/// requesting its other inputs.
pub struct Request(Arc<Slot>);

impl Request {
    fn new(slot: Arc<Slot>) -> Self {
        slot.users.fetch_add(1, AcqRel);
        Self(slot)
    }
}

impl Deref for Request {
    type Target = Arc<Slot>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Clone for Request {
    fn clone(&self) -> Self {
        Self::new(Arc::clone(self))
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        if self.users.fetch_sub(1, AcqRel) != 1 || self.is_done() {
            return;
        }
        let mut gone = Deps::new();
        let mut state = self.state.lock();
        if self.wanted() || state.phase != Phase::Wanted {
            return;
        }
        // Release children outside the lock. Byte inputs stay registered until
        // dispatch distinguishes queued members from those already in flight.
        let state = &mut *state;
        if matches!(self.source, Source::Cell(_)) {
            if !state.is_missing() {
                state.urgency = None
            }
            state.insisted = false;
            let mut tally = Tally::default();
            state.recount(&mut tally);
            self.reads.count(tally);
        }
        for dep in state.inputs.iter_mut().chain(&mut state.likely) {
            if let Dep::Slot(slot) = dep
                && !slot.is_done()
                && let Source::Cell(cell) = &slot.source
            {
                let need = Need::Value(Arc::clone(cell));
                gone.push(std::mem::replace(dep, Dep::Deferred(need)));
            }
        }
    }
}

#[cfg(test)]
thread_local! { pub(crate) static PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// Insertion order lets a walk forget inputs of earlier leaves.
pub type Counted = FxHashMap<usize, usize>;

fn first(counted: &mut Counted, cell: &Arc<dyn AnyCell>) -> bool {
    #[cfg(test)]
    PROBES.set(PROBES.get() + 1);
    let order = counted.len();
    *counted.entry(address(cell)).or_insert(order) == order
}

/// The identity of a cell for as long as anybody has it, as its slot does.
pub fn address(cell: &Arc<dyn AnyCell>) -> usize {
    Arc::as_ptr(cell).cast::<()>() as usize
}

/// Values that a node declares or names, and those of the nodes above. Whoever explores below the node has
/// it, and so do the leaves of its batches. The values go with the last of them.
#[derive(Default)]
pub struct Holds {
    slots: Mutex<SmallVec<[Arc<Slot>; 2]>>,
    _above: Option<Arc<Holds>>,
}

impl Holds {
    pub fn nested(above: Option<Arc<Self>>) -> Self {
        Self {
            _above: above,
            ..Self::default()
        }
    }

    /// Of a node, which has its own only if it says anything about cells.
    pub fn below<const R: bool>(above: &Option<Arc<Self>>, plan: &Plan<R>) -> Option<Arc<Self>> {
        let deletes = matches!(plan.shape(), Shape::Deletes { .. });
        if plan.held().is_empty()
            && plan.evidence().is_empty()
            && plan.refinement().is_none()
            && !deletes
        {
            return above.clone();
        }
        Some(Arc::new(Self {
            slots: Mutex::default(),
            _above: above.clone(),
        }))
    }

    pub fn hold(&self, slot: &Arc<Slot>) {
        // A declaration pins storage only. It never owns a Request.
        if let Source::Cell(cell) = &slot.source
            && cell.ready().is_some_and(|value| !value.is::<Retained>())
        {
            return;
        }
        slot.held.store(true, Relaxed);
        self.slots.lock().push(Arc::clone(slot));
    }
}

/// A slot whose inputs are all here, claimed by the caller.
pub struct Run {
    slot: Arc<Slot>,
    inputs: VortexResult<SmallVec<[Input; 2]>>,
}

/// What to register for several batches, by the slot's use.
#[derive(Default)]
pub struct Wave(Vec<(Arc<Slot>, Urgency, Option<Arc<Waiter>>)>);

impl Wave {
    pub fn push(&mut self, slots: &[&Arc<Slot>], urgency: Urgency, waiter: Option<&Arc<Waiter>>) {
        self.0.extend(
            slots
                .iter()
                .map(|slot| (Arc::clone(slot), urgency, waiter.cloned())),
        );
    }
}

pub enum Drive {
    Ready,
    Wait(Arc<Waiter>),
}

/// How far to take a slot.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum Until {
    /// Its needs are registered. Nothing is claimed.
    Asked,
    /// A leaf can be opened without waiting for a read. A cell has its value.
    Here,
    /// An explorer can use the first completed source.
    First,
    Done,
}

impl State {
    fn is_required(&self) -> bool {
        self.urgency
            .is_some_and(|urgency| urgency.class == Class::Required)
    }

    /// Whether byte inputs have not arrived.
    fn is_missing(&self) -> bool {
        self.inputs.iter().any(Dep::is_missing)
    }

    /// Follows a change of the inputs or the urgency.
    fn recount(&mut self, tally: &mut Tally) {
        // What is here is no work for anyone until somebody wants it.
        let counts = |dep: &&Dep| self.urgency.is_some() || dep.is_missing();
        let bytes = |deps: &Deps| deps.iter().filter(counts).map(Dep::bytes).sum::<usize>();
        let inputs = bytes(&self.inputs);
        let required = if self.is_required() { inputs } else { 0 };
        let pending = inputs + bytes(&self.likely);
        tally.pending += pending as isize - std::mem::replace(&mut self.pending, pending) as isize;
        tally.required +=
            required as isize - std::mem::replace(&mut self.required, required) as isize;
    }

    /// Tells the waiters. What cannot be done without stops the task at once.
    fn release(&mut self, failed: bool) {
        if failed {
            for waiter in self.failures.drain(..).filter_map(|w| w.upgrade()) {
                waiter.ready()
            }
        } else if self.phase == Phase::Done {
            self.failures.clear();
        }
        let failed = failed && self.insisted;
        self.waiters.drain(..).for_each(|event| {
            if failed {
                event.fail()
            }
        });
    }

    /// Of an input that it cannot do without.
    fn failure(&self) -> Option<VortexError> {
        self.inputs
            .iter()
            .filter(|_| self.insisted)
            .find_map(|dep| match dep {
                Dep::Bytes {
                    here: Some(Err(error)),
                    ..
                } => Some(error.clone()),
                Dep::Slot(slot) => slot.failure(),
                _ => None,
            })
    }

    fn abandon(&mut self, tally: &mut Tally) -> (Deps, Deps) {
        if self.phase != Phase::Wanted {
            return Default::default();
        }
        (self.phase, self.urgency, self.insisted) = (Phase::Idle, None, false);
        self.clear(false, tally)
    }

    /// Lets go of the inputs. Bytes that did not go into a value were read for nothing.
    fn clear(&mut self, used: bool, tally: &mut Tally) -> (Deps, Deps) {
        // Transfer the outstanding part to the flights. Delivery with no matching
        // input below returns it, even if the slot has since published a result.
        tally.live += self.flying as isize;
        tally.reserved += self.flying as isize;
        let (inputs, likely) = (
            std::mem::take(&mut self.inputs),
            std::mem::take(&mut self.likely),
        );
        self.recount(tally);
        for (dep, used) in inputs
            .iter()
            .map(|dep| (dep, used))
            .chain(likely.iter().map(|dep| (dep, false)))
        {
            tally.live -= dep.used() as isize;
            match dep {
                Dep::Bytes {
                    span, here: None, ..
                } if span.len > 0 => tally.gone += 1,
                Dep::Bytes {
                    span,
                    here: Some(Ok(_)),
                    ..
                } if !used => tally.wasted += span.len as usize,
                _ => {}
            }
        }
        (inputs, likely)
    }
}

impl Span {
    /// The suffix of this request covered by bytes starting at `offset`.
    pub(crate) fn suffix(self, offset: u64, bytes: &ByteBuffer) -> Option<ByteBuffer> {
        let end = self
            .offset
            .checked_add(u64::from(self.len))?
            .checked_sub(offset)?;
        if end == 0 || end > bytes.len() as u64 {
            return None;
        }
        Some(bytes.slice_unaligned(self.offset.saturating_sub(offset) as usize..end as usize))
    }
}

impl Dep {
    fn request(&self) -> Option<Span> {
        let Self::Bytes { span, suffix, here } = self else {
            return None;
        };
        let len = match here {
            Some(Ok(bytes)) => bytes.len() as u32,
            _ => span.len + suffix.as_ref().map_or(0, |s| s.len() as u32),
        };
        Some(Span { len, ..*span })
    }

    /// To read, or read for this.
    fn bytes(&self) -> usize {
        match self {
            Dep::Bytes { span, .. } => span.len as usize,
            Dep::Lent(_) | Dep::Slot(_) | Dep::Deferred(_) => 0,
        }
    }
    fn used(&self) -> usize {
        match self {
            Dep::Lent(bytes) => bytes.len(),
            Dep::Bytes {
                span,
                here: Some(Ok(bytes)),
                ..
            } if span.len > 0 => bytes.len(),
            _ => self.bytes(),
        }
    }
    /// Whether anybody but its slot has the value.
    fn is_aliased(&self) -> bool {
        matches!(self, Dep::Slot(slot) if slot.value().is_ok_and(|value| Arc::strong_count(value) > 1))
    }
    fn is_missing(&self) -> bool {
        matches!(self, Dep::Bytes { here: None, .. })
    }
}

impl Slot {
    fn new(reads: &Arc<Reads>, source: Source, weight: usize) -> Arc<Self> {
        Arc::new(Self {
            source,
            reads: Arc::clone(reads),
            outcome: OnceLock::new(),
            state: Mutex::default(),
            weight: AtomicUsize::new(weight),
            reserved: AtomicBool::new(false),
            claimed: AtomicBool::new(false),
            touched: AtomicBool::new(false),
            held: AtomicBool::new(false),
            listed: AtomicBool::new(false),
            users: AtomicUsize::new(0),
        })
    }

    /// `node` has the shape of a leaf. Also returns how many bytes have to be read for it.
    pub fn leaf(
        reads: &Arc<Reads>,
        node: &Arc<Plan<false>>,
        holds: Option<Arc<Holds>>,
        memory: usize,
    ) -> (Request, usize) {
        let source = Source::Leaf {
            node: Arc::clone(node),
            _holds: holds,
        };
        let bytes = source.leaf().map_or(0, leaf_bytes);
        // Exploration can run ahead of a stalled filter. If the leaf would not
        // fit, consult the lender when its wave is admitted instead.
        let lend = reads
            .lend
            .as_ref()
            .filter(|_| bytes <= memory.saturating_sub(reads.reserved()));
        let lent = lend.zip(source.leaf()).and_then(|(lend, leaf)| {
            leaf.inputs
                .iter()
                .map(|need| match need {
                    Need::Bytes(span) => lend(*span).map(Dep::Lent),
                    Need::Value(cell) => Some(Dep::Slot(reads.cell(cell))),
                })
                .collect::<Option<Deps>>()
        });
        let slot = Self::new(reads, source, bytes);
        let away = if lent.is_some() {
            0
        } else if reads.retained.get().is_some() {
            slot.source
                .needs()
                .0
                .iter()
                .filter_map(|need| match need {
                    Need::Bytes(_) => Some(reads.bytes(need, &mut Counted::default())),
                    Need::Value(_) => None,
                })
                .sum()
        } else {
            bytes
        };
        if let Some(inputs) = lent {
            let mut state = slot.state.lock();
            let mut tally = Tally {
                live: inputs.iter().map(Dep::used).sum::<usize>() as isize,
                ..Default::default()
            };
            state.inputs = inputs;
            slot.reserve(&mut tally);
            reads.count(tally);
        }
        (Request::new(slot), away)
    }

    pub fn is_done(&self) -> bool {
        self.outcome.get().is_some()
    }
    fn is_failed(&self) -> bool {
        matches!(self.outcome.get(), Some(Err(_)))
    }
    fn failure(&self) -> Option<VortexError> {
        self.outcome.get()?.as_ref().err().cloned()
    }

    pub fn wanted(&self) -> bool {
        self.users.load(Acquire) > 0 && !self.is_done()
    }

    /// Only the registry can withdraw a byte input, while it still owns the queued member.
    pub fn withdraw(&self, span: Span) -> bool {
        if self.is_done() {
            return true;
        }
        let mut guard = self.state.lock();
        let state = &mut *guard;
        if self.wanted() {
            return false;
        }
        for dep in state.inputs.iter_mut().chain(&mut state.likely) {
            if matches!(dep, Dep::Bytes { span: other, here: None, .. } if *other == span) {
                *dep = Dep::Deferred(Need::Bytes(dep.request().expect("byte input")));
                let mut tally = Tally {
                    gone: 1,
                    live: -(span.len as isize),
                    ..Default::default()
                };
                if !state.is_missing() {
                    state.urgency = None
                }
                state.recount(&mut tally);
                self.charge(state, &mut tally);
                self.reads.count(tally);
                break;
            }
        }
        true
    }

    /// Whether the bytes that it asked for have arrived.
    pub fn is_here(&self) -> bool {
        let state = self.state.lock();
        match state.phase {
            Phase::Idle => !state.inputs.is_empty(),
            Phase::Wanted => !state.is_missing(),
            Phase::Running | Phase::Done => true,
        }
    }

    /// Of bytes that it cannot do without and that have not arrived.
    pub fn urgency(&self, span: Span) -> Option<Urgency> {
        let state = self.state.lock();
        let needs = |dep: &Dep| {
            dep.is_missing() && matches!(dep, Dep::Bytes { span: other, .. } if *other == span)
        };
        state.urgency.filter(|_| state.inputs.iter().any(needs))
    }

    pub fn value(&self) -> VortexResult<&Value> {
        match self.outcome.get() {
            Some(Ok(value)) => Ok(value),
            Some(Err(error)) => Err(error.clone()),
            None => vortex_bail!("internal: value used before it was resolved"),
        }
    }

    pub fn typed<T: Send + Sync + 'static>(&self) -> VortexResult<Arc<T>> {
        Arc::clone(self.value()?)
            .downcast()
            .map_err(|_| vortex_err!("a cell holds another type than its handle"))
    }

    pub fn weight(&self) -> usize {
        self.weight.load(Relaxed)
    }
    /// By anybody but the list of kept cells, so that it would stay in memory without that.
    fn is_used(self: &Arc<Self>) -> bool {
        Arc::strong_count(self) > 1
            || matches!(self.outcome.get(), Some(Ok(value)) if Arc::strong_count(value) > 1)
    }
    pub fn is_claimed(&self) -> bool {
        self.claimed.load(Relaxed)
    }
    pub fn claim(&self) {
        self.claimed.store(true, Relaxed)
    }
    /// What asking for it would add to what is reserved.
    pub fn unreserved(&self) -> usize {
        if self.reserved.load(Relaxed) {
            0
        } else {
            self.weight()
        }
    }

    fn reserve(&self, tally: &mut Tally) {
        if !self.reserved.swap(true, Relaxed) {
            tally.reserved += self.weight() as isize;
        }
    }

    /// Follows a change of what a cell is to be made from, which counts whether it is here or on its way.
    fn charge(&self, state: &State, tally: &mut Tally) {
        self.weigh(
            state
                .inputs
                .iter()
                .chain(&state.likely)
                .map(Dep::used)
                .sum(),
            tally,
        );
    }

    fn weigh(&self, weight: usize, tally: &mut Tally) {
        self.reserve(tally);
        tally.reserved += weight as isize - self.weight.swap(weight, Relaxed) as isize;
    }

    /// The slot can finish between being pinned and taking its lock here.
    pub fn issued(&self, span: Span) -> bool {
        let mut state = self.state.lock();
        state.flying += span.len as usize;
        let late = matches!(state.phase, Phase::Done | Phase::Idle);
        if late {
            let bytes = span.len as isize;
            self.reads.count(Tally {
                live: bytes,
                reserved: bytes,
                ..Default::default()
            });
        }
        late
    }

    /// A read that [`Self::issued`] told of was not done. True if the bytes have to be queued again.
    pub fn back(&self, span: Span, late: bool, tally: &mut Tally) -> bool {
        let mut state = self.state.lock();
        state.flying -= span.len as usize;
        let waits =
            state.inputs.iter().chain(&state.likely).any(
                |dep| matches!(dep, Dep::Bytes { span: other, here: None, .. } if *other == span),
            );
        if late || !waits {
            tally.live -= span.len as isize;
            tally.reserved -= span.len as isize;
        }
        if !waits {
            tally.gone -= 1
        }
        waits
    }

    /// Takes in bytes that it asked for, and wakes its waiters if they were the last.
    pub fn deliver(
        self: &Arc<Self>,
        span: Span,
        bytes: VortexResult<ByteBuffer>,
        tally: &mut Tally,
    ) {
        let mut guard = self.state.lock();
        let state = &mut *guard;
        state.flying -= span.len as usize;
        let (inputs, asked) = (
            state.inputs.len(),
            state.inputs.iter_mut().chain(&mut state.likely),
        );
        let place = asked.enumerate().find_map(|(i, dep)| match dep {
            Dep::Bytes {
                span: other,
                here,
                suffix,
            } if *other == span && here.is_none() => Some((i, here, suffix)),
            _ => None,
        });
        let Some((i, here, suffix)) = place else {
            tally.live -= span.len as isize;
            tally.reserved -= span.len as isize;
            tally.gone -= 1;
            tally.wasted += if bytes.is_ok() { span.len as usize } else { 0 };
            return;
        };
        // Restore the logical input once, including for any later restart.
        let bytes = bytes.map(|prefix| match suffix.take() {
            Some(tail) => {
                // The joined buffer owns a copy of the previously borrowed suffix.
                tally.live += tail.len() as isize;
                ByteBuffer::from([prefix.as_slice(), tail.as_slice()].concat())
            }
            None => prefix,
        });
        if i >= inputs {
            // What was only likely may have failed. It is read again if it is needed.
            if bytes.is_ok() {
                *here = Some(bytes);
                if matches!(self.source, Source::Cell(_)) {
                    self.reads.keep(self);
                }
            } else {
                tally.live -= state.likely.swap_remove(i - inputs).bytes() as isize
            }
            state.recount(tally);
            self.charge(state, tally);
            return;
        }
        if let (Source::Cell(_), Err(error)) = (&self.source, &bytes) {
            // At once, so that whoever asks from now on does not get this slot.
            let _ = self.outcome.set(Err(error.clone()));
            state.phase = Phase::Done;
            *here = Some(bytes);
            state.release(true);
            let gone = state.clear(false, tally);
            self.charge(state, tally);
            drop(guard);
            drop(gone);
            self.reads.forget(self);
            return;
        }
        let failed = bytes.is_err() && state.insisted;
        *here = Some(bytes);
        self.charge(state, tally);
        if matches!(self.source, Source::Cell(_)) {
            self.reads.keep(self);
        }
        if state.is_missing() && !failed {
            return;
        }
        state.release(failed);
        if matches!(self.source, Source::Cell(_)) {
            // Kept for whoever asks next, even if nobody gets to parse it, so it is no batch's runway.
            state.urgency = None;
            state.recount(tally);
        }
    }

    /// Publishes a step of the claimed slot, and wakes who waits for that.
    fn settle(self: &Arc<Self>, step: VortexResult<Step<Value>>, sweep: &mut Sweep) {
        let mut state = self.state.lock();
        let outcome = match step {
            Ok(Step::More(needs)) if needs.is_empty() => {
                Err(vortex_err!("a parser asked for more and named nothing"))
            }
            Ok(Step::More(needs)) => {
                state.phase = Phase::Wanted;
                state.insisted = state.is_required();
                for need in &needs {
                    let known = state.likely.iter().position(
                        |dep| matches!(need, Need::Bytes(span) if dep.request() == Some(*span)),
                    );
                    let dep = match known {
                        Some(i) => {
                            let dep = state.likely.swap_remove(i);
                            if let (
                                Dep::Bytes {
                                    span, here: None, ..
                                },
                                Some(urgency),
                            ) = (&dep, state.urgency)
                            {
                                sweep.raised.push((*span, urgency));
                            }
                            dep
                        }
                        None => sweep.dep(self, need, state.urgency, &state.inputs),
                    };
                    state.inputs.push(dep);
                }
                state.recount(&mut sweep.tally);
                self.charge(&state, &mut sweep.tally);
                state.waiters.clear();
                return;
            }
            Ok(Step::Ready(value, weight)) => Ok((value, weight)),
            Err(error) => Err(error),
        };
        let weight = outcome.as_ref().ok().map(|(_, weight)| *weight);
        // A parser can return its input directly. A transformed buffer of
        // the same size must never be lent as the original file bytes.
        if let (Source::Cell(cell), Ok((value, _))) = (&self.source, &outcome)
            && let Some(bytes) = value.downcast_ref::<ByteBuffer>()
            && let [Need::Bytes(span)] = cell.inputs()
            && let [
                Dep::Bytes {
                    here: Some(Ok(input)),
                    suffix: None,
                    ..
                },
            ] = state.inputs.as_slice()
            && bytes.as_ptr() == input.as_ptr()
            && bytes.len() == input.len()
        {
            self.reads.retain(
                cell,
                Retained {
                    object: span.object,
                    offset: span.offset,
                    bytes: bytes.clone(),
                },
            );
        }
        let _ = self.outcome.set(outcome.map(|(value, _)| value));
        state.phase = Phase::Done;
        state.release(weight.is_none());
        sweep.used += if weight.is_some() {
            state.inputs.iter().map(Dep::used).sum::<usize>()
        } else {
            0
        };
        let gone = state.clear(weight.is_some(), &mut sweep.tally);
        // What the value still refers to stays in memory with it, and counted.
        let (used, gone): (Deps, Deps) = gone
            .0
            .into_iter()
            .chain(gone.1)
            .partition(|dep| weight.is_some() && dep.is_aliased());
        state.inputs = used;
        drop(state);
        drop(gone);
        self.weigh(weight.unwrap_or_default(), &mut sweep.tally);
        if let Some(weight) = weight {
            sweep.tally.live += weight as isize;
            sweep.made += weight;
        }
        if matches!(self.source, Source::Cell(_)) {
            if weight.is_some() {
                self.reads.keep(self)
            } else {
                self.reads.forget(self);
            }
        }
    }

    /// Takes back what it was counted for.
    fn discharge(&mut self, tally: &mut Tally) {
        let reserved = self.reserved.swap(false, Relaxed);
        if reserved {
            let weight = self.weight() as isize;
            tally.reserved -= weight;
            tally.live -= if matches!(self.outcome.get(), Some(Ok(_))) {
                weight
            } else {
                0
            };
        }
        let state = self.state.get_mut();
        state.waiters.clear();
        if reserved && state.phase == Phase::Idle {
            tally.live -= state.inputs.iter().map(Dep::used).sum::<usize>() as isize;
        }
        drop(state.abandon(tally));
    }

    /// Lets go of what a value that nobody waits for any more was to be made from. Values that need each
    /// other would otherwise stay for ever.
    pub fn abandon(&self) {
        let mut tally = Tally::default();
        let mut state = self.state.lock();
        let gone = state.abandon(&mut tally);
        if !self.is_done() {
            self.charge(&state, &mut tally)
        }
        drop(state);
        drop(gone);
        self.reads.count(tally);
    }

    /// Lets go of many at once.
    pub fn release(slots: impl Iterator<Item = Request>) {
        let mut tally = Tally::default();
        let mut reads = None;
        for mut request in slots {
            let Some(slot) = Arc::get_mut(&mut request.0) else {
                continue;
            };
            slot.discharge(&mut tally);
            reads.get_or_insert_with(|| Arc::clone(&slot.reads));
        }
        if let Some(reads) = reads {
            reads.count(tally);
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Source::Cell(cell) = &self.source {
            if let Some(index) = self.reads.retained.get()
                && let Some(Ok(value)) = self.outcome.get()
            {
                let object = match cell.inputs() {
                    [Need::Bytes(span)] if value.is::<ByteBuffer>() => Some(span.object),
                    _ => value.downcast_ref::<Retained>().map(|range| range.object),
                };
                if let Some(object) = object {
                    let mut ranges = index.lock();
                    if let Some(list) = ranges.get_mut(&object) {
                        if let Some(i) = list.iter().position(|(owner, _)| *owner == address(cell))
                        {
                            list.swap_remove(i);
                        }
                        if list.is_empty() {
                            ranges.remove(&object);
                        }
                    }
                }
            }
            let mut cells = self.reads.cells.lock();
            // Another slot may have taken over, after a failure or at the same address.
            if cells
                .slots
                .get(&address(cell))
                .is_some_and(|slot| slot.strong_count() == 0)
            {
                cells.slots.remove(&address(cell));
            }
        }
        let mut tally = Tally::default();
        self.discharge(&mut tally);
        self.reads.count(tally);
    }
}

impl Source {
    pub fn leaf(&self) -> Option<&Leaf> {
        match self {
            Source::Leaf { node, .. } => match node.shape() {
                Shape::Leaf(leaf) => Some(leaf),
                _ => None,
            },
            Source::Cell(_) => None,
        }
    }
    /// What it needs, and what it will probably need next.
    fn needs(&self) -> (&[Need], &[Need]) {
        match self {
            Source::Cell(cell) => (cell.inputs(), cell.likely()),
            Source::Leaf { .. } => self
                .leaf()
                .map_or((&[], &[]), |leaf| (&leaf.inputs, &leaf.likely)),
        }
    }
    fn run(&self, inputs: &Inputs, session: Option<&VortexSession>) -> VortexResult<Step<Value>> {
        #[cfg(feature = "counters")]
        crate::counters::recipe();
        #[cfg(feature = "counters")]
        let _sample = crate::counters::sample(crate::counters::Phase::Open);
        match self {
            Source::Cell(cell) => {
                let mut step = cell.parse_in(inputs, session)?;
                if let Step::Ready(value, weight) = &mut step
                    && let Some(dict) = value.downcast_ref::<Dictionary>()
                {
                    *weight = weight.saturating_add(dict.string_view_reserve());
                }
                Ok(step)
            }
            Source::Leaf { .. } => {
                let leaf = self
                    .leaf()
                    .ok_or_else(|| vortex_err!("internal: not a leaf"))?;
                leaf.open(inputs)
            }
        }
    }
}

pub fn leaf_bytes(leaf: &Leaf) -> usize {
    leaf.inputs
        .iter()
        .map(|need| match need {
            Need::Bytes(span) => span.len as usize,
            Need::Value(_) => 0,
        })
        .sum()
}

/// A walk over slots and what they depend on. It only ever locks one slot at a time. What it finds
/// for the registry is handed over at the end.
pub struct Sweep<'a> {
    reads: &'a Arc<Reads>,
    /// What a round trip is worth in bytes.
    round_trip: usize,
    /// Subscribed to everything that is not here and that somebody else will bring.
    waiter: Option<Arc<Waiter>>,
    subscribed: bool,
    // Only cells can be dependencies. Distinct waiters each need a wake, and
    // a more urgent use must still promote the entire path.
    pending: FxHashSet<(usize, usize, Urgency, Until)>,
    asked: Vec<(Member, Urgency)>,
    raised: Vec<(Span, Urgency)>,
    run: Vec<Run>,
    tally: Tally,
    /// Bytes that went into values, and of these values.
    used: usize,
    made: usize,
}

/// The slots on the way to the one that is visited.
pub struct Above<'a> {
    slot: &'a Arc<Slot>,
    above: Option<&'a Above<'a>>,
}

impl Above<'_> {
    fn holds(&self, slot: &Arc<Slot>) -> bool {
        Arc::ptr_eq(self.slot, slot) || self.above.is_some_and(|above| above.holds(slot))
    }
}

impl<'a> Sweep<'a> {
    pub fn new(reads: &'a Arc<Reads>, round_trip: usize, waiter: Option<Arc<Waiter>>) -> Self {
        Self {
            reads,
            round_trip,
            waiter,
            subscribed: false,
            pending: FxHashSet::default(),
            asked: vec![],
            raised: vec![],
            run: vec![],
            tally: Tally::default(),
            used: 0,
            made: 0,
        }
    }

    /// Counts first, because what is registered may be gone again at once. Returns whether anything was
    /// queued.
    pub fn finish(&mut self) -> bool {
        self.reads.count(std::mem::take(&mut self.tally));
        self.reads.register(
            std::mem::take(&mut self.asked),
            std::mem::take(&mut self.raised),
        )
    }

    fn dep(
        &mut self,
        slot: &Arc<Slot>,
        need: &Need,
        urgency: Option<Urgency>,
        prior: &[Dep],
    ) -> Dep {
        match need {
            Need::Value(cell) => Dep::Slot(self.reads.cell(cell)),
            Need::Bytes(span) if span.len == 0 => Dep::Lent(ByteBuffer::empty()),
            Need::Bytes(span) => {
                if let Some(bytes) = self.reads.lend.as_ref().and_then(|lend| lend(*span)) {
                    self.tally.live += bytes.len() as isize;
                    return Dep::Lent(bytes);
                }
                let urgency = urgency.unwrap_or(Urgency {
                    class: Class::Speculative,
                    at: u64::MAX,
                });
                let suffix = prior
                    .iter()
                    .filter_map(|dep| match dep {
                        Dep::Bytes {
                            span: at,
                            here: Some(Ok(bytes)),
                            ..
                        } if at.object == span.object => span.suffix(at.offset, bytes),
                        _ => None,
                    })
                    .chain(self.reads.suffix(*span))
                    .max_by_key(|bytes| bytes.len());
                let mut span = *span;
                if let Some(bytes) = &suffix {
                    span.len -= bytes.len() as u32;
                    // A slice of an already charged input adds no bytes of its own.
                    if span.len == 0 {
                        return Dep::Bytes {
                            span,
                            suffix: None,
                            here: Some(Ok(bytes.clone())),
                        };
                    }
                }
                let member = Member {
                    span,
                    slot: Arc::downgrade(slot),
                };
                self.tally.live += span.len as isize;
                self.asked.push((member, urgency));
                Dep::Bytes {
                    span,
                    suffix: suffix.map(Box::new),
                    here: None,
                }
            }
        }
    }

    fn subscribe(&mut self, state: &mut State) {
        if let Some(waiter) = &self.waiter {
            state.waiters.retain(|event| !event.stale());
            state.waiters.push(waiter.subscribe());
            self.subscribed = true;
        }
    }

    /// Asks for what the slot still needs, and for what it will probably need next if that is worth a
    /// round trip. Then claims it if it can run, or subscribes to it. Returns whether it got as far as
    /// `until`.
    pub fn visit(
        &mut self,
        slot: &Arc<Slot>,
        urgency: Urgency,
        until: Until,
        above: Option<&Above>,
    ) -> bool {
        if slot.is_done() {
            return true;
        }
        if above.is_some_and(|above| above.holds(slot)) {
            return false;
        }
        if matches!(slot.source, Source::Cell(_)) {
            let waiter = self.waiter.as_ref().map_or(0, |w| Arc::as_ptr(w) as usize);
            let key = (Arc::as_ptr(slot) as usize, waiter, urgency, until);
            if !self.pending.insert(key) {
                return false;
            }
        }
        self.visit_once(slot, urgency, until, above)
    }

    fn visit_once(
        &mut self,
        slot: &Arc<Slot>,
        urgency: Urgency,
        until: Until,
        above: Option<&Above>,
    ) -> bool {
        let mut guard = slot.state.lock();
        let state = &mut *guard;
        if urgency.class == Class::Required
            && matches!(slot.source, Source::Cell(_))
            && let Some(waiter) = &self.waiter
        {
            state.failures.retain(|w| w.strong_count() > 0);
            state.failures.push(Arc::downgrade(waiter));
        }
        let mut likely: SmallVec<[Arc<Slot>; 1]> = SmallVec::new();
        match state.phase {
            Phase::Done => return true,
            // Whoever runs it has all that was asked for.
            Phase::Running
                if until == Until::Here && matches!(slot.source, Source::Leaf { .. }) =>
            {
                return true;
            }
            Phase::Running => {
                self.subscribe(state);
                return false;
            }
            Phase::Idle => {
                (state.phase, state.urgency) = (Phase::Wanted, Some(urgency));
                if matches!(slot.source, Source::Leaf { .. }) {
                    slot.reserve(&mut self.tally);
                }
                let (inputs, next) = slot.source.needs();
                // Unless all of them were lent.
                if state.inputs.is_empty() {
                    state.inputs = inputs
                        .iter()
                        .map(|need| self.dep(slot, need, Some(urgency), &[]))
                        .collect();
                }
                let early = Urgency {
                    class: Class::Speculative,
                    ..urgency
                };
                let (round_trip, reads) = (self.round_trip, self.reads);
                let worth = |need: &&Need| {
                    LIKELY * round_trip as f64
                        >= (1. - LIKELY) * reads.bytes(need, &mut Counted::default()) as f64
                };
                state.likely = next
                    .iter()
                    .filter(worth)
                    .map(|need| self.dep(slot, need, Some(early), &[]))
                    .collect();
                likely.extend(state.likely.iter().filter_map(|dep| match dep {
                    Dep::Slot(slot) => Some(Arc::clone(slot)),
                    _ => None,
                }));
            }
            Phase::Wanted if state.urgency.is_none_or(|before| urgency < before) => {
                state.urgency = Some(urgency);
                self.raised.extend(
                    state
                        .inputs
                        .iter()
                        .filter(|dep| dep.is_missing())
                        .filter_map(|dep| match dep {
                            Dep::Bytes { span, .. } => Some((*span, urgency)),
                            _ => None,
                        }),
                );
            }
            Phase::Wanted => {}
        }
        for dep in &mut state.inputs {
            if let Dep::Deferred(need) = dep {
                *dep = self.dep(slot, need, Some(urgency), &[]);
            }
        }
        if state.is_required() && !std::mem::replace(&mut state.insisted, true) {
            // What failed as an option.
            for dep in &mut state.inputs {
                let again = match dep {
                    Dep::Bytes {
                        here: Some(Err(_)), ..
                    } => Need::Bytes(dep.request().unwrap()),
                    Dep::Slot(slot)
                        if slot.is_failed()
                            && let Source::Cell(cell) = &slot.source =>
                    {
                        Need::Value(Arc::clone(cell))
                    }
                    _ => continue,
                };
                self.tally.live -= dep.bytes() as isize;
                *dep = self.dep(slot, &again, Some(urgency), &[]);
            }
        }
        state.recount(&mut self.tally);
        slot.charge(state, &mut self.tally);
        if let Some(error) = state.failure() {
            if until == Until::Asked {
                self.waiter.iter().for_each(Waiter::ready);
            } else {
                state.phase = Phase::Running;
                self.run.push(Run {
                    slot: Arc::clone(slot),
                    inputs: Err(error),
                });
            }
            return false;
        }
        let mut ready = !state.is_missing();
        if !ready {
            self.subscribe(state);
        }
        let values: SmallVec<[Arc<Slot>; 2]> = state
            .inputs
            .iter()
            .filter_map(|dep| match dep {
                Dep::Slot(slot) if !slot.is_done() => Some(Arc::clone(slot)),
                _ => None,
            })
            .collect();
        drop(guard);
        let above = Above { slot, above };
        if until != Until::Asked && values.iter().any(|value| above.holds(value)) {
            return self.reject(slot);
        }
        if !likely.is_empty() {
            let waiter = self.waiter.take();
            for value in likely {
                self.visit(
                    &value,
                    Urgency {
                        class: Class::Speculative,
                        ..urgency
                    },
                    Until::Asked,
                    Some(&above),
                );
            }
            self.waiter = waiter;
        }
        let deep = if until == Until::Asked {
            until
        } else {
            Until::Done
        };
        for value in values {
            ready &= self.visit(&value, urgency, deep, Some(&above));
        }
        ready
            && match until {
                Until::Asked => false,
                Until::Here if matches!(slot.source, Source::Leaf { .. }) => true,
                _ => self.claim(slot, urgency, until, above.above),
            }
    }

    /// Runs what was claimed, to be followed by [`Self::finish`]. False if nothing was.
    pub fn open(&mut self, session: Option<&VortexSession>, mut opened: impl FnMut(&Leaf)) -> bool {
        if self.run.is_empty() {
            return false;
        }
        self.pending.clear();
        for Run { slot, inputs } in std::mem::take(&mut self.run) {
            let step = inputs.and_then(|inputs| slot.source.run(&Inputs(&inputs), session));
            slot.settle(step, self);
            slot.source
                .leaf()
                .filter(|_| slot.is_done())
                .into_iter()
                .for_each(&mut opened);
        }
        true
    }

    /// Fails a slot that needs a value which needs its own, and with that lets go of the cycle.
    fn reject(&mut self, slot: &Arc<Slot>) -> bool {
        let mut state = slot.state.lock();
        if state.phase == Phase::Wanted {
            state.phase = Phase::Running;
            self.run.push(Run {
                slot: Arc::clone(slot),
                inputs: Err(vortex_err!("a cell needs its own value")),
            });
        }
        false
    }

    /// Everything it needs was here a moment ago. Returns whether somebody has been quicker still.
    fn claim(
        &mut self,
        slot: &Arc<Slot>,
        urgency: Urgency,
        until: Until,
        above: Option<&Above>,
    ) -> bool {
        let mut state = slot.state.lock();
        let is_resolved = |dep: &Dep| match dep {
            Dep::Slot(slot) => slot.is_done(),
            _ => true,
        };
        let inputs = match state.phase {
            Phase::Done => return true,
            // It has run since, and asked for another value.
            Phase::Wanted if !state.inputs.iter().all(is_resolved) => {
                drop(state);
                return self.visit_once(slot, urgency, until, above);
            }
            Phase::Wanted if !state.is_missing() => state
                .inputs
                .iter()
                .map(|dep| match dep {
                    Dep::Slot(slot) => slot.value().cloned().map(Input::Value),
                    Dep::Lent(bytes) => Ok(Input::Bytes(bytes.clone())),
                    Dep::Bytes {
                        here: Some(bytes), ..
                    } => bytes.clone().map(Input::Bytes),
                    Dep::Deferred(_) | Dep::Bytes { here: None, .. } => {
                        vortex_bail!("internal: bytes used before they arrived")
                    }
                })
                .collect(),
            _ => {
                self.subscribe(&mut state);
                return false;
            }
        };
        state.phase = Phase::Running;
        drop(state);
        self.run.push(Run {
            slot: Arc::clone(slot),
            inputs,
        });
        false
    }
}

impl Reads {
    // No reference to a slot or cell. Its last user removes the entry.
    fn retain(&self, cell: &Arc<dyn AnyCell>, range: Retained) {
        self.retained
            .get_or_init(Mutex::default)
            .lock()
            .entry(range.object)
            .or_default()
            .push((address(cell), range));
    }

    fn suffix(&self, span: Span) -> Option<ByteBuffer> {
        self.retained
            .get()?
            .lock()
            .get(&span.object)?
            .iter()
            .filter_map(|(_, range)| span.suffix(range.offset, &range.bytes))
            .max_by_key(|bytes| bytes.len())
    }

    pub fn cell(self: &Arc<Self>, cell: &Arc<dyn AnyCell>) -> Request {
        if let Some(value) = cell.ready() {
            if let Some(range) = value.downcast_ref::<Retained>() {
                self.retain(cell, range.clone());
            }
            let slot = Slot::new(self, Source::Cell(Arc::clone(cell)), 0);
            let _ = slot.outcome.set(Ok(value));
            return Request::new(slot);
        }
        // Outlives the lock.
        let mut failed = None;
        let mut cells = self.cells.lock();
        if let Some(slot) = cells.slots.get(&address(cell)).and_then(Weak::upgrade) {
            if !slot.is_failed() {
                slot.touched.store(true, Relaxed);
                return Request::new(slot);
            }
            // Whoever waited for it has been told. What failed as an option may be needed now.
            failed = Some(slot);
        }
        let slot = Slot::new(self, Source::Cell(Arc::clone(cell)), 0);
        cells.slots.insert(address(cell), Arc::downgrade(&slot));
        drop(cells);
        drop(failed);
        Request::new(slot)
    }

    /// The value, if it is here.
    pub fn value(&self, cell: &Arc<dyn AnyCell>) -> Option<Value> {
        let find = || {
            self.cells
                .lock()
                .slots
                .get(&address(cell))
                .and_then(Weak::upgrade)
        };
        cell.ready()
            .or_else(|| Some(Arc::clone(find()?.value().ok()?)))
    }

    /// A zero byte estimate alone cannot rule out a later Step::More.
    pub fn can_build(&self, cell: &Arc<dyn AnyCell>) -> bool {
        self.value(cell).is_some()
            || (cell.fixed_inputs()
                && cell.likely().is_empty()
                && cell
                    .inputs()
                    .iter()
                    .all(|n| matches!(n, Need::Value(c) if self.can_build(c))))
    }

    pub(crate) fn unread_len(&self, span: Span) -> u32 {
        span.len - self.suffix(span).map_or(0, |s| s.len() as u32)
    }

    fn bytes(&self, need: &Need, counted: &mut Counted) -> usize {
        match need {
            Need::Bytes(span) => self.unread_len(*span) as usize,
            Need::Value(cell) => self.unread(cell, counted),
        }
    }

    pub fn unread(&self, cell: &Arc<dyn AnyCell>, counted: &mut Counted) -> usize {
        if !first(counted, cell) {
            return 0;
        }
        if self.value(cell).is_some() {
            return 0;
        }
        cell.inputs()
            .iter()
            .map(|need| self.bytes(need, counted))
            .sum()
    }

    /// Asks for what the batches of a region need, and returns whether any of it has to be read. Waiters
    /// are subscribed to what their slots wait for.
    pub fn ask(self: &Arc<Self>, wave: Wave, round_trip: usize) -> bool {
        let mut sweep = Sweep::new(self, round_trip, None);
        for (slot, urgency, waiter) in wave.0 {
            sweep.waiter = waiter;
            sweep.visit(&slot, urgency, Until::Asked, None);
        }
        sweep.finish()
    }

    fn keep(&self, slot: &Arc<Slot>) {
        if !slot.held.load(Relaxed) && !slot.listed.swap(true, Relaxed) {
            let mut cells = self.cells.lock();
            if !cells.closed {
                cells.kept.push_back(Arc::clone(slot));
            }
        }
    }

    /// Failures are not kept.
    fn forget(&self, slot: &Arc<Slot>) {
        if slot.listed.load(Relaxed) {
            self.cells
                .lock()
                .kept
                .retain(|kept| !Arc::ptr_eq(kept, slot));
        }
    }

    /// Takes out the cells that have been out of use the longest, until what is reserved fits. Looks
    /// at some for every one that was `made`, to let go of those that no plan names any more. They count
    /// until they are dropped, which may take long or wait for the host, so not under the scan lock.
    #[must_use]
    pub fn trim(&self, limit: usize, made: usize) -> Vec<Arc<Slot>> {
        let mut gone = vec![];
        let mut excess = self.reserved().saturating_sub(limit);
        let looks = (2 * made).max(if excess > 0 { EVICT_LOOKS } else { 0 });
        if looks == 0 {
            return gone;
        }
        let mut cells = self.cells.lock();
        for _ in 0..cells.kept.len().min(looks) {
            let Some(slot) = cells.kept.pop_front() else {
                break;
            };
            // Its identity is its allocation, so nobody can ask for it again.
            let unknown =
                matches!(&slot.source, Source::Cell(cell) if Arc::strong_count(cell) == 1);
            if slot.is_used() || !unknown && (excess == 0 || slot.touched.swap(false, Relaxed)) {
                cells.kept.push_back(slot);
            } else {
                excess = excess.saturating_sub(slot.weight());
                gone.push(slot);
            }
        }
        gone
    }

    /// What `trim` would take out for `excess` bytes, now or when it has looked at them again.
    pub fn spare(&self, excess: usize) -> usize {
        if excess == 0 {
            return 0;
        }
        let cells = self.cells.lock();
        cells
            .kept
            .iter()
            .take(EVICT_LOOKS)
            .filter(|slot| !slot.is_used())
            .map(|slot| slot.weight())
            .sum()
    }
}

impl Shared {
    /// Takes the slots as far as possible without waiting. `Ready` slots may have failed.
    pub fn drive<'a>(
        &self,
        slots: impl Iterator<Item = (&'a Arc<Slot>, Class)> + Clone,
        at: u64,
        until: Until,
    ) -> VortexResult<Drive> {
        if slots.clone().all(|(slot, _)| slot.is_done()) {
            return Ok(Drive::Ready);
        }
        let first = until == Until::First;
        let mut waiter = None;
        loop {
            let mut sweep = Sweep::new(&self.reads, self.round_trip_bytes(), waiter.take());
            let mut ready = true;
            for (slot, class) in slots.clone() {
                ready &= sweep.visit(slot, Urgency { class, at }, until, None);
            }
            self.finish_sweep(&mut sweep);
            if ready {
                return Ok(Drive::Ready);
            }
            let (mut leaves, runs) = (0, sweep.run.len());
            if !sweep.open(Some(&self.session), |leaf| {
                leaves += 1;
                self.note_opened(leaf)
            }) {
                // Another worker may have finished a source while we subscribed to the rest.
                if first && slots.clone().any(|(slot, _)| slot.is_done()) {
                    return Ok(Drive::Ready);
                }
                match sweep.waiter {
                    Some(waiter) if sweep.subscribed => {
                        let failure = slots
                            .clone()
                            .filter(|(_, class)| *class == Class::Required)
                            .find_map(|(slot, _)| slot.failure());
                        return failure.map_or(Ok(Drive::Wait(waiter)), Err);
                    }
                    Some(_) => vortex_bail!("a cell needs its own value"),
                    // Look again, and wait for whatever is still missing.
                    None => {
                        waiter = Some(if first {
                            Waiter::first(at, &self.reads)
                        } else {
                            Waiter::new(at, &self.reads)
                        })
                    }
                }
                continue;
            }
            self.leaves_opened.fetch_add(leaves, Relaxed);
            self.finish_sweep(&mut sweep);
            drop(self.reads.trim(self.memory, runs - leaves as usize));
            self.ready_woken();
        }
    }

    fn finish_sweep(&self, sweep: &mut Sweep) {
        if sweep.used > 0 {
            self.consumed
                .fetch_add(std::mem::take(&mut sweep.used) as u64, Relaxed);
            self.produced
                .fetch_add(std::mem::take(&mut sweep.made) as u64, Relaxed);
        }
        if sweep.finish() {
            self.notify();
        }
    }
}
