//! Thread-local diagnostics. Install a monotonic nanosecond clock on each worker thread.
use std::cell::Cell;
use std::ops::{Deref, DerefMut};

use crate::sync::{Mutex, MutexGuard, Operation};

thread_local! {
    static CLOCK: Cell<fn() -> u64> = const { Cell::new(|| 0) };
    static TOTAL: Cell<Counters> = Cell::default();
    static WHY: Cell<&'static str> = const { Cell::new("") };
}

/// Why the last idle step of this thread had nothing.
pub fn why() -> &'static str { WHY.get() }

/// Visits so far of any thread to a lock that workers share.
pub fn visits() -> u64 { scandal_next_core::visits::total() }
pub(crate) fn because(reason: &'static str) { WHY.set(reason) }

pub fn start(clock: fn() -> u64) {
    CLOCK.set(clock);
    TOTAL.take();
}

pub fn take() -> Counters { TOTAL.take() }

#[derive(Default, Copy, Clone)]
pub struct Counters {
    /// Cell, open, decode run, exact condition and output calls.
    pub recipes: u64,
    pub decodes: u64,
    pub evaluations: u64,
    /// Pressure cuts at common ends and inside runs.
    pub divisions: [u64;2],
    /// Exclusive worker time by Phase. Zero when the host supplies no clock.
    pub ns: [u64; 5],
    /// Scan, register, issue, complete, other registry. Calls, wait ns, hold ns.
    pub locks: [[u64; 3]; 5],
    /// No frontier, required bytes, grants, limit, memory, ready queue, admitted.
    pub decisions: [u64; 7],
    /// Idle calls and sums of ready depth, frontier depth and active explorers at idle.
    pub idle: [u64; 4],
}

impl Counters {
    pub fn merge(&mut self, other: Self) {
        self.recipes += other.recipes;
        self.decodes += other.decodes;
        self.evaluations += other.evaluations;
        for (a,b) in self.divisions.iter_mut().zip(other.divisions) { *a += b; }
        for (a,b) in self.ns.iter_mut().zip(other.ns) { *a += b; }
        for (a, b) in self.locks.iter_mut().flatten().chain(&mut self.decisions).chain(&mut self.idle)
            .zip(other.locks.into_iter().flatten().chain(other.decisions).chain(other.idle)) {
            *a += b;
        }
    }
}

pub(crate) fn take_recipes() -> u64 {
    let mut counts = TOTAL.get();
    let recipes = std::mem::take(&mut counts.recipes);
    TOTAL.set(counts);
    recipes
}

#[derive(Clone, Copy)]
pub enum Phase { Open, Decode, Filter, Emit, Plan }

pub(crate) struct Sample(Phase, u64, u64);

pub(crate) fn sample(phase: Phase) -> Sample {
    let counts = TOTAL.get();
    Sample(phase, CLOCK.get()(), counts.ns.iter().sum())
}

impl Drop for Sample {
    fn drop(&mut self) {
        let mut counts = TOTAL.get();
        let nested = counts.ns.iter().sum::<u64>() - self.2;
        counts.ns[self.0 as usize] += (CLOCK.get()() - self.1).saturating_sub(nested);
        TOTAL.set(counts);
    }
}

pub(crate) fn codec() -> Sample {
    let mut counts = TOTAL.get();
    counts.decodes += 1;
    TOTAL.set(counts);
    sample(Phase::Decode)
}

pub(crate) fn evaluation() {
    let mut counts = TOTAL.get();
    counts.evaluations += 1;
    TOTAL.set(counts);
}

pub(crate) fn division(interior:bool) {
    let mut counts = TOTAL.get();
    counts.divisions[usize::from(interior)] += 1;
    TOTAL.set(counts);
}

pub(crate) fn recipe() {
    let mut counts = TOTAL.get();
    counts.recipes += 1;
    TOTAL.set(counts);
}

pub(crate) fn decision(reason: usize) {
    let mut counts = TOTAL.get();
    counts.decisions[reason] += 1;
    because(["frontier", "required", "grants", "limit", "memory", "ready", "admitted"][reason]);
    TOTAL.set(counts);
}

pub(crate) fn idle(ready: usize, frontier: usize, explorers: usize) {
    let mut counts = TOTAL.get();
    for (sum, n) in counts.idle.iter_mut().zip([1, ready, frontier, explorers]) {
        *sum += n as u64;
    }
    TOTAL.set(counts);
}

pub(crate) struct Guard<'a, T> {
    guard: MutexGuard<'a, T>,
    op: Operation,
    before: u64,
    acquired: u64,
}

pub(crate) fn lock<T>(mutex: &Mutex<T>, op: Operation) -> Guard<'_, T> {
    let before = CLOCK.get()();
    scandal_next_core::visits::one();
    let guard = mutex.lock();
    Guard { guard, op, before, acquired: CLOCK.get()() }
}

pub(crate) fn try_lock<T>(mutex: &Mutex<T>, op: Operation) -> Option<Guard<'_, T>> {
    let guard = mutex.try_lock()?;
    scandal_next_core::visits::one();
    let now = CLOCK.get()();
    Some(Guard { guard, op, before: now, acquired: now })
}

impl<T> Deref for Guard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T { &self.guard }
}

impl<T> DerefMut for Guard<'_, T> {
    fn deref_mut(&mut self) -> &mut T { &mut self.guard }
}

impl<T> Drop for Guard<'_, T> {
    fn drop(&mut self) {
        let end = CLOCK.get()();
        let mut counts = TOTAL.get();
        let [calls, wait, hold] = &mut counts.locks[self.op as usize];
        *calls += 1;
        *wait += self.acquired - self.before;
        *hold += end - self.acquired;
        TOTAL.set(counts);
    }
}
