//! Thread-local diagnostics. Install a monotonic nanosecond clock on each worker thread.
use std::cell::Cell;
use std::ops::{Deref, DerefMut};

use crate::sync::{Mutex, MutexGuard, Operation};

thread_local! {
    static CLOCK: Cell<fn() -> u64> = const { Cell::new(|| 0) };
    static TOTAL: Cell<Counters> = Cell::default();
}

pub fn start(clock: fn() -> u64) {
    CLOCK.set(clock);
    TOTAL.take();
}

pub fn take() -> Counters { TOTAL.take() }

#[derive(Default, Copy, Clone)]
pub struct Counters {
    /// Cell, open, decode run, exact condition and output calls.
    pub recipes: u64,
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

pub(crate) fn recipe() {
    let mut counts = TOTAL.get();
    counts.recipes += 1;
    TOTAL.set(counts);
}

pub(crate) fn decision(reason: usize) {
    let mut counts = TOTAL.get();
    counts.decisions[reason] += 1;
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
    let guard = mutex.lock();
    Guard { guard, op, before, acquired: CLOCK.get()() }
}

pub(crate) fn try_lock<T>(mutex: &Mutex<T>, op: Operation) -> Option<Guard<'_, T>> {
    let guard = mutex.try_lock()?;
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
