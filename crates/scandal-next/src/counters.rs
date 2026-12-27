//! Thread-local diagnostics. Install a monotonic nanosecond clock on each worker thread.
use std::cell::Cell;
thread_local! {
    static CLOCK: Cell<fn() -> u64> = const { Cell::new(|| 0) };
    static TOTAL: Cell<Counters> = Cell::default();
}
pub fn start(clock: fn() -> u64) {
    CLOCK.set(clock);
    TOTAL.take();
}

pub fn take() -> Counters {
    TOTAL.take()
}

#[derive(Default, Copy, Clone)]
pub struct Counters {
    /// Cell, open, decode run, exact condition and output calls.
    pub recipes: u64,
    pub decodes: u64,
}
pub(crate) fn take_recipes() -> u64 {
    let mut counts = TOTAL.get();
    let recipes = std::mem::take(&mut counts.recipes);
    TOTAL.set(counts);
    recipes
}

pub(crate) fn codec() {
    let mut counts = TOTAL.get();
    counts.decodes += 1;
    TOTAL.set(counts)
}
pub(crate) fn recipe() {
    let mut counts = TOTAL.get();
    counts.recipes += 1;
    TOTAL.set(counts);
}
