//! Thread-local codec calls since the last sample.
use std::cell::Cell;

thread_local! {
    static TOTAL: Cell<Counters> = Cell::default();
}

pub fn take() -> Counters {
    TOTAL.take()
}

#[derive(Default, Copy, Clone)]
pub struct Counters {
    pub decodes: u64,
}

pub(crate) fn codec() {
    let mut counts = TOTAL.get();
    counts.decodes += 1;
    TOTAL.set(counts)
}
