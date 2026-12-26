//! Per-frontier-call counts. The host may supply an allocation count.
use std::cell::{Cell, RefCell};
use scandal::kernel::row_set::SET_OPS;

thread_local! {
    static LOG: RefCell<Vec<Turn>> = const { RefCell::new(Vec::new()) };
    static CURRENT: Cell<Turn> = Cell::default();
    pub static ALLOCS: Cell<usize> = const { Cell::new(0) };
}

#[derive(Default, Clone, Copy, Debug)]
pub struct Turn {
    pub leaves: usize,
    pub splits: usize,
    pub interns: usize,
    pub choices: usize,
    pub selection_clones: usize,
    pub lookups: usize,
    pub values: usize,
    pub offers: usize,
    pub visits: usize,
    pub relevance: usize,
    pub unpaid: usize,
    pub guard_checks: usize,
    pub generic_comparisons: usize,
    pub rank_indexes: usize,
    pub prices: usize,
    /// Spans a decision gathers into sets of inputs.
    pub gathered: usize,
    pub sets: usize,
    pub allocations: usize,
    pub evals: usize,
    pub emits: usize,
}

pub fn take() -> Vec<Turn> { LOG.take() }

pub(crate) fn count(f: impl FnOnce(&mut Turn)) {
    let mut turn = CURRENT.get();
    f(&mut turn);
    CURRENT.set(turn);
}

pub(super) fn begin() -> Turn {
    CURRENT.take();
    Turn { sets: SET_OPS.get(), allocations: ALLOCS.get(), ..Turn::default() }
}

impl Drop for Record {
    fn drop(&mut self) {
        let mut turn = CURRENT.take();
        turn.sets = SET_OPS.get() - self.0.sets;
        turn.allocations = ALLOCS.get() - self.0.allocations;
        LOG.with_borrow_mut(|log| log.push(turn));
    }
}

pub(super) struct Record(pub Turn);

#[cfg(test)]
pub(crate) fn measured() -> Turn { CURRENT.take() }
