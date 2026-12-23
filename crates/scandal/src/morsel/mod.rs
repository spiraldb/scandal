//! Morsel execution state, column caching and adaptive filter ordering.

pub mod canonical_slots;
pub mod col_cache;
pub mod runner;
pub mod shared;

pub use canonical_slots::CanonicalSlots;
pub use col_cache::ColumnCache;
pub use runner::ConjunctEwmaTable;
pub use shared::{Shared, SharedArray, SharedArrayExt};

#[cfg(test)]
mod tests {
    use super::ConjunctEwmaTable;

    #[test]
    fn ewma_ordering() {
        let ewma = ConjunctEwmaTable::new(2);
        ewma.record(0, 42, 10_000, 500_000);
        ewma.record(1, 42, 1_000, 500_000);
        assert_eq!(ewma.ordered_conjuncts(2).as_slice(), &[1, 0]);
    }
}
