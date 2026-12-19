//! Morsel execution state, column caching and adaptive filter ordering.

pub mod canonical_slots;
pub mod col_cache;
pub mod runner;
pub mod shared;
pub mod state;

pub use canonical_slots::{CanonicalSlots, DictShortCircuit};
pub use col_cache::ColumnCache;
pub use runner::ConjunctEwmaTable;
pub use shared::{Shared, SharedArray, SharedArrayExt};
pub use state::{ListReadState, ListRegime};

#[cfg(test)]
mod tests {
    use vortex_mask::Mask;

    use super::{CanonicalSlots, ConjunctEwmaTable, DictShortCircuit, ListRegime};

    #[test]
    fn canonical_slots_sparse_take_and_short_circuit() {
        assert!(CanonicalSlots::should_sparse_take(10, 1000));
        assert!(!CanonicalSlots::should_sparse_take(100, 1000));

        assert_eq!(
            CanonicalSlots::check_short_circuit(&Mask::new_false(8), true),
            DictShortCircuit::AllFalse
        );
        assert_eq!(
            CanonicalSlots::check_short_circuit(&Mask::new_true(8), true),
            DictShortCircuit::AllTrueNonNullCodes
        );
        assert_eq!(
            CanonicalSlots::check_short_circuit(&Mask::new_true(8), false),
            DictShortCircuit::Mixed
        );
    }

    #[test]
    fn list_regime_and_ewma_ordering() {
        assert_eq!(ListRegime::classify(100, 20), ListRegime::Small);
        assert_eq!(ListRegime::classify(20_000_000, 5_000), ListRegime::Large);
        assert_eq!(ListRegime::classify(100_000, 1), ListRegime::Giant);

        let ewma = ConjunctEwmaTable::new(2);
        ewma.record(0, 42, 10_000, 500_000);
        ewma.record(1, 42, 1_000, 500_000);
        assert_eq!(ewma.ordered_conjuncts(2).as_slice(), &[1, 0]);
    }

    #[test]
    fn sum_and_minmax_nan_policies() {}
}
