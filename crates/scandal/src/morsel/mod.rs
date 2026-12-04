//! Morsel execution core (`MorselRunner`, `CanonicalSlots`, `ColumnCache`, `Chunking`, `ListPack`, `Agg`).

pub mod agg;
pub mod canonical_slots;
pub mod chunking;
pub mod col_cache;
pub mod list_pack;
pub mod runner;
pub mod state;

pub use agg::{
    DictHistogram, FirstLastAccumulator, GroupByKeyNormalizer, MinMaxAccumulator, SumAccumulator,
    SumResult,
};
pub use canonical_slots::{CanonicalSlots, DictShortCircuit};
pub use chunking::ChunkPlanner;
pub use col_cache::ColumnCache;
pub use list_pack::ListPack;
pub use runner::{ConjunctEwmaTable, MorselRunner};
pub use state::{ListReadState, ListRegime, MorselState};

#[cfg(test)]
mod tests {
    use vortex_mask::Mask;

    use crate::compile::{AggFloatOrder, SumEmpty, SumNanPolicy, SumOverflow};
    use crate::plan::Chunking;

    use super::{
        CanonicalSlots, ChunkPlanner, ConjunctEwmaTable, DictHistogram, DictShortCircuit,
        ListRegime, MinMaxAccumulator, SumAccumulator,
    };

    #[test]
    fn chunk_planner_aligned_unions_cuts_and_caps_giant_runs() {
        let c0 = [100_usize, 500];
        let c1 = [250_usize];
        let ranges = ChunkPlanner::plan_ranges(
            1000,
            &[&c0, &c1],
            Chunking::Aligned { max_rows: 200 },
        );
        // Cuts at 0, 100, 250, 500, 1000; capped at 200 ->
        // [0..100, 100..250, 250..450, 450..500, 500..700, 700..900, 900..1000]
        assert_eq!(
            ranges,
            vec![
                0..100,
                100..250,
                250..450,
                450..500,
                500..700,
                700..900,
                900..1000
            ]
        );
    }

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

        let ewma = ConjunctEwmaTable::new();
        ewma.record(0, 42, 10_000, 500_000);
        ewma.record(1, 42, 1_000, 500_000);
        assert_eq!(ewma.ordered_conjuncts(2, 42), vec![1, 0]);
    }

    #[test]
    fn sum_and_minmax_nan_policies() {
        let mut sum = SumAccumulator::new(
            SumOverflow::Checked,
            SumEmpty::Null,
            SumNanPolicy::Skip,
            false,
        );
        sum.push_f64(f64::NAN);
        sum.push_f64(3.5);
        assert_eq!(sum.finish_f64(), Some(3.5));

        let mut min = MinMaxAccumulator::new(true, AggFloatOrder::TotalOrderNaNHigh);
        min.push_f64(0.0);
        min.push_f64(-0.0);
        assert!(min.finish().is_some_and(f64::is_sign_negative));

        let mut hist = DictHistogram::new(3);
        hist.record(Some(1));
        hist.record(None);
        assert_eq!(hist.counts(), &[0, 1, 0]);
        assert_eq!(hist.null_count(), 1);
    }
}
