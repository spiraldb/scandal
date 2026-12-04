//! Driver 3 (`Merge`): Sans-IO $K$-way LSM compaction / Merge-on-Read (`Merge`, `MergeProgress`, `MergeState`, `MergeStats`, `CombineMode`).

pub(crate) mod cluster;
pub(crate) mod combine;
pub mod driver;
pub mod key;
pub(crate) mod plan_io;
pub(crate) mod slice_merger;
pub mod state;

pub use driver::Merge;
#[cfg(feature = "vortex")]
pub use driver::VortexMergeRun;
pub use key::MergeKey;
pub use state::{CombineMode, MergeProgress, MergeState, MergeStats};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::dtype::{DType, Nullability, PType};

    use crate::kernel::{MergePolicy, ZoneKeySpan};
    use crate::plan::{Plan, RowSpace};

    use super::{Merge, MergeProgress};

    #[test]
    fn merge_emits_passthrough_in_sorted_order_and_merges_overlapping_runs() {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let p0 = Arc::new(Plan::Concat {
            row_count: 100,
            row_space: RowSpace::Dense,
            dtype: dtype.clone(),
            children: Vec::new(),
        });
        let p1 = Arc::new(Plan::Concat {
            row_count: 100,
            row_space: RowSpace::Dense,
            dtype,
            children: Vec::new(),
        });
        let mut merge =
            Merge::new(vec![p0.clone(), p1.clone()], MergePolicy::KeepAll).with_zones(vec![
                (
                    1,
                    0..100,
                    ZoneKeySpan::Bounded {
                        min: 200,
                        max: 299,
                        has_nulls: false,
                    },
                ),
                (
                    0,
                    0..100,
                    ZoneKeySpan::Bounded {
                        min: 0,
                        max: 99,
                        has_nulls: false,
                    },
                ),
            ]);

        // Must emit source 0 [0..99] BEFORE source 1 [200..299]!
        assert!(matches!(
            merge.step(),
            MergeProgress::PassthroughZone { source_idx: 0, .. }
        ));
        assert!(matches!(
            merge.step(),
            MergeProgress::PassthroughZone { source_idx: 1, .. }
        ));
        assert!(matches!(merge.step(), MergeProgress::Done));

        // Overlapping KeepAll vs LastWriteWins
        let mut ctx = vortex_array::ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let mut keep_all = Merge::new(vec![p0.clone(), p1.clone()], MergePolicy::KeepAll)
            .with_overlapping_runs(vec![vec![1, 3, 5], vec![2, 3, 4]]);
        match keep_all.step() {
            MergeProgress::Batch(arr) => {
                let prim = arr
                    .execute::<vortex_array::arrays::PrimitiveArray>(&mut ctx)
                    .unwrap_or_else(|_| {
                        vortex_array::arrays::PrimitiveArray::from_iter(Vec::<i64>::new())
                    });
                assert_eq!(prim.as_slice::<i64>(), &[1, 2, 3, 3, 4, 5]);
            }
            _ => unreachable!(),
        }

        let mut lww = Merge::new(vec![p0, p1], MergePolicy::LastWriteWins)
            .with_overlapping_runs(vec![vec![1, 3, 5], vec![2, 3, 4]]);
        match lww.step() {
            MergeProgress::Batch(arr) => {
                let prim = arr
                    .execute::<vortex_array::arrays::PrimitiveArray>(&mut ctx)
                    .unwrap_or_else(|_| {
                        vortex_array::arrays::PrimitiveArray::from_iter(Vec::<i64>::new())
                    });
                assert_eq!(prim.as_slice::<i64>(), &[1, 2, 3, 4, 5]);
            }
            _ => unreachable!(),
        }
    }
}
