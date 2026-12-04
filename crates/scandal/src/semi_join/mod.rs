//! Driver 2 (`SemiJoin`): `KeyStream`, `FileCursor`, `SemiJoinState`, `ProbeProgress`.

pub mod driver;
pub mod file_cursor;
pub mod key_stream;
pub mod state;
#[cfg(feature = "vortex")]
pub mod vortex_zones;

pub use driver::SemiJoin;
pub use file_cursor::{FileCursor, SortedChunkPlan, SortedFileState};
pub use key_stream::{KeyEncode, KeyStream, ProbeKey};
pub use state::{ProbeProgress, SemiJoinOrderMode, SemiJoinState, SemiJoinStats};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::{ArrayRef, IntoArray};
    use vortex_error::VortexResult;

    use crate::io::IoRequest;
    use crate::kernel::SortOrder;
    use crate::plan::{EvalCx, KeySlice, LeafNode, Plan, ReadBuffers, RowSet};

    use super::{ProbeProgress, SemiJoin};

    #[derive(Debug)]
    struct SortedLeaf {
        dtype: DType,
        values: Vec<i64>,
    }

    impl LeafNode for SortedLeaf {
        fn row_count(&self) -> u64 {
            u64::try_from(self.values.len()).unwrap_or(0)
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut EvalCx<'_>,
        ) -> VortexResult<ArrayRef> {
            let mut out = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
            for r in rows.to_runs_vec() {
                for id in r {
                    if let Some(&v) = self.values.get(usize::try_from(id).unwrap_or(usize::MAX)) {
                        out.push(v);
                    }
                }
            }
            Ok(PrimitiveArray::from_iter(out).into_array())
        }

        fn probe_sorted(
            &self,
            keys: &KeySlice<'_>,
            _order: &SortOrder,
            _bufs: &ReadBuffers,
        ) -> Option<VortexResult<RowSet>> {
            let mut matched = Vec::new();
            for chunk in keys.data.chunks_exact(8) {
                let k = i64::from_le_bytes([
                    chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
                ]);
                if let Ok(idx) = self.values.binary_search(&k) {
                    matched.push(u64::try_from(idx).unwrap_or(0));
                }
            }
            Some(Ok(RowSet::from_indices(matched)))
        }
    }

    #[test]
    fn semi_join_collapses_duplicate_keys_and_emits_matched_batches() {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let plan = Arc::new(Plan::Leaf(Arc::new(SortedLeaf {
            dtype,
            values: vec![5, 10, 15, 20, 25, 30, 35],
        })));
        let mut sj: SemiJoin<i64> = SemiJoin::new(plan);

        assert!(matches!(
            sj.step().expect("step"),
            ProbeProgress::NeedKeys { seek_hint: 0 }
        ));
        sj.push_keys(&[10, 10, 20]).expect("push");
        sj.push_keys(&[20, 30]).expect("push");
        sj.finish_keys();

        match sj.step().expect("step") {
            ProbeProgress::Batch(arr) => {
                let mut ctx =
                    vortex_array::ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
                let prim = arr.execute::<PrimitiveArray>(&mut ctx).expect("prim");
                assert_eq!(prim.as_slice::<i64>(), &[10, 20, 30]);
            }
            other => panic!("expected Batch, got {other:?}"),
        }
        assert!(matches!(sj.step().expect("step"), ProbeProgress::Done));
    }
}
