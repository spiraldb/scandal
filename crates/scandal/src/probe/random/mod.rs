//! Random / streaming point-lookup `Probe` (`RandomProbe`), `ProbeWave`, `ProbeBatch`, and `ProbeRouter`.

pub mod batch;
pub mod driver;
pub mod router;

pub use batch::{
    CompositeKey, PointProbeProgress, PointProbeState, PointProbeStats, ProbeBatch, ProbeWave,
    RowAddress,
};
pub use driver::{KeySchema, Probe};
pub use router::{NodeId, ProbePartitioning, ProbeRouter, RoutedSubWave};

/// Canonical alias for random / point-lookup [`Probe`] alongside [`crate::probe::sorted::SortedProbe`].
pub type RandomProbe = Probe;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
    use vortex_error::VortexResult;

    use crate::io::IoRequest;
    use crate::plan::{EvalCx, LeafNode, Plan, ReadBuffers, RowSet};

    use super::{PointProbeProgress, Probe, ProbeRouter, ProbeWave, RandomProbe, RowAddress};

    #[derive(Debug)]
    struct MemLeaf {
        dtype: DType,
        values: Vec<i64>,
    }

    impl LeafNode for MemLeaf {
        fn row_count(&self) -> u64 {
            self.values.len() as u64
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
            let mut out = Vec::new();
            for r in rows.to_runs_vec() {
                for id in r {
                    if let Some(&v) = self.values.get(id as usize) {
                        out.push(v);
                    }
                }
            }
            Ok(PrimitiveArray::from_iter(out).into_array())
        }
    }

    #[test]
    fn row_id_probe_scatters_unsorted_requests_and_marks_missing() {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let plan = Arc::new(Plan::Leaf(Arc::new(MemLeaf {
            dtype,
            values: vec![100, 200, 300, 400, 500],
        })));
        let mut probe: RandomProbe = Probe::new(plan);

        // Request [row 4, missing row 99, row 1, duplicate row 4, row 0]
        probe
            .push_wave(ProbeWave::from_row_ids(vec![
                RowAddress::new(0, 4),
                RowAddress::new(0, 99),
                RowAddress::new(0, 1),
                RowAddress::new(0, 4),
                RowAddress::new(0, 0),
            ]))
            .expect("push_wave");
        probe.finish();

        let PointProbeProgress::Batch(res) = probe.step().expect("step") else {
            panic!("expected Batch");
        };
        assert_eq!(res.wave_len, 5);
        assert_eq!(res.request_indices, vec![0, 2, 3, 4]);
        assert!(res.found.value(0));
        assert!(!res.found.value(1));
        assert!(res.found.value(2));
        assert!(res.found.value(3));
        assert!(res.found.value(4));

        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let prim = res.batch.execute::<PrimitiveArray>(&mut ctx).expect("prim");
        assert_eq!(prim.as_slice::<i64>(), &[500, 200, 500, 100]);
        assert!(matches!(
            probe.step().expect("done"),
            PointProbeProgress::Done
        ));
    }

    #[test]
    fn probe_router_enforces_bounded_load_spillover_on_hot_key() {
        let router = ProbeRouter::consistent_hash(4).with_bounded_load(1.25);
        // 100 identical hot-key requests -> max per node = ceil(25 * 1.25) = 32!
        let hot_wave = ProbeWave::from_scalar_keys(std::iter::repeat_n(42_i64, 100));
        let sub_waves = router.route_wave(&hot_wave);
        assert_eq!(sub_waves.len(), 4);
        let mut total = 0usize;
        for sw in &sub_waves {
            assert!(
                sw.wave.len() <= 32,
                "Node {:?} exceeded bounded load cap 32: got {}",
                sw.node,
                sw.wave.len()
            );
            total += sw.wave.len();
        }
        assert_eq!(total, 100);

        // Without bounded load, all 100 identical keys route to the single home node!
        let strict = ProbeRouter::consistent_hash(4);
        let strict_waves = strict.route_wave(&hot_wave);
        assert_eq!(strict_waves.len(), 1);
        assert_eq!(strict_waves[0].wave.len(), 100);
        assert!(strict_waves[0].node.0 < 4);
    }
}
