//! Iceberg v2/v3 positional deletes, Puffin Deletion Vectors, and `IcebergSnapshotNode`.

pub mod pos_delete;
pub mod puffin_dv;
pub mod snapshot;

pub use pos_delete::{PosDeleteSource, V3DefaultMasker};
pub use puffin_dv::{PUFFIN_DV_MAGIC, PuffinDv};
pub use snapshot::{DataFileEntry, IcebergSnapshotNode, ManifestContent};

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use roaring::RoaringTreemap;
    use vortex_array::ExecutionCtx;
    use vortex_array::dtype::{DType, Nullability, PType};

    use scandal::io::{IoLimits, IoScheduler};
    use scandal::plan::{ColMask, DeleteSource, IoCx, LazyNode, Plan, RowSet, RowSpace};

    use super::{
        DataFileEntry, IcebergSnapshotNode, ManifestContent, PosDeleteSource, PuffinDv,
        V3DefaultMasker,
    };

    #[test]
    fn puffin_dv_roundtrip_and_corrupt_crc_rejection() {
        let mut tm = RoaringTreemap::new();
        tm.insert(0);
        tm.insert(42);
        tm.insert(1_000_000);
        let mut blob = PuffinDv::encode(&tm).expect("encode");
        let parsed = PuffinDv::parse(&blob).expect("parse");
        match parsed {
            RowSet::Roaring(got) => assert_eq!(*got, tm),
            other => panic!("expected RowSet::Roaring, got {other:?}"),
        }

        // Corrupt last CRC byte -> must error
        let last = blob.len() - 1;
        blob[last] ^= 0xFF;
        assert!(PuffinDv::parse(&blob).is_err());
    }

    #[test]
    fn v2_pos_delete_sparse_and_dense_accuracy() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("rt");
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = sched.scope();
        let mut session = sched.session(&scope);
        let mut io = IoCx::new(&sched, &mut session, Some(&scope));

        // Sparse 0.1%: 1 delete in 1000 rows
        let sparse_calls = Arc::new(AtomicUsize::new(0));
        let sparse = PosDeleteSource::lazy_sorted(vec![500], sparse_calls);
        let del = rt
            .block_on(sparse.fetch_deleted(&RowSet::from_range(0..1000), &mut io))
            .expect("fetch");
        assert_eq!(del.len(), 1);
        assert!(del.contains(500));

        // Dense 99%: 990 deletes in 1000 rows
        let dense_pos: Vec<u64> = (0..990).collect();
        let dense = PosDeleteSource::lazy_sorted(dense_pos, Arc::new(AtomicUsize::new(0)));
        let del_dense = rt
            .block_on(dense.fetch_deleted(&RowSet::from_range(0..1000), &mut io))
            .expect("fetch");
        assert_eq!(del_dense.len(), 990);
    }

    #[test]
    fn pruned_data_files_issue_zero_delete_io_and_equality_deletes_rejected() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("rt");
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = sched.scope();
        let mut session = sched.session(&scope);
        let mut io = IoCx::new(&sched, &mut session, Some(&scope));

        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let dummy_plan = Arc::new(Plan::Concat {
            row_count: 100,
            row_space: RowSpace::Dense,
            dtype: dtype.clone(),
            children: Vec::new(),
        });
        let pruned_calls = Arc::new(AtomicUsize::new(0));
        let pruned_del = Arc::new(PosDeleteSource::lazy_sorted(
            vec![1, 2],
            Arc::clone(&pruned_calls),
        ));
        let snap = IcebergSnapshotNode::new(
            dtype.clone(),
            vec![ManifestContent::Deletes, ManifestContent::Data],
            vec![DataFileEntry {
                row_count: 100,
                min_key: Some(0),
                max_key: Some(50),
                data_plan: Arc::clone(&dummy_plan),
                delete_source: Some(pruned_del),
            }],
            Some(999),
        );
        let expanded = rt
            .block_on(snap.expand(&ColMask::all(), &mut io))
            .expect("expand");
        assert_eq!(expanded.row_count(), 0);
        assert_eq!(pruned_calls.load(Ordering::Relaxed), 0);

        // Equality-delete manifest must be rejected cleanly
        let eq_snap = IcebergSnapshotNode::new(
            dtype,
            vec![ManifestContent::EqualityDeletes],
            Vec::new(),
            None,
        );
        assert!(
            rt.block_on(eq_snap.expand(&ColMask::all(), &mut io))
                .is_err()
        );
    }

    #[test]
    fn v3_initial_default_masked_inside_null_parent_structs() {
        let arr = V3DefaultMasker::materialize_i64(42, &[true, false, true]);
        let mut ctx = ExecutionCtx::new(vortex_session::VortexSession::empty());
        let mask = arr
            .validity()
            .expect("val")
            .execute_mask(3, &mut ctx)
            .expect("mask");
        assert!(mask.value(0));
        assert!(!mask.value(1));
        assert!(mask.value(2));
    }

    #[test]
    fn iceberg_snapshot_deleted_scan_omits_deleted_rows() {
        use scandal::compile::Blueprint;
        use scandal::plan::{EvalCx, LeafNode, ReadBuffers};
        use scandal::scan::{OrderMode, Progress, Scan};
        use vortex_array::IntoArray;
        use vortex_array::arrays::PrimitiveArray;

        #[derive(Debug)]
        struct SeqLeaf {
            rows: u64,
            dtype: DType,
        }
        impl LeafNode for SeqLeaf {
            fn row_count(&self) -> u64 {
                self.rows
            }
            fn dtype(&self) -> &DType {
                &self.dtype
            }
            fn reads(&self, _rows: &RowSet, _out: &mut Vec<scandal::io::IoRequest>) {}
            fn decode(
                &self,
                rows: &RowSet,
                _bufs: &ReadBuffers,
                _cx: &mut EvalCx<'_>,
            ) -> vortex_error::VortexResult<vortex_array::ArrayRef> {
                let mut out = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
                for r in rows.to_runs_vec() {
                    for id in r {
                        out.push(i64::try_from(id).unwrap_or(0));
                    }
                }
                Ok(PrimitiveArray::from_iter(out).into_array())
            }
        }

        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let data = Arc::new(Plan::Leaf(Arc::new(SeqLeaf {
            rows: 5,
            dtype: dtype.clone(),
        })));
        let deletes = Arc::new(PosDeleteSource::preloaded(RowSet::from_indices(vec![1, 3])));
        let deleted_plan = Arc::new(Plan::Deleted { data, deletes });
        let bp = Arc::new(Blueprint::compile(
            None,
            ColMask::all(),
            Vec::new(),
            RowSpace::Dense,
        ));
        let scan = Scan::open(deleted_plan, bp, OrderMode::RowOrdered);
        let mut w = scan.worker();
        let mut now_ns = 1_000_u64;
        let mut got = Vec::new();
        let mut ctx = ExecutionCtx::new(vortex_session::VortexSession::empty());
        loop {
            now_ns += 1_000;
            match w.step(now_ns).expect("step") {
                Progress::Batch(arr) => {
                    let prim = arr.execute::<PrimitiveArray>(&mut ctx).expect("prim");
                    got.extend_from_slice(prim.as_slice::<i64>());
                }
                Progress::Done => break,
                Progress::Yield | Progress::Blocked(_) => {}
            }
        }
        assert_eq!(got, vec![0, 2, 4]);
    }
}
