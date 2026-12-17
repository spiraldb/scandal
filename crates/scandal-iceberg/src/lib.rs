//! Iceberg v2/v3 positional deletes, Puffin Deletion Vectors, `IcebergSnapshotNode`, and
//! [`IcebergDataFile`]: an Iceberg data file as a [`scandal::plan::LazyNode`].

pub mod data_file;
pub mod pos_delete;
pub mod puffin_dv;
pub mod snapshot;
mod table;

pub use data_file::{IcebergDataFile, IcebergDeletes, IcebergManifestEntry, PuffinDvLocation};
pub use pos_delete::{DeleteFileIdentity, PosDeleteSource, V3DefaultMasker};
pub use puffin_dv::{PUFFIN_DV_MAGIC, PuffinDv};
pub use snapshot::{
    ChainedDeleteSource, DataFileEntry, EqualityDeleteSpec, IcebergSnapshotNode, ManifestContent,
};
pub use table::IcebergTable;

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::BoxFuture;
    use roaring::RoaringTreemap;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
    use vortex_error::{VortexResult, vortex_bail, vortex_err};

    use scandal::format::{IndexProbeCounters, ScanHints, ZonePruningCounters};
    use scandal::io::{IoLimits, IoRequest, IoScheduler, ObjectIdentity};
    use scandal::operator::scan::ScanRequest;
    use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
    use scandal::plan::{
        DecodeContext, DeleteSource, IoContext, LazyNode, LeafNode, Plan, ReadBuffers, RowSet,
        bound,
    };

    use super::{
        ChainedDeleteSource, DataFileEntry, DeleteFileIdentity, IcebergSnapshotNode,
        ManifestContent, PosDeleteSource, PuffinDv, V3DefaultMasker,
    };

    #[test]
    fn puffin_dv_roundtrip_and_corrupt_crc_rejection() -> VortexResult<()> {
        let mut tm = RoaringTreemap::new();
        tm.insert(0);
        tm.insert(42);
        tm.insert(1_000_000);
        let mut blob = PuffinDv::encode(&tm)?;
        let parsed = PuffinDv::parse(&blob)?;
        assert_eq!(parsed, RowSet::from_roaring(tm)?);

        // Corrupt last CRC byte -> must error
        let last = blob.len() - 1;
        blob[last] ^= 0xFF;
        assert!(PuffinDv::parse(&blob).is_err());
        Ok(())
    }

    #[test]
    fn v2_pos_delete_sparse_and_dense_accuracy() -> VortexResult<()> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .map_err(|e| vortex_err!("tokio rt: {e}"))?;
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = sched.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);

        // Sparse 0.1%: 1 delete in 1000 rows
        let sparse_calls = Arc::new(AtomicUsize::new(0));
        let sparse = PosDeleteSource::from_positions(vec![500], sparse_calls);
        let del = rt.block_on(sparse.fetch_deleted(&RowSet::from_range(0..1000), &mut io))?;
        assert_eq!(del.len(), 1);
        assert!(del.contains(500));

        // Dense 99%: 990 deletes in 1000 rows
        let dense_pos: Vec<u64> = (0..990).collect();
        let dense = PosDeleteSource::from_positions(dense_pos, Arc::new(AtomicUsize::new(0)));
        let del_dense = rt.block_on(dense.fetch_deleted(&RowSet::from_range(0..1000), &mut io))?;
        assert_eq!(del_dense.len(), 990);
        Ok(())
    }

    #[test]
    fn pruned_data_files_issue_zero_delete_io_and_equality_deletes_rejected() -> VortexResult<()> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .map_err(|e| vortex_err!("tokio rt: {e}"))?;
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = sched.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);

        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let dummy_plan =
            scandal::plan::ConstantLeaf::new(vortex_array::scalar::Scalar::from(0_i64), 100)
                .into_plan();
        let pruned_calls = Arc::new(AtomicUsize::new(0));
        let pruned_del = Arc::new(PosDeleteSource::from_positions(
            vec![1, 2],
            Arc::clone(&pruned_calls),
        ));
        let snap = IcebergSnapshotNode::try_new(
            dtype.clone(),
            vec![ManifestContent::Deletes, ManifestContent::Data],
            vec![DataFileEntry {
                row_count: 100,
                min_key: Some(0),
                max_key: Some(50),
                data_plan: Arc::clone(&dummy_plan),
                delete_source: Some(pruned_del),
            }],
        )?;
        let filter = bound::eq(bound::root(dtype.clone()), bound::lit(999_i64));
        let request = ScanRequest::new(Some(filter), scandal::plan::Emit::project_all(&dtype))
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
        let expanded = rt.block_on(snap.expand(&request, &mut io))?;
        assert_eq!(expanded.row_domain().estimated_rows(), 0);
        assert_eq!(pruned_calls.load(Ordering::Relaxed), 0);

        // Equality-delete manifest must be rejected cleanly
        let eq_snap = IcebergSnapshotNode::try_new(
            dtype,
            vec![ManifestContent::EqualityDeletes],
            Vec::new(),
        )?;
        assert!(rt.block_on(eq_snap.expand(&request, &mut io)).is_err());
        Ok(())
    }

    #[test]
    fn v3_initial_default_masked_inside_null_parent_structs() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(vortex_session::VortexSession::empty());
        let arr_default = V3DefaultMasker::materialize_default(
            &vortex_array::scalar::Scalar::from(42_i64),
            &[true, false, true],
        )?;
        let mask_default = arr_default.validity()?.execute_mask(3, &mut ctx)?;
        assert!(mask_default.value(0));
        assert!(!mask_default.value(1));
        assert!(mask_default.value(2));

        let arr = V3DefaultMasker::materialize_i64(42, &[true, false, true], &mut ctx)?;
        let mask = arr.validity()?.execute_mask(3, &mut ctx)?;
        assert!(mask.value(0));
        assert!(!mask.value(1));
        assert!(mask.value(2));
        Ok(())
    }

    #[test]
    fn iceberg_snapshot_deleted_scan_omits_deleted_rows() -> VortexResult<()> {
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
            fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}
            fn decode(
                &self,
                rows: &RowSet,
                _bufs: &ReadBuffers,
                _cx: &mut DecodeContext<'_>,
            ) -> VortexResult<ArrayRef> {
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
        let deletes = Arc::new(PosDeleteSource::preloaded(RowSet::from_indices(vec![
            1, 3,
        ])?));
        let deleted_plan = Arc::new(Plan::Deleted { data, deletes });
        let request = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype));
        let scan = Scan::open(deleted_plan, request, ScanOrder::RowOrdered)?;
        let mut w = scan.worker();
        let mut got = Vec::new();
        let mut ctx = ExecutionCtx::new(vortex_session::VortexSession::empty());
        loop {
            match w.step()? {
                ScanWorkerProgress::Compute(work) => {
                    w.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(arr) => {
                    let prim = arr.execute::<PrimitiveArray>(&mut ctx)?;
                    got.extend_from_slice(prim.as_slice::<i64>());
                }
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
        }
        assert_eq!(got, vec![0, 2, 4]);
        Ok(())
    }

    #[test]
    fn iceberg_snapshot_expand_query_prunes_forwards_and_validates_delete_ordinals()
    -> VortexResult<()> {
        #[derive(Debug)]
        struct RecordingLazyFile {
            rows: u64,
            dtype: DType,
            saw_filters: Arc<AtomicUsize>,
            saw_opaque: Arc<AtomicUsize>,
        }

        impl LazyNode for RecordingLazyFile {
            fn row_domain(&self) -> scandal::RowDomain {
                scandal::RowDomain::Estimated(self.rows)
            }

            fn dtype(&self) -> &DType {
                &self.dtype
            }

            fn expand<'a>(
                &'a self,
                request: &'a scandal::format::ExpansionRequest,
                _io: &'a mut IoContext<'_>,
            ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
                assert_eq!(request.hints().expected_workers, 7);
                if let Some(probes) = request.index_probes() {
                    probes.record_probe();
                }
                request.record_pruned(0, 1);
                let demand = &*request.demand_for(self.dtype());
                self.saw_filters
                    .store(demand.row_predicates().len(), Ordering::Relaxed);
                if demand.has_opaque_filters() {
                    self.saw_opaque.fetch_add(1, Ordering::Relaxed);
                }
                let rows = self.rows;
                Box::pin(async move {
                    Ok(scandal::plan::ConstantLeaf::new(
                        vortex_array::scalar::Scalar::from(0_i64),
                        rows,
                    )
                    .into_plan())
                })
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .map_err(|e| vortex_err!("tokio rt: {e}"))?;
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = sched.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);

        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let filter = bound::gt(bound::root(dtype.clone()), bound::lit(50_i64));
        let probes = Arc::new(IndexProbeCounters::default());
        let pruned = Arc::new(ZonePruningCounters::default());
        let request = ScanRequest::new(Some(filter), scandal::plan::Emit::project_all(&dtype))
            .with_hints(ScanHints {
                expected_workers: 7,
                ..ScanHints::default()
            })
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
            .with_index_probes(Arc::clone(&probes))
            .with_pruned(Arc::clone(&pruned));

        let pruned_del_calls = Arc::new(AtomicUsize::new(0));
        let f0_filters = Arc::new(AtomicUsize::new(99));
        let f1_filters = Arc::new(AtomicUsize::new(0));
        let f1_opaque = Arc::new(AtomicUsize::new(0));
        let f2_filters = Arc::new(AtomicUsize::new(99));
        let f2_opaque = Arc::new(AtomicUsize::new(0));

        let snap = IcebergSnapshotNode::try_new(
            dtype.clone(),
            vec![ManifestContent::Data, ManifestContent::Deletes],
            vec![
                // File 0: min=0..max=50 -> falsified by live `root > 50` during expansion (0 delete I/O!).
                DataFileEntry {
                    row_count: 100,
                    min_key: Some(0),
                    max_key: Some(50),
                    data_plan: Arc::new(Plan::Lazy(Arc::new(RecordingLazyFile {
                        rows: 100,
                        dtype: dtype.clone(),
                        saw_filters: Arc::clone(&f0_filters),
                        saw_opaque: Arc::new(AtomicUsize::new(0)),
                    }))),
                    delete_source: Some(Arc::new(PosDeleteSource::from_positions(
                        vec![1],
                        Arc::clone(&pruned_del_calls),
                    ))),
                },
                // File 1: min=51..max=100, no deletes -> receives full live `SubtreeDemand` filters!
                DataFileEntry {
                    row_count: 100,
                    min_key: Some(51),
                    max_key: Some(100),
                    data_plan: Arc::new(Plan::Lazy(Arc::new(RecordingLazyFile {
                        rows: 100,
                        dtype: dtype.clone(),
                        saw_filters: Arc::clone(&f1_filters),
                        saw_opaque: Arc::clone(&f1_opaque),
                    }))),
                    delete_source: None,
                },
                // File 2: min=101..max=150, with positional deletes -> receives projection-only
                // `has_opaque_filters = true` so child lazy node never pre-compacts row ordinals!
                DataFileEntry {
                    row_count: 100,
                    min_key: Some(101),
                    max_key: Some(150),
                    data_plan: Arc::new(Plan::Lazy(Arc::new(RecordingLazyFile {
                        rows: 100,
                        dtype: dtype.clone(),
                        saw_filters: Arc::clone(&f2_filters),
                        saw_opaque: Arc::clone(&f2_opaque),
                    }))),
                    delete_source: Some(Arc::new(PosDeleteSource::preloaded(
                        RowSet::from_indices(vec![5, 99])?,
                    ))),
                },
            ],
        )?;

        let expanded = rt.block_on(snap.expand(&request, &mut io))?;
        assert_eq!(probes.snapshot().probes, 0);
        let expanded = rt.block_on(expanded.expand_files(&request, &mut io, 2))?;
        assert_eq!(expanded.row_domain().estimated_rows(), 200);
        assert_eq!(probes.snapshot().probes, 2);
        assert_eq!(pruned.static_zones(), 1);
        assert_eq!(pruned.dynamic_zones(), 2);
        assert_eq!(pruned_del_calls.load(Ordering::Relaxed), 0);
        assert_eq!(f0_filters.load(Ordering::Relaxed), 99); // never expanded!
        assert_eq!(f1_filters.load(Ordering::Relaxed), 1);
        assert_eq!(f1_opaque.load(Ordering::Relaxed), 0);
        assert_eq!(f2_filters.load(Ordering::Relaxed), 0);
        assert_eq!(f2_opaque.load(Ordering::Relaxed), 1);

        // Out-of-bounds preloaded positional delete ordinal (`100 >= row_count 100`) must error!
        let bad_oob_snap = IcebergSnapshotNode::try_new(
            dtype.clone(),
            vec![ManifestContent::Data, ManifestContent::Deletes],
            vec![DataFileEntry {
                row_count: 100,
                min_key: None,
                max_key: None,
                data_plan: scandal::plan::ConstantLeaf::new(
                    vortex_array::scalar::Scalar::from(0_i64),
                    100,
                )
                .into_plan(),
                delete_source: Some(Arc::new(PosDeleteSource::preloaded(RowSet::from_indices(
                    vec![100],
                )?))),
            }],
        )?;
        assert!(rt.block_on(bad_oob_snap.expand(&request, &mut io)).is_err());

        // Pre-compacted `data_plan` (`50 != entry.row_count 100`) beneath positional deletes must error!
        let bad_compacted_snap = IcebergSnapshotNode::try_new(
            dtype,
            vec![ManifestContent::Data, ManifestContent::Deletes],
            vec![DataFileEntry {
                row_count: 100,
                min_key: None,
                max_key: None,
                data_plan: scandal::plan::ConstantLeaf::new(
                    vortex_array::scalar::Scalar::from(0_i64),
                    50,
                )
                .into_plan(),
                delete_source: Some(Arc::new(PosDeleteSource::preloaded(RowSet::from_indices(
                    vec![1],
                )?))),
            }],
        )?;
        assert!(
            rt.block_on(bad_compacted_snap.expand(&request, &mut io))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn iceberg_delete_cache_digest_tracks_identity_versions_and_fails_closed() -> VortexResult<()> {
        // 1. Unidentifiable lazy delete source -> fail-closed (`None`).
        let lazy_unident =
            PosDeleteSource::from_positions(vec![1, 5], Arc::new(AtomicUsize::new(0)));
        assert!(lazy_unident.cache_digest().is_none());

        // 2. Unversioned delete file identity (`ObjectIdentity::named`) -> fail-closed (`None`).
        let unversioned_file =
            DeleteFileIdentity::whole_file(ObjectIdentity::named("s3://tbl/del-0.parquet"));
        assert!(unversioned_file.digest().is_none());
        let lazy_unversioned =
            PosDeleteSource::from_positions(vec![1, 5], Arc::new(AtomicUsize::new(0)))
                .with_delete_files([unversioned_file]);
        assert!(lazy_unversioned.cache_digest().is_none());

        // 3. Versioned Puffin DV blob / positional delete file digests change when path, version,
        //    offset, length, or preloaded deleted rows change.
        let puffin_v1_off0 = DeleteFileIdentity::puffin_blob(
            ObjectIdentity::immutable("s3://tbl/deletes.puffin", "etag-1:1024"),
            64,
            128,
        );
        let puffin_v1_off1 = DeleteFileIdentity::puffin_blob(
            ObjectIdentity::immutable("s3://tbl/deletes.puffin", "etag-1:1024"),
            256,
            128,
        );
        let puffin_v2_off0 = DeleteFileIdentity::puffin_blob(
            ObjectIdentity::immutable("s3://tbl/deletes.puffin", "etag-2:1024"),
            64,
            128,
        );

        let src_a = PosDeleteSource::from_positions(vec![1, 5], Arc::new(AtomicUsize::new(0)))
            .with_delete_files([puffin_v1_off0.clone()]);
        let src_a_dup = PosDeleteSource::from_positions(vec![1, 5], Arc::new(AtomicUsize::new(0)))
            .with_delete_files([puffin_v1_off0]);
        let src_b = PosDeleteSource::from_positions(vec![1, 5], Arc::new(AtomicUsize::new(0)))
            .with_delete_files([puffin_v1_off1]);
        let src_c = PosDeleteSource::from_positions(vec![1, 5], Arc::new(AtomicUsize::new(0)))
            .with_delete_files([puffin_v2_off0]);

        assert!(src_a.cache_digest().is_some());
        assert_eq!(src_a.cache_digest(), src_a_dup.cache_digest());
        assert_ne!(src_a.cache_digest(), src_b.cache_digest());
        assert_ne!(src_a.cache_digest(), src_c.cache_digest());

        let pre_1 = PosDeleteSource::preloaded(RowSet::from_indices(vec![2, 10])?);
        let pre_2 = PosDeleteSource::preloaded(RowSet::from_indices(vec![2, 11])?);
        assert!(pre_1.cache_digest().is_some());
        assert_ne!(pre_1.cache_digest(), pre_2.cache_digest());

        // 4. `ChainedDeleteSource` & `ValidatedDeleteSource` (via `IcebergSnapshotNode::expand`)
        //    combine inner digests and fail closed if ANY inner source lacks an identity.
        let chained_ok = ChainedDeleteSource::new(vec![
            Arc::new(PosDeleteSource::preloaded(RowSet::from_indices(vec![1])?)),
            Arc::new(PosDeleteSource::preloaded(RowSet::from_indices(vec![2])?)),
        ]);
        let chained_changed = ChainedDeleteSource::new(vec![
            Arc::new(PosDeleteSource::preloaded(RowSet::from_indices(vec![1])?)),
            Arc::new(PosDeleteSource::preloaded(RowSet::from_indices(vec![3])?)),
        ]);
        let chained_fail_closed = ChainedDeleteSource::new(vec![
            Arc::new(PosDeleteSource::preloaded(RowSet::from_indices(vec![1])?)),
            Arc::new(PosDeleteSource::from_positions(
                vec![2],
                Arc::new(AtomicUsize::new(0)),
            )),
        ]);
        assert!(chained_ok.cache_digest().is_some());
        assert_ne!(chained_ok.cache_digest(), chained_changed.cache_digest());
        assert!(chained_fail_closed.cache_digest().is_none());

        // Verify `ValidatedDeleteSource` preserves `cache_digest` on `Plan::Deleted::cache_identity()`.
        #[derive(Debug)]
        struct IdentLeaf {
            rows: u64,
            dtype: DType,
            ident: ObjectIdentity,
        }
        impl LeafNode for IdentLeaf {
            fn row_count(&self) -> u64 {
                self.rows
            }
            fn dtype(&self) -> &DType {
                &self.dtype
            }
            fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}
            fn decode(
                &self,
                _rows: &RowSet,
                _bufs: &ReadBuffers,
                _cx: &mut DecodeContext<'_>,
            ) -> VortexResult<ArrayRef> {
                vortex_bail!("unused in metadata test")
            }
            fn cache_identity(&self) -> Option<scandal::cache::PlanCacheIdentity> {
                Some(scandal::cache::PlanCacheIdentity::new(
                    "iceberg.test_data",
                    self.ident.clone(),
                    0..self.rows,
                ))
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .map_err(|e| vortex_err!("tokio rt: {e}"))?;
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = sched.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let base_leaf = Arc::new(Plan::Leaf(Arc::new(IdentLeaf {
            rows: 100,
            dtype: dtype.clone(),
            ident: ObjectIdentity::immutable("s3://tbl/data-0.vortex", "etag-data-1"),
        })));

        let snap_identified = IcebergSnapshotNode::try_new(
            dtype.clone(),
            vec![ManifestContent::Data, ManifestContent::Deletes],
            vec![DataFileEntry {
                row_count: 100,
                min_key: None,
                max_key: None,
                data_plan: Arc::clone(&base_leaf),
                delete_source: Some(Arc::new(chained_ok)),
            }],
        )?;
        let request = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype))
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
        let exp_ok = rt.block_on(snap_identified.expand(&request, &mut io))?;
        let Plan::Concat(scandal::plan::PartitionSequence::Stored(c_ok)) = exp_ok.as_ref() else {
            vortex_bail!("expected Plan::Concat");
        };
        assert!(c_ok[0].cache_identity().is_some());

        let snap_unident = IcebergSnapshotNode::try_new(
            dtype,
            vec![ManifestContent::Data, ManifestContent::Deletes],
            vec![DataFileEntry {
                row_count: 100,
                min_key: None,
                max_key: None,
                data_plan: base_leaf,
                delete_source: Some(Arc::new(chained_fail_closed)),
            }],
        )?;
        let exp_unident = rt.block_on(snap_unident.expand(&request, &mut io))?;
        let Plan::Concat(scandal::plan::PartitionSequence::Stored(c_unident)) =
            exp_unident.as_ref()
        else {
            vortex_bail!("expected Plan::Concat");
        };
        assert!(
            c_unident[0].cache_identity().is_none(),
            "ValidatedDeleteSource wrapping an unidentifiable delete source must fail closed"
        );

        Ok(())
    }
}
