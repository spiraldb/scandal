//! Issued proofs and row reductions must survive worker replacement without
//! admitting dependent reads or publishing an unapplied selection.

use std::sync::OnceLock;
use std::thread::{self, ThreadId};

use super::*;
use crate::compile::evidence::{ProofColumn, ZoneFacts};
use crate::plan::BoundIndex;
use crate::scan::EvidenceEvent;
use crate::{HostMemoryAccountant, SegmentBudget};

#[derive(Debug)]
struct Facts {
    facts: Arc<ZoneFacts>,
    driver: ThreadId,
    decoded: OnceLock<()>,
}

impl Facts {
    // The first access decodes a shared page table. Later requests borrow
    // its bounds and facts without doing any more work.
    fn decode(&self) {
        self.decoded.get_or_init(|| {
            assert_ne!(
                thread::current().id(),
                self.driver,
                "page table decoded on driver"
            );
        });
    }
}

impl ZoneSource for Facts {
    fn zone_bounds(&self) -> ZoneBounds {
        self.decode();
        self.facts.bounds().clone()
    }

    fn resident_proof_column(
        &self,
        _: Option<&BoundExpression>,
    ) -> VortexResult<Option<ProofColumn>> {
        self.decode();
        Ok(Some(ProofColumn::Facts(self.facts.clone())))
    }
}

#[derive(Debug)]
struct Columns(DType, Option<Arc<Facts>>);

impl FieldSource for Columns {
    fn dtype(&self) -> &DType {
        &self.0
    }

    fn field_zones(&self, _: &BoundExpression, _: u64) -> Option<Arc<dyn ZoneSource>> {
        let source = self.1.clone()?;
        assert_ne!(
            thread::current().id(),
            source.driver,
            "field lookup on driver"
        );
        Some(source)
    }

    fn field_plans(&self, _: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        panic!("lowered a rejected field")
    }
}

impl DeleteSource for Columns {
    fn fetch_deleted<'a>(
        &'a self,
        _: &'a RowSet,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        panic!("read deletes before applying resident evidence")
    }
}

#[test]
fn resident_proofs_precede_delete_admission_and_survive_handoff() -> VortexResult<()> {
    let item = DType::Primitive(PType::I64, Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["k"]), vec![item.clone()]),
        Nullability::NonNullable,
    );
    for field in [false, true] {
        let input = if field {
            root().bind(&item)?
        } else {
            col("k").bind(&dtype)?
        };
        let stats = [1_i64, 2].map(|key| {
            Some(ZoneStats {
                min: Some(Scalar::from(key)),
                max: Some(Scalar::from(key)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            })
        });
        let facts = Arc::new(Facts {
            facts: Arc::new(ZoneFacts::column(
                ZoneBounds::Fixed {
                    rows_per_zone: 2,
                    row_count: 4,
                },
                input,
                stats.into(),
            )?),
            driver: thread::current().id(),
            decoded: OnceLock::new(),
        });
        let fields = Arc::new(Columns(dtype.clone(), field.then(|| facts.clone())));
        let mut plan = Arc::new(Plan::deleted(
            Arc::new(Plan::Struct {
                row_count: 4,
                fields: fields.clone(),
            }),
            fields,
        ));
        if !field {
            plan = Arc::new(Plan::zoned(plan, facts));
        }
        let scan = Scan::builder(
            plan,
            ScanRequest::new(
                Some(gt(col("k"), lit(7_i64)).bind(&dtype)?),
                Emit::project_all(&dtype),
            ),
            ScanOrder::RowOrdered,
        )?
        .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
        .start();
        let mut worker = scan.worker();
        let ScanWorkerProgress::Compute(work) = worker.step()? else {
            panic!("proof ran in the driver, field={field}");
        };
        // Multiple issued tasks are legal. Repolling this worker at either
        // handoff boundary must leave the same receiver responsible for proof.
        assert!(matches!(
            worker.step()?,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
        ));
        let result =
            std::thread::scope(|scope| scope.spawn(move || work.execute()).join().unwrap());
        assert!(matches!(
            worker.step()?,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
        ));
        worker.complete(result)?;
        drop(worker);
        let mut worker = scan.worker();
        for _ in 0..16 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    let result =
                        thread::scope(|scope| scope.spawn(move || work.execute()).join().unwrap());
                    worker.complete(result)?;
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Done => break,
                _ => panic!("resident rejection yielded output or waited on I/O"),
            }
        }
        assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    }
    Ok(())
}

#[derive(Debug, Default)]
struct ProbeMemory(AtomicUsize);

impl HostMemoryAccountant for ProbeMemory {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        self.0.fetch_add(bytes, Ordering::SeqCst);
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        assert!(self.0.fetch_sub(bytes, Ordering::SeqCst) >= bytes);
    }
}

#[derive(Debug, Clone)]
struct Postings(ReadTarget, RowSet);

impl SecondaryIndex for Postings {
    fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn BoundIndex>> {
        Some(Box::new(self.clone()))
    }
}

impl BoundIndex for Postings {
    fn cost(&self) -> Option<EvidenceCost> {
        Some(EvidenceCost::RequiresIo { estimated_bytes: 1 })
    }

    fn eval<'a>(
        &'a self,
        _: Range<u64>,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        Box::pin(async move {
            io.fetch([self.0]).await?;
            Ok(IndexEvidence::Exact(self.1.clone()))
        })
    }
}

#[test]
fn disjoint_postings_retire_a_blocked_sibling_across_selection_handoff() -> VortexResult<()> {
    let memory = Arc::new(ProbeMemory::default());
    let budget = SegmentBudget::new(4096).with_accountant(memory.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let objects = ["even", "odd", "blocked"].map(|key| io.register(ObjectSpec::nvme(key, Some(1))));
    let values = PrimitiveArray::from_iter((0_i64..4096).map(|row| row % 2)).into_array();
    let (data, _, decodes, _) = TrackingLeaf::new(values);
    let dtype = DType::struct_(
        ["a", "b", "c"].map(|name| (name, data.dtype().clone())),
        Nullability::NonNullable,
    );
    let cols = objects
        .into_iter()
        .zip([0, 1, 0])
        .map(|(object, first)| {
            let target = ReadTarget::new(object, ByteRead::range(0, 1));
            let rows = RowSet::from_indices((first..4096).step_by(2).collect()).unwrap();
            Arc::new(Plan::indexed(
                data.clone(),
                Arc::new(Postings(target, rows)),
            ))
        })
        .collect();
    let filter = and(
        and(eq(col("a"), lit(0_i64)), eq(col("b"), lit(1_i64))),
        eq(col("c"), lit(0_i64)),
    );
    let request = ScanRequest::new(Some(filter.bind(&dtype)?), Emit::project_all(&dtype));
    let plan = Arc::new(Plan::Struct {
        row_count: 4096,
        fields: Arc::new(VecFieldSource { dtype, cols }),
    });
    let scopes = Arc::new(Mutex::new(Vec::new()));
    let observed = scopes.clone();
    let scan = Scan::builder_with_scheduler(plan, request, io.clone(), ScanOrder::RowOrdered)?
        .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::WaitForEvidence))
        .with_evidence_observer(move |event| {
            if let EvidenceEvent::ScopeApplied {
                conjunct,
                live_before,
                live_after,
                newly_proven,
                ..
            } = event
            {
                observed
                    .lock()
                    .push((conjunct, live_before, live_after, newly_proven));
            }
        })
        .start();
    let mut worker = scan.worker();
    for _ in 0..64 {
        match worker.step_inline()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Blocked(_) => break,
            _ => panic!("expected a wave of independent probes"),
        }
    }
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(3, &mut reads), 3);
    assert_eq!(memory.0.load(Ordering::SeqCst), 3);
    let ids = objects.map(|object| reads.iter().find(|r| r.object == object).unwrap().id);
    let answer = || PhysicalReadResult::new(BufferHandle::new_host(ByteBuffer::zeroed(1)), None);
    // Deliver the second predicate first. Each answer alone leaves half
    // the rows live. Only their intersection can retire the third read.
    for (prior, id) in [ids[1], ids[0]].into_iter().enumerate() {
        assert!(!io.retire_if_unused(ids[2]));
        io.complete(id, Ok(answer()));
        let mut issued = false;
        let mut settled = false;
        for _ in 0..64 {
            let work = match worker.step()? {
                ScanWorkerProgress::Compute(work) => work,
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Blocked(_) if prior == 0 => {
                    settled = true;
                    break;
                }
                ScanWorkerProgress::Done if prior == 1 => {
                    settled = true;
                    break;
                }
                _ => panic!("selection lost or waiting on a redundant probe"),
            };
            issued = true;
            assert!(matches!(
                worker.step()?,
                ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
            ));
            assert_eq!(scopes.lock().len(), prior);
            let result = thread::scope(|s| s.spawn(move || work.execute()).join().unwrap());
            assert!(matches!(
                worker.step()?,
                ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
            ));
            assert_eq!(scopes.lock().len(), prior);
            worker.complete(result)?;
            assert_eq!(scopes.lock().len(), prior);
            drop(worker);
            worker = scan.worker();
        }
        assert!(settled, "selection did not settle");
        assert!(issued, "postings were applied on the driver");
        assert_eq!(scopes.lock().len(), prior + 1);
    }
    assert_eq!(
        *scopes.lock(),
        [(Some(1), 4096, 2048, 2048), (Some(0), 2048, 0, 0)]
    );
    assert_eq!(decodes.load(Ordering::Relaxed), 0);
    assert!(io.retire_if_unused(ids[2]));
    io.complete(ids[2], Ok(answer()));
    assert_eq!(io.in_flight_bytes(), 0);
    drop(worker);
    drop(scan);
    assert_eq!(memory.0.load(Ordering::SeqCst), 0);
    Ok(())
}

#[derive(Debug)]
struct PricedPage {
    dtype: DType,
    driver: ThreadId,
    target: ReadTarget,
    previewed: OnceLock<()>,
}

impl SecondaryIndex for PricedPage {
    fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn BoundIndex>> {
        assert_ne!(
            thread::current().id(),
            self.driver,
            "priced index on issuer"
        );
        #[derive(Debug)]
        struct CostOnly(ThreadId);
        impl BoundIndex for CostOnly {
            fn cost(&self) -> Option<EvidenceCost> {
                assert_ne!(thread::current().id(), self.0, "priced index on issuer");
                Some(EvidenceCost::RequiresIo { estimated_bytes: 1 })
            }
            fn eval<'a>(
                &'a self,
                _: Range<u64>,
                _: &'a mut IoContext<'_>,
            ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
                Box::pin(async { Ok(IndexEvidence::Unknown) })
            }
        }
        Some(Box::new(CostOnly(self.driver)))
    }
}

impl LeafNode for PricedPage {
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn row_count(&self) -> u64 {
        1
    }
    fn reads(
        &self,
        _: &RowSet,
        _: &crate::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        assert_ne!(
            thread::current().id(),
            self.driver,
            "planned page on issuer"
        );
        self.previewed.get_or_init(|| ());
        out.push(IoRequest::new(
            self.target,
            IoIntent::Fetch(FetchPriority::Normal),
        ));
        Ok(crate::plan::ReadDiscovery::Complete)
    }
    fn decode(
        &self,
        _: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        panic!("decoded before storage completed")
    }
}

#[test]
fn preview_observes_peer_commitments_added_while_result_is_held() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let object = io.register(ObjectSpec::nvme("shared-page", Some(4096)));
    let page = Arc::new(PricedPage {
        dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
        driver: thread::current().id(),
        target: ReadTarget::new(object, ByteRead::range(0, 4096)),
        previewed: OnceLock::new(),
    });
    let plan = Arc::new(Plan::indexed(
        Arc::new(Plan::Leaf(page.clone())),
        page.clone(),
    ));
    let filter = gt(root(), lit(0_i64)).bind(&page.dtype)?;
    let request = ScanRequest::new(Some(filter), Emit::project_all(&page.dtype));
    let price = Arc::new(OnceLock::new());
    let observed = Arc::clone(&price);
    let scan = Scan::builder_with_scheduler(plan, request, io.clone(), ScanOrder::RowOrdered)?
        .with_evidence_observer(move |event| {
            if let EvidenceEvent::Planned {
                cost_snapshot: Some(cost),
                ..
            } = event
            {
                observed.get_or_init(|| cost.cold_bytes);
            }
        })
        .start();
    let mut worker = scan.worker();
    let scope = io.scope();
    let mut peer = scope.session();
    let mut transfer = None;
    for _ in 0..16 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                let result = thread::spawn(move || work.execute()).join().unwrap();
                if page.previewed.get().is_some() && transfer.is_none() {
                    assert!(price.get().is_none());
                    assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
                    let _ = peer.submit(page.target, IoIntent::Fetch(FetchPriority::Normal));
                    scope.flush(&mut peer);
                    transfer = io.issue_reads(None, 1).next();
                }
                worker.complete(result)?;
            }
            ScanWorkerProgress::Blocked(_) => break,
            ScanWorkerProgress::Yield => continue,
            other => panic!("unexpected progress before page completion: {other:?}"),
        }
    }
    assert_eq!(price.get(), Some(&0));
    assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
    scan.cancel();
    let (_, ack) = transfer.unwrap();
    ack.complete(Ok(PhysicalReadResult::new(
        BufferHandle::new_host(ByteBuffer::zeroed(4096)),
        None,
    )));
    assert_eq!(io.in_flight_bytes(), 0);
    Ok(())
}

#[test]
fn single_segment_path_evidence_uses_field_zones_without_lowering_field_plans() -> VortexResult<()>
{
    let item = DType::Primitive(PType::I64, Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["k"]), vec![item.clone()]),
        Nullability::NonNullable,
    );
    let stats = [1_i64, 2].map(|key| {
        Some(ZoneStats {
            min: Some(Scalar::from(key)),
            max: Some(Scalar::from(key)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        })
    });
    let facts = Arc::new(Facts {
        facts: Arc::new(ZoneFacts::column(
            ZoneBounds::Fixed {
                rows_per_zone: 2,
                row_count: 4,
            },
            root().bind(&item)?,
            stats.into(),
        )?),
        driver: thread::current().id(),
        decoded: OnceLock::new(),
    });
    // Plain `Plan::Struct` (no `Plan::Zoned` / `Plan::Deleted` wrapper): a 1-segment
    // filter must check `FieldSource::field_zones` before calling `field_plans`, which
    // panics in `Columns`.
    let plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(Columns(dtype.clone(), Some(facts))),
    });
    let scan = Scan::builder(
        plan,
        ScanRequest::new(
            Some(gt(col("k"), lit(7_i64)).bind(&dtype)?),
            Emit::project_all(&dtype),
        ),
        ScanOrder::RowOrdered,
    )?
    .start();
    let mut worker = scan.worker();
    let mut emitted = 0usize;
    for _ in 0..32 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                let result = thread::scope(|s| s.spawn(move || work.execute()).join().unwrap());
                worker.complete(result)?;
            }
            ScanWorkerProgress::Batch(_) => emitted += 1,
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Done => break,
            other => panic!("unexpected progress: {other:?}"),
        }
    }
    assert_eq!(emitted, 0);
    assert_eq!(worker.stats().static_zones_pruned, 2);
    Ok(())
}

#[test]
fn lazy_field_source_with_field_zones_preserves_per_field_plan_indexed() -> VortexResult<()> {
    #[derive(Debug)]
    struct NeverReadLeaf(DType);
    impl LeafNode for NeverReadLeaf {
        fn dtype(&self) -> &DType {
            &self.0
        }
        fn row_count(&self) -> u64 {
            4
        }
        fn reads(
            &self,
            _: &RowSet,
            _: &crate::plan::ReadBuffers,
            _: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            panic!("per-field Plan::Indexed should have rejected all rows before reads");
        }
        fn decode(
            &self,
            _: &RowSet,
            _: &ReadBuffers,
            _: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            panic!("per-field Plan::Indexed should have rejected all rows before decode")
        }
    }

    #[derive(Debug)]
    struct RejectAllIndex(Arc<AtomicUsize>);
    impl SecondaryIndex for RejectAllIndex {
        fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn BoundIndex>> {
            #[derive(Debug)]
            struct RejectBound(Arc<AtomicUsize>);
            impl BoundIndex for RejectBound {
                fn cost(&self) -> Option<EvidenceCost> {
                    Some(EvidenceCost::InMemory)
                }
                fn eval<'a>(
                    &'a self,
                    _: Range<u64>,
                    _: &'a mut IoContext<'_>,
                ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
                    self.0.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(IndexEvidence::Exact(RowSet::empty())) })
                }
            }
            Some(Box::new(RejectBound(Arc::clone(&self.0))))
        }
    }

    #[derive(Debug)]
    struct LazyIndexedFields {
        dtype: DType,
        item: DType,
        facts: Arc<Facts>,
        index_hits: Arc<AtomicUsize>,
    }
    impl FieldSource for LazyIndexedFields {
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn field_zones(&self, _: &BoundExpression, _: u64) -> Option<Arc<dyn ZoneSource>> {
            Some(Arc::clone(&self.facts) as Arc<dyn ZoneSource>)
        }
        // Intentionally leave `resident_field_plan` as `None` (lazy field lowering).
        fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let mut out = Vec::new();
            for id in masks.resolve_struct_indices(&self.dtype) {
                let leaf = Arc::new(Plan::Leaf(Arc::new(NeverReadLeaf(self.item.clone()))));
                let indexed = Arc::new(Plan::indexed(
                    leaf,
                    Arc::new(RejectAllIndex(Arc::clone(&self.index_hits))),
                ));
                out.push((id, indexed));
            }
            Ok(out)
        }
    }

    let item = DType::Primitive(PType::I64, Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["k"]), vec![item.clone()]),
        Nullability::NonNullable,
    );
    // Zone bounds `[1, 10]` do NOT prove or refute `k == 5`, so `field_zones` answers
    // without proving the conjunct; `Plan::Indexed` from `field_plans` must still run.
    let stats = [Some(ZoneStats {
        min: Some(Scalar::from(1_i64)),
        max: Some(Scalar::from(10_i64)),
        null_count: Some(0),
        nan_count: Some(0),
        is_exact: true,
    })];
    let facts = Arc::new(Facts {
        facts: Arc::new(ZoneFacts::column(
            ZoneBounds::Fixed {
                rows_per_zone: 4,
                row_count: 4,
            },
            root().bind(&item)?,
            stats.into(),
        )?),
        driver: thread::current().id(),
        decoded: OnceLock::new(),
    });
    let index_hits = Arc::new(AtomicUsize::new(0));
    let plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(LazyIndexedFields {
            dtype: dtype.clone(),
            item,
            facts,
            index_hits: Arc::clone(&index_hits),
        }),
    });
    let scan = Scan::builder(
        plan,
        ScanRequest::new(
            Some(eq(col("k"), lit(5_i64)).bind(&dtype)?),
            Emit::project_all(&dtype),
        ),
        ScanOrder::RowOrdered,
    )?
    .start();
    let mut worker = scan.worker();
    let mut emitted = 0usize;
    for _ in 0..32 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                let result = thread::scope(|s| s.spawn(move || work.execute()).join().unwrap());
                worker.complete(result)?;
            }
            ScanWorkerProgress::Batch(_) => emitted += 1,
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Done => break,
            other => panic!("unexpected progress: {other:?}"),
        }
    }
    assert_eq!(emitted, 0);
    assert_eq!(index_hits.load(Ordering::SeqCst), 1);
    Ok(())
}
