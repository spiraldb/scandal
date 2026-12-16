//! PendingSubtree ownership and physical extent across metadata and payload boundaries.
use super::*;
use crate::plan::{MetadataSource, PruneDecision};
use vortex_error::vortex_err;

#[derive(Debug)]
struct SelectedGroups(IoBlockingLazy, [i64; 2]);

mod ordered;

impl LazyNode for SelectedGroups {
    fn expansion_scope(&self) -> crate::plan::ExpansionScope {
        crate::plan::ExpansionScope::Inherited
    }

    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(2)
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.0.expand_values(io, self.1)
    }
}

#[test]
fn pending_selected_groups_survive_worker_retirement() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let object = scheduler.register(ObjectSpec::nvme("mem://selected", Some(16)));
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let groups = SelectedGroups(
        IoBlockingLazy {
            split: true,
            object,
            dtype: dtype.clone(),
        },
        [10, 20],
    );
    let file = Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
        dtype,
        recorded_filters: Arc::default(),
        inner: Arc::new(Plan::Deleted {
            data: Arc::new(Plan::Lazy(Arc::new(groups))),
            deletes: Arc::new(StaticDeleteSource(RowSet::from_range(0..1))),
        }),
    })));
    let scan = Scan::builder_with_scheduler(
        file.clone(),
        request(&file),
        scheduler.clone(),
        ScanOrder::Unordered,
    )?
    .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
    .start();
    let mut owner = scan.worker();
    let mut peer = scan.worker();
    assert!(matches!(
        owner.step_inline()?,
        ScanWorkerProgress::Blocked(_)
    ));
    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(2, &mut reads), 1);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
    let ScanWorkerProgress::Blocked(wait) = peer.step_inline()? else {
        panic!("pending selected discovery can still publish work");
    };
    assert!(!wait.has_advanced());
    drop(owner);
    assert!(wait.has_advanced());
    assert!(matches!(
        peer.step_inline()?,
        ScanWorkerProgress::Blocked(_)
    ));
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
    scheduler.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(16)),
            None,
        )),
    );
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut actual = Vec::new();
    for _ in 0..32 {
        match peer.step()? {
            ScanWorkerProgress::Compute(work) => {
                peer.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => {
                let fields = batch.execute::<StructArray>(&mut ctx)?;
                let x = fields
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                actual.extend_from_slice(x.as_slice::<i64>());
            }
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Blocked(_) => panic!("only read already completed"),
            ScanWorkerProgress::Done => {
                assert_eq!(actual, [20]);
                let drained = scan.resource_snapshot();
                assert_eq!(drained.active_expansion_permits, 0);
                assert_eq!(drained.peak_expansion_permits, 1);
                assert_eq!(drained.scheduler.in_flight_bytes, 0);
                return Ok(());
            }
        }
    }
    panic!("selected run did not drain")
}

#[derive(Debug)]
struct Descriptor {
    inner: Arc<Plan>,
    decision: PruneDecision,
    exact: bool,
}

impl LazyNode for Descriptor {
    fn metadata_source(&self) -> Option<&dyn MetadataSource> {
        Some(self)
    }

    fn row_domain(&self) -> crate::RowDomain {
        if self.exact {
            crate::RowDomain::Exact(4)
        } else {
            crate::RowDomain::Estimated(0)
        }
    }
    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }
    fn prune(&self, _: &SubtreeDemand) -> PruneDecision {
        self.decision
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        panic!("expanded descriptor without discovery")
    }
}

impl MetadataSource for Descriptor {
    fn load<'a>(
        &'a self,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        if self.decision == PruneDecision::CannotMatch {
            return ready(Err(vortex_err!("opened pruned descriptor"))).boxed();
        }
        let opened: Arc<dyn LazyNode> = Arc::new(QueryRecordingLazyFile {
            dtype: self.dtype().clone(),
            inner: self.inner.clone(),
            recorded_filters: Arc::default(),
        });
        ready(Ok(opened)).boxed()
    }
}

fn selected_descriptor(decision: PruneDecision, rows: usize) -> VortexResult<Vec<i64>> {
    let file = Descriptor {
        inner: leaf(&[10, 20, 30, 40][..rows]),
        decision,
        exact: true,
    };
    let input = Arc::new(Plan::Deleted {
        data: Arc::new(Plan::Lazy(Arc::new(file))),
        deletes: Arc::new(StaticDeleteSource(RowSet::from_range(3..4))),
    });
    values(&Scan::open(
        input.clone(),
        request(&input),
        ScanOrder::Unordered,
    )?)
}

#[test]
fn selected_descriptor_prunes_before_required_open() -> VortexResult<()> {
    assert!(selected_descriptor(PruneDecision::CannotMatch, 4)?.is_empty());
    assert_eq!(
        selected_descriptor(PruneDecision::MayMatch, 4)?,
        [10, 20, 30]
    );
    Ok(())
}

#[test]
fn selected_open_preserves_the_entire_physical_extent() {
    for rows in [3, 0] {
        let error = selected_descriptor(PruneDecision::MayMatch, rows).unwrap_err();
        assert!(error.to_string().contains("physical"), "{error}");
    }
}

#[derive(Debug)]
struct InvalidTail {
    data: Arc<Plan>,
    wrong_lookup: bool,
}

impl PartitionRowIndex for InvalidTail {
    fn row_count(&self) -> u64 {
        2
    }
    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        if idx == 0 {
            0..1
        } else if self.wrong_lookup {
            1..2
        } else {
            1..3
        }
    }
    fn partition_index_at_row(&self, _: u64) -> Option<usize> {
        Some(1)
    }
}

impl PartitionSource for InvalidTail {
    fn partition_count(&self) -> usize {
        2
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }
    fn dtype(&self) -> &DType {
        self.data.dtype()
    }
    fn partition_plan(&self, i: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        assert_eq!(i, 0, "bad placement reached materialization");
        Ok(self.data.clone())
    }
}

#[test]
fn prefix_keeps_the_next_claim_until_demand_checks_its_seams() -> VortexResult<()> {
    for limit in [Some(1), Some(2), None] {
        let input = Plan::from_partition_source(Arc::new(InvalidTail {
            data: leaf(&[7]),
            wrong_lookup: false,
        }));
        let mut builder = Scan::builder(input.clone(), request(&input), ScanOrder::RowOrdered)?
            .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1));
        if let Some(n) = limit {
            builder = builder.with_row_limit(n);
        }
        let scan = builder.start();
        let mut worker = scan.worker();
        let mut peer = scan.worker();
        let mut rows = 0;
        let mut outcome = None;
        for _ in 0..16 {
            match worker.step() {
                Ok(ScanWorkerProgress::Compute(work)) => worker.complete(work.execute())?,
                Ok(ScanWorkerProgress::Batch(batch)) => rows += batch.len(),
                Ok(ScanWorkerProgress::Yield) => continue,
                Ok(ScanWorkerProgress::Done) => {
                    outcome = Some(Ok(rows));
                    break;
                }
                Err(e) => {
                    outcome = Some(Err(e));
                    break;
                }
                Ok(ScanWorkerProgress::Blocked(_)) => panic!("no outstanding I/O or peer"),
            }
        }
        let outcome = outcome.expect("prefix failed to retire");
        if limit == Some(1) {
            assert_eq!(outcome?, 1);
        } else {
            let error = outcome.unwrap_err();
            assert!(error.to_string().contains("invalid span"), "{error}");
            assert!(matches!(peer.step(),Err(e) if e.to_string().contains("invalid span")));
        }
    }
    Ok(())
}

#[test]
fn sparse_seeks_must_prove_containment_before_retiring_gaps() {
    let source: Arc<dyn PartitionSource> = Arc::new(InvalidTail {
        data: leaf(&[7]),
        wrong_lookup: true,
    });
    let error = Plan::sequence_window(&source, 0..1).unwrap_err();
    assert!(
        error.to_string().contains("invalid partition lookup"),
        "{error}"
    );
    for order in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
        let input = Arc::new(Plan::Deleted {
            data: Plan::from_partition_source(Arc::new(InvalidTail {
                data: leaf(&[7]),
                wrong_lookup: true,
            })),
            deletes: Arc::new(StaticDeleteSource(RowSet::from_range(1..2))),
        });
        let scan = Scan::open(input.clone(), request(&input), order).unwrap();
        let error = values(&scan).unwrap_err();
        assert!(
            error.to_string().contains("invalid partition lookup"),
            "{error}"
        );
    }
}
