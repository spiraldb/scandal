use super::*;

#[derive(Debug)]
struct VirtualManifest {
    dtype: DType,
    first_directory: Arc<Plan>,
    directories: usize,
    materializations: AtomicUsize,
}

impl PartitionSource for VirtualManifest {
    fn partition_count(&self) -> usize {
        self.directories
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        self.materializations.fetch_add(1, Ordering::Relaxed);
        if idx != 0 {
            return Err(vortex_error::vortex_err!(
                "read past the first directory before opening a file"
            ));
        }
        Ok(Arc::clone(&self.first_directory))
    }
}

impl PartitionRowIndex for VirtualManifest {
    fn row_count(&self) -> u64 {
        self.directories as u64
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        idx as u64..idx as u64 + 1
    }
}

#[test]
fn discovery_opens_a_file_before_enumerating_sibling_directories() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let file = |i| {
        Arc::new(Plan::Lazy(Arc::new(IoBlockingLazy {
            split: false,
            object: scheduler.register(ObjectSpec::nvme(format!("mem://manifest/{i}"), Some(16))),
            dtype: dtype.clone(),
        })))
    };
    let manifest = Arc::new(VirtualManifest {
        dtype: dtype.clone(),
        first_directory: Plan::from_partitions(dtype.clone(), vec![file(0), file(1)]),
        directories: 1_000_000,
        materializations: AtomicUsize::new(0),
    });
    // A positional scan cannot place the two files using estimated offsets.
    // Check both the singleton and shared-run claim paths.
    for directories in [1, 1_000_000] {
        let source = Arc::new(VirtualManifest {
            dtype: dtype.clone(),
            directories,
            first_directory: Arc::clone(&manifest.first_directory),
            materializations: AtomicUsize::new(0),
        });
        let ordered = Scan::builder_with_scheduler(
            Plan::from_partition_source(source),
            ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_row_limit(1)
        .start();
        let Err(error) = ordered.worker().step() else {
            panic!("addressed an unopened directory");
        };
        assert!(
            error.to_string().contains("requires exact extent"),
            "{error}"
        );
    }
    let scan = Scan::builder_with_scheduler(
        Plan::from_partition_source(manifest.clone()),
        ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?
    .with_traversal_policy(TraversalPolicy::Unranked)
    .with_row_limit(1)
    .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
    .start();
    let mut first = scan.worker();
    let mut second = scan.worker();
    assert!(matches!(
        first.step_inline()?,
        ScanWorkerProgress::Blocked(_)
    ));
    assert!(matches!(
        second.step_inline()?,
        ScanWorkerProgress::Blocked(_)
    ));
    let mut reads = vec![];
    assert_eq!(scheduler.take_reads(4, &mut reads), 1);
    assert_eq!(manifest.materializations.load(Ordering::Relaxed), 1);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
    scan.cancel();
    scheduler.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(16)),
            None,
        )),
    );
    Ok(())
}

#[cfg(target_pointer_width = "64")]
#[derive(Debug)]
struct SparseTail {
    dtype: DType,
    probes: AtomicUsize,
    files: bool,
}

#[cfg(target_pointer_width = "64")]
impl PartitionSource for SparseTail {
    fn may_need_expansion_permit(&self) -> bool {
        self.files
    }

    fn partition_count(&self) -> usize {
        (1_usize << 32) + 1
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn partition_plan(&self, index: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        let (value, _, _, _) = TrackingLeaf::new(
            PrimitiveArray::from_iter([i64::try_from(index).unwrap()]).into_array(),
        );
        Ok(Arc::new(Plan::Struct {
            row_count: 1,
            fields: Arc::new(VecFieldSource {
                dtype: self.dtype.clone(),
                cols: vec![value],
            }),
        }))
    }
}

#[cfg(target_pointer_width = "64")]
impl PartitionRowIndex for SparseTail {
    fn row_count(&self) -> u64 {
        self.partition_count() as u64
    }

    fn partition_row_range(&self, index: usize) -> Range<u64> {
        assert!(
            self.probes.fetch_add(1, Ordering::Relaxed) < 100,
            "walked skipped children"
        );
        index as u64..index as u64 + 1
    }
}

#[cfg(target_pointer_width = "64")]
#[test]
fn singleton_survivor_seeks_directly_to_virtual_tail() -> VortexResult<()> {
    let last = 1_u64 << 32;
    for (order, files, survivor) in [
        (ScanOrder::Unordered, false, last),
        (ScanOrder::Unordered, true, last),
        (ScanOrder::RowOrdered, true, last),
        (ScanOrder::ReverseRowOrdered, true, 0),
        (ScanOrder::ReverseRowOrdered, false, last),
    ] {
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["x"]),
                vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        let data = Plan::from_partition_source(Arc::new(SparseTail {
            dtype: dtype.clone(),
            probes: AtomicUsize::new(0),
            files,
        }));
        let deleted = RowSet::from_ranges([0..survivor, survivor + 1..last + 1]);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scan = Scan::builder_with_scheduler(
            Arc::new(Plan::Deleted {
                data,
                deletes: Arc::new(StaticDeleteSource(deleted)),
            }),
            ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
            Arc::clone(&scheduler),
            order,
        )?
        .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
        .start();
        assert_eq!(
            drain_scan_i64(&scan, &scheduler)?,
            vec![i64::try_from(survivor).unwrap()]
        );
    }
    Ok(())
}

#[derive(Debug)]
struct AsyncLeafPartitions(ArrayRef, bool);

impl PartitionSource for AsyncLeafPartitions {
    fn partition_count(&self) -> usize {
        2
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn partition_plan(&self, index: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        if self.1 && index == 0 {
            return Ok(Arc::new(Plan::Empty {
                dtype: self.dtype().clone(),
            }));
        }
        let array = self.0.slice(index * 2..index * 2 + 2)?;
        Ok(Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(array)))))
    }
}

impl PartitionRowIndex for AsyncLeafPartitions {
    fn row_count(&self) -> u64 {
        4
    }

    fn partition_row_range(&self, index: usize) -> Range<u64> {
        let start = index as u64 * 2;
        start..start + 2
    }
}

#[test]
fn async_leaf_filter_dependencies_survive_on_demand_partitioning() -> VortexResult<()> {
    let parts = Arc::new(AsyncLeafPartitions(
        PrimitiveArray::from_iter([100_i64, 200, 200, 300]).into_array(),
        false,
    ));
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["x"]), vec![parts.dtype().clone()]),
        Nullability::NonNullable,
    );
    let stored = Plan::try_from_partitions(
        parts.dtype().clone(),
        vec![
            parts.partition_plan(0, None)?,
            parts.partition_plan(1, None)?,
        ],
    )?;
    for x in [stored, Plan::from_partition_source(parts)] {
        let input = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: dtype.clone(),
                cols: vec![x],
            }),
        });
        let predicate = eq(col("x"), lit(200_i64)).bind(&dtype)?;
        let program =
            ScanProgram::compile_emit(Some(predicate), Emit::Project(col("x").bind(&dtype)?));
        let (batches, _) = collect_all_batches(&Scan::open(
            input,
            ScanRequest::from_program(Arc::new(program)),
            ScanOrder::RowOrdered,
        )?)?;
        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        let mut values = Vec::new();
        for batch in batches {
            values.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>());
        }
        assert_eq!(values, [200, 200]);
    }
    Ok(())
}

#[test]
fn projected_field_cannot_compact_away_parent_positions() -> VortexResult<()> {
    let parts = Arc::new(AsyncLeafPartitions(
        PrimitiveArray::from_iter([100_i64, 200, 200, 300]).into_array(),
        true,
    ));
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["x"]), vec![parts.dtype().clone()]),
        Nullability::NonNullable,
    );
    let input = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![Plan::from_partition_source(parts)],
        }),
    });
    let program = ScanProgram::compile_emit(None, Emit::Project(col("x").bind(&dtype)?));
    let result = collect_all_batches(&Scan::open(
        input,
        ScanRequest::from_program(Arc::new(program)),
        ScanOrder::RowOrdered,
    )?);
    let Err(error) = result else {
        panic!("silently removed two positions from a projected field");
    };
    assert!(error.to_string().contains("pruned partition"), "{error}");
    Ok(())
}

#[test]
fn zero_prefetch_grant_skips_unrequested_list_elements() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits::default(),
        Some(crate::budget::SegmentBudget::new(0)),
    ));
    assert_eq!(scheduler.prefetch_headroom_bytes(), 0);
    let object = scheduler.register(ObjectSpec::nvme("mem://offsets", Some(12)));
    let offsets = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([0_u32, 1, 1_000_000]).into_array(),
        object: Some(object),
        byte_len: 12,
        decodes: Arc::default(),
    })));
    let (first, _, _, decoded) =
        TrackingLeaf::new(PrimitiveArray::from_iter([42_i64]).into_array());
    let parts = Arc::new(VirtualManifest {
        dtype: first.dtype().clone(),
        first_directory: first,
        directories: 1_000_000,
        materializations: AtomicUsize::new(0),
    });
    let list_type = DType::List(Arc::new(parts.dtype.clone()), Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["items"]), vec![list_type.clone()]),
        Nullability::NonNullable,
    );
    let items = Arc::new(Plan::List {
        row_count: 2,
        dtype: list_type,
        elements: Plan::from_partition_source(parts.clone()),
        mapping: ListMapping::Offsets(offsets),
        validity: None,
    });
    let data = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![items],
        }),
    });
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Deleted {
            data,
            deletes: Arc::new(StaticDeleteSource(RowSet::from_range(1..2))),
        }),
        ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
        scheduler.clone(),
        ScanOrder::RowOrdered,
    )?
    .start();
    let mut worker = scan.worker();
    let mut rows = 0;
    let mut reads = Vec::new();
    for _ in 0..32 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => rows += batch.len(),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                scheduler.take_reads(8, &mut reads);
                for read in reads.drain(..) {
                    assert_eq!(parts.materializations.load(Ordering::Relaxed), 0);
                    scheduler.complete(
                        read.id,
                        Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(ByteBuffer::zeroed(12)),
                            None,
                        )),
                    );
                }
            }
            ScanWorkerProgress::Done => {
                assert_eq!(rows, 1);
                assert_eq!(decoded.load(Ordering::Relaxed), 1);
                return Ok(());
            }
        }
    }
    panic!("no progress on a single surviving list")
}

#[derive(Debug)]
struct Manifest(Arc<Plan>);

impl LazyNode for Manifest {
    fn expansion_scope(&self) -> crate::plan::ExpansionScope {
        crate::plan::ExpansionScope::Container
    }

    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Estimated(self.0.row_domain().estimated_rows())
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        ready(Ok(self.0.clone())).boxed()
    }
}

#[test]
fn a_manifest_permit_cannot_open_every_file_in_a_directory() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let files = (0..4)
        .map(|i| {
            let object =
                scheduler.register(ObjectSpec::nvme(format!("mem://manifest/{i}"), Some(16)));
            Arc::new(Plan::Lazy(Arc::new(IoBlockingLazy {
                split: false,
                object,
                dtype: dtype.clone(),
            })))
        })
        .collect();
    let manifest = Arc::new(Plan::Lazy(Arc::new(Manifest(Plan::from_partitions(
        dtype.clone(),
        files,
    )))));
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let scan = Scan::builder_with_scheduler(
        manifest,
        request,
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?
    .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
    .with_expected_workers(2)
    .start();
    let mut workers = [scan.worker(), scan.worker()];
    for worker in &mut workers {
        assert!(matches!(
            worker.step_inline()?,
            ScanWorkerProgress::Blocked(_)
        ));
    }
    let mut reads = Vec::new();
    scheduler.take_reads(4, &mut reads);
    assert_eq!(reads.len(), 1);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
    Ok(())
}
