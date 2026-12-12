use super::*;
use crate::format::ScanNeeds;
use crate::scan::{DriveStep, InlineExecutor};

/// A directory knows the number of visits but no physical offsets.
#[derive(Debug)]
struct Deferred {
    children: Vec<Arc<Plan>>,
    visits: usize,
    opened: AtomicUsize,
    files: bool,
}

impl Deferred {
    fn new(children: Vec<Arc<Plan>>, files: bool) -> Self {
        Self {
            visits: children.len(),
            children,
            opened: AtomicUsize::new(0),
            files,
        }
    }
}

impl PartitionSource for Deferred {
    fn region_count(&self) -> usize {
        self.visits
    }

    fn may_open_files(&self) -> bool {
        self.files
    }

    fn dtype(&self) -> &DType {
        self.children[0].dtype()
    }

    fn materialize(&self, index: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        assert!(
            self.opened.fetch_add(1, Ordering::Relaxed) < 64,
            "unbounded discovery"
        );
        Ok(Arc::clone(&self.children[index % self.children.len()]))
    }
}

fn leaf(values: &[i64]) -> Arc<Plan> {
    TrackingLeaf::new(PrimitiveArray::from_iter(values.iter().copied()).into_array()).0
}

fn request(plan: &Plan) -> ScanSpec {
    ScanSpec::new(Arc::new(Blueprint::project_all(plan.dtype(), None)))
}

fn values(scan: &Scan) -> VortexResult<Vec<i64>> {
    let (batches, _) = collect_all_batches(scan)?;
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let mut result = Vec::new();
    for batch in batches {
        result.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>());
    }
    result.sort_unstable();
    Ok(result)
}

#[test]
fn deferred_visits_use_child_local_extents_and_delete_positions() -> VortexResult<()> {
    let deleted = Arc::new(Plan::Deleted {
        data: leaf(&[20, 21, 22, 23]),
        deletes: Arc::new(StaticDeleteSource(RowSet::from_range(1..3))),
    });
    let children = vec![leaf(&[10]), deleted, leaf(&[30, 31])];
    for files in [false, true] {
        for parts in [children.clone(), vec![Arc::clone(&children[1])]] {
            let stored = Plan::try_from_partitions(parts[0].dtype().clone(), parts.clone())?;
            let expected = values(&Scan::open(
                stored.clone(),
                request(&stored),
                OrderMode::Unordered,
            )?)?;
            let deferred = Plan::from_partition_source(Arc::new(Deferred::new(parts, files)));
            let scan = Scan::open(deferred.clone(), request(&deferred), OrderMode::Unordered)?;
            assert_eq!(values(&scan)?, expected);
        }
    }
    Ok(())
}

#[test]
fn deferred_positions_are_rejected_before_discovery() {
    for count in [1, 2] {
        let source = Arc::new(Deferred::new(vec![leaf(&[7]); count], true));
        let input = Plan::from_partition_source(source.clone());
        for mode in [
            OrderMode::RowOrdered,
            OrderMode::Reverse,
            OrderMode::Unordered,
        ] {
            let req = request(&input).with_needs(ScanNeeds {
                row_address: matches!(mode, OrderMode::Unordered),
                ..ScanNeeds::default()
            });
            let Err(error) = Scan::open(input.clone(), req, mode) else {
                panic!("assigned a position in a deferred directory")
            };
            assert!(
                error.to_string().contains("exact physical row counts"),
                "{error}"
            );
        }
        assert_eq!(source.opened.load(Ordering::Relaxed), 0);
    }
}

#[cfg(target_pointer_width = "64")]
#[test]
fn limit_stops_virtual_directory_after_nested_lazy_discovery() -> VortexResult<()> {
    let inner = Plan::from_partition_source(Arc::new(Deferred::new(vec![leaf(&[4, 5, 6])], false)));
    let file = Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
        dtype: inner.dtype().clone(),
        inner,
        recorded_filters: Arc::default(),
    })));
    let source = Arc::new(Deferred {
        visits: (1_usize << 32) + 1,
        ..Deferred::new(vec![file], true)
    });
    let input = Plan::from_partition_source(source.clone());
    let scan = Scan::builder(input.clone(), request(&input), OrderMode::WorkerOrdered)?
        .with_row_limit(2)
        .with_options(ScanOptions::new().with_max_scan_lazy_scouts(1))
        .start();
    assert_eq!(values(&scan)?, [4, 5]);
    assert_eq!(scan.admission().active_file_count, 0);
    Ok(())
}

#[test]
fn count_cannot_skip_an_unplaced_dictionary_codes_domain() {
    let codes = TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 0]).into_array()).0;
    let source = Arc::new(Deferred::new(vec![codes], false));
    let input = Arc::new(Plan::dict(
        Plan::from_partition_source(source.clone()),
        leaf(&[7]),
        true,
        ShareId(1),
    ));
    let count = Blueprint::compile_aggregates(None, vec![AggRequest::row_count()]);
    let scan = Scan::open(input, ScanSpec::new(Arc::new(count)), OrderMode::Unordered)
        .expect("valid scan");
    let Err(error) = collect_all_batches(&scan) else {
        panic!("COUNT(*) accepted an estimated zero for dictionary codes")
    };
    assert!(error.to_string().contains("dictionary codes"), "{error}");
    assert_eq!(source.opened.load(Ordering::Relaxed), 0);
}

#[test]
fn dictionary_projection_requires_a_placed_values_domain() {
    let codes = TrackingLeaf::new(PrimitiveArray::from_iter([1_u32, 0]).into_array()).0;
    let source = Arc::new(Deferred::new(vec![leaf(&[7]), leaf(&[8])], false));
    let input = Arc::new(Plan::dict(
        codes,
        Plan::from_partition_source(source.clone()),
        true,
        ShareId(2),
    ));
    let scan =
        Scan::open(input.clone(), request(&input), OrderMode::Unordered).expect("valid scan");
    let Err(error) = collect_all_batches(&scan) else {
        panic!("dictionary projection accepted an unplaced values mask")
    };
    assert!(error.to_string().contains("dictionary values"), "{error}");
    assert_eq!(source.opened.load(Ordering::Relaxed), 0);
}

#[derive(Debug)]
struct UnreachableDeletes;

impl DeleteSource for UnreachableDeletes {
    fn fetch_deleted<'a>(
        &'a self,
        _: &'a RowSet,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        panic!("submitted a delete mask without physical positions")
    }
}

#[test]
fn delete_preload_rejects_unplaced_positions_before_fetch() {
    let source = Arc::new(Deferred::new(vec![leaf(&[7])], false));
    let input = Arc::new(Plan::Deleted {
        data: Plan::from_partition_source(source.clone()),
        deletes: Arc::new(UnreachableDeletes),
    });
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let Some(Err(error)) = input.preload_deletes(&mut io).now_or_never() else {
        panic!("preload should reject unplaced positions immediately")
    };
    assert!(error.to_string().contains("positional deletes"), "{error}");
    assert_eq!(source.opened.load(Ordering::Relaxed), 0);
}

#[derive(Debug)]
struct EmptyManifest(AtomicUsize);

impl PartitionSource for EmptyManifest {
    fn region_count(&self) -> usize {
        1_000_000
    }

    fn dtype(&self) -> &DType {
        &DType::Null
    }

    fn materialize(&self, _: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        assert!(
            self.0.fetch_add(1, Ordering::Relaxed) < 1024,
            "planner starved host"
        );
        Ok(Arc::new(Plan::Empty { dtype: DType::Null }))
    }
}

#[test]
fn synchronous_pruning_yields_and_observes_cancellation() -> VortexResult<()> {
    let manifest = Arc::new(EmptyManifest(AtomicUsize::new(0)));
    let input = Plan::from_partition_source(manifest.clone());
    let scan = Scan::builder(input.clone(), request(&input), OrderMode::Unordered)?.start();
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    assert!(matches!(
        worker.drive(&mut ctx, &mut InlineExecutor)?,
        DriveStep::Yield
    ));
    let first_turn = manifest.0.load(Ordering::Relaxed);
    assert!(first_turn > 0);
    scan.cancel();
    assert!(matches!(
        worker.drive(&mut ctx, &mut InlineExecutor)?,
        DriveStep::Done
    ));
    assert_eq!(manifest.0.load(Ordering::Relaxed), first_turn);
    Ok(())
}

#[derive(Debug)]
struct SelectedGroups(IoBlockingLazy);

impl LazyNode for SelectedGroups {
    fn is_unopened_file(&self) -> bool {
        false
    }
    fn row_count(&self) -> u64 {
        2
    }
    fn has_exact_row_count(&self) -> bool {
        true
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn expand<'a>(
        &'a self,
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.0.expand(request, io)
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
    let groups = SelectedGroups(IoBlockingLazy {
        split: true,
        object,
        dtype: dtype.clone(),
    });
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
        OrderMode::Unordered,
    )?
    .with_options(ScanOptions::new().with_max_scan_lazy_scouts(1))
    .start();
    let mut owner = scan.worker();
    let mut peer = scan.worker();
    assert!(matches!(owner.step()?, Progress::Blocked(_)));
    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(2, &mut reads), 1);
    assert_eq!(scan.admission().active_file_count, 1);
    let Progress::Blocked(wait) = peer.step()? else {
        panic!("pending selected discovery can still publish work");
    };
    assert!(!wait.has_advanced());
    drop(owner);
    assert!(wait.has_advanced());
    assert!(matches!(peer.step()?, Progress::Blocked(_)));
    assert_eq!(scan.admission().active_file_count, 1);
    scheduler.complete(
        reads[0].id,
        Ok(ReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(16)),
            None,
        )),
    );
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut actual = Vec::new();
    for _ in 0..32 {
        match peer.step()? {
            Progress::Batch(batch) => {
                let fields = batch.execute::<StructArray>(&mut ctx)?;
                let x = fields
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                actual.extend_from_slice(x.as_slice::<i64>());
            }
            Progress::Yield => continue,
            Progress::Blocked(_) => panic!("only read already completed"),
            Progress::Done => {
                assert_eq!(actual, [20]);
                let drained = scan.admission();
                assert_eq!(drained.active_file_count, 0);
                assert_eq!(drained.peak_file_count, 1);
                assert_eq!(drained.scheduler.submitted_bytes, 0);
                return Ok(());
            }
        }
    }
    panic!("selected run did not drain")
}
