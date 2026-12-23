//! A partial or its residual can arrive before an earlier sibling has decoded.

mod continuations;

use vortex_array::aggregate_fn::EmptyOptions;
use vortex_array::aggregate_fn::fns::first::First;
use vortex_array::aggregate_fn::fns::last::Last;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;

use super::*;
use crate::plan::ExpansionScope;
use crate::scan::ScanWorker;

#[derive(Debug)]
enum LaterFact {
    Selectors,
    Max,
}

impl ZoneSource for LaterFact {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count: 2,
        }
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        zones: &'a ZoneSelection,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        let out = requests
            .iter()
            .map(|request| {
                let partial = match self {
                    Self::Selectors if request.func().is::<First>() => {
                        Some(Scalar::primitive(7_i64, Nullability::Nullable))
                    }
                    Self::Selectors if request.func().is::<Last>() => {
                        Some(Scalar::primitive(8_i64, Nullability::Nullable))
                    }
                    Self::Max if request.func().is::<Max>() => Some(Scalar::from(9_i64)),
                    _ => None,
                };
                vec![partial; zones.selected_count()]
            })
            .collect();
        ready(Ok(out)).boxed()
    }
}

fn leaf(object: Option<ObjectId>, values: [i64; 2]) -> Arc<Plan> {
    array_leaf(object, PrimitiveArray::from_iter(values).into_array())
}

fn array_leaf(object: Option<ObjectId>, arr: ArrayRef) -> Arc<Plan> {
    Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr,
        object,
        byte_len: 4096,
        decodes: Arc::default(),
    })))
}

struct Siblings {
    scheduler: Arc<IoScheduler>,
    early: ObjectId,
    late: ObjectId,
}

impl Siblings {
    fn new() -> Self {
        let budget = crate::budget::SegmentBudget::new(1024 * 1024);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget)));
        let early = scheduler.register(ObjectSpec::nvme("mem://early", Some(4096)));
        let late = scheduler.register(ObjectSpec::nvme("mem://late", Some(4096)));
        Self {
            scheduler,
            early,
            late,
        }
    }

    fn run(
        &self,
        plan: Arc<Plan>,
        measures: Vec<AggRequest>,
        completion_order: &[ObjectId],
    ) -> VortexResult<()> {
        let request = ScanProgram::compile_aggregates(None, measures);
        let scan = Scan::open_with_scheduler(
            plan,
            ScanRequest::from_program(Arc::new(request)),
            Arc::clone(&self.scheduler),
            ScanOrder::Unordered,
        )?;
        let mut worker = scan.worker();
        let mut pending = Vec::new();
        let mut completed = Vec::new();
        for _ in 0..256 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Batch(_) => panic!("unexpected batch from scalar reduction"),
                ScanWorkerProgress::Blocked(_) => {
                    self.scheduler.take_reads(2, &mut pending);
                    let expected = completion_order[completed.len()];
                    if completed.is_empty() && expected == self.late {
                        assert!(
                            pending.iter().any(|r| r.object == self.early),
                            "the prefix read must already be in flight"
                        );
                    }
                    let index = pending
                        .iter()
                        .position(|r| r.object == expected)
                        .expect("blocked without the requested read in flight");
                    let read = pending.swap_remove(index);
                    let buf = BufferHandle::new_host(ByteBuffer::zeroed(read.read.len()));
                    self.scheduler
                        .complete(read.id, Ok(PhysicalReadResult::new(buf, None)));
                    completed.push(read.object);
                }
                ScanWorkerProgress::Done => {
                    assert_eq!(
                        worker.finish_aggregates()?,
                        [
                            Scalar::primitive(3_i64, Nullability::Nullable),
                            Scalar::primitive(8_i64, Nullability::Nullable),
                            Scalar::primitive(9_i64, Nullability::Nullable),
                        ]
                    );
                    assert_eq!(completed, completion_order);
                    assert!(pending.is_empty());
                    return Ok(());
                }
            }
        }
        panic!("scalar reduction failed to finish")
    }
}

#[test]
fn floating_sum_permission_releases_the_suffix_while_the_prefix_is_blocked() -> VortexResult<()> {
    for parallel in [false, true] {
        let io = Siblings::new();
        let decoded = Arc::new(AtomicUsize::new(0));
        let part = |object, value| {
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([value]).into_array(),
                object: Some(object),
                byte_len: 4096,
                decodes: decoded.clone(),
            })))
        };
        let dtype = DType::Primitive(PType::F64, Nullability::NonNullable);
        let req = AggRequest::root(
            dtype.clone(),
            SumV2.bind(NumericalAggregateOpts::include_nans()),
        );
        let request = ScanRequest::new(None, Emit::scalar_aggregate(vec![req]))
            .with_reorderable_aggregates(|r| parallel && r.is_floating_sum());
        let scan = Scan::open_with_scheduler(
            Plan::from_partitions(dtype, vec![part(io.early, 0.25_f64), part(io.late, 0.5)]),
            request,
            io.scheduler.clone(),
            ScanOrder::Unordered,
        )?;
        let mut worker = scan.worker();
        let mut pending = Vec::new();
        let mut completed = 0;
        for _ in 0..32 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Blocked(_) => {
                    io.scheduler.take_reads(2, &mut pending);
                    if completed == 0 {
                        assert_eq!(pending.len(), if parallel { 2 } else { 1 });
                    }
                    if parallel && completed == 1 {
                        // No queue of retained payloads behind the straggler.
                        let budget = io.scheduler.budget().expect("bounded scheduler");
                        assert_eq!(decoded.load(Ordering::Relaxed), 1);
                        assert!(budget.active_bytes() <= 4096);
                        assert_eq!(budget.resident_bytes(), 0);
                    }
                    let object = if parallel == (completed == 0) {
                        io.late
                    } else {
                        io.early
                    };
                    let index = pending
                        .iter()
                        .position(|read| read.object == object)
                        .expect("read in flight");
                    let read = pending.swap_remove(index);
                    let buf = BufferHandle::new_host(ByteBuffer::zeroed(read.read.len()));
                    io.scheduler
                        .complete(read.id, Ok(PhysicalReadResult::new(buf, None)));
                    completed += 1;
                }
                ScanWorkerProgress::Batch(_) => panic!("unexpected aggregate batch"),
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(completed, 2);
        assert_eq!(
            worker.finish_aggregates()?[0].as_primitive().as_::<f64>(),
            Some(0.75)
        );
    }
    Ok(())
}

#[test]
fn later_sibling_partial_cannot_overtake_blocked_first() -> VortexResult<()> {
    let io = Siblings::new();
    let earlier = leaf(Some(io.early), [3, 9]);
    let later = Arc::new(Plan::zoned(
        leaf(Some(io.late), [7, 8]),
        Arc::new(LaterFact::Selectors),
    ));
    let dtype = earlier.dtype().clone();
    let measures = selectors_and_max(&dtype);
    let plan = Plan::from_partitions(dtype, vec![earlier, later]);
    io.run(plan, measures, &[io.early, io.late])
}

#[test]
fn selectors_overlap_file_reads_and_reduce_reverse_completions() -> VortexResult<()> {
    let io = Siblings::new();
    let earlier = leaf(Some(io.early), [3, 9]);
    let later = leaf(Some(io.late), [7, 8]);
    let dtype = earlier.dtype().clone();
    let measures = selectors_and_max(&dtype);
    let plan = Plan::from_partitions(dtype, vec![earlier, later]);
    io.run(plan, measures, &[io.late, io.early])
}

#[test]
fn later_sibling_residual_cannot_overtake_blocked_first() -> VortexResult<()> {
    let io = Siblings::new();
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable); 2],
        ),
        Nullability::NonNullable,
    );
    let partition = |a, b| {
        Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: dtype.clone(),
                cols: vec![a, b],
            }),
        })
    };
    let earlier = partition(leaf(Some(io.early), [3, 1]), leaf(None, [2, 4]));
    // Folding MAX(b) removes the later partition's only I/O dependency.
    // Its in-memory FIRST(a) must still follow the blocked earlier FIRST(a).
    let later = Arc::new(Plan::zoned(
        partition(leaf(None, [7, 8]), leaf(Some(io.late), [5, 9])),
        Arc::new(LaterFact::Max),
    ));
    let measures = vec![
        AggRequest::top_field(&dtype, FieldOrdinal(0), First.bind(EmptyOptions))?,
        AggRequest::top_field(&dtype, FieldOrdinal(0), Last.bind(EmptyOptions))?,
        AggRequest::top_field(
            &dtype,
            FieldOrdinal(1),
            Max.bind(NumericalAggregateOpts::default()),
        )?,
    ];
    let plan = Plan::from_partitions(dtype, vec![earlier, later]);
    io.run(plan, measures, &[io.early])
}

fn selectors_and_max(dtype: &DType) -> Vec<AggRequest> {
    vec![
        AggRequest::root(dtype.clone(), First.bind(EmptyOptions)),
        AggRequest::root(dtype.clone(), Last.bind(EmptyOptions)),
        AggRequest::root(dtype.clone(), Max.bind(NumericalAggregateOpts::default())),
    ]
}

fn selector_scan(plan: Arc<Plan>) -> Scan {
    let mut measures = selectors_and_max(plan.dtype());
    measures.push(AggRequest::row_count());
    let request = ScanProgram::compile_aggregates(None, measures);
    Scan::open(
        plan,
        ScanRequest::from_program(Arc::new(request)),
        ScanOrder::Unordered,
    )
    .expect("valid scan")
}

fn expected(rows: u64) -> [Scalar; 4] {
    [
        Scalar::primitive(3_i64, Nullability::Nullable),
        Scalar::primitive(8_i64, Nullability::Nullable),
        Scalar::primitive(9_i64, Nullability::Nullable),
        Scalar::from(rows),
    ]
}

#[test]
fn selectors_skip_null_extremes_around_nested_lazy_prefix_and_resident_suffix() -> VortexResult<()>
{
    let nullable = |values: [Option<i64>; 2]| {
        array_leaf(None, PrimitiveArray::from_option_iter(values).into_array())
    };
    let last = nullable([Some(9), Some(8)]);
    let dtype = last.dtype().clone();
    let lazy = |value| {
        Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
            dtype: dtype.clone(),
            inner: nullable([Some(value), Some(1)]),
            recorded_filters: Arc::default(),
        })))
    };
    let prefix = Plan::from_partitions(dtype.clone(), vec![lazy(3), lazy(4)]);
    let scan = selector_scan(Plan::from_partitions(
        dtype,
        vec![nullable([None; 2]), prefix, last, nullable([None; 2])],
    ));
    let mut worker = scan.worker();
    for _ in 0..256 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Batch(_) => panic!("unexpected batch from scalar reduction"),
            ScanWorkerProgress::Done => {
                assert_eq!(worker.finish_aggregates()?, expected(10));
                return Ok(());
            }
        }
    }
    panic!("nested reduction failed to finish")
}

#[test]
fn selectors_survive_reverse_worker_completion_and_registration_order_merge() -> VortexResult<()> {
    let prefix = leaf(None, [3, 1]);
    let plan = Plan::from_partitions(prefix.dtype().clone(), vec![prefix, leaf(None, [9, 8])]);
    let scan = selector_scan(plan);
    // A host merges accumulators in registration order. The last worker
    // happens to poll first, then stalls while its peer can run the suffix.
    let mut peer = scan.worker();
    let mut owner = scan.worker();
    let ScanWorkerProgress::Compute(work) = owner.step()? else {
        panic!("expected resident prefix computation");
    };
    let mut peer_done = false;
    match peer.step()? {
        ScanWorkerProgress::Yield => {}
        ScanWorkerProgress::Compute(suffix) => peer.complete(suffix.execute())?,
        ScanWorkerProgress::Blocked(_) => {} // Serializing an ordered reduction is also legal.
        ScanWorkerProgress::Done => peer_done = true,
        ScanWorkerProgress::Batch(_) => panic!("unexpected batch from scalar reduction"),
    }
    owner.complete(work.execute())?;
    assert_eq!(finish_pair(owner, peer, peer_done)?, expected(4));
    Ok(())
}

fn finish_pair(
    mut owner: ScanWorker,
    mut peer: ScanWorker,
    mut peer_done: bool,
) -> VortexResult<Vec<Scalar>> {
    let mut owner_done = false;
    for _ in 0..256 {
        for (worker, done) in [(&mut owner, &mut owner_done), (&mut peer, &mut peer_done)] {
            if !*done {
                match worker.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        worker.complete(work.execute())?;
                        continue;
                    }
                    ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
                    ScanWorkerProgress::Batch(_) => {
                        panic!("unexpected batch from scalar reduction")
                    }
                    ScanWorkerProgress::Done => *done = true,
                }
            }
        }
        if owner_done && peer_done {
            let mut state = peer.take_accumulators()?;
            state.merge_from(&mut owner.take_accumulators()?)?;
            return state.finish();
        }
    }
    panic!("two-worker reduction failed to finish")
}

fn singleton(value: i64) -> Arc<Plan> {
    array_leaf(None, PrimitiveArray::from_iter([value]).into_array())
}

fn checked_sum_scan(parts: Vec<Arc<Plan>>) -> Scan {
    let dtype = parts[0].dtype().clone();
    let sum = AggRequest::root(dtype.clone(), SumV2.bind(NumericalAggregateOpts::default()));
    let request = ScanProgram::compile_aggregates(None, vec![sum]);
    Scan::open(
        Plan::from_partitions(dtype, parts),
        ScanRequest::from_program(Arc::new(request)),
        ScanOrder::Unordered,
    )
    .expect("valid scan")
}

fn assert_sum_overflow(result: VortexResult<Vec<Scalar>>) {
    let err = result.expect_err("the resident -1 masked an earlier signed overflow");
    assert!(
        err.to_string()
            .contains("Arithmetic overflow in SUM aggregate"),
        "{err}"
    );
}

#[test]
fn checked_sum_finishes_both_lazy_siblings_before_resident_suffix() -> VortexResult<()> {
    let lazy = |value| {
        let inner = singleton(value);
        Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
            dtype: inner.dtype().clone(),
            inner,
            recorded_filters: Arc::default(),
        })))
    };
    let suffix = singleton(-1);
    let prefix = Plan::from_partitions(suffix.dtype().clone(), vec![lazy(i64::MAX), lazy(1)]);
    let scan = checked_sum_scan(vec![prefix, suffix]);
    let mut worker = scan.worker();
    for _ in 0..256 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Batch(_) => panic!("unexpected batch from scalar reduction"),
            ScanWorkerProgress::Done => {
                assert_sum_overflow(worker.finish_aggregates());
                return Ok(());
            }
        }
    }
    panic!("nested checked sum failed to finish")
}

#[derive(Default)]
struct ReductionWake(std::sync::atomic::AtomicBool);
impl std::task::Wake for ReductionWake {
    fn wake(self: Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }
}

#[test]
fn checked_sum_cannot_dispatch_past_outstanding_compute() -> VortexResult<()> {
    let scan = checked_sum_scan(vec![singleton(i64::MAX), singleton(1), singleton(-1)]);
    let mut peer = scan.worker();
    let mut owner = scan.worker();
    let ScanWorkerProgress::Compute(first) = owner.step()? else {
        panic!("expected resident prefix computation");
    };
    for _ in 0..8 {
        let mut idle = scan.worker();
        let ScanWorkerProgress::Blocked(wait) = idle.step()? else {
            panic!("ordered reduction already owned")
        };
        let host = Arc::new(ReductionWake::default());
        let _subscription = wait.register_scoped(host.clone().into()).expect("park");
        drop(idle);
        assert_eq!(
            Arc::strong_count(&host),
            1,
            "retired peer retained its host"
        );
    }
    // Reducing [1, -1] separately would yield zero and hide MAX + 1.
    assert!(matches!(owner.step()?, ScanWorkerProgress::Blocked(_)));
    let ScanWorkerProgress::Blocked(turnover) = peer.step()? else {
        panic!("peer overtook outstanding checked sum")
    };
    let host = Arc::new(ReductionWake::default());
    let _registration = turnover.register_scoped(host.clone().into()).expect("park");
    owner.complete(first.execute())?;
    assert!(
        !turnover.has_advanced(),
        "ordinary work must not wake parked peers"
    );
    assert_sum_overflow(finish_pair(owner, peer, false));
    assert!(turnover.has_advanced());
    assert!(host.0.load(std::sync::atomic::Ordering::Acquire));
    Ok(())
}

#[test]
fn checked_sum_handoff_preserves_prior_prefix() -> VortexResult<()> {
    let scan = checked_sum_scan(vec![singleton(i64::MAX), singleton(1), singleton(-1)]);
    let mut owner = scan.worker();
    let mut peer = scan.worker();
    assert!(matches!(owner.step_inline()?, ScanWorkerProgress::Yield));
    assert!(owner.take_accumulators().is_err());
    assert!(owner.finish_aggregates().is_err());
    let ScanWorkerProgress::Blocked(waiter) = peer.step()? else {
        panic!("scan still has an owner")
    };
    drop(owner);
    assert!(waiter.has_advanced());
    for _ in 0..32 {
        if let ScanWorkerProgress::Done = peer.step_inline()? {
            assert_sum_overflow(peer.finish_aggregates());
            return Ok(());
        }
    }
    panic!("replacement worker failed to finish")
}

#[derive(Debug)]
struct Manifest(Arc<Plan>, bool);
impl LazyNode for Manifest {
    fn expansion_scope(&self) -> ExpansionScope {
        if self.1 {
            ExpansionScope::Independent
        } else {
            ExpansionScope::Container
        }
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn row_domain(&self) -> crate::RowDomain {
        self.0.row_domain()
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
fn nested_directory_cannot_revoke_an_opaque_parent_expansion_permit() -> VortexResult<()> {
    for resident in [true, false] {
        let opaque = |inner: Arc<Plan>| {
            Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
                dtype: inner.dtype().clone(),
                inner,
                recorded_filters: Arc::default(),
            })))
        };
        let dtype = singleton(7).dtype().clone();
        let prefix = Plan::from_partitions(
            dtype.clone(),
            vec![opaque(singleton(11)), opaque(singleton(22))],
        );
        let directory = Arc::new(Plan::Lazy(Arc::new(Manifest(prefix, resident))));
        let input = opaque(Plan::from_partitions(
            dtype.clone(),
            vec![directory, singleton(33)],
        ));
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
        let scan = Scan::builder(input, request, ScanOrder::RowOrdered)?
            .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .start();
        let mut worker = scan.worker();
        let mut values = Vec::new();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        for _ in 0..32 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Batch(batch) => values.extend_from_slice(
                    batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>(),
                ),
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
        }
        assert_eq!(values, [11, 22, 33]);
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
        assert_eq!(scan.resource_snapshot().peak_expansion_permits, 1);
    }
    Ok(())
}

#[test]
fn checked_sum_inherits_one_expansion_permit_through_nested_files() -> VortexResult<()> {
    let lazy = |inner: Arc<Plan>| {
        Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
            dtype: inner.dtype().clone(),
            inner,
            recorded_filters: Arc::default(),
        })))
    };
    let suffix = singleton(-1);
    let dtype = suffix.dtype().clone();
    let prefix = Plan::from_partitions(
        dtype.clone(),
        vec![lazy(singleton(i64::MAX)), lazy(singleton(1))],
    );
    // An intermediate directory cannot release the opaque parent's expansion permit.
    let prefix = Arc::new(Plan::Lazy(Arc::new(Manifest(prefix, false))));
    let manifest = lazy(Plan::from_partitions(dtype.clone(), vec![prefix, suffix]));
    let sum = AggRequest::root(dtype, SumV2.bind(NumericalAggregateOpts::default()));
    let request = ScanProgram::compile_aggregates(None, vec![sum]);
    let scan = Scan::builder(
        manifest,
        ScanRequest::from_program(Arc::new(request)),
        ScanOrder::Unordered,
    )?
    .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
    .start();
    let mut worker = scan.worker();
    for _ in 0..256 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Batch(_) => panic!("unexpected batch from scalar reduction"),
            ScanWorkerProgress::Done => {
                assert_eq!(scan.resource_snapshot().peak_expansion_permits, 1);
                assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
                assert_sum_overflow(worker.finish_aggregates());
                return Ok(());
            }
        }
    }
    panic!("nested checked sum stalled with a single expansion permit")
}

#[test]
fn cancellation_wakes_the_compute_owner_and_its_peer() -> VortexResult<()> {
    let scan = checked_sum_scan(vec![singleton(1), singleton(2)]);
    let mut owner = scan.worker();
    let mut peer = scan.worker();
    let ScanWorkerProgress::Compute(_first) = owner.step()? else {
        panic!("missing first compute")
    };
    let ScanWorkerProgress::Blocked(a) = owner.step()? else {
        panic!("compute still outstanding")
    };
    let ScanWorkerProgress::Blocked(b) = peer.step()? else {
        panic!("scan still owned")
    };
    scan.cancel();
    assert!(a.has_advanced() && b.has_advanced());
    assert!(matches!(peer.step()?, ScanWorkerProgress::Done));
    assert!(matches!(owner.step()?, ScanWorkerProgress::Done));
    Ok(())
}

// One i64 is provably reorderable. Two unrestricted i64s require an
// exclusive prefix. Both scans have a single host operation and sum to 17.
fn final_sums() -> [Scan; 2] {
    [
        checked_sum_scan(vec![singleton(17)]),
        checked_sum_scan(vec![leaf(None, [8, 9])]),
    ]
}

#[test]
fn abandoned_compute_cannot_publish_a_truncated_sum() -> VortexResult<()> {
    for scan in final_sums()
        .into_iter()
        .chain([checked_sum_scan(vec![singleton(1), singleton(2)])])
    {
        let mut owner = scan.worker();
        let ScanWorkerProgress::Compute(work) = owner.step()? else {
            panic!("missing computation")
        };
        drop(work);
        assert!(scan.is_cancelled());
        assert!(owner.step().is_err());
        assert!(scan.worker().step().is_err());
        assert!(scan.is_cancelled());
        assert!(!scan.has_unclaimed_work());
    }
    Ok(())
}

#[test]
fn final_prefix_remains_available_until_collected() -> VortexResult<()> {
    for exhausted in [true, false] {
        for scan in final_sums() {
            let mut owner = scan.worker();
            assert!(matches!(owner.step_inline()?, ScanWorkerProgress::Yield));
            if exhausted {
                assert!(matches!(owner.step()?, ScanWorkerProgress::Done));
            }
            drop(owner);
            assert!(scan.has_unclaimed_work());
            assert_eq!(scan.unclaimed_work(), 1);
            let mut replacement = scan.worker();
            assert!(matches!(replacement.step()?, ScanWorkerProgress::Done));
            assert_eq!(
                replacement.finish_aggregates()?[0]
                    .as_primitive()
                    .as_::<i64>(),
                Some(17)
            );
            drop(replacement);
            assert!(!scan.has_unclaimed_work());
        }
    }
    Ok(())
}

struct RejectCompute;
impl crate::scan::WorkerExecutor for RejectCompute {
    fn before_compute(&mut self) -> VortexResult<()> {
        vortex_error::vortex_bail!("injected host failure")
    }
}

#[test]
fn failed_compute_invalidates_all_workers() -> VortexResult<()> {
    for scan in final_sums() {
        let mut owner = scan.worker();
        let mut peer = scan.worker();
        let mut ctx = ExecutionCtx::new(owner.registration.request.session().clone());
        assert!(owner.drive(&mut ctx, &mut RejectCompute).is_err());
        assert!(owner.take_accumulators().is_err());
        drop(owner);
        assert!(scan.is_cancelled());
        assert!(
            peer.step()
                .is_err_and(|e| e.to_string().contains("injected host failure"))
        );
        assert!(
            peer.take_accumulators()
                .is_err_and(|e| e.to_string().contains("injected host failure"))
        );
        assert!(!scan.has_unclaimed_work());
    }
    Ok(())
}

#[test]
fn a_partial_cannot_be_taken_before_done_or_twice() -> VortexResult<()> {
    for scan in final_sums() {
        let mut owner = scan.worker();
        assert!(matches!(owner.step_inline()?, ScanWorkerProgress::Yield));
        assert!(owner.take_accumulators().is_err());
        assert!(owner.finish_aggregates().is_err());
        assert!(matches!(owner.step()?, ScanWorkerProgress::Done));
        assert_eq!(
            owner.take_accumulators()?.finish()?[0]
                .as_primitive()
                .as_::<i64>(),
            Some(17)
        );
        assert!(owner.take_accumulators().is_err());
        drop(owner);
        assert!(!scan.has_unclaimed_work());
    }
    Ok(())
}

#[test]
fn independent_retirement_tracks_every_outstanding_compute() -> VortexResult<()> {
    for abandon in [false, true] {
        let prefix = leaf(None, [3, 1]);
        let plan = Plan::from_partitions(prefix.dtype().clone(), vec![prefix, leaf(None, [9, 8])]);
        let scan = selector_scan(plan);
        let mut owner = scan.worker();
        let ScanWorkerProgress::Compute(first) = owner.step()? else {
            panic!("expected prefix compute")
        };
        let ScanWorkerProgress::Compute(second) = owner.step()? else {
            panic!("expected suffix compute")
        };
        owner.complete(second.execute())?;
        let ScanWorkerProgress::Blocked(waiter) = owner.step()? else {
            panic!("prefix still outstanding")
        };
        if !abandon {
            owner.complete(first.execute())?;
            assert!(waiter.has_advanced());
        }
        drop(owner);
        let mut replacement = scan.worker();
        if abandon {
            assert!(replacement.step().is_err());
        } else {
            // The queued merge moves with both tagged inputs, and the
            // empty worker slot must not become a third partial on handoff.
            let ScanWorkerProgress::Compute(merge) = replacement.step()? else {
                panic!("replacement must inherit an unissued merge")
            };
            assert!(merge.delivery_row_start().is_none());
            replacement.complete(merge.execute())?;
            assert!(matches!(replacement.step()?, ScanWorkerProgress::Done));
            assert_eq!(replacement.finish_aggregates()?, expected(4));
        }
        assert!(!scan.has_unclaimed_work());
    }
    Ok(())
}

#[test]
fn cancellation_discards_in_flight_and_returned_partials() -> VortexResult<()> {
    for scan in final_sums() {
        let mut owner = scan.worker();
        let ScanWorkerProgress::Compute(_work) = owner.step()? else {
            panic!("missing compute")
        };
        let ScanWorkerProgress::Blocked(waiter) = owner.step()? else {
            panic!("compute still outstanding")
        };
        scan.cancel();
        assert!(waiter.has_advanced());
        assert!(matches!(owner.step()?, ScanWorkerProgress::Done));
        drop(owner);
        assert!(!scan.has_unclaimed_work());
    }
    for scan in final_sums() {
        let mut owner = scan.worker();
        assert!(matches!(owner.step_inline()?, ScanWorkerProgress::Yield));
        drop(owner);
        scan.cancel();
        assert!(!scan.has_unclaimed_work());
        assert!(matches!(scan.worker().step()?, ScanWorkerProgress::Done));
    }
    Ok(())
}

#[test]
fn mixed_selectors_keep_the_live_checked_sum_prefix_across_compute_and_handoff() -> VortexResult<()>
{
    // The second batch alone overflows. Appending it to -1 in source order
    // is valid, even when the selectors need fresh per-region state.
    let prefix = singleton(-1);
    let dtype = prefix.dtype().clone();
    let mut measures = selectors_and_max(&dtype);
    measures.push(AggRequest::root(
        dtype.clone(),
        SumV2.bind(NumericalAggregateOpts::default()),
    ));
    let scan = Scan::open(
        Plan::from_partitions(dtype, vec![prefix, leaf(None, [i64::MAX, 1])]),
        ScanRequest::new(None, Emit::scalar_aggregate(measures)),
        ScanOrder::Unordered,
    )?;
    let mut owner = scan.worker();
    let ScanWorkerProgress::Compute(work) = owner.step()? else {
        panic!("expected a prefix decode");
    };
    owner.complete(work.execute())?;
    drop(owner);

    let mut next = scan.worker();
    let ScanWorkerProgress::Compute(work) = next.step()? else {
        panic!("expected a suffix decode");
    };
    let result = work.execute();
    assert!(matches!(next.step()?, ScanWorkerProgress::Blocked(_)));
    next.complete(result)?;
    assert!(matches!(next.step()?, ScanWorkerProgress::Done));
    let values = next.finish_aggregates()?;
    for (value, expected) in values.iter().zip([-1, 1, i64::MAX, i64::MAX]) {
        assert_eq!(value.as_primitive().as_::<i64>(), Some(expected));
    }
    Ok(())
}

#[test]
fn separate_scans_cannot_share_a_checked_sum_proof() -> VortexResult<()> {
    let collect = |values: &[i64]| {
        let scan = checked_sum_scan(values.iter().copied().map(singleton).collect());
        let mut worker = scan.worker();
        for _ in 0..256 {
            if matches!(worker.step_inline()?, ScanWorkerProgress::Done) {
                return worker.take_accumulators();
            }
        }
        panic!("in-memory sum failed to finish")
    };
    let mut left = collect(&[i64::MAX])?;
    let mut right = collect(&[1, -1])?;
    assert!(left.merge_from(&mut right).is_err());
    assert_eq!(
        left.finish()?[0].as_primitive().as_::<i64>(),
        Some(i64::MAX)
    );
    assert_eq!(right.finish()?[0].as_primitive().as_::<i64>(), Some(0));
    Ok(())
}
