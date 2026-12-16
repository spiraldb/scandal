use super::*;
use crate::format::ScanRequirements;
use crate::plan::PartitionSequence;
use crate::scan::frontier::PartitionRun;
use crate::scan::{InlineExecutor, ScanWorkerProgress};

mod metadata;
mod traversal;

/// A directory knows the number of partitions but no physical offsets.
#[derive(Debug)]
struct Deferred {
    children: Vec<Arc<Plan>>,
    partition_count: usize,
    opened: AtomicUsize,
    files: bool,
}

impl Deferred {
    fn new(children: Vec<Arc<Plan>>, files: bool) -> Self {
        Self {
            partition_count: children.len(),
            children,
            opened: AtomicUsize::new(0),
            files,
        }
    }
}

impl PartitionSource for Deferred {
    fn partition_count(&self) -> usize {
        self.partition_count
    }

    fn may_need_expansion_permit(&self) -> bool {
        self.files
    }

    fn dtype(&self) -> &DType {
        self.children[0].dtype()
    }

    fn partition_plan(&self, index: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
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

fn request(plan: &Plan) -> ScanRequest {
    ScanRequest::new(None, crate::plan::Emit::project_all(plan.dtype()))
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
fn deferred_subtrees_use_child_local_extents_and_delete_positions() -> VortexResult<()> {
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
                ScanOrder::Unordered,
            )?)?;
            let deferred = Plan::from_partition_source(Arc::new(Deferred::new(parts, files)));
            let scan = Scan::open(deferred.clone(), request(&deferred), ScanOrder::Unordered)?;
            assert_eq!(values(&scan)?, expected);
        }
    }
    Ok(())
}

#[test]
fn identical_scheduling_hints_can_hide_unknown_empty_and_productive_children() -> VortexResult<()> {
    let payload = leaf(&[7, 11]);
    let unknown =
        Plan::from_partition_source(Arc::new(Deferred::new(vec![Arc::clone(&payload)], false)));
    let empty = Arc::new(Plan::Empty {
        dtype: payload.dtype().clone(),
    });
    let children = vec![unknown, empty, payload];
    let sequence = PartitionSequence::OnDemand(Arc::new(Deferred::new(children, false)));
    for reverse in [false, true] {
        let run = PartitionRun::from_sequence(40, &sequence, reverse, SeekGranularity::Row);
        for (index, expected) in [None, Some(0..0), Some(0..2)].into_iter().enumerate() {
            let ordinal = if reverse { 2 - index } else { index };
            assert_eq!(run.delivery_range_hint(ordinal), Some(0..0));
            let (delivery, _) = run.materialize_child(ordinal, None)?.unwrap();
            assert_eq!(delivery, expected);
        }
        assert!(run.materialize_child(3, None)?.is_none());
    }

    let plan = Arc::new(Plan::Concat(sequence));
    assert!(Scan::open(plan.clone(), request(&plan), ScanOrder::RowOrdered).is_err());
    let scan = Scan::open(plan.clone(), request(&plan), ScanOrder::Unordered)?;
    assert_eq!(values(&scan)?, [7, 7, 11, 11]);
    Ok(())
}

#[test]
fn reverse_directory_subtrees_do_not_require_root_row_addresses() -> VortexResult<()> {
    let children = vec![leaf(&[1]), leaf(&[2, 3])];
    let sequence = PartitionSequence::OnDemand(Arc::new(Deferred::new(children.clone(), true)));
    let run = PartitionRun::from_sequence(0, &sequence, true, SeekGranularity::Row);
    for (i, expected) in children.iter().rev().enumerate() {
        let (local, plan) = run.materialize_child(i, None)?.unwrap();
        assert!(Arc::ptr_eq(&plan, expected));
        assert_eq!(local, Some(0..expected.row_domain().estimated_rows()));
    }
    Ok(())
}

#[test]
fn deferred_positions_are_rejected_before_discovery() {
    for count in [1, 2] {
        let source = Arc::new(Deferred::new(vec![leaf(&[7]); count], true));
        let input = Plan::from_partition_source(source.clone());
        for mode in [
            ScanOrder::RowOrdered,
            ScanOrder::ReverseRowOrdered,
            ScanOrder::Unordered,
        ] {
            let req = request(&input).with_requirements(ScanRequirements {
                row_address: matches!(mode, ScanOrder::Unordered),
                ..ScanRequirements::default()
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
        partition_count: (1_usize << 32) + 1,
        ..Deferred::new(vec![file], true)
    });
    let input = Plan::from_partition_source(source.clone());
    let scan = Scan::builder(input.clone(), request(&input), ScanOrder::Unordered)?
        .with_traversal_policy(TraversalPolicy::Unranked)
        .with_row_limit(2)
        .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
        .start();
    assert_eq!(values(&scan)?, [4, 5]);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    Ok(())
}

#[test]
fn count_cannot_skip_an_unplaced_dictionary_codes_domain() {
    let codes = TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 0]).into_array()).0;
    let source = Arc::new(Deferred::new(vec![codes], false));
    let input = Arc::new(Plan::dict(
        Plan::from_partition_source(source.clone()),
        leaf(&[7]),
        ShareId(1),
    ));
    let count = ScanProgram::compile_aggregates(None, vec![AggRequest::row_count()]);
    let scan = Scan::open(
        input,
        ScanRequest::from_program(Arc::new(count)),
        ScanOrder::Unordered,
    )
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
        ShareId(2),
    ));
    let scan =
        Scan::open(input.clone(), request(&input), ScanOrder::Unordered).expect("valid scan");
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
        _: &'a mut IoContext<'_>,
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
    let mut io = IoContext::new(&scope, &mut session);
    let Some(Err(error)) = input.preload_deletes(&mut io).now_or_never() else {
        panic!("preload should reject unplaced positions immediately")
    };
    assert!(error.to_string().contains("positional deletes"), "{error}");
    assert_eq!(source.opened.load(Ordering::Relaxed), 0);
}

#[derive(Debug)]
struct EmptyManifest(AtomicUsize);

impl PartitionSource for EmptyManifest {
    fn partition_count(&self) -> usize {
        1_000_000
    }

    fn dtype(&self) -> &DType {
        &DType::Null
    }

    fn partition_plan(&self, _: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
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
    let scan = Scan::builder(input.clone(), request(&input), ScanOrder::Unordered)?.start();
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    assert!(matches!(
        worker.drive(&mut ctx, &mut InlineExecutor)?,
        ScanWorkerProgress::Yield
    ));
    let first_turn = manifest.0.load(Ordering::Relaxed);
    assert!(first_turn > 0);
    scan.cancel();
    assert!(matches!(
        worker.drive(&mut ctx, &mut InlineExecutor)?,
        ScanWorkerProgress::Done
    ));
    assert_eq!(manifest.0.load(Ordering::Relaxed), first_turn);
    Ok(())
}

/// Only one child has a physical row. All the empty seams before it
/// share the same delivery start as the first real child.
#[derive(Debug)]
struct EmptySeams {
    data: Arc<Plan>,
    live: usize,
    materialized: AtomicUsize,
}

impl PartitionSource for EmptySeams {
    fn partition_count(&self) -> usize {
        513
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }
    fn dtype(&self) -> &DType {
        self.data.dtype()
    }
    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        self.materialized.fetch_add(1, Ordering::Relaxed);
        assert_eq!(
            idx, self.live,
            "retire the known empty seam before opening a file"
        );
        Ok(self.data.clone())
    }
}

impl PartitionRowIndex for EmptySeams {
    fn row_count(&self) -> u64 {
        1
    }
    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        u64::from(idx > self.live)..u64::from(idx >= self.live)
    }
}

#[test]
fn empty_seams_share_no_opening_rights_with_the_pioneer() -> VortexResult<()> {
    for (mode, live) in [
        (ScanOrder::RowOrdered, 512),
        (ScanOrder::ReverseRowOrdered, 0),
    ] {
        let source = Arc::new(EmptySeams {
            data: leaf(&[7]),
            live,
            materialized: AtomicUsize::default(),
        });
        let input = Plan::from_partition_source(source.clone());
        let scan = Scan::builder(input.clone(), request(&input), mode)?
            .with_row_limit(1)
            .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .start();
        let mut worker = scan.worker();
        assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Yield));
        assert_eq!(source.materialized.load(Ordering::Relaxed), 0);
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
        drop(worker);
        assert_eq!(values(&scan)?, [7]);
        assert_eq!(source.materialized.load(Ordering::Relaxed), 1);
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    }
    Ok(())
}

#[derive(Debug)]
struct SparseSplit(Arc<Plan>);
impl PartitionSource for SparseSplit {
    fn partition_count(&self) -> usize {
        3
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        assert_ne!(idx, 1, "a skipped child was opened");
        Ok(Arc::clone(&self.0))
    }
}
impl PartitionRowIndex for SparseSplit {
    fn row_count(&self) -> u64 {
        12
    }
    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * 4;
        start..start + 4
    }
}

#[test]
fn split_preserves_row_addresses_across_omitted_children() -> VortexResult<()> {
    let data = Plan::from_partition_source(Arc::new(SparseSplit(leaf(&[1, 2, 3, 4]))));
    let program =
        ScanProgram::compile_emit(None, Emit::Project(test_row_idx_expr().bind(data.dtype())?));
    let root = Arc::new(Plan::Selected {
        data,
        restriction: crate::RowRestriction::Include(RowSet::from_indices(vec![0, 8]).unwrap()),
    });
    let crate::split::SplitterProgress::Done(mut splits) =
        Scan::splitter(root, 1).start()?.step()?
    else {
        panic!("unexpected I/O")
    };
    assert_eq!(splits.len(), 1);
    let split = splits.remove(0);
    assert_eq!(split.root_row_range, 0..12);
    assert_eq!(split.estimated_live_rows, 2);
    let request = ScanRequest::from_program(Arc::new(program));
    for (order, expected) in [
        (ScanOrder::RowOrdered, [0, 8]),
        (ScanOrder::ReverseRowOrdered, [8, 0]),
    ] {
        let scan = Scan::open(Arc::clone(&split.plan), request.clone(), order)?;
        let (batches, _) = collect_all_batches(&scan)?;
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut ids = Vec::new();
        for batch in batches {
            ids.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
        }
        assert_eq!(ids, expected);
    }
    Ok(())
}
