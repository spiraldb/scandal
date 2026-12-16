use super::*;
use crate::budget::SegmentBudget;
use crate::io::{
    ByteRead, DeviceId, IoLimits, IoScheduler, MemoryPlacement, ObjectSpec, PhysicalReadResult,
    ReadTarget,
};
use crate::operator::scan::ScanRequest;
use crate::plan::{FieldSource, col, gt, lit};
use crate::scan::{Morsel, Scan, ScanOrder};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{Nullability, PType};
use vortex_buffer::ByteBuffer;

#[test]
fn race_needs_free_bytes_and_two_object_slots() {
    for (retained, slots, expected) in [(2047, 2, true), (2048, 2, false), (2047, 1, false)] {
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::new(8192, 2),
            Some(SegmentBudget::new(8192)),
        ));
        let other = scheduler.register(ObjectSpec::object_storage("s3://other", Some(4096)));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let _ = session.submit(
            ReadTarget::new(other, ByteRead::range(0, retained)),
            IoIntent::Hint(ReadHint::Prefetch),
        );
        scope.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        let page = BufferHandle::new_host(ByteBuffer::full(0, retained as usize));
        scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(page, None)));
        assert_eq!(
            scheduler.resource_snapshot().reclaimable_host_bytes,
            retained as usize
        );

        let mut spec = ObjectSpec::object_storage("s3://key", Some(8192));
        spec.concurrency = slots;
        let object = scheduler.register(spec);
        let key = IoRequest::new(
            ReadTarget::new(object, ByteRead::range(0, 4096)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        let mut cost_inputs = EvidenceCostInputs::test(4096, true);
        cost_inputs.overlap = Some(key);
        cost_inputs.price_race(&scheduler, Some(1));
        assert_eq!(
            cost_inputs.race(1),
            expected.then_some(key),
            "retained={retained} slots={slots}"
        );
    }
}

#[derive(Debug)]
struct ColdFields {
    dtype: DType,
    reads: [IoRequest; 2],
    exact: bool,
}

impl FieldSource for ColdFields {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, _: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        panic!("pricing must not lower a field")
    }

    fn preview_reads(
        &self,
        field: FieldOrdinal,
        row_count: u64,
        rows: &RowSet,
    ) -> Option<ReadPreview> {
        assert_eq!(field, FieldOrdinal(1));
        assert_eq!(row_count, 20);
        assert_eq!(rows.bounds(), Some(5..7));
        let reads = self.reads.to_vec();
        Some(if self.exact {
            ReadPreview::Exact(reads)
        } else {
            ReadPreview::Estimate(reads)
        })
    }
}

#[test]
fn cold_field_pricing_respects_physical_schema_placement_and_in_flight_reads() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::new(2048, 2), None));
    let object = scheduler.register(ObjectSpec::object_storage("s3://preview", Some(4096)));
    let target = ReadTarget::new(object, ByteRead::range(512, 1024));
    let intent = IoIntent::Fetch(FetchPriority::Normal);
    let read = IoRequest::new(target, intent);
    let key = DType::Primitive(PType::I64, Nullability::NonNullable);
    let physical = DType::struct_(
        [("other", key.clone()), ("k", key.clone())],
        Nullability::NonNullable,
    );
    let table = DType::struct_([("k", key)], Nullability::NonNullable);
    let filter = gt(col("k"), lit(0_i64)).bind(&table)?;
    let plan = |reads, exact| Plan::Struct {
        row_count: 20,
        fields: Arc::new(ColdFields {
            dtype: physical.clone(),
            reads,
            exact,
        }),
    };
    let scan = Scan::open_with_scheduler(
        Arc::new(plan([read; 2], true)),
        ScanRequest::new(Some(filter.clone()), crate::plan::Emit::project_all(&table)),
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?;
    let worker = scan.worker();
    let live = RowSet::from_range(5..7);
    let morsel = |reads, exact| Morsel::new(0..20, live.clone(), Arc::new(plan(reads, exact)));
    let estimate_cost_inputs = |read, exact, expr: &BoundExpression| {
        worker.evidence_cost_inputs(
            &plan([read; 2], exact),
            &SubtreeContext::default(),
            &live,
            FilterInput::Root(expr, &ColumnSelection::all()),
        )
    };

    let estimate = estimate_cost_inputs(read, false, &filter);
    assert!(estimate.profile.is_high_latency());
    assert_eq!(estimate.cold_bytes, 1024);
    assert!(estimate.overlap.is_none());
    assert_eq!(
        estimate_cost_inputs(read, true, &filter).overlap,
        Some(read)
    );
    assert!(estimate_cost_inputs(read, true, &filter).complete_input);

    let mut nested = morsel([read; 2], true);
    nested.subtree_context.resources.speculative = Some(Arc::new((None, scheduler.scope())));
    let occupied = worker.evidence_cost_inputs(
        &nested.plan,
        &nested.subtree_context,
        &live,
        FilterInput::Root(&filter, &ColumnSelection::all()),
    );
    assert_eq!(occupied.cold_bytes, 1024);
    assert!(occupied.overlap.is_none());

    // Either order exposes the smaller page. Capacity changes should
    // change its price without forcing projection or a second preview.
    let mut wide = read;
    wide.target.read = ByteRead::range(1536, 2048);
    for pair in [[wide, read], [read, wide]] {
        let mut cost_inputs = worker.evidence_cost_inputs(
            &plan(pair, true),
            &SubtreeContext::default(),
            &live,
            FilterInput::Root(&filter, &ColumnSelection::all()),
        );
        cost_inputs.price_race(&scheduler, Some(2));
        assert_eq!(cost_inputs.race(1), None);
        cost_inputs.price_race(&scheduler, Some(1));
        assert_eq!(cost_inputs.race(1), Some(read));
        assert_eq!(cost_inputs.cold_bytes, 3072);
        assert!(!cost_inputs.complete_input);
    }

    let missing = DType::struct_(
        [("absent", DType::Bool(Nullability::NonNullable))],
        Nullability::NonNullable,
    );
    assert_eq!(
        estimate_cost_inputs(read, true, &col("absent").bind(&missing)?).cold_bytes,
        0
    );
    let mismatch = DType::struct_(
        [("k", DType::Bool(Nullability::NonNullable))],
        Nullability::NonNullable,
    );
    assert_eq!(
        estimate_cost_inputs(read, true, &col("k").bind(&mismatch)?).cold_bytes,
        0
    );

    let scope = scheduler.scope();
    let mut session = scope.session();
    let _ = session.submit(target, intent);
    scope.flush(&mut session);
    let mut issued = Vec::new();
    scheduler.take_reads(1, &mut issued);
    assert_eq!(issued.len(), 1);
    assert_eq!(estimate_cost_inputs(read, false, &filter).cold_bytes, 0);
    assert_eq!(estimate_cost_inputs(read, true, &filter).cold_bytes, 0);
    let device = estimate_cost_inputs(
        read.with_placement(MemoryPlacement::Device(DeviceId(0))),
        true,
        &filter,
    );
    assert_eq!(device.cold_bytes, 1024);
    assert!(device.overlap.is_none());
    Ok(())
}
