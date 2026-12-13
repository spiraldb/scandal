use super::*;
use crate::budget::SegmentBudget;
use crate::format::ScanSpec;
use crate::io::{
    ByteRead, DeviceId, IoLimits, IoRequestId, IoScheduler, MemoryPlacement, ObjectSpec,
    ReadResult, ReadTarget,
};
use crate::plan::{FieldTable, col, gt, lit};
use crate::scan::{Lease, OrderMode, Scan};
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
            IoIntent::Prefetch,
        );
        scope.flush(&mut session);
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        let page = BufferHandle::new_host(ByteBuffer::full(0, retained as usize));
        scheduler.complete(reads[0].id, Ok(ReadResult::new(page, None)));
        assert_eq!(scheduler.admission().retained_bytes, retained as usize);

        let mut spec = ObjectSpec::object_storage("s3://key", Some(8192));
        spec.concurrency = slots;
        let object = scheduler.register(spec);
        let key = IoRequest::new(
            IoRequestId(0),
            ReadTarget::new(object, ByteRead::range(0, 4096)),
            IoIntent::Fetch(Priority::Demand),
        );
        let mut offer = Opportunity::test(4096, true);
        offer.overlap = Some(key);
        offer.price_race(&scheduler, Some(1));
        assert_eq!(
            offer.race(1),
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

impl FieldTable for ColdFields {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, _: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        panic!("pricing must not lower a field")
    }

    fn preview_reads(&self, field: FieldId, row_count: u64, rows: &RowSet) -> Option<ReadPreview> {
        assert_eq!(field, FieldId(1));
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
    let intent = IoIntent::Fetch(Priority::Demand);
    let read = IoRequest::new(IoRequestId(0), target, intent);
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
        ScanSpec::new(Arc::new(Blueprint::project_all(
            &table,
            Some(filter.clone()),
        ))),
        Arc::clone(&scheduler),
        OrderMode::Unordered,
    )?;
    let worker = scan.worker();
    let live = RowSet::from_range(5..7);
    let lease = |reads, exact| Lease::new(0..20, live.clone(), Arc::new(plan(reads, exact)));
    let price = |read, exact, expr: &BoundExpression| {
        worker.opportunity(
            &plan([read; 2], exact),
            &RegionContext::default(),
            &live,
            FilterInput::Root(expr, &ColMask::all()),
        )
    };

    let estimate = price(read, false, &filter);
    assert!(estimate.profile.is_high_latency());
    assert_eq!(estimate.cold_bytes, 1024);
    assert!(estimate.overlap.is_none());
    assert_eq!(price(read, true, &filter).overlap, Some(read));
    assert!(price(read, true, &filter).complete_input);

    let mut nested = lease([read; 2], true);
    nested.lease_evidence.resources.speculative = Some(Arc::new((None, scheduler.scope())));
    let occupied = worker.opportunity(
        &nested.plan,
        &nested.lease_evidence,
        &live,
        FilterInput::Root(&filter, &ColMask::all()),
    );
    assert_eq!(occupied.cold_bytes, 1024);
    assert!(occupied.overlap.is_none());

    // Either order exposes the smaller page. Capacity changes should
    // change its price without forcing projection or a second preview.
    let mut wide = read;
    wide.target.read = ByteRead::range(1536, 2048);
    for pair in [[wide, read], [read, wide]] {
        let mut offer = worker.opportunity(
            &plan(pair, true),
            &RegionContext::default(),
            &live,
            FilterInput::Root(&filter, &ColMask::all()),
        );
        offer.price_race(&scheduler, Some(2));
        assert_eq!(offer.race(1), None);
        offer.price_race(&scheduler, Some(1));
        assert_eq!(offer.race(1), Some(read));
        assert_eq!(offer.cold_bytes, 3072);
        assert!(!offer.complete_input);
    }

    let missing = DType::struct_(
        [("absent", DType::Bool(Nullability::NonNullable))],
        Nullability::NonNullable,
    );
    assert_eq!(
        price(read, true, &col("absent").bind(&missing)?).cold_bytes,
        0
    );
    let mismatch = DType::struct_(
        [("k", DType::Bool(Nullability::NonNullable))],
        Nullability::NonNullable,
    );
    assert_eq!(price(read, true, &col("k").bind(&mismatch)?).cold_bytes, 0);

    let scope = scheduler.scope();
    let mut session = scope.session();
    let _ = session.submit(target, intent);
    scope.flush(&mut session);
    let mut issued = Vec::new();
    scheduler.take_reads(1, &mut issued);
    assert_eq!(issued.len(), 1);
    assert_eq!(price(read, false, &filter).cold_bytes, 0);
    assert_eq!(price(read, true, &filter).cold_bytes, 0);
    let device = price(
        read.with_placement(MemoryPlacement::Device(DeviceId(0))),
        true,
        &filter,
    );
    assert_eq!(device.cold_bytes, 1024);
    assert!(device.overlap.is_none());
    Ok(())
}
