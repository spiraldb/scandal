use std::ops::Range;
use std::sync::Arc;
use std::thread;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::budget::SegmentBudget;
use crate::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectSpec,
    PhysicalReadResult, ReadTarget,
};
use crate::kernel::DuplicateKeyPolicy::{Combine, KeepAll, LastWriteWins};
use crate::kernel::{DuplicateKeyPolicy, SortOrder, ZoneKeySpan};
use crate::operator::ordered::KeySpanReadPlan;
use crate::plan::combinators::ConstantLeaf;
use crate::plan::{
    ColumnSelection, DecodeContext, FieldMask, FieldMaskExt, FieldOrdinal, FieldSource, LeafNode,
    Plan, ReadBuffers, RowSet,
};
use crate::scan::worker::WORKER_SESSION;

use super::{Merge, MergeProgress};

static KEY: DType = DType::Primitive(PType::I64, Nullability::NonNullable);

/// One byte per key, with optional padding. Every slice needs the same segment.
#[derive(Debug)]
struct Segment(ReadTarget, u64);

impl LeafNode for Segment {
    fn row_count(&self) -> u64 {
        self.1
    }

    fn dtype(&self) -> &DType {
        &KEY
    }

    fn reads(&self, _: &RowSet, out: &mut Vec<IoRequest>) {
        out.push(IoRequest::new(
            self.0,
            IoIntent::Fetch(FetchPriority::Normal),
        ));
    }

    fn decode(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let bytes = buffers
            .get(&self.0)
            .ok_or_else(|| vortex_err!("missing segment"))?
            .as_host();
        let keys = rows
            .to_runs_vec()
            .into_iter()
            .flatten()
            .map(|i| i64::from(bytes.as_slice()[i as usize]));
        Ok(PrimitiveArray::from_iter(keys).into_array())
    }
}

fn expect_keys(merge: &mut Merge<i64>, expected: &[i64]) -> VortexResult<()> {
    let MergeProgress::Batch(batch) = merge.step_inline()? else {
        vortex_bail!("expected {expected:?} without another physical read");
    };
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let keys = batch.execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(keys.as_slice::<i64>(), expected);
    Ok(())
}

#[test]
fn refills_reuse_one_segment_then_yield_the_entire_budget_to_the_tail() -> VortexResult<()> {
    enum Exit {
        DropPrefix,
        FailTail,
        Finish,
    }
    for exit in [Exit::DropPrefix, Exit::FailTail, Exit::Finish] {
        let budget = SegmentBudget::new(128).with_host_io_reservation(true);
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::new(128, 1),
            Some(budget.clone()),
        ));
        let object = scheduler.register(ObjectSpec::nvme("segments", Some(144)));
        let head = ByteRead::range(0, 16);
        let tail = ByteRead::range(16, 128);
        let segment = |read, rows| {
            Arc::new(Plan::Leaf(Arc::new(Segment(
                ReadTarget::new(object, read),
                rows,
            ))))
        };
        let run = Plan::from_partitions(KEY.clone(), vec![segment(head, 16), segment(tail, 2)]);
        let last = ConstantLeaf::new(Scalar::from(18_i64), 1).into_plan();
        let mut merge = Merge::<i64>::builder(
            vec![(run, None), (last, None)],
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            DuplicateKeyPolicy::KeepAll,
            Arc::clone(&scheduler),
        )
        .with_window_rows(2)
        .start()?;

        let dispatch = |expected| {
            let mut reads = Vec::new();
            assert_eq!(scheduler.take_reads(2, &mut reads), 1);
            assert_eq!(reads[0].read, expected);
            reads[0].id
        };
        let complete = |id, keys: Range<u8>| {
            let bytes = ByteBuffer::from(keys.collect::<Vec<_>>());
            scheduler.complete(
                id,
                Ok(PhysicalReadResult::new(BufferHandle::new_host(bytes), None)),
            );
        };
        assert!(matches!(merge.step_inline()?, MergeProgress::Blocked(_)));
        complete(dispatch(head), 0..16);
        for key in (0..16).step_by(2) {
            expect_keys(&mut merge, &[key, key + 1])?;
            assert!(!scheduler.has_pending_io());
        }
        assert_eq!(budget.resident_bytes(), head.len());
        if matches!(exit, Exit::DropPrefix) {
            drop(merge);
        } else {
            assert!(matches!(merge.step_inline()?, MergeProgress::Blocked(_)));
            let id = dispatch(tail);
            assert_eq!(budget.total_bytes(), 128);
            if matches!(exit, Exit::FailTail) {
                scheduler.complete(id, Err(Arc::new(vortex_err!("tail failure"))));
                assert!(matches!(merge.step(), Err(e) if e.to_string().contains("tail failure")));
            } else {
                complete(id, 16..144);
                expect_keys(&mut merge, &[16, 17, 18])?;
            }
            assert!(matches!(merge.step()?, MergeProgress::Done));
            assert_eq!(budget.total_bytes(), 0);
            drop(merge);
        }
        assert_eq!(scheduler.active_sessions(), 0);
        assert!(!scheduler.has_pending_io());
        assert_eq!(budget.total_bytes(), 0);
    }
    Ok(())
}

#[test]
fn previous_pages_release_slabs_across_objects_without_budget_pressure() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::new(128, 1), None));
    let mut children = Vec::new();
    for index in 0..12 {
        let object = scheduler.register(ObjectSpec::nvme(format!("run-{index}"), Some(16)));
        let target = ReadTarget::new(object, ByteRead::range(0, 16));
        children.push(Arc::new(Plan::Leaf(Arc::new(Segment(target, 1)))));
    }
    let run = Plan::from_partitions(KEY.clone(), children);
    let mut merge = Merge::<i64>::builder(
        vec![(run, None)],
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        DuplicateKeyPolicy::KeepAll,
        Arc::clone(&scheduler),
    )
    .with_window_rows(1)
    .start()?;
    for index in 0_u8..12 {
        assert!(matches!(merge.step_inline()?, MergeProgress::Blocked(_)));
        assert_eq!(scheduler.resource_snapshot().reclaimable_host_bytes, 0);
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        let bytes = ByteBuffer::from(vec![index; 16]);
        scheduler.complete(
            reads[0].id,
            Ok(PhysicalReadResult::new(BufferHandle::new_host(bytes), None)),
        );
        expect_keys(&mut merge, &[i64::from(index)])?;
        assert!(scheduler.resource_snapshot().reclaimable_host_bytes <= 16);
    }
    assert!(matches!(merge.step()?, MergeProgress::Done));
    assert_eq!(scheduler.resource_snapshot().reclaimable_host_bytes, 0);
    Ok(())
}

#[test]
fn abandoned_key_work_wakes_merge_and_releases_retained_reads() -> VortexResult<()> {
    for execute in [false, true] {
        let budget = SegmentBudget::new(128).with_host_io_reservation(true);
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::new(128, 1),
            Some(budget.clone()),
        ));
        let object = scheduler.register(ObjectSpec::nvme("keys", Some(16)));
        let target = ReadTarget::new(object, ByteRead::range(0, 16));
        let plan = Arc::new(Plan::Leaf(Arc::new(Segment(target, 16))));
        let mut merge = Merge::<i64>::builder(
            vec![(plan, None)],
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            DuplicateKeyPolicy::KeepAll,
            Arc::clone(&scheduler),
        )
        .with_window_rows(2)
        .start()?;
        assert!(matches!(merge.step_inline()?, MergeProgress::Blocked(_)));
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        scheduler.complete(
            reads[0].id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(1, 16)),
                None,
            )),
        );
        let MergeProgress::Compute(work) = merge.step()? else {
            vortex_bail!("expected key computation");
        };
        let MergeProgress::Blocked(waiter) = merge.step()? else {
            vortex_bail!("expected computation waiter");
        };
        assert_eq!(budget.resident_bytes(), 16);
        if execute {
            drop(work.execute());
        } else {
            drop(work);
        }
        assert!(waiter.has_advanced());
        assert!(merge.step().is_err());
        assert_eq!(budget.total_bytes(), 0);
        assert!(matches!(merge.step()?, MergeProgress::Done));
    }
    Ok(())
}

#[test]
fn metadata_decodes_off_driver_before_passthrough() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::default());
    let object = scheduler.register(ObjectSpec::nvme("bounds", Some(1)));
    let plan = ConstantLeaf::new(Scalar::from(7_i64), 1).into_plan();
    let mut bounds = KeySpanReadPlan::new(
        Arc::clone(&plan),
        Arc::clone(&scheduler),
        FieldOrdinal(0),
        None,
    );
    let driver = thread::current().id();
    bounds.push(
        ReadTarget::new(object, ByteRead::range(0, 1)),
        move |bytes, _| {
            assert_ne!(thread::current().id(), driver);
            let key = i64::from(bytes.as_host().as_slice()[0]);
            Ok(Some(vec![(
                0..1,
                ZoneKeySpan::Bounded {
                    min: key,
                    max: key,
                    has_nulls: false,
                },
            )]))
        },
    );
    let builder = Merge::builder(
        vec![(plan, None)],
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        DuplicateKeyPolicy::KeepAll,
        Arc::clone(&scheduler),
    )
    .with_key_span_read_plans(vec![(0, bounds)]);
    assert_eq!(scheduler.take_reads(1, &mut Vec::new()), 0);
    let mut merge = builder.start()?;
    assert!(matches!(merge.step_inline()?, MergeProgress::Blocked(_)));
    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(1, &mut reads), 1);
    scheduler.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(7, 1)),
            None,
        )),
    );
    let MergeProgress::Compute(work) = merge.step()? else {
        vortex_bail!("expected key metadata computation");
    };
    let result = thread::spawn(move || work.execute())
        .join()
        .expect("metadata task");
    assert!(matches!(merge.step_inline()?, MergeProgress::Blocked(_)));
    merge.complete(result)?;
    assert!(matches!(
        merge.step()?,
        MergeProgress::PassthroughZone { source_idx: 0, .. }
    ));
    assert!(matches!(merge.step()?, MergeProgress::Done));
    assert_eq!(merge.stats().key_pages, 0);
    Ok(())
}

#[derive(Debug)]
struct Pair(DType, [ReadTarget; 2]);

impl FieldSource for Pair {
    fn dtype(&self) -> &DType {
        &self.0
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(masks
            .resolve_struct_indices(&self.0)
            .into_iter()
            .map(|i| (i, Arc::new(Plan::Leaf(Arc::new(Segment(self.1[i], 2))))))
            .collect())
    }
}

#[test]
fn only_guaranteed_remote_payload_overlaps_keys_and_releases_on_drop() -> VortexResult<()> {
    for (remote, policy, capacity, count, nullable) in [
        (true, KeepAll, 4096, 2, false),
        (true, Combine, 4096, 2, false),
        (true, Combine, 4096, 1, true),
        (true, LastWriteWins, 4096, 1, false),
        (false, KeepAll, 4096, 1, false),
        (true, KeepAll, 16, 1, false),
    ] {
        let budget = SegmentBudget::new(capacity).with_host_io_reservation(true);
        let scheduler = Arc::new(IoScheduler::new(
            IoLimits::new(4096, 4),
            Some(budget.clone()),
        ));
        let targets = ["key", "payload"].map(|name| {
            let spec = if remote {
                ObjectSpec::object_storage(name, Some(16))
            } else {
                ObjectSpec::nvme(name, Some(16))
            };
            ReadTarget::new(scheduler.register(spec), ByteRead::range(0, 16))
        });
        let dtype = DType::Struct(
            StructFields::new(FieldNames::from(["k", "v"]), vec![KEY.clone(); 2]),
            if nullable {
                Nullability::Nullable
            } else {
                Nullability::NonNullable
            },
        );
        let run = Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(Pair(dtype, targets)),
        });
        let mut merge = Merge::<i64>::builder(
            vec![(run, None)],
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            policy,
            Arc::clone(&scheduler),
        )
        .start()?;
        assert!(matches!(merge.step_inline()?, MergeProgress::Blocked(_)));
        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(4, &mut reads), count);
        assert!(reads.iter().any(|r| r.object == targets[0].object));
        drop(merge);
        for read in reads {
            scheduler.complete(read.id, Err(Arc::new(vortex_err!("cancelled"))));
        }
        assert_eq!(scheduler.active_sessions(), 0);
        assert_eq!(budget.total_bytes(), 0);
        assert!(!scheduler.has_pending_io());
    }
    Ok(())
}
