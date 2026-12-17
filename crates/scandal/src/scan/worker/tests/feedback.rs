//! Exercise feedback through a real on-demand chunk sequence.

use super::*;
use crate::scan::planner::traversal::Feedback;

#[derive(Debug)]
struct Chunks {
    dtype: DType,
    objects: [ObjectId; 2],
    bytes: u32,
}

impl PartitionRowIndex for Chunks {
    fn row_count(&self) -> u64 {
        4
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * 2;
        start..start + 2
    }
}

impl PartitionSource for Chunks {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn partition_count(&self) -> usize {
        self.objects.len()
    }

    fn is_chunk_sequence(&self) -> bool {
        true
    }

    fn may_need_expansion_permit(&self) -> bool {
        false
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        let leaf = CountingLeaf {
            arr: PrimitiveArray::from_iter([idx as i64, 42]).into_array(),
            object: Some(self.objects[idx]),
            byte_len: self.bytes,
            decodes: Arc::default(),
        };
        Ok(Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: self.dtype.clone(),
                cols: vec![Arc::new(Plan::Leaf(Arc::new(leaf)))],
            }),
        }))
    }
}

#[test]
fn tightening_between_remote_completions_applies_to_both_chunks() -> VortexResult<()> {
    check_tightening(128, None, false)?;
    check_tightening(64 * 1024, Some(100), false)?;
    check_tightening(64 * 1024, None, true)
}

fn check_tightening(bytes: u32, initial: Option<i64>, dynamic_lower: bool) -> VortexResult<()> {
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["k"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let plan = Plan::from_partition_source(Arc::new(Chunks {
        dtype: dtype.clone(),
        bytes,
        objects: ["a", "b"].map(|name| {
            sched.register(
                ObjectSpec::object_storage(name, Some(u64::from(bytes))).with_rtt_ns(30_000_000),
            )
        }),
    }));
    let bound = Arc::new(Mutex::new(initial.map(ScalarValue::from)));
    let reader = Arc::clone(&bound);
    let threshold = dynamic(
        CompareOperator::Lt,
        move || reader.lock().clone(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("k"),
    );
    let lower = if dynamic_lower {
        dynamic(
            CompareOperator::Gte,
            || Some(ScalarValue::from(0_i64)),
            DType::Primitive(PType::I64, Nullability::NonNullable),
            true,
            col("k"),
        )
    } else {
        gt_eq(col("k"), lit(0_i64))
    };
    let filters = and(lower, threshold);
    let predicate = filters.clone().bind(&dtype)?;
    let request = ScanRequest::project_columns(
        &dtype,
        Some(predicate.clone()),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let aggregate = ScanRequest::from_program(Arc::new(ScanProgram::compile_aggregates(
        Some(predicate),
        vec![AggRequest::row_count()],
    )));
    let classify = |request| -> VortexResult<_> {
        let scan = Scan::open(plan.clone(), request, ScanOrder::Unordered)?;
        let worker = scan.worker();
        Ok(worker
            .planner
            .traversal_constraints(false, false, true, None)
            .feedback)
    };
    if dynamic_lower {
        let guarded = ScanRequest::project_columns(
            &dtype,
            Some(and(gt_eq(col("k"), lit(-1_i64)), filters).bind(&dtype)?),
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
        )?;
        assert_eq!(classify(guarded)?, Feedback::InitialFilter);
    }
    let feedback = if initial.is_some() || dynamic_lower {
        Feedback::BoundPredicate
    } else {
        Feedback::AwaitingInitialBound
    };
    assert_eq!(classify(aggregate)?, feedback);
    assert_eq!(
        classify(request.clone())?,
        if feedback == Feedback::AwaitingInitialBound {
            Feedback::InitialFilter
        } else {
            feedback
        }
    );
    let scan = Scan::open_with_scheduler(
        plan.clone(),
        request.clone(),
        sched.clone(),
        ScanOrder::Unordered,
    )?;
    let mut worker = scan.worker();
    assert_eq!(
        worker
            .planner
            .traversal_constraints(false, false, false, None)
            .feedback,
        feedback
    );
    worker.plan_until_blocked()?;
    let mut reads = Vec::new();
    sched.take_reads(8, &mut reads);
    assert_eq!(reads.len(), 2);
    for (idx, read) in reads.into_iter().rev().enumerate() {
        sched.complete(
            read.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(bytes as usize)),
                None,
            )),
        );
        if idx == 0 {
            *bound.lock() = Some(ScalarValue::from(2_i64));
        }
    }
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut keys = Vec::new();
    loop {
        match worker.step_inline()? {
            ScanWorkerProgress::Batch(arr) => {
                let batch = arr.execute::<StructArray>(&mut ctx)?;
                keys.extend_from_slice(
                    batch
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?
                        .as_slice::<i64>(),
                );
            }
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield => continue,
            other => panic!("expected completed reads, got {other:?}"),
        }
    }
    keys.sort_unstable();
    assert_eq!(keys, [0, 1]);
    assert_eq!(sched.in_flight_reads(), 0);
    assert_eq!(classify(request)?, Feedback::BoundPredicate);
    Ok(())
}
