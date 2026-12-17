//! Exercise feedback through a real on-demand chunk sequence.

use super::*;
use crate::scan::planner::traversal::Feedback;

#[derive(Debug)]
struct Chunks {
    dtype: DType,
    objects: [ObjectId; 2],
    bytes: u32,
    zone_second: bool,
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
        let data = Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: self.dtype.clone(),
                cols: vec![Arc::new(Plan::Leaf(Arc::new(leaf)))],
            }),
        });
        if idx != 1 || !self.zone_second {
            return Ok(data);
        }
        // Evaluating the zones publishes the terminal struct with retained
        // evidence while the first chunk's remote read is still pending.
        let zones = FixedElemZoneSource {
            rows_per_zone: 1,
            total_rows: 2,
            col_dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
            zones: [1_i64, 42]
                .map(|value| {
                    Some(ZoneStats {
                        min: Some(Scalar::from(value)),
                        max: Some(Scalar::from(value)),
                        null_count: Some(0),
                        nan_count: Some(0),
                        is_exact: true,
                    })
                })
                .into_iter()
                .collect(),
        };
        Ok(Arc::new(Plan::zoned(data, Arc::new(zones))))
    }
}

#[test]
fn tightening_between_remote_completions_applies_to_both_chunks() -> VortexResult<()> {
    check_tightening(128, None, false, SecondChunk::Plain)?;
    check_tightening(64 * 1024, Some(100), false, SecondChunk::Plain)?;
    check_tightening(64 * 1024, None, true, SecondChunk::Plain)
}

#[test]
fn queued_terminal_chunk_rechecks_zones_after_remote_tightening() -> VortexResult<()> {
    check_tightening(64 * 1024, Some(100), false, SecondChunk::Zoned)?;
    check_tightening(64 * 1024, Some(100), false, SecondChunk::TightenDuringProof)
}

enum SecondChunk {
    Plain,
    Zoned,
    TightenDuringProof,
}

fn check_tightening(
    bytes: u32,
    initial: Option<i64>,
    dynamic_lower: bool,
    second: SecondChunk,
) -> VortexResult<()> {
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
        zone_second: !matches!(second, SecondChunk::Plain),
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
    let tighten_early = matches!(second, SecondChunk::TightenDuringProof);
    if tighten_early {
        loop {
            let ScanWorkerProgress::Compute(work) = worker.step()? else {
                panic!("expected zone proof while the first read is pending");
            };
            // Only the second chunk has zone evidence. Change the bound
            // before handing its first proof back to the worker.
            let proof = work.delivery_row_start().is_none() && sched.has_formable_io();
            let result = work.execute();
            if proof {
                *bound.lock() = Some(ScalarValue::from(1_i64));
            }
            worker.complete(result)?;
            if proof {
                break;
            }
        }
    }
    worker.plan_until_blocked()?;
    let mut reads = Vec::new();
    sched.take_reads(8, &mut reads);
    assert_eq!(reads.len(), if tighten_early { 1 } else { 2 });
    for (idx, read) in reads.into_iter().rev().enumerate() {
        sched.complete(
            read.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(bytes as usize)),
                None,
            )),
        );
        if idx == 0 && !tighten_early {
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
    if tighten_early {
        assert_eq!(keys, [0]);
        assert_eq!(worker.stats().dynamic_zones_pruned, 2);
    } else {
        assert_eq!(keys, [0, 1]);
    }
    assert_eq!(sched.in_flight_reads(), 0);
    assert_eq!(classify(request)?, Feedback::BoundPredicate);
    Ok(())
}
