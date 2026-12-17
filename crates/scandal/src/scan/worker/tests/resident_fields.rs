//! Described fields can still require reads. Only the issuer admits I/O.
use super::*;
use crate::kernel::LateMaterializationMode;

#[derive(Debug)]
struct Described(VecFieldSource);

impl FieldSource for Described {
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn resident_field_plan(&self, field: FieldOrdinal) -> Option<Arc<Plan>> {
        self.0.cols.get(field.0).cloned()
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        self.0.field_plans(masks)
    }
}

#[test]
fn resident_field_filter_chains_ready_siblings_and_prefetches_missing_ones() -> VortexResult<()> {
    for remote_payload in [false, true] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let key = scheduler.register(ObjectSpec::nvme("key", Some(64)));
        let payload = scheduler.register(ObjectSpec::nvme("payload", Some(64)));
        let leaf = |object, values: [i64; 4]| {
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter(values).into_array(),
                object,
                byte_len: 64,
                decodes: Arc::new(AtomicUsize::new(0)),
            })))
        };
        let dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let dtype = DType::struct_(
            [("key", dt.clone()), ("payload", dt)],
            Nullability::NonNullable,
        );
        let plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(Described(VecFieldSource {
                dtype: dtype.clone(),
                cols: vec![
                    leaf(Some(key), [1, 0, 1, 0]),
                    leaf(remote_payload.then_some(payload), [10, 11, 12, 13]),
                ],
            })),
        });
        let filter = eq(col("key"), lit(1_i64)).bind(&dtype)?;
        let request = ScanRequest::new(Some(filter), Emit::Project(col("payload").bind(&dtype)?));
        let scan = Scan::builder_with_scheduler(
            plan,
            request,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(
            ScanOptions::new()
                .with_late_materialization_mode(LateMaterializationMode::AlwaysFuseSingleRtt),
        )
        .start();
        let mut worker = scan.worker();
        let mut rounds = 0;
        let mut output = Vec::new();
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    let result = std::thread::spawn(move || work.execute()).join().unwrap();
                    worker.complete(result)?;
                }
                ScanWorkerProgress::Batch(batch) => {
                    let values = batch.execute::<PrimitiveArray>(&mut ctx)?;
                    output.extend_from_slice(values.as_slice::<i64>());
                }
                ScanWorkerProgress::Blocked(_) => {
                    let mut reads = Vec::new();
                    scheduler.take_reads(8, &mut reads);
                    assert_eq!(reads.len(), 1 + usize::from(remote_payload));
                    rounds += 1;
                    for read in reads {
                        let buf = BufferHandle::new_host(ByteBuffer::zeroed(read.read.len()));
                        scheduler.complete(read.id, Ok(PhysicalReadResult::new(buf, None)));
                    }
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(output, [10, 12]);
        assert_eq!(rounds, 1);
        // The explicit single-RTT policy constrains I/O, not the number of compute turns.
    }
    Ok(())
}

#[test]
fn passive_payload_hints_keep_later_filter_prefetches_in_flight() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let names = ["a", "b", "c", "d", "e", "payload"];
    let objects = names.map(|name| scheduler.register(ObjectSpec::nvme(name, Some(64))));
    let dtype = DType::struct_(
        names.map(|name| (name, DType::Primitive(PType::I64, Nullability::NonNullable))),
        Nullability::NonNullable,
    );
    let cols = objects
        .iter()
        .map(|&object| {
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([1_i64, 0, 1, 1]).into_array(),
                object: Some(object),
                byte_len: 64,
                decodes: Arc::new(AtomicUsize::new(0)),
            })))
        })
        .collect();
    let plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(Described(VecFieldSource {
            dtype: dtype.clone(),
            cols,
        })),
    });
    let filter = names[1..5]
        .iter()
        .fold(eq(col("a"), lit(1_i64)), |previous, &name| {
            and(previous, eq(col(name), lit(1_i64)))
        })
        .bind(&dtype)?;
    let request = ScanRequest::new(Some(filter), Emit::Project(col("payload").bind(&dtype)?));
    let scan =
        Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?
            .with_late_materialization_mode(LateMaterializationMode::AlwaysFuseSingleRtt)
            .start();
    // Preserve a..e order and make each later filter announce the payload.
    // Only the first filter can prefetch the other filter columns.
    for i in 0..5 {
        scan.ewma().record(i, 0, 100 + i as u64, 750_000);
    }
    let mut worker = scan.worker();
    let mut pending = Vec::new();
    let mut completed = 0;
    let mut rows = 0;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
            }
            ScanWorkerProgress::Blocked(_) => {
                pending.extend(scheduler.issue_reads(None, 8));
                assert_eq!(pending.len(), objects.len() - completed);
                // Complete only the current demand. In particular, e must
                // survive both b's and c's announce-only batches.
                for (read, _) in &pending {
                    assert!(
                        !scheduler.retire_if_unused(read.id),
                        "lost {read:?} after {completed} reads"
                    );
                }
                let index = pending
                    .iter()
                    .position(|(r, _)| r.object == objects[completed])
                    .expect("each column should join its original transfer");
                let (read, ack) = pending.swap_remove(index);
                let buf = BufferHandle::new_host(ByteBuffer::zeroed(read.read.len()));
                ack.complete(Ok(PhysicalReadResult::new(buf, None)));
                completed += 1;
            }
            ScanWorkerProgress::Batch(batch) => rows += batch.len(),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(completed, objects.len());
    assert_eq!(rows, 3);
    Ok(())
}
