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
        let mut tasks = 0;
        let mut rounds = 0;
        let mut output = Vec::new();
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    tasks += 1;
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
        if !remote_payload {
            assert_eq!(tasks, 2, "one binding and one filter plus projection");
        }
    }
    Ok(())
}
