use super::*;

#[test]
fn dynamic_filter_keeps_pre_batch_lookahead_active() -> VortexResult<()> {
    #[derive(Debug)]
    struct RangedLeaf {
        arr: ArrayRef,
        object: ObjectId,
        offset: u64,
        byte_len: u32,
    }

    impl LeafNode for RangedLeaf {
        fn has_fixed_inputs(&self) -> bool {
            true
        }

        fn row_count(&self) -> u64 {
            self.arr.len() as u64
        }

        fn dtype(&self) -> &DType {
            self.arr.dtype()
        }

        fn reads(
            &self,
            rows: &RowSet,
            _: &crate::plan::ReadBuffers,
            out: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            if !rows.is_empty() {
                out.push(IoRequest::new(
                    ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len)),
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
            Ok(crate::plan::ReadDiscovery::Complete)
        }

        fn decode(
            &self,
            rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            assert!(bufs.get(&target).is_some(), "missing buffer");
            let idx: Vec<u64> = rows.to_runs_vec().into_iter().flatten().collect();
            self.arr.take(PrimitiveArray::from_iter(idx).into_array())
        }
    }

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["k", "v"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let budget = crate::budget::SegmentBudget::new(64 * 1024);
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget)));
    // The cold filter starts with two 8 KiB reads. The 16 KiB merge
    // ceiling affects only the extent sent to the host.
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("mem://dyn_lookahead.vortex"),
        4096,
        Some(CoalesceConfig::new(64 * 1024, 16 * 1024)),
        Some(512 * 1024),
    ));

    let mut chunks = Vec::with_capacity(6);
    for c in 0..6_i64 {
        let cu = c as u64;
        let k_leaf = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
            arr: PrimitiveArray::from_iter([c * 10, c * 10 + 1, c * 10 + 2, c * 10 + 3])
                .into_array(),
            object: obj,
            offset: cu * 8192,
            byte_len: 8192,
        })));
        let v_leaf = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
            arr: PrimitiveArray::from_iter([c, c + 1, c + 2, c + 3]).into_array(),
            object: obj,
            offset: 256 * 1024 + cu * 8192,
            byte_len: 8192,
        })));
        chunks.push(Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: st_dt.clone(),
                cols: vec![k_leaf, v_leaf],
            }),
        }));
    }
    let root_plan = Plan::from_partitions(st_dt.clone(), chunks);

    let dyn_rhs: Arc<Mutex<Option<ScalarValue>>> =
        Arc::new(Mutex::new(Some(ScalarValue::from(100_i64))));
    let dyn_reader = Arc::clone(&dyn_rhs);
    let dyn_pred = dynamic(
        CompareOperator::Lt,
        move || dyn_reader.lock().clone(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("k"),
    )
    .bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(dyn_pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;

    let scan =
        Scan::open_with_scheduler(root_plan, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    // Let both cold filter plans register before the host drains.
    worker.plan_until_blocked()?;
    let mut first_wave = true;
    loop {
        match worker.step_inline()? {
            ScanWorkerProgress::Compute(_) => unreachable!("inline step"),
            ScanWorkerProgress::Batch(_) => break,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                let mut prs = Vec::new();
                sched.take_reads(64, &mut prs);
                if first_wave && !prs.is_empty() {
                    assert_eq!(prs.len(), 1);
                    assert_eq!(prs[0].read, ByteRead::range(0, 16 * 1024));
                    first_wave = false;
                }
                for pr in prs {
                    let len = pr.read.len();
                    sched.complete(
                        pr.id,
                        Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(ByteBuffer::zeroed(len)),
                            None,
                        )),
                    );
                }
            }
            ScanWorkerProgress::Done => panic!("expected first batch"),
        }
    }

    // The third chunk must have begun planning by the batch boundary.
    // Complete only dependency jobs. Returning a terminal job in the
    // same turn that publishes a read is fine, executing it is not needed.
    assert!(!first_wave);
    assert!(worker.has_ready_unlock() || sched.has_formable_io());
    let mut staged = Vec::new();
    for _ in 0..8 {
        if sched.take_reads(64, &mut staged) > 0 {
            break;
        }
        let next = worker.step()?;
        if sched.take_reads(64, &mut staged) > 0 {
            scan.cancel();
            drop(next);
            break;
        }
        let ScanWorkerProgress::Compute(work) = next else {
            panic!("lookahead stalled before third filter")
        };
        assert!(work.unlocks_io(), "unrelated decode before filter demand");
        worker.complete(work.execute())?;
    }
    assert!(
        staged.iter().any(|r| matches!(
            r.read,
            ByteRead::Range {
                byte_offset: 16384,
                ..
            }
        )),
        "missing third filter: {staged:?}"
    );
    Ok(())
}
