use super::*;

#[test]
fn unlock_io_compute_work_prioritized_before_terminal_emit_batch() -> VortexResult<()> {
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

        fn seekable_granularity(&self) -> SeekGranularity {
            SeekGranularity::Row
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
            FieldNames::from(["k", "payload"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let obj = sched.register(ObjectSpec::nvme(
        "mem://prio_compute.vortex",
        Some(3_004_096),
    ));

    // Two chunks far apart so each chunk's filter and payload reads are distinct PhysicalReads:
    // Chunk 0: k at 0..4096, payload at 1_000_000..1_004_096 (filter passes row 0).
    // Chunk 1: k at 2_000_000..2_004_096, payload at 3_000_000..3_004_096 (filter passes row 0).
    let make_chunk = |k_off: u64, p_off: u64, p_val: i64| -> Arc<Plan> {
        let k_col = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
            arr: PrimitiveArray::from_iter([1_i64, 0]).into_array(),
            object: obj,
            offset: k_off,
            byte_len: 4096,
        })));
        let p_col = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
            arr: PrimitiveArray::from_iter([p_val, p_val + 1]).into_array(),
            object: obj,
            offset: p_off,
            byte_len: 4096,
        })));
        Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: st_dt.clone(),
                cols: vec![k_col, p_col],
            }),
        })
    };
    let root = Plan::from_partitions(
        st_dt.clone(),
        vec![
            make_chunk(0, 1_000_000, 100),
            make_chunk(2_000_000, 3_000_000, 200),
        ],
    );
    let pred = eq(col("k"), lit(1_i64)).bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();

    // Plan both filter reads before allowing either to complete.
    worker.plan_until_blocked()?;
    let mut prs = Vec::new();
    sched.take_reads(64, &mut prs);
    assert_eq!(prs.len(), 2);
    // Complete ONLY Chunk 0's filter read first (offset 0).
    let (pr0, pr1) = if matches!(prs[0].read, ByteRead::Range { byte_offset: 0, .. }) {
        (prs[0].clone(), prs[1].clone())
    } else {
        (prs[1].clone(), prs[0].clone())
    };
    sched.complete(
        pr0.id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(pr0.read.len())),
            None,
        )),
    );

    // 2. Run Chunk 0's filter and discover its payload dependencies.
    let w_f0 = match worker.step()? {
        ScanWorkerProgress::Compute(w) => w,
        other => panic!("expected Chunk 0 Filter ComputeWork, got {other:?}"),
    };
    assert!(w_f0.unlocks_io());
    worker.complete(w_f0.execute())?;
    worker.run_unlock()?;

    // 3. Complete BOTH Chunk 0's payload read (making Chunk 0 terminal `EmitBatch` ready!)
    //    AND Chunk 1's filter read (making Chunk 1 `UnlockIo` filter ready!) simultaneously!
    prs.clear();
    sched.take_reads(64, &mut prs);
    assert_eq!(prs.len(), 1);
    sched.complete(
        prs[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(prs[0].read.len())),
            None,
        )),
    );
    sched.complete(
        pr1.id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(pr1.read.len())),
            None,
        )),
    );

    // 4. `worker.step()` MUST prioritize Chunk 1's `UnlockIo` filter BEFORE Chunk 0's terminal
    //    `EmitBatch` decode so Chunk 1's payload read launches before Chunk 0 decodes!
    let first = match worker.step()? {
        ScanWorkerProgress::Compute(w) => w,
        other => panic!("expected UnlockIo ComputeWork first, got {other:?}"),
    };
    assert!(
        first.unlocks_io(),
        "UnlockIo filter work must be prioritized ahead of terminal EmitBatch work"
    );
    worker.complete(first.execute())?;
    worker.run_unlock()?;

    // Now Chunk 1's payload read is ALREADY queued in `IoScheduler` before Chunk 0 decodes!
    prs.clear();
    sched.take_reads(64, &mut prs);
    assert_eq!(
        prs.len(),
        1,
        "Chunk 1 payload read must be submitted before Chunk 0 terminal EmitBatch runs"
    );
    assert!(matches!(
        prs[0].read,
        ByteRead::Range {
            byte_offset: 3_000_000,
            ..
        }
    ));

    // Next poll hands out Chunk 0's terminal `EmitBatch`!
    let second = match worker.step()? {
        ScanWorkerProgress::Compute(w) => w,
        other => panic!("expected Chunk 0 EmitBatch ComputeWork, got {other:?}"),
    };
    assert!(!second.unlocks_io());
    let b0 = {
        worker.complete(second.execute())?;
        worker.expect_batch()?
    };
    assert_eq!(b0.len(), 1);

    // Finish Chunk 1.
    sched.complete(
        prs[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(prs[0].read.len())),
            None,
        )),
    );
    let third = match worker.step()? {
        ScanWorkerProgress::Compute(w) => w,
        other => panic!("expected Chunk 1 EmitBatch ComputeWork, got {other:?}"),
    };
    assert!(!third.unlocks_io());
    let b1 = {
        worker.complete(third.execute())?;
        worker.expect_batch()?
    };
    assert_eq!(b1.len(), 1);
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn wave1_resolved_followup_reads_flush_promptly_despite_ready_unlock_io() -> VortexResult<()> {
    #[derive(Debug)]
    struct AsyncRangeLeaf {
        arr: ArrayRef,
        target: ReadTarget,
    }
    impl LeafNode for AsyncRangeLeaf {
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
            _rows: &RowSet,
            _: &crate::plan::ReadBuffers,
            out: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            out.push(IoRequest::new(
                self.target,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
            Ok(crate::plan::ReadDiscovery::Complete)
        }
        fn decode(
            &self,
            _rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            Ok(self.arr.clone())
        }
    }

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::unique("prompt-publish.vortex"),
        8,
        None,
        Some(1024 * 1024),
    ));
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let (a0, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([1_i32, 2]).into_array());
    let b0 = Arc::new(Plan::Leaf(Arc::new(AsyncRangeLeaf {
        arr: PrimitiveArray::from_iter([10_i32, 20]).into_array(),
        target: ReadTarget::new(obj, ByteRead::range(1000, 64)),
    })));
    let (a1, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([1_i32, 2]).into_array());
    let b1 = Arc::new(Plan::Leaf(Arc::new(AsyncRangeLeaf {
        arr: PrimitiveArray::from_iter([30_i32, 40]).into_array(),
        target: ReadTarget::new(obj, ByteRead::range(2000, 64)),
    })));

    let chunk0 = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: dt.clone(),
            cols: vec![a0, b0],
        }),
    });
    let chunk1 = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: dt.clone(),
            cols: vec![a1, b1],
        }),
    });
    let plan = Plan::from_partitions(dt.clone(), vec![chunk0, chunk1]);
    let pred = eq(get_item("a", root()), lit(1_i32)).bind(&dt)?;
    let proj = get_item("b", root()).bind(&dt)?;
    let request = ScanRequest::new(Some(pred), Emit::Project(proj));

    let scan = Scan::open_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let mut w = scan.worker();

    // Finish dependency planning up to the first morsel filter.
    let work0 = loop {
        let ScanWorkerProgress::Compute(work) = w.step()? else {
            panic!("expected planning work or a filter")
        };
        assert!(work.unlocks_io());
        if let Some(row) = work.delivery_row_start() {
            assert_eq!(row, 0);
            break work;
        }
        w.complete(work.execute())?;
    };
    let res0 = work0.execute();
    w.complete(res0)?;
    w.run_unlock()?;

    // Follow-up demand must be visible even if the host does not poll again.
    let mut dispatched = Vec::new();
    let _ = sched.take_reads(10, &mut dispatched);
    assert!(
        dispatched
            .iter()
            .any(|d| d.read == ByteRead::range(1000, 64)),
        "expected b0 follow-up read to be flushed promptly despite ready UnlockIo, got {dispatched:?}"
    );
    Ok(())
}
