use super::*;
use crate::scan::WorkerExecutor;

#[test]
fn budget_driven_lookahead_coalesces_column_major_chunks_and_leaks_zero_bytes() -> VortexResult<()>
{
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
            _rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            assert!(
                bufs.get(&target).is_some(),
                "missing prefetched/fetched buffer"
            );
            Ok(self.arr.clone())
        }
    }

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["v"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    // 8 contiguous 4 KiB chunks (`32 KiB` total) under a `1 MiB` SegmentBudget + NVMe coalescing:
    // Lookahead prefetch MUST merge all 8 chunks into 1 single 32 KiB `PhysicalRead`, so chunks
    // 1..7 hit `DemandEntryState::Held` with ZERO additional physical reads!
    let budget = crate::budget::SegmentBudget::new(1024 * 1024);
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let object = sched.register(ObjectSpec::nvme(
        "mem://coalesce_lookahead.vortex",
        Some(32 * 1024),
    ));
    let children: Vec<Arc<Plan>> = (0..8_u64)
        .map(|c| {
            let leaf = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
                arr: PrimitiveArray::from_iter([c as i64, c as i64 + 100]).into_array(),
                object,
                offset: c * 4096,
                byte_len: 4096,
            })));
            Arc::new(Plan::Struct {
                row_count: 2,
                fields: Arc::new(VecFieldSource {
                    dtype: st_dt.clone(),
                    cols: vec![leaf],
                }),
            })
        })
        .collect();
    let root = Plan::from_partitions(st_dt.clone(), children);
    let request = ScanRequest::project_columns(
        &st_dt,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut physical_reads = 0usize;
    let mut batches = 0usize;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(_) => batches += 1,
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                let mut prs = Vec::new();
                sched.take_reads(64, &mut prs);
                physical_reads += prs.len();
                for pr in prs {
                    let len = pr.read.len();
                    let buf = BufferHandle::new_host(ByteBuffer::zeroed(len));
                    sched.complete(pr.id, Ok(PhysicalReadResult::new(buf, None)));
                }
            }
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(batches, 8);
    assert_eq!(
        physical_reads, 1,
        "budget-driven lookahead must coalesce all 8 contiguous chunks into 1 PhysicalRead (got {physical_reads})"
    );
    drop(worker);
    drop(scan);
    assert_eq!(
        budget.total_bytes(),
        0,
        "SegmentBudget must release 100% of prefetched Held bytes after scan drop"
    );
    Ok(())
}

#[test]
fn prefilter_evidence_wave_coalesces_multi_column_zone_stats_into_one_rtt() -> VortexResult<()> {
    #[derive(Debug, Clone)]
    struct IoBackedColIndex {
        object: ObjectId,
        offset: u64,
        byte_len: u32,
        result: RowSet,
    }

    impl SecondaryIndex for IoBackedColIndex {
        fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn crate::plan::BoundIndex>> {
            Some(Box::new(self.clone()))
        }
    }

    impl crate::plan::BoundIndex for IoBackedColIndex {
        fn cost(&self) -> Option<EvidenceCost> {
            Some(EvidenceCost::RequiresIo {
                estimated_bytes: self.byte_len as usize,
            })
        }

        fn eval<'a>(
            &'a self,
            _row_span: Range<u64>,
            io: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            let mut b = ReadBatchBuilder::with_capacity(1);
            let _ = b.add_fetch(target);
            let batch = io.submit_batch(b, FetchPriority::Normal);
            let res_rows = self.result.clone();
            Box::pin(async move {
                let _ = batch.wait().await?;
                Ok(IndexEvidence::Exact(res_rows))
            })
        }
    }

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b", "payload"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let obj = sched.register(ObjectSpec::nvme(
        "mem://multi_ev_wave.vortex",
        Some(256 * 1024),
    ));
    let leaf_decodes = Arc::new(AtomicUsize::new(0));
    let col_a = Arc::new(Plan::indexed(
        Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([1_i64, 2, 3, 4]).into_array(),
            object: Some(obj),
            byte_len: 32 * 1024,
            decodes: Arc::clone(&leaf_decodes),
        }))),
        Arc::new(IoBackedColIndex {
            object: obj,
            offset: 0,
            byte_len: 1024,
            result: RowSet::from_range(0..4),
        }),
    ));
    let col_b = Arc::new(Plan::indexed(
        Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array(),
            object: Some(obj),
            byte_len: 32 * 1024,
            decodes: Arc::clone(&leaf_decodes),
        }))),
        Arc::new(IoBackedColIndex {
            object: obj,
            offset: 1024,
            byte_len: 1024,
            result: RowSet::empty(),
        }),
    ));
    let col_p = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([100_i64, 200, 300, 400]).into_array(),
        object: Some(obj),
        byte_len: 32 * 1024,
        decodes: Arc::clone(&leaf_decodes),
    })));
    let root = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: st_dt.clone(),
            cols: vec![col_a, col_b, col_p],
        }),
    });

    let pred = and(eq(col("a"), lit(1_i64)), eq(col("b"), lit(999_i64))).bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(2)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut physical_reads = 0usize;
    let mut rtt_waves = 0usize;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => panic!("expected empty scan, got {} rows", arr.len()),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                let mut prs = Vec::new();
                sched.take_reads(64, &mut prs);
                assert!(!prs.is_empty());
                rtt_waves += 1;
                physical_reads += prs.len();
                for pr in prs {
                    let buf = BufferHandle::new_host(ByteBuffer::zeroed(pr.read.len()));
                    sched.complete(pr.id, Ok(PhysicalReadResult::new(buf, None)));
                }
            }
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(
        rtt_waves, 1,
        "multi-column RequiresIo evidence must execute in 1 parallel RTT wave (got {rtt_waves})"
    );
    assert_eq!(
        physical_reads, 1,
        "adjacent column RequiresIo segments must coalesce into 1 PhysicalRead (got {physical_reads})"
    );
    assert_eq!(
        leaf_decodes.load(Ordering::Relaxed),
        0,
        "pruned morsel must decode zero leaf columns"
    );
    Ok(())
}

#[test]
fn inline_drive_coalesces_cross_morsel_unlock_io_reads_into_one_physical_read() -> VortexResult<()>
{
    // A leaf with `has_fixed_inputs() == false` forces `MorselOperation::Project` (`unlocks_io`)
    // on every morsel. `ScanWorker::drive` must gather all 8 morsels' reads before flushing
    // and kicking I/O so `IoScheduler` coalesces them into a single 32 KiB `PhysicalRead`.
    #[derive(Debug)]
    struct DynamicPlanLeaf {
        arr: ArrayRef,
        object: ObjectId,
        offset: u64,
        byte_len: u32,
    }

    impl LeafNode for DynamicPlanLeaf {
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
            _rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            assert!(bufs.get(&target).is_some(), "missing coalesced buffer");
            Ok(self.arr.clone())
        }
    }

    struct ImmediateKickExecutor<'a> {
        sched: &'a IoScheduler,
        physical_reads: usize,
    }

    impl WorkerExecutor for ImmediateKickExecutor<'_> {
        fn compute_budget(&self) -> usize {
            32
        }

        fn kick_io(&mut self) {
            let mut prs = Vec::new();
            self.sched.take_reads(64, &mut prs);
            self.physical_reads += prs.len();
            for pr in prs {
                let len = pr.read.len();
                let buf = BufferHandle::new_host(ByteBuffer::zeroed(len));
                self.sched
                    .complete(pr.id, Ok(PhysicalReadResult::new(buf, None)));
            }
        }
    }

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["v"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let budget = crate::budget::SegmentBudget::new(1024 * 1024);
    let sched = Arc::new(IoScheduler::new(
        IoLimits::object_storage(),
        Some(budget.clone()),
    ));
    let object = sched.register(ObjectSpec::object_storage(
        "s3://bucket/inline_coalesce.vortex",
        Some(32 * 1024),
    ));
    let children: Vec<Arc<Plan>> = (0..8_u64)
        .map(|c| {
            let leaf = Arc::new(Plan::Leaf(Arc::new(DynamicPlanLeaf {
                arr: PrimitiveArray::from_iter([c as i64]).into_array(),
                object,
                offset: c * 4096,
                byte_len: 4096,
            })));
            Arc::new(Plan::Struct {
                row_count: 1,
                fields: Arc::new(VecFieldSource {
                    dtype: st_dt.clone(),
                    cols: vec![leaf],
                }),
            })
        })
        .collect();
    let root = Plan::from_partitions(st_dt.clone(), children);
    let request = ScanRequest::project_columns(
        &st_dt,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut exec = ImmediateKickExecutor {
        sched: &sched,
        physical_reads: 0,
    };
    let mut batches = 0usize;
    loop {
        match worker.drive(&mut ctx, &mut exec)? {
            ScanWorkerProgress::Compute(_) => unreachable!("drive executes inline"),
            ScanWorkerProgress::Batch(_) => batches += 1,
            ScanWorkerProgress::Yield => exec.kick_io(),
            ScanWorkerProgress::Blocked(_) => exec.kick_io(),
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(batches, 8);
    assert_eq!(
        exec.physical_reads, 1,
        "inline drive must batch all 8 UnlockIo morsels before kicking so they coalesce into 1 GET (got {})",
        exec.physical_reads
    );
    drop(worker);
    drop(scan);
    assert_eq!(budget.total_bytes(), 0);
    Ok(())
}
