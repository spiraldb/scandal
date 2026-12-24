use super::*;

#[test]
fn idle_peer_steals_lookahead_under_batched_and_immediate_io_submission() -> VortexResult<()> {
    for immediate in [false, true] {
        steal_lookahead(immediate)?;
    }
    Ok(())
}

fn steal_lookahead(immediate: bool) -> VortexResult<()> {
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
            _rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            assert!(bufs.get(&target).is_some(), "missing coalesced buffer");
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
    let budget = crate::budget::SegmentBudget::new(1024 * 1024);
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let object = sched.register(ObjectSpec::nvme(
        "mem://stealable_lookahead.vortex",
        Some(32 * 1024),
    ));
    let children: Vec<Arc<Plan>> = (0..8_u64)
        .map(|c| {
            let leaf = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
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

    // Drain after every completion or wait for a complete lookahead
    // window. Only reads queued together can share a physical transfer.
    let mut w0 = scan.worker();
    let mut prs = Vec::new();
    loop {
        match w0.step()? {
            ScanWorkerProgress::Compute(work) if work.unlocks_io() => {
                w0.complete(work.execute())?;
                if immediate {
                    sched.take_reads(64, &mut prs);
                }
            }
            ScanWorkerProgress::Blocked(_) => break,
            other => panic!("expected dependency work or storage wait, got {other:?}"),
        }
    }
    sched.take_reads(64, &mut prs);
    if !immediate {
        assert_eq!(prs.len(), 1, "the queued window must coalesce");
    }
    assert_eq!(prs.iter().map(|r| r.read.len()).sum::<usize>(), 32 * 1024);
    assert_eq!(
        scan.unclaimed_work(),
        8,
        "every unclaimed input must remain visible to host thread-join checks"
    );

    // The peer must wait for stealable work while the reads are in flight.
    let mut w1 = scan.worker();
    let w1_waiter = match w1.step()? {
        ScanWorkerProgress::Blocked(w) => w,
        other => {
            panic!("expected Worker 1 to block on StealPool while I/O in flight, got {other:?}")
        }
    };
    assert!(!w1_waiter.has_advanced());

    for read in prs {
        sched.complete(
            read.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(read.read.len())),
                None,
            )),
        );
    }
    assert!(
        w1_waiter.has_advanced(),
        "completing a stealable PendingMorselReads must wake parked peer workers"
    );

    // Worker 0 starts decoding Chunk 0 (holding it busy while Worker 1 steals Chunks 1..7!).
    let w0_work = match w0.step()? {
        ScanWorkerProgress::Compute(work) => work,
        other => panic!("expected Worker 0 ComputeWork for Chunk 0, got {other:?}"),
    };

    let mut w1_batches = 0usize;
    loop {
        match w1.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Compute(work) => {
                w1.complete(work.execute())?;
            }
            ScanWorkerProgress::Batch(_) => w1_batches += 1,
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Blocked(_) => {
                panic!("Worker 1 must not block once all buffers are in RAM")
            }
        }
    }
    assert_eq!(
        w1_batches, 7,
        "Worker 1 must steal and decode all 7 lookahead chunks while Worker 0 is busy on Chunk 0"
    );
    assert_eq!(w1.stats().steals, 7);

    // Worker 0 finishes Chunk 0 and exits cleanly with 0 leaked budget bytes.
    w0.complete(w0_work.execute())?;
    w0.expect_batch()?;
    assert!(matches!(w0.step()?, ScanWorkerProgress::Done));
    drop(w0);
    drop(w1);
    drop(scan);
    assert_eq!(budget.total_bytes(), 0);
    Ok(())
}
