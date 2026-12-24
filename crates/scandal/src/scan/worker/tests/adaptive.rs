use super::*;
use crate::io::{IoLimits, IoScheduler};
use crate::plan::{FieldSource, ShareId, SplitAdvice, SplitCost, ZoneBounds, ZoneSource};

#[derive(Debug)]
struct AdvisedFields {
    dtype: DType,
    cols: Vec<Arc<Plan>>,
    cuts: Arc<[u64]>,
}

impl FieldSource for AdvisedFields {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, _masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(self.cols.iter().cloned().enumerate().collect())
    }

    fn split_advice(&self, _masks: &[FieldMask]) -> Option<SplitAdvice> {
        Some(SplitAdvice {
            interior_cost: SplitCost::Cheap,
            alignment_rows: 8_192,
            preferred_cuts: Arc::clone(&self.cuts),
            estimated_bytes: 0,
        })
    }
}

#[derive(Debug)]
struct IoByteLeaf {
    object: ObjectId,
    offset: u64,
    len: u32,
    row_count: u64,
    base: i64,
    dtype: DType,
}

impl IoByteLeaf {
    fn new(object: ObjectId, offset: u64, len: u32, row_count: u64, base: i64) -> Arc<Self> {
        Arc::new(Self {
            object,
            offset,
            len,
            row_count,
            base,
            dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
        })
    }
}

impl LeafNode for IoByteLeaf {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        if rows.is_empty() {
            return Ok(crate::plan::ReadDiscovery::Complete);
        }
        out.push(IoRequest::new(
            ReadTarget::new(self.object, ByteRead::range(self.offset, self.len)),
            IoIntent::Fetch(FetchPriority::Normal),
        ));
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.len));
        let _ = bufs
            .get(&target)
            .ok_or_else(|| vortex_error::vortex_err!("missing read buffer"))?;
        let mut vals = Vec::with_capacity(usize::try_from(rows.len())?);
        rows.visit_runs(|run| {
            for r in run {
                vals.push(self.base + r as i64);
            }
        });
        Ok(PrimitiveArray::from_iter(vals).into_array())
    }
}

#[derive(Debug)]
struct NoopZones {
    rows: u64,
}

impl ZoneSource for NoopZones {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            row_count: self.rows,
            rows_per_zone: self.rows.max(1),
        }
    }
}

#[test]
fn oversized_struct_adaptively_splits_snaps_to_cuts_and_reuses_owner_reads() -> VortexResult<()> {
    // 300,000 rows exceeds LOCAL_MAX_MORSEL_ROWS (131,072), so with 4 workers
    // the core subdivides it into worker-balanced windows snapping to preferred_cuts,
    // and reuses the shared owner byte read across windows via scoped read reuse.
    let rows: u64 = 300_000;
    let budget = crate::budget::SegmentBudget::new(1 << 20);
    let io = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let object = io.register(ObjectSpec::nvme("oversized", Some(1024)));

    let a = IoByteLeaf::new(object, 0, 64, rows, 0);
    let b = IoByteLeaf::new(object, 64, 64, rows, 1_000_000);
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![a.dtype().clone(), b.dtype().clone()],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: rows,
        fields: Arc::new(AdvisedFields {
            dtype: dtype.clone(),
            cols: vec![Arc::new(Plan::Leaf(a)), Arc::new(Plan::Leaf(b))],
            cuts: Arc::from([100_000, 200_000]),
        }),
    });
    let request = ScanRequest::new(None, Emit::project_all(&dtype));
    let scan = Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::Unordered)?
        .with_expected_workers(2)
        .start();

    let mut worker = scan.worker();
    let mut batches = Vec::new();
    let mut issued_reads = 0usize;
    let mut pending = Vec::new();
    loop {
        match worker.step_inline()? {
            ScanWorkerProgress::Batch(batch) => batches.push(batch),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                io.take_reads(16, &mut pending);
                assert!(!pending.is_empty(), "stalled with no reads");
                for pr in pending.drain(..) {
                    issued_reads += 1;
                    let len = pr.read.len();
                    io.complete(
                        pr.id,
                        Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(ByteBuffer::zeroed(len)),
                            None,
                        )),
                    );
                }
            }
            ScanWorkerProgress::Compute(_) => unreachable!("inline step"),
        }
    }
    drop(worker);
    drop(scan);

    let mut lens: Vec<usize> = batches.iter().map(ArrayRef::len).collect();
    lens.sort_unstable();
    // 300,000 rows snapped to preferred_cuts [100_000, 200_000] -> three 100,000-row windows!
    assert_eq!(lens, vec![100_000, 100_000, 100_000]);
    // Scoped read reuse means the two 64-byte column segments are read ONCE
    // (coalesced into 1 physical read) instead of 3x!
    assert_eq!(issued_reads, 1);
    // Scoped owner_io_scope dropped with the final window, leaving zero resident bytes!
    assert_eq!(budget.resident_bytes(), 0);
    Ok(())
}

#[test]
fn column_tasks_steal_zoned_and_dict_columns_dynamically() -> VortexResult<()> {
    let rows: u64 = 16;
    let io = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let object = io.register(ObjectSpec::nvme("zoned_dict", Some(1024)));

    let c0 = Arc::new(Plan::zoned(
        Arc::new(Plan::Leaf(IoByteLeaf::new(object, 0, 16, rows, 0))),
        Arc::new(NoopZones { rows }),
    ));
    let codes = PrimitiveArray::from_iter((0..rows).map(|i| (i % 4) as u32)).into_array();
    let values = PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array();
    let c1 = Arc::new(Plan::dict(
        Arc::new(Plan::Leaf(Arc::new(MemLeaf(codes)))),
        Arc::new(Plan::Leaf(Arc::new(MemLeaf(values)))),
        ShareId(1),
    ));
    let c2 = Arc::new(Plan::Leaf(IoByteLeaf::new(object, 16, 16, rows, 100)));

    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["c0", "c1", "c2"]),
            vec![c0.dtype().clone(), c1.dtype().clone(), c2.dtype().clone()],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: rows,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![c0, c1, c2],
        }),
    });
    let request = ScanRequest::new(None, Emit::project_all(&dtype));
    let scan = Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::Unordered)?
        .with_expected_workers(3)
        .start();

    let mut w0 = scan.worker();
    let mut w1 = scan.worker();
    let mut pending = Vec::new();
    let mut compute_tasks = 0usize;
    let mut batches = Vec::new();

    for _ in 0..32 {
        match w0.step()? {
            ScanWorkerProgress::Compute(work) => {
                compute_tasks += 1;
                // Let w1 steal a sibling ColumnTask concurrently before w0 finishes!
                if let ScanWorkerProgress::Compute(stolen) = w1.step()? {
                    compute_tasks += 1;
                    w1.complete(stolen.execute())?;
                }
                w0.complete(work.execute())?;
            }
            ScanWorkerProgress::Batch(b) => batches.push(b),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                io.take_reads(16, &mut pending);
                for pr in pending.drain(..) {
                    let len = pr.read.len();
                    io.complete(
                        pr.id,
                        Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(ByteBuffer::zeroed(len)),
                            None,
                        )),
                    );
                }
            }
        }
    }
    while let ScanWorkerProgress::Batch(b) = w1.step_inline()? {
        batches.push(b);
    }

    // Multiple dynamic ColumnTasks must have been created and executed across w0 & w1.
    assert!(
        compute_tasks >= 2,
        "expected column tasks, got {compute_tasks}"
    );
    let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_rows, rows as usize);
    Ok(())
}

#[derive(Debug)]
struct MemLeaf(ArrayRef);

impl LeafNode for MemLeaf {
    fn row_count(&self) -> u64 {
        self.0.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn reads(
        &self,
        _rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        _out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let range = rows.bounds().unwrap_or(0..0);
        let mask = rows.slice_to_mask(range.clone()).unwrap();
        let sliced = self.0.slice(range.start as usize..range.end as usize)?;
        sliced.filter(mask)
    }
}
