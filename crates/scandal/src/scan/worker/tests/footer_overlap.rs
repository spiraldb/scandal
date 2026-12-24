use super::*;

#[test]
fn decoupled_poll_overlaps_next_lazy_file_footer_before_current_file_cpu_decode() -> VortexResult<()>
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
            assert!(bufs.get(&target).is_some(), "missing chunk buffer");
            Ok(self.arr.clone())
        }
    }

    #[derive(Debug)]
    struct LazyFile {
        object: ObjectId,
        footer_offset: u64,
        dtype: DType,
        chunks: Vec<(u64, Vec<i64>)>,
    }

    impl LazyNode for LazyFile {
        fn row_domain(&self) -> crate::RowDomain {
            crate::RowDomain::Estimated(0)
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn expand<'a>(
            &'a self,
            _request: &'a crate::format::ExpansionRequest,
            io: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.footer_offset, 16));
            let mut b = ReadBatchBuilder::with_capacity(1);
            let _ = b.add_fetch(target);
            let batch = io.submit_batch(b, FetchPriority::Normal);
            let obj = self.object;
            let dtype = self.dtype.clone();
            let chunks = self.chunks.clone();
            Box::pin(async move {
                let _ = batch.wait().await?;

                let mut children = Vec::with_capacity(chunks.len());
                for (off, vals) in chunks {
                    let n = vals.len() as u64;
                    let leaf = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
                        arr: PrimitiveArray::from_iter(vals).into_array(),
                        object: obj,
                        offset: off,
                        byte_len: 4096,
                    })));
                    children.push(Arc::new(Plan::Struct {
                        row_count: n,
                        fields: Arc::new(VecFieldSource {
                            dtype: dtype.clone(),
                            cols: vec![leaf],
                        }),
                    }));
                }
                Ok(Plan::from_partitions(dtype, children))
            })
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
    let obj0 = sched.register(ObjectSpec::nvme(
        "mem://lazy_file_0.vortex",
        Some(64 * 1024),
    ));
    let obj1 = sched.register(ObjectSpec::nvme(
        "mem://lazy_file_1.vortex",
        Some(64 * 1024),
    ));

    let file0 = Arc::new(Plan::Lazy(Arc::new(LazyFile {
        object: obj0,
        footer_offset: 0,
        dtype: st_dt.clone(),
        chunks: vec![(4096, vec![1, 2]), (8192, vec![3, 4])],
    })));
    let file1 = Arc::new(Plan::Lazy(Arc::new(LazyFile {
        object: obj1,
        footer_offset: 0,
        dtype: st_dt.clone(),
        chunks: vec![(4096, vec![5, 6])],
    })));
    let root = Plan::from_partitions(st_dt.clone(), vec![file0, file1]);
    let request = ScanRequest::project_columns(
        &st_dt,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();

    // 1. First poll blocks on File 0's footer read.
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    let mut prs = Vec::new();
    sched.take_reads(64, &mut prs);
    assert_eq!(prs.len(), 1);
    assert_eq!(prs[0].object, obj0);
    sched.complete(
        prs[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(prs[0].read.len())),
            None,
        )),
    );

    // File 0's dependency jobs stage both chunks. File 1's footer must
    // overlap with them before the first terminal decode.
    worker.plan_until_blocked()?;
    prs.clear();
    sched.take_reads(64, &mut prs);
    let saw_obj0_chunks = prs.iter().any(|pr| pr.object == obj0);
    let saw_obj1_footer = prs.iter().any(|pr| pr.object == obj1);
    assert!(saw_obj0_chunks, "expected File 0 chunk read to be staged");
    assert!(
        saw_obj1_footer,
        "expected File 1 lazy footer read to overlap with File 0 chunks before CPU decode!"
    );
    for pr in prs.drain(..) {
        sched.complete(
            pr.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(pr.read.len())),
                None,
            )),
        );
    }

    // 3. Drain all batches through step/execute/complete and verify exact values + 0 budget leak.
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut out = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx)?;
                out.extend_from_slice(
                    st.unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?
                        .as_slice::<i64>(),
                );
            }
            ScanWorkerProgress::Compute(work) => {
                let res = work.execute_with(&mut ctx);
                worker.complete(res)?;
            }
            ScanWorkerProgress::Blocked(_) => {
                prs.clear();
                sched.take_reads(64, &mut prs);
                assert!(!prs.is_empty());
                for pr in prs.drain(..) {
                    sched.complete(
                        pr.id,
                        Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(ByteBuffer::zeroed(pr.read.len())),
                            None,
                        )),
                    );
                }
            }
            ScanWorkerProgress::Done => break,
        }
    }
    out.sort_unstable();
    assert_eq!(out, vec![1, 2, 3, 4, 5, 6]);
    drop(worker);
    drop(scan);
    assert_eq!(budget.total_bytes(), 0);
    Ok(())
}
