//! Check the physical effect of positive evidence across both acquisition paths.
use super::*;
use crate::kernel::LateMaterializationMode;
use vortex_error::vortex_bail;

#[derive(Debug)]
struct Pages {
    values: ArrayRef,
    objects: [ObjectId; 2],
}

impl Pages {
    fn page_reads(&self, rows: &RowSet, offset: u64, out: &mut Vec<IoRequest>) {
        for (start, object) in [0, 4].into_iter().zip(self.objects) {
            if !rows.intersect_range(start..start + 4).is_empty() {
                out.push(IoRequest::new(
                    ReadTarget::new(object, ByteRead::range(offset, 1024)),
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
        }
    }
}

impl LeafNode for Pages {
    fn row_count(&self) -> u64 {
        8
    }
    fn dtype(&self) -> &DType {
        self.values.dtype()
    }

    // Give probes a distinct range so a scan using probe inputs is observable.
    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        self.page_reads(rows, 1024, out);
    }

    fn scan_reads(&self, rows: &RowSet, _: &ReadBuffers, out: &mut Vec<IoRequest>) {
        self.page_reads(rows, 0, out);
    }

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.values
            .take(PrimitiveArray::from_iter(rows.to_runs_vec().into_iter().flatten()).into_array())
    }
}

#[test]
fn positive_proofs_price_and_prefetch_only_unresolved_pages() -> VortexResult<()> {
    for project_filter in [false, true] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let objects = ["a0", "a1", "b0", "b1"]
            .map(|name| scheduler.register(ObjectSpec::nvme(name, Some(2048))));
        let dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let dtype = DType::struct_(
            [("a", dt.clone()), ("b", dt.clone()), ("id", dt.clone())],
            Nullability::NonNullable,
        );
        let probes = Arc::new(AtomicUsize::new(0));
        let input = |objects| {
            let leaf = Arc::new(Plan::Leaf(Arc::new(Pages {
                values: PrimitiveArray::from_iter([1_i64, 2, 3, 4, 0, 5, 0, 6]).into_array(),
                objects,
            })));
            let stats = |min: i64, max: i64| {
                Some(ZoneStats {
                    min: Some(Scalar::from(min)),
                    max: Some(Scalar::from(max)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                })
            };
            let zones = Arc::new(FixedElemZoneSource {
                rows_per_zone: 4,
                total_rows: 8,
                col_dtype: dt.clone(),
                zones: vec![stats(1, 4), stats(0, 6)],
            });
            Arc::new(Plan::indexed(
                Arc::new(Plan::zoned(leaf, zones)),
                Arc::new(CountingColIoIndex {
                    // The adaptive gate admits this for 2 KiB but declines for 1 KiB.
                    cost: EvidenceCost::RequiresIo {
                        estimated_bytes: 300,
                    },
                    eval_calls: Arc::clone(&probes),
                }),
            ))
        };
        // At the root, resident zone facts have not yet been applied to
        // the subtree when the competing index is priced.
        if !project_filter {
            let key = input([objects[0], objects[1]]);
            let pred = gt(root(), lit(0_i64)).bind(key.dtype())?;
            let request = ScanRequest::new(Some(pred), Emit::project_all(key.dtype()));
            let scan = Scan::open_with_scheduler(
                key,
                request,
                Arc::clone(&scheduler),
                ScanOrder::RowOrdered,
            )?;
            let mut worker = scan.worker();
            let mut count = 0;
            loop {
                match worker.step()? {
                    ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
                    ScanWorkerProgress::Done => break,
                    ScanWorkerProgress::Batch(batch) => count += batch.len(),
                    ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                        let mut reads = Vec::new();
                        scheduler.take_reads(8, &mut reads);
                        for read in reads {
                            assert_eq!(read.read, ByteRead::range(0, 1024));
                            let buf = BufferHandle::new_host(ByteBuffer::zeroed(1024));
                            scheduler.complete(read.id, Ok(PhysicalReadResult::new(buf, None)));
                        }
                    }
                }
            }
            assert_eq!(count, 6);
            assert_eq!(probes.load(Ordering::Relaxed), 0);
        }
        let root = Arc::new(Plan::Struct {
            row_count: 8,
            fields: Arc::new(VecFieldSource {
                dtype: dtype.clone(),
                cols: vec![
                    input([objects[0], objects[1]]),
                    input([objects[2], objects[3]]),
                    TrackingLeaf::new(PrimitiveArray::from_iter(0..8_i64).into_array()).0,
                ],
            }),
        });
        let pred = and(gt(col("a"), lit(0_i64)), gt(col("b"), lit(0_i64))).bind(&dtype)?;
        let projection = col(if project_filter { "b" } else { "id" }).bind(&dtype)?;
        let request = ScanRequest::new(Some(pred), Emit::Project(projection));
        let scan = Scan::builder_with_scheduler(
            root,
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
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut got = Vec::new();
        let mut fetched = [false; 4];
        let mut rounds = 0;
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Batch(batch) => got.extend_from_slice(
                    batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>(),
                ),
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                    let mut reads = Vec::new();
                    scheduler.take_reads(8, &mut reads);
                    rounds += usize::from(!reads.is_empty());
                    for read in reads {
                        assert_eq!(read.read, ByteRead::range(0, 1024));
                        let i = objects.iter().position(|&id| id == read.object).unwrap();
                        fetched[i] = true;
                        let buf = BufferHandle::new_host(ByteBuffer::zeroed(1024));
                        scheduler.complete(read.id, Ok(PhysicalReadResult::new(buf, None)));
                    }
                }
            }
        }
        assert_eq!(
            got,
            if project_filter {
                [1, 2, 3, 4, 5, 6]
            } else {
                [0, 1, 2, 3, 5, 7]
            }
        );
        assert_eq!(fetched, [false, true, project_filter, true]);
        assert_eq!(rounds, 1);
        assert_eq!(probes.load(Ordering::Relaxed), 0);
    }
    Ok(())
}

#[test]
fn declined_async_leaf_hook_keeps_only_the_outstanding_filter_and_payload() -> VortexResult<()> {
    let (key, reads, decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([1_i64; 4]).into_array());
    let dt = key.dtype().clone();
    let dtype = DType::struct_(
        [("a", dt.clone()), ("b", dt.clone()), ("id", dt.clone())],
        Nullability::NonNullable,
    );
    let a = Arc::new(Plan::zoned(
        key,
        Arc::new(FixedElemZoneSource {
            rows_per_zone: 4,
            total_rows: 4,
            col_dtype: dt,
            zones: vec![Some(ZoneStats {
                min: Some(Scalar::from(1_i64)),
                max: Some(Scalar::from(1_i64)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            })],
        }),
    ));
    let b = Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(
        PrimitiveArray::from_iter([1_i64, 0, 2, 0]).into_array(),
    ))));
    let id = TrackingLeaf::new(PrimitiveArray::from_iter(10..14_i64).into_array()).0;
    let root = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![a, b, id],
        }),
    });
    let pred = and(gt(col("a"), lit(0_i64)), gt(col("b"), lit(0_i64))).bind(&dtype)?;
    let request = ScanRequest::project_columns(
        &dtype,
        Some(pred.clone()),
        ColumnSelection::from_indices(vec![FieldOrdinal(2)]),
    )?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::open_with_scheduler(
        Arc::clone(&root),
        request,
        Arc::clone(&scheduler),
        ScanOrder::RowOrdered,
    )?;
    assert_eq!(drain_scan_i64(&scan, &scheduler)?, [10, 12]);

    // A declined hook also needs a residual batch for scalar aggregation.
    // Only b and id belong to that batch. The proof for a still holds.
    let sum = AggRequest::expr(
        col("id").bind(&dtype)?,
        Sum.bind(NumericalAggregateOpts::default()),
    );
    let request = ScanRequest::new(
        Some(pred),
        Emit::scalar_aggregate(vec![AggRequest::row_count(), sum]),
    );
    let scan = Scan::open(root, request, ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield => {}
            other => vortex_bail!("unexpected scalar reduction step {other:?}"),
        }
    }
    let scalars = worker.finish_aggregates()?;
    assert_eq!(scalars[0], Scalar::from(2_u64));
    assert_eq!(i64::try_from(&scalars[1])?, 22);
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(decodes.load(Ordering::Relaxed), 0);
    Ok(())
}

#[test]
fn siblings_on_the_same_field_do_not_force_a_fully_proven_page() -> VortexResult<()> {
    let (key, _, _, decoded) = TrackingLeaf::new(
        PrimitiveArray::from_iter([1_i64, 2, 3, 4, 0, 4, 0, 4, 5, 10, 5, 10]).into_array(),
    );
    let dt = key.dtype().clone();
    let dtype = DType::struct_(
        [("a", dt.clone()), ("id", dt.clone())],
        Nullability::NonNullable,
    );
    let zones = [(1_i64, 4_i64), (0, 4), (5, 10)]
        .into_iter()
        .map(|(min, max)| {
            Some(ZoneStats {
                min: Some(Scalar::from(min)),
                max: Some(Scalar::from(max)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            })
        })
        .collect();
    let a = Arc::new(Plan::zoned(
        key,
        Arc::new(FixedElemZoneSource {
            rows_per_zone: 4,
            total_rows: 12,
            col_dtype: dt,
            zones,
        }),
    ));
    let id = TrackingLeaf::new(PrimitiveArray::from_iter(0..12_i64).into_array()).0;
    let root = Arc::new(Plan::Struct {
        row_count: 12,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![a, id],
        }),
    });
    let filter = and(not_eq(col("a"), lit(0_i64)), not_eq(col("a"), lit(10_i64))).bind(&dtype)?;
    let request = ScanRequest::project_columns(
        &dtype,
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan =
        Scan::open_with_scheduler(root, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?;
    assert_eq!(
        drain_scan_i64(&scan, &scheduler)?,
        [0, 1, 2, 3, 5, 7, 8, 10]
    );
    assert_eq!(decoded.load(Ordering::Relaxed), 8);
    Ok(())
}
