use super::*;

#[test]
fn multi_worker_struct_io_scan_emits_struct_arrays_with_io_wait() {
    let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let struct_dtype = DType::struct_(
        [("c_0", i32_dtype.clone()), ("c_1", i32_dtype.clone())],
        Nullability::NonNullable,
    );

    let make_struct = |obj: ObjectId, rows: u64| {
        let c0 = Arc::new(Plan::Leaf(Arc::new(IoLeaf {
            object: obj,
            offset: 0,
            rows,
            dtype: i32_dtype.clone(),
        })));
        let c1 = Arc::new(Plan::Leaf(Arc::new(IoLeaf {
            object: obj,
            offset: rows * 4,
            rows,
            dtype: i32_dtype.clone(),
        })));
        Arc::new(Plan::Struct {
            row_count: rows,
            fields: Arc::new(TwoColTable {
                dtype: struct_dtype.clone(),
                c0,
                c1,
            }),
        })
    };

    let program = Arc::new(ScanProgram::project_all(&struct_dtype, None));
    let dummy_plan = Arc::new(Plan::Empty {
        dtype: struct_dtype.clone(),
    });
    let scan = Scan::open(
        dummy_plan,
        ScanRequest::from_program(Arc::clone(&program)),
        ScanOrder::RowOrdered,
    )
    .expect("valid scan");
    let obj = scan.scheduler().register(ObjectSpec::new(
        ObjectIdentity::named("mem://test.bin"),
        192,
        None,
        None,
    ));

    let s0 = make_struct(obj, 100);
    let s1 = make_struct(obj, 100);
    let real_plan = Plan::from_partitions(struct_dtype, vec![s0, s1]);
    let scan = Scan::open(
        real_plan,
        ScanRequest::from_program(program),
        ScanOrder::RowOrdered,
    )
    .expect("valid scan");
    let _obj = scan.scheduler().register(ObjectSpec::new(
        ObjectIdentity::named("mem://test2.bin"),
        192,
        None,
        None,
    ));

    let mut workers = [scan.worker(), scan.worker(), scan.worker(), scan.worker()];
    let mut total_rows = 0usize;
    let mut phys_reads = Vec::new();

    for _ in 0..32 {
        let mut any_active = false;
        for w in &mut workers {
            match w.step().expect("worker step") {
                ScanWorkerProgress::Compute(work) => w.complete(work.execute()).unwrap(),
                ScanWorkerProgress::Batch(arr) => {
                    assert!(arr.dtype().is_struct());
                    total_rows += arr.len();
                    any_active = true;
                }
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                    any_active = true;
                }
                ScanWorkerProgress::Done => {}
            }
        }
        phys_reads.clear();
        scan.scheduler().take_reads(16, &mut phys_reads);
        for pr in &phys_reads {
            let len = match pr.read {
                ByteRead::Range { len_bytes: len, .. } | ByteRead::Suffix { len_bytes: len } => {
                    usize::try_from(len).unwrap_or(0)
                }
            };
            let mut raw = Vec::with_capacity(len);
            for i in 0..(len / 4) {
                raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
            }
            let buf = ByteBuffer::from(Bytes::from(raw));
            scan.scheduler().complete(
                pr.id,
                Ok(PhysicalReadResult {
                    bytes: BufferHandle::new_host(buf),
                    object_len_bytes: None,
                }),
            );
            any_active = true;
        }
        if !any_active {
            break;
        }
    }

    assert_eq!(total_rows, 200);
    let total_emitted: u64 = workers.iter().map(|w| w.stats().rows_emitted).sum();
    assert_eq!(total_emitted, 200);
}

#[test]
fn zoned_pruning_issues_zero_leaf_io_requests() {
    #[derive(Debug)]
    struct BoundedZoneEvidence;

    impl ZoneSource for BoundedZoneEvidence {
        fn zone_bounds(&self) -> ZoneBounds {
            ZoneBounds::Fixed {
                rows_per_zone: 100,
                row_count: 100,
            }
        }

        fn bind_zone_stats<'a>(
            &'a self,
            requests: &'a [crate::plan::ZoneStatRequest<'a>],
            _io: &'a mut IoContext<'_>,
        ) -> futures::future::BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
            let st = ZoneStats {
                min: Some(Scalar::from(10_i32)),
                max: Some(Scalar::from(20_i32)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            };
            let col_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
            let bounds = self.zone_bounds();
            let res = requests
                .iter()
                .map(|req| {
                    ZoneStats::bind_stat_array(
                        &[Some(st.clone())],
                        &bounds,
                        &col_dt,
                        req.agg,
                        req.stat_dtype,
                    )
                })
                .collect();
            std::future::ready(res).boxed()
        }

        fn eval_aggregates<'a>(
            &'a self,
            reqs: &'a [AggRequest],
            selected: &'a ZoneSelection,
            _io: &'a mut IoContext<'_>,
        ) -> futures::future::BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
            std::future::ready(Ok(vec![vec![None; selected.selected_count()]; reqs.len()])).boxed()
        }
    }

    let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let leaf = Arc::new(Plan::Leaf(Arc::new(IoLeaf {
        object: ObjectId(0),
        offset: 0,
        rows: 100,
        dtype: i32_dtype.clone(),
    })));
    let zoned = Arc::new(Plan::zoned(leaf, Arc::new(BoundedZoneEvidence)));
    let filter = eq(root(), lit(999_i32)).bind(&i32_dtype).expect("bind");
    let request = ScanRequest::new(Some(filter), crate::plan::Emit::project_all(&i32_dtype));
    let scan = Scan::open(zoned, request, ScanOrder::Unordered).expect("valid scan");
    let mut w = scan.worker();
    let mut phys_reads = Vec::new();
    loop {
        match w.step().expect("step") {
            ScanWorkerProgress::Compute(work) => w.complete(work.execute()).unwrap(),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Batch(_) => panic!("pruned zone must not emit batches"),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
        }
    }
    scan.scheduler().take_reads(16, &mut phys_reads);
    assert!(phys_reads.is_empty(), "pruned zone must issue 0 IoRequests");
    assert_eq!(w.stats().rows_emitted, 0);
}
