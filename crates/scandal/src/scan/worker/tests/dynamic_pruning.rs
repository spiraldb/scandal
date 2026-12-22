use super::*;

#[test]
fn dynamic_expression_arbitrary_shape_refreshes_zone_proofs_and_subtree_request() -> VortexResult<()>
{
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["ts"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );

    let source = Arc::new(EvolvingDynamicSource {
        generation: AtomicU64::new(0),
        mode: Mutex::new(0),
    });
    let dyn_pred = DynamicExpression.try_new_bound_expr(
        DynamicExpressionOptions::new(Arc::clone(&source) as Arc<dyn DynamicExpressionSource>),
        [col("ts").bind(&st_dt)?],
    )?;

    let request = ScanRequest::project_columns(
        &st_dt,
        Some(dyn_pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;

    let recorded_filters: Arc<Mutex<Vec<Vec<BoundExpression>>>> = Arc::new(Mutex::new(Vec::new()));
    let leaf_decodes = Arc::new(AtomicUsize::new(0));

    let make_lazy_file = |base: i64| {
        // 4 zones of 4 rows each: [base..base+3], [base+100..base+103], [base+200..base+203], [base+300..base+303]
        let mut vals = Vec::with_capacity(16);
        let mut zones = Vec::with_capacity(4);
        for z in 0..4_i64 {
            let lo = base + z * 100;
            for r in 0..4_i64 {
                vals.push(lo + r);
            }
            zones.push(Some(ZoneStats {
                min: Some(Scalar::from(lo)),
                max: Some(Scalar::from(lo + 3)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            }));
        }
        let col_plan = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter(vals).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::clone(&leaf_decodes),
        })));
        let st_plan = Arc::new(Plan::Struct {
            row_count: 16,
            fields: Arc::new(VecFieldSource {
                dtype: st_dt.clone(),
                cols: vec![col_plan],
            }),
        });
        let zoned = Arc::new(Plan::zoned(st_plan, Arc::new(FixedI64ZoneSource { zones })));
        Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
            dtype: st_dt.clone(),
            inner: zoned,
            recorded_filters: Arc::clone(&recorded_filters),
        })))
    };

    let root_plan = Plan::from_partitions(
        st_dt.clone(),
        vec![
            make_lazy_file(0),
            make_lazy_file(10),
            make_lazy_file(20),
            make_lazy_file(30),
        ],
    );

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::open_with_scheduler(root_plan, request, sched, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();

    // 1. File 0 expands at gen=0 (`lit(true)`): all 16 rows survive, 0 zones pruned!
    //    (1-file pre-batch lookahead also opens File 1 at gen=0 while emitting File 0's batch.)
    let first_batch = loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => break b,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => panic!("expected File 0 batch"),
        }
    };
    let st0 = first_batch.execute::<StructArray>(&mut ctx)?;
    assert_eq!(st0.len(), 16);
    assert_eq!(worker.stats().dynamic_zones_pruned, 0);

    // 2. Evolve DynamicExpression to `ts >= 200 AND ts <= 299` (gen=1):
    //    File 1 filters via live snapshot (`[210..213]`), and 1-file pre-batch lookahead opens
    //    File 2 at gen=1 and queues its proof for the host.
    *source.mode.lock() = 1;
    source.generation.store(1, Ordering::Release);

    let second_batch = loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => break b,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => panic!("expected File 1 batch"),
        }
    };
    let st1 = second_batch.execute::<StructArray>(&mut ctx)?;
    let vals1 = st1
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(vals1.as_slice::<i64>(), &[210, 211, 212, 213]);
    assert_eq!(
        worker.stats().dynamic_zones_pruned,
        3,
        "only File 1's proof has completed when File 2 is staged"
    );
    let ScanWorkerProgress::Compute(proof) = worker.step()? else {
        panic!("expected the queued File 2 proof");
    };
    let result = proof.execute();

    // Publish a new snapshot before returning the earlier proof. File 2
    // must also reject its remaining zone, without decoding the payload.
    let decodes_before_gen2 = leaf_decodes.load(Ordering::Relaxed);
    *source.mode.lock() = 2;
    source.generation.store(2, Ordering::Release);
    worker.complete(result)?;

    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => {
                panic!(
                    "Files 2 & 3 must be 100% pruned by lit(false), got {}",
                    b.len()
                )
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(
        leaf_decodes.load(Ordering::Relaxed),
        decodes_before_gen2,
        "Files 2 & 3 must prune at 0 leaf decodes when DynamicExpression becomes lit(false)!"
    );
    assert_eq!(
        worker.stats().dynamic_zones_pruned,
        3 + 4 + 4,
        "File 1 rejected three zones, Files 2 and 3 rejected every zone"
    );

    // Verify `LazyNode::expand` received live concrete snapshots (NOT opaque DynamicExpression)!
    let recorded = recorded_filters.lock();
    assert_eq!(recorded.len(), 4);
    assert_eq!(recorded[0], vec![lit(true).bind(&st_dt)?]);
    assert_eq!(recorded[1], vec![lit(true).bind(&st_dt)?]);
    assert_eq!(
        recorded[2],
        vec![
            and(
                gt_eq(col("ts"), lit(200_i64)),
                lt_eq(col("ts"), lit(299_i64))
            )
            .bind(&st_dt)?
        ]
    );
    assert_eq!(recorded[3], vec![lit(false).bind(&st_dt)?]);
    Ok(())
}

#[test]
fn wave1_outer_zoned_plan_prunes_remaining_chunks_on_mid_scan_dynamic_advance() -> VortexResult<()>
{
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["k"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );

    // 4 chunks of 4 rows wrapped by a SINGLE outer `Plan::Zoned` (like Parquet/DuckDB/Vortex)!
    let zone_ranges = [
        (0_i64, 3_i64, [0_i64, 1, 2, 3]),
        (100, 103, [100, 101, 102, 103]),
        (200, 203, [200, 201, 202, 203]),
        (300, 303, [300, 301, 302, 303]),
    ];
    let mut children = Vec::new();
    let mut leaf_decodes = Vec::new();
    let mut zones = Vec::new();
    for (lo, hi, vals) in zone_ranges {
        let (leaf, _, dec, _) = TrackingLeaf::new(PrimitiveArray::from_iter(vals).into_array());
        leaf_decodes.push(dec);
        zones.push(Some(ZoneStats {
            min: Some(Scalar::from(lo)),
            max: Some(Scalar::from(hi)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }));
        children.push(Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: dt.clone(),
                cols: vec![leaf],
            }),
        }));
    }
    let concat = Plan::from_partitions(dt.clone(), children);
    let outer_zoned = Arc::new(Plan::zoned(concat, Arc::new(FixedI64ZoneSource { zones })));

    // Dynamic filter starts unrestricted (`mode = 0 -> lit(true)` at `dyn_gen == 0`), so outer
    // The worker expands `Plan::Zoned -> Plan::Concat` with 0 zones pruned initially!
    let source = Arc::new(EvolvingDynamicSource {
        generation: AtomicU64::new(0),
        mode: Mutex::new(0),
    });
    let dyn_pred = DynamicExpression.try_new_bound_expr(
        DynamicExpressionOptions::new(Arc::clone(&source) as Arc<dyn DynamicExpressionSource>),
        [col("k").bind(&dt)?],
    )?;
    let request = ScanRequest::project_columns(
        &dt,
        Some(dyn_pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan = Scan::open(outer_zoned, request, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();

    // Emit chunk 0 (`[0, 1, 2, 3]`):
    let first_batch = loop {
        match worker.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(b) => break b,
            ScanWorkerProgress::Compute(work) => {
                let res = work.execute();
                worker.complete(res)?;
            }
            ScanWorkerProgress::Blocked(_) => unreachable!("in-memory scan must not block"),
            ScanWorkerProgress::Done => panic!("expected first chunk batch"),
        }
    };
    assert_eq!(first_batch.len(), 4);

    // Mid-scan dynamic filter tightens to `mode = 1` (`200 <= k <= 299`, `generation = 1`):
    // chunk 1 (`[100..103]`) and chunk 3 (`[300..303]`) MUST be pruned via retained outer
    // `ZoneSource` with ZERO leaf decodes on chunk 1 and chunk 3!
    *source.mode.lock() = 1;
    source.generation.store(1, Ordering::Release);

    let mut tail_rows = 0usize;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(b) => tail_rows += b.len(),
            ScanWorkerProgress::Compute(work) => {
                let res = work.execute();
                worker.complete(res)?;
            }
            ScanWorkerProgress::Blocked(_) => unreachable!("in-memory scan must not block"),
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(tail_rows, 4, "only chunk 2 ([200..203]) should survive");
    assert_eq!(
        worker.stats().dynamic_zones_pruned,
        2,
        "chunks 1 and 3 must be dynamically pruned via retained outer ZoneSource"
    );
    assert_eq!(
        leaf_decodes[1].load(Ordering::Relaxed),
        0,
        "chunk 1 must be pruned via outer zone stats with 0 leaf decodes"
    );
    assert_eq!(
        leaf_decodes[3].load(Ordering::Relaxed),
        0,
        "chunk 3 must be pruned via outer zone stats with 0 leaf decodes"
    );
    Ok(())
}

#[test]
fn tightening_at_filter_completion_keeps_static_survivors() -> VortexResult<()> {
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["keep", "key", "value"]), vec![int; 3]),
        Nullability::NonNullable,
    );
    let (keep, _, decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 0, 1, 1]).into_array());
    let key = TrackingLeaf::new(PrimitiveArray::from_iter([5_i64, 5, 25, 10]).into_array()).0;
    // Keep payload work separate so the first result returns a filter continuation.
    let payload = Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(
        PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array(),
    ))));
    let plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![keep, key, payload],
        }),
    });
    let bound = Arc::new(Mutex::new(None::<ScalarValue>));
    let reader = Arc::clone(&bound);
    let predicate = and(
        eq(col("keep"), lit(1_i64)),
        dynamic(
            CompareOperator::Lt,
            move || reader.lock().clone(),
            DType::Primitive(PType::I64, Nullability::NonNullable),
            true,
            col("key"),
        ),
    )
    .bind(&dtype)?;
    let request = ScanRequest::new(Some(predicate), Emit::Project(col("value").bind(&dtype)?));
    let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut rows = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                let result = work.execute();
                if decodes.load(Ordering::Relaxed) != 0 && bound.lock().is_none() {
                    *bound.lock() = Some(ScalarValue::from(20_i64));
                }
                worker.complete(result)?;
            }
            ScanWorkerProgress::Batch(batch) => {
                rows.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>())
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => panic!("in-memory filter stalled"),
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(rows, [10, 40]);
    assert_eq!(decodes.load(Ordering::Relaxed), 1);
    Ok(())
}
