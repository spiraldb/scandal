use super::*;

#[test]
fn advisory_dynamic_bailout_periodic_reprobe_and_dyn_gen_recovery() -> VortexResult<()> {
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["dyn_k", "payload"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let build_morsels = |k_per_morsel: &[i64], k_decodes: &Arc<AtomicUsize>| {
        let children: Vec<Arc<Plan>> = k_per_morsel
            .iter()
            .enumerate()
            .map(|(m, &kv)| {
                let k_col = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                    arr: PrimitiveArray::from_iter([kv; 4]).into_array(),
                    object: None,
                    byte_len: 0,
                    decodes: Arc::clone(k_decodes),
                })));
                let pay_col = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                    arr: PrimitiveArray::from_iter([m as i64; 4]).into_array(),
                    object: None,
                    byte_len: 0,
                    decodes: Arc::new(AtomicUsize::new(0)),
                })));
                Arc::new(Plan::Struct {
                    row_count: 4,
                    fields: Arc::new(VecFieldSource {
                        dtype: st_dt.clone(),
                        cols: vec![k_col, pay_col],
                    }),
                })
            })
            .collect();
        Plan::from_partitions(st_dt.clone(), children)
    };

    // A required dynamic predicate must evaluate all 20 morsels.
    let k_decodes_exact = Arc::new(AtomicUsize::new(0));
    let plan_exact = build_morsels(&[5_i64; 20], &k_decodes_exact);
    let rhs_a: Arc<Mutex<Option<ScalarValue>>> =
        Arc::new(Mutex::new(Scalar::from(1000_i64).into_value()));
    let rhs_a_r = Arc::clone(&rhs_a);
    let pred_a = dynamic(
        CompareOperator::Lt,
        move || rhs_a_r.lock().clone(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("dyn_k"),
    )
    .bind(&st_dt)?;
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let program_exact = Arc::new(ScanProgram::compile(
        &st_dt,
        Some(pred_a.clone()),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?);
    assert!(!program_exact.conjuncts()[0].is_advisory());
    let scan_exact = Scan::open_with_scheduler(
        plan_exact,
        ScanRequest::from_program(program_exact),
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    assert_eq!(drain_scan_i64(&scan_exact, &sched)?.len(), 80);
    assert_eq!(k_decodes_exact.load(Ordering::Relaxed), 20);

    // A static term may be omitted only when a host rechecks it. Make
    // the first omitted morsel fail it, followed by a matching morsel.
    // A pushed limit must never fill up with the failing rows.
    for limited in [false, true] {
        let decodes = Arc::new(AtomicUsize::new(0));
        let plan = build_morsels(&[1, 1, 1, 1, 20, 1], &decodes);
        let request = ScanRequest::new_with_advisory_filter(
            None,
            Some(lt(col("dyn_k"), lit(10_i64)).bind(&st_dt)?),
            Emit::project_columns(
                &st_dt,
                &ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            )?,
            EvidenceEvaluator::default_session(),
        );
        let builder =
            Scan::builder_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
        let scan = if limited {
            builder.with_row_limit(19)
        } else {
            builder
        }
        .start();
        let rows = drain_scan_i64(&scan, &sched)?;
        if limited {
            assert_eq!(rows.len(), 19);
            assert_eq!(&rows[16..], &[5, 5, 5]);
        } else {
            assert_eq!(&rows[16..20], &[4, 4, 4, 4]);
            assert_eq!(decodes.load(Ordering::Relaxed), 5);
        }
    }

    // Case A: Host rechecks the predicate over 20 unselective morsels (`k = 5 < 1000`).
    // Evaluates warmup morsels 0,1,2,3 (4) + periodic re-probes at 5, 8, 13 (3) = 7 decodes (< 20!).
    let k_decodes_a = Arc::new(AtomicUsize::new(0));
    let plan_a = build_morsels(&[5_i64; 20], &k_decodes_a);
    let request_a = ScanRequest::new_with_advisory_filter(
        None,
        Some(pred_a),
        Emit::project_columns(
            &st_dt,
            &ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?,
        EvidenceEvaluator::default_session(),
    );
    let scan_a =
        Scan::open_with_scheduler(plan_a, request_a, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    assert_eq!(drain_scan_i64(&scan_a, &sched)?.len(), 80);
    assert_eq!(
        k_decodes_a.load(Ordering::Relaxed),
        7,
        "4 warmup + 3 exponential periodic re-probes (morsels 5, 8, 13) out of 20 morsels!"
    );

    // Case B: Periodic re-probe recovery when data distribution shifts WITHOUT `dyn_gen` changing!
    // Morsels 0..8 have `k = 5 < 1000` (unselective: evals 0..3, skips 4, evals 5, skips 6..7);
    // Morsels 8..16 have `k = 5000 >= 1000` (0% pass!). Periodic re-probe at Morsel 8 catches 0%
    // pass, resets backoff to 0, and prunes ALL morsels 8..15!
    let mut dist_shift = vec![5_i64; 8];
    dist_shift.extend(vec![5000_i64; 8]);
    let k_decodes_b = Arc::new(AtomicUsize::new(0));
    let plan_b = build_morsels(&dist_shift, &k_decodes_b);
    let pred_b = dynamic(
        CompareOperator::Lt,
        || Scalar::from(1000_i64).into_value(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("dyn_k"),
    )
    .bind(&st_dt)?;
    let request_b = ScanRequest::new_with_advisory_filter(
        None,
        Some(pred_b),
        Emit::project_columns(
            &st_dt,
            &ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?,
        EvidenceEvaluator::default_session(),
    );
    let scan_b =
        Scan::open_with_scheduler(plan_b, request_b, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let rows_b = drain_scan_i64(&scan_b, &sched)?;
    assert_eq!(
        rows_b.len(),
        32,
        "Periodic re-probe at Morsel 8 must reset backoff and prune all shifted morsels 8..15!"
    );
    assert_eq!(k_decodes_b.load(Ordering::Relaxed), 13);

    // Case C: Immediate re-probe on `dyn_gen` bump even while mid-backoff (`remaining_skips > 0`)!
    let k_decodes_c = Arc::new(AtomicUsize::new(0));
    let plan_c = build_morsels(&[50_i64; 12], &k_decodes_c);
    let rhs_c: Arc<Mutex<Option<ScalarValue>>> =
        Arc::new(Mutex::new(Scalar::from(1000_i64).into_value()));
    let rhs_c_r = Arc::clone(&rhs_c);
    let pred_c = dynamic(
        CompareOperator::Lt,
        move || rhs_c_r.lock().clone(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("dyn_k"),
    )
    .bind(&st_dt)?;
    let request_c = ScanRequest::new_with_advisory_filter(
        None,
        Some(pred_c),
        Emit::project_columns(
            &st_dt,
            &ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?,
        EvidenceEvaluator::default_session(),
    );
    let scan_c =
        Scan::open_with_scheduler(plan_c, request_c, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let mut w_c = scan_c.worker();
    let mut batches_before = 0usize;
    // Drain 6 batches: Morsels 0..3 warmup, Morsel 4 skipped, Morsel 5 re-probed -> now `remaining_skips == 2`!
    while batches_before < 6 {
        if let ScanWorkerProgress::Batch(_) = w_c.step_inline()? {
            batches_before += 1;
        }
    }
    assert_eq!(k_decodes_c.load(Ordering::Relaxed), 5);

    // Tighten dynamic bound to `< 10` (`dyn_gen` bumps while `remaining_skips == 2`!):
    // Morsels 6..11 MUST immediately re-probe (0 skipped!) and prune all remaining rows!
    *rhs_c.lock() = Scalar::from(10_i64).into_value();
    loop {
        match w_c.step()? {
            ScanWorkerProgress::Compute(work) => {
                w_c.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => panic!(
                "dyn_gen bump must immediately reset backoff and prune Morsel 6, got {} rows",
                b.len()
            ),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(k_decodes_c.load(Ordering::Relaxed), 11);

    // Case D: Multi-worker lazy spawn AFTER `dyn_gen` tightened MUST share scan-wide `dyn_gen`
    // (never colliding with stale `dyn_gen == 0` in shared `dict_filter_cache`)!
    let dict_st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["shipmode", "payload"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let shared_vals = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: VarBinViewArray::from_iter_str(["RAIL", "AIR"]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::new(AtomicUsize::new(0)),
    })));
    let mut dict_morsels = Vec::with_capacity(4);
    for m in 0..4_i64 {
        let dict_col = Arc::new(Plan::dict(
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([0_u16, 1]).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            }))),
            Arc::clone(&shared_vals),
            ShareId(99),
        ));
        let pay_col = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([m * 10, m * 10 + 1]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        dict_morsels.push(Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: dict_st_dt.clone(),
                cols: vec![dict_col, pay_col],
            }),
        }));
    }
    let dict_concat = Plan::from_partitions(dict_st_dt.clone(), dict_morsels);
    let lazy_rhs: Arc<Mutex<Option<ScalarValue>>> = Arc::new(Mutex::new(None));
    let lazy_rhs_r = Arc::clone(&lazy_rhs);
    let lazy_pred = dynamic(
        CompareOperator::Eq,
        move || lazy_rhs_r.lock().clone(),
        DType::Utf8(Nullability::NonNullable),
        true,
        col("shipmode"),
    )
    .bind(&dict_st_dt)?;
    let lazy_program = Arc::new(ScanProgram::compile(
        &dict_st_dt,
        Some(lazy_pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?);
    let lazy_scan = Scan::open_with_scheduler(
        dict_concat,
        ScanRequest::from_program(lazy_program),
        Arc::clone(&sched),
        ScanOrder::Unordered,
    )?;
    let mut w0 = lazy_scan.worker();
    // w0 evaluates Morsel 0 at dyn_gen == 0 (`None -> AllTrue` cached in `dict_filter_cache` under gen=0):
    loop {
        if let ScanWorkerProgress::Batch(_) = w0.step_inline()? {
            break;
        }
    }
    // Tighten to unmatched `"ZZZZ"`, let w0 observe gen=1 on Morsel 1, THEN lazily spawn w1!
    *lazy_rhs.lock() = Scalar::utf8("ZZZZ", Nullability::NonNullable).into_value();
    let mut w1 = lazy_scan.worker();
    loop {
        match w1.step()? {
            ScanWorkerProgress::Compute(work) => {
                w1.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => panic!(
                "Lazily spawned worker w1 must share scan-wide dyn_gen=1 (not stale gen=0!), got {} rows",
                b.len()
            ),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    Ok(())
}
