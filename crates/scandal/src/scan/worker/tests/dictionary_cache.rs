use super::*;

#[test]
fn shared_dict_values_cached_across_morsels_and_invalidated_on_dynamic_update() -> VortexResult<()>
{
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["shipmode", "payload"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let val_decodes = Arc::new(AtomicUsize::new(0));
    let shared_values = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: VarBinViewArray::from_iter_str(["RAIL", "AIR", "TRUCK", "SHIP"]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&val_decodes),
    })));

    let codes_decodes = Arc::new(AtomicUsize::new(0));
    let mut morsels = Vec::with_capacity(8);
    for m in 0..8_i64 {
        let codes = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([0_u16, 1, 2, 3]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::clone(&codes_decodes),
        })));
        let dict = Arc::new(Plan::dict(codes, Arc::clone(&shared_values), ShareId(42)));
        let pay = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([m * 10, m * 10 + 1, m * 10 + 2, m * 10 + 3])
                .into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        morsels.push(Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: st_dt.clone(),
                cols: vec![dict, pay],
            }),
        }));
    }
    let concat = Plan::from_partitions(st_dt.clone(), morsels);

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let pred = eq(col("shipmode"), lit("AIR")).bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::open_with_scheduler(
        Arc::clone(&concat),
        request,
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    let got = drain_scan_i64(&scan, &sched)?;
    assert_eq!(got, vec![1, 11, 21, 31, 41, 51, 61, 71]);
    assert_eq!(
        val_decodes.load(Ordering::Relaxed),
        1,
        "Shared ShareId dict values MUST be decoded & evaluated ONCE across all 8 morsels!"
    );
    assert_eq!(codes_decodes.load(Ordering::Relaxed), 8);

    // All-false dictionary match (`shipmode == 'FERRY'`): decodes values ONCE and decodes ZERO codes!
    val_decodes.store(0, Ordering::Relaxed);
    codes_decodes.store(0, Ordering::Relaxed);
    let pred_none = eq(col("shipmode"), lit("FERRY")).bind(&st_dt)?;
    let program_none = Arc::new(ScanProgram::compile(
        &st_dt,
        Some(pred_none),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?);
    let scan_none = Scan::open_with_scheduler(
        Arc::clone(&concat),
        ScanRequest::from_program(program_none),
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    assert!(drain_scan_i64(&scan_none, &sched)?.is_empty());
    assert!(val_decodes.load(Ordering::Relaxed) >= 1);
    assert_eq!(
        codes_decodes.load(Ordering::Relaxed),
        0,
        "AllFalse dict cache hit must skip codes decode on all 8 morsels!"
    );

    // Dynamic comparison mid-scan generation change must invalidate cached dict mask!
    let dyn_rhs: Arc<Mutex<Option<ScalarValue>>> = Arc::new(Mutex::new(None));
    let dyn_rhs_reader = Arc::clone(&dyn_rhs);
    let dyn_expr = dynamic(
        CompareOperator::Eq,
        move || dyn_rhs_reader.lock().clone(),
        DType::Utf8(Nullability::NonNullable),
        true,
        col("shipmode"),
    )
    .bind(&st_dt)?;
    let program_dyn = Arc::new(ScanProgram::compile(
        &st_dt,
        Some(dyn_expr),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?);
    val_decodes.store(0, Ordering::Relaxed);
    codes_decodes.store(0, Ordering::Relaxed);
    let scan_dyn = Scan::open_with_scheduler(
        concat,
        ScanRequest::from_program(program_dyn),
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    let mut worker = scan_dyn.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut first_two = Vec::new();
    while first_two.len() < 2 {
        if let ScanWorkerProgress::Batch(b) = worker.step_inline()? {
            first_two.push(b);
        }
    }
    assert_eq!(first_two.len(), 2);
    // Tighten dynamic rhs to an unmatched string `'ZZZZ'` mid-scan:
    *dyn_rhs.lock() = Scalar::utf8("ZZZZ", Nullability::NonNullable).into_value();
    let mut rem_rows = 0_usize;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => {
                let st = b.execute::<StructArray>(&mut ctx)?;
                rem_rows += st.len();
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(
        rem_rows, 0,
        "Dynamic generation bump must invalidate dict_filter_cache and prune remaining morsels!"
    );
    assert!(val_decodes.load(Ordering::Relaxed) >= 1);
    assert_eq!(
        codes_decodes.load(Ordering::Relaxed),
        0,
        "AllTrueNonNullCodes (morsels 0..1) + AllFalse (morsels 2..7) must skip codes decode on all 8 morsels!"
    );
    Ok(())
}

#[test]
fn column_indexed_dict_on_s3_respects_roi_gate_floor() -> VortexResult<()> {
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["shipmode", "payload"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let s3_obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("s3://tpch/lineitem.vortex"),
        4096,
        Some(CoalesceConfig::object_store()),
        Some(16 * 1_048_576),
    ));

    // Cached 65,536-row `u16` dict column (`object: None` -> 0 leaf reads on `col_data`):
    // `leaf_row_elem_bytes` uses `codes` width (`2 B` -> `128 KiB < 1 MiB`), NOT `Utf8` (`16 B`),
    // while `payload` sits on `s3_obj`!
    let n = 65_536_usize;
    let codes_vec: Vec<u16> = (0..n)
        .map(|i| if i == 7 || i == 42 { 1 } else { 0 })
        .collect();
    let pay_vec: Vec<i64> = (0..n as i64).map(|i| i * 10).collect();
    let dict_col = Arc::new(Plan::dict(
        Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter(codes_vec).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        }))),
        Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: VarBinViewArray::from_iter_str(["RAIL", "AIR"]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        }))),
        ShareId(9),
    ));
    let eval_calls = Arc::new(AtomicUsize::new(0));
    let indexed_dict = Arc::new(Plan::indexed(
        dict_col,
        Arc::new(CountingColIoIndex {
            cost: EvidenceCost::RequiresIo {
                estimated_bytes: 400,
            },
            eval_calls: Arc::clone(&eval_calls),
        }),
    ));
    let pay_col = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter(pay_vec).into_array(),
        object: Some(s3_obj),
        byte_len: 4096,
        decodes: Arc::new(AtomicUsize::new(0)),
    })));
    let root = Arc::new(Plan::Struct {
        row_count: n as u64,
        fields: Arc::new(VecFieldSource {
            dtype: st_dt.clone(),
            cols: vec![indexed_dict, pay_col],
        }),
    });

    let pred = eq(col("shipmode"), lit("AIR")).bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let got = drain_scan_i64(&scan, &sched)?;
    assert_eq!(got, vec![70, 420]);
    assert_eq!(
        eval_calls.load(Ordering::Relaxed),
        0,
        "Per-column RequiresIo on 65,536-row cached u16 S3 dict (128 KiB < 1 MiB) MUST be skipped by ROI gate!"
    );
    Ok(())
}

#[derive(Debug)]
struct EphemeralDictLazyNode {
    dtype: DType,
    morsel_idx: i64,
}

impl LazyNode for EphemeralDictLazyNode {
    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(2)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        _request: &'a crate::format::ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        // Even morsels: code 0 == "AIR", code 1 == "RAIL".
        // Odd morsels:  code 0 == "RAIL", code 1 == "AIR".
        // Every morsel reuses `ShareId(1)` and drops its ephemeral `values` `Arc<Plan>` right after execution!
        let vals = if self.morsel_idx % 2 == 0 {
            ["AIR", "RAIL"]
        } else {
            ["RAIL", "AIR"]
        };
        let dict = Arc::new(Plan::dict(
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([0_u16, 1]).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            }))),
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: VarBinViewArray::from_iter_str(vals).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            }))),
            ShareId(1),
        ));
        let pay = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([self.morsel_idx * 10, self.morsel_idx * 10 + 1])
                .into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        let plan = Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: self.dtype.clone(),
                cols: vec![dict, pay],
            }),
        });
        Box::pin(async move { Ok(plan) })
    }
}

#[test]
fn ephemeral_lazy_dicts_with_colliding_share_id_never_aba_and_bound_cache_size() -> VortexResult<()>
{
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["shipmode", "payload"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let children: Vec<Arc<Plan>> = (0..80_i64)
        .map(|i| {
            Arc::new(Plan::Lazy(Arc::new(EphemeralDictLazyNode {
                dtype: st_dt.clone(),
                morsel_idx: i,
            })))
        })
        .collect();
    let root = Plan::from_partitions(st_dt.clone(), children);
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let pred = eq(col("shipmode"), lit("AIR")).bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, sched, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut got = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx)?;
                got.extend_from_slice(
                    st.unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?
                        .as_slice::<i64>(),
                );
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    let expected: Vec<i64> = (0..80_i64)
        .map(|i| if i % 2 == 0 { i * 10 } else { i * 10 + 1 })
        .collect();
    assert_eq!(got, expected);
    assert!(
        worker.registration.bindings.dictionaries.len()
            <= crate::scan::compute::MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES,
        "dict_filter_cache len ({}) exceeded MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES ({})",
        worker.registration.bindings.dictionaries.len(),
        crate::scan::compute::MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES,
    );
    Ok(())
}
