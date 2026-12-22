use super::*;

#[test]
fn dict_projection_pushdown_skips_values_canonicalization_and_caches_eval_across_morsels()
-> VortexResult<()> {
    let session = crate::scan::worker::WORKER_SESSION.clone();
    let byte_len_calls = Arc::new(AtomicUsize::new(0));
    session.kernels().register_execute_parent_kernel(
        ByteLength.id(),
        VarBin,
        CountingVarBinByteLengthKernel {
            calls: Arc::clone(&byte_len_calls),
        },
    );

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["cid", "url"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Utf8(Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    // 64-entry uncanonical `VarBinArray` dictionary (`!is_canonical()`): entry 0 is `""`.
    let dict_strings: Vec<String> = (0..64)
        .map(|i| {
            if i == 0 {
                String::new()
            } else {
                format!("https://clickbench.example.org/p/{i}/{}", "x".repeat(i))
            }
        })
        .collect();
    let dict_str_refs: Vec<&str> = dict_strings.iter().map(String::as_str).collect();
    let raw_values = VarBinArray::from_strs(dict_str_refs).into_array();
    assert!(
        !raw_values.is_canonical(),
        "test values must be non-canonical so CanonicalSlots canonicalization is observable"
    );

    let val_decodes = Arc::new(AtomicUsize::new(0));
    let shared_values = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: raw_values,
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&val_decodes),
    })));

    let mut morsels = Vec::with_capacity(8);
    let mut expected_lens = Vec::new();
    for m in 0..8_i32 {
        let codes_vec: Vec<u16> = (0..16_u16).map(|r| (m as u16 * 7 + r) % 64).collect();
        for &c in &codes_vec {
            if c != 0 {
                expected_lens.push(i64::try_from(dict_strings[c as usize].len()).unwrap());
            }
        }
        let dict_plan = Arc::new(Plan::dict(
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter(codes_vec).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            }))),
            Arc::clone(&shared_values),
            ShareId(77),
        ));
        let cid_plan = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter(vec![m; 16]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        morsels.push(Arc::new(Plan::Struct {
            row_count: 16,
            fields: Arc::new(VecFieldSource {
                dtype: st_dt.clone(),
                cols: vec![cid_plan, dict_plan],
            }),
        }));
    }
    let root_plan = Plan::from_partitions(st_dt.clone(), morsels);

    // ClickBench Q27 shape: `WHERE url != ''` + `SELECT cid, cast(byte_length(url) as i64?)`.
    let filter_expr = not_eq(col("url"), lit("")).bind(&st_dt)?;
    let proj_expr = pack(
        [
            ("cid", col("cid")),
            (
                "len",
                cast(
                    byte_length(col("url")),
                    DType::Primitive(PType::I64, Nullability::Nullable),
                ),
            ),
        ],
        Nullability::NonNullable,
    )
    .bind(&st_dt)?;
    let program = Arc::new(ScanProgram::compile_emit_with_session(
        Some(filter_expr),
        Emit::Project(proj_expr),
        &session,
    ));

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::builder_with_scheduler(
        root_plan,
        ScanRequest::from_program(program),
        sched,
        ScanOrder::RowOrdered,
    )?
    .with_session(session.clone())
    .start();

    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut got_lens = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => {
                if got_lens.is_empty() {
                    assert_eq!(worker.registration.bindings.dictionaries.values.len(), 0);
                    assert_eq!(
                        worker.registration.bindings.dictionaries.values.eval_len(),
                        1
                    );
                }
                let st = b.as_::<vortex_array::arrays::Struct>();
                let len_col = st.unmasked_field(1);
                assert!(
                    len_col.is::<Dict>(),
                    "projected byte_length over Plan::Dict should stay DictArray, got {}",
                    len_col.encoding_id()
                );
                let prim = len_col.clone().execute::<PrimitiveArray>(&mut ctx)?;
                got_lens.extend_from_slice(prim.as_slice::<i64>());
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }

    assert!(worker.registration.bindings.dictionaries.values.is_empty());
    assert_eq!(got_lens, expected_lens);
    assert_eq!(
        byte_len_calls.load(Ordering::Relaxed),
        1,
        "ByteLengthKernel must execute ONCE on uncanonical values (O(|dict|)), not per morsel!"
    );

    // Soundness check with NULLABLE codes: `is_null(byte_length(url))` must return `true` on NULL code!
    let nullable_st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["url"]),
            vec![DType::Utf8(Nullability::Nullable)],
        ),
        Nullability::NonNullable,
    );
    let nullable_codes =
        PrimitiveArray::from_option_iter([Some(1_u16), None, Some(2)]).into_array();
    let nullable_plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(VecFieldSource {
            dtype: nullable_st_dt.clone(),
            cols: vec![Arc::new(Plan::dict(
                Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                    arr: nullable_codes,
                    object: None,
                    byte_len: 0,
                    decodes: Arc::new(AtomicUsize::new(0)),
                }))),
                Arc::clone(&shared_values),
                ShareId(78),
            ))],
        }),
    });
    let null_proj = pack(
        [
            (
                "len",
                cast(
                    byte_length(col("url")),
                    DType::Primitive(PType::I64, Nullability::Nullable),
                ),
            ),
            ("len_is_null", is_null(byte_length(col("url")))),
        ],
        Nullability::NonNullable,
    )
    .bind(&nullable_st_dt)?;
    let null_program = Arc::new(ScanProgram::compile_emit_with_session(
        None,
        Emit::Project(null_proj),
        &session,
    ));
    let null_scan = Scan::builder(
        nullable_plan,
        ScanRequest::from_program(null_program),
        ScanOrder::RowOrdered,
    )?
    .with_session(session)
    .start();
    let mut null_worker = null_scan.worker();
    let mut null_batches = Vec::new();
    loop {
        match null_worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                null_worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => null_batches.push(b),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(null_batches.len(), 1);
    let out_st = null_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    let len_mask = out_st
        .unmasked_field(0)
        .validity()?
        .execute_mask(3, &mut ctx)?;
    assert_eq!(
        len_mask,
        vortex_mask::Mask::from_iter([true, false, true]),
        "NULL code must preserve NULL output on cast(byte_length(url) as i64?)"
    );
    let is_null_bools = out_st
        .unmasked_field(1)
        .clone()
        .execute::<BoolArray>(&mut ctx)?;
    assert_eq!(
        is_null_bools.to_bit_buffer().iter().collect::<Vec<_>>(),
        vec![false, true, false],
        "non-strict outer is_null(byte_length(url)) must evaluate true on NULL code!"
    );
    Ok(())
}
