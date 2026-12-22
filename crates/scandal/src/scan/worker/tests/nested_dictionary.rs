use super::*;

#[test]
fn nested_struct_dict_filter_and_negative_cost_projection_pushdown_with_nullable_ancestors()
-> VortexResult<()> {
    let session = vortex_session::VortexSession::empty()
        .with::<vortex_array::dtype::session::DTypeSession>()
        .with::<vortex_array::session::ArraySession>()
        .with::<vortex_array::optimizer::kernels::KernelSession>()
        .with::<vortex_array::scalar_fn::session::ScalarFnSession>()
        .with::<vortex_array::aggregate_fn::session::AggregateFnSession>()
        .with::<vortex_array::memory::MemorySession>()
        .with::<vortex_expr::stats::StatsSession>();
    vortex_expr::initialize(&session);
    vortex_functions::initialize(&session);
    EvidenceEvaluator::register_rules(&session);

    let byte_len_calls = Arc::new(AtomicUsize::new(0));
    session.kernels().register_execute_parent_kernel(
        ByteLength.id(),
        VarBin,
        CountingVarBinByteLengthKernel {
            calls: Arc::clone(&byte_len_calls),
        },
    );

    // 3-hop nested schema: `{ cid: i32, a: { b: { url: Utf8, unused: i64 } } }`
    let b_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["url", "unused"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let a_dt = DType::Struct(
        StructFields::new(FieldNames::from(["b"]), vec![b_dt.clone()]),
        Nullability::NonNullable,
    );
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["cid", "a"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                a_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let dict_strings: Vec<String> = (0..64)
        .map(|i| {
            if i == 0 {
                String::new()
            } else {
                format!("https://nested.example.org/p/{i}/{}", "x".repeat(i))
            }
        })
        .collect();
    let dict_refs: Vec<&str> = dict_strings.iter().map(String::as_str).collect();
    let raw_values = VarBinArray::from_strs(dict_refs).into_array();
    assert!(!raw_values.is_canonical());

    let val_decodes = Arc::new(AtomicUsize::new(0));
    let shared_values = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: raw_values,
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&val_decodes),
    })));
    let total_codes_decodes = Arc::new(AtomicUsize::new(0));
    let unused_decodes = Arc::new(AtomicUsize::new(0));

    let mut morsels = Vec::with_capacity(6);
    let mut expected_lens = Vec::new();
    for m in 0..6_i32 {
        let codes_vec: Vec<u16> = (0..16_u16).map(|r| (m as u16 * 5 + r) % 64).collect();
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
                decodes: Arc::clone(&total_codes_decodes),
            }))),
            Arc::clone(&shared_values),
            ShareId(301),
        ));
        let unused_plan = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([999_i64; 16]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::clone(&unused_decodes),
        })));
        let b_plan = Arc::new(Plan::Struct {
            row_count: 16,
            fields: Arc::new(VecFieldSource {
                dtype: b_dt.clone(),
                cols: vec![dict_plan, unused_plan],
            }),
        });
        let a_plan = Arc::new(Plan::Struct {
            row_count: 16,
            fields: Arc::new(VecFieldSource {
                dtype: a_dt.clone(),
                cols: vec![b_plan],
            }),
        });
        let cid_plan = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter(vec![m; 16]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        morsels.push(Arc::new(Plan::Struct {
            row_count: 16,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![cid_plan, a_plan],
            }),
        }));
    }
    let concat_plan = Plan::from_partitions(root_dt.clone(), morsels);

    let url_expr = || get_item("url", get_item("b", col("a")));
    let filter_expr = not_eq(url_expr(), lit("")).bind(&root_dt)?;
    let proj_expr = pack(
        [
            ("cid", col("cid")),
            (
                "len",
                cast(
                    byte_length(url_expr()),
                    DType::Primitive(PType::I64, Nullability::Nullable),
                ),
            ),
        ],
        Nullability::NonNullable,
    )
    .bind(&root_dt)?;
    let program = Arc::new(ScanProgram::compile_emit_with_session(
        Some(filter_expr),
        Emit::Project(proj_expr),
        &session,
    ));

    let scan = Scan::builder(
        concat_plan,
        ScanRequest::from_program(program),
        ScanOrder::RowOrdered,
    )?
    .with_session(session.clone())
    .start();
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut got_lens = Vec::new();
    loop {
        let b = match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute_with(&mut ctx))?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => batch,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => continue,
            ScanWorkerProgress::Done => break,
        };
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
            "3-hop nested byte_length(a.b.url) must stay DictArray, got {}",
            len_col.encoding_id()
        );
        let prim = len_col.clone().execute::<PrimitiveArray>(&mut ctx)?;
        got_lens.extend_from_slice(prim.as_slice::<i64>());
    }
    assert_eq!(got_lens, expected_lens);
    assert_eq!(
        val_decodes.load(Ordering::Relaxed),
        1,
        "DictValues on nested a.b.url must decode dictionary values ONCE across all 6 morsels!"
    );
    assert_eq!(
        total_codes_decodes.load(Ordering::Relaxed),
        6,
        "slot_for_path col_cache must reuse filtered DictArray in Project without re-decoding codes!"
    );
    assert_eq!(unused_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(byte_len_calls.load(Ordering::Relaxed), 1);

    // Part B: Nullable enclosing struct `a` (`validity = [true, false, true, false]`) where
    // unmasked `url.codes = [1, 1, 0, 1]` (`values = ["AIR", "RAIL"]`).
    // Rows 1 and 3 have `a == NULL` even though their unmasked `codes` point to `"RAIL"`!
    let null_a_dt = DType::Struct(
        StructFields::new(FieldNames::from(["b"]), vec![b_dt.clone()]),
        Nullability::Nullable,
    );
    let null_root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["cid", "a"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                null_a_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );
    let build_nullable_ancestor_plan = || {
        let vals = Arc::new(Plan::Leaf(Arc::new(RawArrayLeaf {
            arr: VarBinArray::from_strs(vec!["AIR", "RAIL"]).into_array(),
        })));
        let codes = TrackingLeaf::new(PrimitiveArray::from_iter([1_u16, 1, 0, 1]).into_array()).0;
        let dict_plan = Arc::new(Plan::dict(codes, vals, ShareId(302)));
        let b_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: b_dt.clone(),
                cols: vec![
                    dict_plan,
                    TrackingLeaf::new(PrimitiveArray::from_iter([0_i64; 4]).into_array()).0,
                ],
            }),
        });
        let a_val =
            TrackingLeaf::new(BoolArray::from_iter([true, false, true, false]).into_array()).0;
        let a_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: null_a_dt.clone(),
                cols: vec![b_plan],
                validity: Some(a_val),
            }),
        });
        Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: null_root_dt.clone(),
                cols: vec![
                    TrackingLeaf::new(PrimitiveArray::from_iter([10_i32, 20, 30, 40]).into_array())
                        .0,
                    a_plan,
                ],
            }),
        })
    };

    // B1: `WHERE a.b.url == 'RAIL'` -> must intersect `a.validity` so ONLY row 0 (`cid = 10`) passes!
    let eq_rail = eq(url_expr(), lit("RAIL")).bind(&null_root_dt)?;
    let cid_proj = pack([("cid", col("cid"))], Nullability::NonNullable).bind(&null_root_dt)?;
    let program_eq = Arc::new(ScanProgram::compile_emit_with_session(
        Some(eq_rail),
        Emit::Project(cid_proj.clone()),
        &session,
    ));
    let (eq_batches, _) = collect_all_batches(&Scan::open(
        build_nullable_ancestor_plan(),
        ScanRequest::from_program(program_eq),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(eq_batches.len(), 1);
    let eq_st = eq_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        eq_st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i32>(),
        &[10],
        "NULL outer struct rows 1 and 3 must NOT match a.b.url == 'RAIL'!"
    );

    // B2: `WHERE a.b.url IS NULL` -> `codes` is NonNullable, yet `a` is Nullable so rows 1 & 3 MUST match!
    let is_null_pred = is_null(url_expr()).bind(&null_root_dt)?;
    let program_null = Arc::new(ScanProgram::compile_emit_with_session(
        Some(is_null_pred),
        Emit::Project(cid_proj),
        &session,
    ));
    let (null_batches, _) = collect_all_batches(&Scan::open(
        build_nullable_ancestor_plan(),
        ScanRequest::from_program(program_null),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(null_batches.len(), 1);
    let null_st = null_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        null_st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i32>(),
        &[20, 40],
        "NULL outer struct rows 1 and 3 MUST match a.b.url IS NULL!"
    );

    // B3: Unfiltered `SELECT cast(byte_length(a.b.url) as i64?)` when `a` has NULL rows:
    // `try_resolve_dict_target` must bail out on `a`'s non-trivial validity so rows 1 & 3 are NULL!
    let len_only_proj = pack(
        [(
            "len",
            cast(
                byte_length(url_expr()),
                DType::Primitive(PType::I64, Nullability::Nullable),
            ),
        )],
        Nullability::NonNullable,
    )
    .bind(&null_root_dt)?;
    let program_len_null = Arc::new(ScanProgram::compile_emit_with_session(
        None,
        Emit::Project(len_only_proj),
        &session,
    ));
    let scan_len_null = Scan::builder(
        build_nullable_ancestor_plan(),
        ScanRequest::from_program(program_len_null),
        ScanOrder::RowOrdered,
    )?
    .with_session(session)
    .start();
    let (len_null_batches, _) = collect_all_batches(&scan_len_null)?;
    let len_null_st = len_null_batches[0]
        .clone()
        .execute::<StructArray>(&mut ctx)?;
    let len_col_out = len_null_st.unmasked_field(0).clone();
    let got_opt_lens: Vec<Option<i64>> = (0..len_col_out.len())
        .map(|i| {
            len_col_out
                .execute_scalar(i, &mut ctx)
                .unwrap()
                .as_primitive()
                .typed_value::<i64>()
        })
        .collect();
    assert_eq!(got_opt_lens, vec![Some(4), None, Some(3), None]);
    Ok(())
}
