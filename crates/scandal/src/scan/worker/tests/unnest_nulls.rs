use super::*;

#[test]
fn unnest_null_handling_modes_with_nonnullable_struct_subfields() -> VortexResult<()> {
    // Element Struct has NonNullable subfields `a: i32` and `b: i64`.
    let elem_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::Nullable);
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["id", "items"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let build_plan = || -> (Arc<Plan>, Arc<AtomicUsize>) {
        let (id_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array());
        let (a_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([1_i32, 2, 3]).into_array());
        let (b_col, _, b_decodes, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([100_i64, 200, 300]).into_array());
        let elem_plan = Arc::new(Plan::Struct {
            row_count: 3,
            fields: Arc::new(VecFieldSource {
                dtype: elem_dt.clone(),
                cols: vec![a_col, b_col],
            }),
        });
        // Row 0: `[0..2)`, Row 1: `[]` (`[2..2)`, valid), Row 2: `NULL` (`[2..2)`, invalid), Row 3: `[2..3)`
        let (offsets_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 2, 2, 3]).into_array());
        let (val_col, _, _, _) =
            TrackingLeaf::new(BoolArray::from_iter([true, true, false, true]).into_array());
        let list_plan = Arc::new(Plan::List {
            row_count: 4,
            dtype: list_dt.clone(),
            mapping: ListMapping::Offsets(offsets_col),
            elements: elem_plan,
            validity: Some(val_col),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![id_col, list_plan],
            }),
        });
        (root_plan, b_decodes)
    };

    let run_mode = |mode: UnnestNullHandling,
                    elem_filter: Option<BoundExpression>|
     -> VortexResult<(Vec<(i64, Option<i32>, Option<i64>)>, usize)> {
        let (plan, b_decodes) = build_plan();
        let list_path = FieldPath::from_name("items");
        let vrow_dt = UnnestSpec::virtual_row_dtype(&root_dt, &list_path, mode)?;
        let proj = pack(
            [
                ("id", col("id")),
                ("a", get_item("a", col("items"))),
                ("b", get_item("b", col("items"))),
            ],
            Nullability::NonNullable,
        )
        .bind(&vrow_dt)?;
        let mut spec = UnnestSpec::new(list_path, proj).with_null_handling(mode);
        if let Some(ef) = elem_filter {
            spec = spec.with_element_filter(ef);
        }
        let request = ScanRequest::new(None, Emit::unnest(spec));
        let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
        let (batches, _) = collect_all_batches(&scan)?;
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut rows = Vec::new();
        for batch in batches {
            let st = batch.execute::<StructArray>(&mut ctx)?;
            let id_col = st.unmasked_field(0).clone();
            let a_col = st.unmasked_field(1).clone();
            let b_col = st.unmasked_field(2).clone();
            for r in 0..st.len() {
                let id_v = id_col
                    .execute_scalar(r, &mut ctx)?
                    .as_primitive()
                    .typed_value::<i64>()
                    .unwrap();
                let a_v = a_col
                    .execute_scalar(r, &mut ctx)?
                    .as_primitive()
                    .typed_value::<i32>();
                let b_v = b_col
                    .execute_scalar(r, &mut ctx)?
                    .as_primitive()
                    .typed_value::<i64>();
                rows.push((id_v, a_v, b_v));
            }
        }
        Ok((rows, b_decodes.load(Ordering::Relaxed)))
    };

    // 1. `Drop`: drops both valid `[]` (id=20) and `NULL` (id=30).
    let (drop_rows, _) = run_mode(UnnestNullHandling::Drop, None)?;
    assert_eq!(
        drop_rows,
        vec![
            (10, Some(1), Some(100)),
            (10, Some(2), Some(200)),
            (40, Some(3), Some(300)),
        ]
    );

    // 2. `PreserveNulls` (SQL `LEFT JOIN UNNEST` / DuckDB): drops valid `[]` (id=20), preserves `NULL` (id=30)!
    let (pres_null_rows, _) = run_mode(UnnestNullHandling::PreserveNulls, None)?;
    assert_eq!(
        pres_null_rows,
        vec![
            (10, Some(1), Some(100)),
            (10, Some(2), Some(200)),
            (30, None, None),
            (40, Some(3), Some(300)),
        ]
    );

    // 3. `PreserveNullsAndEmpty` (DataFusion `preserve_nulls = true`): preserves BOTH `[]` and `NULL`!
    let (pres_all_rows, _) = run_mode(UnnestNullHandling::PreserveNullsAndEmpty, None)?;
    assert_eq!(
        pres_all_rows,
        vec![
            (10, Some(1), Some(100)),
            (10, Some(2), Some(200)),
            (20, None, None),
            (30, None, None),
            (40, Some(3), Some(300)),
        ]
    );

    // 4a. `PreserveNulls` + null-rejecting `element_filter` (`a > 99`):
    // `a > 99` evaluates to `NULL -> false` on synthesized `NULL` rows, so ALL rows (including
    // parent 30's `NULL` list) are rejected with 0 decodes on `b`!
    let ef_reject = gt(col("a"), lit(99_i32)).bind(&elem_dt)?;
    let (filtered_pres_null, b_decodes) =
        run_mode(UnnestNullHandling::PreserveNulls, Some(ef_reject))?;
    assert_eq!(b_decodes, 0, "0 surviving elements means 0 decodes on b!");
    assert!(filtered_pres_null.is_empty());

    // 4b. `PreserveNulls` + null-accepting `element_filter` (`a IS NULL`):
    // Real elements `[1, 2, 3]` are non-null (rejected), empty `[]` parent 20 is dropped by
    // `PreserveNulls`, and `NULL` parent 30's synthesized `NULL` row satisfies `a IS NULL`!
    let ef_accept_null = is_null(col("a")).bind(&elem_dt.as_nullable())?;
    let (filtered_is_null, b_decodes_null) =
        run_mode(UnnestNullHandling::PreserveNulls, Some(ef_accept_null))?;
    assert_eq!(b_decodes_null, 0);
    assert_eq!(filtered_is_null, vec![(30, None, None)]);
    Ok(())
}

#[test]
fn unnest_nested_list_path_and_nullable_ancestor_struct() -> VortexResult<()> {
    let list_dt = DType::List(
        Arc::new(DType::Primitive(PType::I32, Nullability::NonNullable)),
        Nullability::NonNullable,
    );
    let outer_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["meta", "items"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::Nullable,
    );
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["k", "outer"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                outer_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let make_plan = || {
        let (k_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([0_i64, 1, 2]).into_array());
        let (meta_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([11_i32, 22, 33]).into_array());
        let (elems, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([100_i32, 200, 300, 400]).into_array());
        // Underlying offsets has `[300]` at row 1, BUT `outer` struct validity is `false` at row 1!
        let (offsets, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 3, 4]).into_array());
        let list_plan = Arc::new(Plan::List {
            row_count: 3,
            dtype: list_dt.clone(),
            mapping: ListMapping::Offsets(offsets),
            elements: elems,
            validity: None,
        });
        let (outer_val, _, _, _) =
            TrackingLeaf::new(BoolArray::from_iter([true, false, true]).into_array());
        let outer_plan = Arc::new(Plan::Struct {
            row_count: 3,
            fields: Arc::new(NullableVecFieldSource {
                dtype: outer_dt.clone(),
                cols: vec![meta_col, list_plan],
                validity: Some(outer_val),
            }),
        });
        Arc::new(Plan::Struct {
            row_count: 3,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![k_col, outer_plan],
            }),
        })
    };

    let list_path = FieldPath::from(vec![
        Field::Name("outer".into()),
        Field::Name("items".into()),
    ]);
    assert!(UnnestSpec::path_is_nullable(&root_dt, &list_path)?);

    // 1. `Drop`: row 1 (`outer == NULL`) is dropped despite underlying `[300]` slice!
    let vrow_drop = UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::Drop)?;
    let proj_drop = pack(
        [
            ("k", col("k")),
            ("meta", get_item("meta", col("outer"))),
            ("item", get_item("items", col("outer"))),
        ],
        Nullability::NonNullable,
    )
    .bind(&vrow_drop)?;
    let program_drop = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::unnest(UnnestSpec::new(list_path.clone(), proj_drop)),
    ));
    let (drop_batches, _) = collect_all_batches(&Scan::open(
        make_plan(),
        ScanRequest::from_program(program_drop),
        ScanOrder::RowOrdered,
    )?)?;
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let drop_st = drop_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        drop_st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[0, 0, 2]
    );
    assert_eq!(
        drop_st
            .unmasked_field(2)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i32>(),
        &[100, 200, 400]
    );

    // 2. `PreserveNulls`: row 1 emits `(k=1, meta=NULL, item=NULL)`!
    let vrow_pres =
        UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::PreserveNulls)?;
    let proj_pres = pack(
        [
            ("k", col("k")),
            ("meta", get_item("meta", col("outer"))),
            ("item", get_item("items", col("outer"))),
        ],
        Nullability::NonNullable,
    )
    .bind(&vrow_pres)?;
    let program_pres = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::unnest(
            UnnestSpec::new(list_path, proj_pres)
                .with_null_handling(UnnestNullHandling::PreserveNulls),
        ),
    ));
    let (pres_batches, _) = collect_all_batches(&Scan::open(
        make_plan(),
        ScanRequest::from_program(program_pres),
        ScanOrder::RowOrdered,
    )?)?;
    let pres_st = pres_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(pres_st.len(), 4);
    let mut rows = Vec::new();
    for r in 0..4 {
        let kv = pres_st
            .unmasked_field(0)
            .execute_scalar(r, &mut ctx)?
            .as_primitive()
            .typed_value::<i64>()
            .unwrap();
        let mv = pres_st
            .unmasked_field(1)
            .execute_scalar(r, &mut ctx)?
            .as_primitive()
            .typed_value::<i32>();
        let iv = pres_st
            .unmasked_field(2)
            .execute_scalar(r, &mut ctx)?
            .as_primitive()
            .typed_value::<i32>();
        rows.push((kv, mv, iv));
    }
    assert_eq!(
        rows,
        vec![
            (0, Some(11), Some(100)),
            (0, Some(11), Some(200)),
            (1, None, None),
            (2, Some(33), Some(400)),
        ]
    );
    Ok(())
}
