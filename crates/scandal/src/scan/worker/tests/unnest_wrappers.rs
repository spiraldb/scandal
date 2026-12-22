use super::*;

#[test]
fn unnest_regression_tests_for_nested_merge_run_end_elements_and_deleted_wrappers()
-> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();

    // 1. Recursive `merge_elem_structs`: `elem` has `nested: Struct { x: i32, y: i64 }` + `z: i64`.
    //    `element_filter` reads `nested.x >= 20` (`cached` decodes ONLY `nested.x`), while
    //    `projection` reads BOTH `nested.x` AND `nested.y` (`rem` decodes ONLY `nested.y`)!
    let nested_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["x", "y"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let elem_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["nested", "z"]),
            vec![
                nested_dt.clone(),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["pid", "items"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let (pid_col, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 2]).into_array());
    let (x_col, _, x_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([10_i32, 20, 30]).into_array());
    let (y_col, _, y_decodes, y_rows) =
        TrackingLeaf::new(PrimitiveArray::from_iter([100_i64, 200, 300]).into_array());
    let (z_col, z_reads, z_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([9_i64, 9, 9]).into_array());

    let nested_plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(VecFieldSource {
            dtype: nested_dt,
            cols: vec![x_col, y_col],
        }),
    });
    let elem_plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(VecFieldSource {
            dtype: elem_dt.clone(),
            cols: vec![nested_plan, z_col],
        }),
    });
    let (off_col, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 3]).into_array());
    let list_plan = Arc::new(Plan::List {
        row_count: 2,
        dtype: list_dt.clone(),
        mapping: ListMapping::Offsets(off_col),
        elements: elem_plan,
        validity: None,
    });
    let root_plan = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: root_dt.clone(),
            cols: vec![pid_col, Arc::clone(&list_plan)],
        }),
    });

    // Also verify `try_resolve_unnest_list_target` refuses to strip an inner `Plan::Deleted`!
    let inner_deleted_list = Arc::new(Plan::Deleted {
        data: list_plan,
        deletes: Arc::new(StaticDeleteSource(RowSet::from_range(0..1))),
    });
    let root_with_inner_del = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: root_dt.clone(),
            cols: vec![
                TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 2]).into_array()).0,
                inner_deleted_list,
            ],
        }),
    });
    assert!(
        crate::scan::unnest::try_resolve_unnest_list_target(
            &root_with_inner_del,
            &FieldPath::from_name("items")
        )?
        .is_none(),
        "inner Plan::Deleted must not be stripped by peel_wrappers!"
    );

    let list_path = FieldPath::from_name("items");
    let elem_filter = gt_eq(get_item("x", col("nested")), lit(20_i32)).bind(&elem_dt)?;
    let vrow_dt = UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::Drop)?;
    let proj = pack(
        [
            ("pid", col("pid")),
            ("x", get_item("x", get_item("nested", col("items")))),
            ("y", get_item("y", get_item("nested", col("items")))),
        ],
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    let request = ScanRequest::new(
        None,
        Emit::unnest(UnnestSpec::new(list_path, proj).with_element_filter(elem_filter)),
    );
    let (batches, _) =
        collect_all_batches(&Scan::open(root_plan, request, ScanOrder::RowOrdered)?)?;
    assert_eq!(x_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(y_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(y_rows.load(Ordering::Relaxed), 2);
    assert_eq!(z_reads.load(Ordering::Relaxed), 0);
    assert_eq!(z_decodes.load(Ordering::Relaxed), 0);
    let out_st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        out_st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i32>(),
        &[20, 30]
    );
    assert_eq!(
        out_st
            .unmasked_field(2)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[200, 300]
    );

    // 2. `RunEnd`-encoded ELEMENT column whose run count (`2`) equals `surviving_parents` (`2`)
    //    with DIFFERENT run boundaries (`elem ends = [3, 4], values = [100, 200]` vs parent
    //    `ends = [2, 4], values = [10, 20]`) under `post_filter`:
    let elem_re = RunEnd::try_new(
        PrimitiveArray::from_iter([3_u32, 4]).into_array(),
        PrimitiveArray::from_iter([100_i64, 200]).into_array(),
        &mut ctx,
    )?
    .into_array();
    let re_elem_plan = Arc::new(Plan::Leaf(Arc::new(RawArrayLeaf { arr: elem_re })));
    let re_list_dt = DType::List(
        Arc::new(DType::Primitive(PType::I64, Nullability::NonNullable)),
        Nullability::NonNullable,
    );
    let re_root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["p", "vals"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                re_list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );
    let re_list_plan = Arc::new(Plan::List {
        row_count: 2,
        dtype: re_list_dt,
        mapping: ListMapping::Offsets(
            TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 4]).into_array()).0,
        ),
        elements: re_elem_plan,
        validity: None,
    });
    let re_root_plan = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: re_root_dt.clone(),
            cols: vec![
                TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 20]).into_array()).0,
                re_list_plan,
            ],
        }),
    });
    // Unnested before `post_filter`:
    // row 0: `(p=10, vals=100)`
    // row 1: `(p=10, vals=100)`
    // row 2: `(p=20, vals=100)`  <-- `vals` is STILL `100` (from elem run `[0..3)`), NOT `200`!
    // row 3: `(p=20, vals=200)`
    // `post_filter`: `p == 20` keeps rows 2 & 3 -> `[(20, 100), (20, 200)]`!
    let re_path = FieldPath::from_name("vals");
    let re_vrow = UnnestSpec::virtual_row_dtype(&re_root_dt, &re_path, UnnestNullHandling::Drop)?;
    let re_post = eq(col("p"), lit(20_i64)).bind(&re_vrow)?;
    let re_proj = pack(
        [("p", col("p")), ("v", col("vals"))],
        Nullability::NonNullable,
    )
    .bind(&re_vrow)?;
    let re_program = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::unnest(UnnestSpec::new(re_path, re_proj).with_post_filter(re_post)),
    ));
    let (re_batches, _) = collect_all_batches(&Scan::open(
        re_root_plan,
        ScanRequest::from_program(re_program),
        ScanOrder::RowOrdered,
    )?)?;
    let re_raw_st = re_batches[0]
        .as_opt::<vortex_array::arrays::Struct>()
        .unwrap();
    assert!(re_raw_st.unmasked_field(0).is::<RunEnd>());
    let re_out_st = re_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        re_out_st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[20, 20]
    );
    assert_eq!(
        re_out_st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[100, 200]
    );
    Ok(())
}
