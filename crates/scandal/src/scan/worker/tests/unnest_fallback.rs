use super::*;

#[test]
fn unnest_leaf_fallback_supports_overlapping_out_of_order_listview_and_fixed_size_list()
-> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();

    // Case A: `ListViewArray` with out-of-order + overlapping `(offset, size)` slices & `NULL` parent:
    // elements = `[10, 20, 30, 40]`
    // row 0 (id=100): `(offset=2, size=2)` -> `[30, 40]`
    // row 1 (id=200): `NULL`
    // row 2 (id=300): `(offset=0, size=3)` -> `[10, 20, 30]` (overlaps index 2 and precedes row 0!)
    let lv = ListViewArray::try_new(
        PrimitiveArray::from_iter([10_i32, 20, 30, 40]).into_array(),
        PrimitiveArray::from_iter([2_u32, 0, 0]).into_array(),
        PrimitiveArray::from_iter([2_u32, 0, 3]).into_array(),
        Validity::from_iter([true, false, true]),
        &mut ctx,
    )?
    .into_array();
    let lv_batch = StructArray::try_new(
        FieldNames::from(["id", "lv"]),
        vec![
            PrimitiveArray::from_iter([100_i64, 200, 300]).into_array(),
            lv,
        ],
        3,
        Validity::NonNullable,
    )?
    .into_array();
    let lv_dt = lv_batch.dtype().clone();
    let (lv_plan, _, _, _) = TrackingLeaf::new(lv_batch);

    let elem_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let elem_filter =
        or(is_null(root()), gt_eq(root(), lit(20_i32))).bind(&elem_dt.as_nullable())?;
    let lv_path = FieldPath::from_name("lv");
    let vrow_dt =
        UnnestSpec::virtual_row_dtype(&lv_dt, &lv_path, UnnestNullHandling::PreserveNulls)?;
    let proj = pack(
        [("id", col("id")), ("v", col("lv"))],
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    // Projecting only row IDs must retain physical parent coordinates after
    // filtering out the middle list and expanding a repeated view.
    let by_id = UnnestSpec::new(lv_path.clone(), test_row_idx_expr().bind(&vrow_dt)?);
    let query = ScanRequest::new(
        Some(not_eq(col("id"), lit(200_i64)).bind(&lv_dt)?),
        Emit::unnest(by_id),
    );
    let scan = Scan::builder(lv_plan.clone(), query, ScanOrder::RowOrdered)?
        .with_row_idx_offset(100)
        .start();
    let (ids, _) = collect_all_batches(&scan)?;
    assert_eq!(
        ids[0]
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<u64>(),
        &[100, 100, 102, 102, 102]
    );

    let spec = UnnestSpec::new(lv_path, proj)
        .with_null_handling(UnnestNullHandling::PreserveNulls)
        .with_element_filter(elem_filter);
    let request = ScanRequest::new(None, Emit::unnest(spec));

    let (batches, _) = collect_all_batches(&Scan::open(lv_plan, request, ScanOrder::RowOrdered)?)?;
    assert_eq!(batches.len(), 1);
    let out_st = batches[0]
        .as_opt::<vortex_array::arrays::Struct>()
        .expect("StructArray");
    assert!(out_st.unmasked_field(0).is::<RunEnd>());
    let exec_st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    let mut got = Vec::new();
    for r in 0..exec_st.len() {
        let id_v = exec_st
            .unmasked_field(0)
            .execute_scalar(r, &mut ctx)?
            .as_primitive()
            .typed_value::<i64>()
            .unwrap();
        let v = exec_st
            .unmasked_field(1)
            .execute_scalar(r, &mut ctx)?
            .as_primitive()
            .typed_value::<i32>();
        got.push((id_v, v));
    }
    assert_eq!(
        got,
        vec![
            (100, Some(30)),
            (100, Some(40)),
            (200, None),
            (300, Some(20)),
            (300, Some(30)),
        ]
    );

    // Case B: `FixedSizeListArray` (`list_size = 2`).
    let fsl = FixedSizeListArray::try_new(
        PrimitiveArray::from_iter([5_i32, 15, 25, 35]).into_array(),
        2,
        Validity::NonNullable,
        2,
    )?
    .into_array();
    let fsl_batch = StructArray::try_new(
        FieldNames::from(["id", "fsl"]),
        vec![PrimitiveArray::from_iter([1_i64, 2]).into_array(), fsl],
        2,
        Validity::NonNullable,
    )?
    .into_array();
    let fsl_dt = fsl_batch.dtype().clone();
    let (fsl_plan, _, _, _) = TrackingLeaf::new(fsl_batch);
    let fsl_path = FieldPath::from_name("fsl");
    let fsl_vrow = UnnestSpec::virtual_row_dtype(&fsl_dt, &fsl_path, UnnestNullHandling::Drop)?;
    let fsl_proj = pack(
        [("id", col("id")), ("v", col("fsl"))],
        Nullability::NonNullable,
    )
    .bind(&fsl_vrow)?;
    let fsl_spec = UnnestSpec::new(fsl_path, fsl_proj)
        .with_element_filter(gt_eq(root(), lit(15_i32)).bind(&elem_dt)?);
    let fsl_program = Arc::new(ScanProgram::compile_emit(None, Emit::unnest(fsl_spec)));
    let (fsl_batches, _) = collect_all_batches(&Scan::open(
        fsl_plan,
        ScanRequest::from_program(fsl_program),
        ScanOrder::RowOrdered,
    )?)?;
    let fsl_st = fsl_batches[0]
        .as_opt::<vortex_array::arrays::Struct>()
        .unwrap();
    assert!(fsl_st.unmasked_field(0).is::<RunEnd>());
    let fsl_exec = fsl_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        fsl_exec
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[1, 2, 2]
    );
    assert_eq!(
        fsl_exec
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i32>(),
        &[15, 25, 35]
    );
    Ok(())
}
