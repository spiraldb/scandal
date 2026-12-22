use super::*;

#[test]
fn unnest_plan_list_prunes_element_zones_late_materializes_subfields_and_emits_run_end_parents()
-> VortexResult<()> {
    let elem_struct_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["l_discount", "l_extendedprice", "l_unused"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let list_dt = DType::List(Arc::new(elem_struct_dt.clone()), Nullability::NonNullable);
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["o_orderkey", "o_custkey", "lineitem_data"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let (o_orderkey, ok_reads, ok_decodes, ok_rows) =
        TrackingLeaf::new(PrimitiveArray::from_iter([100_i64, 200, 300, 400]).into_array());
    let (o_custkey, ck_reads, ck_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array());

    // 8 elements across 4 zones (`rows_per_zone = 2`), 2 elements per parent order (`[0, 2, 4, 6, 8]`):
    // - Zone 0 (`[0..2)`): `[1, 2]` -> max 2 < 5 (pruned!)
    // - Zone 1 (`[2..4)`): `[4, 6]` -> overlaps `>= 5` (row 2 fails, row 3 passes!)
    // - Zone 2 (`[4..6)`): `[7, 8]` -> overlaps `>= 5` (rows 4 and 5 pass!)
    // - Zone 3 (`[6..8)`): `[0, 1]` -> max 1 < 5 (pruned!)
    let (disc_leaf, _, disc_decodes, disc_rows) =
        TrackingLeaf::new(PrimitiveArray::from_iter([1_i32, 2, 4, 6, 7, 8, 0, 1]).into_array());
    let zones = vec![
        Some(ZoneStats {
            min: Some(Scalar::from(1_i32)),
            max: Some(Scalar::from(2_i32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(4_i32)),
            max: Some(Scalar::from(6_i32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(7_i32)),
            max: Some(Scalar::from(8_i32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(0_i32)),
            max: Some(Scalar::from(1_i32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
    ];
    let disc_zoned = Arc::new(Plan::zoned(
        disc_leaf,
        Arc::new(FixedElemZoneSource {
            rows_per_zone: 2,
            total_rows: 8,
            col_dtype: DType::Primitive(PType::I32, Nullability::NonNullable),
            zones,
        }),
    ));
    let (price_leaf, _, price_decodes, price_rows) = TrackingLeaf::new(
        PrimitiveArray::from_iter([10_i64, 20, 25, 30, 40, 50, 60, 70]).into_array(),
    );
    let (unused_leaf, unused_reads, unused_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([9_i64; 8]).into_array());

    let elem_plan = Arc::new(Plan::Struct {
        row_count: 8,
        fields: Arc::new(VecFieldSource {
            dtype: elem_struct_dt.clone(),
            cols: vec![disc_zoned, price_leaf, unused_leaf],
        }),
    });
    let (offsets_plan, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 4, 6, 8]).into_array());
    let list_plan = Arc::new(Plan::List {
        row_count: 4,
        dtype: list_dt,
        mapping: ListMapping::Offsets(offsets_plan),
        elements: elem_plan,
        validity: None,
    });
    let root_plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: root_dt.clone(),
            cols: vec![o_orderkey, o_custkey, list_plan],
        }),
    });

    let elem_filter = gt_eq(col("l_discount"), lit(5_i32)).bind(&elem_struct_dt)?;
    let list_path = FieldPath::from_name("lineitem_data");
    let vrow_dt = UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::Drop)?;
    let proj = pack(
        [
            ("o_orderkey", col("o_orderkey")),
            ("disc", get_item("l_discount", col("lineitem_data"))),
            ("price", get_item("l_extendedprice", col("lineitem_data"))),
        ],
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    let spec = UnnestSpec::new(list_path, proj).with_element_filter(elem_filter);
    let request = ScanRequest::new(None, Emit::unnest(spec));

    let scan = Scan::open(root_plan, request, ScanOrder::RowOrdered)?;
    let (batches, stats) = collect_all_batches(&scan)?;

    // 1. Dead element zones 0 and 3 pruned before element data I/O.
    assert_eq!(stats.static_zones_pruned, 2);
    // 2. Unused parent & element subfields have ZERO reads and ZERO decodes.
    assert_eq!(ck_reads.load(Ordering::Relaxed), 0);
    assert_eq!(ck_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(unused_reads.load(Ordering::Relaxed), 0);
    assert_eq!(unused_decodes.load(Ordering::Relaxed), 0);
    // 3. `l_discount` decoded ONCE over the 4 unpruned rows `[2..6)` (reused in projection!).
    assert_eq!(disc_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(disc_rows.load(Ordering::Relaxed), 4);
    // 4. `l_extendedprice` late-materialized ONLY for the 3 surviving element rows `[3, 4, 5]`.
    assert_eq!(price_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(price_rows.load(Ordering::Relaxed), 3);
    // 5. `o_orderkey` decoded ONLY for the 2 surviving parent orders `[1, 2]`.
    assert_eq!(ok_reads.load(Ordering::Relaxed), 1);
    assert_eq!(ok_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(ok_rows.load(Ordering::Relaxed), 2);

    assert_eq!(batches.len(), 1);
    let st = batches[0]
        .as_opt::<vortex_array::arrays::Struct>()
        .expect("StructArray batch");
    let ok_col = st.unmasked_field(0);
    assert!(
        ok_col.is::<RunEnd>(),
        "expected parent column to stay RunEndArray, got {}",
        ok_col.encoding_id()
    );
    let re = ok_col.as_::<RunEnd>();
    assert_eq!(re.values().len(), 2);
    assert_eq!(re.len(), 3);

    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let ok_vals = ok_col.clone().execute::<PrimitiveArray>(&mut ctx)?;
    let disc_vals = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let price_vals = st
        .unmasked_field(2)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(ok_vals.as_slice::<i64>(), &[200, 300, 300]);
    assert_eq!(disc_vals.as_slice::<i32>(), &[6, 7, 8]);
    assert_eq!(price_vals.as_slice::<i64>(), &[30, 40, 50]);
    Ok(())
}

#[test]
fn unnest_zero_column_count_star_reads_only_offsets_and_validity() -> VortexResult<()> {
    let elem_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::Nullable);
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["parent_x", "vals"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let (px_col, px_reads, px_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 2, 3, 4]).into_array());
    let (elem_col, elem_reads, elem_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 20, 30]).into_array());
    let (offsets_col, off_reads, off_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 2, 2, 3]).into_array());
    let (val_col, val_reads, val_decodes, _) =
        TrackingLeaf::new(BoolArray::from_iter([true, true, false, true]).into_array());

    let list_plan = Arc::new(Plan::List {
        row_count: 4,
        dtype: list_dt,
        mapping: ListMapping::Offsets(offsets_col),
        elements: elem_col,
        validity: Some(val_col),
    });
    let root_plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: root_dt.clone(),
            cols: vec![px_col, list_plan],
        }),
    });

    let list_path = FieldPath::from_name("vals");
    let vrow_dt =
        UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::PreserveNulls)?;
    let empty_proj = pack(
        Vec::<(&str, crate::plan::Expression)>::new(),
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    let spec = UnnestSpec::new(list_path, empty_proj)
        .with_null_handling(UnnestNullHandling::PreserveNulls);
    let request = ScanRequest::new(None, Emit::unnest(spec));

    let scan = Scan::open(root_plan, request, ScanOrder::Unordered)?;
    let (batches, _) = collect_all_batches(&scan)?;
    let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_rows, 4);
    assert_eq!(off_reads.load(Ordering::Relaxed), 1);
    assert_eq!(off_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(val_reads.load(Ordering::Relaxed), 1);
    assert!(val_decodes.load(Ordering::Relaxed) >= 1);
    assert_eq!(px_reads.load(Ordering::Relaxed), 0);
    assert_eq!(px_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(elem_reads.load(Ordering::Relaxed), 0);
    assert_eq!(elem_decodes.load(Ordering::Relaxed), 0);
    Ok(())
}
