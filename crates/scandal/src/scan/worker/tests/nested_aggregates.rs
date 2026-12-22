use super::*;

#[test]
fn nested_struct_group_by_constant_zone_aggregation_and_distinct_dict_values() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);

    // 1. Constant-zone `GROUP BY a.b` + `COUNT(*)`, `SUM(a.v)` over nested `Plan::Struct`:
    // Zone 0 (`[0..2)`): `b = [10, 10]`, `v = [5, 5]` (exact constant!)
    // Zone 1 (`[2..4)`): `b = [20, 20]`, `v = [7, 7]` (exact constant!)
    let key_zones = vec![
        Some(ZoneStats {
            min: Some(Scalar::from(10_i64)),
            max: Some(Scalar::from(10_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(20_i64)),
            max: Some(Scalar::from(20_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
    ];
    let val_zones = vec![
        Some(ZoneStats {
            min: Some(Scalar::from(5_i64)),
            max: Some(Scalar::from(5_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(7_i64)),
            max: Some(Scalar::from(7_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
    ];

    let build_gb_plan = |a_validity: Option<Vec<bool>>| {
        let a_null = if a_validity.is_some() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        let a_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["b", "v"]),
                vec![i64_dt.clone(), i64_dt.clone()],
            ),
            a_null,
        );
        let root_dt = DType::Struct(
            StructFields::new(FieldNames::from(["a"]), vec![a_dt.clone()]),
            Nullability::NonNullable,
        );
        let (b_leaf, _, b_decodes, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 10, 20, 20]).into_array());
        let (v_leaf, _, v_decodes, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([5_i64, 5, 7, 7]).into_array());
        let b_idx = Arc::new(Plan::zoned(
            b_leaf,
            Arc::new(FixedElemZoneSource {
                rows_per_zone: 2,
                total_rows: 4,
                col_dtype: i64_dt.clone(),
                zones: key_zones.clone(),
            }),
        ));
        let v_idx = Arc::new(Plan::zoned(
            v_leaf,
            Arc::new(FixedElemZoneSource {
                rows_per_zone: 2,
                total_rows: 4,
                col_dtype: i64_dt.clone(),
                zones: val_zones.clone(),
            }),
        ));
        let val_plan =
            a_validity.map(|bits| TrackingLeaf::new(BoolArray::from_iter(bits).into_array()).0);
        let a_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: a_dt,
                cols: vec![b_idx, v_idx],
                validity: val_plan,
            }),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![a_plan],
            }),
        });
        (root_dt, root_plan, b_decodes, v_decodes)
    };

    // 1a. Non-nullable `a`: constant zones provide partials without decoding leaves on both `a.b` and `a.v`!
    let (gb_dt, gb_plan, b_dec, v_dec) = build_gb_plan(None);
    let key_expr = get_item("b", col("a")).bind(&gb_dt)?;
    let sum_req = AggRequest::expr(
        get_item("v", col("a")).bind(&gb_dt)?,
        Sum.bind(NumericalAggregateOpts::default()),
    );
    let program_gb = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::Aggregate {
            keys: vec![key_expr],
            measures: vec![AggRequest::row_count(), sum_req],
        },
    ));
    let (gb_batches, _) = collect_all_batches(&Scan::open(
        gb_plan,
        // The fixture has four small signed values. Every subtotal fits in i64.
        ScanRequest::from_program(program_gb)
            .with_reorderable_aggregates(|req| req.func().is::<Sum>()),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(
        b_dec.load(Ordering::Relaxed),
        0,
        "Non-nullable nested GROUP BY constant zones must produce partials with zero key leaf decodes!"
    );
    assert_eq!(
        v_dec.load(Ordering::Relaxed),
        0,
        "Non-nullable nested GROUP BY constant zones must produce partials with zero agg leaf decodes!"
    );
    let gb_st = gb_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        gb_st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[10, 20]
    );
    assert_eq!(
        gb_st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<u64>(),
        &[2, 2]
    );
    assert_eq!(
        gb_st
            .unmasked_field(2)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[10, 14]
    );

    // 1b. Nullable `a` (`validity = [true, false, true, true]`): constant-zone aggregation MUST be
    // suppressed so the NULL outer-struct row produces its own `NULL` group!
    let (gb_null_dt, gb_null_plan, b_null_dec, _) =
        build_gb_plan(Some(vec![true, false, true, true]));
    let key_null_expr = get_item("b", col("a")).bind(&gb_null_dt)?;
    let program_gb_null = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::Aggregate {
            keys: vec![key_null_expr],
            measures: vec![AggRequest::row_count()],
        },
    ));
    let (gb_null_batches, _) = collect_all_batches(&Scan::open(
        gb_null_plan,
        ScanRequest::from_program(program_gb_null),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(b_null_dec.load(Ordering::Relaxed), 1);
    let mut groups: Vec<(Option<i64>, u64)> = Vec::new();
    for batch in gb_null_batches {
        let st = batch.execute::<StructArray>(&mut ctx)?;
        let kc = st.unmasked_field(0).clone();
        let cc = st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        for r in 0..st.len() {
            let kv = kc
                .execute_scalar(r, &mut ctx)?
                .as_primitive()
                .typed_value::<i64>();
            groups.push((kv, cc.as_slice::<u64>()[r]));
        }
    }
    groups.sort_by_key(|(k, _)| *k);
    assert_eq!(groups, vec![(None, 1), (Some(10), 1), (Some(20), 2)]);

    // 2. `SELECT DISTINCT a.b` over `a dictionary with verified coverage`:
    // - Non-nullable `a`: 0 codes reads & 0 codes decodes!
    // - Nullable `a`: suppresses zero-codes shortcut so `NULL` group is included!
    let build_distinct_dict = |a_validity: Option<Vec<bool>>| {
        let a_null = if a_validity.is_some() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        let utf8_dt = DType::Utf8(Nullability::NonNullable);
        let a_dt = DType::Struct(
            StructFields::new(FieldNames::from(["b"]), vec![utf8_dt]),
            a_null,
        );
        let root_dt = DType::Struct(
            StructFields::new(FieldNames::from(["a"]), vec![a_dt.clone()]),
            Nullability::NonNullable,
        );
        let (codes, codes_reads, codes_decodes, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([0_u16, 1, 0, 1]).into_array());
        let (vals, _, vals_decodes, _) =
            TrackingLeaf::new(VarBinViewArray::from_iter_str(["alpha", "beta"]).into_array());
        let dict_plan = Arc::new(
            // SAFETY: this fixture models a complete code stream referencing every value.
            unsafe { Plan::dict_with_full_coverage(codes, vals, ShareId(303)) },
        );
        let val_plan =
            a_validity.map(|bits| TrackingLeaf::new(BoolArray::from_iter(bits).into_array()).0);
        let a_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: a_dt,
                cols: vec![dict_plan],
                validity: val_plan,
            }),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![a_plan],
            }),
        });
        (root_dt, root_plan, codes_reads, codes_decodes, vals_decodes)
    };

    let (dist_dt, dist_plan, c_reads, c_decodes, v_decodes) = build_distinct_dict(None);
    let program_dist = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::Aggregate {
            keys: vec![get_item("b", col("a")).bind(&dist_dt)?],
            measures: Vec::new(),
        },
    ));
    let (dist_batches, _) = collect_all_batches(&Scan::open(
        dist_plan,
        ScanRequest::from_program(program_dist),
        ScanOrder::Unordered,
    )?)?;
    assert_eq!(c_reads.load(Ordering::Relaxed), 0);
    assert_eq!(c_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(v_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(dist_batches[0].len(), 2);

    let (dist_null_dt, dist_null_plan, c_null_reads, c_null_decodes, _) =
        build_distinct_dict(Some(vec![true, false, true, true]));
    let program_dist_null = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::Aggregate {
            keys: vec![get_item("b", col("a")).bind(&dist_null_dt)?],
            measures: Vec::new(),
        },
    ));
    let (dist_null_batches, _) = collect_all_batches(&Scan::open(
        dist_null_plan,
        ScanRequest::from_program(program_dist_null),
        ScanOrder::Unordered,
    )?)?;
    assert_eq!(c_null_reads.load(Ordering::Relaxed), 1);
    assert_eq!(c_null_decodes.load(Ordering::Relaxed), 1);
    let mut distinct_strs: Vec<Option<String>> = Vec::new();
    for b in dist_null_batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let kc = st.unmasked_field(0).clone();
        for r in 0..st.len() {
            let sc = kc.execute_scalar(r, &mut ctx)?;
            distinct_strs.push(
                sc.as_utf8_opt()
                    .and_then(|u| u.value())
                    .map(|v| v.to_string()),
            );
        }
    }
    distinct_strs.sort();
    distinct_strs.dedup();
    assert_eq!(
        distinct_strs,
        vec![None, Some("alpha".to_string()), Some("beta".to_string())]
    );
    Ok(())
}
