use super::*;

#[test]
fn nested_struct_zone_pruning_and_nullable_ancestor_soundness() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let zones = vec![
        Some(ZoneStats {
            min: Some(Scalar::from(10_i64)),
            max: Some(Scalar::from(20_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(50_i64)),
            max: Some(Scalar::from(150_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(200_i64)),
            max: Some(Scalar::from(300_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(5_i64)),
            max: Some(Scalar::from(15_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
    ];

    let build_zoned_plan = |a_validity: Option<Vec<bool>>| {
        let a_nullability = if a_validity.is_some() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        let a_dt = DType::Struct(
            StructFields::new(FieldNames::from(["b"]), vec![i64_dt.clone()]),
            a_nullability,
        );
        let root_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["id", "a"]),
                vec![i64_dt.clone(), a_dt.clone()],
            ),
            Nullability::NonNullable,
        );
        let (id_col, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter(0..8_i64).into_array());
        let (b_leaf, b_reads, b_decodes, b_rows) = TrackingLeaf::new(
            PrimitiveArray::from_iter([10_i64, 20, 50, 150, 200, 300, 5, 15]).into_array(),
        );
        let b_zoned = Arc::new(Plan::zoned(
            b_leaf,
            Arc::new(FixedElemZoneSource {
                rows_per_zone: 2,
                total_rows: 8,
                col_dtype: i64_dt.clone(),
                zones: zones.clone(),
            }),
        ));
        let val_plan =
            a_validity.map(|bits| TrackingLeaf::new(BoolArray::from_iter(bits).into_array()).0);
        let a_plan = Arc::new(Plan::Struct {
            row_count: 8,
            fields: Arc::new(NullableVecFieldSource {
                dtype: a_dt,
                cols: vec![b_zoned],
                validity: val_plan,
            }),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 8,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![id_col, a_plan],
            }),
        });
        (root_dt, root_plan, b_reads, b_decodes, b_rows)
    };

    // Case A: Non-nullable `a`, `WHERE a.b > 100` -> prunes Zones 0 & 3 AND satisfies Zone 2,
    // so `b` leaf is decoded ONLY for Zone 1 (`2` rows out of `8`!)!
    let (dt_a, plan_a, _, b_decodes_a, b_rows_a) = build_zoned_plan(None);
    let pred_gt = gt(get_item("b", col("a")), lit(100_i64)).bind(&dt_a)?;
    let proj_id = pack([("id", col("id"))], Nullability::NonNullable).bind(&dt_a)?;
    let program_a = Arc::new(ScanProgram::compile_emit(
        Some(pred_gt),
        Emit::Project(proj_id),
    ));
    let (batches_a, stats_a) = collect_all_batches(&Scan::open(
        plan_a,
        ScanRequest::from_program(program_a),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(stats_a.static_zones_pruned, 2);
    assert_eq!(b_decodes_a.load(Ordering::Relaxed), 1);
    assert_eq!(
        b_rows_a.load(Ordering::Relaxed),
        2,
        "Zone 2 must be satisfied via single_path_satisfy so only Zone 1 (2 rows) is decoded!"
    );
    let out_a = batches_a[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        out_a
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[3, 4, 5]
    );

    // Case B: Nullable `a` where row 5 (inside Zone 2 `[200, 300]`) has `a == NULL`, `WHERE a.b > 100`:
    // - `falsify` STILL prunes dead Zones 0 & 3 (`static_zones_pruned == 2`),
    // - `satisfy` is SUPPRESSED so row 5 (`a == NULL`) is excluded (`id = [3, 4]`)!
    let (dt_b, plan_b, _, _, _) =
        build_zoned_plan(Some(vec![true, true, true, true, true, false, true, true]));
    let pred_gt_b = gt(get_item("b", col("a")), lit(100_i64)).bind(&dt_b)?;
    let proj_id_b = pack([("id", col("id"))], Nullability::NonNullable).bind(&dt_b)?;
    let program_b = Arc::new(ScanProgram::compile_emit(
        Some(pred_gt_b),
        Emit::Project(proj_id_b),
    ));
    let (batches_b, stats_b) = collect_all_batches(&Scan::open(
        plan_b,
        ScanRequest::from_program(program_b),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(stats_b.static_zones_pruned, 2);
    let out_b = batches_b[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        out_b
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[3, 4],
        "Satisfy proof must be suppressed when outer struct `a` is nullable (row 5 is NULL)!"
    );

    // Case C: Nullable `a` (`rows 1 and 7` are `NULL`), `WHERE a.b IS NULL`:
    // Unmasked `b` has `null_count == 0` in all 4 zones, yet `single_path_null_can_satisfy == true`
    // MUST suppress `falsify` so rows 1 and 7 survive!
    let (dt_c, plan_c, _, _, _) =
        build_zoned_plan(Some(vec![true, false, true, true, true, true, true, false]));
    let pred_null_c = is_null(get_item("b", col("a"))).bind(&dt_c)?;
    let proj_id_c = pack([("id", col("id"))], Nullability::NonNullable).bind(&dt_c)?;
    let program_c = Arc::new(ScanProgram::compile_emit(
        Some(pred_null_c),
        Emit::Project(proj_id_c),
    ));
    assert!(program_c.conjuncts[0].single_path_null_can_satisfy);
    let (batches_c, stats_c) = collect_all_batches(&Scan::open(
        plan_c,
        ScanRequest::from_program(program_c),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(stats_c.static_zones_pruned, 0);
    let out_c = batches_c[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        out_c
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[1, 7],
        "Falsify proof must be suppressed on `a.b IS NULL` when `a` is nullable!"
    );

    // Case D: Secondary index returning `IndexEvidence::Exact(exact_rows)` on `a.b == 42` when
    // outer struct `a` is nullable (`a[1] == NULL`, even though unmasked `b[1] == 42`!).
    // Both sync (`EvidenceCost::InMemory`) and async (`EvidenceCost::RequiresIo`) paths MUST
    // downgrade `IndexEvidence::Exact` -> `IndexEvidence::Candidates` so residual evaluation
    // enforces `a`'s struct validity (narrowing `b` decode to 2 candidate rows `[1, 3]` and
    // emitting ONLY `id = [3]`)!
    #[derive(Debug, Clone)]
    struct MockExactIndexSource {
        cost: EvidenceCost,
        exact_rows: RowSet,
    }

    impl SecondaryIndex for MockExactIndexSource {
        fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn crate::plan::BoundIndex>> {
            Some(Box::new(self.clone()))
        }
    }

    impl crate::plan::BoundIndex for MockExactIndexSource {
        fn cost(&self) -> Option<EvidenceCost> {
            Some(self.cost)
        }

        fn eval(
            &self,
            _row_span: Range<u64>,
            _io: &mut IoContext<'_>,
        ) -> BoxFuture<'_, VortexResult<IndexEvidence>> {
            ready(Ok(IndexEvidence::Exact(self.exact_rows.clone()))).boxed()
        }
    }

    for cost in [
        EvidenceCost::InMemory,
        EvidenceCost::RequiresIo { estimated_bytes: 1 },
    ] {
        let a_dt = DType::Struct(
            StructFields::new(FieldNames::from(["b"]), vec![i64_dt.clone()]),
            Nullability::Nullable,
        );
        let root_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["id", "a"]),
                vec![i64_dt.clone(), a_dt.clone()],
            ),
            Nullability::NonNullable,
        );
        let (id_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([100_i64, 101, 102, 103]).into_array());
        let (b_leaf, _, _, b_rows_d) =
            TrackingLeaf::new(PrimitiveArray::from_iter([0_i64, 42, 0, 42]).into_array());
        let b_idx = Arc::new(Plan::indexed(
            b_leaf,
            Arc::new(MockExactIndexSource {
                cost,
                exact_rows: RowSet::from_indices(vec![1, 3]).unwrap(),
            }),
        ));
        let a_val =
            TrackingLeaf::new(BoolArray::from_iter([true, false, true, true]).into_array()).0;
        let a_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: a_dt,
                cols: vec![b_idx],
                validity: Some(a_val),
            }),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![id_col, a_plan],
            }),
        });
        let pred_eq = eq(get_item("b", col("a")), lit(42_i64)).bind(&root_dt)?;
        let proj_d = pack([("id", col("id"))], Nullability::NonNullable).bind(&root_dt)?;
        let program_d = Arc::new(ScanProgram::compile_emit(
            Some(pred_eq),
            Emit::Project(proj_d),
        ));
        // TrackingLeaf is resident. Force the optional remote probe so this
        // exercises both proof paths even when reading directly would be cheaper.
        let scan = Scan::builder(
            root_plan,
            ScanRequest::from_program(program_d),
            ScanOrder::RowOrdered,
        )?
        .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::WaitForEvidence))
        .start();
        let (batches_d, _) = collect_all_batches(&scan)?;
        assert_eq!(
            b_rows_d.load(Ordering::Relaxed),
            2,
            "Downgraded IndexEvidence::Exact -> Candidates must still narrow leaf decode to 2 rows!"
        );
        let out_d = batches_d[0].clone().execute::<StructArray>(&mut ctx)?;
        assert_eq!(
            out_d
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
            &[103],
            "Row 1 (a == NULL) must NOT pass via IndexEvidence::Exact under cost {cost:?}!"
        );
    }
    Ok(())
}
